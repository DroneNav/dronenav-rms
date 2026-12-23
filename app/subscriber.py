from __future__ import annotations

import json
import logging
import ssl

from collections.abc import Iterator
from queue import Empty, Full, Queue
from threading import Event
from typing import Any

import pika

from app.config import (
  RABBITMQ_HOST,
  RABBITMQ_PORT,
  RABBITMQ_VHOST,
  RABBITMQ_USERNAME,
  RABBITMQ_PASSWORD,
)


logger = logging.getLogger(__name__)

RMS_STREAM = "dronenav.rms.stream"

PREFETCH_COUNT = 10
KEEPALIVE_INTERVAL = 5.0
CONNECTION_TIMEOUT = 10.0


def subscribe(
  aviator_id: str | None,
) -> Iterator[dict[str, Any] | None]:
  """Yield retained and live RMS messages."""

  if aviator_id is not None and (
    not isinstance(aviator_id, str)
    or not aviator_id.strip()
  ):
    raise ValueError("Invalid RMS subscription aviator_id")

  deliveries = Queue(maxsize=PREFETCH_COUNT)
  connection_closed = Event()
  subscription_failed = Event()

  arguments = {
    "x-stream-offset": "first",
  }

  if aviator_id is not None:
    arguments["x-stream-filter"] = aviator_id

  def on_connection_closed(connection, reason):
    connection_closed.set()

  def on_message(channel, method, properties, body):
    try:
      deliveries.put_nowait((method.delivery_tag, body))

    except Full:
      subscription_failed.set()

  credentials = pika.PlainCredentials(
    RABBITMQ_USERNAME,
    RABBITMQ_PASSWORD,
  )

  parameters = pika.ConnectionParameters(
    host=RABBITMQ_HOST,
    port=RABBITMQ_PORT,
    virtual_host=RABBITMQ_VHOST,
    credentials=credentials,
    ssl_options=pika.SSLOptions(
      ssl.create_default_context(),
      RABBITMQ_HOST,
    ),
    heartbeat=60,
    socket_timeout=5,
    stack_timeout=10,
    connection_attempts=1,
  )

  connection = pika.Connection(
    parameters,
    on_close_callback=on_connection_closed,
    timeout=CONNECTION_TIMEOUT,
  )

  try:
    channel = connection.channel()

    channel.basic_qos(
      prefetch_count=PREFETCH_COUNT,
    )

    channel.basic_consume(
      queue=RMS_STREAM,
      on_message_callback=on_message,
      auto_ack=False,
      arguments=arguments,
    )

    logger.info(
      "RMS subscription opened: aviator_id=%s",
      aviator_id,
    )

    while True:
      if subscription_failed.is_set():
        raise RuntimeError("RMS delivery buffer exhausted")

      if connection_closed.is_set() or not connection.is_open:
        raise ConnectionError("RMS connection closed")

      if not channel.is_open:
        raise ConnectionError("RMS channel closed")

      try:
        delivery_tag, body = deliveries.get(
          timeout=KEEPALIVE_INTERVAL,
        )

      except Empty:
        if (
          subscription_failed.is_set()
          or connection_closed.is_set()
          or not connection.is_open
          or not channel.is_open
        ):
          continue

        yield None
        continue

      try:
        message = json.loads(body.decode("utf-8"))

        if not isinstance(message, dict):
          raise ValueError("RMS message must be a JSON object")

      except (ValueError, UnicodeError):
        logger.warning("Invalid RMS message received")
        channel.basic_ack(delivery_tag)
        continue

      channel.basic_ack(delivery_tag)

      if (
        aviator_id is not None
        and message.get("aviator_id") != aviator_id
      ):
        continue

      yield message

  finally:
    try:
      connection.close(timeout=CONNECTION_TIMEOUT)

    finally:
      logger.info(
        "RMS subscription closed: aviator_id=%s",
        aviator_id,
      )
