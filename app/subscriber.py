from __future__ import annotations

import json
import logging
import ssl
import time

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
  RMS_AVIATOR_INACTIVITY_SECONDS,
)


logger = logging.getLogger(__name__)

RMS_STREAM = "dronenav.rms.stream"

PREFETCH_COUNT = 10
KEEPALIVE_INTERVAL = 5.0
CONNECTION_TIMEOUT = 10.0


class Subscription:

  def __init__(self, aviator_id: str | None):

    if aviator_id is not None and (
      not isinstance(aviator_id, str)
      or not aviator_id.strip()
    ):
      raise ValueError("Invalid RMS subscription aviator_id")

    self.aviator_id = aviator_id

    self.deliveries = Queue(maxsize=PREFETCH_COUNT)
    self.connection_closed = Event()
    self.subscription_failed = Event()

    self.connection = None
    self.channel = None

    self.opened = False
    self.closed = False
    self.inactivity_timeout = False

  def _on_connection_closed(self, connection, reason):

    self.connection_closed.set()

  def _on_message(self, channel, method, properties, body):

    try:
      self.deliveries.put_nowait(
        (method.delivery_tag, body)
      )

    except Full:
      self.subscription_failed.set()

  def open(self) -> None:
    """Establish the RabbitMQ subscription."""

    if self.opened or self.closed:
      raise RuntimeError("RMS subscription cannot be reopened")

    arguments = {
      "x-stream-offset": "8h",
    }

    if self.aviator_id is not None:
      arguments["x-stream-filter"] = self.aviator_id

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

    try:
      self.connection = pika.Connection(
        parameters,
        on_close_callback=self._on_connection_closed,
        timeout=CONNECTION_TIMEOUT,
      )

      self.channel = self.connection.channel()

      self.channel.basic_qos(
        prefetch_count=PREFETCH_COUNT,
      )

      self.channel.basic_consume(
        queue=RMS_STREAM,
        on_message_callback=self._on_message,
        auto_ack=False,
        arguments=arguments,
      )

      self.opened = True

      logger.info(
        "RMS subscription opened: aviator_id=%s",
        self.aviator_id,
      )

    except BaseException:
      try:
        self.close()

      except Exception:
        logger.exception(
          "RMS subscription establishment cleanup failed"
        )

      raise

  def messages(
    self,
    deadline: float | None = None,
  ) -> Iterator[dict[str, Any] | None]:
    """Yield retained and live RMS messages."""

    if not self.opened or self.closed:
      raise RuntimeError("RMS subscription is not open")

    now = time.monotonic()

    inactivity_deadline = (
      now + RMS_AVIATOR_INACTIVITY_SECONDS
      if self.aviator_id is not None
      else None
    )

    next_keepalive = now + KEEPALIVE_INTERVAL

    while not self.closed:

      now = time.monotonic()

      if deadline is not None and now >= deadline:
        return

      if inactivity_deadline is not None and now >= inactivity_deadline:
        self.inactivity_timeout = True
        logger.info(
          "RMS Aviator subscription inactivity timeout: aviator_id=%s",
          self.aviator_id,
        )
        return

      if self.subscription_failed.is_set():
        raise RuntimeError("RMS delivery buffer exhausted")

      if (
        self.connection_closed.is_set()
        or not self.connection.is_open
      ):
        raise ConnectionError("RMS connection closed")

      if not self.channel.is_open:
        raise ConnectionError("RMS channel closed")

      if now >= next_keepalive:
        next_keepalive = now + KEEPALIVE_INTERVAL
        yield None
        continue

      timeout = next_keepalive - now

      if inactivity_deadline is not None:
        timeout = min(timeout, inactivity_deadline - now)

      if deadline is not None:
        timeout = min(timeout, deadline - now)

      try:
        delivery_tag, body = self.deliveries.get(
          timeout=timeout,
        )

      except Empty:
        continue

      try:
        message = json.loads(body.decode("utf-8"))

        if not isinstance(message, dict):
          raise ValueError("RMS message must be a JSON object")

      except (ValueError, UnicodeError):
        logger.warning("Invalid RMS message received")
        self.channel.basic_ack(delivery_tag)
        continue

      self.channel.basic_ack(delivery_tag)

      if (
        self.aviator_id is not None
        and message.get("aviator_id") != self.aviator_id
      ):
        continue

      now = time.monotonic()

      if deadline is not None and now >= deadline:
        return

      if inactivity_deadline is not None:
        inactivity_deadline = now + RMS_AVIATOR_INACTIVITY_SECONDS

      next_keepalive = now + KEEPALIVE_INTERVAL

      yield message


  def close(self) -> None:
    """Release RabbitMQ subscription resources."""

    if self.closed:
      return

    self.closed = True

    try:
      if self.connection is not None:
        self.connection.close(
          timeout=CONNECTION_TIMEOUT,
        )

    finally:
      self.opened = False

      logger.info(
        "RMS subscription closed: aviator_id=%s",
        self.aviator_id,
      )


def subscribe(
  aviator_id: str | None,
) -> Iterator[dict[str, Any] | None]:
  """Provide the existing subscription generator interface."""

  subscription = Subscription(aviator_id)

  try:
    subscription.open()
    yield from subscription.messages()

  finally:
    subscription.close()
