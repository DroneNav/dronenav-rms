from dataclasses import asdict

import json
import logging
import time

from flask import Blueprint, Response, jsonify, request

from app.capacity import CapacityError, capacity
from app.config import (
  RMS_ALLOWED_ORIGIN,
  RMS_MAX_SUBSCRIPTION_SECONDS,
)
from app.subscriber import Subscription

from app.authorization import (
  AuthorizationError,
  validate_token,
)

logger = logging.getLogger(__name__)

rms = Blueprint("rms", __name__, url_prefix="/api/rms")


@rms.after_request
def apply_cors(response):

  response.vary.add("Origin")

  if request.headers.get("Origin") == RMS_ALLOWED_ORIGIN:
    response.headers["Access-Control-Allow-Origin"] = (
      RMS_ALLOWED_ORIGIN
    )
    response.headers["Access-Control-Allow-Methods"] = (
      "GET, OPTIONS"
    )
    response.headers["Access-Control-Allow-Headers"] = (
      "Authorization"
    )

  return response


def authorize_request():

  authorization = request.headers.get("Authorization", "")
  parts = authorization.split()

  if len(parts) != 2 or parts[0].lower() != "bearer":
    raise AuthorizationError("Bearer token required")

  return validate_token(parts[1])


def unauthorized():

  return jsonify({
    "error": "Unauthorized",
  }), 401, {
    "WWW-Authenticate": "Bearer",
    "Cache-Control": "no-store",
  }


@rms.get("/status")
def status():

  try:
    authorization = authorize_request()

  except AuthorizationError:
    return unauthorized()

  if authorization.scope != "installation":
    return jsonify({
      "error": "Forbidden",
    }), 403, {
      "Cache-Control": "no-store",
    }

  return jsonify(asdict(capacity.status())), 200, {
    "Cache-Control": "no-store",
  }


@rms.get("/stream")
def stream():

  try:
    authorization = authorize_request()

  except AuthorizationError:
    return unauthorized()

  try:
    slot = capacity.acquire()

  except CapacityError:
    logger.warning("RMS subscription capacity exhausted")

    return jsonify({
      "error": "Subscription capacity exhausted",
    }), 503, {
      "Cache-Control": "no-store",
    }

  subscription = None
  cleaned_up = False

  def cleanup():

    nonlocal cleaned_up

    if cleaned_up:
      return

    cleaned_up = True

    try:
      if subscription is not None:
        subscription.close()

    except Exception:
      logger.exception("RMS subscription cleanup failed")

    finally:
      slot.release()

      logger.info(
        "RMS subscription slot released: slot=%s",
        slot.slot_number,
      )

  try:
    subscription = Subscription(
      authorization.aviator_id,
    )

    subscription.open()

    deadline = (
      time.monotonic()
      + RMS_MAX_SUBSCRIPTION_SECONDS
    )

    def generate():

      try:
        yield ": connected\n\n"

        for message in subscription.messages(
          deadline=deadline,
        ):

          if message is None:
            yield ": keepalive\n\n"

          else:
            yield f"data: {json.dumps(message)}\n\n"

        if subscription.inactivity_timeout:
          yield "event: inactivity_timeout\ndata: {}\n\n"

      except Exception:
        logger.exception("RMS streaming failure")

      finally:
        cleanup()

    response = Response(
      generate(),
      mimetype="text/event-stream",
      headers={
        "Cache-Control": "no-store, no-transform",
      },
    )

    response.call_on_close(cleanup)

    logger.info(
      "RMS subscription admitted: slot=%s scope=%s",
      slot.slot_number,
      authorization.scope,
    )

    return response

  except Exception:
    cleanup()

    logger.exception(
      "RMS subscription establishment failed"
    )

    return jsonify({
      "error": "RMS subscription unavailable",
    }), 503, {
      "Cache-Control": "no-store",
    }

  except BaseException:
    cleanup()
    raise
