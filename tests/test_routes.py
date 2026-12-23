
import json
import tempfile
import time
import unittest

from pathlib import Path
from unittest.mock import patch

import jwt

from app.capacity import SubscriptionCapacity
from app.config import (
  RMS_ALLOWED_ORIGIN,
  RMS_JWT_SECRET,
  RMS_JWT_ISSUER,
  RMS_JWT_AUDIENCE,
  RMS_MAX_SUBSCRIPTION_SECONDS,
)
from app.main import app
from app.routes import stream


AVIATOR_ID = "12345678-1234-4234-8234-123456789abc"


class RmsRouteTests(unittest.TestCase):

  def setUp(self):
    self.directory = tempfile.TemporaryDirectory()
    self.addCleanup(self.directory.cleanup)

    self.capacity = SubscriptionCapacity(
      directory=Path(self.directory.name),
      maximum=3,
    )

    capacity_patch = patch(
      "app.routes.capacity",
      self.capacity,
    )
    capacity_patch.start()
    self.addCleanup(capacity_patch.stop)

    subscription_patch = patch(
      "app.routes.Subscription",
    )
    self.subscription_class = subscription_patch.start()
    self.addCleanup(subscription_patch.stop)

    self.subscription = self.subscription_class.return_value
    self.subscription.messages.return_value = iter([])

    self.client = app.test_client()

  def headers(self, scope="installation"):
    now = int(time.time())

    claims = {
      "iss": RMS_JWT_ISSUER,
      "aud": RMS_JWT_AUDIENCE,
      "sub": "123",
      "iat": now,
      "exp": now + 60,
      "scope": scope,
    }

    if scope == "aviator":
      claims["aviator_id"] = AVIATOR_ID

    token = jwt.encode(
      claims,
      RMS_JWT_SECRET,
      algorithm="HS256",
    )

    return {
      "Authorization": f"Bearer {token}",
      "Accept": "text/event-stream",
    }

  def assert_capacity(self, active):
    self.assertEqual(
      self.capacity.status().active_subscriptions,
      active,
    )

  def open_stream(self, scope="installation"):
    response = self.client.get(
      "/api/rms/stream",
      headers=self.headers(scope),
      buffered=False,
    )

    self.addCleanup(response.close)

    return response

  def test_missing_authorization(self):
    for path in (
      "/api/rms/status",
      "/api/rms/stream",
    ):
      with self.subTest(path=path):
        response = self.client.get(path)

        self.assertEqual(response.status_code, 401)
        self.assertEqual(
          response.headers["WWW-Authenticate"],
          "Bearer",
        )

    self.subscription_class.assert_not_called()
    self.assert_capacity(0)

  def test_invalid_authorization(self):
    for path in (
      "/api/rms/status",
      "/api/rms/stream",
    ):
      with self.subTest(path=path):
        response = self.client.get(
          path,
          headers={
            "Authorization": "Bearer invalid-token",
          },
        )

        self.assertEqual(response.status_code, 401)

    self.subscription_class.assert_not_called()
    self.assert_capacity(0)

  def test_installation_status(self):
    response = self.client.get(
      "/api/rms/status",
      headers=self.headers(),
    )

    self.assertEqual(response.status_code, 200)
    self.assertEqual(
      response.json,
      {
        "active_subscriptions": 0,
        "maximum_subscriptions": 3,
        "available_subscriptions": 3,
      },
    )

  def test_aviator_status_forbidden(self):
    response = self.client.get(
      "/api/rms/status",
      headers=self.headers("aviator"),
    )

    self.assertEqual(response.status_code, 403)

  def test_allowed_origin(self):
    headers = self.headers()
    headers["Origin"] = RMS_ALLOWED_ORIGIN

    response = self.client.get(
      "/api/rms/status",
      headers=headers,
    )

    self.assertEqual(
      response.headers["Access-Control-Allow-Origin"],
      RMS_ALLOWED_ORIGIN,
    )
    self.assertIn("Origin", response.vary)

  def test_disallowed_origin(self):
    headers = self.headers()
    headers["Origin"] = "https://example.org"

    response = self.client.get(
      "/api/rms/status",
      headers=headers,
    )

    self.assertNotIn(
      "Access-Control-Allow-Origin",
      response.headers,
    )
    self.assertIn("Origin", response.vary)

  def test_cors_preflight(self):
    response = self.client.options(
      "/api/rms/stream",
      headers={
        "Origin": RMS_ALLOWED_ORIGIN,
        "Access-Control-Request-Method": "GET",
        "Access-Control-Request-Headers": "Authorization",
      },
    )

    self.assertEqual(response.status_code, 200)
    self.assertEqual(
      response.headers["Access-Control-Allow-Origin"],
      RMS_ALLOWED_ORIGIN,
    )
    self.assertIn(
      "GET",
      response.headers["Access-Control-Allow-Methods"],
    )
    self.assertIn(
      "Authorization",
      response.headers["Access-Control-Allow-Headers"],
    )

    self.subscription_class.assert_not_called()
    self.assert_capacity(0)

  def test_cors_unauthorized_response(self):
    response = self.client.get(
      "/api/rms/stream",
      headers={
        "Origin": RMS_ALLOWED_ORIGIN,
      },
    )

    self.assertEqual(response.status_code, 401)
    self.assertEqual(
      response.headers["Access-Control-Allow-Origin"],
      RMS_ALLOWED_ORIGIN,
    )

  def test_installation_subscription(self):
    response = self.open_stream()

    self.assertEqual(response.status_code, 200)
    self.subscription_class.assert_called_once_with(None)
    self.subscription.open.assert_called_once_with()
    self.assert_capacity(1)

    response.close()

    self.subscription.close.assert_called_once_with()
    self.assert_capacity(0)

  def test_aviator_subscription(self):
    response = self.open_stream("aviator")

    self.assertEqual(response.status_code, 200)
    self.subscription_class.assert_called_once_with(
      AVIATOR_ID,
    )
    self.assert_capacity(1)

    response.close()

    self.subscription.close.assert_called_once_with()
    self.assert_capacity(0)

  def test_sse_formatting(self):
    message = {
      "flight_execution_id": "test-flight",
      "aviator_id": AVIATOR_ID,
      "sequence": 1,
    }

    self.subscription.messages.return_value = iter([
      message,
      None,
    ])

    response = self.open_stream()

    self.assertEqual(response.status_code, 200)
    self.assertEqual(
      response.mimetype,
      "text/event-stream",
    )
    self.assertEqual(
      response.headers["Cache-Control"],
      "no-store, no-transform",
    )

    chunks = list(response.response)

    self.assertEqual(
      chunks,
      [
        b": connected\n\n",
        f"data: {json.dumps(message)}\n\n".encode(),
        b": keepalive\n\n",
      ],
    )

    self.subscription.close.assert_called_once_with()
    self.assert_capacity(0)

  def test_subscription_deadline(self):
    started = time.monotonic()

    response = self.open_stream()
    list(response.response)

    self.subscription.messages.assert_called_once()

    deadline = (
      self.subscription.messages.call_args.kwargs["deadline"]
    )

    self.assertGreaterEqual(
      deadline,
      started + RMS_MAX_SUBSCRIPTION_SECONDS,
    )
    self.assertLessEqual(
      deadline,
      time.monotonic() + RMS_MAX_SUBSCRIPTION_SECONDS,
    )

    self.assert_capacity(0)

  def test_capacity_enforcement_and_reuse(self):
    responses = [
      self.open_stream()
      for _ in range(3)
    ]

    for response in responses:
      self.assertEqual(response.status_code, 200)

    self.assert_capacity(3)

    with self.assertLogs("app.routes", level="WARNING"):
      rejected = self.open_stream()

    self.assertEqual(rejected.status_code, 503)
    self.assertEqual(
      rejected.json,
      {"error": "Subscription capacity exhausted"},
    )
    self.assertEqual(
      self.subscription_class.call_count,
      3,
    )
    self.assert_capacity(3)

    responses[1].close()
    self.assert_capacity(2)

    replacement = self.open_stream()

    self.assertEqual(replacement.status_code, 200)
    self.assert_capacity(3)

    for response in responses:
      response.close()

    replacement.close()
    self.assert_capacity(0)

  def test_establishment_failure(self):
    self.subscription.open.side_effect = ConnectionError(
      "Simulated connection failure"
    )

    with self.assertLogs("app.routes", level="ERROR"):
      response = self.open_stream()

    self.assertEqual(response.status_code, 503)
    self.assertEqual(
      response.json,
      {"error": "RMS subscription unavailable"},
    )

    self.subscription.close.assert_called_once_with()
    self.assert_capacity(0)

  def test_streaming_failure(self):
    self.subscription.messages.side_effect = ConnectionError(
      "Simulated streaming failure"
    )

    response = self.open_stream()

    with self.assertLogs("app.routes", level="ERROR"):
      chunks = list(response.response)

    self.assertEqual(response.status_code, 200)
    self.assertEqual(chunks, [b": connected\n\n"])

    self.subscription.close.assert_called_once_with()
    self.assert_capacity(0)

  def test_close_before_generator_starts(self):
    with app.test_request_context(
      "/api/rms/stream",
      headers=self.headers(),
    ):
      response = stream()
      self.addCleanup(response.close)

      self.assertEqual(response.status_code, 200)
      self.assert_capacity(1)

      self.subscription.messages.assert_not_called()

      response.close()

      self.subscription.close.assert_called_once_with()
      self.assert_capacity(0)

  def test_repeated_response_close(self):
    response = self.open_stream()

    response.close()
    response.close()

    self.subscription.close.assert_called_once_with()
    self.assert_capacity(0)

  def test_subscription_cleanup_failure(self):
    self.subscription.close.side_effect = RuntimeError(
      "Simulated cleanup failure"
    )

    response = self.open_stream()

    with self.assertLogs("app.routes", level="ERROR"):
      response.close()

    self.subscription.close.assert_called_once_with()
    self.assert_capacity(0)


if __name__ == "__main__":
  unittest.main()
