
import json
import unittest

from queue import Empty
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

from app.subscriber import (
  CONNECTION_TIMEOUT,
  KEEPALIVE_INTERVAL,
  PREFETCH_COUNT,
  RMS_STREAM,
  Subscription,
  subscribe,
)


AVIATOR_A = "12345678-1234-4234-8234-123456789abc"
AVIATOR_B = "87654321-4321-4321-8321-cba987654321"


class SubscriptionTests(unittest.TestCase):

  def setUp(self):
    connection_patch = patch(
      "app.subscriber.pika.Connection",
    )
    self.connection_class = connection_patch.start()
    self.addCleanup(connection_patch.stop)

    self.connection = self.connection_class.return_value
    self.connection.is_open = True

    self.channel = self.connection.channel.return_value
    self.channel.is_open = True

    self.now = 100.0

    clock_patch = patch(
      "app.subscriber.time.monotonic",
      side_effect=lambda: self.now,
    )
    clock_patch.start()
    self.addCleanup(clock_patch.stop)

  def open_subscription(self, aviator_id=None):
    subscription = Subscription(aviator_id)
    self.addCleanup(subscription.close)

    subscription.open()

    return subscription

  def deliver(self, subscription, tag, message):
    self.deliver_raw(
      subscription,
      tag,
      json.dumps(message).encode("utf-8"),
    )

  def deliver_raw(self, subscription, tag, body):
    subscription._on_message(
      self.channel,
      SimpleNamespace(delivery_tag=tag),
      None,
      body,
    )

  def idle(self, timeout):
    self.now += timeout
    raise Empty

  def test_invalid_aviator_id(self):
    for identifier in ("", " ", 123):
      with self.subTest(identifier=identifier):
        with self.assertRaises(ValueError):
          Subscription(identifier)

  def test_installation_subscription_open(self):
    subscription = self.open_subscription()

    self.assertTrue(subscription.opened)
    self.assertFalse(subscription.closed)

    self.channel.basic_qos.assert_called_once_with(
      prefetch_count=PREFETCH_COUNT,
    )

    self.channel.basic_consume.assert_called_once_with(
      queue=RMS_STREAM,
      on_message_callback=subscription._on_message,
      auto_ack=False,
      arguments={
        "x-stream-offset": "first",
      },
    )

  def test_aviator_subscription_open(self):
    subscription = self.open_subscription(AVIATOR_A)

    self.channel.basic_consume.assert_called_once_with(
      queue=RMS_STREAM,
      on_message_callback=subscription._on_message,
      auto_ack=False,
      arguments={
        "x-stream-offset": "first",
        "x-stream-filter": AVIATOR_A,
      },
    )

  def test_message_ordering(self):
    subscription = self.open_subscription()

    expected = [
      {"aviator_id": AVIATOR_A, "sequence": 1},
      {"aviator_id": AVIATOR_B, "sequence": 2},
      {"sequence": 3},
    ]

    for tag, message in enumerate(expected, start=1):
      self.deliver(subscription, tag, message)

    messages = subscription.messages()

    self.assertEqual(
      [next(messages) for _ in expected],
      expected,
    )

    self.assertEqual(
      self.channel.basic_ack.call_args_list,
      [call(1), call(2), call(3)],
    )

    messages.close()

  def test_aviator_isolation(self):
    subscription = self.open_subscription(AVIATOR_A)

    deliveries = [
      {"aviator_id": AVIATOR_B, "sequence": 1},
      {"sequence": 2},
      {"aviator_id": AVIATOR_A, "sequence": 3},
      {"aviator_id": AVIATOR_B, "sequence": 4},
      {"aviator_id": AVIATOR_A, "sequence": 5},
    ]

    for tag, message in enumerate(deliveries, start=1):
      self.deliver(subscription, tag, message)

    messages = subscription.messages()

    self.assertEqual(next(messages), deliveries[2])
    self.assertEqual(next(messages), deliveries[4])

    self.assertEqual(
      self.channel.basic_ack.call_args_list,
      [call(1), call(2), call(3), call(4), call(5)],
    )

    messages.close()

  def test_invalid_messages(self):
    subscription = self.open_subscription()

    self.deliver_raw(subscription, 1, b"invalid-json")
    self.deliver_raw(subscription, 2, b"\xff")
    self.deliver_raw(subscription, 3, b"[]")
    self.deliver_raw(subscription, 4, b"null")

    valid = {"sequence": 5}
    self.deliver(subscription, 5, valid)

    messages = subscription.messages()

    with self.assertLogs(
      "app.subscriber",
      level="WARNING",
    ) as logs:
      self.assertEqual(next(messages), valid)

    self.assertEqual(len(logs.records), 4)

    self.assertEqual(
      self.channel.basic_ack.call_args_list,
      [call(1), call(2), call(3), call(4), call(5)],
    )

    messages.close()

  def test_keepalive(self):
    subscription = self.open_subscription()

    with patch.object(
      subscription.deliveries,
      "get",
      side_effect=self.idle,
    ):
      messages = subscription.messages()

      self.assertIsNone(next(messages))
      self.assertEqual(
        self.now,
        100.0 + KEEPALIVE_INTERVAL,
      )

      self.assertIsNone(next(messages))
      self.assertEqual(
        self.now,
        100.0 + 2 * KEEPALIVE_INTERVAL,
      )

      messages.close()

    self.channel.basic_ack.assert_not_called()

  def test_expiration(self):
    subscription = self.open_subscription()

    deadline = 112.0

    with patch.object(
      subscription.deliveries,
      "get",
      side_effect=self.idle,
    ):
      messages = list(
        subscription.messages(deadline=deadline)
      )

    self.assertEqual(messages, [None, None])
    self.assertEqual(self.now, deadline)

  def test_expired_before_delivery(self):
    subscription = self.open_subscription()

    self.deliver(
      subscription,
      1,
      {"sequence": 1},
    )

    messages = list(
      subscription.messages(deadline=self.now)
    )

    self.assertEqual(messages, [])
    self.channel.basic_ack.assert_not_called()

  def test_expiration_during_delivery(self):
    subscription = self.open_subscription()

    deadline = self.now + 1.0

    def delayed_delivery(timeout):
      self.now = deadline
      return 1, b'{"sequence": 1}'

    with patch.object(
      subscription.deliveries,
      "get",
      side_effect=delayed_delivery,
    ):
      messages = list(
        subscription.messages(deadline=deadline)
      )

    self.assertEqual(messages, [])
    self.channel.basic_ack.assert_called_once_with(1)

  def test_keepalive_during_filtered_traffic(self):
    subscription = self.open_subscription(AVIATOR_A)

    deadline = 112.0
    tag = 0

    def filtered_delivery(timeout):
      nonlocal tag

      tag += 1
      self.now += min(1.0, timeout)

      return tag, json.dumps({
        "aviator_id": AVIATOR_B,
        "sequence": tag,
      }).encode("utf-8")

    with patch.object(
      subscription.deliveries,
      "get",
      side_effect=filtered_delivery,
    ):
      messages = list(
        subscription.messages(deadline=deadline)
      )

    self.assertEqual(messages, [None, None])
    self.assertEqual(self.now, deadline)
    self.assertEqual(
      self.channel.basic_ack.call_count,
      12,
    )

  def test_connection_closed_callback(self):
    subscription = self.open_subscription()

    subscription._on_connection_closed(
      self.connection,
      "Simulated connection failure",
    )

    with self.assertRaisesRegex(
      ConnectionError,
      "RMS connection closed",
    ):
      next(subscription.messages())

  def test_connection_not_open(self):
    subscription = self.open_subscription()

    self.connection.is_open = False

    with self.assertRaisesRegex(
      ConnectionError,
      "RMS connection closed",
    ):
      next(subscription.messages())

  def test_channel_not_open(self):
    subscription = self.open_subscription()

    self.channel.is_open = False

    with self.assertRaisesRegex(
      ConnectionError,
      "RMS channel closed",
    ):
      next(subscription.messages())

  def test_delivery_buffer_exhaustion(self):
    subscription = self.open_subscription()

    for tag in range(1, PREFETCH_COUNT + 2):
      self.deliver(
        subscription,
        tag,
        {"sequence": tag},
      )

    self.assertTrue(
      subscription.subscription_failed.is_set()
    )

    self.assertEqual(
      subscription.deliveries.qsize(),
      PREFETCH_COUNT,
    )

    with self.assertRaisesRegex(
      RuntimeError,
      "RMS delivery buffer exhausted",
    ):
      next(subscription.messages())

    self.channel.basic_ack.assert_not_called()

  def test_messages_before_open(self):
    subscription = Subscription(None)

    with self.assertRaisesRegex(
      RuntimeError,
      "RMS subscription is not open",
    ):
      next(subscription.messages())

  def test_messages_after_close(self):
    subscription = self.open_subscription()
    subscription.close()

    with self.assertRaisesRegex(
      RuntimeError,
      "RMS subscription is not open",
    ):
      next(subscription.messages())

  def test_repeated_open_rejected(self):
    subscription = self.open_subscription()

    with self.assertRaisesRegex(
      RuntimeError,
      "RMS subscription cannot be reopened",
    ):
      subscription.open()

  def test_reopen_after_close_rejected(self):
    subscription = self.open_subscription()
    subscription.close()

    with self.assertRaisesRegex(
      RuntimeError,
      "RMS subscription cannot be reopened",
    ):
      subscription.open()

  def test_connection_establishment_failure(self):
    self.connection_class.side_effect = ConnectionError(
      "Simulated connection failure"
    )

    subscription = Subscription(None)
    self.addCleanup(subscription.close)

    with self.assertRaises(ConnectionError):
      subscription.open()

    self.assertTrue(subscription.closed)
    self.assertFalse(subscription.opened)

  def test_consumer_establishment_failure(self):
    self.channel.basic_consume.side_effect = RuntimeError(
      "Simulated consumer failure"
    )

    subscription = Subscription(None)
    self.addCleanup(subscription.close)

    with self.assertRaises(RuntimeError):
      subscription.open()

    self.assertTrue(subscription.closed)
    self.assertFalse(subscription.opened)

    self.connection.close.assert_called_once_with(
      timeout=CONNECTION_TIMEOUT,
    )

  def test_repeated_close(self):
    subscription = self.open_subscription()

    subscription.close()
    subscription.close()

    self.assertTrue(subscription.closed)
    self.assertFalse(subscription.opened)

    self.connection.close.assert_called_once_with(
      timeout=CONNECTION_TIMEOUT,
    )

  def test_close_failure(self):
    subscription = self.open_subscription()

    self.connection.close.side_effect = RuntimeError(
      "Simulated close failure"
    )

    with self.assertRaises(RuntimeError):
      subscription.close()

    self.assertTrue(subscription.closed)
    self.assertFalse(subscription.opened)

  def test_subscription_generator_interface(self):
    subscription = Mock()

    subscription.messages.return_value = iter([
      {"sequence": 1},
      None,
    ])

    with patch(
      "app.subscriber.Subscription",
      return_value=subscription,
    ) as subscription_class:
      messages = subscribe(AVIATOR_A)

      self.assertEqual(
        next(messages),
        {"sequence": 1},
      )

      self.assertIsNone(next(messages))

      messages.close()

      subscription_class.assert_called_once_with(
        AVIATOR_A,
      )

    subscription.open.assert_called_once_with()
    subscription.messages.assert_called_once_with()
    subscription.close.assert_called_once_with()


if __name__ == "__main__":
  unittest.main()
