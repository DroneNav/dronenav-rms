import subprocess
import sys
import tempfile
import unittest

from pathlib import Path

from app.capacity import (
  CapacityError,
  CapacityStatus,
  SubscriptionCapacity,
)


class SubscriptionCapacityTests(unittest.TestCase):

  def setUp(self):
    self.directory = tempfile.TemporaryDirectory()
    self.addCleanup(self.directory.cleanup)

    self.capacity = SubscriptionCapacity(
      directory=Path(self.directory.name),
      maximum=3,
    )

  def acquire(self):
    slot = self.capacity.acquire()
    self.addCleanup(slot.release)
    return slot

  def assert_status(self, active):
    self.assertEqual(
      self.capacity.status(),
      CapacityStatus(
        active_subscriptions=active,
        maximum_subscriptions=3,
        available_subscriptions=3 - active,
      ),
    )

  def test_initial_status(self):
    self.assert_status(0)

  def test_invalid_capacity(self):
    with self.assertRaises(ValueError):
      SubscriptionCapacity(
        directory=Path(self.directory.name),
        maximum=0,
      )

  def test_slot_allocation(self):
    slot = self.acquire()

    self.assertEqual(slot.slot_number, 1)
    self.assert_status(1)

  def test_capacity_enforcement(self):
    for _ in range(3):
      self.acquire()

    self.assert_status(3)

    with self.assertRaises(CapacityError):
      self.capacity.acquire()

  def test_slot_reuse(self):
    first = self.acquire()
    self.acquire()
    self.acquire()

    first.release()
    self.assert_status(2)

    replacement = self.acquire()

    self.assertEqual(
      replacement.slot_number,
      first.slot_number,
    )

    self.assert_status(3)

  def test_repeated_release(self):
    slot = self.acquire()

    slot.release()
    slot.release()

    self.assert_status(0)

  def test_independent_capacity_instances(self):
    other = SubscriptionCapacity(
      directory=Path(self.directory.name),
      maximum=3,
    )

    for _ in range(3):
      self.acquire()

    self.assertEqual(
      other.status().active_subscriptions,
      3,
    )

    with self.assertRaises(CapacityError):
      other.acquire()

  def test_cross_process_capacity_and_recovery(self):
    source = """
import sys
import time

from pathlib import Path
from app.capacity import SubscriptionCapacity

capacity = SubscriptionCapacity(
  directory=Path(sys.argv[1]),
  maximum=3,
)

slots = [capacity.acquire() for _ in range(2)]

print("READY", flush=True)

while True:
  time.sleep(1)
"""

    process = subprocess.Popen(
      [
        sys.executable,
        "-c",
        source,
        self.directory.name,
      ],
      stdout=subprocess.PIPE,
      text=True,
    )

    try:
      self.assertEqual(
        process.stdout.readline().strip(),
        "READY",
      )

      self.assert_status(2)

      slot = self.acquire()
      self.assert_status(3)

      with self.assertRaises(CapacityError):
        self.capacity.acquire()

      slot.release()
      self.assert_status(2)

      process.kill()
      process.wait(timeout=10)

      self.assert_status(0)

    finally:
      if process.poll() is None:
        process.kill()
        process.wait(timeout=10)

      process.stdout.close()


if __name__ == "__main__":
  unittest.main()
