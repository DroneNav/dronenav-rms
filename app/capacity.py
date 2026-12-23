from __future__ import annotations

import fcntl
import os

from dataclasses import dataclass
from pathlib import Path

from app.config import (
  RMS_MAX_CONCURRENT_SUBSCRIPTIONS,
)


class CapacityError(Exception):
  """RMS subscription capacity is exhausted."""


@dataclass(frozen=True)
class CapacityStatus:

  active_subscriptions: int
  maximum_subscriptions: int
  available_subscriptions: int


class SubscriptionSlot:

  def __init__(self, slot_number: int, fd: int):

    self.slot_number = slot_number
    self._fd: int | None = fd

  def release(self) -> None:
    """Release the allocated subscription slot."""

    if self._fd is None:
      return

    fd = self._fd
    self._fd = None

    try:
      fcntl.flock(fd, fcntl.LOCK_UN)

    finally:
      os.close(fd)


class SubscriptionCapacity:

  def __init__(
    self,
    directory: Path,
    maximum: int,
  ):

    if maximum <= 0:
      raise ValueError("Invalid subscription capacity")

    self.directory = directory
    self.maximum = maximum

    self.directory.mkdir(
      mode=0o700,
      parents=True,
      exist_ok=True,
    )

  def _open_slot(self, slot_number: int) -> int:

    path = self.directory / f"slot-{slot_number}.lock"

    return os.open(
      path,
      os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW,
      0o600,
    )

  def acquire(self) -> SubscriptionSlot:
    """Allocate an available subscription slot."""

    for slot_number in range(1, self.maximum + 1):

      fd = self._open_slot(slot_number)

      try:
        fcntl.flock(
          fd,
          fcntl.LOCK_EX | fcntl.LOCK_NB,
        )

      except BlockingIOError:
        os.close(fd)
        continue

      except BaseException:
        os.close(fd)
        raise

      return SubscriptionSlot(slot_number, fd)

    raise CapacityError("RMS subscription capacity exhausted")

  def status(self) -> CapacityStatus:
    """Determine current subscription capacity usage."""

    active = 0

    for slot_number in range(1, self.maximum + 1):

      fd = self._open_slot(slot_number)

      try:
        try:
          fcntl.flock(
            fd,
            fcntl.LOCK_EX | fcntl.LOCK_NB,
          )

        except BlockingIOError:
          active += 1

        else:
          fcntl.flock(fd, fcntl.LOCK_UN)

      finally:
        os.close(fd)

    return CapacityStatus(
      active_subscriptions=active,
      maximum_subscriptions=self.maximum,
      available_subscriptions=self.maximum - active,
    )


capacity = SubscriptionCapacity(
  directory=Path.home() / "locks" / "rms",
  maximum=RMS_MAX_CONCURRENT_SUBSCRIPTIONS,
)
