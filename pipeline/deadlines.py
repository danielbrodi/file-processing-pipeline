"""File-attempt clocks on the shared Linux host."""
import time
from datetime import UTC, datetime
from functools import cache
from pathlib import Path
from typing import NamedTuple

from pipeline import retention
from pipeline.config import positive_setting


@cache
def boot_id():
    return Path("/proc/sys/kernel/random/boot_id").read_text().strip()


def elapsed():
    return time.clock_gettime(time.CLOCK_BOOTTIME)


class Instant(NamedTuple):
    utc: float
    elapsed: float

    def timestamp(self):
        return datetime.fromtimestamp(self.utc, UTC).isoformat()


def now():
    return Instant(retention.now(), elapsed())


def configured_seconds():
    seconds = positive_setting("PIPELINE_STEP_TIMEOUT_SECONDS", 600)
    Deadline.from_claim(now(), seconds)  # Reject overflow before claiming work.
    return seconds


class Expired(Exception):
    """Roll back the attempted transition before committing a timeout instead."""


class Deadline(NamedTuple):
    seconds: int
    utc: float
    elapsed: float

    @classmethod
    def from_claim(cls, start, seconds):
        # Preserve both the SQLite integer and an owner-readable UTC timestamp.
        if seconds >= 253402300799 - start.utc:
            raise ValueError("PIPELINE_STEP_TIMEOUT_SECONDS exceeds the UTC timestamp range")
        return cls(seconds, start.utc + seconds, start.elapsed + seconds)

    def check(self):
        if elapsed() >= self.elapsed:
            raise Expired
