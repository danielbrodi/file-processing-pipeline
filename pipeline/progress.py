"""Measure the current attempt without coupling record throughput to SQLite."""

import io
import time

from pipeline import store


class AttemptProgress:
    def __init__(self, step, *, clock=time.monotonic):
        self.step = step
        self.clock = clock
        self.total = None
        self.processed = 0
        self.reported = None
        self.next_check = self.next_write = 0

    def checkpoint(self, count=0):
        self.processed += count
        now = self.clock()
        if now < self.next_check:
            return
        percent = None
        if self.total and now >= self.next_write:
            measured = min(99, self.processed * 100 // self.total)
            if measured != self.reported:
                percent = measured
        store.check_attempt(self.step, percent)
        self.next_check = now + 0.25
        if percent is not None:
            self.reported = percent
            self.next_write = now + 1


class ProgressReader(io.FileIO):
    def __init__(self, path, progress, measure):
        super().__init__(path, "r")
        self.progress = progress
        self.measure = measure

    def readinto(self, buffer):
        size = super().readinto(buffer)
        self.progress.checkpoint(size if self.measure else 0)
        return size


def open_input(path, progress, *, measure=True):
    if progress is None:
        return path.open("rb")
    return io.BufferedReader(ProgressReader(path, progress, measure))
