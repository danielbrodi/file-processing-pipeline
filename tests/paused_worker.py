"""Test entry point that pauses a real worker at a processing boundary."""

import os
import signal
import sys

from pipeline import store, worker


def stop_first_child():
    # Children fork for each attempt. The marker makes this barrier one-shot
    # across all attempts launched by this test supervisor.
    try:
        (store.DATA / f"pause-used-{os.getppid()}").touch(exist_ok=False)
    except FileExistsError:
        return
    os.kill(os.getpid(), signal.SIGSTOP)


def pause_once(source, output, input_format, output_format, params, progress):
    if params is not None:  # Allow a preceding transform to complete.
        return original_write(source, output, input_format, output_format, params, progress)
    worker.write_records = original_write
    if sys.argv[1] == "after-claim":
        stop_first_child()
    original_write(source, output, input_format, output_format, params, progress)
    if sys.argv[1] == "after-write":
        stop_first_child()


def pause_validation(source, input_format, progress):
    stop_first_child()
    return original_validate(source, input_format, progress)


def pause_after_gzip(source, output, progress):
    original_gzip(source, output, progress)
    stop_first_child()


def pause_after_publish(*args):
    successor = original_complete(*args)
    if successor is None:
        os.kill(os.getpid(), signal.SIGSTOP)
    return successor


class PauseDuringWork(worker.AttemptProgress):
    """Schedule checkpoints by real byte counts so host speed cannot move the stop."""
    def __init__(self, step):
        super().__init__(step, clock=lambda: self.processed / 65536)
        self.paused = False

    def checkpoint(self, count=0):
        try:
            super().checkpoint(count)
        except store.InactiveAttempt:
            (store.DATA / "bytes-at-stop").write_text(str(self.processed))
            raise
        if not self.paused and self.reported and self.reported < 99:
            self.paused = True
            stop_first_child()


if __name__ == "__main__":
    original_write = worker.write_records
    worker.write_records = pause_once
    if sys.argv[1] == "validation-entry":
        original_validate = worker.validate
        worker.validate = pause_validation
    if sys.argv[1] == "after-gzip-write":
        original_gzip = worker.archives.compress_gzip
        worker.archives.compress_gzip = pause_after_gzip
    if sys.argv[1] == "after-publish":
        original_complete = store.complete_step
        store.complete_step = pause_after_publish
    if sys.argv[1] == "during-work":
        worker.AttemptProgress = PauseDuringWork
    worker.run()
