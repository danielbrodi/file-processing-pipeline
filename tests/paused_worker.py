"""Test entry point that pauses a real worker at a processing boundary."""

import os
import signal
import sys

from pipeline import worker


def pause_once(source, output, input_format, output_format, params):
    if params is not None:  # Allow a preceding transform to complete.
        return original_write(source, output, input_format, output_format, params)
    worker.write_records = original_write
    if sys.argv[1] == "after-claim":
        os.kill(os.getpid(), signal.SIGSTOP)
    original_write(source, output, input_format, output_format, params)
    if sys.argv[1] == "after-write":
        os.kill(os.getpid(), signal.SIGSTOP)


def pause_validation(source, input_format):
    os.kill(os.getpid(), signal.SIGSTOP)
    return original_validate(source, input_format)


def pause_after_gzip(source, output):
    original_gzip(source, output)
    os.kill(os.getpid(), signal.SIGSTOP)


if __name__ == "__main__":
    original_write = worker.write_records
    worker.write_records = pause_once
    if sys.argv[1] == "validation-entry":
        original_validate = worker.validate
        worker.validate = pause_validation
    if sys.argv[1] == "after-gzip-write":
        original_gzip = worker.archives.compress_gzip
        worker.archives.compress_gzip = pause_after_gzip
    worker.run()
