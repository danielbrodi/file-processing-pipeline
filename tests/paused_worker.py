"""Test entry point that stops a real worker at a conversion boundary once."""

import os
import signal
import sys

from pipeline import worker


def pause_once(source, output):
    worker.convert = original_convert
    if sys.argv[1] == "after-claim":
        os.kill(os.getpid(), signal.SIGSTOP)
    original_convert(source, output)
    if sys.argv[1] == "after-write":
        os.kill(os.getpid(), signal.SIGSTOP)


if __name__ == "__main__":
    original_convert = worker.convert
    worker.convert = pause_once
    worker.run()
