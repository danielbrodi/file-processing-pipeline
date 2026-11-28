"""Process barriers and a volume-backed UTC clock for retention integration tests."""
import asyncio
import errno
import os
import signal
import sys
import time
from contextlib import contextmanager
from uuid import UUID

from pipeline import api, cleanup, dispatcher, resume, retention, store, worker

app = api.app
root = store.DATA
retention.now = lambda: float((root / "clock").read_text())
uuid4 = api.uuid4
api.uuid4 = lambda: UUID(int=1) if (root / "fixed-id").exists() else uuid4()
guard = retention.upload_guard


@contextmanager
def observed_guard(root, job_id, exclusive=False):
    if (root / "fixed-id").exists() and not exclusive:
        (root / "waiting-for-guard").touch()
    with guard(root, job_id, exclusive):
        yield


retention.upload_guard = observed_guard


def stop():
    os.kill(os.getpid(), signal.SIGSTOP)


original_call = api.run_in_threadpool


async def upload_call(func, *args):
    result = await original_call(func, *args)
    if func.__name__ == "write" and (root / "pause-upload").exists():
        (root / "pause-upload").unlink()
        stop()
    return result


api.run_in_threadpool = upload_call
original_enqueue = store.enqueue


def enqueue(*args):
    if (root / "pause-rename").exists():
        (root / "pause-rename").unlink()
        stop()
    return original_enqueue(*args)


store.enqueue = enqueue
original_response = api.FileResponse.__call__


async def pause_body(self, scope, receive, send):
    async def write(message):
        await send(message)
        if message.get("more_body") and (root / "pause-download").exists():
            (root / "body-started").touch()
            while (root / "pause-download").exists():
                await asyncio.sleep(.01)
    await original_response(self, scope, receive, write)


api.FileResponse.__call__ = pause_body

readable_checkpoint = resume.readable_checkpoint


def observed_checkpoint(path):
    readable = readable_checkpoint(path)
    if (root / "pause-resume").exists():
        (root / "checkpoint-probed").touch()
        while (root / "pause-resume").exists():
            time.sleep(.01)
    return readable


resume.readable_checkpoint = observed_checkpoint


if __name__ == "__main__":
    point = sys.argv[1] if len(sys.argv) > 1 else None
    unlink = cleanup.unlink_file

    def observed_unlink(path):
        if path.name == "interrupt.csv" and point == "before-unlink":
            stop()
        unlink(path)
        if path.name == "interrupt.csv" and point == "after-unlink":
            stop()

    cleanup.unlink_file = observed_unlink
    if point in ("conversion-entry", "conversion-enospc"):
        write_records = worker.write_records

        def pause_conversion(source, output, input_format, output_format, params, progress):
            if params is None:
                if point == "conversion-enospc":
                    output.write_bytes(b"partial")
                    raise OSError(errno.ENOSPC, "injected file write failure")
                stop()
            return write_records(source, output, input_format, output_format, params, progress)

        worker.write_records = pause_conversion
    if point == "dispatcher":
        dispatcher.run()
    else:
        worker.run()
