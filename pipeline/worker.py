import csv
import errno
import fcntl
import time
import zipfile
import zlib
from decimal import DecimalException

import ijson

from pipeline import archives, retention, store
from pipeline.cleanup import Maintenance
from pipeline.config import positive_setting
from pipeline.conversion import sync_directory, validate, write_records
from pipeline.events import log_event
from pipeline.progress import AttemptProgress


def run_file_step(step, source, output, output_format, expanded_limit, progress):
    if step.name != "decompress":
        progress.total = source.stat().st_size
    progress.checkpoint()
    if step.name == "validate":
        return validate(source, step.input_format, progress)
    if step.name in ("compress", "decompress"):
        output.parent.mkdir(exist_ok=True)
        sync_directory(store.DATA)
        if step.name == "compress":
            archives.compress_gzip(source, output, progress)
        else:
            archives.extract_zip(source, output, output_format, expanded_limit, progress)
    else:
        params = step.params if step.name == "transform" else None
        write_records(source, output, step.input_format, output_format, params, progress)


def process(step, expanded_limit, webhook_attempts):
    fields = {"position": step.position, "step": step.name, "attempt": step.attempt}
    log_event("step_started" if step.attempt == 1 else "step_retried", step.job_id, **fields)
    source = store.DATA / step.input_file
    output_file, output_format = retention.attempt_output(step)
    output = None if step.name == "validate" else store.DATA / output_file

    try:
        try:
            size = run_file_step(step, source, output, output_format, expanded_limit, AttemptProgress(step))
            output_bytes = size if output is None else output.stat().st_size
        except (csv.Error, ijson.JSONError, DecimalException, ValueError, OSError, OverflowError,
                zipfile.BadZipFile, zlib.error, EOFError, NotImplementedError) as exc:
            if output is not None:
                output.unlink(missing_ok=True)
            with store.database() as db:
                code = "ENOSPC" if isinstance(exc, OSError) and exc.errno == errno.ENOSPC else None
                store.fail(db, step.job_id, step.position, step.attempt, str(exc), code)
            log_event("step_failed", step.job_id, **fields)
            return None

        successor = store.complete_step(step, output_file, output_format, webhook_attempts, size, output_bytes)
    except store.InactiveAttempt:
        if output is not None:
            output.unlink(missing_ok=True)
        log_event("attempt_stopped", step.job_id, **fields)
        return None
    log_event("step_completed", step.job_id, **fields, published=successor is None)
    return successor


def run():
    expanded_limit = positive_setting("PIPELINE_MAX_EXPANDED_BYTES", 100_000_000)
    max_attempts = positive_setting("PIPELINE_MAX_STEP_ATTEMPTS", 2)
    webhook_attempts = positive_setting("PIPELINE_MAX_WEBHOOK_ATTEMPTS", 3)
    if webhook_attempts > 2**63 - 1:
        raise ValueError("PIPELINE_MAX_WEBHOOK_ATTEMPTS exceeds the SQLite integer range")
    store.initialize()
    with (store.DATA / "worker.lock").open("a") as lock:
        # A standby blocks here. Process exit releases the kernel lock even on SIGKILL.
        fcntl.flock(lock, fcntl.LOCK_EX)
        maintenance = Maintenance()
        next_batch = 0
        while True:
            if time.monotonic() >= next_batch:
                maintenance.batch()
                next_batch = time.monotonic() + 1
            step = store.claim(max_attempts)
            if step is None:
                time.sleep(0.2)
            while step is not None:
                step = process(step, expanded_limit, webhook_attempts)


if __name__ == "__main__":
    run()
