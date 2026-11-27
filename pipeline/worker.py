import csv
import fcntl
import time
import zipfile
import zlib
from decimal import DecimalException

import ijson

from pipeline import archives, store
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


def process(step, expanded_limit):
    fields = {"position": step.position, "step": step.name, "attempt": step.attempt}
    log_event("step_started" if step.attempt == 1 else "step_retried", step.job_id, **fields)
    source = store.DATA / step.input_file
    output_format = step.params.get("output_format", step.input_format)
    output = None
    if step.name == "compress":
        output_format += ".gz"
    if step.name in ("compress", "decompress"):
        output = store.DATA / step.job_id / f"step-{step.position}.attempt-{step.attempt}.{output_format}"
    elif step.name != "validate":
        output = store.DATA / f"{step.job_id}.step-{step.position}.attempt-{step.attempt}.{output_format}"

    try:
        try:
            size = run_file_step(step, source, output, output_format, expanded_limit, AttemptProgress(step))
        except (csv.Error, ijson.JSONError, DecimalException, ValueError, OSError, OverflowError,
                zipfile.BadZipFile, zlib.error, EOFError, NotImplementedError) as exc:
            if output is not None:
                output.unlink(missing_ok=True)
            with store.database() as db:
                store.fail(db, step.job_id, step.position, step.attempt, str(exc))
            log_event("step_failed", step.job_id, **fields)
            return None

        output_file = output.relative_to(store.DATA).as_posix() if output is not None else step.input_file
        successor = store.complete_step(step, output_file, output_format, size)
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
    store.initialize()
    with (store.DATA / "worker.lock").open("a") as lock:
        # A standby blocks here. Process exit releases the kernel lock even on SIGKILL.
        fcntl.flock(lock, fcntl.LOCK_EX)
        while True:
            step = store.claim(max_attempts)
            if step is None:
                time.sleep(0.2)
            while step is not None:
                step = process(step, expanded_limit)


if __name__ == "__main__":
    run()
