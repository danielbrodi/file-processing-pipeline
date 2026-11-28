import csv
import errno
import fcntl
import zipfile
import zlib
from decimal import DecimalException

import ijson

from pipeline import archives, deadlines, retention, store, supervisor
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


def execute(step, expanded_limit):
    source = store.DATA / step.input_file
    output_file, output_format = retention.attempt_output(step)
    output = None if step.name == "validate" else store.DATA / output_file
    try:
        size = run_file_step(step, source, output, output_format, expanded_limit, AttemptProgress(step))
        return {"size": size, "bytes": size if output is None else output.stat().st_size}
    except store.InactiveAttempt:
        return {"inactive": True}
    except (csv.Error, ijson.JSONError, DecimalException, ValueError, OSError, OverflowError,
            zipfile.BadZipFile, zlib.error, EOFError, NotImplementedError) as exc:
        code = "ENOSPC" if isinstance(exc, OSError) and exc.errno == errno.ENOSPC else None
        error = str(exc)
        # Bound even a malformed record that embeds a huge field in its error.
        return {"error": error if len(error) <= 256 else error[:253] + "...", "code": code}


def finish(step, outcome, webhook_attempts, peak_kib):
    fields = {"position": step.position, "step": step.name, "attempt": step.attempt, "child_peak_kib": peak_kib}
    path, fmt = retention.attempt_output(step)
    try:
        if outcome is None:  # Timed out before dispatch or signalled and reaped.
            raise deadlines.Expired
        step.deadline.check()
        if "inactive" in outcome:
            raise store.InactiveAttempt
        if "error" in outcome:
            if step.name != "validate":
                (store.DATA / path).unlink(missing_ok=True)
            with store.database(timeout=0) as db:
                db.execute("BEGIN IMMEDIATE")
                step.deadline.check()
                store.fail(db, step.job_id, step.position, step.attempt, outcome["error"], outcome["code"])
                step.deadline.check()
            log_event("step_failed", step.job_id, **fields)
            return None
        successor = store.complete_step(step, path, fmt, webhook_attempts, outcome["size"], outcome["bytes"])
    except deadlines.Expired:
        if step.name != "validate":
            (store.DATA / path).unlink(missing_ok=True)
        store.expire(step.job_id, step.position, step.attempt)
        return None
    except store.InactiveAttempt:
        if step.name != "validate":
            (store.DATA / path).unlink(missing_ok=True)
        log_event("attempt_stopped", step.job_id, **fields)
        return None
    log_event("step_completed", step.job_id, **fields, published=successor is None)
    return successor


def run():
    timeout = deadlines.configured_seconds()
    slots = positive_setting("PIPELINE_FILE_WORKERS", 2)
    expanded_limit = positive_setting("PIPELINE_MAX_EXPANDED_BYTES", 100_000_000)
    max_attempts = positive_setting("PIPELINE_MAX_STEP_ATTEMPTS", 2)
    webhook_attempts = positive_setting("PIPELINE_MAX_WEBHOOK_ATTEMPTS", 3)
    if webhook_attempts > 2**63 - 1:
        raise ValueError("PIPELINE_MAX_WEBHOOK_ATTEMPTS exceeds the SQLite integer range")
    store.initialize()
    with (store.DATA / "worker.lock").open("a") as lock:
        # A standby can enter only after the supervisor and its file children exit.
        fcntl.flock(lock, fcntl.LOCK_EX)
        supervisor.run(slots, expanded_limit, max_attempts, webhook_attempts, timeout, execute, finish)


if __name__ == "__main__":
    run()
