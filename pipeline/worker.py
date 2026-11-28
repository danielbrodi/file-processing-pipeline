import csv
import errno
import fcntl
import select
import time
import zipfile
import zlib
from collections import deque
from decimal import DecimalException

import ijson

from pipeline import archives, attempt_process, retention, store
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
        if "inactive" in outcome:
            raise store.InactiveAttempt
        if "error" in outcome:
            if step.name != "validate":
                (store.DATA / path).unlink(missing_ok=True)
            with store.database() as db:
                store.fail(db, step.job_id, step.position, step.attempt, outcome["error"], outcome["code"])
            log_event("step_failed", step.job_id, **fields)
            return None
        successor = store.complete_step(step, path, fmt, webhook_attempts, outcome["size"], outcome["bytes"])
    except store.InactiveAttempt:
        if step.name != "validate":
            (store.DATA / path).unlink(missing_ok=True)
        log_event("attempt_stopped", step.job_id, **fields)
        return None
    log_event("step_completed", step.job_id, **fields, published=successor is None)
    return successor


def supervise(slots, expanded_limit, max_attempts, webhook_attempts):
    live = {}
    interrupted = deque(store.interrupted_steps())
    maintenance = Maintenance()
    next_batch = 0

    def dispatch(step):
        child = attempt_process.launch(step, execute, expanded_limit)
        live[step.job_id] = child
        log_event("step_started" if step.attempt == 1 else "step_retried", step.job_id,
                  position=step.position, step=step.name, attempt=step.attempt, child_pid=child.pid)

    try:
        while True:
            for job_id, child in list(live.items()):
                exited = attempt_process.poll(child)
                if exited is None:
                    continue
                del live[job_id]
                outcome, peak = exited
                if outcome is None:
                    interrupted.append((job_id, child.step.position, child.step.attempt))
                else:
                    successor = finish(child.step, outcome, webhook_attempts, peak)
                    if successor:
                        dispatch(successor)

            if time.monotonic() >= next_batch:
                maintenance.batch(live)
                next_batch = time.monotonic() + 1
            while len(live) < slots:
                if interrupted:
                    step = store.recover(*interrupted.popleft(), max_attempts)
                else:
                    step = store.claim()
                    if step is None:
                        break
                if step:
                    dispatch(step)
            if live:
                ready = select.poll()
                for child in live.values():
                    ready.register(child.reader, select.POLLIN)
                ready.poll(100)
            else:
                time.sleep(0.2)
    finally:
        for child in live.values():
            attempt_process.terminate(child)


def run():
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
        supervise(slots, expanded_limit, max_attempts, webhook_attempts)


if __name__ == "__main__":
    run()
