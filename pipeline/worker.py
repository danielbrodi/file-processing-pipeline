import csv
import fcntl
import time
import zipfile
import zlib
from decimal import DecimalException

import ijson

from pipeline import archives, store
from pipeline.conversion import sync_directory, validate, write_records


def process(step, expanded_limit):
    source = store.DATA / step.input_file
    output = None
    output_format = step.input_format
    size = None
    try:
        if step.name == "validate":
            size = validate(source, step.input_format)
        elif step.name in ("compress", "decompress"):
            directory = store.DATA / step.job_id
            directory.mkdir(exist_ok=True)
            sync_directory(store.DATA)
            output_format = step.input_format + ".gz" if step.name == "compress" else step.params["output_format"]
            output = directory / f"step-{step.position}.attempt-{step.attempt}.{output_format}"
            if step.name == "compress":
                archives.compress_gzip(source, output)
            else:
                archives.extract_zip(source, output, output_format, expanded_limit)
        else:
            if step.name == "convert":
                output_format = step.params["output_format"]
            output = store.DATA / f"{step.job_id}.step-{step.position}.attempt-{step.attempt}.{output_format}"
            transform_params = step.params if step.name == "transform" else None
            write_records(source, output, step.input_format, output_format, transform_params)
    except (csv.Error, ijson.JSONError, DecimalException, ValueError, OSError, OverflowError,
            zipfile.BadZipFile, zlib.error, EOFError, NotImplementedError) as exc:
        if output is not None:
            output.unlink(missing_ok=True)
        with store.database() as db:
            store.fail(db, step.job_id, step.position, str(exc))
        return None

    output_file = output.relative_to(store.DATA).as_posix() if output is not None else step.input_file
    return store.complete_step(step, output_file, output_format, size)


def run():
    expanded_limit = archives.expanded_limit()
    store.initialize()
    with (store.DATA / "worker.lock").open("a") as lock:
        # A standby blocks here. Process exit releases the kernel lock even on SIGKILL.
        fcntl.flock(lock, fcntl.LOCK_EX)
        while True:
            step = store.claim()
            if step is None:
                time.sleep(0.2)
            while step is not None:
                step = process(step, expanded_limit)


if __name__ == "__main__":
    run()
