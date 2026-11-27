import csv
import fcntl
import time
from decimal import DecimalException

import ijson

from pipeline import store
from pipeline.conversion import validate, write_records


def process(step):
    source = store.DATA / step.input_file
    output = None
    output_format = step.input_format
    size = None
    try:
        if step.name == "validate":
            size = validate(source, step.input_format)
        else:
            if step.name == "convert":
                output_format = step.params["output_format"]
            output = store.DATA / f"{step.job_id}.step-{step.position}.attempt-{step.attempt}.{output_format}"
            transform_params = step.params if step.name == "transform" else None
            write_records(source, output, step.input_format, output_format, transform_params)
    except (csv.Error, ijson.JSONError, DecimalException, ValueError, OSError, OverflowError) as exc:
        if output is not None:
            output.unlink(missing_ok=True)
        with store.database() as db:
            store.fail(db, step.job_id, step.position, str(exc))
        return None

    return store.complete_step(step, output.name if output is not None else step.input_file, output_format, size)


def run():
    store.initialize()
    with (store.DATA / "worker.lock").open("a") as lock:
        # A standby blocks here. Process exit releases the kernel lock even on SIGKILL.
        fcntl.flock(lock, fcntl.LOCK_EX)
        while True:
            step = store.claim()
            if step is None:
                time.sleep(0.2)
            while step is not None:
                step = process(step)


if __name__ == "__main__":
    run()
