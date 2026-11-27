import csv
import fcntl
import time

from pipeline import store
from pipeline.conversion import convert, validate


def process(step):
    source = store.DATA / step.input_file
    output = None
    try:
        if step.name == "validate":
            size = validate(source)
        else:
            output = store.DATA / f"{step.job_id}.attempt-{step.attempt}.json"
            convert(source, output)
    except (csv.Error, ValueError, OSError) as exc:
        if output is not None:
            output.unlink(missing_ok=True)
        with store.database() as db:
            store.fail(db, step.job_id, step.position, str(exc))
        return None

    if output is None:
        return store.advance_after_validation(step, size)
    store.publish(step, output.name)
    return None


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
