import csv
import fcntl
import time

from pipeline import store
from pipeline.conversion import convert


def run():
    store.initialize()
    with (store.DATA / "worker.lock").open("a") as lock:
        # A standby blocks here. Process exit releases the kernel lock even on SIGKILL.
        fcntl.flock(lock, fcntl.LOCK_EX)
        while True:
            job = store.claim()
            if job is None:
                time.sleep(0.2)
                continue
            job_id, input_file, attempt = job
            output = store.DATA / f"{job_id}.attempt-{attempt}.json"
            try:
                convert(store.DATA / input_file, output)
            except (csv.Error, ValueError, OSError) as exc:
                output.unlink(missing_ok=True)
                with store.database() as db:
                    store.finish(db, job_id, error=str(exc))
            else:
                with store.database() as db:
                    store.finish(db, job_id, result=output.name)


if __name__ == "__main__":
    run()
