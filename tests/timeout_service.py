"""Deterministic clocks and process barriers for file-attempt deadline tests."""
import os
import signal

from pipeline import attempt_process, deadlines, retention, store, worker
from tests.pool_service import gated_execute

root = store.DATA
retention.now = lambda: float((root / "clock").read_text())
deadlines.elapsed = retention.now
worker.execute = gated_execute


def pause(point):
    marker = root / point
    if marker.exists():
        marker.unlink()
        (root / (point + ".reached")).touch()
        os.kill(os.getpid(), signal.SIGSTOP)


schedule = retention.schedule_job
complete = store.complete_step
expire = store.expire
poll = attempt_process.poll


def before_commit(db, job):
    schedule(db, job)
    if db.execute("SELECT state FROM jobs WHERE id=?", (job,)).fetchone()[0] == "COMPLETED":
        pause("publication-prepared")


def observed_complete(*args):
    if (root / "watch-publication").exists():
        (root / "publication-tried").touch()
    next_step = complete(*args)
    if next_step:
        pause("handoff-committed")
    return next_step


def observed_expire(*args):
    pause("before-timeout")
    expire(*args)
    pause("after-timeout")


def delayed_reap(child):
    if child.kill_sent and (root / "hold-reap").exists():
        (root / "kill-sent").touch()
        return None
    return poll(child)


if __name__ == "__main__":
    retention.schedule_job = before_commit
    store.complete_step = observed_complete
    store.expire = observed_expire
    attempt_process.poll = delayed_reap
    worker.run()
