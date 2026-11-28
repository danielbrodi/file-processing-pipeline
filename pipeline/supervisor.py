"""Single coordinator for Linux child lifetimes and guarded SQLite outcomes."""
import math
import os
import select
import signal
import sqlite3
import time
from collections import deque

from pipeline import attempt_process, deadlines, store
from pipeline.cleanup import Maintenance
from pipeline.events import log_event


def sweep(live, finished, interrupted):
    # No SQLite work in this pass. Even a stopped child must receive its
    # signal while another connection is holding the database write lock.
    for job, child in list(live.items()):
        step = child.step
        if not child.kill_sent and deadlines.elapsed() >= step.deadline.elapsed:
            os.kill(child.pid, signal.SIGKILL)  # PID is ours until reaped.
            child.kill_sent = True
        exited = attempt_process.poll(child)
        if exited is None:
            continue
        del live[job]
        outcome, peak = exited
        if outcome is None and not child.kill_sent:
            interrupted.append((job, step.position, step.attempt, False))
        else:
            # finish() checks the clock again under the publication lock.
            finished[job] = step, outcome, peak


def wait_for_work(live, pending):
    if not live:
        time.sleep(0.05 if pending else 0.2)
        return
    ready = select.poll()
    delay = 0.1
    for child in live.values():
        ready.register(child.reader, select.POLLIN)
        if not child.kill_sent:
            delay = min(delay, child.step.deadline.elapsed - deadlines.elapsed())
    ready.poll(max(0, math.ceil(delay * 1000)))


def run(slots, expanded_limit, max_attempts, webhook_attempts, timeout, execute, finish):
    live = {}
    finished = {}
    interrupted = deque(store.interrupted_steps(deadlines.now()))
    maintenance = Maintenance()
    next_batch = 0

    def dispatch(step):
        if deadlines.elapsed() >= step.deadline.elapsed:
            finished[step.job_id] = step, None, None
            return
        child = attempt_process.launch(step, execute, expanded_limit)
        live[step.job_id] = child
        log_event("step_started" if step.attempt == 1 else "step_retried", step.job_id,
                  position=step.position, step=step.name, attempt=step.attempt, child_pid=child.pid)

    try:
        while True:
            sweep(live, finished, interrupted)
            try:
                for job, (step, outcome, peak) in list(finished.items()):
                    successor = finish(step, outcome, webhook_attempts, peak)
                    del finished[job]
                    if successor:
                        dispatch(successor)
                if time.monotonic() >= next_batch:
                    maintenance.batch(live)
                    next_batch = time.monotonic() + 1
                while len(live) + len(finished) < slots:
                    if interrupted:
                        job, position, attempt, expired = interrupted[0]
                        if expired:
                            store.expire(job, position, attempt)
                            step = None
                        else:
                            step = store.recover(job, position, attempt, max_attempts, timeout)
                        interrupted.popleft()
                    else:
                        step = store.claim(timeout)
                        if step is None:
                            break
                    if step:
                        dispatch(step)
            except sqlite3.OperationalError as exc:
                if (getattr(exc, "sqlite_errorcode", 0) & 0xff) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    raise
                # All coordinator writes use zero busy timeout. Keep uncommitted
                # outcomes and recovery entries for the next scheduler turn.
            wait_for_work(live, finished or interrupted)
    finally:
        for child in live.values():
            attempt_process.terminate(child)
