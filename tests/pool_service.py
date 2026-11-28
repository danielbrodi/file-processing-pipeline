"""File-process barriers used only in the isolated pool integration tests."""
import os
import signal

from pipeline import attempt_process, store, worker

execute = worker.execute
bind = attempt_process.bind_to_parent


def gated_execute(step, expanded_limit):
    if (store.DATA / "trace-child-entry").exists():
        (store.DATA / f"entered-{step.job_id}-{step.attempt}").touch()
    outcome = execute(step, expanded_limit)
    marker = store.DATA / f"pause-{step.job_id}-{step.position}-{step.attempt}"
    if marker.exists():
        marker.with_suffix(".pid").write_text(str(os.getpid()))
        os.kill(os.getpid(), signal.SIGSTOP)
    return outcome


def gated_bind(parent):
    if (store.DATA / "pause-bootstrap").exists():
        (store.DATA / "bootstrap.pid").write_text(str(os.getpid()))
        os.kill(os.getpid(), signal.SIGSTOP)
    bind(parent)


if __name__ == "__main__":
    worker.execute = gated_execute
    attempt_process.bind_to_parent = gated_bind
    worker.run()
