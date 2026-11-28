"""A Linux file child, its bounded result pipe, and its supervisor-owned lifetime."""
import ctypes
import json
import os
import signal
import traceback
from dataclasses import dataclass

from pipeline.store import ClaimedStep


def bind_to_parent(parent_pid):
    # Linux clears the parent-death setting on fork. If the parent already
    # died before prctl, the PID check closes that window before any file I/O.
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0:  # PR_SET_PDEATHSIG
        raise OSError(ctypes.get_errno(), "Cannot arm parent-death signal")
    if os.getppid() != parent_pid:
        os._exit(1)


@dataclass
class Child:
    step: ClaimedStep
    pid: int
    reader: int
    kill_sent: bool = False


def launch(step, execute, expanded_limit):
    # The inherited worker.lock descriptor fences takeover until this child
    # actually exits, even if the supervisor dies during bootstrap.
    parent = os.getpid()
    reader, writer = os.pipe()
    try:
        pid = os.fork()
    except OSError:
        os.close(reader)
        os.close(writer)
        raise
    if pid == 0:
        try:
            bind_to_parent(parent)
            os.close(reader)
            result = execute(step, expanded_limit)
            data = json.dumps(result, ensure_ascii=True).encode("ascii")
            # A single message on an empty, private Linux pipe. It fits even
            # when the supervisor waits for exit before reading.
            if len(data) > 4096 or os.write(writer, data) != len(data):
                raise RuntimeError("Invalid attempt outcome size")
        except BaseException:
            traceback.print_exc()
            os._exit(1)
        os._exit(0)
    os.close(writer)
    return Child(step, pid, reader)


def poll(child):
    pid, status, usage = os.wait4(child.pid, os.WNOHANG)
    if not pid:
        return None
    result = None
    try:
        if os.waitstatus_to_exitcode(status) == 0:
            message = os.read(child.reader, 4096)
            if message:
                result = json.loads(message)
    finally:
        os.close(child.reader)
    return result, usage.ru_maxrss


def terminate(child):
    # An exception during outcome handling can leave an already reaped child.
    try:
        pid, _ = os.waitpid(child.pid, os.WNOHANG)
    except ChildProcessError:
        return
    if not pid:
        os.kill(child.pid, signal.SIGKILL)
        os.waitpid(child.pid, 0)
    os.close(child.reader)
