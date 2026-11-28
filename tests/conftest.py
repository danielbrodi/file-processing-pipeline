import json
import os
import secrets
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest


def until(predicate, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := predicate():
            return result
        time.sleep(0.03)
    pytest.fail(f"Timed out waiting for {predicate.__name__}")


class Service:
    def __init__(self, data, listener, client):
        self.data = data
        self.listener = listener
        self.client = client
        self.children = []

    def start(self, module, *args, pass_fds=()):
        with (self.data / "events.jsonl").open("a") as events:
            child = subprocess.Popen(
                [sys.executable, "-m", module, *args],
                env={**os.environ, "PIPELINE_DATA": str(self.data)},
                pass_fds=pass_fds,
                stdout=events,
            )
        self.children.append(child)
        return child

    def start_api(self, app="pipeline.api:app"):
        fd = self.listener.fileno()
        self.api = self.start("uvicorn", app, "--fd", str(fd),
                              "--log-level", "warning", pass_fds=(fd,))

        def ready():
            assert self.api.poll() is None
            try:
                return self.client.get("/jobs/missing", timeout=0.5).status_code == 404
            except httpx.TransportError:
                return False

        until(ready)

    def worker(self, pause=None):
        if pause:
            return self.start("tests.paused_worker", pause)
        return self.start("pipeline.worker")

    def wait_stopped(self, process):
        def stopped():
            assert process.poll() is None
            kids = Path(f"/proc/{process.pid}/task/{process.pid}/children").read_text().split()
            for pid in [process.pid, *map(int, kids)]:
                try:
                    if "State:\tT" in Path(f"/proc/{pid}/status").read_text():
                        return pid
                except FileNotFoundError:
                    continue

        return until(stopped)

    def continue_stopped(self, process):
        os.kill(self.wait_stopped(process), signal.SIGCONT)

    def file_peak_mib(self, job_id):
        def measurement():
            events = (self.data / "events.jsonl").read_text().splitlines()
            for line in reversed(events):
                event = json.loads(line)
                if event["job_id"] == job_id and "child_peak_kib" in event:
                    return event["child_peak_kib"] / 1024
        return until(measurement)

    def wait_state(self, url, state):
        def reached_state():
            status = self.client.get(url).raise_for_status().json()
            if status["state"] == state:
                return status
            assert status["state"] not in {"COMPLETED", "FAILED", "CANCELLED"}, status

        return until(reached_state, timeout=60)


@pytest.fixture
def api_keys(monkeypatch):
    keys = {owner: secrets.token_urlsafe(32) for owner in ("owner-a", "owner-b")}
    monkeypatch.setenv("PIPELINE_API_KEYS", json.dumps(keys))
    return keys


@pytest.fixture
def service(tmp_path, api_keys):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address, port = listener.getsockname()
        headers = {"Authorization": f"Bearer {api_keys['owner-a']}"}
        with httpx.Client(base_url=f"http://{address}:{port}", headers=headers, timeout=30) as client:
            service = Service(tmp_path, listener, client)
            try:
                service.start_api()
                yield service
            finally:
                for child in service.children:
                    if child.poll() is None:
                        child.send_signal(signal.SIGKILL)
                    child.wait(timeout=10)
