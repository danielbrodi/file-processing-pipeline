import os
import signal
from pathlib import Path

import httpx
import pytest

from pipeline import retention, store
from tests.conftest import until
from tests.test_delivery import notify, receiver, wait_delivery
from tests.test_jobs import CONVERT, CSV_A, CSV_B, stored_steps, submit
from tests.test_transforms import submit as submit_file


def barrier(service, url, attempt=1, position=0):
    marker = service.data / f"pause-{url.split('/')[-1]}-{position}-{attempt}"
    marker.touch()
    return marker.with_suffix(".pid")


def stopped(marker):
    def waiting():
        if marker.exists() and (pid := marker.read_text()):
            if "State:\tT" in Path(f"/proc/{pid}/status").read_text():
                return int(pid)
    return until(waiting)


def test_pool_serves_bob_while_alice_is_paused(service, api_keys):
    alice = service.client
    with httpx.Client(base_url=alice.base_url, headers={"Authorization": f"Bearer {api_keys['owner-b']}"}) as bob:
        a, b = submit(alice), submit(bob, CSV_B)
        ma, mb = barrier(service, a), barrier(service, b)
        third = submit(alice)
        service.start("tests.pool_service")
        pa, pb = stopped(ma), stopped(mb)
        queued = alice.get(third).json()
        assert queued["state"] == "PENDING" and queued["step"]["attempts"] == 0
        assert pa != pb and bob.get(a).status_code == alice.get(b).status_code == 404
        os.kill(pb, signal.SIGCONT)
        until(lambda: bob.get(b).json()["state"] == "COMPLETED")
        assert bob.get(b + "/result").json() == [{"sku": "SKU-B", "code": "0042"}]
        service.wait_state(third, "COMPLETED")
        alice_state = alice.get(a).json()
        assert alice.get(a + "/result").status_code == 409 and alice_state["step"]["attempts"] == 1
        os.kill(pa, signal.SIGCONT)
        assert service.wait_state(a, "COMPLETED")["step"]["attempts"] == 1
        print(f"Two slots: Alice {alice_state['state']}, Bob {bob.get(b).json()['state']}; third job initially "
              f"{queued['state']} with {queued['step']['attempts']} attempts, then completed.")


def test_child_crash_recovers_only_its_job(receiver, service):
    url = submit_file(service, CSV_A, "csv", [CONVERT, notify(receiver.endpoint)])
    other = submit(service.client)
    first, retry, sibling = barrier(service, url), barrier(service, url, 2), barrier(service, other)
    service.start("tests.pool_service")
    child, other_pid = stopped(first), stopped(sibling)
    snapshot = stored_steps(service.data, other.split("/")[-1])
    os.kill(child, signal.SIGKILL)
    replacement = stopped(retry)
    assert service.client.get(url + "/steps/0/result").status_code == 409
    assert stored_steps(service.data, other.split("/")[-1]) == snapshot
    os.kill(replacement, signal.SIGCONT)
    service.start("pipeline.dispatcher")
    done = wait_delivery(service, url, "DELIVERED")
    assert [s["attempts"] for s in done["steps"]] == [2, 1] and len(receiver.received) == 1
    os.kill(other_pid, signal.SIGCONT)
    assert service.wait_state(other, "COMPLETED")["step"]["attempts"] == 1


def test_supervisor_death_and_scale_down(service, monkeypatch):
    monkeypatch.setenv("PIPELINE_FILE_WORKERS", "3")
    urls = [submit(service.client) for _ in range(4)]
    first = [barrier(service, url) for url in urls[:3]]
    retry = [barrier(service, url, 2) for url in urls[:3]]
    old = service.start("tests.pool_service")
    pids = [stopped(marker) for marker in first]
    monkeypatch.setenv("PIPELINE_FILE_WORKERS", "1")
    service.start("tests.pool_service")  # Standby on the same volume lock.
    old.kill()
    old.wait(timeout=10)
    for index, marker in enumerate(retry):
        child = stopped(marker)
        for pid in pids:
            status = Path(f"/proc/{pid}/status")
            assert not status.exists() or "State:\tZ" in status.read_text()
        for url in urls[index+1:3]:
            assert service.client.get(url).json()["step"]["attempts"] == 1
        assert service.client.get(urls[3]).json()["step"]["attempts"] == 0
        os.kill(child, signal.SIGCONT)
    for url in urls:
        done = service.wait_state(url, "COMPLETED")
        assert done["step"]["attempts"] == (1 if url == urls[3] else 2)


def test_parent_dies_before_child_registers_signal(service):
    url = submit(service.client)
    flag = service.data / "pause-bootstrap"
    flag.touch()
    (service.data / "trace-child-entry").touch()
    supervisor = service.start("tests.pool_service")
    child = stopped(service.data / "bootstrap.pid")
    try:
        supervisor.kill()
        supervisor.wait(timeout=10)
        standby = service.worker()
        lock = service.data / "worker.lock"
        until(lambda: any(fd.resolve() == lock for fd in Path(f"/proc/{standby.pid}/fd").iterdir()))
        assert service.client.get(url).json()["step"]["attempts"] == 1
        assert not list(service.data.glob("*.attempt-1.json"))
    finally:
        flag.unlink()
        os.kill(child, signal.SIGCONT)
    assert service.wait_state(url, "COMPLETED")["step"]["attempts"] == 2
    assert not (service.data / f"entered-{url.split('/')[-1]}-1").exists()
    assert not list(service.data.glob("*.attempt-1.json"))


def test_cleanup_skips_live_job_aliases_before_batch_limit(service, monkeypatch):
    monkeypatch.setattr(store, "DATA", service.data)
    old, url = submit(service.client), submit(service.client)
    old_path = old.split("/")[-1] + ".csv"
    job = url.split("/")[-1]
    # Historical volumes may share paths unrelated to the active job's name.
    with store.database() as db:
        retention.record(db, job, old_path, "csv")
        db.execute("UPDATE jobs SET input_file=? WHERE id=?", (old_path, job))
        for i in range(40):
            path = f"prior-{i}.csv"
            (service.data / path).touch()
            retention.record(db, job, path, "csv")
    service.client.post(old + "/cancel").raise_for_status()
    marker = barrier(service, url)
    service.start("tests.pool_service")
    child = stopped(marker)
    assert service.client.post(url + "/cancel").json()["state"] == "CANCELLED"
    orphan = service.data / "unrelated.csv"
    orphan.touch()
    with store.database() as db:
        retention.reserve(db, orphan.name)
    until(lambda: not orphan.exists())
    assert (service.data / old_path).exists() and len(list(service.data.glob("prior-*.csv"))) == 40
    output = service.data / f"{job}.step-0.attempt-1.json"
    assert output.exists() and service.client.get(url + "/result").status_code == 409
    os.kill(child, signal.SIGCONT)
    until(lambda: not output.exists() and not (service.data / old_path).exists())


@pytest.mark.parametrize("value", ["0", "-1", "1.5"])
def test_invalid_pool_size_stops_before_claim(service, monkeypatch, value):
    monkeypatch.setenv("PIPELINE_FILE_WORKERS", value)
    url = submit(service.client)
    assert service.worker().wait(timeout=10) != 0
    assert service.client.get(url).json()["step"]["attempts"] == 0


def test_large_error_fits_child_pipe(service, monkeypatch):
    monkeypatch.setenv("PIPELINE_FILE_WORKERS", "1")
    field = "🍵" * 10_000
    data = ('[{"' + field + '":{}}]').encode()
    url = submit_file(service, data, "json", [{"step": "validate", "params": {"expected_type": "json"}}])
    next_job = submit(service.client)
    service.worker()
    error = service.wait_state(url, "FAILED")["step"]["error"]
    assert error.startswith("Record 1: nested value") and error.endswith("...") and len(error) == 256
    assert service.wait_state(next_job, "COMPLETED")["step"]["attempts"] == 1
