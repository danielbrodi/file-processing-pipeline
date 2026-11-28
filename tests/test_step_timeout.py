import json
import os
import signal
from pathlib import Path

import pytest

from pipeline import retention, store
from tests.conftest import until
from tests.test_delivery import notify, receiver, wait_delivery
from tests.test_jobs import CHAIN, CONVERT, CSV_A, stored_steps, submit
from tests.test_resume import kill
from tests.test_retention import BASE, clock, timed
from tests.test_transforms import PRODUCTS, TEA, convert_to, csv_rows, submit as upload
from tests.test_worker_pool import barrier, stopped


@pytest.fixture
def pool(timed, monkeypatch):
    monkeypatch.setenv("PIPELINE_STEP_TIMEOUT_SECONDS", "5")
    return timed


def begin(service):
    return service.start("tests.timeout_service")


def assert_timeout(service, url, pos=0):
    status = service.wait_state(url, "FAILED")
    step = status["steps"][pos]
    assert status["can_resume"] and step["failure_code"] == "TIMEOUT"
    assert status["error"] == step["error"] == f"Step {pos} ({step['step']}) exceeded its 5-second timeout"
    assert status["current_step_index"] is status["result_url"] is None
    assert service.client.get(url + "/result").status_code == 409
    assert service.client.get(url + f"/steps/{pos}/result").status_code == 409
    return status


def test_timeout_then_resume_from_checkpoint(receiver, pool):
    url = upload(pool, PRODUCTS, "json", [TEA, convert_to("csv"), notify(receiver.endpoint)])
    pidfile = barrier(pool, url, position=1)
    begin(pool)
    pid = stopped(pidfile)
    prior = stored_steps(pool.data, url.split("/")[-1])[0]
    sibling = submit(pool.client)
    assert pool.wait_state(sibling, "COMPLETED")["step"]["attempts"] == 1
    clock(pool, 5)
    failed = assert_timeout(pool, url, 1)
    assert not Path(f"/proc/{pid}").exists()
    assert failed["steps"][2]["state"] == "SKIPPED" and failed["steps"][2]["attempts"] == 0
    assert "delivery" not in failed and pool.client.post(url + "/cancel").status_code == 409
    saved = pool.client.get(failed["steps"][0]["result_url"]).raise_for_status().json()
    assert saved == [{"sku": "0017", "label": "GREEN"}]
    retry = barrier(pool, url, attempt=2, position=1)
    accepted = pool.client.post(url + "/resume")
    assert accepted.status_code == 202 and accepted.json() == {"id": failed["id"], "status_url": url}
    child = stopped(retry)
    _, conversion, _ = stored_steps(pool.data, failed["id"])
    assert conversion["input_file"] == prior["output_file"] and conversion["deadline_at"] == BASE + 10
    assert conversion["attempt_base"] == 1 and conversion["failure_code"] is None
    clock(pool, 9)
    os.kill(child, signal.SIGCONT)
    pool.start("tests.retention_service", "dispatcher")
    done = wait_delivery(pool, url, "DELIVERED")
    assert stored_steps(pool.data, failed["id"])[0] == prior
    assert [s["attempts"] for s in done["steps"]] == [1, 2, 1] and len(receiver.received) == 1
    rows = csv_rows(pool.client.get(done["result_url"]).raise_for_status())
    assert rows == [["sku", "label"], ["0017", "GREEN"]]
    events = [json.loads(line) for line in (pool.data / "events.jsonl").read_text().splitlines()]
    event, = [e for e in events if e.get("cause") == "TIMEOUT"]
    assert (event["job_id"], event["position"], event["attempt"], event["timeout_seconds"]) == (done["id"], 1, 1, 5)
    attempts = [s["attempts"] for s in done["steps"][:-1]]
    print(f"job={done['id']} {failed['error']}; {failed['state']} -> HTTP {accepted.status_code} -> "
          f"{done['state']}; file attempts {attempts}; callbacks={len(receiver.received)}; row={rows[1]}")


@pytest.mark.parametrize("crash", [False, True], ids=["reconcile", "restart-before-timeout-commit"])
def test_signal_and_reap_while_sqlite_writer_still_holds_lock(pool, crash, monkeypatch):
    url = submit(pool.client)
    marker = barrier(pool, url)
    worker = begin(pool)
    pid = stopped(marker)
    with store.database() as writer:
        writer.execute("BEGIN IMMEDIATE")
        clock(pool, 5)
        until(lambda: not Path(f"/proc/{pid}").exists(), timeout=3)
        assert writer.execute("SELECT state FROM steps").fetchone()[0] == "RUNNING"
        if crash:
            kill(worker)
    if crash:
        monkeypatch.setenv("PIPELINE_STEP_TIMEOUT_SECONDS", "600")
        begin(pool)
    assert assert_timeout(pool, url)["step"]["attempts"] == 1


@pytest.mark.parametrize("point", ["waiting-for-lock", "publication-prepared"])
def test_deadline_during_publication_rolls_back_webhook(receiver, pool, point):
    url = upload(pool, CSV_A, "csv", [CONVERT, notify(receiver.endpoint)])
    marker = barrier(pool, url)
    (pool.data / ("watch-publication" if point == "waiting-for-lock" else point)).touch()
    worker = begin(pool)
    pid = stopped(marker)
    if point == "waiting-for-lock":
        with store.database() as writer:
            writer.execute("BEGIN IMMEDIATE")
            os.kill(pid, signal.SIGCONT)
            until((pool.data / "publication-tried").exists)
            clock(pool, 5)
    else:
        os.kill(pid, signal.SIGCONT)
        until((pool.data / "publication-prepared.reached").exists)
        clock(pool, 5)
        pool.continue_stopped(worker)
    failed = assert_timeout(pool, url)
    assert "delivery" not in failed and failed["steps"][1]["state"] == "SKIPPED"
    with store.database() as db:
        assert db.execute("SELECT count(*) FROM deliveries").fetchone()[0] == 0
        assert db.execute("SELECT output_file FROM steps WHERE position=0").fetchone()[0] is None


def test_cancel_commits_before_timeout_reconciliation(pool):
    url = submit(pool.client)
    marker = barrier(pool, url)
    (pool.data / "before-timeout").touch()
    worker = begin(pool)
    stopped(marker)
    clock(pool, 5)
    until((pool.data / "before-timeout.reached").exists)
    assert pool.client.post(url + "/cancel").json()["state"] == "CANCELLED"
    pool.continue_stopped(worker)
    sibling = submit(pool.client)
    pool.wait_state(sibling, "COMPLETED")
    assert pool.client.get(url).json()["step"]["failure_code"] is None
    assert pool.client.post(url + "/resume").status_code == 409


def test_restart_after_committed_timeout_preserves_failure(pool):
    url = submit(pool.client)
    marker = barrier(pool, url)
    (pool.data / "after-timeout").touch()
    worker = begin(pool)
    stopped(marker)
    clock(pool, 5)
    until((pool.data / "after-timeout.reached").exists)
    failure = assert_timeout(pool, url)
    kill(worker)
    begin(pool)
    pool.wait_state(submit(pool.client), "COMPLETED")
    assert pool.client.get(url).json() == failure


def test_cancelled_writer_keeps_slot_and_files_until_reap(pool, monkeypatch):
    monkeypatch.setenv("PIPELINE_FILE_WORKERS", "1")
    url = submit(pool.client)
    marker = barrier(pool, url)
    hold = pool.data / "hold-reap"
    hold.touch()
    begin(pool)
    stopped(marker)
    queued = submit(pool.client)
    clock(pool, 5)
    until((pool.data / "kill-sent").exists)
    assert pool.client.post(url + "/cancel").json()["state"] == "CANCELLED"
    orphan = pool.data / "probe.csv"
    orphan.touch()
    with store.database() as db:
        retention.reserve(db, orphan.name)
    until(lambda: not orphan.exists())  # Cleanup actually ran with the writer pinned.
    job = url.split("/")[-1]
    assert (pool.data / f"{job}.csv").exists() and (pool.data / f"{job}.step-0.attempt-1.json").exists()
    assert pool.client.get(queued).json()["step"]["attempts"] == 0
    hold.unlink()
    pool.wait_state(queued, "COMPLETED")
    until(lambda: not (pool.data / f"{job}.csv").exists())


def test_takeover_after_host_reboot_uses_saved_utc_deadline(pool, monkeypatch):
    url = submit(pool.client)
    marker = barrier(pool, url)
    worker = begin(pool)
    stopped(marker)
    kill(worker)
    with store.database() as db:
        db.execute("UPDATE steps SET deadline_boot='previous-boot', deadline_elapsed=?", (BASE + 1000,))
    clock(pool, 5)
    monkeypatch.setenv("PIPELINE_STEP_TIMEOUT_SECONDS", "60")
    begin(pool)
    assert assert_timeout(pool, url)["step"]["attempts"] == 1


def test_serial_queue_excludes_wait_and_each_handoff_gets_full_limit(pool, monkeypatch):
    monkeypatch.setenv("PIPELINE_FILE_WORKERS", "1")
    chain = submit(pool.client, pipeline=CHAIN)
    queued = submit(pool.client)
    first, second = barrier(pool, chain), barrier(pool, chain, position=1)
    begin(pool)
    child = stopped(first)
    clock(pool, 4)
    os.kill(child, signal.SIGCONT)
    child = stopped(second)
    clock(pool, 8)
    queued_step, = stored_steps(pool.data, queued.split("/")[-1])
    assert queued_step["attempts"] == 0 and queued_step["deadline_at"] is None
    os.kill(child, signal.SIGCONT)
    pool.wait_state(queued, "COMPLETED")
    current, = stored_steps(pool.data, queued.split("/")[-1])
    assert current["deadline_at"] == BASE + 13
    clock(pool, 100)
    assert pool.client.get(chain).json()["state"] == "COMPLETED"


def test_timeout_after_committed_handoff_before_fork(pool):
    url = submit(pool.client, pipeline=CHAIN)
    (pool.data / "handoff-committed").touch()
    worker = begin(pool)
    until((pool.data / "handoff-committed.reached").exists)
    clock(pool, 5)
    pool.continue_stopped(worker)
    assert assert_timeout(pool, url, 1)["steps"][0]["state"] == "COMPLETED"
    assert not list(pool.data.glob("*.attempt-1.json"))


def test_takeover_verdict_survives_scale_down_and_another_restart(pool, monkeypatch):
    urls = [submit(pool.client) for _ in range(2)]
    markers = [barrier(pool, url) for url in urls]
    old = begin(pool)
    for marker in markers:
        stopped(marker)
    clock(pool, 1)
    kill(old)
    monkeypatch.setenv("PIPELINE_FILE_WORKERS", "1")
    monkeypatch.setenv("PIPELINE_STEP_TIMEOUT_SECONDS", "50")
    retry = barrier(pool, urls[0], 2)
    replacement = begin(pool)
    stopped(retry)
    clock(pool, 6)
    assert stored_steps(pool.data, urls[1].split("/")[-1])[0]["expired_at_takeover"] == 0
    kill(replacement)
    begin(pool)
    assert pool.wait_state(urls[0], "FAILED")["step"]["failure_code"] == "INTERRUPTED"
    assert pool.wait_state(urls[1], "COMPLETED")["step"]["attempts"] == 2


@pytest.mark.parametrize("value", ["0", "-1", "0.5", str(2**63)])
def test_invalid_timeout_stops_before_claim(pool, monkeypatch, value):
    url = submit(pool.client)
    monkeypatch.setenv("PIPELINE_STEP_TIMEOUT_SECONDS", value)
    assert begin(pool).wait(timeout=10) != 0
    assert pool.client.get(url).json()["state"] == "PENDING"
