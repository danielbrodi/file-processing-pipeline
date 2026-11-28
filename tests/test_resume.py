import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import httpx

from pipeline import store
from tests.conftest import until
from tests.test_delivery import notify, receiver, wait_delivery
from tests.test_jobs import CSV_A, CONVERT, stored_steps
from tests.test_retention import BASE, clock, file_record, timed
from tests.test_transforms import PRODUCTS, TEA, convert_to, csv_rows, submit


def kill(process):
    process.kill()
    process.wait(timeout=10)


def test_resume_after_disk_full_replays_checkpoint_and_notifies_once(receiver, timed, api_keys, monkeypatch):
    monkeypatch.setenv("PIPELINE_FAILED_JOB_RETENTION_SECONDS", "60")
    client = timed.client
    url = submit(timed, PRODUCTS, "json", [TEA, convert_to("csv"), notify(receiver.endpoint)])
    endpoint = url + "/resume"
    assert client.post(endpoint).status_code == 409
    writer = timed.start("tests.retention_service", "conversion-enospc")
    failed = timed.wait_state(url, "FAILED")
    until(lambda: file_record(failed["id"] + ".json")["state"] == "DELETED")
    kill(writer)
    job_id = failed["id"]
    predecessor, failed_step, skipped = stored_steps(timed.data, job_id)
    checkpoint = failed_step["input_file"]
    assert predecessor["output_file"] == checkpoint and checkpoint != job_id + ".json"
    assert failed_step["failure_code"] == "ENOSPC" and skipped["state"] == "SKIPPED"
    assert failed["can_resume"] and failed["resume_expires_at"] == datetime.fromtimestamp(BASE + 60, UTC).isoformat()
    assert failed["result_url"] is None and "delivery" not in failed
    partial = f"{job_id}.step-1.attempt-1.csv"
    assert not (timed.data / partial).exists() and client.get(url + "/steps/1/result").status_code == 409
    assert httpx.post(str(client.base_url) + endpoint).status_code == 401
    other = {"Authorization": f"Bearer {api_keys['owner-b']}"}
    assert client.post(endpoint, headers=other).status_code == 404
    assert client.post("/jobs/unknown/resume").status_code == 404
    clock(timed, 59)
    assert file_record(checkpoint)["cleanup_at"] == BASE + 60
    with ThreadPoolExecutor(2) as pool:
        replies = list(pool.map(lambda _: client.post(endpoint), range(2)))
    assert sorted(reply.status_code for reply in replies) == [202, 409]
    accepted = next(reply for reply in replies if reply.status_code == 202)
    assert accepted.json() == {"id": job_id, "status_url": url}
    kill(timed.api)
    clock(timed, 61)
    timed.start_api("tests.retention_service:app")
    queued = client.get(url).raise_for_status().json()
    assert queued["state"] == "PENDING" and [s["state"] for s in queued["steps"]] == ["COMPLETED", "PENDING", "PENDING"]
    assert queued["steps"][0] == failed["steps"][0] and queued["error"] is queued["finished_at"] is None
    assert not queued["can_resume"] and queued["resume_expires_at"] is None
    assert file_record(checkpoint)["cleanup_at"] is None
    assert client.get(queued["steps"][0]["result_url"]).json() == [{"sku": "0017", "label": "GREEN"}]
    timed.start("tests.retention_service")  # Runs due cleanup before claiming jobs.
    timed.start("tests.retention_service", "dispatcher")
    done = wait_delivery(timed, url, "DELIVERED")
    assert done["started_at"] == failed["started_at"]
    assert [s["attempts"] for s in done["steps"]] == [1, 2, 1]
    rows = csv_rows(client.get(done["result_url"]).raise_for_status())
    assert rows == [["sku", "label"], ["0017", "GREEN"]]
    first, second, _ = stored_steps(timed.data, job_id)
    assert first == predecessor and second["input_file"] == checkpoint
    assert second["output_file"] == f"{job_id}.step-1.attempt-2.csv"
    assert client.post(endpoint).status_code == 409 and len(receiver.received) == 1
    with store.database() as db:
        assert db.execute("SELECT count(*) FROM deliveries WHERE job_id=?", (job_id,)).fetchone()[0] == 1
    print(f"job={accepted.json()['id']} {failed['state']} -> HTTP {accepted.status_code} -> {done['state']}; "
          f"file attempts {[s['attempts'] for s in failed['steps'][:-1]]} -> "
          f"{[s['attempts'] for s in done['steps'][:-1]]}; callbacks={len(receiver.received)}; "
          f"row={dict(zip(rows[0], rows[1]))}")


def test_resume_renews_retry_budget_and_preserves_single_step(timed):
    url = submit(timed, CSV_A, "csv", [CONVERT])
    for first_attempt in (1, 3):
        for attempt in (first_attempt, first_attempt + 1):
            writer = timed.worker("after-write")
            timed.wait_stopped(writer)
            status = timed.client.get(url).json()
            assert status["step"] == status["steps"][0] and status["step"]["attempts"] == attempt
            assert (timed.data / f"{status['id']}.step-0.attempt-{attempt}.json").is_file()
            assert timed.client.post(url + "/resume").status_code == 409
            assert timed.client.get(url + "/steps/0/result").status_code == 409
            kill(writer)
        worker = timed.start("tests.retention_service")
        failed = timed.wait_state(url, "FAILED")
        kill(worker)
        step, = stored_steps(timed.data, failed["id"])
        assert failed["step"] == failed["steps"][0] and step["failure_code"] == "INTERRUPTED"
        assert step["attempts"] == first_attempt + 1 and failed["can_resume"]
        assert file_record(step["input_file"])["cleanup_at"] == BASE + 86400
        if first_attempt == 1:
            # An upgraded job can have an unknown original start, even with a known failure.
            with store.database() as db:
                db.execute("UPDATE jobs SET started_at=NULL WHERE id=?", (failed["id"],))
        assert timed.client.post(url + "/resume").status_code == 202
    timed.start("tests.retention_service")
    done = timed.wait_state(url, "COMPLETED")
    assert done["step"] == done["steps"][0] and done["step"]["attempts"] == 5
    assert done["started_at"] is None
    assert timed.client.get(done["result_url"]).json() == [{"sku": "SKU-A", "code": "0017"}]


def test_expiry_during_resume_probe_and_missing_checkpoint(timed):
    url = submit(timed, CSV_A, "csv", [CONVERT])
    worker = timed.start("tests.retention_service", "conversion-enospc")
    failed = timed.wait_state(url, "FAILED")
    path = timed.data / (failed["id"] + ".csv")
    path.unlink()
    response = timed.client.post(url + "/resume")
    assert response.status_code == 500 and response.json() == {"detail": "Checkpoint storage error"}
    events = [json.loads(line) for line in (timed.data / "events.jsonl").read_text().splitlines()]
    assert {"event": "resume_checkpoint_unavailable", "job_id": failed["id"], "step_index": 0} in events
    assert timed.client.get(url).json() == failed
    path.write_bytes(CSV_A)
    clock(timed, 86399)
    pause = timed.data / "pause-resume"
    pause.touch()
    with ThreadPoolExecutor(1) as pool:
        racing = pool.submit(timed.client.post, url + "/resume")
        try:
            until((timed.data / "checkpoint-probed").exists)
            clock(timed, 86400)
            until(lambda: file_record(path.name)["state"] == "DELETED")
        finally:
            pause.unlink()
        assert racing.result().status_code == 410
    assert not path.exists()
    assert timed.client.post(url + "/resume").status_code == 410
    status = timed.client.get(url).json()
    assert status == {**failed, "can_resume": False}
    kill(worker)


def test_upgrade_preserves_existing_deadline_and_legacy_failure(timed):
    url = submit(timed, PRODUCTS, "json", [TEA, convert_to("csv")])
    worker = timed.start("tests.retention_service", "conversion-enospc")
    failed = timed.wait_state(url, "FAILED")
    kill(worker)
    kill(timed.api)
    checkpoint = stored_steps(timed.data, failed["id"])[1]["input_file"]
    with store.database() as db:
        db.execute("ALTER TABLE steps DROP COLUMN failure_code")
        db.execute("ALTER TABLE steps DROP COLUMN attempt_base")
        db.execute("UPDATE jobs SET intermediate_expires=?", (BASE + 10,))
        db.execute("UPDATE files SET cleanup_at=?, expires_at=? WHERE path=?", (BASE + 10, BASE + 10, checkpoint))
        db.execute("UPDATE steps SET error='No space left on device' WHERE state='FAILED'")
    for _ in range(2):
        timed.start_api("tests.retention_service:app")
        status = timed.client.get(url).json()
        assert not status["can_resume"] and status["resume_expires_at"] is None
        assert timed.client.post(url + "/resume").status_code == 409
        assert timed.client.get(failed["steps"][0]["result_url"]).status_code == 200
        kill(timed.api)
    clock(timed, 10)
    timed.start_api("tests.retention_service:app")
    assert timed.client.get(failed["steps"][0]["result_url"]).status_code == 410
    timed.start("tests.retention_service")
    until(lambda: file_record(checkpoint)["state"] == "DELETED")
