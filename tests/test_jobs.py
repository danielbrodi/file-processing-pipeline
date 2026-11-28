import errno
import fcntl
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import ANY, patch

import httpx
import pytest

PIPELINE = '{"pipeline":[{"step":"convert","params":{"output_format":"json"}}]}'
VALIDATE = {"step": "validate", "params": {"expected_type": "csv"}}
CONVERT = {"step": "convert", "params": {"output_format": "json"}}
CHAIN = json.dumps({"pipeline": [VALIDATE, CONVERT]})
CSV_A = b"sku,code\nSKU-A,0017\n"
CSV_B = b"sku,code\nSKU-B,0042\n"


def upload(client, csv=CSV_A, filename="inventory.csv", pipeline=PIPELINE):
    return client.post("/jobs", files={
        "file": (filename, csv, "text/csv"),
        "pipeline": (None, pipeline),
    })


def submit(client, csv=CSV_A, pipeline=PIPELINE):
    response = upload(client, csv, pipeline=pipeline)
    assert response.status_code == 202, response.text
    job = response.json()
    assert job["status_url"] == f"/jobs/{job['id']}"
    return job["status_url"]


def result(service, url):
    status = service.wait_state(url, "COMPLETED")
    assert status["step"]["state"] == "COMPLETED"
    response = service.client.get(status["result_url"])
    return response.raise_for_status().json()


def assert_unpublished(service, url, state, attempt):
    status = service.client.get(url).raise_for_status().json()
    assert status["state"] == state
    assert status["step"]["state"] == ("PENDING" if state == "PENDING" else "RUNNING")
    assert status["step"]["attempts"] == attempt
    assert status["result_url"] is None
    assert service.client.get(f"{url}/result").status_code == 409


def test_two_clients(service, monkeypatch):
    monkeypatch.setenv("PIPELINE_FILE_WORKERS", "1")
    first = submit(service.client)
    worker = service.worker("after-claim")
    service.wait_stopped(worker)
    with httpx.Client(
        base_url=service.client.base_url, headers=service.client.headers, timeout=5
    ) as second_client:
        second = submit(second_client, CSV_B)
        assert first != second
        assert second_client.get(second).json()["state"] == "PENDING"
    assert_unpublished(service, first, "PROCESSING", 1)
    assert_unpublished(service, second, "PENDING", 0)
    service.continue_stopped(worker)
    assert result(service, first) == [{"sku": "SKU-A", "code": "0017"}]
    assert result(service, second) == [{"sku": "SKU-B", "code": "0042"}]


def test_api_death_after_acceptance(service):
    url = submit(service.client, b'item,note\r\n"tea, green","first\nsecond"\r\n')
    service.api.kill()
    service.api.wait(timeout=10)
    worker = service.worker("after-write")
    service.wait_stopped(worker)  # Conversion ran while the API was dead.
    service.continue_stopped(worker)
    service.start_api()
    assert result(service, url) == [{"item": "tea, green", "note": "first\nsecond"}]


@pytest.mark.parametrize("point", ["after-claim", "after-write"])
def test_worker_crash(service, point):
    url = submit(service.client)
    worker = service.worker(point)
    service.wait_stopped(worker)
    if point == "after-write":
        assert len(list(service.data.glob("*.attempt-1.json"))) == 1
    with (service.data / "worker.lock").open("a") as contender:
        with pytest.raises(BlockingIOError):
            fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
    worker.kill()
    worker.wait(timeout=10)
    assert_unpublished(service, url, "PROCESSING", 1)
    service.worker()
    assert result(service, url) == [{"sku": "SKU-A", "code": "0017"}]
    assert service.client.get(url).json()["step"]["attempts"] == 2


def test_retry_exhaustion(service):
    url = submit(service.client)
    for attempt in (1, 2):
        worker = service.worker("after-claim")
        service.wait_stopped(worker)
        assert_unpublished(service, url, "PROCESSING", attempt)
        worker.kill()
        worker.wait(timeout=10)
    service.worker()
    status = service.wait_state(url, "FAILED")
    assert "interrupted" in status["step"]["error"]
    assert status["step"]["attempts"] == 2
    assert status["result_url"] is None


def test_malformed_later_record(service):
    url = submit(service.client, CSV_A + b"only-one-field\n")
    service.worker()
    status = service.wait_state(url, "FAILED")
    assert status["step"]["step"] == "convert"
    assert status["step"]["state"] == "FAILED"
    assert status["step"]["attempts"] == 1
    assert "line 3" in status["step"]["error"]
    assert status["result_url"] is None
    assert service.client.get(f"{url}/result").status_code == 409


def test_disk_full_during_conversion(service, monkeypatch):
    from pipeline import worker

    url = submit(service.client)
    job_id = url.rsplit("/", 1)[1]
    partial = service.data / f"{job_id}.step-0.attempt-1.json"
    monkeypatch.setattr(worker.store, "DATA", service.data)
    fail = worker.store.fail

    def fail_during_write(source, output, input_format, output_format, params, progress):
        assert output == partial
        output.write_bytes(b'[{"sku":')
        raise OSError(errno.ENOSPC, "No space left on device")

    def fail_after_cleanup(db, job_id, position, attempt, error, failure_code):
        if partial.exists():
            raise sqlite3.OperationalError("Failure update attempted while partial output still exists")
        fail(db, job_id, position, attempt, error, failure_code)

    monkeypatch.setattr(worker, "write_records", fail_during_write)
    monkeypatch.setattr(worker.store, "fail", fail_after_cleanup)
    # Stop the real worker when it polls an empty queue after handling the job.
    with patch.object(worker.supervisor.time, "sleep", side_effect=KeyboardInterrupt), pytest.raises(KeyboardInterrupt):
        worker.run()

    assert not partial.exists()
    status = service.client.get(url).raise_for_status().json()
    assert status["state"] == status["step"]["state"] == "FAILED"
    assert "No space left on device" in status["step"]["error"]
    failed, = stored_steps(service.data, job_id)
    assert failed["input_file"] == f"{job_id}.csv"
    assert failed["output_file"] is None
    assert failed["started_at"] <= failed["finished_at"]
    assert status["result_url"] is None
    assert service.client.get(f"{url}/result").status_code == 409


def assert_queue_empty(service):
    with closing(sqlite3.connect(service.data / "jobs.sqlite3")) as db:
        assert db.execute("SELECT count(*) FROM jobs").fetchone()[0] == 0
    assert not list(service.data.glob("*.upload"))
    assert not list(service.data.glob("*.csv"))


def test_job_access_is_owner_scoped(service, api_keys):
    url = submit(service.client)
    job_id = url.rsplit("/", 1)[1]
    with closing(sqlite3.connect(service.data / "jobs.sqlite3")) as db:
        row = db.execute("SELECT owner_id, state FROM jobs WHERE id = ?", (job_id,)).fetchone()
        assert row == ("owner-a", "PENDING")

    headers = {"Authorization": f"Bearer {api_keys['owner-b']}"}
    with httpx.Client(base_url=service.client.base_url, headers=headers) as client_b:
        b_url = submit(client_b, CSV_B)
        assert client_b.get(b_url).raise_for_status().json()["state"] == "PENDING"
        assert client_b.get(url).status_code == 404
        assert client_b.get(f"{url}/result").status_code == 404
        service.worker()
        assert result(service, url) == [{"sku": "SKU-A", "code": "0017"}]
        for endpoint in (url, f"{url}/result"):
            hidden = client_b.get(endpoint)
            assert hidden.status_code == 404
            assert hidden.json() == {"detail": "Unknown job"}


@pytest.mark.parametrize(
    "headers", [{}, {"Authorization": "Bearer unconfigured"}], ids=["missing", "invalid"]
)
def test_api_key_required(service, headers):
    with httpx.Client(base_url=service.client.base_url, headers=headers) as client:
        denied = upload(client)
        assert denied.status_code == 401
        assert denied.headers["WWW-Authenticate"] == "Bearer"
        assert client.get("/jobs/unknown").status_code == 401
        assert client.get("/jobs/unknown/result").status_code == 401
        assert client.get("/jobs/unknown/steps/0/result").status_code == 401
    assert_queue_empty(service)


def test_existing_ownerless_job_is_inaccessible(tmp_path, monkeypatch):
    from pipeline import store

    monkeypatch.setattr(store, "DATA", tmp_path)
    store.initialize()
    with store.database() as db:
        db.execute("ALTER TABLE jobs DROP COLUMN owner_id")
        db.execute("""
            INSERT INTO jobs(id, input_file, original_name, input_bytes)
            VALUES ('old', 'old.csv', 'a.csv', 22)
        """)
        db.execute("INSERT INTO steps(job_id, position, definition) VALUES ('old', 0, '{}')")
    store.initialize()
    assert store.lookup("old", "owner-a") is None
    with store.database() as db:
        assert db.execute("SELECT owner_id FROM jobs WHERE id = 'old'").fetchone()[0] is None
    store.enqueue("new", "owner-a", "new.csv", "a.csv", 22, [CONVERT])
    assert store.lookup("new", "owner-a")["state"] == "PENDING"


def test_rejected_uploads(service):
    for response, code in [
        (upload(service.client, filename="inventory.zip"), 415),
        (upload(service.client, b"PK\x03\x04\x00binary", filename="fake.csv"), 415),
        (upload(service.client, pipeline='{"pipeline": [{"step": "notify"}]}'), 422),
        (service.client.post("/jobs", files={"file": ("fake.csv", b"{}", "application/json"),
                                             "pipeline": (None, PIPELINE)}), 415),
    ]:
        assert response.status_code == code, response.text
    assert_queue_empty(service)


def step_status(definition, state, attempts, error=None):
    return {**definition, "state": state, "attempts": attempts, "error": error,
            "started_at": ANY, "finished_at": ANY, "duration_ms": ANY, "progress_percent": ANY,
            "result_url": ANY if state == "COMPLETED" else None, "failure_code": ANY if state == "FAILED" else None}


def stored_steps(data, job_id):
    with closing(sqlite3.connect(data / "jobs.sqlite3")) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute("SELECT * FROM steps WHERE job_id = ? ORDER BY position", (job_id,))
        return [dict(row) for row in rows]


@pytest.mark.parametrize("point", ["after-write", "after-claim"],
                         ids=["after-conversion-write", "after-validation-handoff"])
def test_chain_recovers_at_conversion_boundary(service, point):
    url = submit(service.client, pipeline=CHAIN)
    job_id = url.rsplit("/", 1)[1]
    upload_path = f"{job_id}.csv"
    worker = service.worker(point)
    service.wait_stopped(worker)
    first_validation, first_conversion = stored_steps(service.data, job_id)
    assert first_validation["input_file"] == first_validation["output_file"] == upload_path
    assert first_validation["started_at"] <= first_validation["finished_at"] == first_conversion["started_at"]
    assert (first_validation["state"], first_validation["attempts"]) == ("COMPLETED", 1)
    assert (first_validation["validated_type"], first_validation["validated_bytes"]) == ("csv", len(CSV_A))
    attempt_one = service.data / f"{job_id}.step-1.attempt-1.json"
    assert attempt_one.exists() == (point == "after-write")

    def assert_running_conversion(attempt):
        status = service.client.get(url).raise_for_status().json()
        assert (status["id"], status["state"], status["current_step_index"]) == (job_id, "PROCESSING", 1)
        assert status["steps"] == [step_status(VALIDATE, "COMPLETED", 1), step_status(CONVERT, "RUNNING", attempt)]
        assert status["result_url"] is None
        assert service.client.get(f"{url}/result").status_code == 409
        validation, conversion = stored_steps(service.data, job_id)
        assert validation == first_validation
        assert (conversion["state"], conversion["attempts"]) == ("RUNNING", attempt)
        assert conversion["input_file"] == upload_path
        assert conversion["started_at"] >= first_conversion["started_at"]
        assert conversion["output_file"] is None and conversion["finished_at"] is None
        with closing(sqlite3.connect(service.data / "jobs.sqlite3")) as db:
            assert db.execute("SELECT result_file FROM jobs WHERE id = ?", (job_id,)).fetchone() == (None,)

    assert_running_conversion(1)
    worker.kill()
    worker.wait(timeout=10)
    replacement = service.worker("after-claim")
    service.wait_stopped(replacement)
    assert_running_conversion(2)
    service.continue_stopped(replacement)

    done = service.wait_state(url, "COMPLETED")
    assert done["current_step_index"] is None
    assert done["steps"] == [step_status(VALIDATE, "COMPLETED", 1), step_status(CONVERT, "COMPLETED", 2)]
    assert service.client.get(done["result_url"]).raise_for_status().json() == [{"sku": "SKU-A", "code": "0017"}]
    validation, conversion = stored_steps(service.data, job_id)
    assert validation == first_validation
    assert conversion["input_file"] == upload_path
    assert conversion["started_at"] <= conversion["finished_at"]
    assert conversion["output_file"] == f"{job_id}.step-1.attempt-2.json"
    with closing(sqlite3.connect(service.data / "jobs.sqlite3")) as db:
        assert db.execute("SELECT result_file FROM jobs WHERE id = ?", (job_id,)).fetchone() == (conversion["output_file"],)


def test_retry_uses_input_saved_by_first_claim(tmp_path, monkeypatch):
    from pipeline import deadlines, store

    monkeypatch.setattr(store, "DATA", tmp_path)
    store.initialize()
    store.enqueue("job", "owner-a", "upload.csv", "inventory.csv", len(CSV_A), [VALIDATE, CONVERT])
    store.claim()
    first_start = "2000-01-01T00:00:00+00:00"
    with store.database() as db:
        db.execute("""
            UPDATE steps SET state = 'COMPLETED', output_file = 'validated.csv', output_format = 'csv'
            WHERE job_id = 'job' AND position = 0
        """)
        start = deadlines.Instant(datetime.fromisoformat(first_start).timestamp(), deadlines.elapsed())
        conversion = store.start_step(db, "job", 1, start, 600)
    assert (conversion.input_file, conversion.attempt) == ("validated.csv", 1)
    assert stored_steps(tmp_path, "job")[1]["input_file"] == "validated.csv"

    # Distinguish a fresh predecessor lookup from recovery of the saved claim.
    with store.database() as db:
        db.execute("UPDATE steps SET output_file = 'different.json', output_format = 'json' WHERE job_id = 'job' AND position = 0")
    retried = store.recover("job", 1, 1, 2)
    assert (retried.input_file, retried.attempt) == ("validated.csv", 2)
    saved = stored_steps(tmp_path, "job")[1]
    assert saved["input_file"] == "validated.csv"
    assert retried.input_format == saved["input_format"] == "csv"
    assert saved["started_at"] > first_start
    assert saved["finished_at"] is None


def test_validate_then_convert_reports_ordered_status(service):
    csv = b'sku,code,note\r\nSKU-A,0017,"tea, green\nsecond line"\r\n'
    url = submit(service.client, csv, CHAIN)
    pending = service.client.get(url).raise_for_status().json()
    job_id = pending["id"]
    assert pending["state"] == "PENDING"
    assert pending["steps"] == [step_status(VALIDATE, "PENDING", 0), step_status(CONVERT, "PENDING", 0)]
    assert pending["current_step_index"] is None
    with closing(sqlite3.connect(service.data / "jobs.sqlite3")) as db:
        owner, path, name, size = db.execute("""
            SELECT owner_id, input_file, original_name, input_bytes FROM jobs WHERE id = ?
        """, (job_id,)).fetchone()
        assert (owner, name, size) == ("owner-a", "inventory.csv", len(csv))
        assert (service.data / path).read_bytes() == csv
        positions = db.execute("SELECT position FROM steps WHERE job_id = ? ORDER BY position", (job_id,))
        assert positions.fetchall() == [(0,), (1,)]
    for row in stored_steps(service.data, job_id):
        assert all(row[field] is None for field in ("input_file", "output_file", "started_at", "finished_at"))

    worker = service.worker("after-claim")
    service.wait_stopped(worker)
    assert service.client.get(url).raise_for_status().json() == {
        "id": job_id, "state": "PROCESSING", "current_step_index": 1, "result_url": None,
        "can_resume": False, "resume_expires_at": None,
        "result_expires_at": None,
        "created_at": ANY, "started_at": ANY, "finished_at": None, "duration_ms": ANY, "error": None,
        "steps": [step_status(VALIDATE, "COMPLETED", 1), step_status(CONVERT, "RUNNING", 1)],
    }
    assert service.client.get(f"{url}/result").status_code == 409
    with closing(sqlite3.connect(service.data / "jobs.sqlite3")) as db:
        metadata = db.execute("SELECT validated_type, validated_bytes FROM steps WHERE job_id = ? AND position = 0",
                              (job_id,)).fetchone()
        assert metadata == ("csv", len(csv))

    service.continue_stopped(worker)
    done = service.wait_state(url, "COMPLETED")
    assert done["current_step_index"] is None
    assert done["steps"] == [step_status(VALIDATE, "COMPLETED", 1), step_status(CONVERT, "COMPLETED", 1)]
    assert service.client.get(done["result_url"]).raise_for_status().json() == [
        {"sku": "SKU-A", "code": "0017", "note": "tea, green\nsecond line"}
    ]


def assert_validation_failed(service, url, attempts, error):
    status = service.wait_state(url, "FAILED")
    assert status["steps"] == [step_status(VALIDATE, "FAILED", attempts, error), step_status(CONVERT, "SKIPPED", 0)]
    assert status["current_step_index"] is None
    assert status["result_url"] is None
    assert service.client.get(f"{url}/result").status_code == 409
    with closing(sqlite3.connect(service.data / "jobs.sqlite3")) as db:
        assert db.execute("SELECT result_file FROM jobs WHERE id = ?", (status["id"],)).fetchone() == (None,)
    assert not list(service.data.glob(f"{status['id']}.*attempt-*.json"))
    validation, skipped = stored_steps(service.data, status["id"])
    assert validation["started_at"] <= validation["finished_at"]
    assert validation["output_file"] is None
    assert all(skipped[field] is None for field in ("input_file", "output_file", "started_at", "finished_at"))


def test_validation_failure_skips_conversion(service):
    url = submit(service.client, CSV_A + b"only-one-field\n", CHAIN)
    service.worker()
    assert_validation_failed(service, url, 1, "CSV line 3: expected 2 fields, got 1")


def test_invalid_utf8_in_data_fails_validation_after_acceptance(service):
    url = submit(service.client, CSV_A + b"sku,\xff\n", CHAIN)
    service.worker()
    status = service.wait_state(url, "FAILED")
    assert "utf-8" in status["steps"][0]["error"]
    assert status["steps"][1] == step_status(CONVERT, "SKIPPED", 0)


def test_validation_retry_exhaustion_skips_conversion(service):
    url = submit(service.client, pipeline=CHAIN)
    for attempt in (1, 2):
        worker = service.worker("validation-entry")
        service.wait_stopped(worker)
        status = service.client.get(url).raise_for_status().json()
        assert status["state"] == "PROCESSING"
        assert status["current_step_index"] == 0
        assert status["steps"] == [step_status(VALIDATE, "RUNNING", attempt), step_status(CONVERT, "PENDING", 0)]
        worker.kill()
        worker.wait(timeout=10)
    service.worker()
    assert_validation_failed(service, url, 2, "Validation interrupted on both attempts")


def test_upload_rejects_invalid_pipeline_or_header(service):
    wrong_type = {"step": "validate", "params": {"expected_type": "json"}}
    for steps in ([CONVERT, VALIDATE], [wrong_type], [wrong_type, CONVERT]):
        assert upload(service.client, pipeline=json.dumps({"pipeline": steps})).status_code == 422
    for header in (b"sku,sku\n", b"sku,\xff\n"):
        assert upload(service.client, header, pipeline=CHAIN).status_code == 415
    assert_queue_empty(service)


def test_single_step_example_remains_compatible(service):
    examples = Path(__file__).resolve().parents[1] / "examples"
    url = submit(service.client, (examples / "inventory.csv").read_bytes(), (examples / "convert.json").read_text())
    pending = service.client.get(url).raise_for_status().json()
    assert pending["state"] == "PENDING"
    assert pending["step"] == step_status(CONVERT, "PENDING", 0)
    assert pending["result_url"] is None
    service.worker()
    done = service.wait_state(url, "COMPLETED")
    assert done["step"] == done["steps"][0] == step_status(CONVERT, "COMPLETED", 1)
    assert datetime.fromisoformat(done["result_expires_at"]) - datetime.fromisoformat(done["finished_at"]) == timedelta(days=1)
    assert done["current_step_index"] is None
    assert service.client.get(done["result_url"]).raise_for_status().json() == [{"sku": "SKU-A", "code": "0017"}]


def test_migrated_jobs_preserve_status_and_owner_download(service, api_keys):
    service.api.terminate()
    service.api.wait(timeout=10)
    # Recreate the milestone 1 schema on this isolated volume.
    with closing(sqlite3.connect(service.data / "jobs.sqlite3")) as db, db:
        db.execute("ALTER TABLE jobs DROP COLUMN input_format")
        db.execute("ALTER TABLE jobs DROP COLUMN result_format")
        db.execute("ALTER TABLE jobs DROP COLUMN started_at")
        db.execute("ALTER TABLE jobs DROP COLUMN finished_at")
        db.execute("DROP TABLE steps")
        db.execute("""
            CREATE TABLE steps (
                job_id TEXT PRIMARY KEY REFERENCES jobs(id), definition TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'PENDING', attempts INTEGER NOT NULL DEFAULT 0, error TEXT
            )
        """)
        for job_id, state, result_file, error in (
            ("old-ok", "COMPLETED", "published.json", None), ("old-fail", "FAILED", None, "old error")
        ):
            db.execute("""
                INSERT INTO jobs(id, owner_id, input_file, original_name, input_bytes, state, result_file)
                VALUES (?, 'owner-a', 'saved.csv', 'original.csv', 42, ?, ?)
            """, (job_id, state, result_file))
            db.execute("INSERT INTO steps VALUES (?, ?, ?, 2, ?)", (job_id, json.dumps(CONVERT), state, error))
    content = b'[{"code":"0017"}]\n'
    (service.data / "published.json").write_bytes(content)
    service.start_api()
    service.api.terminate()
    service.api.wait(timeout=10)
    service.start_api()
    with closing(sqlite3.connect(service.data / "jobs.sqlite3")) as db:
        assert db.execute("SELECT job_id, position FROM steps ORDER BY job_id").fetchall() == [
            ("old-fail", 0), ("old-ok", 0)
        ]
    for job_id, state, error in (("old-ok", "COMPLETED", None), ("old-fail", "FAILED", "old error")):
        migrated, = stored_steps(service.data, job_id)
        assert migrated["input_file"] == "saved.csv"
        assert migrated["output_file"] == ("published.json" if state == "COMPLETED" else None)
        assert migrated["started_at"] is None and migrated["finished_at"] is None
        url = f"/jobs/{job_id}"
        status = service.client.get(url).raise_for_status().json()
        assert status["state"] == state
        assert status["steps"] == [status["step"]] == [step_status(CONVERT, state, 2, error)]
        assert status["step"]["progress_percent"] == (100 if state == "COMPLETED" else None)
        assert status["started_at"] is status["finished_at"] is status["duration_ms"] is None
        assert status["error"] == error
        assert status["current_step_index"] is None
        for endpoint in (url, f"{url}/result"):
            assert service.client.get(endpoint, headers={"Authorization": f"Bearer {api_keys['owner-b']}"}).status_code == 404
    assert service.client.get("/jobs/old-ok/result").raise_for_status().content == content
    assert service.client.get("/jobs/old-fail/result").status_code == 409


def test_upgrade_derives_only_known_job_times(service, monkeypatch):
    from pipeline import store

    normal, retried = submit(service.client), submit(service.client)
    worker = service.worker()
    for url in (normal, retried):
        service.wait_state(url, "COMPLETED")
    worker.terminate()
    worker.wait(timeout=10)
    monkeypatch.setattr(store, "DATA", service.data)
    with store.database() as db:
        db.execute("ALTER TABLE jobs DROP COLUMN started_at")
        db.execute("ALTER TABLE jobs DROP COLUMN finished_at")
        db.execute("ALTER TABLE steps DROP COLUMN progress_percent")
        db.execute("UPDATE steps SET attempts = 2 WHERE job_id = ?", (retried.split("/")[-1],))
    store.initialize()
    for url in (normal, retried):
        status = service.client.get(url).raise_for_status().json()
        step = status["step"]
        assert status["started_at"] == (step["started_at"] if url == normal else None)
        assert status["finished_at"] == step["finished_at"] and step["finished_at"] is not None
        assert status["duration_ms"] == (step["duration_ms"] if url == normal else None)
        assert step["progress_percent"] == 100


@pytest.mark.parametrize("version", ["2.1", "2.2"])
def test_upgrade_recovers_running_conversion_from_ordered_steps(service, monkeypatch, version):
    from pipeline import store

    url = submit(service.client, pipeline=CHAIN)
    job_id = url.rsplit("/", 1)[1]
    path = f"{job_id}.csv"
    service.api.terminate()
    service.api.wait(timeout=10)
    # Restore the old layout and seed its committed handoff on the isolated volume.
    with closing(sqlite3.connect(service.data / "jobs.sqlite3")) as db, db:
        old_start = "2026-01-01T00:00:00+00:00"
        old_handoff = "2026-01-01T00:00:01+00:00"
        if version == "2.2":
            db.execute("UPDATE steps SET input_file = ?, started_at = ? WHERE job_id = ?", (path, old_handoff, job_id))
            db.execute("UPDATE steps SET output_file = ?, started_at = ?, finished_at = ? WHERE job_id = ? AND position = 0",
                       (path, old_start, old_handoff, job_id))
        else:
            for column in ("input_file", "output_file", "started_at", "finished_at"):
                db.execute(f"ALTER TABLE steps DROP COLUMN {column}")
        db.execute("ALTER TABLE jobs DROP COLUMN started_at")
        db.execute("ALTER TABLE jobs DROP COLUMN finished_at")
        for column in ("input_format", "output_format", "progress_percent", "timeout_seconds", "deadline_at",
                       "deadline_boot", "deadline_elapsed", "expired_at_takeover"):
            db.execute(f"ALTER TABLE steps DROP COLUMN {column}")
        db.execute("ALTER TABLE jobs DROP COLUMN input_format")
        db.execute("ALTER TABLE jobs DROP COLUMN result_format")
        db.execute("UPDATE jobs SET state = 'PROCESSING' WHERE id = ?", (job_id,))
        db.execute("""
            UPDATE steps SET state = 'COMPLETED', attempts = 1, validated_bytes = ?, validated_type = 'csv'
            WHERE job_id = ? AND position = 0
        """, (len(CSV_A), job_id))
        db.execute("UPDATE steps SET state = 'RUNNING', attempts = 1 WHERE job_id = ? AND position = 1", (job_id,))

    monkeypatch.setattr(store, "DATA", service.data)
    store.initialize()
    migrated = stored_steps(service.data, job_id)
    service.start_api()  # Initializes the same volume a second time.
    assert stored_steps(service.data, job_id) == migrated
    validation, conversion = migrated
    assert all(s["deadline_at"] is None and s["timeout_seconds"] is None for s in migrated)
    assert (validation["input_file"], validation["output_file"], conversion["input_file"]) == (path, path, path)
    assert (validation["validated_type"], validation["validated_bytes"]) == ("csv", len(CSV_A))
    assert conversion["output_file"] is None
    assert (validation["input_format"], validation["output_format"], conversion["input_format"]) == ("csv", "csv", "csv")
    assert conversion["output_format"] is None
    if version == "2.1":
        assert all(row["started_at"] is None and row["finished_at"] is None for row in migrated)
    else:
        assert (validation["started_at"], validation["finished_at"], conversion["started_at"]) == (old_start, old_handoff, old_handoff)
    status = service.client.get(url).raise_for_status().json()
    assert status["steps"] == [step_status(VALIDATE, "COMPLETED", 1), step_status(CONVERT, "RUNNING", 1)]
    assert status["started_at"] == (old_start if version == "2.2" else None)
    assert status["steps"][0]["progress_percent"] == 100 and status["steps"][1]["progress_percent"] is None

    service.worker()
    done = service.wait_state(url, "COMPLETED")
    assert done["steps"] == [step_status(VALIDATE, "COMPLETED", 1), step_status(CONVERT, "COMPLETED", 2)]
    assert service.client.get(done["result_url"]).raise_for_status().json() == [{"sku": "SKU-A", "code": "0017"}]
    completed_validation, retried = stored_steps(service.data, job_id)
    assert completed_validation == validation
    assert retried["output_file"] == f"{job_id}.step-1.attempt-2.json"
    assert retried["output_format"] == "json"
    assert retried["started_at"] <= retried["finished_at"]


def large_upload(client, size):
    # Generate a chunked multipart body with exactly 'size' bytes in its CSV part.
    def body():
        yield (b'--abc\r\nContent-Disposition: form-data; name="pipeline"\r\n\r\n'
               + PIPELINE.encode() +
               b'\r\n--abc\r\nContent-Disposition: form-data; name="file"; filename="large.csv"'
               b'\r\nContent-Type: text/csv\r\n\r\n')
        header = b"product\n"
        yield header
        block = (b"x" * 999 + b"\n") * 64
        count, remainder = divmod(size - len(header), len(block))
        for _ in range(count):
            yield block
        yield block[:remainder]
        yield b"\r\n--abc--\r\n"

    request = client.build_request("POST", "/jobs", content=body(),
                                   headers={"Content-Type": "multipart/form-data; boundary=abc"})
    assert "Content-Length" not in request.headers
    return client.send(request)


def peak_mib(pid):
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmHWM:"):
            return int(line.split()[1]) / 1024
    raise AssertionError("Missing Linux process peak RSS")


def test_exact_limit_and_memory(service):
    idle_peak = peak_mib(service.api.pid)
    accepted = large_upload(service.client, 100_000_000)
    assert accepted.status_code == 202, accepted.text
    worker = service.worker()
    status = service.wait_state(accepted.json()["status_url"], "COMPLETED")
    with service.client.stream("GET", status["result_url"]) as download:
        download.raise_for_status()
        assert sum(map(len, download.iter_bytes())) > 100_000_000
    print(f"100 MB peak RSS: API {peak_mib(service.api.pid):.1f} MiB, "
          f"supervisor {peak_mib(worker.pid):.1f} MiB, "
          f"file child {service.file_peak_mib(status['id']):.1f} MiB (API pre-upload peak {idle_peak:.1f} MiB)")


def test_over_limit_without_content_length(service):
    rejected = large_upload(service.client, 100_000_001)
    assert rejected.status_code == 413, rejected.text
    assert_queue_empty(service)
