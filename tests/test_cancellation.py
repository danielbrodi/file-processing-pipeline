import json
from datetime import datetime, timedelta

import httpx
import pytest

from pipeline import store
from pipeline.progress import AttemptProgress
from tests.conftest import until
from tests.test_archives import GZIP, extract, zipped
from tests.test_transforms import convert_to, submit as submit_file, transform, validate_as
from tests.test_jobs import CHAIN, CSV_A, CSV_B, result, stored_steps, submit


def test_cancel_before_claim_is_owner_scoped_and_idempotent(service, api_keys):
    client = service.client
    url = submit(client, pipeline=CHAIN)
    endpoint = url + "/cancel"
    with httpx.Client(base_url=client.base_url) as other:
        assert other.post(endpoint).status_code == 401
        for key, code in (("invalid", 401), (api_keys["owner-b"], 404)):
            assert other.post(endpoint, headers={"Authorization": f"Bearer {key}"}).status_code == code
    assert client.post("/jobs/missing/cancel").status_code == 404
    status = client.post(endpoint).raise_for_status().json()
    assert status["state"] == "CANCELLED"
    assert status["result_url"] is status["current_step_index"] is status["error"] is None
    assert status["started_at"] is status["duration_ms"] is None
    assert utc(status["created_at"]) <= utc(status["finished_at"])
    for step in status["steps"]:
        assert step["state"] == "SKIPPED" and step["attempts"] == 0
        assert all(step[k] is None for k in ("started_at", "finished_at", "duration_ms", "progress_percent", "error"))
    assert client.post(endpoint).raise_for_status().json() == status
    assert client.get(url + "/result").status_code == 409
    second = submit(client, CSV_B)
    service.worker()
    assert result(service, second) == [{"sku": "SKU-B", "code": "0042"}]
    assert client.get(url).json() == status


def utc(value):
    timestamp = datetime.fromisoformat(value)
    assert timestamp.utcoffset() == timedelta(0)
    return timestamp


@pytest.mark.parametrize("cancel_first", [True, False], ids=["cancel-first", "publish-first"])
def test_cancel_races_publication(service, cancel_first, monkeypatch):
    client = service.client
    url = submit(client, pipeline=CHAIN)
    job_id = url.split("/")[-1]
    worker = service.worker("after-write")
    service.wait_stopped(worker)
    artifact = service.data / f"{job_id}.step-1.attempt-1.json"
    assert artifact.is_file() and client.get(url + "/result").status_code == 409
    assert (service.data / f"{job_id}.csv").read_bytes() == CSV_A
    previous, running = client.get(url).json()["steps"]
    assert previous["progress_percent"] == 100
    if cancel_first:
        status = client.post(url + "/cancel").raise_for_status().json()
        assert status["state"] == "CANCELLED" and status["result_url"] is None
        assert status["error"] is status["current_step_index"] is None
        finished = status["steps"][1]
        assert finished["state"] == "SKIPPED" and finished["attempts"] == 1
        assert finished["started_at"] == running["started_at"]
        assert finished["progress_percent"] == running["progress_percent"] and finished["error"] is None
        assert finished["finished_at"] == status["finished_at"] and finished["duration_ms"] >= 0
        service.continue_stopped(worker)
        until(lambda: not artifact.exists())
        assert client.get(url + "/result").status_code == 409
        monkeypatch.setattr(store, "DATA", service.data)
        with store.database() as db, pytest.raises(store.InactiveAttempt):
            store.fail(db, job_id, 1, 1, "late write failure")
        saved = store.lookup(job_id, "owner-a")
        assert saved["result_file"] is None and stored_steps(service.data, job_id)[1]["output_file"] is None
    else:
        service.continue_stopped(worker)
        status = service.wait_state(url, "COMPLETED")
        assert client.post(url + "/cancel").status_code == 409
        assert client.get(status["result_url"]).raise_for_status().json() == [{"sku": "SKU-A", "code": "0017"}]
        assert status["steps"][1]["progress_percent"] == 100
    assert client.get(url).json() == status
    assert status["steps"][0] == previous
    assert utc(status["started_at"]) == utc(previous["started_at"])
    elapsed = utc(status["finished_at"]) - utc(status["started_at"])
    assert status["duration_ms"] == elapsed // timedelta(milliseconds=1)
    assert client.get(previous["result_url"]).raise_for_status().content == CSV_A


def test_cancel_during_conversion_accepts_another_upload(service, monkeypatch):
    monkeypatch.setenv("PIPELINE_FILE_WORKERS", "1")
    client = service.client
    contents = b"a,b\n" + b"abc,def\n" * 100_000
    url = submit(client, contents)
    worker = service.worker("during-work")
    service.wait_stopped(worker)
    status = client.get(url).raise_for_status().json()
    job_id = status["id"]
    assert status["state"] == "PROCESSING" and status["current_step_index"] == 0
    assert status["step"] == status["steps"][0]
    assert 0 < status["step"]["progress_percent"] < 99
    assert status["duration_ms"] >= 0 and status["finished_at"] is None
    assert client.get(url + "/result").status_code == 409
    queued = submit(client, CSV_B)
    assert client.get(queued).json()["state"] == "PENDING"
    cancelled = client.post(url + "/cancel").raise_for_status().json()
    assert cancelled["step"]["progress_percent"] == status["step"]["progress_percent"]
    service.continue_stopped(worker)
    assert result(service, queued) == [{"sku": "SKU-B", "code": "0042"}]
    assert 0 < int((service.data / "bytes-at-stop").read_text()) < len(contents)
    assert not list(service.data.glob(f"{job_id}.*.attempt-*"))
    assert client.get(url).json() == cancelled and client.get(url + "/result").status_code == 409
    events = [json.loads(line) for line in (service.data / "events.jsonl").read_text().splitlines()]
    assert [e["event"] for e in events if e["job_id"] == job_id] == [
        "job_accepted", "step_started", "job_cancelled", "attempt_stopped"
    ]


@pytest.mark.parametrize("operation", ["validate", "transform", "compress", "decompress"])
def test_cancel_at_measured_progress_in_each_stream(service, operation):
    contents = b"a,b\n" + b"abc,def\n" * 100_000
    data, fmt = contents, "csv"
    if operation == "validate":
        steps = [validate_as("csv"), convert_to("json")]
    elif operation == "transform":
        data = b"[" + b'{"a":"abc"},' * 40_000 + b'{"a":"end"}]'
        fmt, steps = "json", [transform(select_columns=["a"]), convert_to("csv")]
    elif operation == "compress":
        steps = [GZIP]
    else:
        data, fmt, steps = zipped([("data.csv", contents)]), "zip", [extract("csv"), convert_to("json")]
    total = len(contents) if operation == "decompress" else len(data)
    url = submit_file(service, data, fmt, steps)
    worker = service.worker("during-work")
    service.wait_stopped(worker)
    status = service.client.get(url).json()
    # The test clock first permits an interior write at 64 KiB of input or expanded ZIP data.
    assert status["steps"][0]["progress_percent"] == 65536 * 100 // total
    stopped = service.client.post(url + "/cancel").raise_for_status().json()
    assert [s["attempts"] for s in stopped["steps"]] == [1] + [0] * (len(steps) - 1)
    assert all(s["state"] == "SKIPPED" for s in stopped["steps"])
    assert all(s["started_at"] is s["finished_at"] is None for s in stopped["steps"][1:])
    second = submit(service.client)
    service.continue_stopped(worker)
    assert result(service, second) == [{"sku": "SKU-A", "code": "0017"}]
    assert 65536 < int((service.data / "bytes-at-stop").read_text()) < total
    job_id = stopped["id"]
    until(lambda: not (service.data / f"{job_id}.{fmt}").exists())
    assert not list(service.data.rglob(f"{job_id}.*.attempt-*"))
    assert not list((service.data / job_id).glob("step-*"))
    assert service.client.get(url + "/result").status_code == 409


def test_progress_throttles_database_access(monkeypatch):
    calls = []
    monkeypatch.setattr(store, "check_attempt", lambda step, percent: calls.append((now, percent)))
    now = 0
    progress = AttemptProgress(None, clock=lambda: now)
    progress.total = 40_000
    for tick in range(40_001):
        now = tick / 10_000
        progress.checkpoint(1)
    assert len(calls) <= 17
    assert all(b[0] - a[0] >= 0.25 for a, b in zip(calls, calls[1:]))
    writes = [(t, p) for t, p in calls if p is not None]
    assert [p for _, p in writes] == [0, 25, 50, 75, 99]
    assert all(b[0] - a[0] >= 1 for a, b in zip(writes, writes[1:]))


@pytest.mark.parametrize("limit", [1, 3])
def test_configurable_interruption_budget(service, monkeypatch, limit):
    monkeypatch.setenv("PIPELINE_MAX_STEP_ATTEMPTS", str(limit))
    csv = CSV_A if limit == 1 else CSV_A + b"SKU-B,0042\n" * 25_000
    url = submit(service.client, csv)
    interruptions = 1 if limit == 1 else 2
    for attempt in range(1, interruptions + 1):
        point = "during-work" if limit == 3 and attempt == 1 else "after-claim"
        worker = service.worker(point)
        service.wait_stopped(worker)
        current = service.client.get(url).json()
        assert current["step"]["attempts"] == attempt
        if attempt == 1:
            first_start = current["started_at"]
            assert first_start == current["step"]["started_at"]
            if limit == 3:
                assert current["step"]["progress_percent"] > 0
        else:
            assert current["step"]["progress_percent"] == 0
            assert current["started_at"] == first_start < current["step"]["started_at"]
        worker.kill()
        worker.wait(timeout=10)
    service.worker()
    if limit == 1:
        status = service.wait_state(url, "FAILED")
        assert status["error"] == status["step"]["error"] == "Conversion interrupted after 1 attempt"
        assert status["step"]["attempts"] == 1 and status["step"]["finished_at"] == status["finished_at"]
        assert service.client.post(url + "/cancel").status_code == 409
        assert service.client.get(url + "/result").status_code == 409
    else:
        rows = result(service, url)
        assert len(rows) == 25_001 and rows[0]["code"] == "0017" and rows[-1]["code"] == "0042"
        assert service.client.get(url).json()["step"]["attempts"] == 3


@pytest.mark.parametrize("value", ["0", "-1", "1.5"])
def test_invalid_attempt_budget_stops_worker(service, monkeypatch, value):
    monkeypatch.setenv("PIPELINE_MAX_STEP_ATTEMPTS", value)
    url = submit(service.client)
    assert service.worker().wait(timeout=10) != 0
    assert service.client.get(url).json()["state"] == "PENDING"
