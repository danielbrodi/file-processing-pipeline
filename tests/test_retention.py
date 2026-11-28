import gzip
import json
import signal
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import httpx
import pytest

from pipeline import retention, store
from tests.conftest import until
from tests.test_archives import extract, zipped
from tests.test_jobs import CSV_A, stored_steps, submit, upload
from tests.test_transforms import PRODUCTS, TEA, convert_to, submit as submit_file, validate_as

BASE = 2_000_000_000


def clock(service, seconds):
    new = service.data / "clock.new"
    new.write_text(str(BASE + seconds))
    new.replace(service.data / "clock")


@pytest.fixture
def timed(service, monkeypatch):
    service.api.terminate()
    service.api.wait(timeout=10)
    monkeypatch.setattr(store, "DATA", service.data)
    monkeypatch.setenv("PIPELINE_RESULT_RETENTION_SECONDS", "30")
    monkeypatch.setenv("PIPELINE_INTERMEDIATE_RETENTION_SECONDS", "10")
    clock(service, 0)
    service.start_api("tests.retention_service:app")
    return service


def file_record(path):
    with store.database() as db:
        return db.execute("SELECT * FROM files WHERE path = ?", (path,)).fetchone()


@pytest.mark.parametrize("fmt,data", [
    ("csv", b'sku,label\r\n0017,"green, tea"\r\n'),
    ("json", b'[ { "sku": "0017", "label": "green tea" } ]\n'),
])
def test_standalone_validation_retains_original_upload(timed, api_keys, fmt, data):
    url = submit_file(timed, data, fmt, [validate_as(fmt)])
    timed.start("tests.retention_service")
    done = timed.wait_state(url, "COMPLETED")
    step, = done["steps"]
    assert step["step"] == "validate" and step["state"] == "COMPLETED"
    stored, = stored_steps(timed.data, done["id"])
    assert stored["input_file"] == stored["output_file"] == f"{done['id']}.{fmt}"
    assert (stored["validated_type"], stored["validated_bytes"]) == (fmt, len(data))
    result = done["result_url"]
    clock(timed, 29)
    assert timed.client.get(result).raise_for_status().content == data
    other_owner = {"Authorization": f"Bearer {api_keys['owner-b']}"}
    assert timed.client.get(result, headers=other_owner).status_code == 404
    clock(timed, 30)
    assert timed.client.get(result).status_code == 410


def test_contacts_retention_and_metadata(timed, api_keys):
    service = timed
    examples = Path(__file__).resolve().parents[1] / "examples"
    data = (examples / "contacts.csv").read_bytes()
    steps = json.loads((examples / "contacts-gzip.json").read_text())["pipeline"]
    url = submit_file(service, data, "csv", steps)
    service.start("tests.retention_service")
    done = service.wait_state(url, "COMPLETED")
    job_id = done["id"]
    with store.database() as db:
        files = db.execute("""SELECT f.* FROM files f JOIN job_files u ON u.file_id = f.id
                              WHERE job_id = ? ORDER BY f.id""", (job_id,)).fetchall()
    assert len(files) == 4 and len({f["id"] for f in files}) == 4
    original, _, _, result = files
    assert original["original_name"] == "products.csv" and original["bytes"] == len(data)
    assert [f["content_type"] for f in files] == ["text/csv", "text/csv", "application/json", "application/gzip"]
    assert all(f["created_at"] and f["bytes"] > 0 for f in files)
    assert all(s["result_url"] for s in done["steps"])
    clock(service, 10)
    until(lambda: all(file_record(f["path"])["state"] == "DELETED" for f in files[:3]))
    assert all(not (service.data / f["path"]).exists() for f in files[:3])
    expected = datetime.fromtimestamp(BASE + 30, UTC).isoformat()
    assert result["expires_at"] == BASE + 30 and done["result_expires_at"] == expected
    clock(service, 29.9)
    response = service.client.get(url + "/result").raise_for_status()
    assert len(response.content) == result["bytes"] and len(json.loads(gzip.decompress(response.content))) == 2
    clock(service, 30)
    status = service.client.get(url).json()
    assert status == {**done, "result_url": None,
                      "steps": [{**s, "result_url": None} for s in done["steps"]]}
    assert service.client.get(url + "/result").status_code == 410
    headers = {"Authorization": f"Bearer {api_keys['owner-b']}"}
    assert service.client.get(url + "/result", headers=headers).status_code == 404
    until(lambda: file_record(result["path"])["state"] == "DELETED")
    assert not (service.data / result["path"]).exists()


@pytest.mark.parametrize("endpoint", ["/result", "/steps/0/result"])
def test_admitted_download_finishes_across_unlink(timed, endpoint):
    service = timed
    contents = b"sku\n" + b"tea\n" * 100_000
    url = submit_file(service, zipped([("items.csv", contents)]), "zip", [extract("csv"), validate_as("csv")])
    service.start("tests.retention_service")
    status = service.wait_state(url, "COMPLETED")
    extracted, validated = stored_steps(service.data, status["id"])
    path = extracted["output_file"]
    assert path == validated["input_file"] == validated["output_file"]
    response = service.client.get(url + "/result", headers={"Range": "bytes=1-7"})
    assert response.status_code == 206 and response.content == contents[1:8]
    assert response.headers["Content-Disposition"] == f'attachment; filename="{status["id"]}.csv"'
    pause = service.data / "pause-download"
    pause.touch()
    with ThreadPoolExecutor(1) as pool:
        ongoing = pool.submit(service.client.get, url + endpoint)
        try:
            until((service.data / "body-started").exists)
            clock(service, 30)
            until(lambda: file_record(path)["state"] == "DELETED")
            assert not (service.data / path).exists()
            assert service.client.get(url + endpoint).status_code == 410
        finally:
            pause.unlink()
        assert ongoing.result().raise_for_status().content == contents


@pytest.mark.parametrize("point,kill", [("upload", False), ("rename", False), ("upload", True), ("rename", True)])
def test_pre_enqueue_upload_survives_cleanup(timed, point, kill):
    service = timed
    (service.data / ("pause-" + point)).touch()
    with ThreadPoolExecutor(1) as pool:
        request = pool.submit(upload, service.client)
        try:
            service.wait_stopped(service.api)
            suffix = ".upload" if point == "upload" else ".csv"
            path, = service.data.glob("*" + suffix)
            service.start("tests.retention_service")
            # Cleanup saw the reservation and was refused the in-flight upload's stripe.
            until(lambda: file_record(path.name)["cleanup_at"] > BASE)
            assert path.exists()
            if kill:
                service.api.kill()
                service.api.wait(timeout=10)
            else:
                service.api.send_signal(signal.SIGCONT)
        finally:
            if service.api.poll() is None:
                service.api.send_signal(signal.SIGCONT)
        if kill:
            with pytest.raises(httpx.TransportError):
                request.result()
            clock(service, 3)
            until(lambda: file_record(path.name)["state"] == "DELETED")
            assert not path.exists()
            with store.database() as db:
                assert db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0
        else:
            response = request.result()
            assert response.status_code == 202
            done = service.wait_state(response.json()["status_url"], "COMPLETED")
            assert service.client.get(done["result_url"]).json() == [{"sku": "SKU-A", "code": "0017"}]


@pytest.mark.parametrize("point", ["before-unlink", "after-unlink"])
def test_replay_deletion_intent_and_process_queued_job(timed, point):
    service = timed
    path = service.data / "interrupt.csv"
    path.write_bytes(CSV_A)
    with store.database() as db:
        retention.reserve(db, path.name)
        db.execute("UPDATE files SET cleanup_at = 0 WHERE path = ?", (path.name,))
    queued = submit(service.client)
    worker = service.start("tests.retention_service", point)
    service.wait_stopped(worker)
    assert file_record(path.name)["state"] == "DELETING"
    assert path.exists() == (point == "before-unlink")
    assert (service.data / (queued.split("/")[-1] + ".csv")).exists()
    worker.kill()
    worker.wait(timeout=10)
    service.start("tests.retention_service")
    done = service.wait_state(queued, "COMPLETED")
    assert service.client.get(done["result_url"]).raise_for_status().json()[0]["code"] == "0017"
    assert file_record(path.name)["state"] == "DELETED" and not path.exists()


def test_cleanup_batch_yields_to_queued_job(service, monkeypatch):
    monkeypatch.setattr(store, "DATA", service.data)
    with store.database() as db:
        for i in range(80):
            name = f"abandoned-{i}.csv"
            (service.data / name).write_bytes(CSV_A)
            retention.reserve(db, name)
    url = submit(service.client)
    worker = service.worker("after-claim")
    service.wait_stopped(worker)
    remaining = list(service.data.glob("abandoned-*.csv"))
    assert len(remaining) == 80 - 32
    assert service.client.get(url).json()["state"] == "PROCESSING"
    service.continue_stopped(worker)
    assert service.wait_state(url, "COMPLETED")["result_url"]
    until(lambda: not list(service.data.glob("abandoned-*.csv")))


def test_waiting_upload_leaves_api_responsive(timed):
    service = timed
    first = submit(service.client)
    with ThreadPoolExecutor(1) as pool:
        with retention.upload_guard(service.data, "00", exclusive=True):
            (service.data / "fixed-id").touch()
            pending = pool.submit(upload, service.client)
            until((service.data / "waiting-for-guard").exists)
            response = service.client.get(first, timeout=2).raise_for_status()
            assert response.json()["state"] == "PENDING" and not pending.done()
        assert pending.result().status_code == 202


def test_upgrade_shared_results_and_historical_orphans(timed):
    service = timed
    service.api.terminate()
    service.api.wait(timeout=10)
    shared = service.data / "shared.csv"
    shared.write_bytes(CSV_A)
    job_id = "a" * 32
    archive_dir = service.data / job_id
    archive_dir.mkdir()
    abandoned = [service.data / f"{job_id}.attempt-2.json", service.data / f"{job_id}.step-1.attempt-1.json",
                 archive_dir / "step-0.attempt-1.csv", service.data / f"{job_id}.upload"]
    for path in abandoned:
        path.write_bytes(b"abandoned")
    unrelated = service.data / "unmanaged.json"
    unrelated.touch()
    with store.database() as db:
        db.execute("DROP TABLE job_files")
        db.execute("DROP TABLE files")
        db.execute("DROP TABLE retention_setup")
        db.execute("DROP INDEX unindexed_jobs")
        for col in ("files_indexed", "result_expires"):
            db.execute(f"ALTER TABLE jobs DROP COLUMN {col}")
        for job, finished in (("unknown-time", None), ("known-time", datetime.fromtimestamp(BASE - 86400, UTC).isoformat())):
            db.execute("""INSERT INTO jobs(id,owner_id,input_file,original_name,input_bytes,state,result_file,
                       input_format,result_format,finished_at) VALUES (?,'owner-a',?,'original.csv',?,
                       'COMPLETED',?,'csv','csv',?)""", (job, shared.name, len(CSV_A), shared.name, finished))
            db.execute("""INSERT INTO steps(job_id,position,definition,state,attempts,input_file,output_file,
                       input_format,output_format) VALUES (?,0,?,'COMPLETED',1,?,?,'csv','csv')""",
                       (job, json.dumps(validate_as("csv")), shared.name, shared.name))
    service.start_api("tests.retention_service:app")
    url = "/jobs/unknown-time"
    status = service.client.get(url).raise_for_status().json()
    assert status["result_expires_at"] == datetime.fromtimestamp(BASE + 86400, UTC).isoformat()
    assert service.client.get("/jobs/known-time/result").status_code == 410
    with store.database() as db:
        assert db.execute("SELECT COUNT(*) FROM files WHERE path = ?", (shared.name,)).fetchone()[0] == 1
        assert db.execute("SELECT COUNT(*) FROM job_files WHERE file_id = ?", (file_record(shared.name)["id"],)).fetchone()[0] == 2
    clock(service, 86400 - 1)
    service.api.terminate()
    service.api.wait(timeout=10)
    service.start_api("tests.retention_service:app")
    assert service.client.get(url).json() == status
    service.start("tests.retention_service")
    until(lambda: all(not path.exists() for path in abandoned))
    assert unrelated.exists() and service.client.get(url + "/result").content == CSV_A
    clock(service, 86400)
    assert service.client.get(url + "/result").status_code == 410
    until(lambda: file_record(shared.name)["state"] == "DELETED")
    assert unrelated.exists() and not shared.exists()


def test_cancelled_paused_writer_defers_cleanup_until_worker_exit(service, monkeypatch):
    monkeypatch.setattr(store, "DATA", service.data)
    url = submit(service.client)
    writer = service.worker("after-write")
    service.wait_stopped(writer)
    job_id = url.split("/")[-1]
    original = service.data / f"{job_id}.csv"
    output = service.data / f"{job_id}.step-0.attempt-1.json"
    assert service.client.post(url + "/cancel").json()["state"] == "CANCELLED"
    standby = service.worker()
    lock = service.data / "worker.lock"
    until(lambda: any(fd.resolve() == lock for fd in Path(f"/proc/{standby.pid}/fd").iterdir()))
    assert standby.poll() is None and original.exists() and output.exists()
    assert service.client.get(url + "/result").status_code == 409
    writer.kill()
    writer.wait(timeout=10)
    until(lambda: file_record(output.name)["state"] == "DELETED")
    assert not output.exists() and not original.exists()
    assert service.client.get(url).json()["step"]["attempts"] == 1


def test_restart_retains_intermediate_and_reclaims_interrupted_attempt(timed):
    service = timed
    url = submit_file(service, PRODUCTS, "json", [TEA, convert_to("csv")])
    writer = service.worker("after-write")
    service.wait_stopped(writer)
    job_id = url.split("/")[-1]
    intermediate = f"{job_id}.step-0.attempt-1.json"
    attempt = f"{job_id}.step-1.attempt-1.csv"
    assert (service.data / attempt).is_file()
    for path in (job_id + ".json", intermediate, attempt):
        assert file_record(path)["cleanup_at"] is None
    assert service.client.get(url + "/steps/1/result").status_code == 409
    assert service.client.get(url).json()["steps"][1]["result_url"] is None
    clock(service, 7 * 86400)
    writer.kill()
    writer.wait(timeout=10)
    service.start("tests.retention_service")
    done = service.wait_state(url, "COMPLETED")
    assert [s["attempts"] for s in done["steps"]] == [1, 2]
    assert service.client.get(done["result_url"]).text.splitlines() == ["sku,label", "0017,GREEN"]
    until(lambda: file_record(attempt)["state"] == "DELETED")
    assert service.client.get(done["steps"][0]["result_url"]).raise_for_status().json() == [{"sku": "0017", "label": "GREEN"}]
    clock(service, 7 * 86400 + 10)
    until(lambda: file_record(intermediate)["state"] == "DELETED")
    assert not (service.data / attempt).exists() and not (service.data / intermediate).exists()


def test_unreadable_inventory_does_not_block_queue(service, monkeypatch):
    from pipeline import cleanup, worker

    url = submit(service.client)
    monkeypatch.setattr(store, "DATA", service.data)

    def unreadable(_):
        yield None
        raise PermissionError("cannot list historical directory")

    monkeypatch.setattr(cleanup, "legacy_entries", unreadable)
    with patch.object(worker.supervisor.time, "sleep", side_effect=KeyboardInterrupt), pytest.raises(KeyboardInterrupt):
        worker.run()
    assert service.client.get(url + "/result").raise_for_status().json()[0]["code"] == "0017"
    with store.database() as db:
        assert db.execute("SELECT scanned FROM retention_setup").fetchone()[0] == 0
