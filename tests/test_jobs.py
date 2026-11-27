import errno
import fcntl
import signal
import sqlite3
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import httpx
import pytest

PIPELINE = '{"pipeline":[{"step":"convert","params":{"output_format":"json"}}]}'
CSV_A = b"sku,code\nSKU-A,0017\n"
CSV_B = b"sku,code\nSKU-B,0042\n"


def upload(client, csv=CSV_A, filename="inventory.csv", pipeline=PIPELINE):
    return client.post("/jobs", files={
        "file": (filename, csv, "text/csv"),
        "pipeline": (None, pipeline),
    })


def submit(client, csv=CSV_A):
    response = upload(client, csv)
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


def test_two_clients(service):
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
    worker.send_signal(signal.SIGCONT)
    assert result(service, first) == [{"sku": "SKU-A", "code": "0017"}]
    assert result(service, second) == [{"sku": "SKU-B", "code": "0042"}]


def test_api_death_after_acceptance(service):
    url = submit(service.client, b'item,note\r\n"tea, green","first\nsecond"\r\n')
    service.api.kill()
    service.api.wait(timeout=10)
    worker = service.worker("after-write")
    service.wait_stopped(worker)  # Conversion ran while the API was dead.
    worker.send_signal(signal.SIGCONT)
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
    partial = service.data / f"{job_id}.attempt-1.json"
    monkeypatch.setattr(worker.store, "DATA", service.data)
    finish = worker.store.finish

    def fail_during_write(source, output):
        assert output == partial
        output.write_bytes(b'[{"sku":')
        raise OSError(errno.ENOSPC, "No space left on device")

    def finish_after_cleanup(db, job_id, *, error):
        if partial.exists():
            raise sqlite3.OperationalError("Failure update attempted while partial output still exists")
        finish(db, job_id, error=error)

    monkeypatch.setattr(worker, "convert", fail_during_write)
    monkeypatch.setattr(worker.store, "finish", finish_after_cleanup)
    # Stop the real worker when it polls an empty queue after handling the job.
    with patch.object(worker.time, "sleep", side_effect=KeyboardInterrupt), pytest.raises(KeyboardInterrupt):
        worker.run()

    assert not partial.exists()
    status = service.client.get(url).raise_for_status().json()
    assert status["state"] == status["step"]["state"] == "FAILED"
    assert "No space left on device" in status["step"]["error"]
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
        db.execute("INSERT INTO steps(job_id, definition) VALUES ('old', '{}')")
    store.initialize()
    assert store.lookup("old", "owner-a") is None
    with store.database() as db:
        assert db.execute("SELECT owner_id FROM jobs WHERE id = 'old'").fetchone()[0] is None
    store.enqueue("new", "owner-a", "new.csv", "a.csv", 22)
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
    accepted = large_upload(service.client, 100_000_000)
    assert accepted.status_code == 202, accepted.text
    worker = service.worker()
    status = service.wait_state(accepted.json()["status_url"], "COMPLETED")
    with service.client.stream("GET", status["result_url"]) as download:
        download.raise_for_status()
        assert sum(map(len, download.iter_bytes())) > 100_000_000
    print(f"100 MB peak RSS: API {peak_mib(service.api.pid):.1f} MiB, "
          f"worker {peak_mib(worker.pid):.1f} MiB")


def test_over_limit_without_content_length(service):
    rejected = large_upload(service.client, 100_000_001)
    assert rejected.status_code == 413, rejected.text
    assert_queue_empty(service)
