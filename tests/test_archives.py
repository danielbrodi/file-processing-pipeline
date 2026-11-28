import gzip
import io
import json
import zipfile
from pathlib import Path
from unittest.mock import patch

import pytest

from pipeline import archives
from tests.test_jobs import CSV_A, peak_mib, stored_steps
from tests.test_transforms import convert_to, download, post, submit

GZIP = {"step": "compress", "params": {"algorithm": "gzip"}}


def extract(fmt):
    return {"step": "decompress", "params": {"algorithm": "zip", "output_format": fmt}}


def zipped(entries, method=zipfile.ZIP_DEFLATED):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", method) as archive:
        for name, data in entries:
            archive.writestr(name, data)
    return buffer.getvalue()


def test_contacts_pipeline_recovers_unpublished_gzip(service):
    examples = Path(__file__).resolve().parents[1] / "examples"
    contacts = (examples / "contacts.csv").read_bytes()
    steps = json.loads((examples / "contacts-gzip.json").read_bytes())["pipeline"]
    url = submit(service, contacts, "csv", steps)
    job_id = url.rsplit("/", 1)[1]
    worker = service.worker("after-gzip-write")
    service.wait_stopped(worker)
    before = stored_steps(service.data, job_id)
    assert (service.data / job_id / "step-3.attempt-1.json.gz").is_file()
    assert before[3]["output_file"] is None
    assert before[3]["input_file"] == before[2]["output_file"]
    assert service.client.get(url).json()["current_step_index"] == 3
    assert service.client.get(url + "/result").status_code == 409
    worker.kill()
    worker.wait(timeout=10)
    service.worker()
    payload = gzip.decompress(download(service, url, "json.gz").content)
    assert json.loads(payload) == [
        {"name": "Ada", "email": "ada@example.net"}, {"name": "Lee, Jo", "email": "jo@example.net"}
    ]
    after = stored_steps(service.data, job_id)
    assert after[:3] == before[:3]
    assert (after[3]["attempts"], after[3]["output_file"]) == (2, f"{job_id}/step-3.attempt-2.json.gz")


def test_extract_regular_member_and_windows_archive(service):
    service.worker()
    for method in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED):
        data = zipped([("export/", b""), ("export/products.csv", CSV_A)], method)
        url = submit(service, data, "zip", [extract("csv")])
        assert download(service, url, "csv").content == CSV_A
        job_id = url.rsplit("/", 1)[1]
        output = stored_steps(service.data, job_id)[0]["output_file"]
        assert output == f"{job_id}/step-0.attempt-1.csv"

    # Produced with Windows PowerShell Compress-Archive on the inventory folder.
    fixture = Path(__file__).parent / "fixtures" / "powershell-inventory.zip"
    url = submit(service, fixture.read_bytes(), "zip", [extract("csv")])
    assert download(service, url, "csv").content == b"sku,code\r\nSKU-A,0017\r\n"


def test_conversion_retries_from_extracted_json(service):
    data = zipped([("nested/data.json", b'[{"code":"0017"}]')])
    url = submit(service, data, "zip", [extract("json"), convert_to("csv"), GZIP])
    worker = service.worker("after-claim")
    service.wait_stopped(worker)
    job_id = url.rsplit("/", 1)[1]
    member, convert, _ = stored_steps(service.data, job_id)
    assert member["output_file"] == convert["input_file"] == f"{job_id}/step-0.attempt-1.json"
    assert member["output_format"] == convert["input_format"] == "json"
    worker.kill()
    worker.wait(timeout=10)
    service.worker()
    assert gzip.decompress(download(service, url, "csv.gz").content) == b"code\r\n0017\r\n"
    recovered = stored_steps(service.data, job_id)
    assert recovered[0] == member
    assert [step["attempts"] for step in recovered] == [1, 2, 1]


def test_extract_failure_and_admission(service):
    good = zipped([("data.csv", CSV_A)])
    assert post(service, b"plain text", "zip", [extract("csv")]).status_code == 415
    for steps in ([GZIP], [extract("xml")], [extract("csv"), convert_to("csv")], [extract("csv"), GZIP, convert_to("json")]):
        assert post(service, good, "zip", steps).status_code == 422
    service.worker()
    for data, reason in (
        (zipped([]), "exactly one"), (zipped([("folder/", b"")]), "exactly one"),
        (zipped([("a.csv", CSV_A), ("b.csv", CSV_A)]), "exactly one"),
        (zipped([("a.json", b"[]")]), ".csv"),
        (zipped([("a.csv", b"bad,bad\n")]), "unique"),
        (good[:-12], "end record"),
    ):
        url = submit(service, data, "zip", [extract("csv"), convert_to("json")])
        status = service.wait_state(url, "FAILED")
        failed, skipped = status["steps"]
        assert failed["state"] == "FAILED" and reason in failed["error"]
        assert (skipped["state"], skipped["attempts"]) == ("SKIPPED", 0)
        assert status["result_url"] is None and service.client.get(url + "/result").status_code == 409
        assert not list((service.data / status["id"]).glob("*"))


def test_expansion_limit_and_cleanup_order(service, monkeypatch):
    from pipeline import worker

    limit = archives.CHUNK_BYTES + 8
    monkeypatch.setenv("PIPELINE_MAX_EXPANDED_BYTES", str(limit))
    monkeypatch.setattr(worker.store, "DATA", service.data)
    contents = b"sku\n" + b"1" * (limit - 4)
    exact = submit(service, zipped([("list.csv", contents)]), "zip", [extract("csv")])
    oversized = zipped([("list.csv", contents + b"2")])
    assert len(oversized) < limit
    over = submit(service, oversized, "zip", [extract("csv"), convert_to("json")])
    partial = service.data / over.rsplit("/", 1)[1] / "step-0.attempt-1.csv"
    extract_zip, fail = archives.extract_zip, worker.store.fail

    def observe_partial(source, destination, fmt, cap, progress):
        try:
            extract_zip(source, destination, fmt, cap, progress)
        except ValueError:
            assert destination == partial and partial.stat().st_size == archives.CHUNK_BYTES
            raise

    def fail_after_cleanup(db, job_id, position, attempt, error, failure_code):
        assert not partial.exists()
        fail(db, job_id, position, attempt, error, failure_code)

    monkeypatch.setattr(archives, "extract_zip", observe_partial)
    monkeypatch.setattr(worker.store, "fail", fail_after_cleanup)
    with patch.object(worker.supervisor.time, "sleep", side_effect=KeyboardInterrupt), pytest.raises(KeyboardInterrupt):
        worker.run()
    assert download(service, exact, "csv").content == contents
    status = service.wait_state(over, "FAILED")
    assert str(limit) in status["steps"][0]["error"]
    assert status["steps"][1]["state"] == "SKIPPED"
    assert service.client.get(over + "/result").status_code == 409 and not partial.exists()


def test_catalog_bound_before_opening_zipfile(tmp_path):
    source = tmp_path / "directories.zip"
    with zipfile.ZipFile(source, "w") as archive:
        for index in range(1200):
            archive.mkdir(f"directory-{index}/")
    with patch.object(zipfile, "ZipFile", side_effect=AssertionError("unbounded catalog opened")):
        with pytest.raises(ValueError, match="catalog exceeds"):
            archives.extract_zip(source, tmp_path / "out.csv", "csv", 100000000)


def test_large_zip_memory(service, tmp_path):
    idle_peak = peak_mib(service.api.pid)
    path = tmp_path / "input.zip"
    block = (b"x" * 999 + b"\n") * 64
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive, archive.open("data.csv", "w") as member:
        member.write(b"value\n")
        for _ in range(1000):
            member.write(block)
    with path.open("rb") as source:
        url = submit(service, source, "zip", [extract("csv")])
    worker = service.worker()
    done = service.wait_state(url, "COMPLETED")
    with service.client.stream("GET", done["result_url"]) as response:
        response.raise_for_status()
        assert sum(map(len, response.iter_bytes())) == 64000006
    print(f"{path.stat().st_size} ZIP bytes, 64,000,006 extracted: "
          f"API {peak_mib(service.api.pid):.1f} MiB, supervisor {peak_mib(worker.pid):.1f} MiB, "
          f"file child {service.file_peak_mib(done['id']):.1f} MiB (API pre-upload peak {idle_peak:.1f} MiB) peak RSS")
