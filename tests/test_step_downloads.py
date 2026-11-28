import json
import signal

import pytest

from pipeline import store
from tests.conftest import until
from tests.test_jobs import CSV_A, stored_steps
from tests.test_retention import BASE, clock, file_record, timed
from tests.test_transforms import convert_to, submit, transform, validate_as


@pytest.mark.parametrize("terminal", ["FAILED", "CANCELLED"])
def test_downstream_stop_retains_committed_output(timed, api_keys, monkeypatch, terminal):
    client = timed.client
    data = b'[{"label":" tea ","x":1},{"label":" mint ","y":2}]'
    steps = [transform(operations=[{"field": "label", "op": "trim"}]), convert_to("csv")]
    url = submit(timed, data, "json", steps)
    worker = timed.start("tests.retention_service", "conversion-entry")
    timed.wait_stopped(worker)
    clock(timed, 7200)
    running = client.get(url).json()
    step_url = url + "/steps/0/result"
    assert running["state"] == "PROCESSING" and running["current_step_index"] == 1
    assert [s["result_url"] for s in running["steps"]] == [step_url, None]
    first, second = stored_steps(timed.data, running["id"])
    assert first["output_file"] == second["input_file"]
    received = (timed.data / second["input_file"]).read_bytes()
    assert json.loads(received) == [{"label": "tea", "x": 1}, {"label": "mint", "y": 2}]
    assert client.get(step_url).raise_for_status().content == received
    assert client.get(url + "/steps/1/result").status_code == 409
    other = {"Authorization": f"Bearer {api_keys['owner-b']}"}
    assert client.get(step_url, headers=other).status_code == 404
    assert client.get("/jobs/missing/steps/0/result").status_code == 404
    assert client.get(url + "/steps/2/result").status_code == 404
    if terminal == "CANCELLED":
        assert client.post(url + "/cancel").json()["state"] == terminal
    worker.send_signal(signal.SIGCONT)
    done = timed.wait_state(url, terminal)
    assert done["steps"][0]["result_url"] == step_url
    assert done["steps"][1]["result_url"] is done["result_url"] is None
    if terminal == "FAILED":
        assert "convert field mismatch" in done["steps"][1]["error"]
    assert client.get(url + "/steps/1/result").status_code == 409
    assert client.get(step_url).raise_for_status().content == received
    worker.kill()
    worker.wait(timeout=10)
    expiry = 7200 + (86400 if terminal == "FAILED" else 10)
    assert done["can_resume"] is False and done["resume_expires_at"] is None
    assert client.post(url + "/resume").status_code == 409
    clock(timed, expiry - 1)
    assert client.get(step_url).content == received
    clock(timed, expiry)
    assert (timed.data / first["output_file"]).is_file()
    assert client.get(step_url).status_code == 410
    assert client.get(url).json()["steps"][0]["result_url"] is None
    monkeypatch.setenv("PIPELINE_INTERMEDIATE_RETENTION_SECONDS", "3600")
    timed.start("tests.retention_service")
    until(lambda: file_record(first["output_file"])["state"] == "DELETED")
    assert not (timed.data / first["output_file"]).exists()
    assert client.get(step_url).status_code == 410


def test_shared_output_outlives_final_link(timed, monkeypatch):
    monkeypatch.delenv("PIPELINE_INTERMEDIATE_RETENTION_SECONDS")
    url = submit(timed, CSV_A, "csv", [validate_as("csv")])
    timed.start("tests.retention_service")
    done = timed.wait_state(url, "COMPLETED")
    step_url = done["step"]["result_url"]
    clock(timed, 30)
    assert timed.client.get(done["result_url"]).status_code == 410
    partial = timed.client.get(step_url, headers={"Range": "bytes=0-2"})
    assert partial.status_code == 206 and partial.content == CSV_A[:3]
    assert partial.headers["Content-Disposition"] == f'attachment; filename="{done["id"]}.step-0.csv"'
    path = done["id"] + ".csv"
    assert file_record(path)["cleanup_at"] == BASE + 3600
    clock(timed, 3600)
    assert timed.client.get(step_url).status_code == 410
    until(lambda: file_record(path)["state"] == "DELETED")


def test_missing_published_output_is_storage_error(timed):
    url = submit(timed, CSV_A, "csv", [validate_as("csv"), convert_to("json")])
    timed.start("tests.retention_service")
    done = timed.wait_state(url, "COMPLETED")
    step_url = done["steps"][0]["result_url"]
    (timed.data / (done["id"] + ".csv")).unlink()
    response = timed.client.get(step_url)
    assert response.status_code == 500 and response.json() == {"detail": "Result storage error"}
    events = [json.loads(line) for line in (timed.data / "events.jsonl").read_text().splitlines()]
    assert {"event": "step_output_missing", "job_id": done["id"], "step_index": 0} in events
    clock(timed, 10)
    assert timed.client.get(step_url).status_code == 410


def test_upgrade_respects_reclaimed_output_and_saved_finish(timed):
    url = submit(timed, CSV_A, "csv", [validate_as("csv"), convert_to("json")])
    worker = timed.start("tests.retention_service")
    done = timed.wait_state(url, "COMPLETED")
    for process in (worker, timed.api):
        process.terminate()
        process.wait(timeout=10)
    # Recreate the previous retention layout with an already collected validation output.
    first, last = stored_steps(timed.data, done["id"])
    (timed.data / first["output_file"]).unlink()
    with store.database() as db:
        db.execute("DROP INDEX missing_step_deadlines")
        db.execute("ALTER TABLE jobs DROP COLUMN intermediate_expires")
        db.execute("UPDATE files SET state='DELETED',cleanup_at=NULL WHERE path=?", (first["output_file"],))
    clock(timed, 9)
    timed.start_api("tests.retention_service:app")
    migrated = timed.client.get(url).json()
    assert migrated["steps"][0]["result_url"] is None
    assert timed.client.get(url + "/steps/0/result").status_code == 410
    last_url = migrated["steps"][1]["result_url"]
    assert timed.client.get(last_url).content == (timed.data / last["output_file"]).read_bytes()
    clock(timed, 10)
    assert timed.client.get(last_url).status_code == 410
    assert timed.client.get(done["result_url"]).status_code == 200
