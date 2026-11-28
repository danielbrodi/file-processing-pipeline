import json
import socket
from datetime import UTC, datetime

import pytest

from pipeline import retention, store
from tests.conftest import until
from tests.test_delivery import notify, receiver, wait_delivery
from tests.test_jobs import CONVERT, CSV_A, stored_steps
from tests.test_retention import BASE, clock, file_record, timed
from tests.test_transforms import submit


def timestamp(seconds):
    return datetime.fromtimestamp(BASE + seconds, UTC).isoformat()


def history(event_id):
    with store.database() as db:
        return [dict(row) for row in db.execute("SELECT * FROM delivery_attempts WHERE event_id = ? ORDER BY attempt",
                                                (event_id,))]


def stop(process):
    process.kill()
    process.wait(timeout=10)


def submit_notification(service, endpoint):
    return submit(service, CSV_A, "csv", [CONVERT, notify(endpoint)])


def test_ambiguous_ack_and_due_order_across_restart(receiver, timed, api_keys):
    service = timed
    receiver.drop_first_ack = True
    first = submit_notification(service, receiver.endpoint)
    ordinary = submit(service, CSV_A, "csv", [CONVERT])
    service.start("tests.retention_service")
    published = wait_delivery(service, first, "PENDING")
    ordinary_job = service.wait_state(ordinary, "COMPLETED")
    ordinary_file = stored_steps(service.data, ordinary_job["id"])[0]["output_file"]
    job_id = published["id"]
    files = stored_steps(service.data, job_id)[:-1]
    event_id = published["delivery"]["event_id"]
    clock(service, 29.5)
    dispatcher = service.start("tests.retention_service", "dispatcher")
    waiting = wait_delivery(service, first, "RETRY_WAIT", 1)
    assert waiting["delivery"] == {"event_id": event_id, "state": "RETRY_WAIT", "attempts": 1, "max_attempts": 3,
                                   "error": "Delivery transport error", "next_attempt_at": timestamp(30.5)}
    assert waiting["steps"][-1]["state"] == "PENDING" and waiting["current_step_index"] is None
    assert waiting["result_expires_at"] is None and waiting["error"] is None
    assert waiting["steps"][0]["result_url"] is None
    assert service.client.get(first + "/steps/0/result").status_code == 410
    assert service.client.get(first + "/steps/1/result").status_code == 409  # notify has no file
    assert file_record(files[0]["output_file"])["cleanup_at"] is None
    assert service.client.get(waiting["result_url"]).raise_for_status().json() == [{"sku": "SKU-A", "code": "0017"}]
    stop(dispatcher)
    clock(service, 30.49)
    until(lambda: file_record(ordinary_file)["state"] == "DELETED")
    assert service.client.get(first + "/result").status_code == 200
    early = submit_notification(service, receiver.endpoint)
    dispatcher = service.start("tests.retention_service", "dispatcher")
    early_done = wait_delivery(service, early, "DELIVERED")
    assert service.client.get(first).json()["delivery"] == waiting["delivery"]
    stop(dispatcher)
    clock(service, 30.5)
    tied = submit_notification(service, receiver.endpoint)
    tied_pending = wait_delivery(service, tied, "PENDING")
    assert tied_pending["delivery"]["next_attempt_at"] == timestamp(30.5)
    service.start("tests.retention_service", "dispatcher")
    done = wait_delivery(service, first, "DELIVERED", 2)
    wait_delivery(service, tied, "DELIVERED")
    bodies = [request[-1] for request in receiver.received]
    assert [json.loads(body)["job_id"] for body in bodies] == [job_id, early_done["id"], job_id, tied_pending["id"]]
    assert bodies[0] == bodies[2] and receiver.effects == [job_id, early_done["id"], tied_pending["id"]]
    assert done["finished_at"] == published["finished_at"] and stored_steps(service.data, job_id)[:-1] == files
    assert done["result_expires_at"] == timestamp(60.5) and done["delivery"]["next_attempt_at"] is None
    attempts = history(event_id)
    assert [(a["attempt"], a["started_at"], a["finished_at"], a["outcome"]) for a in attempts] == [
        (1, timestamp(29.5), timestamp(29.5), "RETRYABLE"), (2, timestamp(30.5), timestamp(30.5), "DELIVERED")]
    for secret in ["receiver-secret", receiver.endpoint, *api_keys.values()]:
        assert secret not in repr(attempts) and secret not in (service.data / "events.jsonl").read_text()
    clock(service, 60.49)
    assert service.client.get(first + "/result").status_code == 200
    clock(service, 60.5)
    assert service.client.get(first + "/result").status_code == 410


def test_restart_with_unfinished_attempt(receiver, timed):
    receiver.release.clear()
    url = submit_notification(timed, receiver.endpoint)
    timed.start("tests.retention_service")
    dispatcher = timed.start("tests.retention_service", "dispatcher")
    until(lambda: receiver.received)
    sending = wait_delivery(timed, url, "SENDING", 1)
    event_id = sending["delivery"]["event_id"]
    assert history(event_id) == [{"event_id": event_id, "attempt": 1, "started_at": timestamp(0),
                                 "finished_at": None, "outcome": None, "error": None}]
    stop(dispatcher)
    receiver.release.set()
    clock(timed, 12)
    dispatcher = timed.start("tests.retention_service", "dispatcher")
    waiting = wait_delivery(timed, url, "RETRY_WAIT", 1)
    assert waiting["delivery"]["next_attempt_at"] == timestamp(13)
    assert history(event_id)[0]["outcome"] == "INTERRUPTED"
    stop(dispatcher)
    clock(timed, 13)
    timed.start("tests.retention_service", "dispatcher")
    wait_delivery(timed, url, "DELIVERED", 2)
    assert receiver.received[0][-1] == receiver.received[1][-1] and receiver.effects == [sending["id"]]
    assert [a["outcome"] for a in history(event_id)] == ["INTERRUPTED", "DELIVERED"]


@pytest.mark.parametrize("delays", [(1, 2), (1, 2, 4, 8, 16, 32, 60, 60)], ids=["default-budget", "capped-backoff"])
def test_backoff_exhaustion_and_retention(receiver, timed, monkeypatch, delays):
    budget = len(delays) + 1
    if budget != 3:
        monkeypatch.setenv("PIPELINE_MAX_WEBHOOK_ATTEMPTS", str(budget))
    receiver.status = 429
    url = submit_notification(timed, receiver.endpoint)
    worker = timed.start("tests.retention_service")
    published = wait_delivery(timed, url, "PENDING")
    stop(worker)
    monkeypatch.setenv("PIPELINE_MAX_WEBHOOK_ATTEMPTS", "1")
    timed.start("tests.retention_service")
    at = 40
    clock(timed, at)
    timed.start("tests.retention_service", "dispatcher")
    for attempt, delay in enumerate(delays, 1):
        waiting = wait_delivery(timed, url, "RETRY_WAIT", attempt)
        assert waiting["delivery"]["error"] == ("HTTP 429" if attempt == 1 else "HTTP 503")
        assert waiting["delivery"]["next_attempt_at"] == timestamp(at + delay)
        assert waiting["result_expires_at"] is None and waiting["delivery"]["max_attempts"] == budget
        assert timed.client.get(url + "/result").status_code == 200
        receiver.status = 503
        at += delay
        clock(timed, at)
    done = wait_delivery(timed, url, "EXHAUSTED", budget)
    assert done["state"] == "COMPLETED" and done["error"] is None and done["finished_at"] == published["finished_at"]
    assert done["steps"][:-1] == [{**s, "result_url": None} for s in published["steps"][:-1]]
    assert done["steps"][-1]["state"] == "FAILED"
    assert done["delivery"]["next_attempt_at"] is None and done["delivery"]["error"] == "HTTP 503"
    assert len(receiver.received) == len(history(done["delivery"]["event_id"])) == budget
    assert done["result_expires_at"] == timestamp(at + 30)
    clock(timed, at + 29.99)
    assert timed.client.get(url + "/result").status_code == 200
    clock(timed, at + 30)
    assert timed.client.get(url + "/result").status_code == 410


def test_refused_connection_then_revoked_endpoint(timed, monkeypatch):
    # Reserve the port without listening so the connection is refused.
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        endpoint = f"http://127.0.0.1:{reserved.getsockname()[1]}/hook"
        monkeypatch.setenv("PIPELINE_WEBHOOK_ENDPOINTS", json.dumps([endpoint]))
        stop(timed.api)
        timed.start_api("tests.retention_service:app")
        url = submit_notification(timed, endpoint)
        timed.start("tests.retention_service")
        dispatcher = timed.start("tests.retention_service", "dispatcher")
        waiting = wait_delivery(timed, url, "RETRY_WAIT", 1)
        assert waiting["delivery"]["error"] == "Delivery transport error"
        stop(dispatcher)
        monkeypatch.delenv("PIPELINE_WEBHOOK_ENDPOINTS")
        clock(timed, 1)
        timed.start("tests.retention_service", "dispatcher")
        done = wait_delivery(timed, url, "FAILED", 1)
        assert done["delivery"]["error"] == "Destination no longer approved"
        assert len(history(done["delivery"]["event_id"])) == 1


@pytest.mark.parametrize("value", ["0", "1.5", str(2**63)])
def test_invalid_budget_rejected_before_claim(service, monkeypatch, value):
    monkeypatch.setenv("PIPELINE_MAX_WEBHOOK_ATTEMPTS", value)
    url = submit(service, CSV_A, "csv", [CONVERT])
    assert service.worker().wait(timeout=10) != 0
    assert service.client.get(url).json()["state"] == "PENDING"


def test_upgrade_one_send_events(receiver, timed):
    states = ("PENDING", "SENDING", "DELIVERED", "FAILED")
    urls = {state: submit_notification(timed, receiver.endpoint) for state in states}
    worker = timed.start("tests.retention_service")
    published = {state: wait_delivery(timed, url, "PENDING") for state, url in urls.items()}
    stop(worker)
    stop(timed.api)
    # Keep the real published files and job references, restore the 3.1 delivery schema.
    with store.database() as db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("DROP TABLE delivery_attempts")
        db.execute("DROP INDEX due_deliveries")
        db.execute("ALTER TABLE deliveries DROP COLUMN next_attempt_at")
        db.execute("ALTER TABLE deliveries DROP COLUMN max_attempts")
        for state, step_state in (("SENDING", "RUNNING"), ("DELIVERED", "COMPLETED"), ("FAILED", "FAILED")):
            job_id = published[state]["id"]
            db.execute("UPDATE deliveries SET state = ? WHERE job_id = ?", (state, job_id))
            db.execute("""UPDATE steps SET state = ?,attempts = 1,started_at = ?,finished_at = ?,error = ?,
                          progress_percent = ? WHERE job_id = ? AND position = 1""",
                       (step_state, timestamp(5), timestamp(10) if state != "SENDING" else None,
                        "HTTP 503" if state == "FAILED" else None, 100 if state == "DELIVERED" else None, job_id))
            if state != "SENDING":
                db.execute("UPDATE jobs SET result_expires = ? WHERE id = ?", (BASE + 40, job_id))
                retention.schedule_job(db, job_id)
    clock(timed, 12)
    timed.start_api("tests.retention_service:app")
    upgraded = {state: wait_delivery(timed, url, state) for state, url in urls.items()}
    for state, status in upgraded.items():
        event_id = status["delivery"]["event_id"]
        assert event_id == published[state]["delivery"]["event_id"] and status["delivery"]["max_attempts"] == 1
        assert status["finished_at"] == published[state]["finished_at"]
        assert status["steps"][:-1] == [{**s, "result_url": None} for s in published[state]["steps"][:-1]]
        if state == "PENDING":
            assert history(event_id) == [] and status["delivery"]["next_attempt_at"] == timestamp(12)
        else:
            [attempt] = history(event_id)
            assert attempt["attempt"] == 1 and attempt["started_at"] == timestamp(5)
            assert attempt["outcome"] == (None if state == "SENDING" else state)
            assert attempt["error"] == ("HTTP 503" if state == "FAILED" else None)
            assert attempt["finished_at"] == (None if state == "SENDING" else timestamp(10))
    stop(timed.api)
    timed.start_api("tests.retention_service:app")
    receiver.status = 503
    timed.start("tests.retention_service", "dispatcher")
    for state in ("PENDING", "SENDING"):
        done = wait_delivery(timed, urls[state], "EXHAUSTED", 1)
        [attempt] = history(done["delivery"]["event_id"])
        assert attempt["outcome"] == ("INTERRUPTED" if state == "SENDING" else "RETRYABLE")
        assert done["result_expires_at"] == timestamp(42)
    assert receiver.effects == [published["PENDING"]["id"]]
    for state in ("DELIVERED", "FAILED"):
        status = timed.client.get(urls[state]).json()
        assert status == upgraded[state] and status["result_expires_at"] == timestamp(40)
        assert len(history(status["delivery"]["event_id"])) == 1
