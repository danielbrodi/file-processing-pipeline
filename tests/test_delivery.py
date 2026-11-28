import gzip
import json
from contextlib import contextmanager
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread

import httpx
import pytest

from pipeline import store
from pipeline.config import webhook_endpoints
from tests.conftest import until
from tests.test_jobs import CONVERT, CSV_A, VALIDATE, stored_steps
from tests.test_retention import BASE, clock, file_record, timed
from tests.test_transforms import post, submit


@contextmanager
def local_receiver():
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            event = json.loads(body)
            if event["event_id"] not in server.seen_ids:
                server.seen_ids.add(event["event_id"])
                server.effects.append(event["job_id"])
            server.received.append((self.command, self.path, dict(self.headers), body))
            if server.drop_first_ack and len(server.received) == 1:
                self.close_connection = True
                return
            server.release.wait(timeout=10)
            self.send_response(server.status)
            if server.location:
                self.send_header("Location", server.location)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self):
            server.received.append((self.command, self.path, dict(self.headers), b""))
            self.send_error(405)

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.endpoint = f"http://127.0.0.1:{server.server_port}/completed?token=receiver-secret"
        server.received = []
        server.seen_ids = set()
        server.effects = []
        server.drop_first_ack = False
        server.status = 204
        server.location = None
        server.release = Event()
        server.release.set()
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server
        finally:
            server.release.set()
            server.shutdown()
            thread.join()


@pytest.fixture
def receiver(monkeypatch):
    with local_receiver() as server:
        monkeypatch.setenv("PIPELINE_WEBHOOK_ENDPOINTS", json.dumps([server.endpoint]))
        yield server


def notify(endpoint):
    return {"step": "notify", "params": {"webhook_url": endpoint}}


def wait_delivery(service, url, state, attempts=None):
    def reached():
        status = service.client.get(url).raise_for_status().json()
        delivery = status.get("delivery", {})
        if delivery.get("state") == state and (attempts is None or delivery["attempts"] == attempts):
            return status
    return until(reached)


def test_contacts_publish_restart_then_send(receiver, service, api_keys):
    examples = Path(__file__).resolve().parents[1] / "examples"
    steps = json.loads((examples / "contacts-notify.json").read_bytes())["pipeline"]
    assert steps[-1] == notify("http://receiver:8080/events")
    steps[-1]["params"]["webhook_url"] = receiver.endpoint
    url = submit(service, (examples / "contacts.csv").read_bytes(), "csv", steps)
    worker = service.worker("after-publish")
    service.wait_stopped(worker)
    pending = wait_delivery(service, url, "PENDING")
    job_id = pending["id"]
    event_id = pending["delivery"]["event_id"]
    assert pending["delivery"] == {"event_id": event_id, "state": "PENDING", "attempts": 0, "error": None,
                                   "max_attempts": 3, "next_attempt_at": pending["finished_at"]}
    assert pending["state"] == "COMPLETED" and pending["current_step_index"] is None
    assert pending["steps"][-1]["state"] == "PENDING" and pending["result_expires_at"] is None
    response = service.client.get(pending["result_url"]).raise_for_status()
    assert response.headers["Content-Disposition"] == f'attachment; filename="{job_id}.json.gz"'
    assert response.headers["Content-Type"] == "application/gzip"
    assert json.loads(gzip.decompress(response.content)) == [
        {"name": "Ada", "email": "ada@example.net"}, {"name": "Lee, Jo", "email": "jo@example.net"}]
    assert httpx.get(str(service.client.base_url) + pending["result_url"]).status_code == 401
    other = {"Authorization": f"Bearer {api_keys['owner-b']}"}
    for resource in (url, pending["result_url"]):
        assert service.client.get(resource, headers=other).status_code == 404
    assert not receiver.received
    worker.kill()
    worker.wait(timeout=10)
    service.worker()
    service.start("pipeline.dispatcher")
    done = wait_delivery(service, url, "DELIVERED")
    assert done["delivery"] == {**pending["delivery"], "attempts": 1, "state": "DELIVERED", "next_attempt_at": None}
    assert done["finished_at"] == pending["finished_at"] and done["steps"][:-1] == pending["steps"][:-1]
    assert [s["attempts"] for s in done["steps"]] == [1] * 5
    assert all(s["state"] == "COMPLETED" for s in done["steps"])
    [(method, path, headers, body)] = receiver.received
    assert method == "POST" and path == "/completed?token=receiver-secret"
    assert json.loads(body) == {"job_id": job_id, "event_id": event_id, "state": done["state"],
                                "result_url": done["result_url"]}
    assert {"authorization", "cookie"}.isdisjoint(key.lower() for key in headers)
    logs = (service.data / "events.jsonl").read_text()
    assert "delivery_started" in logs and "receiver-secret" not in logs
    for key in api_keys.values():
        assert key not in repr(receiver.received) and key not in logs


@pytest.mark.parametrize("response_code,terminal", [(204, "DELIVERED"), (403, "FAILED")])
def test_hold_and_terminal_window(receiver, timed, monkeypatch, response_code, terminal):
    service = timed
    receiver.status = response_code
    receiver.release.clear()
    url = submit(service, CSV_A, "csv", [CONVERT, notify(receiver.endpoint)])
    service.start("tests.retention_service")
    pending = wait_delivery(service, url, "PENDING")
    result = stored_steps(service.data, pending["id"])[0]["output_file"]
    clock(service, 60)
    assert service.client.get(url + "/result").status_code == 200
    assert file_record(result)["cleanup_at"] is None
    monkeypatch.setenv("PIPELINE_RESULT_RETENTION_SECONDS", "1")
    service.start("tests.retention_service", "dispatcher")
    until(lambda: receiver.received)
    sending = wait_delivery(service, url, "SENDING")
    assert sending["steps"][-1]["state"] == "RUNNING" and sending["current_step_index"] == 1
    assert sending["result_expires_at"] is None
    other = submit(service, CSV_A, "csv", [CONVERT])
    service.wait_state(other, "COMPLETED")
    assert service.client.get(url + "/result").status_code == 200
    clock(service, 70)
    receiver.release.set()
    done = wait_delivery(service, url, terminal)
    error = None if response_code == 204 else "HTTP 403"
    assert done["steps"][-1]["error"] == done["delivery"]["error"] == error
    assert not done["can_resume"] and service.client.post(url + "/resume").status_code == 409
    assert done["state"] == "COMPLETED" and done["error"] is None
    assert done["finished_at"] == pending["finished_at"] and done["current_step_index"] is None
    assert done["result_expires_at"] == datetime.fromtimestamp(BASE + 100, UTC).isoformat()
    assert file_record(result)["cleanup_at"] == BASE + 100
    clock(service, 99.99)
    assert service.client.get(url + "/result").status_code == 200
    clock(service, 100)
    assert service.client.get(url + "/result").status_code == 410
    until(lambda: file_record(result)["state"] == "DELETED")


def test_destination_admission_and_redirect(receiver, service, monkeypatch):
    with local_receiver() as other:
        for steps in ([notify(receiver.endpoint)], [notify(receiver.endpoint), CONVERT],
                      [VALIDATE, notify(receiver.endpoint)],
                      [CONVERT, notify(receiver.endpoint + "2")], [CONVERT, notify(other.endpoint)]):
            assert post(service, CSV_A, "csv", steps).status_code == 422
        monkeypatch.setattr(store, "DATA", service.data)
        with store.database() as db:
            assert db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0
        receiver.status, receiver.location = 307, other.endpoint
        url = submit(service, CSV_A, "csv", [CONVERT, notify(receiver.endpoint)])
        service.worker()
        service.start("pipeline.dispatcher")
        done = wait_delivery(service, url, "FAILED")
        assert done["delivery"]["error"] == "HTTP 307" and done["steps"][-1]["state"] == "FAILED"
        assert len(receiver.received) == 1 and not other.received
        assert "receiver-secret" not in (service.data / "events.jsonl").read_text()


def test_dispatch_rechecks_approval(receiver, service, monkeypatch):
    url = submit(service, CSV_A, "csv", [CONVERT, notify(receiver.endpoint)])
    service.worker()
    wait_delivery(service, url, "PENDING")
    monkeypatch.delenv("PIPELINE_WEBHOOK_ENDPOINTS")
    service.start("pipeline.dispatcher")
    done = wait_delivery(service, url, "FAILED")
    assert done["delivery"]["error"] == "Destination no longer approved" and not receiver.received


def test_cancelled_and_failed_file_jobs_skip_notify(receiver, service, monkeypatch):
    steps = [CONVERT, notify(receiver.endpoint)]
    cancelled = submit(service, CSV_A, "csv", steps)
    worker = service.worker("after-write")
    service.wait_stopped(worker)
    service.client.post(cancelled + "/cancel").raise_for_status()
    worker.kill()
    worker.wait(timeout=10)
    failed = submit(service, b"sku,code\nA,B,C\n", "csv", steps)
    service.worker()
    for url, state in ((cancelled, "CANCELLED"), (failed, "FAILED")):
        status = service.wait_state(url, state)
        assert "delivery" not in status and status["result_url"] is None
        assert status["steps"][-1]["state"] == "SKIPPED" and status["steps"][-1]["attempts"] == 0
    monkeypatch.setattr(store, "DATA", service.data)
    with store.database() as db:
        assert db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0] == 0


@pytest.mark.parametrize("interrupt", [False, True], ids=["timeout", "dispatcher-death"])
def test_slow_or_interrupted_send(receiver, service, monkeypatch, interrupt):
    monkeypatch.setenv("PIPELINE_MAX_WEBHOOK_ATTEMPTS", "1")
    receiver.release.clear()
    url = submit(service, CSV_A, "csv", [CONVERT, notify(receiver.endpoint)])
    service.worker()
    dispatcher = service.start("pipeline.dispatcher")
    until(lambda: receiver.received)
    if interrupt:
        dispatcher.kill()
        dispatcher.wait(timeout=10)
        service.start("pipeline.dispatcher")
    done = wait_delivery(service, url, "EXHAUSTED")
    assert done["delivery"]["error"] == ("Delivery interrupted; receiver outcome unknown" if interrupt
                                         else "Delivery timed out")
    assert done["delivery"]["attempts"] == 1 and len(receiver.received) == 1
    assert service.client.get(done["result_url"]).status_code == 200


def test_delivery_insert_rolls_back_publication(receiver, service, monkeypatch):
    monkeypatch.setattr(store, "DATA", service.data)
    with store.database() as db:
        db.execute("""CREATE TRIGGER refuse_delivery BEFORE INSERT ON deliveries BEGIN
                      SELECT RAISE(ABORT,'injected scheduling failure'); END""")
    url = submit(service, CSV_A, "csv", [CONVERT, notify(receiver.endpoint)])
    assert service.worker().wait(timeout=10) != 0
    status = service.client.get(url).raise_for_status().json()
    assert status["state"] == "PROCESSING" and status["steps"][0]["state"] == "RUNNING"
    assert status["result_url"] is None and "delivery" not in status
    assert service.client.get(url + "/result").status_code == 409
    with store.database() as db:
        assert db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0] == 0
        db.execute("DROP TRIGGER refuse_delivery")
    service.worker()
    wait_delivery(service, url, "PENDING")
    with store.database() as db:
        assert db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0] == 1


@pytest.mark.parametrize("endpoint", ["https://user:password@example.net/path", "https://example.net/path#frag",
                                      "https://example.net:65536/path"])
def test_invalid_operator_endpoint(monkeypatch, endpoint):
    monkeypatch.setenv("PIPELINE_WEBHOOK_ENDPOINTS", json.dumps([endpoint]))
    with pytest.raises(ValueError) as error:
        webhook_endpoints()
    assert endpoint not in str(error.value)
