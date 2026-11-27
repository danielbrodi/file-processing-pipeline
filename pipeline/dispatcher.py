"""One independent webhook sender per volume. The SQLite claim survives process death."""
import asyncio
import fcntl
from datetime import UTC, datetime

import httpx

from pipeline import retention, store
from pipeline.config import webhook_endpoints
from pipeline.events import log_event

SEND_TIMEOUT = 5


def set_delivery_state(db, delivery, state, error, at, due=None):
    job_id = delivery["job_id"]
    finished = datetime.fromtimestamp(at, UTC).isoformat()
    step_state = {"RETRY_WAIT": "PENDING", "DELIVERED": "COMPLETED", "FAILED": "FAILED", "EXHAUSTED": "FAILED"}[state]
    db.execute("UPDATE deliveries SET state = ?, next_attempt_at = ? WHERE job_id = ?", (state, due, job_id))
    db.execute("""UPDATE steps SET state = ?, finished_at = ?, error = ?, progress_percent = ?
                  WHERE job_id = ? AND position = ?""",
               (step_state, finished, error, 100 if state == "DELIVERED" else None, job_id, delivery["position"]))
    if state != "RETRY_WAIT":
        db.execute("UPDATE jobs SET result_expires = MAX(result_expires, ?) WHERE id = ?",
                   (at + delivery["retention_seconds"], job_id))
        retention.schedule_job(db, job_id)


def claim(endpoints):
    with store.database() as db:
        db.execute("BEGIN IMMEDIATE")
        at = retention.now()
        delivery = db.execute("""
            SELECT d.*, s.attempts + 1 AS attempt, json_extract(s.definition,'$.params.webhook_url') AS endpoint
            FROM deliveries d JOIN steps s USING(job_id,position)
            WHERE d.next_attempt_at <= ? ORDER BY d.next_attempt_at,d.rowid LIMIT 1
        """, (at,)).fetchone()
        if delivery is None:
            return None
        if delivery["endpoint"] in endpoints:
            started = datetime.fromtimestamp(at, UTC).isoformat()
            db.execute("UPDATE deliveries SET state = 'SENDING', next_attempt_at = NULL WHERE job_id = ?",
                       (delivery["job_id"],))
            db.execute("""UPDATE steps SET state = 'RUNNING', started_at = ?, finished_at = NULL,
                          error = NULL, attempts = attempts + 1
                          WHERE job_id = ? AND position = ?""", (started, delivery["job_id"], delivery["position"]))
            db.execute("INSERT INTO delivery_attempts(event_id,attempt,started_at) VALUES (?,?,?)",
                       (delivery["event_id"], delivery["attempt"], started))
            return delivery
        error = "Destination no longer approved"
        set_delivery_state(db, delivery, "FAILED", error, at)
    log_event("delivery_finished", delivery["job_id"], event_id=delivery["event_id"], state="FAILED", error=error)
    return None


def finish(delivery, outcome, error):
    attempt = delivery["attempt"]
    with store.database() as db:
        db.execute("BEGIN IMMEDIATE")
        at = retention.now()
        finished = datetime.fromtimestamp(at, UTC).isoformat()
        db.execute("""UPDATE delivery_attempts SET finished_at = ?, outcome = ?, error = ?
                      WHERE event_id = ? AND attempt = ?""", (finished, outcome, error, delivery["event_id"], attempt))
        state, due = outcome, None
        if outcome in ("RETRYABLE", "INTERRUPTED"):
            if attempt < delivery["max_attempts"]:
                state = "RETRY_WAIT"
                delay = 60 if attempt >= 7 else 2 ** (attempt - 1)
                due = at + delay
            else:
                state = "EXHAUSTED"
        set_delivery_state(db, delivery, state, error, at, due)
    event = "delivery_retry_scheduled" if state == "RETRY_WAIT" else "delivery_finished"
    log_event(event, delivery["job_id"], event_id=delivery["event_id"], attempt=attempt, state=state, error=error)


async def send(delivery):
    job_id = delivery["job_id"]
    payload = {"event_id": delivery["event_id"], "job_id": job_id, "state": "COMPLETED",
               "result_url": f"/jobs/{job_id}/result"}
    try:
        async with asyncio.timeout(SEND_TIMEOUT):
            # Each send starts with an empty cookie jar. Stream only the response headers.
            async with httpx.AsyncClient(follow_redirects=False, trust_env=False, timeout=SEND_TIMEOUT) as client:
                async with client.stream("POST", delivery["endpoint"], json=payload) as response:
                    status = response.status_code
                    if 200 <= status < 300:
                        return "DELIVERED", None
                    outcome = "RETRYABLE" if status == 429 or 500 <= status < 600 else "FAILED"
                    return outcome, f"HTTP {status}"
    except (TimeoutError, httpx.TimeoutException):
        return "RETRYABLE", "Delivery timed out"
    except (httpx.NetworkError, httpx.RemoteProtocolError):
        return "RETRYABLE", "Delivery transport error"
    except httpx.RequestError:
        return "FAILED", "Delivery request error"


async def dispatch(endpoints):
    # The lock holder can leave at most one SENDING row. Its HTTP outcome is unknown.
    with store.database() as db:
        interrupted = db.execute("""SELECT d.*,s.attempts AS attempt FROM deliveries d
                                    JOIN steps s USING(job_id,position) WHERE d.state = 'SENDING' LIMIT 1""").fetchone()
    if interrupted:
        finish(interrupted, "INTERRUPTED", "Delivery interrupted; receiver outcome unknown")
    while True:
        delivery = claim(endpoints)
        if delivery is None:
            await asyncio.sleep(0.2)
            continue
        log_event("delivery_started", delivery["job_id"], event_id=delivery["event_id"], attempt=delivery["attempt"])
        outcome, error = await send(delivery)
        finish(delivery, outcome, error)


def run():
    endpoints = webhook_endpoints()
    store.initialize()
    with (store.DATA / "dispatcher.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        asyncio.run(dispatch(endpoints))


if __name__ == "__main__":
    run()
