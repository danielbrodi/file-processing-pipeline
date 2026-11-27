"""One independent webhook sender per volume. The SQLite claim survives process death."""
import asyncio
import fcntl
from datetime import UTC, datetime

import httpx

from pipeline import retention, store
from pipeline.config import webhook_endpoints
from pipeline.events import log_event

SEND_TIMEOUT = 5


def claim():
    with store.database() as db:
        db.execute("BEGIN IMMEDIATE")
        delivery = db.execute("""
            SELECT d.*, json_extract(s.definition,'$.params.webhook_url') AS endpoint
            FROM deliveries d JOIN steps s USING(job_id,position)
            WHERE d.state = 'PENDING' ORDER BY d.rowid LIMIT 1
        """).fetchone()
        if delivery:
            started = datetime.fromtimestamp(retention.now(), UTC).isoformat()
            db.execute("UPDATE deliveries SET state = 'SENDING' WHERE job_id = ?", (delivery["job_id"],))
            db.execute("""UPDATE steps SET state = 'RUNNING', started_at = ?, attempts = attempts + 1
                          WHERE job_id = ? AND position = ?""", (started, delivery["job_id"], delivery["position"]))
        return delivery


def finish(delivery, error):
    job_id = delivery["job_id"]
    state = "FAILED" if error else "DELIVERED"
    with store.database() as db:
        db.execute("BEGIN IMMEDIATE")
        at = retention.now()
        finished = datetime.fromtimestamp(at, UTC).isoformat()
        db.execute("UPDATE deliveries SET state = ? WHERE job_id = ?", (state, job_id))
        db.execute("""UPDATE steps SET state = ?, finished_at = ?, error = ?, progress_percent = ?
                      WHERE job_id = ? AND position = ?""",
                   ("FAILED" if error else "COMPLETED", finished, error, None if error else 100,
                    job_id, delivery["position"]))
        db.execute("UPDATE jobs SET result_expires = MAX(result_expires, ?) WHERE id = ?",
                   (at + delivery["retention_seconds"], job_id))
        retention.schedule_job(db, job_id)
    log_event("delivery_finished", job_id, event_id=delivery["event_id"], state=state, error=error)


async def send(delivery, endpoints):
    if delivery["endpoint"] not in endpoints:
        return "Destination no longer approved"
    job_id = delivery["job_id"]
    payload = {"event_id": delivery["event_id"], "job_id": job_id, "state": "COMPLETED",
               "result_url": f"/jobs/{job_id}/result"}
    try:
        async with asyncio.timeout(SEND_TIMEOUT):
            # Each send starts with an empty cookie jar. Stream only the response headers.
            async with httpx.AsyncClient(follow_redirects=False, trust_env=False, timeout=SEND_TIMEOUT) as client:
                async with client.stream("POST", delivery["endpoint"], json=payload) as response:
                    if not 200 <= response.status_code < 300:
                        return f"HTTP {response.status_code}"
    except (TimeoutError, httpx.TimeoutException):
        return "Delivery timed out"
    except httpx.RequestError:
        return "Delivery transport error"
    return None


async def dispatch(endpoints):
    # The lock holder can leave at most one SENDING row. Its HTTP outcome is unknown.
    with store.database() as db:
        interrupted = db.execute("SELECT * FROM deliveries WHERE state = 'SENDING' LIMIT 1").fetchone()
    if interrupted:
        finish(interrupted, "Delivery interrupted; receiver outcome unknown")
    while True:
        delivery = claim()
        if delivery is None:
            await asyncio.sleep(0.2)
            continue
        log_event("delivery_started", delivery["job_id"], event_id=delivery["event_id"])
        error = await send(delivery, endpoints)
        finish(delivery, error)


def run():
    endpoints = webhook_endpoints()
    store.initialize()
    with (store.DATA / "dispatcher.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        asyncio.run(dispatch(endpoints))


if __name__ == "__main__":
    run()
