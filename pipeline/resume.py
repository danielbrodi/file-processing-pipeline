"""Owner admission for requeueing a failed step from its committed input."""
import os
import stat

from fastapi import APIRouter, HTTPException

from pipeline import retention, store
from pipeline.auth import Owner
from pipeline.events import log_event

router = APIRouter()


def candidate(db, job_id, owner):
    row = db.execute("""
        SELECT j.state, j.intermediate_expires, s.failure_code, s.position, s.attempts,
               s.input_format, s.input_file, f.state AS file_state
        FROM jobs j LEFT JOIN steps s ON s.job_id = j.id AND s.state = 'FAILED'
        LEFT JOIN files f ON f.path = s.input_file WHERE j.id = ? AND j.owner_id = ?
    """, (job_id, owner)).fetchone()
    if row is None:
        raise HTTPException(404, "Unknown job")
    if row["state"] != "FAILED" or row["failure_code"] not in retention.RESUMABLE_FAILURES:
        raise HTTPException(409, "Job cannot be resumed")
    if retention.now() >= row["intermediate_expires"]:
        raise HTTPException(410, "Resume window expired")
    return row


def readable_checkpoint(relative):
    if not relative:
        return False
    try:
        with retention.safe_path(store.DATA, relative).open("rb") as source:
            return stat.S_ISREG(os.fstat(source.fileno()).st_mode)
    except (OSError, ValueError):
        return False


@router.post("/jobs/{job_id}/resume", status_code=202)
def resume_job(job_id: str, owner: Owner):
    with store.database() as db:
        seen = candidate(db, job_id, owner)
    # File I/O stays outside the write transaction. Cleanup must commit its
    # deletion intent before unlinking, so the locked recheck decides the race.
    readable = readable_checkpoint(seen["input_file"])
    with store.database() as db:
        db.execute("BEGIN IMMEDIATE")
        current = candidate(db, job_id, owner)
        if (current["position"], current["attempts"]) != (seen["position"], seen["attempts"]):
            raise HTTPException(409, "Job changed during resume")
        same_input = (current["input_file"], current["input_format"]) == (seen["input_file"], seen["input_format"])
        if not (readable and same_input and current["input_format"] and current["file_state"] == "LIVE"):
            log_event("resume_checkpoint_unavailable", job_id, step_index=current["position"])
            raise HTTPException(500, "Checkpoint storage error")
        db.execute("""UPDATE steps SET state = 'PENDING', attempt_base = attempts, failure_code = NULL,
                   error = NULL, progress_percent = NULL, started_at = NULL, finished_at = NULL,
                   timeout_seconds = NULL, deadline_at = NULL, deadline_boot = NULL, deadline_elapsed = NULL,
                   expired_at_takeover = NULL
                   WHERE job_id = ? AND position >= ? AND state IN ('FAILED','SKIPPED')""",
                   (job_id, current["position"]))
        db.execute("UPDATE jobs SET state = 'PENDING', finished_at = NULL, intermediate_expires = NULL WHERE id = ?",
                   (job_id,))
        retention.schedule_job(db, job_id)
    log_event("job_resumed", job_id, step_index=current["position"])
    return {"id": job_id, "status_url": f"/jobs/{job_id}"}
