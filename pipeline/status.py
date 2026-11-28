from datetime import UTC, datetime, timedelta

import simplejson

from pipeline import retention

MILLISECOND = timedelta(milliseconds=1)


def timing(row, running, now):
    start, finish = row["started_at"], row["finished_at"]
    end = now if running else None
    if finish:
        end = datetime.fromisoformat(finish)
    duration = None
    if start and end:
        elapsed = end - datetime.fromisoformat(start)
        duration = max(0, elapsed // MILLISECOND)
    return {"started_at": start, "finished_at": finish, "duration_ms": duration}


def job_status(job):
    now = datetime.now(UTC)
    at = retention.now()
    steps = [
        {**simplejson.loads(row["definition"], use_decimal=True),
         "state": row["state"], "attempts": row["attempts"], "error": row["error"],
         "failure_code": row["failure_code"],
         "progress_percent": row["progress_percent"],
         "result_url": (f"/jobs/{job['id']}/steps/{row['position']}/result"
                        if retention.step_available(job, row, at) else None),
         **timing(row, row["state"] == "RUNNING", now)}
        for row in job["steps"]
    ]
    created = datetime.fromisoformat(job["created_at"])
    resume_until = None
    if job["state"] == "FAILED" and any(s["failure_code"] in retention.RESUMABLE_FAILURES for s in job["steps"]):
        resume_until = job["intermediate_expires"]
    response = {
        "id": job["id"], "state": job["state"],
        "can_resume": resume_until is not None and at < resume_until,
        "resume_expires_at": datetime.fromtimestamp(resume_until, UTC).isoformat() if resume_until is not None else None,
        "created_at": created.replace(tzinfo=UTC).isoformat(),
        **timing(job, job["state"] == "PROCESSING", now),
        "error": next((s["error"] for s in steps if s["state"] == "FAILED" and s["step"] != "notify"), None),
        "steps": steps,
        "current_step_index": next((i for i, s in enumerate(steps) if s["state"] == "RUNNING"), None),
        "result_url": f"/jobs/{job['id']}/result" if retention.available(job) else None,
        "result_expires_at": (datetime.fromtimestamp(job["result_expires"], UTC).isoformat()
                              if job["result_expires"] is not None else None),
    }
    if "delivery" in job:
        response["delivery"] = job["delivery"]
    if len(steps) == 1:
        response["step"] = steps[0]
    return response
