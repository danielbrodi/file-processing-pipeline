import json


def log_event(event, job_id, **fields):
    print(json.dumps({"event": event, "job_id": job_id, **fields}), flush=True)
