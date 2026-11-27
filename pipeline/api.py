import csv
import os
from contextlib import asynccontextmanager
from decimal import DecimalException
from pathlib import Path
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request
import simplejson
from fastapi.responses import FileResponse, Response
from multipart import MultipartError, MultipartSegment, PushMultipartParser, parse_options_header
from starlette.concurrency import run_in_threadpool

from pipeline import store
from pipeline.archives import check_zip_signature
from pipeline.auth import Owner, configured_keys
from pipeline.conversion import MAX_FILE_BYTES, check_csv, check_json, sync_directory
from pipeline.steps import checked_steps

MEDIA_TYPES = {"csv": "text/csv", "json": "application/json", "csv.gz": "application/gzip", "json.gz": "application/gzip"}
UPLOAD_TYPES = {
    "csv": {None, "text/csv", "application/csv", "text/plain", "application/octet-stream", "application/vnd.ms-excel"},
    "json": {None, "application/json", "text/plain", "application/octet-stream"},
    "zip": {None, "application/zip", "application/x-zip-compressed", "application/octet-stream"},
}


@asynccontextmanager
async def lifespan(app):
    app.state.api_keys = configured_keys()
    store.initialize()
    yield


app = FastAPI(title="File processing pipeline", lifespan=lifespan)


async def receive_upload(request, output):
    media_type, options = parse_options_header(request.headers.get("content-type", ""))
    boundary = options.get("boundary")
    if media_type.lower() != "multipart/form-data" or not boundary:
        raise HTTPException(415, "Use multipart/form-data with file and pipeline fields")
    if not boundary.isascii() or len(boundary) > 70:
        raise HTTPException(400, "Invalid multipart boundary")

    seen = set()
    definition = bytearray()
    size = 0
    name = None
    input_format = None
    field = None
    try:
        with PushMultipartParser(boundary) as parser:
            async for chunk in request.stream():
                for event in parser.parse(chunk):
                    if isinstance(event, MultipartSegment):
                        field = event.name
                        if field not in {"file", "pipeline"} or field in seen:
                            raise HTTPException(422, "Expected one file and one pipeline field")
                        seen.add(field)
                        if field == "file":
                            name = event.filename
                            input_format = Path(name or "").suffix.lower().lstrip(".")
                            if input_format not in UPLOAD_TYPES or event.content_type not in UPLOAD_TYPES[input_format]:
                                raise HTTPException(415, "Upload a CSV, JSON, or ZIP file with a compatible media type")
                    elif event and field == "file":
                        size += len(event)
                        if size > MAX_FILE_BYTES:
                            raise HTTPException(413, "File exceeds 100 MB")
                        await run_in_threadpool(output.write, event)
                    elif event:
                        if len(definition) + len(event) > 65536:
                            raise HTTPException(413, "Pipeline instructions exceed 64 KiB")
                        definition.extend(event)
    except MultipartError as exc:
        raise HTTPException(400, "Invalid multipart body") from exc

    if seen != {"file", "pipeline"}:
        raise HTTPException(422, "Expected one file and one pipeline field")
    try:
        pipeline = simplejson.loads(definition.decode("utf-8"), use_decimal=True)
    except (ValueError, DecimalException, RecursionError) as exc:
        raise HTTPException(422, "Pipeline must be valid JSON") from exc
    try:
        steps = checked_steps(pipeline, input_format)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    return name, size, input_format, steps


def publish_input(job_id, owner, temporary, name, size, input_format, steps):
    try:
        check = {"csv": check_csv, "json": check_json, "zip": check_zip_signature}[input_format]
        check(temporary)
    except (csv.Error, ValueError) as exc:
        raise HTTPException(415, f"Invalid {input_format.upper()} input: {exc}") from exc
    input_file = f"{job_id}.{input_format}"
    temporary.rename(store.DATA / input_file)
    sync_directory(store.DATA)
    store.enqueue(job_id, owner, input_file, name, size, steps, input_format)


@app.post("/jobs", status_code=202)
async def submit(request: Request, owner: Owner):
    job_id = uuid4().hex
    temporary = store.DATA / f"{job_id}.upload"
    try:
        with temporary.open("xb") as output:
            name, size, input_format, steps = await receive_upload(request, output)
            await run_in_threadpool(output.flush)
            await run_in_threadpool(os.fsync, output.fileno())
        await run_in_threadpool(publish_input, job_id, owner, temporary, name, size, input_format, steps)
    finally:
        temporary.unlink(missing_ok=True)
    return {"id": job_id, "status_url": f"/jobs/{job_id}"}


def find_job(job_id, owner):
    job = store.lookup(job_id, owner)
    if job is None:
        raise HTTPException(404, "Unknown job")
    return job


@app.get("/jobs/{job_id}")
def status(job_id: str, owner: Owner):
    job = find_job(job_id, owner)
    steps = [
        {**simplejson.loads(row["definition"], use_decimal=True), "state": row["state"],
         "attempts": row["attempts"], "error": row["error"]}
        for row in job["steps"]
    ]
    response = {
        "id": job_id,
        "state": job["state"],
        "steps": steps,
        "current_step_index": next((row["position"] for row in job["steps"] if row["state"] == "RUNNING"), None),
        "result_url": f"/jobs/{job_id}/result" if job["state"] == "COMPLETED" else None,
    }
    if len(steps) == 1:
        response["step"] = steps[0]
    return Response(simplejson.dumps(response, use_decimal=True), media_type="application/json")


@app.get("/jobs/{job_id}/result")
def download(job_id: str, owner: Owner):
    job = find_job(job_id, owner)
    if job["state"] != "COMPLETED":
        raise HTTPException(409, "Result unavailable", headers={"Cache-Control": "no-store"})
    result_format = job["result_format"]
    return FileResponse(store.DATA / job["result_file"], media_type=MEDIA_TYPES[result_format],
                        filename=f"{job_id}.{result_format}")
