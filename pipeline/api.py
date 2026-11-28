import csv
import os
from contextlib import asynccontextmanager
from decimal import DecimalException
from pathlib import Path
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import contextmanager_in_threadpool
import simplejson
from fastapi.responses import FileResponse, JSONResponse, Response
from multipart import MultipartError, MultipartSegment, PushMultipartParser, parse_options_header
from starlette.concurrency import run_in_threadpool

from pipeline import retention, store
from pipeline.archives import check_zip_signature
from pipeline.auth import Owner, configured_keys
from pipeline.config import webhook_endpoints
from pipeline.conversion import MAX_FILE_BYTES, check_csv, check_json, sync_directory
from pipeline.events import log_event
from pipeline.resume import router as resume_router
from pipeline.status import job_status
from pipeline.steps import checked_steps

UPLOAD_TYPES = {
    "csv": {None, "text/csv", "application/csv", "text/plain", "application/octet-stream", "application/vnd.ms-excel"},
    "json": {None, "application/json", "text/plain", "application/octet-stream"},
    "zip": {None, "application/zip", "application/x-zip-compressed", "application/octet-stream"},
}


@asynccontextmanager
async def lifespan(app):
    app.state.api_keys = configured_keys()
    app.state.webhook_endpoints = webhook_endpoints()
    store.initialize()
    yield


app = FastAPI(title="File processing pipeline", lifespan=lifespan)
app.include_router(resume_router)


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
        steps = checked_steps(pipeline, input_format, request.app.state.webhook_endpoints)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    return name, size, input_format, steps


def reserve_upload_path(path):
    with store.database() as db:
        retention.reserve(db, path)


def publish_input(job_id, owner, temporary, name, size, input_format, steps):
    try:
        check = {"csv": check_csv, "json": check_json, "zip": check_zip_signature}[input_format]
        check(temporary)
    except (csv.Error, ValueError) as exc:
        raise HTTPException(415, f"Invalid {input_format.upper()} input: {exc}") from exc
    input_file = f"{job_id}.{input_format}"
    reserve_upload_path(input_file)
    temporary.rename(store.DATA / input_file)
    sync_directory(store.DATA)
    store.enqueue(job_id, owner, input_file, name, size, steps, input_format)


@app.post("/jobs", status_code=202)
async def submit(request: Request, owner: Owner):
    job_id = uuid4().hex
    temporary = store.DATA / f"{job_id}.upload"
    async with contextmanager_in_threadpool(retention.upload_guard(store.DATA, job_id)):
        await run_in_threadpool(reserve_upload_path, temporary.name)
        try:
            with temporary.open("xb") as output:
                name, size, input_format, steps = await receive_upload(request, output)
                await run_in_threadpool(output.flush)
                await run_in_threadpool(os.fsync, output.fileno())
            await run_in_threadpool(publish_input, job_id, owner, temporary, name, size, input_format, steps)
        finally:
            temporary.unlink(missing_ok=True)
    log_event("job_accepted", job_id)
    return {"id": job_id, "status_url": f"/jobs/{job_id}"}


def find_job(job_id, owner):
    job = store.lookup(job_id, owner)
    if job is None:
        raise HTTPException(404, "Unknown job")
    return job


@app.get("/jobs/{job_id}")
def status(job_id: str, owner: Owner):
    response = job_status(find_job(job_id, owner))
    return Response(simplejson.dumps(response, use_decimal=True), media_type="application/json")


@app.post("/jobs/{job_id}/cancel")
def cancel(job_id: str, owner: Owner):
    outcome = store.cancel(job_id, owner)
    if outcome is None:
        raise HTTPException(404, "Unknown job")
    if outcome != "CANCELLED":
        raise HTTPException(409, f"Job already {outcome}")
    log_event("job_cancelled", job_id)
    return status(job_id, owner)


class ResultResponse(FileResponse):
    def __init__(self, job, index=None):
        self.job = job
        self.index = index
        if index is None:
            path, fmt = job["result_file"], job["result_format"]
            filename = f"{job['id']}.{fmt}"
        else:
            step = job["steps"][index]
            path, fmt = step["output_file"], step["output_format"]
            filename = f"{job['id']}.step-{index}.{fmt}"
        super().__init__(retention.safe_path(store.DATA, path), media_type=retention.MEDIA_TYPES[fmt],
                         filename=filename, headers={"Cache-Control": "private, no-store"})

    async def available(self, *, refresh=False):
        job = self.job
        # Open-ended eligibility (active job or delivery hold) can become time-limited
        # between the route's lookup and opening the descriptor.
        if refresh or job["state"] == "PROCESSING" or job["result_expires"] is None:
            job = await run_in_threadpool(store.lookup, job["id"], job["owner_id"])
        if self.index is not None:
            return retention.step_available(job, job["steps"][self.index], retention.now())
        return retention.available(job)

    async def __call__(self, scope, receive, send):
        # Pin the Linux inode and check the deadline at admission. FileResponse
        # can reopen this descriptor for range reads even after unlink.
        try:
            source = await run_in_threadpool(open, self.path, "rb")
        except FileNotFoundError:
            if await self.available(refresh=True):
                if self.index is None:
                    raise
                log_event("step_output_missing", self.job["id"], step_index=self.index)
                response = JSONResponse({"detail": "Result storage error"}, status_code=500,
                                        headers={"Cache-Control": "no-store"})
                return await response(scope, receive, send)
        else:
            with source:
                if await self.available():
                    self.path = f"/proc/self/fd/{source.fileno()}"
                    extensions = dict(scope.get("extensions", {}))
                    extensions.pop("http.response.pathsend", None)
                    return await super().__call__({**scope, "extensions": extensions}, receive, send)
        response = JSONResponse({"detail": "Result expired"}, status_code=410, headers={"Cache-Control": "no-store"})
        await response(scope, receive, send)


@app.get("/jobs/{job_id}/result")
def download(job_id: str, owner: Owner):
    job = find_job(job_id, owner)
    if job["state"] != "COMPLETED":
        raise HTTPException(409, "Result unavailable", headers={"Cache-Control": "no-store"})
    if not retention.available(job):
        raise HTTPException(410, "Result expired", headers={"Cache-Control": "no-store"})
    return ResultResponse(job)


@app.get("/jobs/{job_id}/steps/{index:int}/result")
def download_step(job_id: str, index: int, owner: Owner):
    job = find_job(job_id, owner)
    if index >= len(job["steps"]):
        raise HTTPException(404, "Unknown step")
    step = job["steps"][index]
    if not retention.published(step):
        raise HTTPException(409, "Step result unavailable", headers={"Cache-Control": "no-store"})
    if not retention.step_available(job, step, retention.now()):
        raise HTTPException(410, "Step result expired", headers={"Cache-Control": "no-store"})
    return ResultResponse(job, index)
