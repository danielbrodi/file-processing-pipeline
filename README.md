# File processing pipeline

Upload a CSV, optionally validate it, and convert it to a downloadable JSON array. Column headers become keys and all values remain strings, including leading zeros.

## Tech stack

| Component | Technology |
| --- | --- |
| Runtime | Python 3.13 |
| API | FastAPI with Uvicorn |
| Job state and queue | SQLite |
| File storage | Local Docker volume shared by API and worker |
| Deployment | Linux containers with Docker Compose |

## Run

Configure the API with a JSON map of stable owner IDs to private bearer keys. For a local run from the repository root, generate a key and keep this shell open for the example below.

In a POSIX shell:

```sh
API_KEY=$(openssl rand -hex 32)
export PIPELINE_API_KEYS="{\"inventory-client\":\"$API_KEY\"}"
```

In PowerShell:

```powershell
$API_KEY = py -3.13 -c "import secrets; print(secrets.token_hex(32))"
$env:PIPELINE_API_KEYS = @{ 'inventory-client' = $API_KEY } | ConvertTo-Json -Compress
```

Each additional owner gets its own entry and key. Reuse the same owner ID to retain access to that owner's jobs when rotating keys. Recreate the API container to apply a configuration change. Start the service with:

```sh
docker compose up --build -d
```

The API listens on `http://127.0.0.1:8000`. One worker processes jobs on this host. The named volume retains files and job state when containers restart. Automatic file expiry is planned.

## Submit a CSV

Run this command from the repository root with curl (use `curl.exe` in Windows PowerShell):

```sh
curl -sS -H "Authorization: Bearer $API_KEY" -F "file=@examples/inventory.csv;type=text/csv" -F "pipeline=<examples/convert.json" http://127.0.0.1:8000/jobs
```

The response contains an `id` and a `status_url`. Substitute the returned ID in the following commands. Poll the first until it reports `COMPLETED`, then download the JSON at its `result_url`.

```sh
curl -sS -H "Authorization: Bearer $API_KEY" http://127.0.0.1:8000/jobs/JOB_ID
curl -sS -H "Authorization: Bearer $API_KEY" http://127.0.0.1:8000/jobs/JOB_ID/result
```

The example result is `[{"sku":"SKU-A","code":"0017"}]`. Uploads accept comma-delimited UTF-8 CSV (including a UTF-8 BOM) up to 100,000,000 file bytes with a `.csv` filename and a header of distinct, nonempty names. Quote fields containing commas or newlines. A malformed data row produces `FAILED` and an error in the step status.

To validate before converting, use this JSON as the multipart `pipeline` field with the same CSV upload.

```json
{"pipeline":[{"step":"validate","params":{"expected_type":"csv"}},{"step":"convert","params":{"output_format":"json"}}]}
```

The API checks the header before acceptance. The worker validates the entire CSV and passes the saved file to conversion. Poll the same status URL for the ordered `steps` array. Its zero-based `current_step_index` is `0` during validation, `1` during conversion, and `null` whenever no step is running. Each entry includes the submitted step and parameters, state, attempts, and error. For a one-step job the legacy `step` field equals `steps[0]`.

If validation fails, its entry gives the reason and conversion is `SKIPPED` with zero attempts. An interrupted step gets one retry. The result endpoint returns `409` until a completed job publishes its JSON.

Missing or invalid keys receive `401`. A valid key for a different owner receives the same `404` as an unknown job ID, including when the file is ready.

## Verify

```sh
docker compose run --rm --build tests
docker compose down
```

Tests use isolated temporary directories and real API and worker processes. The 100 MB case prints peak process memory. See the [architecture](context/architecture.md) for crash behavior, the [project brief](context/project-brief.md) for the release target, and the [contributor guide](AGENTS.md) for review conventions.
