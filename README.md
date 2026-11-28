# File processing pipeline

Submit a file up to 100 MB and an ordered pipeline to `POST /jobs`. The API returns `202` and a job ID once it has saved the upload and queued the steps. Use the same owner's bearer key to check progress and download the result.

The contacts demo validates a CSV, selects `name` and `email`, converts the records to JSON, compresses the result, and sends its location to a local webhook receiver. It runs entirely on one host. [Run the five-step demo](#five-step-contacts-demo) · [Run the tests](#verify) · [Read the design decisions](DECISIONS.md)

## Tech stack

| Component | Technology |
| --- | --- |
| Runtime | Python 3.13 |
| API | FastAPI with Uvicorn |
| Job state and queue | SQLite |
| File storage | Local Docker volume shared by the API, file worker and webhook dispatcher |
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

The API listens on `http://127.0.0.1:8000`. One file worker processes the queue, so a second upload can receive its ID while the first job runs. A separate dispatcher sends webhooks. The named volume retains job state and files across container restarts. [Architecture](context/architecture.md)

## Five-step contacts demo

Set the owner key using [Run](#run). From the repository root, allow the example endpoint and start the optional receiver. It listens inside the Compose network. The [five-step pipeline](examples/contacts-notify.json) validates the contacts CSV, selects two columns, converts to JSON, compresses it, and sends a completion event.

**PowerShell**

```powershell
$env:PIPELINE_WEBHOOK_ENDPOINTS = '["http://receiver:8080/events"]'
docker compose --profile demo up --build -d
$api = 'http://127.0.0.1:8000'
curl.exe -fsS --retry 8 --retry-delay 1 --retry-all-errors "$api/openapi.json" -o NUL
$auth = @{ Authorization = "Bearer $API_KEY" }
$job = curl.exe -fsS -H "Authorization: Bearer $API_KEY" -F "file=@examples/contacts.csv;type=text/csv" -F "pipeline=<examples/contacts-notify.json" "$api/jobs" | ConvertFrom-Json
```

Poll these two lines until `delivery.state` is `DELIVERED`. If the job or delivery fails, inspect `$status.steps` for the error.

```powershell
$status = Invoke-RestMethod "$api$($job.status_url)" -Headers $auth
$status.delivery
```

```powershell
docker compose logs --no-log-prefix receiver
$file = Join-Path $env:TEMP "$($job.id).json.gz"
curl.exe -fsS -D - -H "Authorization: Bearer $API_KEY" "$api$($status.result_url)" -o $file
py -3.13 -c "import gzip,json,sys; print(json.load(gzip.open(sys.argv[1])))" $file
```

**POSIX shell** (curl, Python 3 and gzip)

```sh
export PIPELINE_WEBHOOK_ENDPOINTS='["http://receiver:8080/events"]'
docker compose --profile demo up --build -d
api=http://127.0.0.1:8000
curl -fsS --retry 8 --retry-delay 1 --retry-all-errors "$api/openapi.json" -o /dev/null
job=$(curl -fsS -H "Authorization: Bearer $API_KEY" -F "file=@examples/contacts.csv;type=text/csv" -F "pipeline=<examples/contacts-notify.json" "$api/jobs")
status_url=$(printf '%s' "$job" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status_url"])')
```

Repeat the status request until `delivery.state` is `DELIVERED`, then read the receiver log and download the attachment.

```sh
curl -fsS -H "Authorization: Bearer $API_KEY" "$api$status_url"
```

```sh
docker compose logs --no-log-prefix receiver
file=$(mktemp)
curl -fsS -D - -H "Authorization: Bearer $API_KEY" "$api$status_url/result" -o "$file"
gzip -dc "$file"
```

Match the logged `event_id` to `delivery.event_id`, and `job_id`, `state` and `result_url` to the owner's status. The download headers identify `<job-id>.json.gz` and `application/gzip`. The decoded records are

```json
[{"name":"Ada","email":"ada@example.net"},{"name":"Lee, Jo","email":"jo@example.net"}]
```

Use `docker compose --profile demo down` to stop the demo.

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

To validate the CSV on its own, send the following request. For JSON, use `examples/products.json`, `application/json`, and `"expected_type":"json"`.

```sh
curl -sS -H "Authorization: Bearer $API_KEY" -F "file=@examples/inventory.csv;type=text/csv" --form-string 'pipeline={"pipeline":[{"step":"validate","params":{"expected_type":"csv"}}]}' http://127.0.0.1:8000/jobs
```

After `202`, poll the returned `status_url`. On success, `result_url` serves the original uploaded bytes to the owner for the configured retention period. A malformed record makes the job and its validation step `FAILED`. The status includes the error, and a download request returns `409`.

To validate before converting, use this JSON as the multipart `pipeline` field with the same CSV upload.

```json
{"pipeline":[{"step":"validate","params":{"expected_type":"csv"}},{"step":"convert","params":{"output_format":"json"}}]}
```

The API checks the header before acceptance. The worker validates the entire CSV and passes the saved file to conversion. Poll the same status URL for the ordered `steps` array. Its zero-based `current_step_index` is `0` during validation, `1` during conversion, and `null` whenever no step is running. Each entry includes the submitted step and parameters, state, attempts, and error. For a one-step job the legacy `step` field equals `steps[0]`.

If validation fails, its entry gives the reason and conversion is `SKIPPED` with zero attempts. Set `PIPELINE_MAX_STEP_ATTEMPTS` in the Compose environment to configure interruption recovery. The positive integer limit includes the first attempt and defaults to 2. Recreate the worker to apply it. Invalid data and handled write failures end the job immediately. The result endpoint returns `409` until a completed job publishes its output.

Missing or invalid keys receive `401`. A valid key for a different owner receives the same `404` as an unknown job ID, including when the file is ready.

## Cancel a job and read progress

Send a POST to the job's cancellation endpoint with the owner's key.

```sh
curl -sS -X POST -H "Authorization: Bearer $API_KEY" http://127.0.0.1:8000/jobs/JOB_ID/cancel
```

For a queued or running job this returns `200` with the terminal `CANCELLED` status. Repeating it returns the same status. Completed steps retain their outputs and timings. The active step becomes `SKIPPED` with its attempts and last measured percentage. Unstarted steps become `SKIPPED` with zero attempts. The current index, error and result URL are null, and downloading returns `409`. If publication or failure commits first, cancellation returns `409` and the original outcome stands.

Poll `GET /jobs/JOB_ID` for UTC `created_at`, `started_at`, `finished_at`, `duration_ms` and the job's `error`. Each step has its latest attempt's start, finish, duration and `progress_percent`. Duration runs from start to finish, or to the time of polling for active work. Unknown times and durations are null. A retry starts a fresh measurement. CSV, JSON and gzip measure input bytes read, including parser read-ahead. ZIP measures member bytes written against its declared expanded size. Percentages are null until measurable, at most 99 during processing, and 100 on committed success. Intermediate percentages can update once per second. Fast steps can finish between polls.

## Transform JSON and download CSV

```sh
curl -sS -H "Authorization: Bearer $API_KEY" -F "file=@examples/products.json;type=application/json" -F "pipeline=<examples/transform-to-csv.json" http://127.0.0.1:8000/jobs
```

Poll and download as in the CSV example. The [example pipeline](examples/transform-to-csv.json) keeps records where `category` equals `"tea"`, trims and uppercases the label, and selects `sku` and `label` in that order. The attachment is named `<job-id>.csv`, is served as `text/csv`, and contains:

```csv
sku,label
0017,GREEN
```

- Both formats accept `validate` alone or as the first step before `transform` or `convert`. Its `expected_type` must match the upload. A terminal transform preserves the input format. Convert accepts the opposite format in `output_format`.
- Transform applies `filter` first, then `operations` in list order (`trim`, `uppercase`, `lowercase` on strings), then `select_columns` in list order. Supply at least one of the three parameters. String equality is case-sensitive. Numeric equality compares exact values. Booleans and numbers are distinct. Missing requested fields or incompatible operations fail the step.
- A JSON upload uses UTF-8 and a top-level array. Admission checks the opening bracket. The worker reads through EOF and requires flat objects with distinct keys and scalar values. JSON transforms preserve scalar types. JSON numbers in filters, status, and output retain their numeric value, including integers beyond 64 bits and exact decimals.
- JSON-to-CSV uses the first object's key order. That object must have at least one field, and each key must be a nonblank, printable CSV column name. Valid names keep their original spelling and spaces. Later objects must have the same keys, in any order. Strings retain their contents, numbers use exact numeric text, booleans use `true` or `false`, and null produces an empty cell. CSV-to-JSON reads every cell as a string. Standard CSV quoting handles commas, quotes, and embedded newlines.
- An empty JSON array converts to a zero-byte CSV because it carries no column names. A transform that filters out every record writes `[]` for JSON or the known header for CSV. A header-only CSV converts to `[]`. JSON downloads use `application/json` and the filename `<job-id>.json`.

## Download gzip or extract a ZIP

Submit the [four-step contacts pipeline](examples/contacts-gzip.json) with the sample CSV.

```sh
curl -sS -H "Authorization: Bearer $API_KEY" -F "file=@examples/contacts.csv;type=text/csv" -F "pipeline=<examples/contacts-gzip.json" http://127.0.0.1:8000/jobs
```

The worker validates the CSV, selects `name` and `email`, converts to JSON, then gzips the JSON bytes. Download the result URL as above. The attachment is `<job-id>.json.gz` with media type `application/gzip`. Gzip can also be the only step or follow CSV output, producing `<job-id>.csv.gz`.

To download the CSV from an archive, send a `.zip` file with media type `application/zip` and this pipeline field.

```json
{"pipeline":[{"step":"decompress","params":{"algorithm":"zip","output_format":"csv"}}]}
```

The download is named `<job-id>.csv` and preserves the member's bytes. Use `"output_format":"json"` for a JSON member. Extraction must be first. Subsequent validation, transform, conversion, and final gzip steps consume the extracted format. Extraction checks the member suffix and CSV header or JSON array opening. Include a validation step to check every record.

ZIP support covers ordinary single-disk archives with one regular data member, optional directories, and a central directory up to 64 KiB. Stored and deflated members are supported. Encrypted, ZIP64, special-file, and unsafe-path entries fail extraction. The worker chooses its own destination filename.

Set `PIPELINE_MAX_EXPANDED_BYTES` to a positive integer in the Compose environment to change the worker's extraction limit (default 100,000,000). Recreate the worker to apply it. The limit counts member bytes during extraction. The separate upload limit remains 100,000,000 file bytes.

## Receive a completion webhook

Set `PIPELINE_WEBHOOK_ENDPOINTS` to a JSON array of complete HTTP or HTTPS URLs reachable from the dispatcher container, for example `["https://partner.example/events"]`. Use canonical URL spelling, including the exact path and query. URL usernames, passwords and fragments are invalid. The default list is empty. Recreate the API and dispatcher to apply changes.

Append this final step to the [contacts pipeline](examples/contacts-gzip.json), substituting your configured endpoint.

```json
{"step":"notify","params":{"webhook_url":"https://partner.example/events"}}
```

File publication makes the job `COMPLETED` and exposes the result immediately. The dispatcher sends a JSON POST using the same payload on every attempt. Resolve its relative `result_url` against the file processing API base URL. Downloading requires the owner's key.

```json
{"event_id":"evt-example","job_id":"job-example","state":"COMPLETED","result_url":"/jobs/job-example/result"}
```

Set `PIPELINE_MAX_WEBHOOK_ATTEMPTS` in the Compose environment and recreate the worker to change the budget for newly published events. The default is three total attempts, including the first. Each send has a five-second deadline. Record the event ID together with the receiver's effect so a retry after a lost acknowledgment can safely acknowledge the same event again.

Owner status includes `delivery.event_id`, `state`, `attempts`, `max_attempts`, `error` and UTC `next_attempt_at`. Pending events are due at publication. A claim counts one attempt and marks the delivery `SENDING`. A 2xx response marks it `DELIVERED`.

- Connection failures, timeouts, interrupted claims, receiver disconnects, HTTP 429 and HTTP 5xx use `RETRY_WAIT` while budget remains. Status shows the last error and the next send time. Delays start at one second and double to a 60-second maximum. A restart preserves the due time. The notify step is pending between sends.
- Spending the last attempt on a retryable failure marks delivery `EXHAUSTED`. Redirects, other 4xx responses, and revoked endpoints mark it `FAILED` immediately. Both states mark notify failed. The job retains its completed state and file-step history.

When upgrading a 3.1 volume, stop the running services with `docker compose stop api worker dispatcher`, then run `docker compose up --build -d`. This prevents older senders or cleanup workers from using the new queue. Events already published keep one total attempt. Recovery marks an interrupted legacy send `EXHAUSTED` with its receiver outcome unknown. Previously terminal outcomes and deadlines are preserved.

## Result retention

### Download a completed step

The owner can download a completed file step while the next step runs, or inspect its output after a later failure. Poll for the step's `result_url` and download it with the same bearer key. The endpoint is `GET /jobs/{id}/steps/{index}/result`, with a zero-based index. This POSIX shell example uses `jq`.

```sh
job_id=$(curl -fsS -H "Authorization: Bearer $API_KEY" -F "file=@examples/products.json;type=application/json" -F "pipeline=<examples/transform-to-csv.json" http://127.0.0.1:8000/jobs | jq -r .id)
while true; do
  status=$(curl -fsS -H "Authorization: Bearer $API_KEY" "http://127.0.0.1:8000/jobs/$job_id") || break
  step_url=$(printf '%s\n' "$status" | jq -r '.steps[0].result_url // empty')
  if [ -n "$step_url" ]; then
    curl -fsS -H "Authorization: Bearer $API_KEY" "http://127.0.0.1:8000$step_url"
    break
  fi
  printf '%s\n' "$status" | jq -e '.state == "PENDING" or .state == "PROCESSING"' >/dev/null || break
  sleep 1
done
```

Each step URL lasts throughout active processing. After completion or cancellation the default window is one hour (`PIPELINE_INTERMEDIATE_RETENTION_SECONDS`). After failure the default is 24 hours (`PIPELINE_FAILED_JOB_RETENTION_SECONDS`). Both settings take positive integer seconds and apply to future terminal transitions. The final result URL follows its own deadline. Webhook retries extend only the final result. A step without published output (including `notify`) returns `409`. An expired or historically reclaimed output returns `410`. An unexpectedly missing in-window published file is a storage error (`500`).

### Resume a failed file step

If the worker ran out of disk space or exhausted its automatic attempts after interruptions, the owner's status shows `can_resume: true` and a UTC `resume_expires_at`. Once space or worker availability is restored, send the resume request with the owner's key.

```sh
curl -fsS -X POST -H "Authorization: Bearer $API_KEY" "http://127.0.0.1:8000/jobs/$job_id/resume"
```

A `202` returns the original `id` and `status_url`. The failed step reopens its saved input with a fresh automatic attempt budget. Completed steps keep their history. A second request while queued or running returns `409`, as do data failures and legacy failures without a recorded cause. At the deadline the endpoint returns `410` and status retains the expiry time. An unexpectedly missing checkpoint inside the window returns `500` and leaves the job failed.

### Download the final result

Results are available for 24 hours after publication by default. Set `PIPELINE_RESULT_RETENTION_SECONDS` to a positive integer and recreate the services to change the lifetime for future results. Poll the owner's status URL for the UTC `result_expires_at` deadline. It is null before publication and while delivery is pending, sending or waiting to retry. While held, the published result stays downloadable. Successful and failed delivery both guarantee a full retention window from delivery finish, using the lifetime saved at publication. The later of this deadline and the original deadline applies.

At the deadline, status still reports `COMPLETED` with its step history, `result_url` becomes null and new owner downloads receive `410 Gone`. A download admitted before the deadline can finish. Another owner's key continues to receive `404`.

The worker can reclaim an upload once the job ends and no published output needs its bytes. A file shared by several outputs stays on disk until their last deadline. Physical deletion runs between jobs and while idle. On older volumes, a completed final result with an unknown publication time gets 24 hours from the first upgrade. Restarting the services preserves that deadline. [Retention tests](tests/test_retention.py)

For the first upgrade from a version without retention, finish active uploads, run `docker compose stop api worker`, then `docker compose up --build -d` with the same data volume. Older upload handlers did not take the lock used during the initial orphan inventory.

## Verify

```sh
docker compose run --rm --build tests
docker compose down
```

Tests use isolated temporary directories and real API and worker processes. The 100 MB case prints peak process memory. See the [architecture](context/architecture.md) for crash behavior, the [project brief](context/project-brief.md) for the release target, and the [contributor guide](AGENTS.md) for review conventions.
