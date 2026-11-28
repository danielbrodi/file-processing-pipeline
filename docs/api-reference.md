# API and configuration

The [quickstart](../README.md#try-it-with-a-csv) runs on `http://127.0.0.1:8000`. URLs in responses are relative to that base. All job endpoints require `Authorization: Bearer <key>`.

## Endpoints

| Request | Response |
| --- | --- |
| `POST /jobs` | Multipart `file` and `pipeline` fields. Returns `202` with `id` and `status_url` once the complete upload and ordered steps are durable. |
| `GET /jobs/{id}` | Job state, ordered steps, progress, errors and available download links. |
| `GET /jobs/{id}/result` | The published file, named `<job-id>.<format>`. Supports byte ranges. |
| `GET /jobs/{id}/steps/{index}/result` | The output of a completed file step, named `<job-id>.step-<index>.<format>`. Indexes start at zero. |
| `POST /jobs/{id}/resume` | Requeues an eligible failed file step and returns `202` with the original `id` and `status_url`. |
| `POST /jobs/{id}/cancel` | Cancels queued or running work and returns its status. Repeating a successful cancellation returns the same status. |

### Status and errors

File jobs move from `PENDING` to `PROCESSING`, then to `COMPLETED`, `FAILED` or `CANCELLED`. A queued job can also be cancelled. Each step reports its parameters, state, attempt count, error, timing, percentage and result URL. The single-step compatibility field `step` equals `steps[0]`. The zero-based `current_step_index` is null whenever no step is running.

Dates are UTC. Job duration runs from its first start to finish (or the current time while running). Step timings describe its latest attempt. Unknown values are null. Progress measures input bytes for records and gzip, and expanded member bytes written for ZIP. Updates are at most once per second and can include parser read-ahead. During processing the percentage is at most 99. Success sets it to 100.

Each claimed file attempt has its own deadline, including a successor claimed during handoff. Queue wait is excluded. At timeout the job and step become `FAILED`. The step reports `failure_code: "TIMEOUT"` and an error such as `Step 1 (convert) exceeded its 600-second timeout`. Later steps are skipped, and earlier committed outputs remain available under the failure retention policy. Resuming the same job starts the failed step with a fresh deadline and retry budget. Other file failures may report `ENOSPC` or `INTERRUPTED`; a step without a classified failure has a null code.

An invalid record fails the active step. Later steps become `SKIPPED`, and the job error identifies what went wrong. On cancellation, completed steps retain their history, the active step becomes `SKIPPED` with its last percentage, and unstarted steps have zero attempts. Publication and cancellation are serialized. The first committed outcome wins.

| HTTP status | When to expect it |
| --- | --- |
| `400` | Invalid multipart body or boundary. |
| `401` | Missing or invalid bearer key. |
| `404` | Unknown job, another owner's job, or unknown step position. |
| `409` | No published output for this job or step, or cancellation conflicts with a completed or failed job. A notify step has no downloadable file. Resume also returns `409` for a job or failure outside its scope. |
| `410` | The download or resume window expired, or a historical intermediate was recorded as reclaimed. |
| `413` | More than 100,000,000 file bytes, or more than 64 KiB of pipeline instructions. The API counts the bytes even without a `Content-Length` header. |
| `415` | Unsupported file type, content type or initial content check. |
| `422` | Missing or duplicate multipart fields, invalid pipeline JSON, step order or parameters, or unapproved callback URL. |
| `500` | Storage or other server error, including an unexpectedly missing live output or resume checkpoint. |

### Resume a failed job

After a file attempt times out, runs out of disk space, or exhausts its interruption retries, check `can_resume` and the UTC `resume_expires_at`. Once the underlying problem is resolved, use the same owner's key before that deadline. For example, in the POSIX quickstart's shell:

```sh
curl -fsS -X POST -H "Authorization: Bearer $API_KEY" "$api$status_url/resume"
```

The job returns to `PENDING` with its original ID. The worker starts at the failed step with its saved input and a fresh interruption budget. Earlier completed steps retain their files, timestamps and attempt counts. Each new attempt receives a new number. A resume accepted before expiry keeps the checkpoint available while waiting in the queue. A concurrent second request receives `409` while the job is queued or running. After expiry, `can_resume` is false, `resume_expires_at` still shows the original deadline, and resume returns `410`. If an in-window checkpoint is unexpectedly missing, resume returns `500` and leaves the job failed. Correct malformed records in a new upload. Webhook failures use the separate delivery policy. Historical failures without a recorded cause remain viewable to their owners.

### Download an intermediate

A step's `result_url` appears as soon as the worker commits its output. An owner can inspect that file during a later step or after a downstream failure. For the [JSON transform and conversion example](../examples/transform-to-csv.json), step 0 contains the transformed JSON and the final URL serves the CSV. Using the quickstart's POSIX shell with this job's status URL:

```sh
status=$(curl -fsS -H "Authorization: Bearer $API_KEY" "$api$status_url")
step_url=$(printf '%s' "$status" | jq -ej '.steps[0].result_url')
curl -fsS -H "Authorization: Bearer $API_KEY" "$api$step_url"
```

## Files and pipeline parameters

Supply each step once, in this order. Choose the steps your file needs. ZIP input starts with extraction. Validation can run alone, or first for CSV/JSON, or after ZIP extraction. A final notify step requires a preceding file operation other than standalone validation.

| Step name | Parameters | Output |
| --- | --- | --- |
| `decompress` | `{"algorithm":"zip","output_format":"csv"}` or `"json"` as the output format | Exact bytes of the single data member. |
| `validate` | `{"expected_type":"csv"}` or `{"expected_type":"json"}` matching the input | Same file after checking every record. |
| `transform` | At least one of `filter`, `operations`, or `select_columns`. See the [full parameters](../examples/transform-to-csv.json). | Records in their existing format. |
| `convert` | `{"output_format":"json"}` for CSV input, or `{"output_format":"csv"}` for JSON | The other record format. |
| `compress` | `{"algorithm":"gzip"}` | A `.csv.gz` or `.json.gz` attachment with media type `application/gzip`. |
| `notify` | `{"webhook_url":"https://partner.example/events"}` | A delivery event for an approved endpoint. |

**CSV.** Upload UTF-8 (optional BOM), comma-delimited data, a `.csv` filename, and a compatible media type such as `text/csv`. Admission checks that column names are distinct, nonblank and printable. The worker checks every record's width. Quoted commas and embedded newlines are supported. CSV-to-JSON retains cell text, including leading zeros. A header-only file converts to `[]`.

**JSON.** Upload a UTF-8 JSON array as a `.json` file with `application/json`. Admission checks for an opening array. The worker requires flat objects, distinct keys and scalar values through EOF. JSON-to-CSV uses the first object's keys as the header. At least one nonblank printable key is required for a nonempty array. Later objects must have the same keys, in any order. Null becomes an empty cell, booleans become `true` or `false`, and numbers retain exact numeric text. An empty array produces a zero-byte CSV because it has no headers.

**Transform.** Filter first by scalar equality, apply string operations in order (`trim`, `uppercase`, `lowercase`), then select fields in the order requested. Equality is case-sensitive for strings and exact for numbers. Booleans and numbers are distinct. Missing fields and type mismatches fail the step. Filtering every record from a JSON array produces `[]`. CSV retains its header.

**ZIP.** Upload an ordinary, single-disk `.zip` archive with media type `application/zip`. It may contain directories and one regular CSV or JSON member, stored or deflated. The central directory is limited to 64 KiB. Encrypted, ZIP64, special-file and unsafe-path entries fail extraction. The worker counts expanded bytes as it writes the member to its own destination. It checks the extracted suffix and CSV header or JSON opening. Add validation for a full record check.

Upload and record processing stream to disk. Peak memory also depends on the widest CSV record or JSON token and the encoded output record. The file supervisor admits one job per available slot on a single host. Each active job uses at most one file child, and the API continues accepting uploads while the pool is full. [Measured memory and trade-offs](../DECISIONS.md#1-large-file-handling)

## Webhook delivery

Publish the final file and enqueue a delivery in one transaction. The owner can download the file as soon as the job reports `COMPLETED`. The dispatcher sends a JSON POST with a stable event ID to the configured URL.

```json
{"event_id":"evt-example","job_id":"job-example","state":"COMPLETED","result_url":"/jobs/job-example/result"}
```

Each send has a five-second deadline. A 2xx reply means `DELIVERED`. Connection loss, timeout, interrupted sends, HTTP 429 and 5xx enter `RETRY_WAIT` while budget remains. Delays double from one second to a maximum of 60 seconds. Redirects, other 4xx replies and revoked endpoints are terminal. Owner status includes `delivery.state`, `event_id`, `attempts`, `max_attempts`, `next_attempt_at` and `error`.

A receiver can process a send whose acknowledgment is lost. Record the event ID with its effect to deduplicate retries. Terminal failure or exhaustion marks the notify step failed while the file job remains complete. The request contains the owner-scoped URL. Only the API has the owner's key. [Run the contacts demo](contacts-demo.md)

## Configuration

Set these in the Compose environment before starting the service. Run `docker compose up --build -d` after changes so affected containers are recreated.

| Variable | Default | Meaning |
| --- | --- | --- |
| `PIPELINE_API_KEYS` | Required | JSON object mapping stable owner IDs to distinct private bearer keys. Add an entry to provision a new client and share that key privately with its owner. Preserve the ID when rotating a key to retain access to existing jobs. |
| `PIPELINE_PORT` | `8000` | Host port bound on loopback. Use this port in the example URLs if changed. |
| `PIPELINE_FILE_WORKERS` | `2` | Positive number of concurrently executing file jobs per volume. Set to 1 for serial execution. |
| `PIPELINE_STEP_TIMEOUT_SECONDS` | `600` | Positive integer seconds per claimed file attempt. Must fit a UTC deadline. Applies to file steps; webhook delivery has separate limits. |
| `PIPELINE_MAX_STEP_ATTEMPTS` | `2` | File worker interruption budget per step and per resume round, including the first attempt. |
| `PIPELINE_MAX_EXPANDED_BYTES` | `100000000` | Maximum bytes extracted from a ZIP member. |
| `PIPELINE_WEBHOOK_ENDPOINTS` | Empty list | JSON array of complete HTTP or HTTPS URLs approved by the operator. Use canonical spelling and exact path and query. Credentials and fragments are invalid. |
| `PIPELINE_MAX_WEBHOOK_ATTEMPTS` | `3` | Total send budget saved with each new event. |
| `PIPELINE_RESULT_RETENTION_SECONDS` | `86400` | Final-result lifetime saved at publication. |
| `PIPELINE_FAILED_JOB_RETENTION_SECONDS` | `86400` | Step-output lifetime after failure. Also protects the input of an eligible failed step, including a first step's original upload. |
| `PIPELINE_INTERMEDIATE_RETENTION_SECONDS` | `3600` | Step-output lifetime after completion or cancellation. |

Size, attempt and lifetime settings accept positive integers.

## Retention and upgrades

Step outputs remain downloadable while the job is active. Completion or cancellation starts a one-hour window. Failure starts a 24-hour window and a resumable failure also retains its checkpoint. These defaults are configurable. Upgrades preserve deadlines already recorded. Final downloads have a separate 24-hour default. Pending delivery holds the final result until delivery finishes, then provides a full saved retention window. When a download expires, the status URL still serves job history, the corresponding download link is null, and a new request to that link returns `410`. Physical files remain while any active reference needs them. A range or full download admitted before expiry can finish.

The API, worker and dispatcher share the named volume. Keep that volume on upgrades. Before upgrading an existing installation, finish active uploads and run `docker compose stop` to stop the old API, worker and dispatcher. Start the new services together with `docker compose up --build -d` using the same volume. The pool uses existing job and step rows. The new supervisor recovers interrupted file attempts as slots become available, including when the new pool is smaller. Stop older workers first because they assume any running file attempt can be retried.

Ownerless historical jobs stay inaccessible. A legacy completed result whose publication time is unknown receives 24 hours from the first retention migration. Missing historical intermediate finish times receive no new download window. Previously published single-attempt webhook events retain their budget. An interrupted legacy send exhausts it with the receiver's outcome unknown. Restarts preserve recorded deadlines and delivery outcomes. [Storage and recovery](../context/architecture.md)
