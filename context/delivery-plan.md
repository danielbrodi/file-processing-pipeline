# Delivery plan

The slices below preserve the implementation order and acceptance criteria for milestones 2 and 3. Both milestones are implemented. This document describes those milestones at delivery. Later releases added standalone validation, intermediate downloads and failed-job resumption. The [API reference](../docs/api-reference.md) describes the current behavior. [Project brief](project-brief.md#delivery-milestones) · [Five-step demo](../docs/contacts-demo.md) · [Measurements](../DECISIONS.md#1-large-file-handling)

## Starting point

Milestone 1 accepted an authenticated multipart CSV upload and one `convert` step. Before returning `202`, it saved the input and committed the owner, job, and step in SQLite. One worker claimed jobs and wrote a new file per attempt. Status exposed a single `step` and every download was JSON. The release retains this client workflow and its ownership, two-client queueing, crash recovery, disk-full, and upload-limit tests. [Architecture](architecture.md) · [Integration tests](../tests/test_jobs.py)

| Setting | Release requirement | Implemented default |
| --- | --- | --- |
| ZIP expansion | Enforce a configurable limit on bytes actually extracted. The upload limit remains 100,000,000 file bytes. | 100 MB expanded (100,000,000 bytes) |
| Result lifetime | Configure retention for completed results and keep them downloadable throughout notification retries. | 24 hours after publication, with a full saved retention window after terminal delivery |
| Webhook attempts | Bound retries with backoff and make the attempt limit configurable. Count the first send. | Three total attempts |

## Milestone 2 — File processing and chaining

### 2.1 Ordered steps, status, and validation

Build on the milestone 1 queue. Migrate the current one-row-per-job step table to identify steps by job and position. Map existing steps to position zero and preserve owners, attempts, results, and errors. Persist the entire checked sequence in the acceptance transaction. Implement `validate → convert` first. Validation checks expected format and corruption, records size and type, and passes the validated input forward.

Expose an ordered `steps` array and a zero-based `current_step_index` in `GET /jobs/{id}`. Use `null` when no step is running. For a single-step job, also return the existing `step` object with its original fields and meanings. Example while conversion is running:

```json
{
  "id": "job-17",
  "state": "PROCESSING",
  "current_step_index": 1,
  "steps": [
    {"step":"validate","params":{"expected_type":"csv"},"state":"COMPLETED","attempts":1,"error":null},
    {"step":"convert","params":{"output_format":"json"},"state":"RUNNING","attempts":1,"error":null}
  ],
  "result_url": null
}
```

**Accept when** a paused conversion yields the status above, and a malformed input that fails validation leaves the job and validation step `FAILED`, conversion `SKIPPED`, and no result. Run the unmodified [single-step upload](../examples/convert.json) with [inventory.csv](../examples/inventory.csv) through `POST /jobs`. Assert `202`, the original `id` and `status_url`, then read `state`, `step.step`, `step.params`, `step.state`, `step.attempts`, `step.error`, and `result_url` as a milestone 1 client would. At completion, check `step` agrees with `steps[0]` and the download contains `"code":"0017"`. Also retrieve a pre-migration completed job with its original owner key.

### 2.2 Step boundaries and recovery

Depends on 2.1. Record each step's input reference, attempt, and start time. Write to an attempt-specific file. Once durable, commit its output reference, completion time, and step state together. The next step reads that committed reference. Keep file processing outside SQLite write transactions. Attribute terminal errors to the failing step and skip later steps.

**Accept when** killing the worker after a later step writes output but before it commits reruns only that interrupted step under the same job ID. Kill it again in a separate run immediately after step completion and verify recovery starts the next step. Earlier attempt counts stay unchanged and unpublished files cannot be downloaded. Retain the regression that removes a partial output before recording a handled write failure.

### 2.3 Transform CSV/JSON and convert JSON to CSV

Depends on 2.2. Extend upload admission to actual JSON files and persist the output format so downloads carry the correct metadata. Process JSON arrays of flat records incrementally. Support field selection, equality filtering, and uppercase, lowercase, and trim on strings in CSV and JSON. A missing requested field or an incompatible value fails the step with the field and operation in its error.

**Implemented parameter order.** Send `products.json` as the multipart `file` and the following JSON as the `pipeline` field. The worker filters, applies string operations in list order, then selects fields.

```json
{
  "pipeline": [
    {"step":"transform","params":{
      "filter":{"field":"category","equals":"tea"},
      "operations":[{"field":"label","op":"trim"},{"field":"label","op":"uppercase"}],
      "select_columns":["sku","label"]
    }},
    {"step":"convert","params":{"output_format":"csv"}}
  ]
}
```

**Accept when** authenticated `POST /jobs` receives an actual JSON array with a tea record (`sku` is `"0017"`, `label` is `" green "`) and a nonmatching record. Poll the returned ID and download the result. Check the `Content-Disposition` filename (`<job-id>.csv`), `Content-Type: text/csv`, and parsed CSV headers and values: one row with `0017` and `GREEN`. Exercise selection, filtering, and all three string operations on CSV and JSON, including quoted commas and newlines. Cover missing fields, a string operation on a numeric value, and nested JSON outside the supported flat shape.

### 2.4 Gzip, ZIP, and the four-step acceptance run

Depends on 2.3 and its format-aware upload and download paths. Stream gzip output. Admit actual ZIP uploads and extract exactly one regular data file. Reject archives with zero or multiple regular data files. Write within the job directory, count decompressed bytes as they are written, and remove incomplete output on failure.

**Accept when both public API paths pass:**

- Upload a contacts CSV through `POST /jobs` with the first four steps from the [documented pipeline](project-brief.md#example-pipeline-definition). Include multiple rows and an extra column. Download the gzip result, verify its attachment filename (`<job-id>.json.gz`) and `application/gzip` media type, decompress it, and compare all records and values with the expected `name` and `email` pairs.
- Upload ZIP bytes through `POST /jobs` with an extraction step. Download the extracted CSV and verify its attachment filename, `text/csv` media type, and contents against the archived fixture. Reject an ambiguous multi-file archive. With a small configured expansion limit, upload an archive whose compressed size fits but whose extracted bytes cross the limit during writing. Verify the step fails and its partial file is unavailable.

### 2.5 Cancellation and progress

Can start after 2.2. Enforce cancellation for owner-scoped pending and processing jobs. Use conditional state changes so the first committed outcome wins. Track step timings and report percentage when measurable. Throttle progress writes and include the job ID in structured API and worker logs.

**Accept when** cancellation of a queued job prevents its claim. Hold a running job just before publication and exercise both commit orders: cancellation first leaves it cancelled with no result, publication first leaves it completed with a downloadable result. Check step status while a long conversion runs, and verify another upload can still queue.

### 2.6 Retention and restartable cleanup

Depends on 2.2 artifact tracking and 2.5 terminal outcomes. Retain inputs and intermediates while active work or recovery can use them. After a terminal outcome, remove them, preserving any file that is also the published result. Expire results under the configured retention policy. Reconcile abandoned attempt files and resume incomplete deletions after restart.

**Accept when** a controlled clock proves active and recoverable inputs survive cleanup, terminal jobs release intermediates, and an expired result ceases to download. Interrupt cleanup between deleting a file and recording the deletion, then restart it and verify cleanup finishes without removing a live file. Milestone 3 adds the pending-delivery case to this test.

## Milestone 3 — Webhook notification

### 3.1 Publish the result and schedule delivery

Depends on the 2.4 file pipeline and 2.6 retention tracking. In one SQLite transaction, publish the durable result and save a pending notification with a stable event ID. File success makes the job `COMPLETED` and the result downloadable to its owner. Report delivery state and error separately. Send only to operator-approved callback destinations. The receiver gets the event ID, job status, and result location. Never forward the owner's API key.

**Accept when** the full five-step contacts example runs through `POST /jobs`, the owner's download passes the 2.4 checks, and a test receiver observes a payload matching that job's status and result location. Verify the receiver gets no owner credential, the download still requires the owner's key, and an unapproved destination receives no request. Kill the worker after publication but before sending and verify the pending notification survives.

### 3.2 Retry delivery and expose its outcome

Depends on 3.1. Persist delivery attempts, errors, and the next send time. Retry connection failures, timeouts, `429`, and `5xx` with bounded backoff. Reuse the event ID on every attempt, including after restart. Hold the result available through the entire retry window even when ordinary retention would expire sooner. The dispatcher treats `2xx` as acknowledgment, and redirects and other `4xx` as terminal.

**Accept when** a receiver records an event then closes the connection before replying. On retry it sees the same event ID and can deduplicate the effect. Test retryable responses, a terminal rejection, success on retry, and exhaustion. Advance the clock past ordinary expiry while a retry is pending and download as the owner. Across retries, file-step attempt counts stay unchanged.

Selected owner status fields after a `convert → notify` job publishes its JSON and delivery exhausts the default three-attempt budget. The owner sees `200` on both status and result during the retention window.

```json
{
  "id": "job-23",
  "state": "COMPLETED",
  "current_step_index": null,
  "steps": [
    {"step":"convert","params":{"output_format":"json"},"state":"COMPLETED","attempts":1,"error":null},
    {"step":"notify","params":{"webhook_url":"https://partner.example/events"},"state":"FAILED","attempts":3,"error":"HTTP 503"}
  ],
  "result_url": "/jobs/job-23/result",
  "delivery": {"event_id":"evt-23","state":"EXHAUSTED","attempts":3,"max_attempts":3,"next_attempt_at":null,"error":"HTTP 503"}
}
```

### 3.3 Release verification

Depends on 2.5, 2.6, and 3.2. From a fresh checkout, run the Compose services, full integration suite, and README example. Document the supported formats, operations, configuration, and owner-scoped download workflow.

**Accept when** both milestone acceptance pipelines pass through the public API, along with the single-step compatibility, cancellation race, restart recovery, cleanup, ownership, and callback failure cases. Record peak memory on representative 100 MB inputs, including parser and output buffers, and verify upload limits without a declared size. Update the [design decisions](../DECISIONS.md) with observed trade-offs and the implementation retrospective. Intermediate downloads were optional in this milestone. The current release serves committed file-step outputs to their owner.
