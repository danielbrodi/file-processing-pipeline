# File processing pipeline

## Client workflow

A client submits a file of up to **100 MB** together with an ordered list of processing steps and their parameters. The upload API checks the file type before accepting it. Once the upload is accepted, the API returns a job ID so the client can leave processing to a background worker.

The queue tracks work awaiting execution. A worker executes steps in order and passes each output to the next step. Storage holds input files, intermediate artifacts, and final outputs. The status API exposes the job state, current step, percentage when measurable, and any failure details. On completion it provides a result location for download. Results have a configurable retention period. An owner can download each completed file step, even while its successor runs.

## Processing steps

The release supports chaining all five step types. The first milestone delivered CSV-to-JSON conversion from upload through download.

| Step | Behavior |
| --- | --- |
| Validate | Check the expected format, detect malformed records, and record size and type. A validation-only CSV or JSON job publishes the original upload on success. |
| Transform | For CSV and JSON, filter rows or records by criteria, select columns or fields, and apply simple value transformations such as uppercase, lowercase, and trim. |
| Convert | Convert CSV to JSON and JSON to CSV. Allow the conversion logic to be extended to other formats. |
| Compress or decompress | Support gzip compression and ZIP extraction. |
| Notify | Send a completion webhook containing the job status and result location. |

For example, a client could submit a contacts CSV with this sequence:

1. Validate that the file contains CSV data.
2. Select the `name` and `email` columns.
3. Convert the selected records to JSON.
4. Compress the JSON with gzip.
5. Send the result location to the client's webhook.

### Example pipeline definition

```json
{ "pipeline": [ {"step": "validate", "params": {"expected_type": "csv"}}, {"step": "transform", "params": {"select_columns": ["name", "email"]}}, {"step": "convert", "params": {"output_format": "json"}}, {"step": "compress", "params": {"algorithm": "gzip"}}, {"step": "notify", "params": {"webhook_url": "https://..."}} ]}
```

## Delivery milestones

1. **Upload through download (implemented).** A client uploads a CSV, receives a job ID, checks its status, and downloads the converted JSON. [Example](../README.md#try-it-with-a-csv)
2. **File processing and chaining (implemented).** The four-step contacts example produces a gzip containing each input contact's name and email. JSON-to-CSV conversion and ZIP extraction also have public API coverage. [Archive tests](../tests/test_archives.py) · [Record tests](../tests/test_transforms.py)
3. **Webhook notification (implemented).** The five-step example publishes the result and queues a completion event. The event identifies the job, its state and its owner-scoped result location. Delivery retries reuse the event ID and hold the download through the retry window. [Local demo](../docs/contacts-demo.md) · [Retry tests](../tests/test_delivery_retries.py)

See the [developer delivery plan](delivery-plan.md) for slice order, dependencies, and acceptance checks.

## Job lifecycle and records

A job starts **PENDING**, enters **PROCESSING** when a worker begins, and becomes **COMPLETED** when processing finishes successfully. A terminal file-step failure puts the job in **FAILED**. If the SQLite enqueue transaction fails, the API cannot acknowledge a new job. A failed claim transaction rolls back, so the accepted job remains queued for the worker after recovery. Pending or processing jobs can be **CANCELLED** at the client's request.

Each step has its own state: **PENDING**, **RUNNING**, **COMPLETED**, **FAILED**, or **SKIPPED**. A failed step carries an error message. When a failure stops the chain, remaining steps are marked skipped. The client should be able to tell which step failed and why.

| Record | Information it carries |
| --- | --- |
| Job | Unique ID, user or API-key reference, input file, pipeline definition, overall state, current step index, final file or error, and creation, start, and completion times. |
| Job step | Parent job, position, type and parameters, state, input and output references, error details, start and completion times, and duration. |
| File reference | Unique ID, storage path, original filename, byte size, content type, creation time, and expiry time. |

## Reliability and visibility

- **Memory.** Design for bounded memory at the upload limit. Prefer streaming uploads and processing where the format allows, chunked transformations, and disk-backed intermediate files. Account for parser and output buffers as well as the upload itself.
- **Recovery.** Define retryable failures, the treatment of partial progress, and what a client sees when processing stops. Report webhook delivery separately and reuse the event ID across retries so receivers can deduplicate.
- **Retention.** Define separate lifetimes for input, intermediate, and final files and a way to recover cleanup work after a crash. The final result lifetime is configurable and defaults to 24 hours.
- **Observability.** Expose each step’s status. When progress within a step can be measured, choose an update frequency that balances visibility and write overhead.

## Delivery and verification

- Use Python 3.11 or newer. The selected project runtime is **Python 3.13**. Build the API with a Python web framework of the team’s choice. Provide a job queue, workers, and file storage. Local filesystem storage is acceptable.
- Package the service with a `Dockerfile` and `docker-compose.yml`. The README should explain how to start the service and run tests, list the implemented steps, and include a runnable example API call that uploads a file with its pipeline.
- Provide **at least six meaningful tests**. Cover upload and job creation, end-to-end pipeline execution, step failure handling, status tracking, and result retrieval. A sixth case could verify that the size limit also holds when the client omits the file size.
- The release supports owner-requested recovery from eligible file-step failures. Independent step execution, file-type auto-detection and processing-time estimates are outside this release.

### Should have

- Stream uploads so the entire file never has to fit in memory.
- Report progress for each step, including a percentage when it can be measured.
- Make retry behavior configurable.
- Emit structured logs with a job identifier so one job can be traced across the API and workers.

### Testing guidance

First prove the path from upload to result download with a simple pipeline, then add steps incrementally. Use real CSV and JSON fixtures. Useful failure cases include malformed input and a disk filling up while a worker writes an output.

## Implementation references

The architecture note describes the API, file worker and dispatcher. The runnable examples give the accepted pipeline parameters. Design decisions record the measured memory use, failure and cleanup behavior, progress tracking and release retrospective. [Architecture](architecture.md) · [Examples](../README.md#try-it-with-a-csv) · [Design decisions](../DECISIONS.md)
