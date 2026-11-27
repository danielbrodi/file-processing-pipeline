# File processing pipeline

## Client workflow

A client submits a file of up to **100 MB** together with an ordered list of processing steps and their parameters. The upload API checks the file type before accepting it. Once the upload is accepted, the API returns a job ID so the client can leave processing to a background worker.

The queue tracks work awaiting execution. A worker executes steps in order and passes each output to the next step. Storage holds input files, intermediate artifacts, and final outputs. The status API exposes the job state, current step, percentage when measurable, and any failure details. On completion it provides a result location for download. Results have a configurable retention period. Downloading intermediate artifacts is optional.

## Processing steps

The initial release must support chaining **at least four** of the following five step types.

| Step | Behavior |
| --- | --- |
| Validate | Check that the contents match the expected format, detect corruption, and extract metadata such as size and type. |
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

## Job lifecycle and records

A job starts **PENDING**, enters **PROCESSING** when a worker begins, and becomes **COMPLETED** when processing finishes successfully. A queue error or terminal step failure can put the job in **FAILED**. Pending or processing jobs can be **CANCELLED** at the client's request.

Each step has its own state: **PENDING**, **RUNNING**, **COMPLETED**, **FAILED**, or **SKIPPED**. A failed step carries an error message. When a failure stops the chain, remaining steps are marked skipped. The client should be able to tell which step failed and why.

| Record | Information it carries |
| --- | --- |
| Job | Unique ID, user or API-key reference, input file, pipeline definition, overall state, current step index, final file or error, and creation, start, and completion times. |
| Job step | Parent job, position, type and parameters, state, input and output references, error details, start and completion times, and duration. |
| File reference | Unique ID, storage path, original filename, byte size, content type, creation time, and expiry time. |

## Reliability and visibility

- **Memory.** Design for bounded memory at the upload limit. Prefer streaming uploads and processing where the format allows, chunked transformations, and disk-backed intermediate files. Account for parser and output buffers as well as the upload itself.
- **Recovery.** Define retryable failures, the treatment of partial progress, and what a client sees when processing stops. Configurable retries are desirable. For webhooks, settle the retry limit, whether delivery failure fails the job, and how duplicate deliveries are handled.
- **Retention.** Define separate lifetimes for input, intermediate, and final files and a way to recover cleanup work after a crash. A 24-hour result lifetime is an example; the retention period is configurable.
- **Observability.** Expose step-level status. Prefer progress within a step where it can be measured, with an update frequency that balances visibility and write overhead. Structured logs with job context should allow events for a single job to be followed.

## Delivery and verification

- Use Python 3.11 or newer. The selected project runtime is **Python 3.13**. Deliver a web API, a job queue mechanism, workers, and file storage. Local filesystem storage is acceptable.
- Package the service with a `Dockerfile` and `docker-compose.yml`. Once runnable, the README should explain how to start it, run tests, upload and process an example file, and identify the implemented steps.
- Provide **at least six meaningful tests**. Cover upload and job creation, end-to-end pipeline execution, step failure handling, status tracking, and result retrieval. A sixth case could verify that the size limit also holds when the client omits the file size.
- Possible extensions include resuming a failed job from its last successful step, executing independent steps in parallel, automatic file-type detection, and processing-time estimates.

## Open design choices

The web framework, queue implementation, storage backend, initial step selection, and detailed retry and retention policies are open. Record accepted approaches and their trade-offs in [design decisions](../DECISIONS.md).
