# File processing pipeline

## Client workflow

A client submits a file of up to **100 MB** together with an ordered list of processing steps and their parameters. The upload API checks the file type before accepting it. Once the upload is accepted, the API returns a job ID so the client can leave processing to a background worker.

The queue tracks work awaiting execution. A worker executes steps in order and passes each output to the next step. Storage holds input files, intermediate artifacts, and final outputs. The status API exposes the job state, current step, percentage when measurable, and any failure details. On completion it provides a result location for download. Results have a configurable retention period. Downloading intermediate artifacts is optional.

## Processing steps

The initial release must support chaining **all five** step types. The first milestone delivers CSV-to-JSON conversion from upload through download.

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

### Example pipeline definition

```json
{ "pipeline": [ {"step": "validate", "params": {"expected_type": "csv"}}, {"step": "transform", "params": {"select_columns": ["name", "email"]}}, {"step": "convert", "params": {"output_format": "json"}}, {"step": "compress", "params": {"algorithm": "gzip"}}, {"step": "notify", "params": {"webhook_url": "https://..."}} ]}
```

## Delivery milestones

1. **Upload through download (complete in [PR #3](https://github.com/danielbrodi/file-processing-pipeline/pull/3)).** A client uploads a CSV, receives a job ID, checks its status, and downloads the converted JSON.
2. **File processing and chaining (next).** Support validation, CSV and JSON transformations, conversion in both directions, gzip compression, and ZIP extraction. Run the first four steps of the contacts pipeline above. Decompress the downloaded gzip file and verify that each JSON record contains only `name` and `email` and that their values match the input. Verify JSON-to-CSV conversion and ZIP extraction separately.
3. **Webhook notification (planned).** Run the full five-step example. Verify the downloaded result and check that the webhook payload contains the job status and result location. The result stays available to its owner if delivery fails.

See the [developer delivery plan](delivery-plan.md) for slice order, dependencies, and acceptance checks.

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
- **Recovery.** Define retryable failures, the treatment of partial progress, and what a client sees when processing stops. Report webhook delivery separately and reuse the event ID across retries so receivers can deduplicate.
- **Retention.** Define separate lifetimes for input, intermediate, and final files and a way to recover cleanup work after a crash. A 24-hour result lifetime is an example; the retention period is configurable.
- **Observability.** Expose each step’s status. When progress within a step can be measured, choose an update frequency that balances visibility and write overhead.

## Delivery and verification

- Use Python 3.11 or newer. The selected project runtime is **Python 3.13**. Build the API with a Python web framework of the team’s choice. Provide a job queue, workers, and file storage. Local filesystem storage is acceptable.
- Package the service with a `Dockerfile` and `docker-compose.yml`. The README should explain how to start the service and run tests, list the implemented steps, and include a runnable example API call that uploads a file with its pipeline.
- Provide **at least six meaningful tests**. Cover upload and job creation, end-to-end pipeline execution, step failure handling, status tracking, and result retrieval. A sixth case could verify that the size limit also holds when the client omits the file size.
- Possible extensions include resuming a failed job from its last successful step, executing independent steps in parallel, automatic file-type detection, and processing-time estimates.

### Should have

- Stream uploads so the entire file never has to fit in memory.
- Report progress for each step, including a percentage when it can be measured.
- Make retry behavior configurable.
- Emit structured logs with a job identifier so one job can be traced across the API and workers.

### Testing guidance

First prove the path from upload to result download with a simple pipeline, then add steps incrementally. Use real CSV and JSON fixtures. Useful failure cases include malformed input and a disk filling up while a worker writes an output.

## Open design choices

The [architecture note](architecture.md) describes the implemented milestone. Review transform parameter names before implementing them. Explain framework, queue, storage, and step choices in the PRs that introduce them. [Design decisions](../DECISIONS.md) covers large files, step failures, cleanup, progress tracking, and one retrospective.
