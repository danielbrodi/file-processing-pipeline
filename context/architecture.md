# Pipeline architecture

The [project brief](project-brief.md) defines the product. The [decision record](../DECISIONS.md) explains file handling and recovery choices.

| Component | Responsibility |
| --- | --- |
| FastAPI process | Authenticate requests, check the pipeline and the input's CSV header, JSON array opening, or ZIP signature, enqueue jobs, and serve the committed result format to the owner. |
| File supervisor and children | Hold the volume lock, dispatch independent jobs to free slots, and commit the outcome of each child’s file attempt. |
| Webhook dispatcher | Hold a separate process lock, claim one published event, send to an approved endpoint and record the delivery outcome. |
| SQLite | Store the owner, input reference, ordered step definitions, states, attempts, validation metadata, errors, and published result reference. A pending job is available work. |
| Shared local Docker volume | Hold the SQLite database, worker lock, uploaded inputs, and per-attempt outputs across container restarts. |

## When a job ID is safe to return

The API resolves the bearer key to an owner ID and streams the upload to a temporary file. It flushes and syncs the file, checks the CSV header, JSON array opening or ZIP signature, renames the file, and syncs the directory. One SQLite transaction then inserts the owner's job and all checked steps in submission order. Only after this commit does the API return `202`. If the API dies after replying, the worker has the complete input and instructions. If it dies between rename and commit, the cleanup worker can reclaim the reserved file. [Upload handler](../pipeline/api.py)

Both status and download look up the job by ID and authenticated owner together. API keys stay in the API configuration. Jobs from a pre-ownership volume have no recorded owner and are inaccessible through these endpoints.

The API and worker serialize schema initialization with `BEGIN IMMEDIATE`. On milestone 1 volumes, the [store](../pipeline/store.py) copies existing steps to position zero. Both milestone 1 and slice 2.1 read the original upload for every attempted step. The upgrade uses that fact to recover input paths, records the same path as the output of completed validation, and takes completed conversion outputs from the published result paths. Historical timestamps remain null. Status reads the job and its ordered steps in one SQLite snapshot. For single-step jobs it also exposes the original `step` object.

## When a result is safe to download

The [worker](../pipeline/worker.py) takes a Linux process lock on the shared volume. Its first [claim](../pipeline/store.py) marks the job `PROCESSING` and records the upload as the first step's input. Each claim increments that step's attempt count and records its latest UTC start time. File processing runs outside SQLite write transactions.

Successful validation passes through its input path and format and records byte size and finish time. A transform writes a new file in its input format. Conversion writes the requested output format. Each new file includes the job, step position, and attempt in its name. After file and directory sync, the worker commits the output path and format together. That transaction claims the successor with the same path and format, or publishes the final pair on the job. The download endpoint derives the attachment name and media type from the published format.

Schema initialization backfills formats for pre-2.3 volumes. Known inputs and validated outputs were CSV and published conversions were JSON. Null references keep a null format. Existing paths and timestamps are preserved. A restarted worker uses both values from its saved claim.

Archive steps reuse this handoff. Extraction records a CSV or JSON path within a service-owned job directory. Gzip closes its writer to emit the trailer before syncing and publishing `csv.gz` or `json.gz`. A subsequent worker reads the committed path and format, including the job subdirectory. [Archive steps](../pipeline/archives.py) · [Recovery tests](../tests/test_archives.py)

The supervisor launches one Linux child per committed attempt. Children stream data, checkpoint progress, and send one outcome of at most 4 KiB through a private pipe. Error messages are limited to 256 characters so even escaped Unicode fits before the supervisor reaps the child. The supervisor reaps the child before it commits a handoff or publication. At most one child owns a job at a time. A child arms its parent-death signal and verifies the parent PID before touching job files. All children inherit the supervisor’s volume lock until exit. A standby acquires that lock before taking a snapshot of interrupted file claims and processes the snapshot as slots free up. Runtime recovery targets the exact exited attempt. [Supervisor](../pipeline/supervisor.py) · [Pool tests](../tests/test_worker_pool.py)

Independent jobs, such as a report and an export, can run concurrently when the pool has multiple slots. If a future pipeline needs a report and an export to branch from one validated input within the same job, each branch would need its own claim, attempt deadline and output reference. A join would need explicit rules for completion, cancellation and the case where one branch times out after the other has published. The current job definition is an ordered sequence.

A benchmark of the worker pool at `389551f` submitted six simultaneous CSV-to-JSON jobs on eight logical CPUs. Each input contained 70,000 rows and 2,730,015 bytes. With a fresh volume and warmup, three trials per setting gave median batch completion times of 4.153 seconds with one slot and 2.544 seconds with two, measured from the earliest job creation to the last finish. The median of the per-batch mean queue waits fell from 1.805 to 0.849 seconds. These figures describe that local workload.

**Worker count.** `PIPELINE_FILE_WORKERS` sets how many jobs can run file steps at once on the host. It accepts a positive integer and defaults to 2. One slot processes jobs serially. More slots let additional jobs make progress while earlier ones are still running. Each active file process uses memory and shares the host's CPU and disk bandwidth. Peak disk usage can also rise when several jobs write intermediate files at the same time.

Within a file step, one child processes records in input order, leaving other slots available for independent jobs. We tested two alternatives on the same 100 MB contacts CSV. Sending batches of already parsed records to threads or processes took longer than sequential field selection. In the second experiment, two processes each read and parsed a separate byte range. Median time fell from 9.64 s to 6.80 s, including finding a record boundary and merging the outputs in order. [CSV experiments and measurements](../DECISIONS.md#1-large-file-handling)

**Queue order.** Time spent uploading gives a job no head start. Once the complete file is saved, the API sets `created_at` as it enqueues the job in SQLite. The job becomes eligible for processing when that transaction commits. A free slot takes the oldest pending job by `created_at`, breaking ties by `rowid`. A large file already in the queue keeps its place as smaller files arrive. A short job can therefore wait behind longer jobs when all slots are busy. [Upload acceptance](../pipeline/api.py) · [Job selection](../pipeline/store.py)

### File-attempt deadlines

The claim transaction records the configured seconds, the UTC deadline and the Linux boot ID and boot-clock deadline. The boot clock includes host suspend time. On takeover, the supervisor uses that clock on the same boot and UTC across a reboot, where accuracy depends on the host wall clock. It saves the takeover verdict before waiting for slots. A second restart or a smaller pool preserves the first observation. A legacy running attempt with no deadline follows interruption recovery.

Each scheduler turn checks live children before doing SQLite work. The supervisor requests `SIGKILL` at expiry and polls for exit. A stopped child can be killed. Linux uninterruptible I/O can delay actual exit, and the child keeps its slot and file protection until reap. The poll normally wakes at the nearest deadline or within 100 ms. Host scheduling, filesystem calls and commit I/O can delay enforcement. A child suspended before registering its parent-death signal still holds the volume lock. A standby waits until that child runs its parent check and exits; restarting the Compose worker container quiesces its children.

Scheduling, publication and maintenance defer busy database work and retry on a later turn. After taking the writer lock, completion checks the deadline again, including a final check before committing a handoff or final result and webhook. This is a transaction admission check; the storage device can finish syncing later. Cancellation that commits while the attempt is active stands, even if a kill was already requested. If timeout commits first, cancellation returns `409`. Timeout failure records the exact attempt and preserves its checkpoint for resume. [Deadline tests](../tests/test_step_timeout.py)

A crash during processing leaves the client seeing `PROCESSING`. Earlier completed outputs remain downloadable. The interrupted attempt has no link. After a child exits unexpectedly, the supervisor checks that specific running step's attempt count against `PIPELINE_MAX_STEP_ATTEMPTS`. It retries with a fresh start and progress measurement, or records terminal failure and skips later pending steps if the budget is exhausted. The [crash tests](../tests/test_jobs.py) kill conversion at entry and after writing JSON and verify that validation's entire row survives recovery. The [transform tests](../tests/test_transforms.py) interrupt JSON-to-CSV conversion and verify that the replacement publishes CSV from the saved JSON intermediate.

An owner can requeue a failed file step with a structured timeout, disk-full or interruption-exhaustion cause. The API probes the recorded input outside the write lock. Under the same SQLite lock used for cleanup intent, it rechecks the failure, checkpoint and deadline, resets the unfinished steps, and renews the active job's file holds. The worker claims the first pending step from that saved input and keeps the job's original start time. Each manual resume records a baseline for interruption retries while the lifetime attempt counter keeps increasing. Older failures retain their deadlines and have no inferred cause. [Resume tests](../tests/test_resume.py)

## Cancellation, progress and timing

The API takes a short SQLite write lock, checks ownership and current state, then marks the job cancelled and its remaining steps skipped in one commit. The worker guards progress, failure and completion by the running step's job ID, position and attempt. Completion and handoff or publication share one transaction. Whichever transaction commits first determines what the owner can download. If the worker loses its claim it deletes only its generated attempt output. Validation passes the source through and has no attempt file to delete. Worker maintenance reclaims files left by process death after terminal state.

The worker checks the claim during streaming. Progress uses input bytes for records and gzip, or member bytes written during extraction. Memory-only checkpoints limit SQLite checks to one per 250 ms and changed percentage writes to one per second. A blocked filesystem call can delay the next checkpoint. API and worker emit JSON lifecycle events with the same `job_id`. Worker step events include position and attempt.

On upgrade, a first step's start is a known job start only when it has exactly one attempt. A terminal step's recorded finish gives the job finish. Missing historical times and in-flight percentages stay null. A completed step reports 100 percent. [Store](../pipeline/store.py) · [Status](../pipeline/status.py) · [Cancellation tests](../tests/test_cancellation.py)

When conversion raises a write error, the worker deletes the current attempt's output before it opens the transaction to record the failure. The [disk-full regression test](../tests/test_jobs.py) checks this order with a simulated write error and verifies the result endpoint returns `409`.

## Retention and restartable deletion

Step downloads use the output path and format committed with a completed file step. Status and download admission use the job's intermediate deadline, persisted from its terminal timestamp. The cleanup query accounts for both step and final-result references to the same path. A webhook hold protects only the final URL. [Download tests](../tests/test_step_downloads.py)

The API holds one of 32 shared upload locks from before reserving the temporary path through enqueue. Waiting for a stripe runs in the thread pool. The API reserves the final path before rename. Enqueue binds it to the job and retires the temporary reservation. Cleanup must acquire the matching exclusive lock without waiting and recheck the file's uses before collecting it. Process death releases the lock.

The worker registers attempt paths during claim. The terminal transaction schedules each file according to all jobs that use it. Only the supervisor holding the process lock performs cleanup. Before limiting each batch it excludes files linked through `job_files` to any live child, including shared historical paths. A cancelled job retains that protection until its child exits. After supervisor death the replacement can resume reclamation. File I/O runs outside the deletion transactions.

The download response pins a Linux file descriptor, checks expiry at admission, and serves range and full responses through `/proc/self/fd` for the lifetime of the response. A stalled download can finish after unlink. Status and new downloads enforce the deadline even while physical cleanup is delayed.

During upgrade both services finish backfilling job references before serving or collecting. They read jobs in pages, gather available sizes outside the write transaction, and use one persisted upgrade timestamp. The worker also inventories older generated names in bounded batches. A restart during this one-time directory pass can revisit entries safely. Subsequent maintenance uses the indexed due time. [File records](../pipeline/retention.py) · [Cleanup](../pipeline/cleanup.py) · [Integration tests](../tests/test_retention.py)

## Publishing and sending a completion event

With a final notify step, the file worker's publication transaction also inserts one delivery per job with a unique event ID, the step position, the validated attempt limit, the first due time and the publication-time lifetime. Cleanup holds the published path through pending, sending and retry waits. Other intermediates keep their ordinary cleanup schedule. Owner lookup reads job, steps and delivery in the same snapshot. Status reports a null expiry during the hold. Download admission rechecks a held result after opening its file.

The dispatcher claims one indexed event and marks notify running in a short transaction. It checks the persisted endpoint against its own operator configuration, then uses a fresh HTTPX client per send with a five-second overall deadline. It reads response headers and closes the stream. The API alone receives the owner's keys. The dispatcher disables redirects and environment proxies, and starts each send with an empty cookie jar. Delivery logs contain job ID, event ID and bounded outcome details.

The due-time index covers first sends and retries. The oldest due timestamp wins, then delivery row ID. Each claim commits a numbered attempt with its start time before network I/O. Its outcome transaction finishes that record, updates notify and either persists the next absolute UTC due time or releases the hold and sets the terminal retention deadline. Per-attempt records carry only the event ID, number, timestamps, classification and bounded error. Owner status returns one delivery summary independent of the attempt count.

On restart, the dispatcher lock holder settles the unfinished attempt as interrupted. That claim consumes one slot because the receiver may already have committed its effect. A retry uses the same event ID. A crash after a retry has been scheduled preserves its due time. The 3.1 migration copies the recorded notify timestamps and outcome for its single claim and assigns budget one to previously published events. An interrupted legacy attempt exhausts that budget. [Dispatcher](../pipeline/dispatcher.py) · [Deduplication, restart and upgrade tests](../tests/test_delivery_retries.py)

## Adding a record format

CSV and JSON share a record iterator, so the same transformation code can filter, edit and select fields from either input. Adding a format requires a streaming reader and writer in [conversion.py](../pipeline/conversion.py), including how to represent field names, types and empty input. Extend the upload type and initial content checks in [api.py](../pipeline/api.py), the allowed step transitions in [steps.py](../pipeline/steps.py), and the download media types in [retention.py](../pipeline/retention.py). If the format can travel inside a ZIP archive, extend its extracted-file checks too. Exercise a real upload, chained step, download and malformed input. [Format integration tests](../tests/test_transforms.py)
