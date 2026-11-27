# Pipeline architecture

The [project brief](project-brief.md) defines the product. The [decision record](../DECISIONS.md) explains file handling and recovery choices.

| Component | Responsibility |
| --- | --- |
| FastAPI process | Authenticate each request using the configured API keys, check the requested operation and CSV header, enqueue accepted jobs, and serve status and results to their owner. |
| Worker process | Hold the single-worker lock, claim a job, run its ordered CSV steps, and publish a JSON array. |
| SQLite | Store the owner, input reference, ordered step definitions, states, attempts, validation metadata, errors, and published result reference. A pending job is available work. |
| Shared local Docker volume | Hold the SQLite database, worker lock, uploaded inputs, and per-attempt outputs across container restarts. |

## When a job ID is safe to return

The [API](../pipeline/api.py) resolves the bearer key to an owner ID before receiving the file into a temporary path. It flushes and syncs the file, checks its header, renames it, and syncs the directory. One SQLite transaction then inserts the owner's job and all checked steps in submission order. Only after this commit does the API return `202`. If the API dies after replying, the worker has the complete input and instructions. The owner can query the same job ID when the API restarts. Death before the commit can leave a file for future cleanup.

Both status and download look up the job by ID and authenticated owner together. API keys stay in the API configuration. Jobs from a pre-ownership volume have no recorded owner and are inaccessible through these endpoints.

The API and worker serialize schema initialization with `BEGIN IMMEDIATE`. On milestone 1 volumes, the [store](../pipeline/store.py) copies existing steps to position zero. Both milestone 1 and slice 2.1 read the original upload for every attempted step. The upgrade uses that fact to recover input paths, records the same path as the output of completed validation, and takes completed conversion outputs from the published result paths. Historical timestamps remain null. Status reads the job and its ordered steps in one SQLite snapshot. For single-step jobs it also exposes the original `step` object.

## When a result is safe to download

The [worker](../pipeline/worker.py) takes a Linux process lock on the shared volume. Its first [claim](../pipeline/store.py) marks the job `PROCESSING` and records the upload as the first step's input. Each claim increments that step's attempt count and records its latest UTC start time. File processing runs outside SQLite write transactions.

Successful validation saves its input path as its output, along with the CSV type, byte size, and finish time. In the same transaction, conversion takes that output path from the preceding step and saves it as its own input. At commit, conversion is already running on attempt one, even if it has yet to open the CSV.

A crash during either step leaves the client seeing `PROCESSING` without a result link. The replacement acquires the released lock and retries the running step from its own recorded input path. Each conversion attempt writes a fresh file. Once the file and directory are synced, one transaction records the step's output and finish time, completes the job and step, and publishes that path for download. If the retry also dies, the next worker records terminal failure and skips later pending steps. The [integration tests](../tests/test_jobs.py) kill conversion at entry and after writing the JSON and verify that validation's entire row survives recovery.

When conversion raises a write error, the worker deletes the current attempt's output before it opens the transaction to record the failure. The [disk-full regression test](../tests/test_jobs.py) checks this order with a simulated write error and verifies the result endpoint returns `409`.
