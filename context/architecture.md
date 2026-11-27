# Milestone 1 architecture

The [project brief](project-brief.md) defines the product. The [decision record](../DECISIONS.md) explains file handling and recovery choices.

| Component | Responsibility |
| --- | --- |
| FastAPI process | Authenticate each request using the configured API keys, check the requested operation and CSV header, enqueue accepted jobs, and serve status and results to their owner. |
| Worker process | Hold the single-worker lock, claim a job, read its CSV, and write a JSON array. |
| SQLite | Store the owner ID, input reference, step definition, job and step states, attempt count, error, and published result reference. A pending row is available work. |
| Shared local Docker volume | Hold the SQLite database, worker lock, uploaded inputs, and per-attempt outputs across container restarts. |

## When a job ID is safe to return

The [API](../pipeline/api.py) resolves the bearer key to an owner ID before receiving the file into a temporary path. It flushes and syncs the file, checks its header, renames it, and syncs the directory. One SQLite transaction then inserts the owner's job and its step. Only after this commit does the API return `202`. If the API dies after replying, the worker has the complete input and instructions. The owner can query the same job ID when the API restarts. Death before the commit can leave a file for future cleanup.

Both status and download look up the job by ID and authenticated owner together. API keys stay in the API configuration. Jobs from a pre-ownership volume have no recorded owner and are inaccessible through these endpoints.

## When a result is safe to download

The [worker](../pipeline/worker.py) takes a Linux process lock on the shared volume. Its short [claim transaction](../pipeline/store.py) marks the job `PROCESSING`, marks the step `RUNNING`, and increments the attempt count. Conversion runs outside the transaction, so another client can upload and see its job as `PENDING`.

A crash after claim, even after writing the JSON, leaves the client seeing `PROCESSING` without a result link. The replacement acquires the released lock and retries from the saved CSV into a fresh attempt file. Once the file and directory are synced, one transaction publishes its path and completes the job and step. Download serves that committed path. If the retry also dies, the next worker marks the job and step `FAILED`. The [integration tests](../tests/test_jobs.py) exercise both crash boundaries.

When conversion raises a write error, the worker deletes the current attempt's output before it opens the transaction to record the failure. The [disk-full regression test](../tests/test_jobs.py) checks this order with a simulated write error and verifies the result endpoint returns `409`.
