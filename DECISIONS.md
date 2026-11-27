# Design decisions

## 1. Large File Handling

- **Approach chosen** — Count incoming CSV, JSON or ZIP bytes while writing multipart chunks directly to a temporary file. The file limit is 100,000,000 bytes and the pipeline field limit is 64 KiB. The worker reads CSV logical records or JSON parser events. It builds one flat JSON object at a time and rejects nested data at its opening token. Exact decimal parsing and encoding preserve numeric values through filtering, intermediate JSON, persisted parameters, and status.
- **Why** — Receiving a fully parsed upload would allow temporary spooling before the handler could enforce the file limit. Incremental parsing enforces it during receipt and avoids a second full-size disk copy.
- **Archives** — Gzip and ZIP member data use 64 KiB copy chunks. The worker checks the ZIP catalog size before opening it because Python's ZIP reader builds its member list during construction. The catalog limit is 64 KiB. The configurable extraction limit counts bytes written and defaults to 100,000,000. [Archive implementation](pipeline/archives.py)
- **Memory measurements** — The fresh-checkout Linux Compose suite read peak RSS from each process's `VmHWM` after the result download. The record fixtures use roughly 1 KB per record. Incoming multipart chunks, the JSON parser's 64 KiB reads, the largest token or CSV header, and the encoded output record all contribute to memory usage. Wider records can raise these peaks.

| Release fixture | API peak RSS | File worker peak RSS |
| --- | ---: | ---: |
| 100,000,000-byte CSV converted to JSON | 56.3 MiB | 22.7 MiB |
| 99,900,001-byte JSON array with 100,000 records converted to CSV | 56.4 MiB | 22.5 MiB |
| 176,366-byte ZIP expanded to 64,000,006 CSV bytes | 55.8 MiB | 22.7 MiB |

With chunked multipart uploads and no `Content-Length`, the exact-limit CSV returned `202`. A 100,000,001-byte file returned `413` and left the job queue empty. [CSV limit and memory tests](tests/test_jobs.py) · [JSON measurement](tests/test_transforms.py) · [ZIP measurement](tests/test_archives.py)

## 2. Step Failure Strategy

- **Approach chosen** — Reject invalid CSV headers during upload. A malformed later record fails the step reading it. Store its error, fail the job, and skip later pending steps in one transaction. An interrupted step can resume from its saved input under the original ID. Persist its attempt count at claim time and enforce the worker's configured total attempt limit (default 2).
- **Why** — Validation reads the saved input and leaves its bytes intact. Transforms and conversions write to step- and attempt-specific files. Each claim saves the input path and format. A retry can read the same artifact and write fresh output. The single active worker's process lock releases on exit, so a slow step keeps its claim.
- **Partial progress** — A step's first claim saves its input from the upload or the previous step's completed output. A retry reads the interrupted step's own input reference. A synced attempt file becomes downloadable when the same transaction records the step output and publishes the job result. An interrupted attempt's JSON may remain on disk. The [crash tests](tests/test_jobs.py) cover death after validation hands off to conversion and after conversion writes its output.
- **Webhook failure** — Publication saves the event ID and attempt budget. The dispatcher commits each claim before sending. Connection failures, timeouts, lost acknowledgments, interrupted claims, HTTP 429 and HTTP 5xx use bounded exponential backoff. The receiver can deduplicate by event ID. The persisted due time lets other callbacks proceed and survives restart. Terminal delivery errors preserve the completed job and its file-step history. [Retry tests](tests/test_delivery_retries.py)

## 3. File Cleanup Strategy

- **File identity** — SQLite keeps one file record per relative path, including the upload name when applicable, type, size, creation time and expiry. A job can use the same file as an input, a validation output and a published result. Any active job or retained result protects its copy.
- **Inputs and attempts** — Reserve upload names before writing or renaming, and reserve generated outputs when claiming each attempt. Keep active jobs' files through recovery. A handled write failure still releases partial output before recording failure, which can free space for the SQLite update.
- **Collection** — Terminal transitions schedule files for cleanup. The worker takes up to 32 indexed candidates per batch between jobs. It records a deletion intent, unlinks and syncs the parent directory, then acknowledges deletion in SQLite. Replaying an intent succeeds when the path is already gone.
- **Downloads** — Persist the retention deadline at publication. The default lifetime is 86,400 seconds. A download opens the file and checks the deadline before serving the body. Its open descriptor keeps the bytes readable during unlink. [Retention tests](tests/test_retention.py)
- **Delivery hold** — Protect the published result from expiry and deletion while notification is pending, sending or waiting to retry. At success, permanent failure or exhaustion, give the owner a full window from delivery finish using the configured lifetime recorded at publication. Keep the original deadline if later. The same transaction reschedules cleanup.

## 4. Progress Tracking

- **Approach chosen** — Read the job and ordered steps in one SQLite snapshot. Use the job's first start and each step's latest attempt start for durations. Mark completion at the transaction that publishes the step output. For cancellation, record the finish of an active attempt and retain its progress. Unstarted skipped steps have no duration.
- **Granularity** — Measure bytes read for record processing and gzip, and expanded member bytes written for ZIP. Store a changed integer percentage at most once a second during the attempt. Reserve 100 for committed completion. A retry discards its predecessor's percentage.
- **Trade-offs** — Streaming reads and record boundaries check an in-memory monotonic deadline. At most four times a second the worker checks the claim in SQLite. A due progress update also checks the claim in that write. Cancellation can take until the next checkpoint after a blocking filesystem or parser operation. Publication always checks the claim independently. [Progress monitor](pipeline/progress.py) · [Cancellation tests](tests/test_cancellation.py)

## 5. One Thing I Would Do Differently With More Time

I would give each stored artifact an identity in the first schema and record which jobs use it. Validation can pass its input path through unchanged, so one file can be the upload, a completed step's output and the published result. Adding retention later required rebuilding those relationships from job and step paths and scanning historical attempt filenames for orphans. The upgrade test recreates two jobs sharing one CSV. Cleanup must preserve the bytes until the later job's deadline. Recording those references at creation would have made the retention migration smaller. [Reference migration](pipeline/retention.py) · [Historical inventory](pipeline/cleanup.py) · [Shared-file upgrade test](tests/test_retention.py)
