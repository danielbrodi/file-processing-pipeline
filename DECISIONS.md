# Design decisions

## 1. Large File Handling

- **Approach chosen** — Count incoming CSV or JSON bytes while writing multipart chunks directly to a temporary file. The file limit is 100,000,000 bytes and the pipeline field limit is 64 KiB. The worker reads CSV logical records or JSON parser events. It builds one flat JSON object at a time and rejects nested data at its opening token. Exact decimal parsing and encoding preserve numeric values through filtering, intermediate JSON, persisted parameters, and status.
- **Why** — Receiving a fully parsed upload would allow temporary spooling before the handler could enforce the file limit. Incremental parsing enforces it during receipt and avoids a second full-size disk copy.
- **Archives** — Gzip and ZIP member data use 64 KiB copy chunks. The worker checks the ZIP catalog size before opening it because Python's ZIP reader builds its member list during construction. The catalog limit is 64 KiB, and the separate configurable extraction limit counts bytes written. A 176,366-byte Python ZIP expanded to 64,000,006 CSV bytes with 22.3 MiB worker peak RSS on the Linux test container. CSV header validation can require more memory for wider headers. [Archive implementation](pipeline/archives.py) · [Integration tests](tests/test_archives.py)
- **Memory usage** — Upload buffers depend on incoming chunk size. The JSON parser reads 64 KiB chunks. Peak usage also depends on the largest token, record, CSV header, and encoded output record. In a Linux Compose run, 100,000 JSON records (99,900,001 bytes) used 51.4 MiB API and 20.8 MiB worker peak RSS. The 100,000,000-byte CSV fixture used 51.1 MiB API and 20.7 MiB worker peak RSS. Both fixtures have roughly 1 KB records. A single much wider record can require more memory. [JSON measurement](tests/test_transforms.py) · [CSV measurement](tests/test_jobs.py)

## 2. Step Failure Strategy

- **Approach chosen** — Reject invalid CSV headers during upload. A malformed later record fails the step reading it. Store its error, fail the job, and skip later pending steps in one transaction. An interrupted step can resume from its saved input under the original ID. Persist its attempt count at claim time and enforce the worker's configured total attempt limit (default 2).
- **Why** — Validation reads the saved input and leaves its bytes intact. Transforms and conversions write to step- and attempt-specific files. Each claim saves the input path and format. A retry can read the same artifact and write fresh output. The single active worker's process lock releases on exit, so a slow step keeps its claim.
- **Partial progress** — A step's first claim saves its input from the upload or the previous step's completed output. A retry reads the interrupted step's own input reference. A synced attempt file becomes downloadable when the same transaction records the step output and publishes the job result. An interrupted attempt's JSON may remain on disk. The [crash tests](tests/test_jobs.py) cover death after validation hands off to conversion and after conversion writes its output. Webhook failure and retry behavior remain open.

## 3. File Cleanup Strategy

- **Approach chosen** — Open. How does cleanup find expired files and recover after a crash?
- **Input files** — Open. When can the original upload be removed?
- **Intermediate files** — On a handled write, format, or expansion-limit error, remove the current attempt's unpublished output before updating SQLite. The partial file may occupy space needed by the failure transaction on the shared volume. Cleanup of completed intermediates and files left by a process crash remains open.
- **Output files** — Open. How is the retention period configured, and when is the final result deleted?

## 4. Progress Tracking

- **Approach chosen** — Read the job and ordered steps in one SQLite snapshot. Use the job's first start and each step's latest attempt start for durations. Mark completion at the transaction that publishes the step output. For cancellation, record the finish of an active attempt and retain its progress. Unstarted skipped steps have no duration.
- **Granularity** — Measure bytes read for record processing and gzip, and expanded member bytes written for ZIP. Store a changed integer percentage at most once a second during the attempt. Reserve 100 for committed completion. A retry discards its predecessor's percentage.
- **Trade-offs** — Streaming reads and record boundaries check an in-memory monotonic deadline. At most four times a second the worker checks the claim in SQLite. A due progress update also checks the claim in that write. Cancellation can take until the next checkpoint after a blocking filesystem or parser operation. Publication always checks the claim independently. [Progress monitor](pipeline/progress.py) · [Cancellation tests](tests/test_cancellation.py)

## 5. One Thing I Would Do Differently With More Time

**Open until implementation review.** Which simplification had the most significant observed cost, and what change would address it?
