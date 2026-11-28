# Design Decisions

## 1. Large File Handling

**Approach chosen:** Count incoming CSV, JSON or ZIP bytes while writing multipart chunks directly to a temporary file. The file limit is 100,000,000 bytes and the pipeline field limit is 64 KiB. The worker reads CSV logical records or JSON parser events. It builds one flat JSON object at a time and rejects nested data at its opening token. Exact decimal parsing and encoding preserve numeric values through filtering, intermediate JSON, persisted parameters, and status.

**Why:** Receiving a fully parsed upload would allow temporary spooling before the handler could enforce the file limit. Incremental parsing enforces it during receipt and avoids a second full-size disk copy.

**Archives:** Gzip and ZIP member data use 64 KiB copy chunks. The worker checks the ZIP catalog size before opening it because Python's ZIP reader builds its member list during construction. The catalog limit is 64 KiB. The configurable extraction limit counts bytes written and defaults to 100,000,000. [Archive implementation](pipeline/archives.py)

**Memory usage:** The Linux Compose suite read the API's peak RSS (`VmHWM`) before upload and again after download. It also read the supervisor's peak RSS and the actual file child's lifetime peak (`wait4` on exit). Each fixture ran one file job. These measurements include each process's runtime. Shared pages and different peak times prevent adding the columns to obtain a whole-pool peak. The record fixtures use roughly 1 KB per record. Wider records can raise memory use.

| Release fixture | API pre-upload peak | API lifetime peak at download | Supervisor peak | File child peak |
| --- | ---: | ---: | ---: | ---: |
| 100,000,000-byte CSV converted to JSON | 55.7 MiB | 56.2 MiB | 23.1 MiB | 20.1 MiB |
| 99,900,001-byte JSON array with 100,000 records converted to CSV | 55.5 MiB | 55.8 MiB | 23.1 MiB | 20.1 MiB |
| 176,366-byte ZIP expanded to 64,000,006 CSV bytes | 55.2 MiB | 55.3 MiB | 23.0 MiB | 20.5 MiB |

With chunked multipart uploads and no `Content-Length`, the exact-limit CSV returned `202`. A 100,000,001-byte file returned `413` and left the job queue empty. [CSV limit and memory tests](tests/test_jobs.py) · [JSON measurement](tests/test_transforms.py) · [ZIP measurement](tests/test_archives.py)

**Processing records within one file.** The service reads, projects and writes one logical record at a time. Our first experiment selected `name,email` from a 100,000,000-byte CSV with 2,324,392 four-field contact records. The alternatives used the same reader and writer, sent batches of 4,096 complete records to two threads or two processes, and collected up to four outstanding batches in input order. [Record reader and writer](pipeline/conversion.py) · [Field selection](pipeline/steps.py)

| Transform implementation | Median time |
| --- | ---: |
| Sequential | 9.55 s |
| Two threads | 10.82 s |
| Two processes | 11.88 s |

Each implementation ran three times in rotating order on Linux with eight logical CPUs and CPython 3.13.18 (GIL enabled). Timing covered CSV reading through output sync, excluding upload and job tracking. All nine outputs matched the SHA-256 of the expected CSV, including record order.

In a second experiment, we found the first complete CSV record boundary at or after the midpoint. Two processes then opened the same file, each parsed its own byte range, and we joined their outputs in input order. This let both processes parse CSV and avoided sending decoded records between processes. Across four paired runs on the same input, median time was 9.64 s sequentially and 6.80 s with two ranges, including the boundary scan, ordered merge and final disk sync. Each pair produced byte-identical files.

---

## 2. Step Failure Strategy

**Approach chosen:** Check CSV headers at upload and use the same rules when forming a header from JSON keys. Invalid data fails the step processing it. Store its error, fail the job, and skip later pending steps in one transaction. Owners can requeue a file step after a timeout, a recorded disk-full error, or exhaustion of its interruption retries. Each round has the configured attempt limit (default 2). Lifetime attempts keep output filenames unique across rounds.

**Why:** Validation leaves the input bytes intact. Steps that write files use a distinct path for each attempt. One supervisor holds the volume lock and tracks each live attempt. Only the child executing a failed attempt needs replacement. Children inherit the lock and receive a Linux parent-death signal, so a standby can recover committed claims once all previous writers have exited.

**Attempt deadlines:** Save the time limit on claim. A file child blocked or stopped inside a parser cannot enforce its own deadline. The supervisor can signal it even while SQLite is busy. It checks elapsed time under the writer lock when adjudicating publication and rolls back late handoffs or webhook inserts. A terminal timeout can be resumed from the saved input. [Timeout and race tests](tests/test_step_timeout.py)

**Partial progress:** A step's first claim saves the path and format of the upload or the previous step's committed output. A retry reopens that saved input. If the worker dies after syncing the final file but before publication commits, the owner still gets `409`. The replacement can publish a fresh attempt without repeating earlier steps. [Crash tests](tests/test_jobs.py)

**Webhook failure:** Publication saves the event ID and attempt budget. The dispatcher commits each claim before sending. Connection failures, timeouts, lost acknowledgments, interrupted claims, HTTP 429 and HTTP 5xx use bounded exponential backoff. The receiver can deduplicate by event ID. The persisted due time lets other callbacks proceed and survives restart. Terminal delivery errors preserve the completed job and its file-step history. [Retry tests](tests/test_delivery_retries.py)

---

## 3. File Cleanup Strategy

**Approach chosen:** SQLite keeps one file record per relative path, including the upload name when applicable, type, size, creation time and expiry. A job can use the same file as an input, a validation output and a published result. Any active job or retained result protects its copy.

**Input files:** Reserve upload names before writing or renaming, and reserve generated outputs when claiming each attempt. Keep the upload while the job is active. After the job ends, cleanup can reclaim it once its last output or resume reference expires. A handled write failure still releases partial output before recording failure, which can free space for the SQLite update.

**Intermediate files:** If a transform succeeds and conversion fails, the owner can inspect the exact file conversion received, even after the job fails. Downloads reuse files the worker already wrote. Keeping those bytes on disk longer costs storage, especially when many jobs finish close together. Failed jobs keep published steps and any eligible resume input for a configurable 24 hours to allow investigation and recovery. Completed and cancelled jobs keep the shorter one-hour default. Each step URL expires independently of the final URL and webhook retries. Cleanup keeps a shared file until every live reference releases it.

**Output files:** Persist the retention deadline at publication. The default lifetime is 86,400 seconds. Each download opens the file and checks its URL's deadline before serving the body. Its open descriptor keeps the bytes readable during unlink. [Retention tests](tests/test_retention.py)

**Delivery hold:** Protect the published result from expiry and deletion while notification is pending, sending or waiting to retry. At success, permanent failure or exhaustion, give the owner a full window from delivery finish using the configured lifetime recorded at publication. Keep the original deadline if later. The same transaction reschedules cleanup.

**Collection:** Terminal transitions schedule files for cleanup. The supervisor takes up to 32 indexed candidates per batch. It excludes files referenced by live child jobs before applying the limit, so cancellation protects a paused writer and unrelated due files can still be reclaimed. It records a deletion intent, unlinks and syncs the parent directory, then acknowledges deletion in SQLite. Replaying an intent succeeds when the path is already gone.

I would give each stored file an identity in the first schema and record which jobs use it. Adding retention later meant rebuilding those relationships from job and step paths and scanning historical attempt filenames for orphans. The upgrade test shows why the references matter: two jobs share one CSV, and cleanup must keep it until the later deadline. [Reference migration](pipeline/retention.py) · [Historical inventory](pipeline/cleanup.py) · [Shared-file upgrade test](tests/test_retention.py)

---

## 4. Progress Tracking

**Approach chosen:** Read the job and ordered steps in one SQLite snapshot. Use the job's first start and each step's latest attempt start for durations. Mark completion at the transaction that publishes the step output. For cancellation, record the finish of an active attempt and retain its progress. Unstarted skipped steps have no duration.

**Granularity:** Measure bytes read for record processing and gzip, and expanded member bytes written for ZIP. Store a changed integer percentage at most once a second during the attempt. Reserve 100 for committed completion. A retry discards its predecessor's percentage.

**Trade-offs:** Streaming reads and record boundaries check an in-memory monotonic deadline. At most four times a second the worker checks the claim in SQLite. A due progress update also checks the claim in that write. Cancellation can take until the next checkpoint after a blocking filesystem or parser operation. Publication always checks the claim independently. [Progress monitor](pipeline/progress.py) · [Cancellation tests](tests/test_cancellation.py)

---

## 5. One Thing I Would Do Differently With More Time

With more time, I would add selective parallel processing for large CSV files. When the first benchmark showed that sending batches to other processes took longer, I asked whether each process could open the file and read its own range. In hindsight, I would have compared both approaches when designing the worker pool. They make different parts of the same transform parallel.

I also wanted to know what a second client would experience. We tested a 100 MB contacts file with 2.32 million records and a 1 MB file that arrived one second later. Giving the large file two processes and reserving one for the small file cut the large job's median processing time from 9.38 to 6.54 seconds, including the boundary scan and ordered merge. The small job finished in 116 ms from arrival. In a separate run with only two slots, assigning both to the large file made the small job wait 5.83 seconds just to start.

Before shipping this, I would use a sustained mix of file sizes to decide when splitting is worth the temporary disk space and how much capacity to reserve for other jobs. I would also test cancellation and worker crashes during the merge so a retry can discard partial files and publish one complete result.
