# Design decisions

## 1. Large File Handling

- **Approach chosen** — Parse incoming multipart chunks and count the CSV bytes while writing directly to a temporary file on the volume. The file limit is 100,000,000 bytes. A pipeline form field can occupy up to 64 KiB. The worker reads one logical CSV record and writes one JSON object at a time.
- **Why** — Receiving a fully parsed upload would allow temporary spooling before the handler could enforce the file limit. Incremental parsing enforces it during receipt and avoids a second full-size disk copy.
- **Memory usage** — Upload buffers depend on incoming chunk size. CSV parsing retains the header and current logical record, including quoted multiline fields. JSON encoding temporarily holds one encoded record. Very wide records can therefore increase peak memory. The [100 MB integration test](tests/test_jobs.py) prints the API and worker process peak RSS for a file with roughly 1 KB records.

## 2. Step Failure Strategy

- **Approach chosen** — Fail invalid CSV immediately and expose the conversion error. Retry an interrupted conversion once from its saved input under the original ID. Persist the attempt count at claim time so a second interruption becomes a visible failure.
- **Why** — CSV conversion writes only to an attempt-specific file. Repeating it costs processing time but requires no proof that abandoned output was complete. The single active worker's process lock releases on exit, so a slow conversion keeps its claim.
- **Partial progress** — Publish only the result referenced by the transaction that completed the job and step. An interrupted attempt's JSON may remain on disk. The [crash tests](tests/test_jobs.py) exercise death immediately after claim and immediately before the completion transaction. Webhook failure and retry behavior remain open.

## 3. File Cleanup Strategy

- **Approach chosen** — Open. How does cleanup find expired files and recover after a crash?
- **Input files** — Open. When can the original upload be removed?
- **Intermediate files** — On a handled conversion error, remove the current attempt's unpublished output before updating SQLite. The partial file may occupy space needed by the failure transaction on the shared volume. Cleanup of completed intermediates and files left by a process crash remains open.
- **Output files** — Open. How is the retention period configured, and when is the final result deleted?

## 4. Progress Tracking

- **Approach chosen** — The first milestone exposes the conversion state and attempt count at claim and completion or failure. Within-step percentages remain open.
- **Granularity** — Open. How often is progress recorded and made visible to clients?
- **Trade-offs** — Open. What reporting overhead is acceptable for that level of visibility?

## 5. One Thing I Would Do Differently With More Time

**Open until implementation review.** Which simplification had the most significant observed cost, and what change would address it?
