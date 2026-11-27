# Design decisions

## 1. Large File Handling

- **Approach chosen** — Open. Which stages stream, buffer, or write intermediate data to disk?
- **Why** — Open. What makes this approach suitable for the supported file formats?
- **Memory usage** — Open. What bounds peak memory during upload and processing, and how will we verify it with a 100 MB file?

## 2. Step Failure Strategy

- **Approach chosen** — Open. When should the worker retry, fail the job, or skip a failed step and continue?
- **Why** — Open. When is it safe to repeat a step or pass its input to a later step?
- **Partial progress** — Open. What can be reused if the worker crashes after writing an output but before recording completion?

## 3. File Cleanup Strategy

- **Approach chosen** — Open. How does cleanup find expired files and recover after a crash?
- **Input files** — Open. When can the original upload be removed?
- **Intermediate files** — Open. When can completed step outputs and incomplete writes be removed?
- **Output files** — Open. How is the retention period configured, and when is the final result deleted?

## 4. Progress Tracking

- **Approach chosen** — Open. What progress can each step measure?
- **Granularity** — Open. How often is progress recorded and made visible to clients?
- **Trade-offs** — Open. What reporting overhead is acceptable for that level of visibility?

## 5. One Thing I Would Do Differently With More Time

**Open until implementation review.** Which simplification had the most significant observed cost, and what change would address it?
