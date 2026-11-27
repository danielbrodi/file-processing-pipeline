# AI Tool Usage

## Tools I Used

I used OpenAI Codex to discuss the architecture, implement the pipeline and run integration tests. For the later milestones I delegated plan review and Git approvals to a coordinating Codex chat. A separate QA chat tested the release from a fresh checkout.

## What Helped Most

Codex helped turn a crash scenario into a repeatable test. A conversion can finish writing its JSON file just before the worker dies. The test stops a real worker at that point and checks the owner's download still returns `409`. Its replacement retries conversion under the same job ID. The test checks that validation ran once, conversion ran twice, and the download serves the second attempt. [Crash recovery review](https://github.com/danielbrodi/file-processing-pipeline/pull/8)

## What I Had to Fix

During my review, I asked Codex to show me what it saved for each job. I flagged a gap the nine passing tests had missed: the job had no owner ID, so anyone who knew its ID could check its status or download the result. I asked Codex to save the owner ID when creating the job and check it on both requests. I also asked for a test where client B uses a valid key and client A’s exact job ID. Both requests now return 404. [Ownership tests](tests/test_jobs.py)

## What AI Struggled With

Codex implemented CSV input validation and JSON-to-CSV output separately. With 101 tests passing, converting `[{}]` still marked the job `COMPLETED` and produced a CSV the same service rejected on upload. During release review, the QA chat downloaded the file and submitted those exact bytes to confirm the problem. The developer chat fixed the writer to use the reader's header check. QA then verified both the failure and a valid round trip with a quoted value and leading zeros. [Fix and regression tests](https://github.com/danielbrodi/file-processing-pipeline/pull/16)
