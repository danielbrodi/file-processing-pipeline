# AI Tool Usage

## Tools I Used

I used OpenAI Codex to discuss the architecture, implement the pipeline and run integration tests. For the later milestones I delegated plan review and Git approvals to a coordinating Codex chat. A separate QA chat tested the release from a fresh checkout.

## What Helped Most

Codex helped turn a crash scenario into a repeatable test. A conversion can finish writing its JSON file just before the worker dies. The test stops a real worker at that point and checks the owner's download still returns `409`. Its replacement retries conversion under the same job ID. The test checks that validation ran once, conversion ran twice, and the download serves the second attempt. [Crash recovery review](https://github.com/danielbrodi/file-processing-pipeline/pull/8)

When the first 100 MB upload test reported 51 MiB for the API, I asked Codex to trace the bytes from the test client to disk. I wanted to understand the number before changing the chunk size. Codex showed me where the client sent 64,000-byte blocks and where the test read peak memory for the whole API process. We hadn't measured the idle process, so I couldn't attribute those 51 MiB to the upload. [Upload generator and memory check](tests/test_jobs.py)

## What I Had to Fix

During my review, I asked Codex to show me what it saved for each job. I flagged a gap the nine passing tests had missed: the job had no owner ID, so anyone who knew its ID could check its status or download the result. I asked Codex to save the owner ID when creating the job and check it on both requests. I also asked for a test where client B uses a valid key and client A’s exact job ID. Both requests now return 404. [Ownership tests](tests/test_jobs.py)

In the first CSV-to-JSON worker, Codex tried to mark the job as failed in SQLite while the incomplete JSON file still occupied space on the same disk. If the disk filled up halfway through conversion, even that status update could fail. Before merging, I asked for a fix and a test that simulated a write running out of space. The worker now deletes the partial file first. The test checks the file is already gone when the worker records the error, and that the client sees `FAILED`. [Disk-full regression test](tests/test_jobs.py)

I asked Codex why a client could request conversion alone but couldn't simply ask whether a file was valid. The worker already knew how to check the whole file. The restriction was in the API, and one of our tests even expected it to reject that request. I decided clients should be able to validate a CSV or JSON file on its own. I asked Codex to prove that a valid upload came back byte for byte and that a malformed record produced an error with no download. [Standalone validation PR](https://github.com/danielbrodi/file-processing-pipeline/pull/19)

## What AI Struggled With

Codex implemented CSV input validation and JSON-to-CSV output separately. With 101 tests passing, converting `[{}]` still marked the job `COMPLETED` and produced a CSV the same service rejected on upload. During release review, the QA chat downloaded the file and submitted those exact bytes to confirm the problem. The developer chat fixed the writer to use the reader's header check. QA then verified both the failure and a valid round trip with a quoted value and leading zeros. [Fix and regression tests](https://github.com/danielbrodi/file-processing-pipeline/pull/16)

When I prepared to hand the work to a new developer chat, I asked what it could learn from the repository alone. Codex had put the three milestones in the brief but left their detailed acceptance checks in the architecture chat. I asked for those checks in the repository. The next developer could then see exactly how to verify the contacts example, down to opening the gzip download and comparing each name and email. [Developer handoff](https://github.com/danielbrodi/file-processing-pipeline/pull/5)
