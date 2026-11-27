# AI Tool Usage

## Tools I Used

OpenAI Codex.

## What Helped Most

Codex helped me organize the pipeline requirements into a brief that distinguishes required behavior, optional features, and open design questions.

## What I Had to Fix

During my review, I asked Codex to show me what it saved for each job. I flagged a gap the nine passing tests had missed: the job had no owner ID, so anyone who knew its ID could check its status or download the result. I asked Codex to save the owner ID when creating the job and check it on both requests. I also asked for a test where client B uses a valid key and client A’s exact job ID. Both requests now return 404.

## What AI Struggled With

Codex focused its README proposal on my local Windows setup. I had to redirect it to what a contributor needs first: the purpose of the service and the confirmed tech stack.
