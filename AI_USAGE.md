# AI usage

## Tools I Used

OpenAI Codex assisted with environment checks, project planning, and drafting the initial documentation.

## What Helped Most

Codex helped me organize the pipeline requirements into a brief that distinguishes required behavior, optional features, and open design questions.

## What I Had to Fix

I proposed keeping a project brief in `context/` so a contributor or agent starting from a fresh clone could understand what we’re building and why. Codex initially suggested relying on the README and decision record. I pushed back because neither gave a new contributor the product goals, constraints, and acceptance criteria in one place. I chose [`context/project-brief.md`](context/project-brief.md) for that purpose and asked Codex to draft it and link it from [`AGENTS.md`](AGENTS.md).

## What AI Struggled With

Codex carried details from the local Windows setup into its proposed README. The developer wanted a product introduction and the confirmed tech stack. The revised [README](README.md) reflects that distinction. Project-specific run and test commands will become useful once the service exists.
