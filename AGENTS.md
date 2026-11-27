# Working in this repository

## Start here

Read the [project brief](context/project-brief.md) for the product goals, constraints, and release criteria. Consult [design decisions](DECISIONS.md) when working on file handling, step failures, cleanup, or progress tracking.

Read the [architecture note](context/architecture.md) for the API, worker, and persistence boundaries.

From the checkout root with Docker Compose and Linux containers:

- [Configure the API key](README.md#run), then start the API, worker and dispatcher with `docker compose up --build -d`.
- Run the isolated integration suite with `docker compose run --rm --build tests`.
- Follow the [README example](README.md#submit-a-csv) to upload, poll, and download.
- For the [five-step contacts demo](README.md#five-step-contacts-demo), set the documented callback endpoint and run `docker compose --profile demo up --build -d`. Read the event with `docker compose logs --no-log-prefix receiver`.

## Work with the developer

- Propose the scope, actions, and checks. Get approval before carrying them out. Ask again if the scope changes.
- Use a topic branch and merge changes to `master` through a pull request.
- Name topic branches `<type>/<short-kebab-case-description>`, using the same types as commit subjects. For example, `feat/ordered-pipeline-steps` or `docs/delivery-plan`.
- Before committing, show the staged diff, verification results, and proposed commit message. Wait for approval.
- Obtain separate approval before each of these actions: pushing a branch, opening a PR, and merging it.

## Write commit subjects and PR titles

Start every commit subject and PR title with one of these prefixes, followed by an imperative verb and a specific outcome.

PRs are squash-merged into `master`. Write the PR title as the commit subject you want in the project history.

| Prefix | When to use it |
| --- | --- |
| `[setup]` | Set up the repository or contributor workflow. |
| `[feat]` | Add user-visible behavior. |
| `[fix]` | Correct broken behavior. |
| `[docs]` | Change documentation only. |
| `[test]` | Add or correct tests. |
| `[refactor]` | Restructure code while preserving behavior. |

Choose the prefix for each commit independently. For example, a PR titled `[feat] Report progress for each processing step` could include a commit titled `[test] Cover progress reporting after a step fails`.

## Prepare a pull request

- Follow the [PR template](.github/pull_request_template.md). Record the command or review performed and its observed result. For behavior changes, include evidence for the relevant failure case.
- Add run and test commands to this guide once they work from a fresh checkout.

## Preserve knowledge in the same PR

- Keep [design decisions](DECISIONS.md) to its five sections. Update the relevant section when its answer changes and use the fifth for one retrospective. Explain other design choices in the PR description.
- Keep [AI usage](AI_USAGE.md) to four sections. List the tools used, select one or two concrete cases where AI helped significantly and one or two where its advice needed correction, and describe where it struggled. Prefer file-handling or streaming examples when they arise. Replace a weaker example when a more informative one emerges.
- Use your judgment before raising an example. Suggest it only if it had a significant effect on the work and you can name a concrete lesson worth sharing. Skip routine decisions and minor corrections. Ask the developer before adding or replacing an example.
  - **What Helped Most** — The developer adopted an AI suggestion that shaped an important decision or solved a difficult problem. Identify the suggestion and its concrete benefit.
  - **What I Had to Fix** — The developer corrected AI advice. If a technical disagreement led to the correction, explain what resolved it and how the decision or code changed.
  - **What AI Struggled With** — AI had difficulty with a specific task. Describe where it got stuck and what the developer had to clarify, investigate, or finish.
- If a verified constraint or behavior will change how a future contributor implements or tests the system, update the relevant note in [context](context/). Prefer an existing note and link to supporting code, tests, or another source. Mark unresolved questions as open.
