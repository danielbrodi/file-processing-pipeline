# Working in this repository

## Start here

Read the [project brief](context/project-brief.md) for the product goals, constraints, and release criteria. Consult [design decisions](DECISIONS.md) before proposing an architectural change. An entry marked **Open** needs a decision.

## Work with the developer

- Propose the scope, actions, and checks. Get approval before carrying them out. Ask again if the scope changes.
- Use a topic branch and merge changes to `master` through a pull request.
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

- Record consequential choices in [design decisions](DECISIONS.md), including why the approach fits, the alternative considered, and the trade-off.
- Record material AI contributions and corrections in [AI usage](AI_USAGE.md). Identify who proposed or changed an approach and how it was checked.
- If a verified constraint or behavior will change how a future contributor implements or tests the system, update the relevant note in [context](context/). Prefer an existing note and link to supporting code, tests, or another source. Mark unresolved questions as open.
