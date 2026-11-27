# File processing pipeline

The goal of this service is to let a client upload a file, specify an ordered sequence of processing steps, and retrieve the result by job ID. A client could, for example, filter a CSV, select two columns, and download the result as JSON.

## Tech stack

| Component | Technology |
| --- | --- |
| Runtime | Python 3.13 |
| Containers | Docker |
| Local orchestration | Docker Compose |

## Project status

The project is in design. The [project brief](context/project-brief.md) describes the intended behavior and delivery criteria. Framework, queue, and storage choices are open.

See the [contributor guide](AGENTS.md) for the review workflow and the [design decisions](DECISIONS.md) for engineering trade-offs.
