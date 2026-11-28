# File processing pipeline

Upload a CSV, JSON or ZIP file of up to 100 MB with the steps you want to run. The API returns a job ID as soon as the file and instructions are saved. Use that ID to follow progress, download a step's output or collect the final result. For example, a contacts pipeline can select two columns, convert them to JSON, gzip the file and notify another service when the download is ready.

**Stack** · Python 3.13, FastAPI, SQLite and a shared Docker volume. A file supervisor runs up to two jobs concurrently on one host. Steps within each job run in order. Set `PIPELINE_FILE_WORKERS=1` for serial processing. A separate process delivers webhooks.

## Try it with a CSV

Run from the repository root with Docker Compose running Linux containers. Choose your shell below. The example creates a local bearer key, starts the service on port 8000, and converts the bundled [inventory CSV](examples/inventory.csv) using [one conversion step](examples/convert.json). Keep this shell open to reuse the key.

<details open>
<summary>PowerShell on Windows (curl.exe)</summary>

```powershell
$API_KEY = [guid]::NewGuid().ToString('N')
$env:PIPELINE_API_KEYS = @{ demo = $API_KEY } | ConvertTo-Json -Compress
docker compose up --build -d

$api = "http://127.0.0.1:8000"
$auth = @{ Authorization = "Bearer $API_KEY" }
curl.exe -fsS --retry 15 --retry-all-errors --retry-delay 1 "$api/openapi.json" -o NUL
$job = curl.exe -fsS -H "Authorization: Bearer $API_KEY" -F "file=@examples/inventory.csv;type=text/csv" -F "pipeline=<examples/convert.json" "$api/jobs" | ConvertFrom-Json
$job
```

Poll until this prints `COMPLETED`. If it prints `FAILED`, inspect `$status.error`.

```powershell
$status = Invoke-RestMethod "$api$($job.status_url)" -Headers $auth
$status.state
```

Download the result.

```powershell
curl.exe -fsS -H "Authorization: Bearer $API_KEY" "$api$($status.result_url)"
```

</details>
<details>
<summary>POSIX shell (curl and jq)</summary>

```sh
API_KEY=$(od -An -N32 -tx1 /dev/urandom | tr -d '[:space:]')
export PIPELINE_API_KEYS=$(jq -cn --arg key "$API_KEY" '{demo:$key}')
docker compose up --build -d

api=http://127.0.0.1:8000
curl -fsS --retry 15 --retry-all-errors --retry-delay 1 "$api/openapi.json" -o /dev/null
job=$(curl -fsS -H "Authorization: Bearer $API_KEY" -F "file=@examples/inventory.csv;type=text/csv" -F "pipeline=<examples/convert.json" "$api/jobs")
printf '%s\n' "$job"
status_url=$(printf '%s' "$job" | jq -ej '.status_url')
```

Poll until this prints `COMPLETED`. If it prints `FAILED`, inspect the `error` in `$status`.

```sh
status=$(curl -fsS -H "Authorization: Bearer $API_KEY" "$api$status_url")
printf '%s\n' "$status" | jq -r '.state'
```

Download the result.

```sh
result_url=$(printf '%s' "$status" | jq -ej '.result_url')
curl -fsS -H "Authorization: Bearer $API_KEY" "$api$result_url"
```

</details>

The first response contains `id` and `status_url`. Once the job reaches `COMPLETED`, the download contains the following record. CSV cells are strings, so the leading zeros survive conversion.

```json
[{"sku":"SKU-A","code":"0017"}]
```

## Processing steps

| Step | What it does |
| --- | --- |
| Validate | Check CSV or JSON through the last record. Validation alone returns the original file. |
| Transform | Filter records by equality, select fields, and trim or change the case of strings. |
| Convert | Convert CSV to a JSON array, or a JSON array of flat records to CSV. |
| Compress / decompress | Gzip an output file, or extract one CSV or JSON file from a ZIP archive. |
| Notify | Send the job status and result location to a configured webhook. |

## Example Run

```text
POST /jobs  (contacts.csv + pipeline)  -->  202 + job ID

File worker:  validate  -->  transform  -->  convert  -->  compress
              CSV            name,email      JSON          gzip
                                                            |
                                            publish result and queue event
                                                |                    |
                                   owner downloads gzip      dispatcher runs notify
                                   GET /jobs/{id}/result     POST to webhook
```

The input columns are `name,city,email,country`. The transform selects `name,email`, the first and third columns. [Follow the commands and inspect each output](docs/contacts-demo.md).

## Run the tests

```sh
docker compose run --rm --build tests
```

The suite starts its own API and workers in temporary directories. To see checkpoint recovery, run just this test. It simulates a disk-full error during conversion, resumes the same job, and prints the attempt counts, output row and callback count.

```sh
docker compose run --rm --build tests python -m pytest -q -s tests/test_resume.py::test_resume_after_disk_full_replays_checkpoint_and_notifies_once
```

Stop the quickstart services with `docker compose down`. The data volume persists across restarts.

## Further reading

- [API and configuration](docs/api-reference.md) — request formats, ownership, status, errors, downloads and retention.
- [Architecture](context/architecture.md) and [design decisions](DECISIONS.md) — how job acceptance, recovery and file cleanup work.
- [Project brief](context/project-brief.md), [contributor guide](AGENTS.md) and [AI usage](AI_USAGE.md).

Developed by Daniel
