# Follow a contacts file through five steps

Use the shell and bearer key from the [quickstart](../README.md#try-it-with-a-csv). From the repository root, allow the example endpoint and start the optional receiver. It listens inside the Compose network. The [five-step pipeline](../examples/contacts-notify.json) validates the contacts CSV, selects two columns, converts to JSON, compresses it, and sends a completion event.

**PowerShell** (curl.exe and the Python 3 launcher)

```powershell
$env:PIPELINE_WEBHOOK_ENDPOINTS = '["http://receiver:8080/events"]'
docker compose --profile demo up --build -d
$api = 'http://127.0.0.1:8000'
curl.exe -fsS --retry 15 --retry-all-errors --retry-delay 1 "$api/openapi.json" -o NUL
$auth = @{ Authorization = "Bearer $API_KEY" }
$job = curl.exe -fsS -H "Authorization: Bearer $API_KEY" -F "file=@examples/contacts.csv;type=text/csv" -F "pipeline=<examples/contacts-notify.json" "$api/jobs" | ConvertFrom-Json
```

Poll these two lines until `delivery.state` is `DELIVERED`. If the job or delivery fails, inspect `$status.steps` for the error.

```powershell
$status = Invoke-RestMethod "$api$($job.status_url)" -Headers $auth
$status.delivery
```

```powershell
docker compose logs --no-log-prefix receiver | Select-String -SimpleMatch $job.id
$file = Join-Path $env:TEMP "$($job.id).json.gz"
curl.exe -fsS -D - -H "Authorization: Bearer $API_KEY" "$api$($status.result_url)" -o $file
py -3 -c "import gzip,json,sys; print(json.dumps(json.load(gzip.open(sys.argv[1]))))" $file
```

**POSIX shell** (curl, jq and gzip)

```sh
export PIPELINE_WEBHOOK_ENDPOINTS='["http://receiver:8080/events"]'
docker compose --profile demo up --build -d
api=http://127.0.0.1:8000
curl -fsS --retry 15 --retry-all-errors --retry-delay 1 "$api/openapi.json" -o /dev/null
job=$(curl -fsS -H "Authorization: Bearer $API_KEY" -F "file=@examples/contacts.csv;type=text/csv" -F "pipeline=<examples/contacts-notify.json" "$api/jobs")
status_url=$(printf '%s' "$job" | jq -ej '.status_url')
```

Repeat the status request until `delivery.state` is `DELIVERED`, then read the receiver log and download the attachment.

```sh
curl -fsS -H "Authorization: Bearer $API_KEY" "$api$status_url"
```

```sh
docker compose logs --no-log-prefix receiver | grep -F "$(printf '%s' "$job" | jq -j '.id')"
file=$(mktemp)
curl -fsS -D - -H "Authorization: Bearer $API_KEY" "$api$status_url/result" -o "$file"
gzip -dc "$file"
```

Match the logged `event_id` to `delivery.event_id`, and `job_id`, `state` and `result_url` to the owner's status. The download headers identify `<job-id>.json.gz` and `application/gzip`. The decoded records are

```json
[{"name":"Ada","email":"ada@example.net"},{"name":"Lee, Jo","email":"jo@example.net"}]
```

Stop the demo with `docker compose --profile demo down`. See the [API reference](api-reference.md#webhook-delivery) for retries and retention.
