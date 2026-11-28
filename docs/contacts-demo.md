# Example Run: follow a contacts file

Start in the shell you used for the [README quickstart](../README.md#try-it-with-a-csv), with its bearer key. Submit [contacts.csv](../examples/contacts.csv) and the [pipeline definition](../examples/contacts-notify.json) together. One request starts all five steps. You can inspect the saved outputs afterward, even if the job finishes before your first poll.

## Submit the job

**PowerShell** (curl.exe and the Python 3 launcher)

```powershell
$env:PIPELINE_WEBHOOK_ENDPOINTS = '["http://receiver:8080/events"]'
docker compose --profile demo up --build -d
$api = 'http://127.0.0.1:8000'
$bearer = "Authorization: Bearer $API_KEY"
curl.exe -fsS --retry 15 --retry-all-errors --retry-delay 1 "$api/openapi.json" -o NUL
$job = curl.exe -fsS -H $bearer -F "file=@examples/contacts.csv;type=text/csv" -F "pipeline=<examples/contacts-notify.json" "$api/jobs" | ConvertFrom-Json
$job
$url = "$api$($job.status_url)"
```

**POSIX shell** (curl, jq and gzip)

```sh
export PIPELINE_WEBHOOK_ENDPOINTS='["http://receiver:8080/events"]'
docker compose --profile demo up --build -d
api=http://127.0.0.1:8000
bearer="Authorization: Bearer $API_KEY"
curl -fsS --retry 15 --retry-all-errors --retry-delay 1 "$api/openapi.json" -o /dev/null
job=$(curl -fsS -H "$bearer" -F "file=@examples/contacts.csv;type=text/csv" -F "pipeline=<examples/contacts-notify.json" "$api/jobs")
printf '%s\n' "$job"
url="$api$(printf '%s' "$job" | jq -ej '.status_url')"
```

The API returns `202` with an `id` and a `status_url` after saving the upload and committing the ordered steps to SQLite. The file worker can now pick up the job.

## Follow the file

The transform uses `"select_columns": ["name", "email"]`. Compare the CSV at steps 0 and 1 to see the first and third columns survive.

```text
contacts.csv                    name,city,email,country
     |
 [0] validate  -- CSV --------> Ada,London,ada@example.net,UK
     |                          "Lee, Jo",Seoul,jo@example.net,South Korea
     |
 [1] transform -- select -----> name,email
     |                          Ada,ada@example.net
     |                          "Lee, Jo",jo@example.net
     |
 [2] convert   -- CSV to JSON -> [{"name":"Ada","email":"ada@example.net"}, ...]
     |
 [3] compress  -- gzip -------> <job-id>.json.gz
                                |
                                +--> Owner can download the published file
                                |
                                +--> [4] notify: dispatcher POSTs to /events
                                     Receiver gets job ID, state and result URL
```

Poll with the command for your shell until the job shows `COMPLETED` and delivery shows `DELIVERED`. The download becomes available as soon as the worker publishes the gzip. Delivery has its own status. If processing or delivery fails, the step's `error` explains why.

```powershell
$status = Invoke-RestMethod $url -Headers @{ Authorization = "Bearer $API_KEY" }
$status.state
$status.steps | Format-Table step,state,error
$status.delivery
```

```sh
curl -fsS -H "$bearer" "$url" | jq '{state, steps: [.steps[] | {step,state,error}], delivery}'
```

## Inspect each step

Run the block for your shell on the same job. Steps 0 through 2 return text. Step 3 publishes the gzip as the final result. For step 4, read the event printed by the demo receiver.

**PowerShell**

```powershell
# 0. Validate: the original four columns, including city and country.
curl.exe -fsS -H $bearer "$url/steps/0/result"

# 1. Transform: only name and email.
curl.exe -fsS -H $bearer "$url/steps/1/result"

# 2. Convert: both contacts as JSON objects.
curl.exe -fsS -H $bearer "$url/steps/2/result"

# 3. Compress: download the final gzip, show its headers, then read its JSON.
$file = Join-Path $env:TEMP "$($job.id).json.gz"
curl.exe -fsS -D - -H $bearer "$url/result" -o $file
py -3 -c "import gzip,json,sys; print(json.dumps(json.load(gzip.open(sys.argv[1]))))" $file

# 4. Notify: find this job's event in the receiver log.
docker compose logs --no-log-prefix receiver | Select-String -SimpleMatch $job.id
```

**POSIX shell**

```sh
# 0. Validate: the original four columns, including city and country.
curl -fsS -H "$bearer" "$url/steps/0/result"

# 1. Transform: only name and email.
curl -fsS -H "$bearer" "$url/steps/1/result"

# 2. Convert: both contacts as JSON objects.
curl -fsS -H "$bearer" "$url/steps/2/result" | jq .

# 3. Compress: download the final gzip, show its headers, then read its JSON.
file=$(mktemp)
curl -fsS -D - -H "$bearer" "$url/result" -o "$file"
gzip -dc "$file"

# 4. Notify: find this job's event in the receiver log.
docker compose logs --no-log-prefix receiver | grep -F "$(printf '%s' "$job" | jq -j '.id')"
```

The download has media type `application/gzip`. After decompression, its JSON matches the two records from step 2, including the comma in `"Lee, Jo"`.

```json
[{"name":"Ada","email":"ada@example.net"},{"name":"Lee, Jo","email":"jo@example.net"}]
```

The receiver logs an event like this. Match `job_id` and `result_url` to the job you polled, and `event_id` to `delivery.event_id`.

```json
{"event_id":"<event-id>","job_id":"<job-id>","state":"COMPLETED","result_url":"/jobs/<job-id>/result"}
```

Stop the demo with `docker compose --profile demo down`. See the [API reference](api-reference.md#webhook-delivery) for retries and retention.
