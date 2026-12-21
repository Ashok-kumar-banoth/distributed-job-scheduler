# REST API

Base URL http://127.0.0.1:3000/api. Except GET /health, provide Authorization: Bearer TOKEN. POST /jobs requires Idempotency-Key (1–128 ASCII alphanumeric, underscore, period, colon or hyphen). All requests/response bodies JSON. Operator sees only owned objects; admin sees all and can manage all. Unauthorized access to another owner's ID returns 404.

| Method/path | Purpose |
|---|---|
| GET /health | Database connectivity |
| GET /me | Identity and role |
| POST /jobs | Create one job or recurring schedule; 201 or replay 200 |
| GET /jobs?state=queued&limit=50 | Most recent scoped jobs, max 200 |
| GET /jobs/:id | Job result and ordered attempts |
| POST /jobs/:id/cancel | Cancel queued/running |
| POST /jobs/:id/retry | Retry failed job using fresh cycle budget |
| GET /schedules | Recent schedules (max 200) |
| POST /schedules/:id/stop | Stop new occurrences |
| GET /metrics | Scoped counts; admin gets active worker count |
| GET /workers | Admin-only worker heartbeat records |

POST /jobs body: task required (echo, digest, delay, fail); payload {text: string <=4096, ms: integer 0..30000}, default empty and 0; priority integer 0..9 default 0; runAt optional ISO datetime with timezone (default now); maxAttempts 1..10 default 3; timeoutMs 100..60000 default 10000; backoffMs 10..60000 default 1000; intervalSeconds optional integer 1..86400. When intervalSeconds is present the returned ID is a schedule, otherwise job ID. First occurrence at runAt or now. Response {id, recurring, replayed}. Reusing key with different normalized payload returns 409, even across recurring/one-time types. Keep the same key across ambiguous HTTP outcomes.

```powershell
$headers = @{ Authorization = "Bearer $env:OPERATOR_TOKEN"; "Idempotency-Key" = [guid]::NewGuid().ToString() }
$body = @{task="digest";payload=@{text="hello"};priority=7;maxAttempts=2} | ConvertTo-Json
Invoke-RestMethod -Uri http://127.0.0.1:3000/api/jobs -Method Post -Headers $headers -ContentType application/json -Body $body
Invoke-RestMethod -Uri http://127.0.0.1:3000/api/jobs -Headers $headers
```

Responses: 400 invalid input/JSON; 401 invalid credentials; 403 admin role required; 404 missing/not owned; 409 conflicting key or transition; 413 oversized JSON; 429 repeated invalid authentication; 500 generic failure. Request ID in X-Request-Id. No CORS enabled; same-origin dashboard. Use HTTPS and proper API gateway if adapting beyond loopback.
