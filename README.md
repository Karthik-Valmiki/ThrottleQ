# ThrottleQ

A systems-oriented distributed job queue and rate limiter written in Go, backed by **MySQL 8.4** and **Redis Streams** (dispatch & atomic rate limiting).

## Architecture

```mermaid
flowchart LR
    C["Client"] -->|"POST /jobs\nX-Client-ID + Idempotency-Key"| API["cmd/api (net/http)"]
    API -->|"1. Lua Token Bucket"| RL["Redis rl:{client_id}"]
    API -->|"2. Fast-path Idempotency"| IC["Redis idem:{client_id}:{key}"]
    API -->|"3. INSERT PENDING (UNIQUE key)"| DB["MySQL throttleq.jobs"]
    API -->|"4. XADD job_id"| RS["Redis Stream jobs:stream"]
    API -->|"5. UPDATE enqueued_at"| DB

    RS -->|"XREADGROUP (>)"| DISP["cmd/worker Dispatcher"]
    DISP -->|"Bounded Channel (2x)"| POOL["Worker Pool (N goroutines)"]
    POOL -->|"Read payload & update status"| DB
    POOL -->|"XACK"| RS
```


## Running Locally (Windows 11)

1. Copy `.env.example` to `.env` and fill in your local MySQL credentials.
2. Ensure **MySQL 8.4** (`throttleq` database with `jobs` and `job_attempts` tables) and **Redis** (`127.0.0.1:6379`) are running.
3. Build both binaries:
   ```powershell
   go mod tidy
   go vet ./...
   go build -o bin/api.exe ./cmd/api
   go build -o bin/worker.exe ./cmd/worker
   ```
4. Start the API and worker in separate terminals from the project root:
   ```powershell
   .\bin\api.exe
   .\bin\worker.exe
   ```

## Example Usage (PowerShell)

```powershell
# Health check
Invoke-RestMethod -Uri "http://127.0.0.1:8080/healthz"

# Enqueue a job
$resp = Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8080/jobs" `
  -Headers @{"X-Client-ID"="client-a"; "Idempotency-Key"="demo-key-001"} `
  -ContentType "application/json" `
  -Body '{"sleep_ms": 500, "should_fail": false}'

# Replay same Idempotency-Key (returns same job_id)
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8080/jobs" `
  -Headers @{"X-Client-ID"="client-a"; "Idempotency-Key"="demo-key-001"} `
  -ContentType "application/json" `
  -Body '{"sleep_ms": 500, "should_fail": false}'

# Fetch job status
Invoke-RestMethod -Method Get -Uri "http://127.0.0.1:8080/jobs/$($resp.job_id)"
```
