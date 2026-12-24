
```text
cmd/
  api/main.go               HTTP API server (Go stdlib net/http, slog JSON)
  worker/main.go            Bounded worker pool consuming Redis Streams
internal/
  api/handler.go            POST /jobs, GET /jobs/{id}, GET /healthz
  config/config.go          Typed .env / environment configuration
  db/mysql.go               Tuned InnoDB pool + jobs repository
  executor/executor.go      Executor interface + SimulatedExecutor
  idempotency/store.go      SHA-256 payload hashing + Redis fast-path cache
  model/job.go              Job model and status constants
  queue/redis.go            Redis Streams producer/consumer group wrapper
  ratelimit/limiter.go      Atomic Lua Token Bucket rate limiter
```
