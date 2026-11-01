# gpu-inference

A small serverless GPU inference platform: register a model, call an endpoint, get streamed tokens, with nothing running when nobody calls.

**Commitment (through April 2027):** serve Qwen2.5-7B on a single 24 GB GPU with p50 TTFT under 200 ms, p99 TTFT under 1 s, and p99 end-to-end latency under 2 s for 256 output tokens at 32 concurrent streams, with cold start under 30 s.

## Status

Week 1, the CPU skeleton: control plane, Postgres state, durable queue, worker pool, reconciler, HTTP API. Inference and replica startup are faked so every control path works without a GPU; Week 2 swaps in vLLM behind the same interfaces.

## Architecture

```
            ┌──────────── one binary, roles chosen by APP_ROLES ────────────┐
client ──▶  │ api         POST /models/{name}/jobs ──▶ jobs (queued)         │
            │ worker      claim (FOR UPDATE SKIP LOCKED) ─▶ engine ─▶ done    │
            │             lease renewed every lease/3 while running           │
            │ reconciler  desired_replicas vs replicas ─▶ provisioner         │
            │             requeue jobs whose lease expired (dead workers)     │
            └────────────────────────────┬──────────────────────────────────┘
                                         ▼
                                Postgres (all state) · Redis
```

- **Durable queue in Postgres.** A job is claimed by one worker at a time (`SKIP LOCKED`), leased to it, and every later write is guarded by `locked_by`, so a worker whose lease expired cannot overwrite the result of the worker that took over.
- **Retries** use exponential backoff with jitter up to `JOB_MAX_ATTEMPTS`, then the job is marked `failed` with its last error.
- **Worker pool** runs at most `WORKER_CONCURRENCY` jobs. On SIGTERM it stops claiming, lets in-flight jobs finish for `WORKER_DRAIN_TIMEOUT`, then hands the rest back to the queue without using up an attempt.
- **Reconciler** is level-triggered and leader-elected with a Postgres advisory lock, so any number of instances can run the role safely.
- **Idempotent submits** with an `Idempotency-Key` header.

## Layout

```
cmd/server        main: load config, build app, run
cmd/migrate       applies migrations; the server never migrates on startup
internal/app          wires everything per role
internal/handler      HTTP in/out; errors map to status codes in response.go
internal/service      validation and business rules
internal/repository   SQL only (job.go is the queue)
internal/worker       Worker interface, runner, job pool, backoff
internal/reconciler   desired vs actual replicas, lease reaper
internal/inference    engines (fake now, vLLM in Week 2)
internal/provisioner  replica start/stop (fake now)
internal/middleware   request ID, logging, panic recovery, CORS
internal/database     Postgres, Redis, migrations
```

## Run it

```bash
cp .env.example .env.local
make up          # postgres + redis in docker
make migrate
make dev         # hot reload (or: make run)
```

Or everything in containers: `make stack`.

```bash
curl -X POST localhost:8080/api/v1/models \
  -d '{"name":"qwen-7b","image":"vllm/vllm-openai","hf_repo":"Qwen/Qwen2.5-7B-Instruct","desired_replicas":1}'

curl -X POST localhost:8080/api/v1/models/qwen-7b/jobs \
  -H 'Idempotency-Key: demo-1' -d '{"prompt":"hello","max_tokens":32}'

curl localhost:8080/api/v1/jobs/1
```

## API

| Method | Path | |
|---|---|---|
| GET | `/healthz` | liveness, never touches dependencies |
| GET | `/readyz` | readiness, checks Postgres and Redis |
| POST | `/api/v1/models` | register a model |
| GET | `/api/v1/models` | list models |
| GET | `/api/v1/models/{name}` | get a model |
| PATCH | `/api/v1/models/{name}` | set `desired_replicas`; the reconciler scales |
| GET | `/api/v1/models/{name}/replicas` | replicas and their status |
| POST | `/api/v1/models/{name}/jobs` | submit `{prompt, max_tokens}`; 202 new, 200 idempotent repeat |
| GET | `/api/v1/jobs/{id}` | job status and result |
| GET | `/api/v1/jobs?status=&limit=` | newest jobs first |

Every response carries `X-Request-ID`; error bodies include it too, and it is on every log line for that request.

## Tests

```bash
make test               # unit tests
make test-integration   # plus queue tests against Postgres (uses a separate gpu_test database)
make lint
```

The integration tests check that 16 concurrent workers claiming 300 jobs never get the same job twice, idempotent submits, retry and failure accounting, ownership fencing, and lease expiry recovery.

## Config

All config comes from the environment; `.env.local` is loaded if present and real env vars win. See [.env.example](.env.example) for every setting. In production run separate deployments of the same image with `APP_ROLES=api`, `APP_ROLES=worker` and `APP_ROLES=reconciler`.
