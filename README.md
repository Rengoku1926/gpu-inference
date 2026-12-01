# gpu-inference

A small serverless GPU inference platform: register a model, call an endpoint, get streamed tokens, with nothing running when nobody calls.

**Commitment (through April 2027):** serve Qwen2.5-7B on a single 24 GB GPU with p50 TTFT under 200 ms, p99 TTFT under 1 s, and p99 end-to-end latency under 2 s for 256 output tokens at 32 concurrent streams, with cold start under 30 s.

## Status

Week 3: a load generator, benchmark reports and Prometheus metrics; measured on Ollama only so far ([results](docs/weeks/week-03.md)). Week 2: an OpenAI-compatible router streams tokens over SSE from any OpenAI-compatible server, on top of the Week 1 control plane, queue, worker pool and reconciler. Tested against Ollama; not yet run against vLLM on a GPU. With `INFERENCE_BACKEND=fake` everything except the router works without a model server.

## Architecture

```
            ┌──────────── one binary, roles chosen by APP_ROLES ────────────┐
client ──▶  │ api         POST /models/{name}/jobs ──▶ jobs (queued)         │
            │ worker      claim (FOR UPDATE SKIP LOCKED) ─▶ engine ─▶ done    │
            │             lease renewed every lease/3 while running           │
            │ router      POST /v1/chat/completions ─▶ replica ─▶ SSE tokens  │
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
- **Router** retries on another replica until one starts answering, never after. A stream that breaks ends with an error event and no `[DONE]`; a client that leaves cancels its generation.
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
internal/bench        load generator, statistics, HTML report (cmd/bench runs it)
internal/metrics      Prometheus metrics
internal/inference    engines for queued jobs (fake, OpenAI-compatible)
internal/router       picks a replica, retries, reads its token stream
internal/provisioner  replicas (fake, or static: servers that already exist)
internal/middleware   request ID, logging, panic recovery, CORS
internal/database     Postgres, Redis, migrations
```

## Run it

```bash
cp .env.example .env.local
ollama pull gemma:2b
make up          # postgres + redis in docker
make migrate
make dev         # hot reload (or: make run)
```

`hf_repo` is the name the model server knows the model by. Or everything in containers with the fake backend, so no chat endpoint: `make stack`.

```bash
curl -X POST localhost:8080/api/v1/models \
  -d '{"name":"gemma","image":"ollama","hf_repo":"gemma:2b","desired_replicas":1}'

curl -N -X POST localhost:8080/v1/chat/completions \
  -d '{"model":"gemma","stream":true,"messages":[{"role":"user","content":"hello"}]}'

curl -X POST localhost:8080/api/v1/models/gemma/jobs \
  -H 'Idempotency-Key: demo-1' -d '{"prompt":"hello","max_tokens":32}'

curl localhost:8080/api/v1/jobs/1
```

## API

| Method | Path | |
|---|---|---|
| GET | `/healthz` | liveness, never touches dependencies |
| GET | `/metrics` | Prometheus metrics; keep it off the public internet |
| GET | `/readyz` | readiness, checks Postgres and Redis |
| POST | `/api/v1/models` | register a model |
| GET | `/api/v1/models` | list models |
| GET | `/api/v1/models/{name}` | get a model |
| PATCH | `/api/v1/models/{name}` | set `desired_replicas`; the reconciler scales |
| GET | `/api/v1/models/{name}/replicas` | replicas and their status |
| POST | `/api/v1/models/{name}/jobs` | submit `{prompt, max_tokens}`; 202 new, 200 idempotent repeat |
| POST | `/v1/chat/completions` | OpenAI chat API, streaming or not; `router` role |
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

## Benchmark

```bash
make bench ARGS="run -model gemma -concurrency 1,4,8 -rates 0.5,1 -prompts 64,512 -out results/a.json"
make bench ARGS="report -out results/report.html results/a.json"
make monitor    # live dashboard on localhost:3001 (downloads Prometheus and Grafana)
```

Use at least 100 requests per point, or p99 is only the slowest request. Keep a laptop's lid open.

## Config

All config comes from the environment; `.env.local` is loaded if present and real env vars win. See [.env.example](.env.example) for every setting. In production run separate deployments of the same image with `APP_ROLES=api`, `APP_ROLES=worker` and `APP_ROLES=reconciler`.
