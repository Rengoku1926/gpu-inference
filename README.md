# gpu-inference

A small serverless GPU inference platform: register a model, call an endpoint, get streamed tokens, with nothing running when nobody calls.

**Commitment (through April 2027):** serve Qwen2.5-7B on a single 24 GB GPU with p50 TTFT under 200 ms, p99 TTFT under 1 s, and p99 end-to-end latency under 2 s for 256 output tokens at 32 concurrent streams, with cold start under 30 s.

## Status

Week 5: the router sends each request to the replica with the fewest in flight, caps each replica at the model's `max_concurrency`, queues the rest and sheds what would wait too long with 503, and stops sending to failing replicas with a circuit breaker; measured on simulated replicas and Ollama ([results](docs/weeks/week-05.md)). Week 4: worker agents run next to model servers and heartbeat to the control plane, which places replicas across nodes, scales models to zero when idle and keeps a warm buffer when busy, and replaces replicas when a node or model server dies; tested on two Ollama servers on one laptop ([results](docs/weeks/week-04.md)). Week 3: a load generator, benchmark reports and Prometheus metrics; measured on Ollama only so far ([results](docs/weeks/week-03.md)). Week 2: an OpenAI-compatible router streams tokens over SSE from any OpenAI-compatible server, on top of the Week 1 control plane, queue, worker pool and reconciler. Tested against Ollama; not yet run against vLLM on a GPU. With `INFERENCE_BACKEND=fake` everything except the router works without a model server.

## Architecture

```
            ┌──────────── one binary, roles chosen by APP_ROLES ────────────┐
client ──▶  │ api         POST /models/{name}/jobs ──▶ jobs (queued)         │
            │ worker      claim (FOR UPDATE SKIP LOCKED) ─▶ engine ─▶ done    │
            │             lease renewed every lease/3 while running           │
            │ router      POST /v1/chat/completions ─▶ replica ─▶ SSE tokens  │
            │ reconciler  desired replicas from activity ─▶ place on nodes    │
            │             requeue jobs whose lease expired (dead workers)     │
            └────────────┬───────────────────────────────┬──────────────────┘
                         ▼                               ▲ heartbeat: state ─▶
                Postgres (all state) · Redis             │ ◀─ run / drain
                                              ┌──────────┴──────────┐
                                              │ node: workeragent   │ one per
                                              │ + Ollama or vLLM    │ machine
                                              └─────────────────────┘
```

- **Durable queue in Postgres.** A job is claimed by one worker at a time (`SKIP LOCKED`), leased to it, and every later write is guarded by `locked_by`, so a worker whose lease expired cannot overwrite the result of the worker that took over.
- **Retries** use exponential backoff with jitter up to `JOB_MAX_ATTEMPTS`, then the job is marked `failed` with its last error.
- **Worker pool** runs at most `WORKER_CONCURRENCY` jobs. On SIGTERM it stops claiming, lets in-flight jobs finish for `WORKER_DRAIN_TIMEOUT`, then hands the rest back to the queue without using up an attempt.
- **Reconciler** is level-triggered and leader-elected with a Postgres advisory lock, so any number of instances can run the role safely.
- **Nodes register themselves.** A worker agent heartbeats every 2 s with what it holds and gets back what to run. A node silent for `NODE_TIMEOUT` is lost and its replicas start elsewhere.
- **Scale to zero.** A model with `min_replicas: 0` has no replicas after `idle_timeout_seconds` without requests. The next request waits while one starts. `buffer_replicas` keeps extra warm ones while it is busy.
- **Overload.** The router sends each request to the replica with the fewest in flight, never more than the model's `max_concurrency`. The rest wait in order; a request that would wait past `ROUTER_QUEUE_TIMEOUT` is turned away at once with 503 and `Retry-After`. Shed jobs go back to the queue without using an attempt.
- **Circuit breaker.** A replica that fails `ROUTER_BREAKER_FAILURES` times in a row gets nothing for a cooldown, then one probe request; the cooldown doubles each time the probe fails.
- **Router** retries on another replica until one starts answering, never after. A stream that breaks ends with an error event and no `[DONE]`; a client that leaves cancels its generation.
- **Idempotent submits** with an `Idempotency-Key` header.

## Layout

```
cmd/server        main: load config, build app, run
cmd/migrate       applies migrations; the server never migrates on startup
cmd/workeragent   runs next to a model server and registers it
cmd/simengine     a simulated batching LLM server, for overload tests without a GPU
internal/app          wires everything per role
internal/handler      HTTP in/out; errors map to status codes in response.go
internal/service      validation and business rules
internal/repository   SQL only (job.go is the queue)
internal/worker       Worker interface, runner, job pool, backoff
internal/reconciler   health, scaling and placement each tick; lease reaper
internal/placement    which node takes a replica; how many a model needs
internal/agent        worker agent: heartbeats, loads and unloads models
internal/bench        load generator, statistics, HTML report (cmd/bench runs it)
internal/metrics      Prometheus metrics
internal/inference    engines for queued jobs (fake, OpenAI-compatible)
internal/router       picks a replica, queues and sheds, circuit breakers, retries, reads its token stream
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
cp .env.agent.example .env.agent   # same AGENT_TOKEN as .env.local
make agent       # registers your Ollama as a node
```

`hf_repo` is the name the model server knows the model by. `max_concurrency` is how many requests one replica serves at once: set it to the engine's batch limit (`OLLAMA_NUM_PARALLEL`, vLLM's `max_num_seqs`). Or everything in containers with the fake backend, so no chat endpoint: `make stack`.

```bash
curl -X POST localhost:8080/api/v1/models \
  -d '{"name":"gemma","image":"ollama","hf_repo":"gemma:2b","min_replicas":0,"max_replicas":1,"max_concurrency":4}'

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
| PATCH | `/api/v1/models/{name}` | change `min_replicas`, `max_replicas`, `buffer_replicas`, `idle_timeout_seconds`, `max_concurrency` |
| GET | `/api/v1/models/{name}/replicas` | replicas and their status |
| POST | `/api/v1/models/{name}/jobs` | submit `{prompt, max_tokens}`; 202 new, 200 idempotent repeat |
| POST | `/v1/chat/completions` | OpenAI chat API, streaming or not; `router` role |
| GET | `/api/v1/jobs/{id}` | job status and result |
| GET | `/api/v1/jobs?status=&limit=` | newest jobs first |
| POST | `/api/v1/nodes/heartbeat` | worker agents only; needs `Authorization: Bearer $AGENT_TOKEN` |
| GET | `/api/v1/nodes` | nodes, their slots and status |

Every response carries `X-Request-ID`; error bodies include it too, and it is on every log line for that request.

## Tests

```bash
make test               # unit tests
make test-integration   # plus queue, reconciler and migration tests against Postgres (separate gpu_test database)
make lint
```

Router tests cover least outstanding against round robin, queue order, all three reasons to shed, waiting through a cold start, and the breaker opening, probing and closing. The integration tests check that 16 concurrent workers claiming 300 jobs never get the same job twice, idempotent submits, retry and failure accounting, ownership fencing, and lease expiry recovery. Reconciler tests run whole ticks with simulated nodes: placement, node loss, start timeouts, scale to zero, the warm buffer and draining.

## Benchmark

```bash
make bench ARGS="run -model gemma -concurrency 1,4,8 -rates 0.5,1 -prompts 64,512 -out results/a.json"
make bench ARGS="report -out results/report.html results/a.json"
make monitor    # live dashboard on localhost:3001 (downloads Prometheus and Grafana)
```

Use at least 100 requests per point, or p99 is only the slowest request. Keep a laptop's lid open.

## Config

All config comes from the environment; `.env.local` is loaded if present and real env vars win. See [.env.example](.env.example) for every setting. In production run separate deployments of the same image with `APP_ROLES=api`, `APP_ROLES=worker` and `APP_ROLES=reconciler`. Agents read `.env.agent` (see [.env.agent.example](.env.agent.example)).
