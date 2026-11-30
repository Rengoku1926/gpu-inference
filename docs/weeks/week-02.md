# Week 2: first tokens (planned 2–8 Nov, code built 30 Nov 2026)

## Build

| Plan item | Where | State |
|---|---|---|
| Engine for a real model server | `internal/inference/openai.go` | done, run on Ollama |
| Router in front of it | `internal/router` (the `router` role) | done |
| SSE streaming to the client | `internal/handler/chat.go`, `internal/router/stream.go` | done |
| Connecting replicas to real endpoints | `internal/provisioner/static.go` | done |
| vLLM on a rented GPU | | **not done** |

How a streamed request runs:

1. `POST /v1/chat/completions` is validated and given a token limit.
2. The router picks a `ready` replica, round robin, and opens the request. Until the replica answers, a refused connection or 429/502/503/504 is retried, on another replica if there is one.
3. Each token is flushed to the client as it arrives. The client going away cancels the generation.
4. If the replica dies or stalls after that, the client gets an error event and no `[DONE]`. It is not retried, because tokens already sent can't be taken back.

Reconciler problems that only matter with real replicas, fixed here:

- A slow start blocked requeueing of dead workers' jobs. The reaper is now its own loop.
- A crash during a start left the replica `starting` forever. It is now failed and replaced.
- A start that kept failing added a row every tick. It now backs off, up to 5 minutes.
- Replicas left by another backend counted as running. They are now dropped.

## Verified on 30 Nov (Ollama, gemma:2b, M4)

Streaming, non-streaming, a queued job, 8 concurrent streams, client disconnect, a stream longer than the server's write timeout, more replicas than endpoints, SIGTERM mid stream (the stream finished, exit 0).

With default settings this Ollama ran the 8 streams one after another: TTFT climbed from 61 ms to 5 s. That is queueing, and no measure of vLLM.

## Not done

- [ ] Run vLLM on a GPU and repeat the checks above.
- [ ] Replace the README's 2 s for 256 tokens target. It needs 128 tok/s per stream; FP16 on a 24 GB card has a ceiling near 40–66 tok/s.
- [ ] No API authentication yet; don't expose this to the internet.
- [ ] A `ready` replica that dies stays `ready` (heartbeats, Week 4).
- [ ] Jobs for a model scaled to zero use up their retries and fail (scale to zero, Week 4).
- [ ] Round robin ignores load (Week 5).

## Study and check questions: yours

- [ ] Prefill and decode, KV cache, GQA and MQA, PagedAttention paper sections 1–4, the Databricks post.
- [ ] Why is decode bound by memory bandwidth?
- [ ] Why does batching help decode and not prefill?
- [ ] KV cache size for your model at 4k context, batch 32.
