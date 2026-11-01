# Week 1 — the skeleton (26 Oct – 1 Nov 2026)

## Build: done

| Plan item | Where |
|---|---|
| Go control plane | `internal/app`, `cmd/server` |
| Postgres for state | `internal/database`, migrations `0001`, `0002` |
| Durable queue | `internal/repository/job.go` |
| Worker pool | `internal/worker/pool.go` |
| Reconciler loop | `internal/reconciler` |
| HTTP API | `internal/handler`, `internal/server/routes.go` |

Verified by hand on 1 Nov:

- 30 jobs through 8 workers, all done; concurrency never above 8.
- SIGTERM with a job mid-generation: the job finished, then the process exited.
- `kill -9` on a worker holding 3 jobs: leases expired after 3s, the reconciler requeued them, a second worker finished all three (`attempts=2`).
- Engine failing every time: retried with growing backoff, then `failed` after 3 attempts with the error kept.
- Scale 0 → 2 → 1: replicas started, then the newest one stopped.

## Check question

> A model is 14 GB in FP16, on a GPU with 2 TB/s of bandwidth. Roughly how many tokens per second at batch size one, and why is the real number lower?

At batch 1 every decode step reads all the weights once, and the arithmetic per byte is tiny, so the step is bound by memory bandwidth:

    2,000 GB/s ÷ 14 GB per token ≈ 143 tokens/s  (about 7 ms per token)

That is a ceiling. The real number is lower, typically 70–80% of it, because:

1. **Achievable bandwidth is below peak.** Real kernels reach roughly 70–90% of the datasheet figure.
2. **The KV cache is read too.** Every step also reads the cache for all previous tokens, so bytes per token grow with context length.
3. **Overheads between steps.** Kernel launches, unfused small ops (norms, activations), sampling and Python/CPU scheduling all add time that moves no weights.
4. **Batch 1 wastes the GPU.** Compute sits idle waiting on memory, which is why batching raises throughput almost for free until you hit the compute roof (the roofline).

## Still yours to do this week

These can't be done from the repo:

- [ ] Read NVIDIA's *GPU Performance Background User's Guide* (roofline) and the GPU numbers table in Part 4.
- [ ] 15 job applications.
- [ ] At work: map NodeShift's request path end to end (entry, guardrail engine, model choice, latency budget, backend timeouts). Keep it private, not in this repo.
- [ ] DSA: November topics are hash maps, arrays, two pointers, sliding window, prefix sums, stacks.

## Carried to Week 2

- Replace `inference.FakeEngine` with a vLLM client; stream tokens over SSE (needs `SERVER_WRITE_TIMEOUT=0` for those routes).
- Replace `provisioner.Fake` with real GPU rentals (Vast.ai 3090).
- Replicas don't heartbeat yet; health checks and warm pools are Week 4.
