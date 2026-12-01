# Week 3: measurement (planned 9–15 Nov, built 30 Nov–1 Dec 2026)

## Build

| Plan item | Where | State |
|---|---|---|
| Load generator, open and closed loop | `internal/bench/load.go` | done |
| Benchmark harness and sweeps | `cmd/bench`, `internal/bench` | done |
| Report | `internal/bench/report.html` | done |
| TTFT, TPOT, throughput, queue depth | `internal/metrics`, `GET /metrics` | done |
| Live dashboard | `deploy/monitoring`, `make monitor` | written, **never run** |
| KV cache occupancy | dashboard panel | needs vLLM |
| Sweep on a GPU | | **not done** |

What keeps the numbers honest:

- Latency counts from when a request was due, not when it was sent (coordinated omission).
- TPOT divides by the server's token count, not by chunks.
- Every prompt starts with a nonce, so a prefix cache can't skip prefill.
- Points run in shuffled order, with a cooldown and a fixed control check before each, so a machine that slows down shows up in the results.
- A point during which the machine slept is rejected.

## Results: Ollama, gemma:2b, M4 MacBook Air (no fan)

**Not a GPU result, and no bearing on the README target.** Through the router, 32 output tokens, 24 requests per point, so there is no p99 here. Closed loop, p50:

| Prompt | Clients | 1 slot: TTFT, TPOT, tok/s | 4 slots | 8 slots |
|---|---|---|---|---|
| ~118 tokens | 1 | 210 ms, 18 ms, 41 | 169 ms, 19 ms, 42 | 164 ms, 19 ms, 43 |
| ~118 tokens | 4 | 2,316 ms, 18 ms, 44 | 496 ms, 30 ms, 90 | 482 ms, 29 ms, 92 |
| ~118 tokens | 8 | 5,134 ms, 18 ms, 45 | 1,949 ms, 25 ms, 94 | 1,211 ms, 25 ms, 128 |
| ~566 tokens | 1 | 1,167 ms, 19 ms, 18 | 1,216 ms, 20 ms, 17 | 1,124 ms, 19 ms, 18 |
| ~566 tokens | 4 | 5,891 ms, 18 ms, 19 | 1,959 ms, 86 ms, 28 | 1,932 ms, 102 ms, 25 |
| ~566 tokens | 8 | 10,822 ms, 18 ms, 22 | 6,278 ms, 84 ms, 28 | 3,455 ms, 139 ms, 32 |

Goodput below counts requests with TTFT ≤ 1 s and TPOT ≤ 50 ms.

- **Short prompts: batching helps a lot.** At 8 clients, 8 slots gave 2.8 times the throughput of 1 slot and cut TTFT from 5.1 s to 1.2 s, for 43% more time per token.
- **Long prompts: much less.** 1.5 times the throughput, while time per token went from 18 to 139 ms. No run had meaningful goodput at the longer prompt.
- **Where is the knee?** Short prompts: near 1 client with 1 slot, near 4 with 4 slots. With 8 slots it was not reached at 8 clients. Only 1, 4 and 8 were tried.
- **Best throughput and best goodput are different points.** With 8 slots, going from 4 to 8 clients raised throughput from 92 to 128 tok/s and halved goodput, from 2.9 to 1.5 requests/s.

Our router costs about 0.3 ms per request against a stub that answers instantly. Against Ollama, in balanced order, the difference was within noise.

## Limits

- Control TTFT was 162–170 ms for most points and up to 214 ms for a few, mainly the last ones of each sweep (the longer prompt at 1 client and at 0.4/s). Read those with caution.
- The 1-slot run was done twice. The lid was closed during the first, which is discarded.
- Conclusions come from one run each, with no repeats.
- Queue, prefill and decode can't be separated from the client. vLLM reports them.

## Check questions: yours

- [ ] Point at the knee of your throughput against latency curve. Needs the GPU run.
- [ ] What is your p99 made of, split into queue time, prefill and decode? Needs the GPU run.
- [ ] Why does closed loop flatter you?
- [ ] Read vLLM's `benchmark_serving` as code.
- [ ] Post 1: the benchmark write up. Needs the GPU run.

## For the GPU run

    export BENCH_HEADERS=...   # only if calling the server directly and it needs a token
    go run ./cmd/bench run -model qwen-7b -label "max_num_seqs 32" -ignore-eos \
      -concurrency 1,2,4,8,16,32,64 -rates 1,2,4,8 -prompts 64,512,2048 \
      -requests 300 -max-tokens 256 -out results/vllm-32.json

Run it from close to the GPU: from India, network time would be part of every TTFT.
