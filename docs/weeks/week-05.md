# Week 5: overload (planned 23–29 Nov, built 3 Dec 2026)

## Build

| Plan item | Where | State |
|---|---|---|
| Least outstanding requests routing | `internal/router/balance.go` (`pick`) | done |
| Admission control | per model `max_concurrency`, router queue | done |
| Load shedding | queue full, predicted wait, queue timeout → 503 + `Retry-After` | done |
| Circuit breaking | per replica breaker in the router | done |
| Push past the knee, watch p99 break | simulated replicas, Ollama, vLLM on a Modal A10 | done |

How it fits together:

- **Every request needs a slot.** A model's `max_concurrency` is how many requests one replica serves at once, the engine's own batch limit (`max_num_seqs` in vLLM, `OLLAMA_NUM_PARALLEL` in Ollama). The router counts requests in flight on each replica, from the moment it sends one until the stream ends, and never sends more than that.
- **Least outstanding.** Among replicas with a free slot, the one with the fewest in flight wins; ties take turns. Round robin is kept behind `ROUTER_POLICY=round_robin` to measure against.
- **A queue in front of the replicas.** With no free slot, a request waits in line (first come, first served). A freed slot wakes the request at the head at once; the head also looks every 250 ms, for new replicas and for breakers ready to be probed.
- **Shedding: say no early.** A request is turned away with 503 and `Retry-After: 1`:
  - at arrival, when `ROUTER_MAX_QUEUE` requests are already waiting;
  - at arrival, when it would wait longer than `ROUTER_QUEUE_TIMEOUT` anyway. The router keeps an average of how long a request holds a slot; by Little's law the request at position *n* waits about *n* × hold ÷ slots;
  - after waiting `ROUTER_QUEUE_TIMEOUT`, if the guess was wrong.
  
  It is 503, not 429: the service is full, the client did nothing wrong. 429 is kept for per client limits (Week 7).
- **Cold starts are not shed.** While a model has no ready replica there is nothing to shed to, so requests wait for it, bounded by `UPSTREAM_START_TIMEOUT` as before. They still count against the queue limit, which closes the Week 4 gap where any number of requests could wait on a cold start.
- **Jobs are the cheapest to shed.** Nobody is watching a queued job, so when one is shed the worker puts it back in the queue for later, without using up an attempt.
- **Circuit breaker per replica.** `ROUTER_BREAKER_FAILURES` failures in a row (refused connection, 5xx, a stream cut or gone silent) open it: the replica gets nothing for `ROUTER_BREAKER_COOLDOWN`. Then one request goes through as a probe. If the replica answers, the breaker closes; if not, it stays open twice as long, up to a minute. Busy (429), a bad request (400) and a client hanging up are not the replica's fault and don't count.
- **New metrics.** `gpu_router_queue_depth`, `gpu_router_queue_wait_seconds`, `gpu_router_shed_total{reason}`, `gpu_router_breaker_transitions_total`, and a `shed` outcome on `gpu_chat_requests_total`. Two new dashboard panels, "Admission" and "Queue wait and breakers", show them.

`cmd/simengine` is new: a stand-in for one LLM replica. It batches up to `-max-seqs` requests, makes each decode step slower the fuller the batch is, and draws answer lengths so that most are short and one in ten is about ten times longer. It is there to measure policies without a GPU; its numbers say nothing about real hardware.

## Results 1: simulated replicas, pushed past the knee

Two `simengine` replicas (8 at once each; a decode step is 15 ms plus 2 ms for each other request in the batch; answers 60 tokens on average, one in ten about 600). Open loop, Poisson arrivals, 150 requests per rate, 64 token prompts. All four setups got the **same work**: the same arrival times and the same answer length for request *n* (`simengine -seed`), so a difference at one rate is the router, not luck. Between rates the work differs, which is why the curves are not smooth. Capacity is roughly 4.5–5 requests/s.

p99 time to first token, ms:

| Rate | Round robin | Least outstanding | + admission, 5 s queue | + admission, 1 s queue |
|---|---|---|---|---|
| 2/s | 21 | 19 | 21 | 19 |
| 3/s | **432** | 22 | 34 | 69 |
| 4/s | **6,628** | 3,897 | 3,706 | **970**, 12 of 150 shed |
| 5/s | **1,245** | 393 | 407 | 292 |
| 6/s | 3,130 | 2,787 | 2,456 | **964**, 11 of 150 shed |

Median TTFT was 17–19 ms everywhere: the typical request never notices. All the difference is in the tail.

Goodput (requests per second that met TTFT ≤ 1 s and TPOT ≤ 50 ms) at 4/s: round robin 2.53, least outstanding 2.54, admission 1 s 2.80. At 6/s: 3.63, 4.09, 4.21.

What it shows:

1. **Round robin is wrong for LLM traffic, even below capacity.** At 3/s, about 60–65% of capacity, its p99 was 20 times worse. Turns ignore that one replica may hold three 600 token answers while the other is idle, and a request sent behind them waits for all three. Least outstanding sees the in-flight counts and goes around them. At no rate was round robin better.
2. **Admission with a long queue timeout changes little.** With `max_concurrency` equal to the engine's batch, requests wait in the router instead of inside the engine. In theory that helps, because a request waiting in the router takes whichever replica frees first instead of being committed to one; here the difference (p99 3.7 s against 3.9 s at 4/s) is too small to tell from noise. Nothing was shed: no wait passed 5 s.
3. **The queue timeout is the tail.** With 1 s, p99 TTFT stayed under a second at every rate, for 7–8% shed at 4 and 6/s. Users told "busy, retry in 1 s" at once, instead of a 4–7 s wait. Goodput went up: the requests that were kept met the SLO.

So the knob that sets p99 under overload is `ROUTER_QUEUE_TIMEOUT`, and it should sit near the TTFT target. Results 3 checks this on a GPU.

Reports: `make build && ./bin/bench report …` over `results/week5/*.json` (kept out of git), `routing.html` and `admission.html`.

## Results 2: two Ollama servers, gemma:2b

Two `ollama serve` (ports 11435, 11436, `OLLAMA_NUM_PARALLEL=1`), `max_concurrency` 1, queue timeout 3 s, breaker cooldown 3 s.

| What I did | What happened |
|---|---|
| 12 requests at once, router just started | 2 served (3.6 s each). 10 waited 3 s, then 503 `queue_timeout`: no request had finished yet, so there was no basis to predict |
| Same burst again | 2 served. **9 got 503 `predicted_wait` in 30 ms.** 1 was let in to wait (predicted 1.8 s), but both slots freed together at 3.5 s, so it was shed at 3 s |
| Killed one Ollama, then 20 requests one after another | **All 20 succeeded.** The first 3 tried the dead replica and retried at once (~0.1 s each). **Breaker opened 0.77 s after the kill**; no request went there after. The agent's health check reported it failed 1.2 s later |
| Started that Ollama again | New replica ready in 4 s; two requests at once went one to each node |

## Results 3: vLLM on one Modal A10 (3 Dec, evening)

Qwen2.5-7B-Instruct in bf16, vLLM 0.21, `max_num_seqs` 64, `max_model_len` 4096, one A10 on Modal (us-east). The control plane, router and bench ran on the laptop in India, so **every request carries about 0.3–0.4 s of network**: 270 ms round trip, and a single request's TTFT was ~400 ms with nothing else running. All runs: 256 token prompts, exactly 128 output tokens (`-ignore-eos`), 128 requests per point. SLO for goodput: TTFT ≤ 1 s, TPOT ≤ 50 ms.

**Capacity** (closed loop, router limit 1024, so vLLM alone decides):

| Clients | TTFT p50 / p99, ms | TPOT p50, ms | Output tok/s |
|---|---|---|---|
| 4 | 568 / 608 | 32.9 | 108 |
| 16 | 982 / 1,303 | 36.2 | 367 |
| 32 | 1,506 / 2,325 | 38.9 | 624 |
| 64 | 2,475 / 4,286 | 50.5 | 905 |
| 96 | 2,964 / **11,039** | 60.1 | 927 |

Throughput stops growing at 64, vLLM's batch limit: past it requests wait inside vLLM, where the router can't see them (p99 11 s at 96). TPOT grows with the batch: 33 ms alone, 50 ms at 64, the SLO's edge. The KV cache holds 79,680 tokens, so 64 requests of 384 tokens fit easily; long contexts would not (19 of 4,096 tokens).

**Admission** (open loop, Poisson):

| Rate | 64, 5 s queue: TTFT p99 / TPOT / goodput | 32, 1 s queue: TTFT p99 / TPOT / goodput / shed |
|---|---|---|
| 3/s | 655 ms / 42.1 / 2.97 | 672 ms / 42.1 / 2.97 / 0 |
| 5/s | 747 ms / 50.3 / 1.89 | 1,395 ms / 46.1 / **3.27** / 18 of 128 |
| 7/s | 2,507 ms / 61.4 / 0.48 | 1,587 ms / 46.4 / **3.31** / 38 |
| 9/s | 4,313 ms / 63.6 / **0** | 1,547 ms / 45.1 / **3.01** / 62 |

Sheds: 73 `predicted_wait`, 45 `queue_timeout`. With a limit of 64 nothing was ever shed: vLLM took every request, the batch grew, and TPOT went over 50 ms for everyone. At 9/s not one request met the SLO.

What it shows:

1. **On a GPU, `max_concurrency` is a latency knob, not only a safety limit.** The batch size sets TPOT. Capping it at 32, half of what vLLM allows, kept TPOT at 45–46 ms at every rate; the requests shed are the price. Goodput at 7/s went from 0.48 to 3.31 requests/s.
2. **Below capacity it costs nothing.** At 3/s the two setups are the same to the millisecond.
3. **The 1 s queue timeout plus the network is the TTFT tail:** p99 1.4–1.6 s, over the 1 s SLO. From India the timeout would have to be ~0.5 s to meet it; next to the GPU, 1 s would.
4. **Shedding near capacity is blunt.** At 5/s, 14% were turned away while the 64 setup still served everyone, if slowly. Which is right depends on the SLO; this one says 32.

So for this model on an A10: `max_concurrency` 32 and `ROUTER_QUEUE_TIMEOUT` 1 s. Reports: `results/week5/gpu/capacity.html`, `admission.html` (kept out of git).

Cold start, the first ever (weights not cached): 210 s from the first request to ready. Weights download 53 s, `torch.compile` 20 s, and 82 s with nothing in vLLM's logs between the warm-up run and CUDA graph capture. Week 6 takes it apart.

## Tests

- Router, with stub replicas: least outstanding avoids a busy replica and round robin doesn't; requests queue in order and start as soon as a slot frees (both policies); shed when the queue is full, at once when the wait would be too long, and after the queue timeout; a cold start is not shed; a client that leaves gives up its place; the breaker opens after failures in a row, lets one probe through, doubles its cooldown when the probe fails, closes when it succeeds, ignores 429, 400 and clients leaving, opens on cut streams; retries back off once every replica failed; every way a request ends gives its slot back.
- Breaker state machine on its own, including the 1 minute cap.
- A shed job goes back to the queue without using an attempt; `Release` with a delay, against Postgres.
- `max_concurrency`: defaults, bounds, stored and updated, existing models get 8 from the migration.
- A shed chat request is 503 with `Retry-After: 1` and type `overloaded_error`.
- **30 planted bugs, all caught.** The first try left 6 alive; the gaps were real:
  - The breaker judged a probe when its stream ended, so one long probe kept every request off a healthy replica. Now a probe counts once the replica answers.
  - That fix then reset the failure count on every answer, so a replica that accepts requests and cuts every stream never opened its breaker. Now only a probe counts early.
  - No test covered round robin's slot limit, a refused connection's slot, a single failing replica retried without backoff, or the service's default for `max_concurrency`. Each has one now.

## Limits

- **One GPU, far away.** The vLLM numbers come from one A10 seen from India, so 0.3–0.4 s of every TTFT is network; one replica means routing policy didn't matter there.
- **Each router instance counts only its own requests.** With several instances, each believes it alone uses a replica: two instances with `max_concurrency` 8 can send 16. Sharing counts (Redis) or giving each instance a share is for when there is more than one.
- **One sample per point.** 150 requests is enough for a rough p99, not a precise one. The gap between round robin and least outstanding is large enough to trust; the 3.7 s vs 3.9 s gap is not.
- **The wait prediction assumes slots free one at a time.** When they free together it guesses short, and the request is shed at the timeout instead of at once.
- **The prediction knows nothing about the request.** A 2,000 token answer counts the same as a 20 token one; output length can't be known in advance, but `max_tokens` and prompt length could weigh it.
- **A replica that hangs without answering** (accepts the connection, sends nothing) holds the request until `UPSTREAM_START_TIMEOUT`; there is no per-attempt timeout or hedged request yet (Week 7).
- **No priority.** Interactive requests and jobs share one queue; jobs are only cheaper to shed.

## Check questions: yours

- [ ] Little's law: with 2 replicas of 8 slots and requests that take 3 s, what is the most requests per second you can serve, and how many are in the system at that rate?
- [ ] At 85% utilization, what happens to p99 and why? Use the 4/s column above.
- [ ] Which request is cheapest to shed, and how does the router know in time? What does it get wrong?
- [ ] Read Dean and Barroso, *The Tail at Scale*. Which of its techniques does this router use, and which would help next?
- [ ] Why did round robin hurt at 3/s, when both replicas had spare capacity on average?
