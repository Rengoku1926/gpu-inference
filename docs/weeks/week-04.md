# Week 4: many workers (planned 16–22 Nov, built 2 Dec 2026)

## Build

| Plan item | Where | State |
|---|---|---|
| Several workers (nodes) | `cmd/workeragent`, `internal/agent` | done |
| Heartbeats | `POST /api/v1/nodes/heartbeat`, `internal/service/node.go` | done |
| Placement | `internal/placement/placement.go` | done |
| Scale to zero | `internal/placement/autoscale.go`, router records activity | done |
| Warm pool | `buffer_replicas` | done |
| Health checks | agent (model still loaded?), reconciler (node silent? start too slow?) | done |
| On a GPU | | **not done** |

How it fits together:

- **A worker agent runs next to each model server** (Ollama or vLLM). Every 2 s it sends a heartbeat: its name, its endpoint, its slots, the models it has on disk, and the state of each replica it holds. The reply is its work: which replicas to run and which to drain. Agents only make outgoing calls, so a node behind NAT works, and the control plane never needs to reach into nodes except for chat traffic.
- **The reconciler decides, agents do.** Each tick (every 2 s, leader only): mark silent nodes lost and fail their replicas; fail replicas that took longer than `REPLICA_START_TIMEOUT` to load; work out each model's desired count; add or drain the difference; place waiting replicas.
- **Desired count.** A model is active if it served a request within `idle_timeout_seconds` or has unfinished jobs. Active: `max(min, 1) + buffer`. Idle: `min`, which can be 0. Never more than `max`.
- **Placement.** A node can take a replica if it has a free slot, has the model (or serves anything, `*`), and holds no other replica of the same model (anti-affinity, so one node dying never takes out every copy). Among those, the most free slots wins.
- **Replica states.** pending (no node) → starting (placed, loading) → ready → draining → stopped, or failed. Every change is a guarded `UPDATE … WHERE status = ANY(from)`, so two writers can't both win.
- **Draining.** A replica being removed stays assigned for `REPLICA_DRAIN_GRACE`, so in-flight requests finish; then the agent unloads it and it becomes stopped.
- **Health.** The agent checks each ready model is still loaded. If not, it loads it again; after 3 failures in a row it reports the replica failed. When its model server is down it advertises no models, so nothing new is placed there.
- **Start backoff.** Replicas that keep failing to load are retried at 5 s, 10 s, 20 s … up to 5 min. Only failures to *start* count. A replica that served and then lost its node is replaced at once.
- **Auth.** Heartbeats need `Authorization: Bearer $AGENT_TOKEN`, compared in constant time. Without it, anyone could register a node and receive users' prompts.

The static provisioner from Week 1 is gone; `INFERENCE_ENDPOINTS` with it. With `INFERENCE_BACKEND=fake`, `FAKE_NODES` simulated agents run in process.

## Results: two Ollama servers on one MacBook, gemma:2b

Two `ollama serve` processes (ports 11435, 11436, `OLLAMA_KEEP_ALIVE=-1`), one agent each with 1 slot, heartbeat 1 s, `NODE_TIMEOUT=5s`, drain grace 3 s, idle timeout 20 s.

| What I did | What happened |
|---|---|
| Registered a model with min 2 | One replica per node. Each loaded in ~2 s, ready 2.2–2.5 s after creation |
| 4 chats | 2 went to each node |
| `kill -9` one agent | Its replica failed 4.8 s later. The replacement waited (the other node already had the model and no free slot). Chats kept working. Agent back: ready 1.2 s later |
| Killed one Ollama, agent still up | 4 chats right after: all 200, the router retried on the other node. Agent reported the replica failed 2.9 s later (3 checks). Ollama back: ready 2.0 s later |
| Set min 0 | Both models unloaded 4.3 s later (one tick plus 3 s grace). `ollama ps` empty on both |
| One request to the scaled-to-zero model | **Cold TTFT 1.86 s** (1.85 s on a second try). Warm TTFT 0.08 s |
| buffer 1, one request | 2 replicas came up, back to 0 about 20 s after the request |
| `SIGTERM` an agent | Its replica failed 0.02 s later, replacement on the other node ready in 1.7 s |
| Stopped the control plane for 10 s, started it | Replica kept serving, first chat after 0.09 s TTFT |

The cold TTFT of 1.86 s: the replica was ready 1.09 s after creation, of which 0.54 s was loading the model. The rest is waiting for the next tick and for the router to notice. On a laptop a 1.7 GB model loads from the page cache; a 7B model onto a GPU will be far slower, and that is Week 6.

### Bugs the real run found

Both were missed by the tests, and both now have one.

1. **A node that shut down left its model in memory forever.** With `keep_alive -1`, nothing unloaded it after the agent left. On a GPU that is VRAM nobody can use. Now the agent unloads what it loaded after telling the control plane it is leaving.
2. **Restarting the control plane killed every healthy replica.** While it was down no heartbeat could arrive, so on start every node looked silent past the timeout. Every replica was failed, then every model reloaded. Now a newly elected leader gives nodes one `NODE_TIMEOUT` to check in before judging them. The cost: a node that really died is noticed up to one timeout later, only right after a leader change.

## Tests

- Agent (fake runtime, fake control plane): loads and reports ready, reloads an evicted model, reports failed after 3 failed checks, unloads only what it loaded, keeps models while the control plane is unreachable, leaves and unloads on shutdown. Ollama runtime against a stub server.
- Reconciler against Postgres, whole ticks with simulated heartbeats: placement (slots, models, anti-affinity), ready through a heartbeat, a node can't mark another's replica ready, lost node replaced at once, start timeout with backoff, agent-reported failure, scale to zero and wake, drain grace then stop, warm buffer following activity and jobs and capped by max, leaving, endpoint change, one leader at a time, new leader grace.
- Migration: models from before keep their replica count (`min = max = desired`, or max 1 if it was 0).
- Heartbeat auth and validation.
- 22 planted bugs, all caught. Three survived the first try: two were gaps in the tests (fixed), one was a mutation that changed nothing.

## Limits

- Everything ran on one laptop: two model servers share one GPU and one page cache. No real network, no real GPU memory pressure.
- A slot is one model, whatever its size. Placement doesn't know GPU memory.
- One shared agent token; no per-node identity. A stolen token can register a node.
- Draining is by time, not by counting in-flight requests.
- Requests waiting for a cold start are not limited; many of them hold many connections. Admission control is Week 5.
- A starting replica that loads during a control plane outage longer than `REPLICA_START_TIMEOUT` is failed when it comes back.
- With the fake backend, jobs don't make a model active: the worker answers them without a replica.

## Check questions: yours

- [ ] Read the Orca paper, then vLLM's scheduler and block manager.
- [ ] What do `max_num_seqs`, `max_num_batched_tokens` and `gpu_memory_utilization` each trade?
- [ ] Narrate one request through vLLM by name, including what happens when the KV cache fills while it is still generating.
