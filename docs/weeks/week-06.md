# Week 6: cold start (planned 30 Nov – 6 Dec, built 4 Dec 2026)

## Build

| Plan item | Where | State |
|---|---|---|
| Instrument every cold start stage | `deploy/modal/vllm_server.py` (inside the container), `deploy/modal/coldstart.py` (end to end) | done |
| Cut the biggest one | kernel caches on the volume | done: **140 s → 53 s** |

What was built:

- **A timeline in every container.** `vllm_server.py` notes when Python starts in the container, then reads vLLM's output and notes when each stage ends (engine start, weights loaded, compile done, warm-up, KV cache, CUDA graphs, ready). It saves the timeline to the Modal Dict `gpu-inference-coldstart` and prints a `cold start:` line.
- **`coldstart.py` adds it all up.** It waits until the model has no replica and Modal no container, sends one request through the platform, then joins three clocks: the request (laptop), the replica's rows (control plane) and the container's timeline (Modal). Ten stages, back to back, so they sum to the time to first token.
- **The agent leaves an idle GPU alone.** It used to ask the model server for its models at every heartbeat. On Modal any request starts a GPU, so a running agent kept the GPU on, or started it from cold, with no replica there. With `AGENT_MODELS` set, it reports a fixed list and only calls the server to load a model and to check one that runs. Now the platform decides when the GPU runs: the model scales to zero, the agent stops calling, and Modal stops the container `SCALEDOWN_SECONDS` later.
- **Loading waits for a server that is starting.** Modal answers 503 until a container is up. The agent used to fail the load at once; now it asks again every 2 s, up to `AGENT_LOAD_TIMEOUT`. Real errors (400, 404, 500) still fail at once.
- **A model in use stays scaled up (bug fix).** Only a request's arrival counted as use. With an idle timeout shorter than the cold start, the platform removed the replica a request was waiting for: the first measured run did exactly that, and the request got 503 after 5 minutes. Now the router marks a model as used every second while requests wait for it or stream from it. The same bug cut long streams when the idle timeout passed mid answer.

## Results

Qwen2.5-7B-Instruct, vLLM 0.21, one A10 on Modal (us-east). Weights already in the Modal volume (the first start ever also downloaded them: 53 s more). Control plane on the laptop in India. `idle_timeout_seconds` 30, `SCALEDOWN_SECONDS` 30.

Seconds from the request to the first token, three runs each:

| Stage | What happens | Before | Profiling off | Kernel caches kept |
|---|---|---|---|---|
| platform schedules | model scaled up, replica placed on the Modal node | 0.2 / 0.9 / 0.9 | 0.6 / 0.4 / 0.1 | 0.7 / 0.3 / 0.9 |
| GPU, image, boot | agent asks, Modal finds a GPU, starts the image, Python runs | 5.6 / 5.6 / 6.3 | 4.9 / 3.4 / 5.2 | 4.4 / 4.2 / 3.1 |
| Python and CUDA | vLLM imports (twice: API server and engine), CUDA context | 24.9 / 26.3 / 27.3 | 27.9 / 25.8 / 27.6 | 28.2 / 25.3 / 26.4 |
| load weights | read 15 GB from the volume, copy to the GPU | 6.8 / 7.5 / 7.5 | 7.5 / 6.9 / 7.5 | 7.4 / 6.9 / 6.9 |
| compile | `torch.compile`, from its cache | 4.4 / 6.6 / 5.8 | 19.7 / 8.0 / 7.0 | 20.1 / 7.1 / 4.2 |
| **warm up** | **dummy run, then kernels built on first use** | **82.0 / 83.3 / 83.6** | **82.3 / 81.8 / 82.3** | **84.9 / 1.9 / 1.1** |
| KV cache, CUDA graphs | allocate the cache, capture graphs | 3.2 / 3.6 / 3.6 | 3.9 / 3.5 / 3.7 | 4.2 / 3.4 / 3.8 |
| API server | tokenizer, chat template, HTTP | 2.2 / 5.0 / 5.2 | 4.3 / 2.6 / 4.8 | 2.6 / 2.2 / 2.3 |
| platform notices | agent's next try succeeds, replica marked ready | 1.3 / 1.6 / 4.3 | 2.4 / 2.2 / 2.1 | 1.6 / 0.9 / 3.0 |
| first token | router sends the request, prefill | 1.5 / 1.7 / 1.4 | 1.7 / 1.4 / 1.6 | 1.5 / 1.3 / 0.9 |
| **total** | | **132 / 142 / 146** | **155 / 136 / 142** | **156 / 53.5 / 52.7** |

The first run of the last column filled the empty caches, so it paid the full price once.

How the biggest stage was found:

1. **The first guess was wrong.** vLLM's next log line after the silence was about CUDA graph memory profiling, new and on by default in 0.21, and its log said how to turn it off. Off, the gap stayed at 82 s. The setting did apply (the KV cache size changed), so profiling was not it. It is back on, as vLLM recommends.
2. **The log has 82 s of silence** after "warm-up run took 0.16 s". Nothing in vLLM's own output covers it.
3. **Kernels built on first use, thrown away with the container.** vLLM samples tokens with FlashInfer, which compiles its CUDA code with nvcc the first time it runs, and Triton compiles kernels the same way. Both kept their results in the home directory, which every new container starts without. Pointing `FLASHINFER_WORKSPACE_BASE` and `TRITON_CACHE_DIR` at the vLLM cache volume fixed it: the volume now holds FlashInfer's `sampling` module and 27 Triton kernels, and the gap went from 82 s to 1–2 s.

Which of the two caches holds most of the 82 s was not measured apart. FlashInfer's is the likelier one: an nvcc build of a sampling module takes about a minute, a Triton kernel about a second.

### The five numbers

The roadmap's five stages, now (median of the two warm cache runs):

| Stage | Seconds | Share | Notes |
|---|---|---|---|
| 1. Schedule a worker | 0.6 + ~3.7 | 8% | platform placement, plus Modal finding a GPU. Modal starts the image in the same 3–5 s; pulling it is not seen apart |
| 2. Pull the image | in 1 | — | Modal caches the image near its GPUs; it never showed as a stage of its own |
| 3. Initialise CUDA | 25.9 | 49% | mostly Python imports: vLLM, PyTorch and transformers load twice, in the API server and in the engine process |
| 4. Load weights | 6.9 | 13% | 15 GB from the Modal volume in 5.6 s, about 2.7 GB/s |
| 5. Warm up | 12.6 | 24% | compile from cache 5.6, warm-up 1.5, KV cache and graphs 3.6, API server 2.3 |
| our platform after ready | 3.0 | 6% | agent notices, heartbeat, router sends, prefill |
| **total** | **53** | | |

**What next, and the ceiling.** Stage 3 is now half the time. Its floor is the CUDA context and NCCL setup, about 3 s; the other ~22 s is importing Python, twice. Lazy imports would trim it; a snapshot of a started process (Modal's memory snapshots, CRIU: Week 15) skips 3, 4 and 5 together, leaving the GPU, the restore and our 3 s. Weight loading is no longer worth attacking: 7 s at 2.7 GB/s from a network volume, with a local NVMe copy saving 3–4 s at most.

## Things found on the way

- **An idle agent woke the GPU** (fixed above, `AGENT_MODELS`). Before the fix, a Modal node with no replica still cost a GPU, all the time.
- **The platform could scale down a model a request was waiting for** (fixed above).
- **The first start after every deploy compiles longer**, 20 s instead of 4–7 s, though the `torch.compile` cache is on the volume. A new deploy seems to change part of the cache key. Not chased.
- **The KV cache size moves between containers** on the same settings: 79,600 to 94,208 tokens, about 15%. The first container after a deploy got the smaller one each time. Not chased; it changes how many long requests fit at once.
- **`modal app logs` keeps only about the last 100 lines** of a container, so a debug log can't be read afterwards. The timeline in the Dict is what survives.

## Tests

- The agent loads through 502, 503 and 504 and through a refused connection, up to its load timeout, and fails at once on 400, 404 and 500.
- With a fixed model list, an agent sends nothing to an idle server over ten heartbeats, then loads and checks the model once it has a replica.
- A model counts as used while a request waits for its cold start and while it streams, and stops counting once both are done.
- 11 planted bugs, all caught (retry statuses, refused connections, the deadline error, the fixed list asking the server, the keep-alive for waiting and for streaming requests).
- `coldstart.py` itself has no tests; its report was checked on a made-up timeline, and its runs on the GPU are above.

## Limits

- **Three runs per setup, one GPU type, one region.** The 82 s → 1.5 s change is far beyond the run-to-run spread (about 5 s); smaller differences in the table are not.
- **Stage edges are vLLM log lines.** If vLLM renames them, the timeline has holes; the report shows them as `?`.
- **Three clocks.** The laptop, the control plane and the Modal container are NTP synced; stages that cross from one to another may be off by tens of milliseconds.
- **The 503 that Modal returns while starting is all the agent knows.** If the container crashes on start, the agent keeps asking until its load timeout (10 minutes), paying for each try.
- **Requests that arrive during a cold start wait up to `UPSTREAM_START_TIMEOUT`.** It must be above the cold start (5 minutes here); the 60 s in `.env.example` is not.

## Check questions: yours

- [ ] Give the five numbers that add up to the cold start above, and say which one you would attack next and the most it could save.
- [ ] Why did turning CUDA graph profiling off change nothing, though it was on the line after the silence?
- [ ] safetensors against pickle: why can safetensors be read with mmap, and what does that do with the page cache on a second start?
- [ ] What does a CUDA graph save at run time, and why must it be captured again in every new process?
- [ ] Lazy images (stargz, eStargz, SOCI): which stage would they cut here, and why did that stage barely show on Modal?
