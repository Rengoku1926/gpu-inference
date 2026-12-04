# vLLM on Modal

One A10 GPU running vLLM with Qwen2.5-7B-Instruct, as a node of the platform. It is private: every request needs a Modal proxy token.

## Once: a proxy token

```bash
modal workspace proxy-tokens create
```

It prints a token ID (`wk-…`) and a secret (`ws-…`); the secret is shown only once. Put both in `.env.local` (the router sends them) and `.env.agent` (the agent sends them). Both files are gitignored:

```
UPSTREAM_HEADERS=Modal-Key=wk-...,Modal-Secret=ws-...
```

## Deploy

```bash
modal deploy deploy/modal/vllm_server.py
```

This builds the image and prints the server URL. **No GPU runs yet**: one starts on the first request, and stops 5 minutes after the last. The first start downloads the model (~15 GB) and builds GPU kernels, keeping both in Modal volumes: about 3.5 minutes. Later starts read them back: about 50 s (Week 6).

Change settings by redeploying, e.g. `MAX_NUM_SEQS=128 modal deploy deploy/modal/vllm_server.py`. Settings: `MODEL`, `SERVED_NAME`, `GPU`, `MAX_NUM_SEQS`, `MAX_MODEL_LEN`, `SCALEDOWN_SECONDS`, `PROFILE_CUDA_GRAPHS` (on), `DEBUG_LOGS` (off; vLLM's debug output).

## Check it

```bash
export KEY=wk-... SECRET=ws-...   # the token from above
curl -H "Modal-Key: $KEY" -H "Modal-Secret: $SECRET" https://<url>/v1/models
```

While no GPU is running, Modal answers 503 until one has started; the first start takes minutes.

## As a node

In `.env.agent`: `AGENT_ENDPOINT=https://<url>`, `AGENT_RUNTIME=openai`, `AGENT_NAME=modal-a10`, `AGENT_SLOTS=1` and **`AGENT_MODELS=qwen2.5-7b`**. Register the model with `hf_repo` set to `qwen2.5-7b` (the served name) and `max_concurrency` 32 (Week 5 measured it: at 64 every token is slower than 50 ms under load).

`AGENT_MODELS` matters for cost. Without it the agent asks the server for its models at every heartbeat, and on Modal any request starts a GPU: an idle agent would keep the GPU on, or start it. With it, the agent only calls the server to load a model and to check one that is running. So the platform decides when the GPU runs: when the model scales to zero (`idle_timeout_seconds`), the agent stops calling, and Modal stops the container `SCALEDOWN_SECONDS` later.

Loading waits for Modal: it answers 503 until a container is up, and the agent asks again every 2 s, up to `AGENT_LOAD_TIMEOUT`. Requests that arrive meanwhile wait up to the control plane's `UPSTREAM_START_TIMEOUT`, so set that above a cold start (`5m`), or they fail while the GPU is still starting.

## Measure cold starts

Each container saves when every stage of its start ended, in the Modal Dict `gpu-inference-coldstart`, and prints a `cold start:` line in its logs. `coldstart.py` sends a request while everything is cold and adds up where the time went, from the request to the first token:

```bash
SCALEDOWN_SECONDS=30 modal deploy deploy/modal/vllm_server.py
curl -X PATCH localhost:8080/api/v1/models/qwen -d '{"min_replicas":0,"idle_timeout_seconds":30}'
python deploy/modal/coldstart.py --url http://localhost:8080 --model qwen --runs 3 --out cold.json
```

Between runs it waits for the model to scale to zero and the container to stop; the short timeouts make that about a minute. Each run keeps a GPU on for 3 to 4 minutes.

## Stop paying

- Without `AGENT_MODELS`, stop the agent: it calls the server every 2 s and keeps the GPU up. With it, the GPU stops once the model scales to zero.
- `modal app stop gpu-inference` stops it at once.
- Check the Modal dashboard shows no running containers.
- Model weights stay in the volume, billed as storage even past the spend limit: `modal volume delete gpu-inference-hf-cache` when you no longer need them.
