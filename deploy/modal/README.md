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

This builds the image and prints the server URL. **No GPU runs yet**: one starts on the first request, and stops 5 minutes after the last. The first start downloads the model (~15 GB) into a Modal volume; later starts read it from there.

Change settings by redeploying, e.g. `MAX_NUM_SEQS=128 modal deploy deploy/modal/vllm_server.py`. Settings: `MODEL`, `SERVED_NAME`, `GPU`, `MAX_NUM_SEQS`, `MAX_MODEL_LEN`, `SCALEDOWN_SECONDS`.

## Check it

```bash
export KEY=wk-... SECRET=ws-...   # the token from above
curl -H "Modal-Key: $KEY" -H "Modal-Secret: $SECRET" https://<url>/v1/models
```

While no GPU is running, Modal answers 503 until one has started; the first start takes minutes.

## As a node

In `.env.agent`: `AGENT_ENDPOINT=https://<url>`, `AGENT_RUNTIME=openai`, `AGENT_NAME=modal-a10`, `AGENT_SLOTS=1`. Register the model with `hf_repo` set to `qwen2.5-7b` (the served name) and `max_concurrency` equal to `MAX_NUM_SEQS`.

## Stop paying

- Stop the agent: its health checks every 2 s count as requests and keep the GPU up.
- `modal app stop gpu-inference` stops it at once.
- Check the Modal dashboard shows no running containers.
- Model weights stay in the volume, billed as storage even past the spend limit: `modal volume delete gpu-inference-hf-cache` when you no longer need them.
