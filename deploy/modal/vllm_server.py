"""vLLM on one Modal GPU: a node for the platform, with a real GPU behind it.

    modal deploy deploy/modal/vllm_server.py

prints the URL. The server is private: every request needs a Modal proxy
token (headers Modal-Key and Modal-Secret), which the router and the agent
send from UPSTREAM_HEADERS. See deploy/modal/README.md.

Cost: one A10 at most (max_containers=1), and none after SCALEDOWN of no
requests. An agent's health checks count as requests, so a running agent
keeps the GPU up: stop the agent to let it scale to zero.

Settings are read when deploying, e.g.

    MAX_NUM_SEQS=128 modal deploy deploy/modal/vllm_server.py
"""

import os
import subprocess

import modal

MINUTES = 60

MODEL = os.environ.get("MODEL", "Qwen/Qwen2.5-7B-Instruct")  # no Hugging Face login needed
SERVED_NAME = os.environ.get("SERVED_NAME", "qwen2.5-7b")  # the model's hf_repo in the platform
GPU = os.environ.get("GPU", "A10")  # 24 GB: a 7B model in bf16 (15 GB) plus room for the KV cache
MAX_NUM_SEQS = int(os.environ.get("MAX_NUM_SEQS", "64"))  # requests vLLM batches at once
MAX_MODEL_LEN = int(os.environ.get("MAX_MODEL_LEN", "4096"))  # shorter context, more KV cache for batching
SCALEDOWN = int(os.environ.get("SCALEDOWN_SECONDS", str(5 * MINUTES)))
PORT = 8000

# The container imports this file too; env passes it the values chosen at deploy.
SETTINGS = {
    "MODEL": MODEL,
    "SERVED_NAME": SERVED_NAME,
    "GPU": GPU,
    "MAX_NUM_SEQS": str(MAX_NUM_SEQS),
    "MAX_MODEL_LEN": str(MAX_MODEL_LEN),
    "SCALEDOWN_SECONDS": str(SCALEDOWN),
}

image = (
    modal.Image.from_registry("nvidia/cuda:12.9.0-devel-ubuntu22.04", add_python="3.12")
    .entrypoint([])
    .uv_pip_install("vllm==0.21.0", "transformers==5.8.1")
    .env({"HF_XET_HIGH_PERFORMANCE": "1", "VLLM_LOG_STATS_INTERVAL": "1"})
)

# Weights and compile caches survive between containers, so only the first
# cold start downloads the model. Storage is billed even past the spend limit:
# `modal volume delete gpu-inference-hf-cache` when done.
hf_cache = modal.Volume.from_name("gpu-inference-hf-cache", create_if_missing=True)
vllm_cache = modal.Volume.from_name("gpu-inference-vllm-cache", create_if_missing=True)

app = modal.App("gpu-inference")


@app.server(
    image=image,
    gpu=GPU,
    env=SETTINGS,
    port=PORT,
    volumes={"/root/.cache/huggingface": hf_cache, "/root/.cache/vllm": vllm_cache},
    max_containers=1,  # one GPU, never more: a cost cap, and one node for the platform
    max_concurrency=1024,  # our router does admission control; Modal shouldn't second-guess it
    scaledown_window=SCALEDOWN,
    startup_timeout=20 * MINUTES,  # the first start downloads ~15 GB
)
class VLLM:
    @modal.enter()
    def start(self):
        cmd = [
            "vllm", "serve", MODEL,
            "--served-model-name", SERVED_NAME,
            "--host", "0.0.0.0",
            "--port", str(PORT),
            "--max-num-seqs", str(MAX_NUM_SEQS),
            "--max-model-len", str(MAX_MODEL_LEN),
            "--gpu-memory-utilization", "0.90",
            "--uvicorn-log-level", "warning",
        ]
        print("starting:", " ".join(cmd), flush=True)
        self.proc = subprocess.Popen(cmd)

    @modal.exit()
    def stop(self):
        self.proc.terminate()
        self.proc.wait(timeout=30)
