"""vLLM on one Modal GPU: a node for the platform, with a real GPU behind it.

    modal deploy deploy/modal/vllm_server.py

prints the URL. The server is private: every request needs a Modal proxy
token (headers Modal-Key and Modal-Secret), which the router and the agent
send from UPSTREAM_HEADERS. See deploy/modal/README.md.

Cost: one A10 at most (max_containers=1), and none after SCALEDOWN of no
requests. An agent's health checks count as requests, so a running agent
keeps the GPU up: stop the agent to let it scale to zero.

Settings are read when deploying (MODEL, SERVED_NAME, GPU, MAX_NUM_SEQS,
MAX_MODEL_LEN, SCALEDOWN_SECONDS, PROFILE_CUDA_GRAPHS, DEBUG_LOGS), e.g.

    MAX_NUM_SEQS=128 modal deploy deploy/modal/vllm_server.py
"""

import time

BOOTED = time.time()  # in a container: Python is running, so the image is pulled and mounted

import json
import os
import re
import subprocess
import threading
import urllib.request

import modal

MINUTES = 60

MODEL = os.environ.get("MODEL", "Qwen/Qwen2.5-7B-Instruct")  # no Hugging Face login needed
SERVED_NAME = os.environ.get("SERVED_NAME", "qwen2.5-7b")  # the model's hf_repo in the platform
GPU = os.environ.get("GPU", "A10")  # 24 GB: a 7B model in bf16 (15 GB) plus room for the KV cache
MAX_NUM_SEQS = int(os.environ.get("MAX_NUM_SEQS", "64"))  # requests vLLM batches at once
MAX_MODEL_LEN = int(os.environ.get("MAX_MODEL_LEN", "4096"))  # shorter context, more KV cache for batching
SCALEDOWN = int(os.environ.get("SCALEDOWN_SECONDS", str(5 * MINUTES)))
# vLLM 0.21 measures how much memory CUDA graphs will take before sizing the
# KV cache. Turning it off was tried for the 82 s gap in every start and
# changed nothing, so it stays on, as vLLM recommends. Off, 0.89 leaves the
# room that 0.90 leaves with it on.
PROFILE_CUDA_GRAPHS = os.environ.get("PROFILE_CUDA_GRAPHS", "1") == "1"
DEBUG_LOGS = os.environ.get("DEBUG_LOGS", "0") == "1"  # vLLM's debug logs: what a silent stage is doing
GPU_MEMORY = "0.90" if PROFILE_CUDA_GRAPHS else "0.89"
PORT = 8000

# The container imports this file too; env passes it the values chosen at deploy.
SETTINGS = {
    "MODEL": MODEL,
    "SERVED_NAME": SERVED_NAME,
    "GPU": GPU,
    "MAX_NUM_SEQS": str(MAX_NUM_SEQS),
    "MAX_MODEL_LEN": str(MAX_MODEL_LEN),
    "SCALEDOWN_SECONDS": str(SCALEDOWN),
    "PROFILE_CUDA_GRAPHS": "1" if PROFILE_CUDA_GRAPHS else "0",
    "VLLM_MEMORY_PROFILER_ESTIMATE_CUDAGRAPHS": "1" if PROFILE_CUDA_GRAPHS else "0",
    "DEBUG_LOGS": "1" if DEBUG_LOGS else "0",
    "VLLM_LOGGING_LEVEL": "DEBUG" if DEBUG_LOGS else "INFO",
}

image = (
    modal.Image.from_registry("nvidia/cuda:12.9.0-devel-ubuntu22.04", add_python="3.12")
    .entrypoint([])
    .uv_pip_install("vllm==0.21.0", "transformers==5.8.1")
    .env({
        "HF_XET_HIGH_PERFORMANCE": "1",
        "VLLM_LOG_STATS_INTERVAL": "1",
        # Kernels compiled on first use (Triton, FlashInfer's nvcc builds)
        # go to the vLLM cache volume, so only the first container builds them.
        "TRITON_CACHE_DIR": "/root/.cache/vllm/triton",
        "FLASHINFER_WORKSPACE_BASE": "/root/.cache/vllm/flashinfer",
    })
)

# Weights and compile caches survive between containers, so only the first
# cold start downloads the model. Storage is billed even past the spend limit:
# `modal volume delete gpu-inference-hf-cache` when done.
hf_cache = modal.Volume.from_name("gpu-inference-hf-cache", create_if_missing=True)
vllm_cache = modal.Volume.from_name("gpu-inference-vllm-cache", create_if_missing=True)

# Each container writes its cold start timeline here, keyed by container ID;
# deploy/modal/coldstart.py reads it.
timelines = modal.Dict.from_name("gpu-inference-coldstart", create_if_missing=True)

# vLLM log lines that mark the end of a stage, and numbers worth keeping.
MARKS = {
    "api_args": re.compile(r"non-default args"),
    "engine_init": re.compile(r"Initializing a V1 LLM engine"),
    "load_start": re.compile(r"Starting to load model"),
    "model_loaded": re.compile(r"Model loading took"),
    "compiled": re.compile(r"torch\.compile took"),
    "warmup": re.compile(r"Initial profiling/warmup run took"),
    "graphs_profiled": re.compile(r"Profiling CUDA graph memory"),
    "kv_cache": re.compile(r"GPU KV cache size"),
    "graphs": re.compile(r"Graph capturing finished"),
    "engine_ready": re.compile(r"init engine .* took"),
    "api_up": re.compile(r"Starting vLLM server|Application startup complete"),
}
NUMBERS = {
    "download_s": re.compile(r"Time spent downloading weights .*?: ([\d.]+) seconds"),
    "weights_read_s": re.compile(r"Loading weights took ([\d.]+) seconds"),
    "compile_s": re.compile(r"torch\.compile took ([\d.]+) s"),
    "kv_cache_tokens": re.compile(r"GPU KV cache size: ([\d,]+) tokens"),
}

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
        self.id = os.environ.get("MODAL_TASK_ID") or f"unknown-{BOOTED}"
        self.timeline = {"booted": BOOTED, "enter": time.time(), "gpu": GPU, "model": MODEL,
                         "profile_cuda_graphs": PROFILE_CUDA_GRAPHS, "jit_caches_on_volume": True, "numbers": {}}
        self.save()  # so a container that is still starting counts as running
        cmd = [
            "vllm", "serve", MODEL,
            "--served-model-name", SERVED_NAME,
            "--host", "0.0.0.0",
            "--port", str(PORT),
            "--max-num-seqs", str(MAX_NUM_SEQS),
            "--max-model-len", str(MAX_MODEL_LEN),
            "--gpu-memory-utilization", GPU_MEMORY,
            "--uvicorn-log-level", "warning",
        ]
        print("starting:", " ".join(cmd), flush=True)
        self.timeline["spawn"] = time.time()
        self.proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        threading.Thread(target=self.watch_logs, daemon=True).start()
        threading.Thread(target=self.wait_ready, daemon=True).start()

    def watch_logs(self):
        """Pass vLLM's output through, noting when each stage ends."""
        for line in self.proc.stdout:
            print(line, end="", flush=True)
            now = time.time()
            for name, pattern in MARKS.items():
                if name not in self.timeline and pattern.search(line):
                    self.timeline[name] = now
            for name, pattern in NUMBERS.items():
                if name not in self.timeline["numbers"] and (m := pattern.search(line)):
                    self.timeline["numbers"][name] = float(m.group(1).replace(",", ""))

    def wait_ready(self):
        """Ready is when vLLM answers /health; then save the timeline."""
        while self.proc.poll() is None:
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{PORT}/health", timeout=2) as r:
                    if r.status == 200:
                        break
            except OSError:
                pass
            time.sleep(0.25)
        else:
            self.timeline["died"] = time.time()
        self.timeline["ready"] = time.time()
        self.save()
        t = self.timeline
        print("cold start:", json.dumps({k: round(v - t["booted"], 1) for k, v in t.items() if isinstance(v, float)}), flush=True)

    def save(self):
        try:
            timelines[self.id] = self.timeline
        except Exception as e:  # never let bookkeeping take the server down
            print("could not save the cold start timeline:", e, flush=True)

    @modal.exit()
    def stop(self):
        self.timeline["exit"] = time.time()
        self.save()
        self.proc.terminate()
        self.proc.wait(timeout=30)
