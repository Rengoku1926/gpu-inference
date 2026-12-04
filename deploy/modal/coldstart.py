"""Measure cold starts end to end: one request to the platform while the model
has no replica and Modal has no container, then where every second went.

    python deploy/modal/coldstart.py --url http://localhost:8080 --model qwen --runs 3 --out cold.json

Needs the platform running with a Modal node (AGENT_MODELS set, see README)
and the model at min_replicas 0. Between runs it waits until the platform
has scaled the model to zero and Modal has stopped the container, so set a
short idle_timeout_seconds on the model and deploy with a short
SCALEDOWN_SECONDS, or each run waits ten minutes.

Times come from three clocks: this machine (the request), the control plane
(replica rows) and the Modal container (vLLM's stages). All are NTP synced;
expect errors of tens of milliseconds where two meet.
"""

import argparse
import json
import re
import sys
import time
import urllib.request
from datetime import datetime

import modal

timelines = modal.Dict.from_name("gpu-inference-coldstart", create_if_missing=True)


def get(url):
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.load(r)


def ts(s):
    """Go's RFC 3339 time; Python 3.10 wants exactly 6 fraction digits."""
    if not s:
        return None
    s = re.sub(r"\.(\d+)", lambda m: "." + (m.group(1) + "000000")[:6], s.replace("Z", "+00:00"))
    return datetime.fromisoformat(s).timestamp()


def containers():
    return {k: v for k, v in timelines.items()}


def wait_cold(url, model, deadline):
    """Until the model has no active replica and no container is running."""
    while time.time() < deadline:
        reps = get(f"{url}/api/v1/models/{model}/replicas")
        active = [r for r in reps if r["status"] in ("pending", "starting", "ready", "draining")]
        # A container killed without its exit hook never says so; after two
        # hours it is gone anyway (max_containers=1, short scaledown).
        running = [k for k, t in containers().items()
                   if "exit" not in t and "died" not in t and t["booted"] > time.time() - 7200]
        if not active and not running:
            return
        print(f"  waiting to be cold: {len(active)} replica(s), {len(running)} container(s)", flush=True)
        time.sleep(15)
    sys.exit("still warm at the deadline; is something sending requests, or the agent polling the server?")


def request(url, model):
    """Stream one chat request; return (sent, first token, done)."""
    body = json.dumps({
        "model": model, "stream": True, "max_tokens": 16,
        "messages": [{"role": "user", "content": "Say hello."}],
    }).encode()
    req = urllib.request.Request(f"{url}/v1/chat/completions", data=body, headers={"Content-Type": "application/json"})
    sent = time.time()
    first = None
    with urllib.request.urlopen(req, timeout=900) as r:
        for line in r:
            if first is None and line.startswith(b"data: {") and b'"content"' in line:
                first = time.time()
    return sent, first, time.time()


def measure(url, model):
    sent, first, done = request(url, model)
    print(f"  first token after {first - sent:.1f}s", flush=True)

    reps = [r for r in get(f"{url}/api/v1/models/{model}/replicas") if ts(r["created_at"]) >= sent - 1]
    if not reps:
        sys.exit("no new replica: the model was already running")
    rep = min(reps, key=lambda r: ts(r["created_at"]))

    for _ in range(20):  # the container saves its timeline once vLLM answers /health
        new = [t for t in containers().values() if t["booted"] >= sent - 5 and "ready" in t]
        if new:
            break
        time.sleep(1)
    else:
        sys.exit("no new container timeline: was a container already running?")
    c = min(new, key=lambda t: t["booted"])

    t = {
        "sent": sent,
        "replica_created": ts(rep["created_at"]),
        "replica_assigned": ts(rep.get("assigned_at")),
        **{k: v for k, v in c.items() if isinstance(v, float)},
        "replica_ready": ts(rep.get("ready_at")),
        "first_token": first,
        "done": done,
    }
    t = {k: v for k, v in t.items() if v is not None}
    return {"timeline": t, "numbers": c["numbers"], "gpu": c["gpu"], "model": c["model"]}


# (name, from, to, what happens). Consecutive, so they add up to the total.
STAGES = [
    ("platform schedules", "sent", "replica_assigned", "request seen, model scaled up, replica placed on the Modal node"),
    ("GPU, image, boot", "replica_assigned", "booted", "agent asks, Modal finds a GPU, pulls and starts the image, Python starts"),
    ("Python and CUDA", "booted", "load_start", "vLLM imports, engine process, CUDA context, NCCL"),
    ("load weights", "load_start", "model_loaded", "download if not cached, read from the volume, copy to the GPU"),
    ("compile", "model_loaded", "compiled", "torch.compile, or read its cache"),
    ("warm up, profile", "compiled", "graphs_profiled", "dummy run, CUDA graph memory profiling"),
    ("KV cache, CUDA graphs", "graphs_profiled", "engine_ready", "allocate the KV cache, capture CUDA graphs"),
    ("API server", "engine_ready", "ready", "tokenizer, chat template, HTTP server"),
    ("platform notices", "ready", "replica_ready", "agent's next try succeeds, heartbeat marks the replica ready"),
    ("first token", "replica_ready", "first_token", "router sees the replica, sends the request, prefill"),
]


def report(run):
    t = run["timeline"]
    total = t["first_token"] - t["sent"]
    print(f"\n  {'stage':<24}{'seconds':>8}{'share':>7}   what")
    for name, a, b, what in STAGES:
        if a in t and b in t:
            d = t[b] - t[a]
            print(f"  {name:<24}{d:>8.1f}{d / total:>7.0%}   {what}")
        else:
            print(f"  {name:<24}{'?':>8}{'':>7}   missing {a if a not in t else b}")
    print(f"  {'total':<24}{total:>8.1f}")
    n = run["numbers"]
    print("  vLLM says: " + ", ".join(f"{k} {v:g}" for k, v in n.items()))


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--url", default="http://localhost:8080")
    p.add_argument("--model", required=True, help="model name in the platform")
    p.add_argument("--runs", type=int, default=1)
    p.add_argument("--label", default="", help="what this run is, e.g. the change being measured")
    p.add_argument("--out", required=True)
    p.add_argument("--max-wait", type=int, default=1200, help="seconds to wait for the model to go cold")
    args = p.parse_args()

    runs = []
    for i in range(args.runs):
        print(f"run {i + 1} of {args.runs}", flush=True)
        wait_cold(args.url, args.model, time.time() + args.max_wait)
        run = measure(args.url, args.model)
        report(run)
        runs.append(run)
        with open(args.out, "w") as f:
            json.dump({"label": args.label, "stages": STAGES, "runs": runs}, f, indent=1)


if __name__ == "__main__":
    main()
