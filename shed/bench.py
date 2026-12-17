"""Sweep strategies x offered load. Each point gets a fresh server subprocess (so queues and
learned limits don't leak between points, and the client doesn't share the server's loop)."""

import asyncio
import csv
import json
import socket
import subprocess
import sys
import time
import urllib.request

from . import loadgen

WORKERS, SERVICE = 8, 0.040  # capacity = 200 rps
CPU_SERVICE = 0.005  # --cpu: 1/0.005 = 200 rps, whatever the worker count


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def stats(port: int) -> dict:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/stats", timeout=5) as r:
        return json.load(r)


def run_point(strategy: str, load: float, duration: float = 4.0, cpu: bool = False,
              retry: str = "none", mix: float = 0.0, deadline_ms: int = 500,
              reject_cpu_ms: float = 0.0) -> dict:
    service = CPU_SERVICE if cpu else SERVICE
    capacity = 1 / service if cpu else WORKERS / service
    port = free_port()
    cmd = [sys.executable, "-m", "shed", "serve", "--port", str(port), "--strategy", strategy,
           "--workers", str(WORKERS), "--service-ms", str(service * 1000),
           "--reject-cpu-ms", str(reject_cpu_ms)] + (["--cpu"] if cpu else [])
    proc = subprocess.Popen(cmd)
    try:
        for _ in range(100):
            try:
                stats(port)
                break
            except OSError:
                time.sleep(0.05)
        else:
            raise TimeoutError(f"Benchmark server did not start on port {port}")
        res = asyncio.run(loadgen.run(f"http://127.0.0.1:{port}/", load * capacity, duration,
                                      deadline_ms, mix, retry))
        srv = stats(port)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    return {"strategy": strategy, "mode": "cpu" if cpu else "io", "load": load, "retry": retry,
            "mix": mix, "capacity_rps": round(capacity), **res,
            "wasted": srv["wasted"], "backlog_left": srv["queue"]}


COLS = ["mode", "strategy", "load", "retry", "offered_rps", "goodput_rps", "shed_pct",
        "timeout_pct", "p50_ms", "p99_ms", "amplification", "wasted", "backlog_left"]


def main(duration: float, loads: list[float], out: str = "results.csv") -> None:
    plan = [dict(strategy=s, load=l) for s in
            ["none", "limit", "codel", "lifo", "adaptive", "deadline", "looplag"] for l in loads]
    plan += [dict(strategy=s, load=l, cpu=True) for s in ["none", "codel", "looplag"] for l in loads]
    plan += [dict(strategy="codel", load=4, retry=r, reject_cpu_ms=1.0) for r in ["none", "naive", "budget"]]
    plan += [dict(strategy=s, load=l, mix=0.2) for s in ["codel", "priority"] for l in (2, 4)]

    rows = []
    print(" ".join(f"{c:>13}" for c in COLS + ["crit_ok%"]))
    for p in plan:
        row = run_point(duration=duration, **p)
        rows.append(row)
        print(" ".join(f"{row.get(c, ''):>13}" for c in COLS + ["critical_ok_pct"]), flush=True)
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(dict.fromkeys(k for r in rows for k in r)))
        w.writeheader()
        w.writerows(rows)
    print(f"wrote {out}")
