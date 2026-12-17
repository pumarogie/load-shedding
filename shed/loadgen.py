"""Open-loop load generator.

Open loop = arrivals follow a Poisson process at the target rate *regardless of how the server
is doing*, like real users. A closed loop (N clients, each waiting for its response before
sending the next) slows down exactly when the server does, hides the overload and
under-reports tail latency: coordinated omission.
"""

import asyncio
import random
import statistics
from dataclasses import dataclass, field

import aiohttp


@dataclass
class Tally:
    ok: int = 0
    shed: int = 0
    timeout: int = 0
    error: int = 0
    attempts: int = 0
    crit_sent: int = 0
    crit_ok: int = 0
    lat: list[float] = field(default_factory=list)


class RetryBudget:
    """gRPC-style retry throttling: each success earns `ratio` tokens, each retry costs one.
    Retries can add at most ~ratio of the successful load, so they can't amplify an outage."""

    def __init__(self, ratio=0.1, cap=10.0):
        self.ratio, self.cap, self.tokens = ratio, cap, cap

    def success(self):
        self.tokens = min(self.cap, self.tokens + self.ratio)

    def take(self) -> bool:
        if self.tokens >= 1:
            self.tokens -= 1
            return True
        return False


async def one(session, url, t: Tally, critical: bool, deadline: float, retry: str, budget: RetryBudget):
    loop = asyncio.get_running_loop()
    t0 = loop.time()
    end = t0 + deadline
    headers = {"X-Priority": "critical" if critical else "sheddable"}
    for attempt in range(1, 4):
        left = end - loop.time()
        if left <= 0:
            t.timeout += 1
            return
        t.attempts += 1
        headers["X-Deadline-Ms"] = str(int(left * 1000))
        try:
            async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=left)) as resp:
                await resp.read()
                status = resp.status
        except asyncio.TimeoutError:
            t.timeout += 1
            return
        except aiohttp.ClientError:
            t.error += 1
            return
        if status == 200:
            t.ok += 1
            t.crit_ok += critical
            t.lat.append(loop.time() - t0)
            budget.success()
            return
        if status != 503:
            t.error += 1
            return
        if retry == "none" or attempt == 3:
            break
        if retry == "budget":
            if not budget.take():
                break
            await asyncio.sleep(random.uniform(0, 0.01 * 2**attempt))  # full-jitter backoff
        # retry == "naive": hammer again immediately
    t.shed += 1


async def run(url: str, rps: float, duration: float, deadline_ms: int = 500,
              mix: float = 0.0, retry: str = "none", seed: int = 1) -> dict:
    if not (0 < rps < float("inf") and 0 < duration < float("inf")):
        raise ValueError("rps and duration must be finite and positive")
    rnd = random.Random(seed)
    t, budget = Tally(), RetryBudget()
    loop = asyncio.get_running_loop()
    tasks = []
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0)) as session:
        start = nxt = loop.time()
        while nxt < start + duration:
            nxt += rnd.expovariate(rps)
            if nxt >= start + duration:
                break
            if (d := nxt - loop.time()) > 0:
                await asyncio.sleep(d)
            critical = rnd.random() < mix
            t.crit_sent += critical
            tasks.append(asyncio.create_task(one(session, url, t, critical, deadline_ms / 1000, retry, budget)))
        await asyncio.gather(*tasks)
    n = len(tasks)
    q = statistics.quantiles(t.lat, n=1000) if len(t.lat) >= 2 else (t.lat or [0.0]) * 999
    denominator = max(1, n)
    out = {
        "offered_rps": round(n / duration),
        "goodput_rps": round(t.ok / duration),
        "shed_pct": round(100 * t.shed / denominator, 1),
        "timeout_pct": round(100 * t.timeout / denominator, 1),
        "error_pct": round(100 * t.error / denominator, 1),
        "amplification": round(t.attempts / denominator, 2),
        "p50_ms": round(q[499] * 1000),
        "p99_ms": round(q[989] * 1000),
        "p999_ms": round(q[998] * 1000),
    }
    if mix:
        out["critical_ok_pct"] = round(100 * t.crit_ok / max(1, t.crit_sent), 1)
    return out
