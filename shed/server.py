"""A fixed-capacity server with pluggable load-shedding strategies.

Capacity model: `workers` slots. A request holds a slot for `service` seconds.
  - default mode: the slot is held across an `await asyncio.sleep` (a downstream DB/RPC call).
    Capacity = workers / service.
  - --cpu mode: the slot is held while burning CPU *on the event loop*. Because of the GIL /
    single loop, capacity = 1 / service no matter how many workers. The real queue then lives
    in the loop's ready queue and the kernel accept backlog, where the strategy cannot see it.

Requests that can't get a slot wait in `Strategy.q`. A strategy decides three things:
  admit(r)  - may this request even enter? (rejection at the door is the cheapest shed)
  pick()    - which waiter gets the next free slot? may drop stale waiters on the way.
  on_done() - feedback after completion (for adaptive limits).
"""

import asyncio
import math
import time
from collections import deque
from dataclasses import dataclass

from aiohttp import web


class Shed(Exception):
    pass


@dataclass(eq=False)
class Req:
    t_arrive: float
    deadline: float  # absolute monotonic time after which the client no longer cares
    critical: bool
    started: float = 0.0
    fut: asyncio.Future | None = None


class Strategy:
    """`none`: admit everything, unbounded FIFO. The baseline that collapses."""

    def __init__(self, workers: int, service: float):
        self.workers = workers
        self.service = service
        self.free = workers
        self.q: deque[Req] = deque()
        self.shed = 0

    def admit(self, r: Req, now: float) -> bool:
        return True

    def pick(self, now: float) -> Req | None:
        return self.q.popleft() if self.q else None

    def on_done(self, r: Req, now: float) -> None:
        pass

    def drop(self, r: Req) -> None:
        self.shed += 1
        r.fut.set_exception(Shed())

    async def acquire(self, r: Req) -> None:
        if not self.admit(r, time.monotonic()):
            self.shed += 1
            raise Shed
        if self.free and not self.q:
            self.free -= 1
            return
        r.fut = asyncio.get_running_loop().create_future()
        self.q.append(r)
        await r.fut  # resolved by release() handing us its slot, or by drop()

    def release(self) -> None:
        nxt = self.pick(time.monotonic())
        if nxt:
            nxt.fut.set_result(None)  # slot handed over directly; `free` unchanged
        else:
            self.free += 1


class Limit(Strategy):
    """`limit`: static bounded queue. Overflow is rejected at the door.
    Worst-case wait = max_queue / workers * service, known up front."""

    def __init__(self, workers, service, max_queue: int | None = None):
        super().__init__(workers, service)
        self.max_queue = max_queue or workers

    def admit(self, r, now):
        return len(self.q) < self.max_queue


class CoDel(Strategy):
    """`codel`: judge overload by *time spent in queue*, not queue length (Nichols & Jacobson;
    Facebook's server-side variant). If the minimum queueing delay seen over the last `interval`
    stayed above `target`, the queue is standing (not a burst) -> drop waiters older than `target`.
    Otherwise tolerate waits up to `interval`, so short bursts are absorbed rather than shed."""

    target = 0.005
    interval = 0.100

    def __init__(self, workers, service):
        super().__init__(workers, service)
        self.overloaded = False
        self.min_delay = math.inf
        self.window_end = time.monotonic() + self.interval

    def pick(self, now):
        while self.q:
            r = self.q.popleft()
            delay = now - r.t_arrive
            if now >= self.window_end:
                # inf = nobody had to queue this window -> not overloaded
                self.overloaded = self.target < self.min_delay < math.inf
                self.min_delay = math.inf
                self.window_end = now + self.interval
            self.min_delay = min(self.min_delay, delay)
            if delay > (self.target if self.overloaded else self.interval):
                self.drop(r)
                continue
            return r
        return None


class AdaptiveLIFO(Strategy):
    """`lifo`: FIFO while the queue drains. Once the oldest waiter has been there longer than
    `threshold` the queue is standing, so serve the *newest* first: it is the one whose client
    is still waiting. Old waiters starve; nothing evicts them here (pair with CoDel in prod)."""

    threshold = 0.010

    def pick(self, now):
        if not self.q:
            return None
        if now - self.q[0].t_arrive > self.threshold:
            return self.q.pop()
        return self.q.popleft()


class Gradient(Strategy):
    """`adaptive`: concurrency limit learned from latency (Netflix concurrency-limits, Gradient).
    gradient = min_rtt / rtt in [0.5, 1]. Queueing inflates rtt, which shrinks the limit;
    sqrt(limit) is the headroom that keeps probing upward. No capacity number is configured."""

    def __init__(self, workers, service):
        super().__init__(workers, service)
        self.limit = 4.0
        self.inflight = 0
        self.min_rtt = math.inf

    def admit(self, r, now):
        if self.inflight >= int(self.limit):
            return False
        self.inflight += 1
        return True

    def on_done(self, r, now):
        self.inflight -= 1
        rtt = now - r.t_arrive
        # ponytail: min_rtt never resets, so the limit stays too low if service time
        # permanently grows; Netflix periodically re-probes the no-load RTT.
        self.min_rtt = min(self.min_rtt, rtt)
        g = max(0.5, min(1.0, self.min_rtt / rtt))
        new = self.limit * g + math.sqrt(self.limit)
        self.limit = max(1.0, min(1000.0, 0.8 * self.limit + 0.2 * new))


class Deadline(Strategy):
    """`deadline`: the client says when it stops caring (X-Deadline-Ms). Reject at the door if the
    estimated finish is past it, and drop at dequeue if it can no longer make it. Every unit of
    work done is work someone is still waiting for."""

    def __init__(self, workers, service):
        super().__init__(workers, service)
        self.svc = service  # EWMA of observed service time

    def admit(self, r, now):
        wait = 0.0 if self.free and not self.q else (len(self.q) + 1) / self.workers * self.svc
        return now + wait + self.svc <= r.deadline

    def pick(self, now):
        while self.q:
            r = self.q.popleft()
            if now + self.svc > r.deadline:
                self.drop(r)
                continue
            return r
        return None

    def on_done(self, r, now):
        self.svc = 0.9 * self.svc + 0.1 * (now - r.started)


class Priority(Strategy):
    """`priority`: two classes. Sheddable traffic only gets in while the queue is short;
    critical gets a deep queue and jumps the line. Under sustained overload sheddable starves."""

    def admit(self, r, now):
        return len(self.q) < (self.workers * 4 if r.critical else self.workers // 2)

    def pick(self, now):
        # ponytail: O(queue) scan, fine for a queue bounded at 4*workers; two deques if it grows
        for i, r in enumerate(self.q):
            if r.critical:
                del self.q[i]
                return r
        return self.q.popleft() if self.q else None


class LoopLag(Strategy):
    """`looplag`: shed at the door when the event loop itself is late (node `toobusy`).
    The only signal that sees CPU-bound overload in a single-threaded runtime: with the work
    on the loop, `q` stays empty and every queue-based strategy is blind."""

    tick = 0.005
    threshold = 0.020

    def __init__(self, workers, service):
        super().__init__(workers, service)
        self.lag = 0.0

    async def monitor(self):
        while True:
            t = time.monotonic()
            await asyncio.sleep(self.tick)
            self.lag = 0.7 * self.lag + 0.3 * max(0.0, time.monotonic() - t - self.tick)

    def admit(self, r, now):
        return self.lag < self.threshold


STRATEGIES = {
    "none": Strategy,
    "limit": Limit,
    "codel": CoDel,
    "lifo": AdaptiveLIFO,
    "adaptive": Gradient,
    "deadline": Deadline,
    "priority": Priority,
    "looplag": LoopLag,
}


def burn(seconds: float) -> None:
    end = time.perf_counter() + seconds
    while time.perf_counter() < end:
        pass


def make_app(strategy: str, workers: int, service: float, cpu: bool = False, reject_cpu: float = 0.0):
    st = STRATEGIES[strategy](workers, service)
    stats = {"completed": 0, "in_time": 0, "wasted": 0, "rejected_cost_s": 0.0}

    async def work(request: web.Request) -> web.Response:
        now = time.monotonic()
        r = Req(
            t_arrive=now,
            deadline=now + float(request.headers.get("X-Deadline-Ms", 1000)) / 1000,
            critical=request.headers.get("X-Priority") == "critical",
        )
        try:
            await st.acquire(r)
        except Shed:
            if reject_cpu:  # real rejections aren't free: parsing, auth, TLS, logging
                burn(reject_cpu)
                stats["rejected_cost_s"] += reject_cpu
            return web.Response(status=503, headers={"Retry-After": "1"})
        r.started = time.monotonic()
        try:
            if cpu:
                burn(service)
            else:
                await asyncio.sleep(service)
        finally:
            st.release()
        done = time.monotonic()
        st.on_done(r, done)
        stats["completed"] += 1
        # the server can't tell the client already hung up; finishing late is pure waste
        stats["in_time" if done <= r.deadline else "wasted"] += 1
        return web.Response(text="ok")

    async def get_stats(request: web.Request) -> web.Response:
        extra = {k: round(getattr(st, k), 4) for k in ("limit", "lag") if hasattr(st, k)}
        return web.json_response(
            {**stats, "shed": st.shed, "queue": len(st.q), "busy": st.workers - st.free, **extra}
        )

    async def start_monitor(app):
        if isinstance(st, LoopLag):
            app["monitor"] = asyncio.create_task(st.monitor())

    app = web.Application()
    app.router.add_get("/", work)
    app.router.add_get("/stats", get_stats)
    app.on_startup.append(start_monitor)
    return app


def serve(port: int, **kw) -> None:
    web.run_app(make_app(**kw), port=port, access_log=None, print=None, backlog=4096)
