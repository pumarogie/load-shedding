# Load Shedding Lab

A server with a known, fixed capacity. A load generator pushes it past that capacity. Eight strategies show what happens to **goodput** (successful responses that arrived in time) once offered load exceeds what the server can do.

```
uv sync
uv run python test_shed.py                         # 2x load: none collapses, codel/adaptive hold
uv run python -m shed bench                        # full sweep (~6 min), writes results.csv
uv run python -m shed serve --strategy codel       # manual: one shell
uv run python -m shed load --rps 400               # another shell
curl localhost:8080/stats                          # queue, shed, wasted, learned limit, loop lag
```

Setup for every number below: 8 workers × 40 ms service time = **200 rps capacity**. The client deadline is 500 ms and each point runs for 4 s. All numbers are measured on an M-series Mac. Goodput counts requests that were sent during the 4 s window and finished within their deadline, so draining can push it about 10% above capacity.

---

## 1. Why overload collapses instead of plateauing

**Little's law:** `L = λ · W`. The number in the system equals the arrival rate times the time in the system. With utilisation `ρ = λ/μ`, an M/M/c queue's wait grows like `1/(1−ρ)`. The wait is finite below capacity and goes to infinity as ρ approaches 1. Above capacity there is no steady state: the queue grows by `(λ − μ)` every second, forever.

That alone would only make things slow. Collapse comes from **deadlines**:

1. The queue grows until the wait is longer than the client timeout (here: 500 ms × 200 rps = 100 queued requests, reached in about 1 s at 1.5×).
2. From then on, every request the server finishes has already been abandoned by its client. The server is at 100% utilisation with ~0% useful output.
3. The server can't tell. HTTP has no "client gave up" signal that reaches a request still sitting in the queue.

```
strategy=none     load  offered  goodput  timeout%  wasted  backlog_left
                  1.0     197      197       0.0        0        0
                  1.5     298       74      75.2      590      299
                  2.0     391       48      87.7      695      667
                  4.0     782       32      95.9      760     2231
```

At 4× load the server worked flat out. It produced **32 rps of goodput and 760 completions nobody was waiting for**, and it ended with a backlog of 2231 requests. That backlog is **metastability**: if load dropped back to 0.9× right now, the server would still spend about 11 s serving dead requests, so it stays "down" after the trigger is gone. Retries (§4) are what usually make this permanent.

**Load shedding** means deliberately rejecting some work, early and cheaply, so that the work you do accept finishes in time. Throughput stays the same. Shedding converts it back into goodput.

### Measuring it honestly: open loop vs closed loop

`loadgen.py` is **open loop**: Poisson arrivals at a fixed rate, whatever the server does. Most load tools (`ab`, `wrk` by default, a "100 concurrent users" setup) are **closed loop**. Each virtual user waits for its response before sending the next request, so the moment the server slows down the offered load drops with it. A closed-loop test of `strategy=none` would show a slow but healthy server, never this collapse. This is **coordinated omission** (Gil Tene): the measurement backs off exactly when it should be recording the worst latencies.

---

## 2. The strategies

All of them live in `shed/server.py` as small subclasses of `Strategy`, which has three hooks:

- `admit()` decides whether a request may enter at all. Rejecting at the door is the cheapest possible shed.
- `pick()` decides which waiter gets the next free worker, and may drop stale waiters on the way.
- `on_done()` gives feedback after completion, which the adaptive limits use.

### Results (I/O mode)

```
                 goodput rps at load ×                 p99 ms at load ×
strategy     0.9   1.0   1.5    2     4          0.9   1.0   1.5    2     4
none         177   197    74   48    32          113   202   496  483   499
limit        172   186   198  200   201           81    81    82   82    82
codel        166   176   197  198   196           97   107   133  141   140
lifo         176   191   206  210   216          274   438   412  449   439
adaptive     168   177   193  194   198          111   116   113   98    89
deadline     177   197   218  218   220          112   205   495  498   498
looplag      177   197    73   49    31          112   196   495  499   500
```

### `limit`: static concurrency limit + bounded queue

The server allows at most `max_queue` waiters (= workers here) and rejects anything beyond that with a 503 straight away. The worst-case latency is known up front: `(max_queue/workers + 1) · S` = 80 ms. The measured p99 is 82 ms at every load level.

| | |
|---|---|
| Signal | queue length |
| Knobs | `max_queue`, and implicitly the worker count. Both are **capacity numbers you have to know.** |
| Strengths | Simplest possible. Perfectly bounded latency. O(1). Easy to reason about. |
| Weaknesses | The number goes stale. A new release that is 2× slower, a slower dependency or a smaller VM turns a good limit into either constant shedding or no protection. It also sheds at 0.9× (2.8%) because Poisson bursts briefly overflow a short queue. That is false shedding. |
| Used in | Every thread pool with a bounded queue (Tomcat `acceptCount`, nginx `limit_conn`), Envoy circuit-breaker `max_pending_requests`. |

### `codel`: controlled delay (queue *sojourn time*, not length)

Each waiter's time in the queue is measured. If the **minimum** delay over the last 100 ms window was above 5 ms, the queue is *standing* (permanent overload, not a burst), and waiters older than 5 ms are dropped. Otherwise waits up to 100 ms are tolerated, which absorbs bursts. This is Facebook's server-side adaptation of Nichols & Jacobson's network CoDel (used in Thrift/wangle).

| | |
|---|---|
| Signal | the time requests actually spent waiting, which is what the user experiences |
| Knobs | `target` and `interval`. Both are about latency, not capacity, so they survive hardware and code changes. |
| Strengths | No capacity number at all. It tells a burst (fine) apart from standing overload (shed). It adapts automatically when the service time changes. |
| Weaknesses | It drops at dequeue time, so a shed request has already waited up to `interval` before it gets its 503. The rejection is slower than `limit`'s. It sheds 10% at exactly 1.0× (176 vs 197), because at ρ=1 the queue legitimately stands. It is also blind to queues it doesn't own (see CPU mode, §3). |
| Used in | Facebook (Thrift, wangle), Kafka-style request queue timeouts, Linux `fq_codel` (packets). |

### `lifo`: adaptive LIFO

The queue is FIFO while it drains. Once the oldest waiter is older than 10 ms, it switches to **LIFO** and serves the newest request first. Under overload the oldest requests are the ones whose clients have most likely given up already, and the newest still have their whole deadline left.

| | |
|---|---|
| Signal | age of the queue head |
| Strengths | It has the highest goodput of the strategies that never reject anything (216 rps at 4×, with 0% explicit shed), and nearly zero wasted work. Serving the newest requests means served requests are almost always in time. |
| Weaknesses | It is **deliberately unfair**: old requests starve until they time out, so 72% client timeouts at 4× instead of fast 503s. Clients wait the full 500 ms to learn they failed, and p99 climbs to ~440 ms. The queue grows without limit (`backlog_left` is 2254), so memory is the eventual failure mode. In production it is always paired with CoDel or a queue cap, which Facebook does. |
| Used in | Facebook (adaptive LIFO + CoDel), some job schedulers. |

### `adaptive`: Gradient concurrency limit (Netflix concurrency-limits)

The limit is *learned* rather than configured. After each request: `gradient = min_rtt / rtt` (clamped to [0.5, 1]), then `limit = limit · gradient + √limit`, smoothed. Queueing raises rtt, the gradient drops and the limit shrinks. The `√limit` term keeps probing for more headroom. It starts at 4 and converges near `workers + √workers ≈ 11`.

| | |
|---|---|
| Signal | the ratio of latency to the best latency seen (a TCP-Vegas-style delay signal) |
| Knobs | the smoothing factor, the gradient clamp and the headroom function. None of them is a capacity number. |
| Strengths | It finds the capacity by itself and follows it if capacity changes. It has the lowest p99 under heavy overload (89 ms at 4×). Rejection happens at the door, so it is cheap and fast. |
| Weaknesses | It needs a warm-up (it starts at 4). It oscillates around the knee. It depends heavily on `min_rtt`: this implementation never resets it, so if the service legitimately gets slower the limit stays too low. Netflix periodically re-probes for that reason. Latency noise that isn't caused by queueing (GC pauses, noisy neighbours) shrinks the limit for no reason. It sheds ~10% at 1.0×. |
| Used in | Netflix `concurrency-limits` (Gradient2, Vegas, AIMD), Envoy's adaptive concurrency filter (gradient controller), Uber's Cinnamon. |

### `deadline`: deadline-aware admission and dropping

The client sends `X-Deadline-Ms` (how long it will wait). The server estimates its finish time as `queue/workers · S + S` and rejects at the door if that lands past the deadline. It also drops a waiter at dequeue once it can no longer make it.

| | |
|---|---|
| Signal | the client's own deadline |
| Strengths | It has the **highest goodput** of all (220 rps at 4×), zero wasted work, and no capacity or latency knob. It uses all the latency budget the client said it would accept. |
| Weaknesses | It uses **all** of that budget: p50 is 480 ms under overload, because it keeps the queue exactly as long as the deadline allows. That is great for batch callers and bad for interactive users with a generous timeout. It relies on clients sending honest deadlines (a client that sends 60 s disables it) and on a good service-time estimate. Network transit isn't subtracted. |
| Used in | gRPC deadline propagation (`grpc-timeout` header, which shrinks at each hop), Google's internal RPC stack. Deadline propagation is the cross-service version of this strategy. |

### `priority`: criticality-based shedding

`X-Priority: critical|sheddable`. Sheddable requests are admitted only while the queue is shorter than `workers/2`. Critical requests get a queue of `4·workers` and are served first. Run with 20% critical traffic:

```
               critical requests that succeeded
               load 2×    load 4×
codel           55.0%      23.4%     (overall goodput the same ~197)
priority       100.0%     100.0%
```

| | |
|---|---|
| Strengths | Overall goodput is unchanged, but **which** requests succeed is now a business decision. Checkout and login survive while recommendations, prefetching and analytics are shed. |
| Weaknesses | Sheddable traffic starves completely under sustained overload. Everyone labels their traffic "critical" unless the labels are enforced, which is a governance problem as much as a code one. It needs propagation across services so that a critical request stays critical when it fans out. The deep critical queue hurts critical p99 (399 ms at 4×). |
| Used in | Google (criticality propagated across RPCs: CRITICAL_PLUS / CRITICAL / SHEDDABLE_PLUS / SHEDDABLE, as in the SRE book "Handling Overload"), Envoy priority routing, AWS shuffle-sharding plus priority. |

### `looplag`: event-loop lag

A background task sleeps for 5 ms and measures how late it wakes up. If that lag (EWMA) goes above 20 ms, everything new is rejected at the door. This is Node's `toobusy-js`.

In I/O mode it **does nothing**: goodput at 4× is 31 rps, the same as `none`. The work is `await sleep`, so the loop is never busy, and the overload lives in a queue this strategy doesn't look at. In CPU mode (§3) it is the only strategy that works. **A shedding signal only helps if it measures the resource that is actually saturated.**

---

## 3. CPU mode: queues the strategy can't see (the Python/GIL case)

`--cpu` replaces the `await sleep` with burning 5 ms of CPU *on the event loop*. Capacity is then `1 / 5 ms = 200 rps`, whatever the worker count, because one loop with one GIL executes one handler at a time.

```
strategy   load  goodput  timeout%  p99     (cpu mode)
none        4×      36      95.3     459
codel       4×      35      95.5     450     <- blind: its queue is always empty
looplag     0.9×   159       0.0      42     <- sheds 10% below capacity
looplag     4×     183       0.0     367
```

Why CoDel fails here: a handler that never `await`s finishes its CPU burn before the next handler can even run, so a worker is always free and `Strategy.q` is always empty. The real queue is the event loop's ready queue plus the kernel's TCP accept backlog. Neither is visible to application code.

The server also reports `wasted=0` in every CPU run, even though 95% of clients timed out. Its clock starts only when the handler starts, after the request has already waited in those invisible queues. **Server-side latency metrics are lying to you in exactly this situation.** That is why the client deadline header (time remaining, set by the caller) is worth more than any server-side timer, and why you should measure latency at the load balancer.

`looplag` trade-offs: it is coarse (one global signal, no per-request information), it sheds early (10% at 0.9×), and the rejection path itself costs loop time. In Python, the real fix is to get CPU work off the loop (process pools, multiple worker processes), at which point you are back to I/O mode with a visible queue.

---

## 4. Retries: how shedding turns into a retry storm

A 503 is only cheap if the client doesn't immediately send the request again. Here each rejection is given a realistic **1 ms CPU cost** (`--reject-cpu-ms`: parsing, auth, TLS, logging), and `codel` is run at 4× with three client retry policies:

```
retry     goodput  shed%  timeout%  amplification  wasted
none         84    89.3      0.0        1.00          0
naive        12     0.5     97.9        1.32         62
budget       86    88.8      0.1        1.01          0
```

- Even without retries, the cost of rejecting halves goodput (84 vs 196 when rejecting is free): 600 rejections/s × 1 ms is 60% of the loop. **Shedding has to be cheaper than serving, and as early as possible.** That argues for shedding at the load balancer or edge, before TLS and auth if you can.
- `naive` retries straight away, up to 3 attempts. The extra load saturates the loop, goodput falls by 7×, and the server is back in collapse. The amplification is only 1.32× because the deadline caps it. Across a 3-layer stack where each layer retries 3×, it would be 27×.
- `budget` is gRPC-style retry throttling. Each success earns 0.1 tokens and each retry costs 1, so retries are capped at about 10% of successful traffic. Combined with jittered exponential backoff, the result is identical to not retrying at all under overload, and retries still recover transient errors when the server is healthy. Google SRE's client-side throttling (the client rejects locally with probability `max(0, (requests − K·accepts)/(requests+1))`) is the same idea driven by the 503 rate.

---

## 5. Cross-cutting trade-offs

**Where to shed.** Every layer a request passes through costs resources: the kernel accept, TLS, parsing, auth, queueing, the worker itself. The later you shed, the more resources the rejected request has already consumed (§4). Shedding at the edge or load balancer is the cheapest, but the LB knows the least: no priority, no deadline, no idea of the backend's real queue. Shedding inside the service is the most informed and the most expensive. Real systems do both: a coarse limit at the edge and a precise one in the service.

**Fail fast vs queue.** A queue absorbs bursts. A queue that is standing only adds latency and gives you nothing in return. `limit` fails fast with a fixed latency bound, `codel` queues bursts and fails fast on standing overload, and `deadline` queues for as long as the client allows. Pick according to whether your callers prefer a fast "no" or a slow "yes".

**Static vs adaptive.** Static limits are predictable, debuggable and wrong after the next deploy. Adaptive limits keep themselves correct, but they oscillate, need warm-up, can be fooled by latency that isn't caused by queueing, and are harder to explain during an incident. A common compromise is an adaptive limit with a static floor and ceiling.

**False shedding near capacity.** `limit`, `codel` and `adaptive` shed 3–10% at 0.9–1.0× load. Poisson traffic is bursty, and at ρ≈1 the queue really is long. The alternative is p99 at 200 ms+ (`none` at 1.0×). You are choosing which you prefer: occasional 503s or a slow tail.

**Fairness.** FIFO is fair and fragile. LIFO maximises goodput by abandoning the oldest requests. Priority maximises business value by abandoning whole classes of traffic. Per-tenant fairness (one noisy client must not shed everyone else) needs per-key queues or quotas, which this lab doesn't implement.

**Shedding vs backpressure vs autoscaling.** Backpressure (TCP windows, a bounded channel that blocks the producer) pushes the problem upstream. It works inside one pipeline and fails at an internet edge, where the producers are millions of users. Autoscaling adds capacity, but it takes minutes, while overload takes milliseconds to cause a collapse. Shedding is what keeps the service alive while autoscaling catches up, and it is what protects you from a load you should never scale for (a retry storm or a bad client).

**Shedding needs client cooperation.** `Retry-After`, retry budgets, jitter, deadline propagation, and treating a 503 as "try another replica later" rather than "try again now". Without that, every server-side strategy here can be defeated by clients (§4).

---

## Layout

```
shed/server.py    worker model, 8 strategies, /stats
shed/loadgen.py   open-loop Poisson client, retry policies + budget, percentiles
shed/bench.py     sweep (fresh server subprocess per point), results.csv
shed/__main__.py  CLI: serve | load | bench
test_shed.py      2x load: none collapses (<50% cap, wasted>0); codel & adaptive hold (≥80%, wasted=0)
```

Not built:
- per-tenant fairness queues
- a CoDel+LIFO combination
- Google-style client-side throttling
- multi-hop deadline propagation

Each is a small subclass or a few lines in `loadgen.py` if you want to explore it.

Further reading:
- Google SRE book, ch. 21 "Handling Overload" and ch. 22 "Addressing Cascading Failures"
- Facebook, "Fail at Scale" (CoDel + adaptive LIFO), ACM Queue 2015
- Netflix `concurrency-limits` README
- Bronson et al., "Metastable Failures in Distributed Systems", HotOS 2021
- AWS Builders' Library, "Using load shedding to avoid overload"
- Gil Tene, "How NOT to Measure Latency" (coordinated omission)
