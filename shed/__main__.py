import argparse
import asyncio
import json
import resource

from . import bench, loadgen, server

# overload means thousands of sockets; macOS soft limit is often 256
soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
resource.setrlimit(resource.RLIMIT_NOFILE, (min(hard, 65536), hard))

ap = argparse.ArgumentParser(prog="shed")
sub = ap.add_subparsers(dest="cmd", required=True)

s = sub.add_parser("serve")
s.add_argument("--port", type=int, default=8080)
s.add_argument("--strategy", choices=server.STRATEGIES, default="none")
s.add_argument("--workers", type=int, default=bench.WORKERS)
s.add_argument("--service-ms", type=float, default=bench.SERVICE * 1000)
s.add_argument("--cpu", action="store_true", help="burn CPU on the event loop instead of awaiting")
s.add_argument("--reject-cpu-ms", type=float, default=0.0, help="CPU cost of each 503")

l = sub.add_parser("load")
l.add_argument("--url", default="http://127.0.0.1:8080/")
l.add_argument("--rps", type=float, required=True)
l.add_argument("--duration", type=float, default=10)
l.add_argument("--deadline-ms", type=int, default=500)
l.add_argument("--mix", type=float, default=0.0, help="fraction of critical requests")
l.add_argument("--retry", choices=["none", "naive", "budget"], default="none")

b = sub.add_parser("bench")
b.add_argument("--duration", type=float, default=4.0)
b.add_argument("--loads", type=float, nargs="+", default=[0.5, 0.9, 1.0, 1.5, 2, 4])
b.add_argument("--out", default="results.csv")

a = ap.parse_args()
if a.cmd == "serve":
    server.serve(a.port, strategy=a.strategy, workers=a.workers, service=a.service_ms / 1000,
                 cpu=a.cpu, reject_cpu=a.reject_cpu_ms / 1000)
elif a.cmd == "load":
    print(json.dumps(asyncio.run(loadgen.run(a.url, a.rps, a.duration, a.deadline_ms, a.mix, a.retry)), indent=2))
else:
    bench.main(a.duration, a.loads, a.out)
