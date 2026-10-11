"""At 2x capacity, no shedding must collapse and the good strategies must hold ~capacity.
Run: uv run python test_shed.py"""
from shed.bench import run_point

none, codel, adaptive = (run_point(s, 2, duration=3) for s in ("none", "codel", "adaptive"))
cap = none["capacity_rps"]
assert none["goodput_rps"] < 0.5 * cap and none["wasted"] > 0, none
for r in (codel, adaptive):
    assert r["goodput_rps"] >= 0.8 * cap and r["wasted"] == 0, r
print("ok", {r["strategy"]: r["goodput_rps"] for r in (none, codel, adaptive)})
