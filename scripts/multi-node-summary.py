#!/usr/bin/env python3
"""Summarize multi-node.yml artifacts (RESULT lines) as markdown tables."""
import glob
import json
import os
import statistics
import sys

root = sys.argv[1] if len(sys.argv) > 1 else "."
rows = []
for f in glob.glob(os.path.join(root, "**", "results.txt"), recursive=True):
    for line in open(f):
        if line.startswith("RESULT "):
            try:
                rows.append(json.loads(line[7:]))
            except ValueError:
                pass


def med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def fmt(x, nd=0):
    if x is None:
        return "never"
    return f"{x:,.{nd}f}"


print("### mesh: steady state (median of 2 passes)\n")
print("| net | nodes | links | asks/s total | asks/s per node | p50 µs | p99 µs (max node) | CPU µs/ask | converge ms | lost | dup |")
print("|---|---|---|---|---|---|---|---|---|---|---|")
steady = [r for r in rows if r.get("bench") == "mesh-steady"]
keys = sorted({(r["net"], r["nodes"], r["legacy"]) for r in steady})
for net, n, legacy in keys:
    g = [r for r in steady if (r["net"], r["nodes"], r["legacy"]) == (net, n, legacy)]
    print(f"| {net} | {n} | {'legacy' if legacy else 'liveness'} | {fmt(med([r['asks_s'] for r in g]))} | "
          f"{fmt(med([r['asks_s_per_node'] for r in g]))} | {fmt(med([r['p50_us_median'] for r in g]))} | "
          f"{fmt(med([r['p99_us_max'] for r in g]))} | {fmt(med([r['cpu_us_per_ask'] for r in g]),1)} | "
          f"{fmt(med([r['converge_ms'] for r in g]))} | {sum(r['lost'] for r in g)} | {sum(r['duplicates'] for r in g)} |")

print("\n### mesh: one host cut off (silent), healed, then restarted\n")
print("| net | nodes | links | dead link detected | survivors' asks/s during / before | back after heal | back after restart | lost | dup |")
print("|---|---|---|---|---|---|---|---|---|")
part = [r for r in rows if r.get("bench") == "mesh-partition"]
keys = sorted({(r["net"], r["nodes"], r["legacy"]) for r in part})
for net, n, legacy in keys:
    g = [r for r in part if (r["net"], r["nodes"], r["legacy"]) == (net, n, legacy)]
    det = [r["detect_ms"] for r in g]
    print(f"| {net} | {n} | {'legacy' if legacy else 'liveness'} | "
          f"{'never' if any(d is None for d in det) else fmt(med(det)) + ' ms'} | "
          f"{fmt(100 * med([r['during_vs_before'] for r in g]))}% | "
          f"{'never' if any(r['relink_after_heal_ms'] is None for r in g) else fmt(med([r['relink_after_heal_ms'] for r in g])) + ' ms'} | "
          f"{'never' if any(r['relink_after_restart_ms'] is None for r in g) else fmt(med([r['relink_after_restart_ms'] for r in g])) + ' ms'} | "
          f"{sum(r['lost'] for r in g)} | {sum(r['duplicates'] for r in g)} |")

print("\n### failover (3 trials each, medians across trials)\n")
print("| nodes | backend | build | mode | ttl/hold ms | durable writes/s | takeover p50 | takeover p95 | idle bucket ops/s per node | bucket ops per write | cells not back in 60 s | stale serves | healed node adopted (per trial) | acked | lost | dup |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
# Built from the per-trial rows, so a case that stopped early (cells not
# back in the window) still shows up.
groups = {}
for r in rows:
    if r.get("bench") != "failover-trial":
        continue
    k = (r["nodes"], r["backend"], r["mode"], r["ttl_ms"], r["hold_ms"], r.get("build", ""))
    groups.setdefault(k, []).append(r)
for k in sorted(groups):
    g = groups[k]
    nodes, backend, mode, ttl, hold, build = k
    idle = [r["idle_bucket_ops_s_per_node"] for r in g if r.get("idle_bucket_ops_s_per_node") is not None]
    rej = [r["rejoin_adopted"] for r in g if r.get("rejoin_adopted") is not None]
    print(f"| {nodes} | {backend} | {build} | {mode} | {ttl}/{hold} | "
          f"{fmt(med([r['durable_writes_s'] for r in g]))} | {fmt(med([r['takeover_p50_ms'] for r in g]))} ms | "
          f"{fmt(med([r['takeover_p95_ms'] for r in g]))} ms | {fmt(med(idle)) if idle else '-'} | "
          f"{fmt(med([r['bucket_ops_per_write'] for r in g]), 1)} | {sum(r.get('not_recovered', 0) for r in g)} | "
          f"{sum(r.get('stale_serves') or 0 for r in g)} | {'/'.join(str(x) for x in rej) if rej else '-'} | "
          f"{sum(r['acked'] for r in g)} | {sum(r['acked_lost'] for r in g)} | {sum(r['duplicates'] for r in g)} |")
