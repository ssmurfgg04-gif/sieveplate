#!/usr/bin/env python3
"""Before/after table from RESULT lines: summarize.py out/ (files *.before.log / *.after.log)."""
import json, sys, glob, os, statistics
from collections import defaultdict

d = sys.argv[1]
rows = defaultdict(lambda: defaultdict(list))
for f in sorted(glob.glob(os.path.join(d, "*.log"))):
    side = "before" if ".before." in f else "after"
    for line in open(f, errors="replace"):
        if not line.startswith("RESULT "):
            continue
        j = json.loads(line[7:])
        key = (j.get("suite"), j.get("test"), j.get("workload"), j.get("layout"),
               j.get("durable", j.get("persist_on_turn")), j.get("state_bytes"),
               j.get("vats"), j.get("senders"))
        rows[key][side].append(j)

def med(xs, k):
    v = [x[k] for x in xs if isinstance(x.get(k), (int, float))]
    return round(statistics.median(v), 1) if v else None

print("| suite | test | workload | layout | durable | state B | vats x senders | ops/s before | ops/s after | p50 µs before | p50 µs after | p99 µs before | p99 µs after |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
for key in sorted(rows, key=lambda k: tuple(str(x) for x in k)):
    s, t, w, l, du, sb, v, se = key
    b, a = rows[key]["before"], rows[key]["after"]
    vs = f"{v}x{se}" if v is not None else ""
    print(f"| {s} | {t} | {w or ''} | {l or ''} | {du} | {sb or ''} | {vs} | {med(b,'ops_s')} | {med(a,'ops_s')} | {med(b,'p50_us')} | {med(a,'p50_us')} | {med(b,'p99_us')} | {med(a,'p99_us')} |")
