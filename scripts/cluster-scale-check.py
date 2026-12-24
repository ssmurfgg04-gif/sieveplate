#!/usr/bin/env python3
"""Table and gate for one cluster-scale.yml rig.

Fails when the new build lost an acknowledged write, applied one twice,
served a cell it no longer owned, or left a case without a result.
"""
import json
import statistics
import sys

rows, order = {}, []
for line in open(sys.argv[1]):
    if not line.startswith("RESULT "):
        continue
    r = json.loads(line[7:])
    if r.get("bench") != "failover-trial":
        continue
    k = (r["build"], r["cells"] // r["nodes"], r["mode"])
    if k not in rows:
        order.append(k)
    rows.setdefault(k, []).append(r)


def med(rs, f):
    v = [r[f] for r in rs if r.get(f) is not None]
    return statistics.median(v) if v else None


def num(x, d=0):
    return "-" if x is None else f"{x:,.{d}f}"


print("| nodes | store | build | cells/node | mode | saves/s | ack p50 ms | ack p99 ms |"
      " all cells back ms | takeover p50 ms | idle store ops/s per node | store ops per save |"
      " not back in 60 s | healed node adopted | acked | lost | dup | stale |")
print("|" + "---|" * 18)
bad = []
for k in order:
    rs = rows[k]
    tot = {f: sum(r.get(f) or 0 for r in rs) for f in
           ("acked", "acked_lost", "duplicates", "stale_serves", "not_recovered")}
    rejoin = "/".join(str(r["rejoin_adopted"]) for r in rs if r.get("rejoin_adopted") is not None)
    print("| " + " | ".join([
        str(rs[0]["nodes"]), rs[0]["backend"], k[0], str(k[1]), k[2],
        num(med(rs, "durable_writes_s")), num((med(rs, "ack_p50_us") or 0) / 1e3, 1),
        num((med(rs, "ack_p99_us") or 0) / 1e3, 1), num(med(rs, "all_cells_back_ms")),
        num(med(rs, "takeover_p50_ms")), num(med(rs, "idle_bucket_ops_s_per_node"), 1),
        num(med(rs, "bucket_ops_per_write"), 2), str(tot["not_recovered"]), rejoin or "-",
        num(tot["acked"]), str(tot["acked_lost"]), str(tot["duplicates"]),
        str(tot["stale_serves"]),
    ]) + " |")
    if k[0] != "1.0.0":
        for f in ("acked_lost", "duplicates", "stale_serves", "not_recovered"):
            if tot[f]:
                bad.append(f"{k}: {f}={tot[f]}")
        if len(rs) < 3:
            bad.append(f"{k}: only {len(rs)} of 3 trials gave a result")
if not any(k[0] != "1.0.0" for k in order):
    bad.append("no result for the new build")
for m in bad:
    print("::error::" + m)
sys.exit(1 if bad else 0)
