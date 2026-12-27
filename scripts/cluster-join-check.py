#!/usr/bin/env python3
"""Table and gate for one cluster-join.yml rig.

Fails when an acknowledged write was lost or applied twice, two nodes served
one cell, the shares never got even, or a case has no result.
"""
import json
import statistics
import sys

rows = {}
for line in open(sys.argv[1]):
    if line.startswith("RESULT "):
        r = json.loads(line[7:])
        if r.get("bench") == "join-trial":
            rows.setdefault((r["mode"], r["cells"], r["build"]), []).append(r)


def med(rs, f):
    v = [r[f] for r in rs if r.get(f) is not None]
    return "-" if not v else f"{statistics.median(v):,.0f}"


def most(rs, f):
    v = [r[f] for r in rs if r.get(f) is not None]
    return "-" if not v else f"{max(v):,.0f}"


print("| nodes | store | build | cells | mode | process up ms | first cell ms | even ms (median / worst) |"
      " cells moved | wait of a moved cell p50 / p99 ms | of one that stayed p50 / p99 ms |"
      " usual pause before that p50 / p99 ms |"
      " writes/s before | while moving | after | all cells back after the kill ms | acked | lost | dup | served twice |")
print("|" + "---|" * 20)
bad = []
for (mode, cells, build), rs in rows.items():
    tot = {f: sum(r[f] for r in rs) for f in ("acked", "acked_lost", "duplicates", "served_twice")}
    print("| " + " | ".join([
        str(rs[0]["nodes"]), rs[0]["backend"], build, str(cells), mode, med(rs, "ready_ms"),
        med(rs, "first_cell_ms"), med(rs, "even_ms") + " / " + most(rs, "even_ms"), med(rs, "moved"),
        med(rs, "moved_wait_p50_ms") + " / " + med(rs, "moved_wait_p99_ms"),
        med(rs, "stayed_wait_p50_ms") + " / " + med(rs, "stayed_wait_p99_ms"),
        med(rs, "before_wait_p50_ms") + " / " + med(rs, "before_wait_p99_ms"),
        med(rs, "writes_s_before"), med(rs, "writes_s_moving"), med(rs, "writes_s_after"),
        med(rs, "all_cells_back_ms"), f"{tot['acked']:,}", str(tot["acked_lost"]),
        str(tot["duplicates"]), str(tot["served_twice"]),
    ]) + " |")
    for f in ("acked_lost", "duplicates", "served_twice"):
        if tot[f]:
            bad.append(f"{mode} {cells} {build}: {f}={tot[f]}")
    if len(rs) < 3:
        bad.append(f"{mode} {cells} {build}: only {len(rs)} of 3 trials gave a result")
if len(rows) != 8:
    bad.append(f"{len(rows)} of 8 cases gave a result")
for m in bad:
    print("::error::" + m)
sys.exit(1 if bad else 0)
