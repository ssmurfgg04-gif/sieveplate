#!/usr/bin/env python3
"""Collect `RESULT {json}` lines from the standard-bench logs.

usage: summarize.py <out_dir> <preflight.json> <log>...

Writes <out_dir>/results.json, <out_dir>/summary.md and <out_dir>/results.csv.
Rows from repeated runs (ycsb/gaps/workerd/thp logs named *.runN.log) are
grouped by configuration and reported as median [min–max] across runs.
Savina rows carry their own per-iteration samples; their range is the
min/max over the measured iterations. Every CSV row carries the preflight
stamp (governor, THP, CPU, free disk, load).
"""
import csv
import json
import statistics as st
import sys
from pathlib import Path

out = Path(sys.argv[1])
pre = json.loads(Path(sys.argv[2]).read_text())
rows = []
for log in sys.argv[3:]:
    p = Path(log)
    if not p.exists():
        continue
    for line in p.read_text(errors="replace").splitlines():
        if line.startswith("RESULT "):
            try:
                r = json.loads(line[7:])
            except json.JSONDecodeError:
                continue
            r["_source"] = p.name
            rows.append(r)

ctl = None
if (out / "ctl-bench.json").exists():
    ctl = json.loads((out / "ctl-bench.json").read_text())

METRICS = ["ops_s", "turns_s", "log_rec_s", "p50_us", "p95_us", "p99_us", "read_p99_us", "write_p99_us",
           "calls_s", "mean_us_per_call_median", "rss_bytes_per_sleeping_cell", "cells_per_s"]
IGN = set(METRICS) | {"_source", "n", "max_us", "read_p50_us", "write_p50_us", "load_s", "ops", "log_records",
                      "rss_mb", "seconds", "final_flush_s", "rss_baseline_mb", "rss_after_all_sleeping_mb",
                      "cas_objects", "cas_gb", "avg_state_kb", "min", "max", "drain_s", "wakes_per_s", "max_ms",
                      "p50_ms", "p95_ms", "p99_ms", "errors"}


def key(r):
    return json.dumps({k: v for k, v in r.items() if k not in IGN}, sort_keys=True)


groups = {}
for r in rows:
    if r.get("suite") == "savina":
        continue
    groups.setdefault(key(r), []).append(r)

agg = []
for k, rs in groups.items():
    a = dict(json.loads(k))
    a["runs"] = len(rs)
    for m in METRICS:
        vals = [r[m] for r in rs if isinstance(r.get(m), (int, float))]
        if vals:
            a[m] = {"median": st.median(vals), "min": min(vals), "max": max(vals)}
    agg.append(a)

(out / "results.json").write_text(json.dumps({"preflight": pre, "savina": [r for r in rows if r.get("suite") == "savina"],
                                              "aggregated": agg, "ctl_bench": ctl}, indent=2))

# ---- CSV (one row per metric) ----
pf_cols = ["sha", "ts", "cpu_model", "cores", "governor", "thp", "free_disk_gb", "load1"]
with open(out / "results.csv", "w", newline="") as fh:
    w = csv.writer(fh)
    w.writerow(["suite", "name", "config", "metric", "median", "min", "max", "runs"] + ["pf_" + c for c in pf_cols])
    pfv = [pre.get(c, "") for c in pf_cols]
    for r in rows:
        if r.get("suite") == "savina":
            s = r["samples_ms"]
            w.writerow(["savina", r["bench"], f"{r['impl']} vats={r.get('vats', '')}", "wall_ms",
                        r["median_ms"], min(s), max(s), len(s)] + pfv)
    for a in agg:
        name = a.get("test") or a.get("workload") or ""
        cfg = ";".join(f"{k}={v}" for k, v in a.items() if k not in ("suite", "test", "workload", "runs") and not isinstance(v, dict))
        for m in METRICS:
            if m in a:
                w.writerow([a.get("suite"), name, cfg, m, a[m]["median"], a[m]["min"], a[m]["max"], a["runs"]] + pfv)
    if ctl:
        for r in ctl.get("rows", []):
            for m in ("p50_us", "p95_us", "p99_us", "ops_per_sec"):
                if r.get(m) is not None:
                    w.writerow(["ctl", r["label"], "", m, r[m], "", "", 1] + pfv)


def f(v, d=1):
    if v is None:
        return "—"
    if isinstance(v, dict):
        return f"{f(v['median'], d)} [{f(v['min'], d)}–{f(v['max'], d)}]"
    if isinstance(v, (int, float)):
        return f"{v:,.0f}" if abs(v) >= 1000 else f"{v:.{d}f}"
    return str(v)


md = ["# Standard benchmark suites\n",
      f"Preflight: **{pre.get('cpu_model')}**, {pre.get('cores')} cores, governor `{pre.get('governor')}`, "
      f"THP `{pre.get('thp')}`, free disk {pre.get('free_disk_gb')} GB, load1 {pre.get('load1')}, commit `{str(pre.get('sha'))[:10]}`\n",
      "Cells read `median [min–max]`. Ratios between rows on a shared runner do not establish regressions.\n"]

sav = [r for r in rows if r.get("suite") == "savina"]
if sav:
    md.append("## Savina — wall ms, median [min–max] over measured iterations (lower is better)\n")
    impls = []
    for r in sav:
        r["_impl"] = r["impl"] + (f" ({r['vats']} vat{'s' if r['vats'] > 1 else ''})" if "vats" in r else "") \
            + (f" x{r['scale']}" if r.get("scale", 1) != 1 else "")
        if r["_impl"] not in impls:
            impls.append(r["_impl"])
    md.append("| bench | params | " + " | ".join(impls) + " |")
    md.append("|---|---|" + "---|" * len(impls))
    for b in ["pingpong", "threadring", "counting", "fjthrput", "chameneos", "big"]:
        cells, params = [], ""
        for i in impls:
            m = [r for r in sav if r["bench"] == b and r["_impl"] == i]
            if m:
                params = json.dumps(m[0]["params"]).replace('"', "")
                s = m[0]["samples_ms"]
                cells.append(f"{f(m[0]['median_ms'])} [{f(min(s))}–{f(max(s))}]")
            else:
                cells.append("—")
        md.append(f"| {b} | {params} | " + " | ".join(cells) + " |")
    md.append("")


def table(title, sel, cols):
    rs = [a for a in agg if sel(a)]
    if not rs:
        return
    md.append(f"## {title}\n")
    md.append("| " + " | ".join(c for c, _ in cols) + " |")
    md.append("|" + "---|" * len(cols))
    for a in rs:
        md.append("| " + " | ".join(f(a.get(k)) if not callable(k) else k(a) for _, k in cols) + " |")
    md.append("")


table("YCSB-style A/B/C/F on builtin:kv (1000 records x 10 x 100 B, zipfian 0.99)",
      lambda a: a.get("suite") == "ycsb",
      [("workload", "workload"), ("layout", "layout"), ("durability (persist_on_turn)", lambda a: "on" if a["persist_on_turn"] else "off"),
       ("clients", "clients"), ("runs", "runs"), ("ops/s", "ops_s"), ("p50 µs", "p50_us"), ("p95 µs", "p95_us"), ("p99 µs", "p99_us")])
table("Gap rows", lambda a: a.get("suite") == "gaps",
      [("test", "test"), ("vats", "vats"), ("senders", "senders"),
       ("durability", lambda a: "" if "persist_on_turn" not in a else ("on" if a["persist_on_turn"] else "off")),
       ("runs", "runs"), ("ops/s", "ops_s"), ("log rec/s", "log_rec_s"), ("p50 µs", "p50_us"), ("p99 µs", "p99_us")])
table("workerd Durable Object counter (same runner)", lambda a: a.get("suite") == "workerd",
      [("test", "test"), ("mode", "mode"), ("runs", "runs"), ("ops/s", "ops_s"), ("calls/s", "calls_s"),
       ("µs/call", "mean_us_per_call_median"), ("p50 µs", "p50_us"), ("p99 µs", "p99_us")])
table("Memory per sleeping cell vs THP (100k cells)", lambda a: a.get("test") == "cells_create_evict",
      [("THP", "thp"), ("cells", "cells"), ("runs", "runs"), ("B/cell", "rss_bytes_per_sleeping_cell"), ("cells/s", "cells_per_s")])

if ctl:
    md.append("## `sieve bench` (p99 added, sub-µs precision)\n")
    md.append("| row | n | p50 µs | p95 µs | p99 µs | ops/s |")
    md.append("|---|---|---|---|---|---|")
    for r in ctl.get("rows", []):
        md.append(f"| {r['label']} | {r['n']} | {f(r['p50_us'], 2)} | {f(r['p95_us'], 2)} | {f(r.get('p99_us'), 2)} | {f(r.get('ops_per_sec'))} |")
    md.append("")

(out / "summary.md").write_text("\n".join(md) + "\n")
print("\n".join(md))
