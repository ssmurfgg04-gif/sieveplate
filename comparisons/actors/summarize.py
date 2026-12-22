#!/usr/bin/env python3
"""Summarize actor-comparison RESULT lines into Markdown (and JSON).

usage: summarize.py RAW_DIR [--json out.json]

RAW_DIR holds one folder per machine (the `actor-compare-machine-N`
artifacts), each with `results.log` (RESULT/ERROR lines tagged with
machine, pass and config) and `machine.txt`. Every (config, workload) cell
is the median over all machine x pass medians; the range shows the lowest
and highest of those medians (machines differ, so ranges are wide). The
ratio to Sieveplate is computed per machine and pass (same hardware, same
pass) and then the median is taken, so it does not mix machines.
"""

import collections
import json
import pathlib
import statistics
import sys

WORKLOADS = ["pingpong", "ring", "fanout", "pressure", "supervision", "mixed", "distributed"]
CONFIG_ORDER = [
    "sieveplate", "sieveplate-audit-none", "sieveplate-1vat", "sieveplate-base",
    "kameo", "ractor", "actix", "actix-local", "orleans",
]
EXTRA = {
    "pingpong": [("ask_p50_us", "ask p50 µs"), ("ask_p99_us", "ask p99 µs")],
    "ring": [("setup_ms", "spawn 1k ms")],
    "fanout": [("round_p50_us", "round p50 µs"), ("round_p99_us", "round p99 µs")],
    "pressure": [("bounded", "bounded"), ("max_backlog", "max backlog"), ("peak_rss_mib", "peak RSS MiB")],
    "supervision": [("failures_handled", "failures handled"), ("restarts", "restarts"), ("lost", "msgs lost"), ("resent", "resent")],
    "mixed": [("session_p50_us", "session p50 µs"), ("session_p99_us", "session p99 µs"), ("peak_rss_mib", "peak RSS MiB")],
    "distributed": [("ask_p50_us", "remote ask p50 µs"), ("ask_p99_us", "remote ask p99 µs"), ("flood_msgs_per_s", "one-way msgs/s")],
}
UNIT = {
    "pingpong": "msgs/s", "ring": "hops/s", "fanout": "msgs/s", "pressure": "msgs/s",
    "supervision": "msgs/s", "mixed": "sessions/s", "distributed": "asks/s",
}


def fmt(v):
    if v is None or (isinstance(v, float) and v != v):
        return "—"
    if abs(v) >= 100:
        return f"{v:,.0f}"
    if abs(v) >= 10:
        return f"{v:.1f}"
    return f"{v:.2f}"


def load(raw):
    rows, errors, machines = [], [], {}
    for log in sorted(pathlib.Path(raw).rglob("results.log")):
        for line in log.read_text().splitlines():
            if line.startswith("RESULT "):
                rows.append(json.loads(line[7:]))
            elif line.startswith("ERROR "):
                errors.append(json.loads(line[6:]))
        cpus = {}
        for line in log.read_text().splitlines():
            if line.startswith("RESULT "):
                j = json.loads(line[7:])
                cpus[j.get("machine")] = f"{j.get('threads')} threads, {j.get('cpu')}"
        for m, d in cpus.items():
            machines[f"{log.parent.name} (machine {m})"] = d
    return rows, errors, machines


def main():
    raw = sys.argv[1]
    out_json = sys.argv[sys.argv.index("--json") + 1] if "--json" in sys.argv else None
    rows, errors, machines = load(raw)
    cells = collections.defaultdict(list)
    for r in rows:
        cells[(r.get("config") or r["impl"], r["workload"])].append(r)
    configs = [c for c in CONFIG_ORDER if any(k[0] == c for k in cells)]
    configs += sorted({k[0] for k in cells} - set(configs))

    # Per (machine, pass) throughput, for same-hardware ratios.
    by_run = {(r.get("config") or r["impl"], r["workload"], r.get("machine"), r.get("pass")): r["ops_per_s"] for r in rows}

    agg = {}
    for (cfg, w), rs in cells.items():
        ops = [r["ops_per_s"] for r in rs]
        a = {
            "ops_per_s": statistics.median(ops),
            "min": min(ops),
            "max": max(ops),
            "runs": len(rs),
            # Orleans' informational version carries ". Commit Hash: ...".
            "version": rs[0].get("version", "").split(". Commit")[0].split(" ")[0],
            "params": rs[0].get("params", {}),
        }
        ratios = []
        for r in rs:
            base = by_run.get(("sieveplate", w, r.get("machine"), r.get("pass")))
            if base:
                ratios.append(r["ops_per_s"] / base)
        a["ratio"] = statistics.median(ratios) if ratios else None
        a["ratio_min"] = min(ratios) if ratios else None
        a["ratio_max"] = max(ratios) if ratios else None
        for k, _ in EXTRA.get(w, []):
            vals = [r[k] for r in rs if k in r and r[k] == r[k]]
            a[k] = statistics.median(vals) if vals else None
        agg[(cfg, w)] = a

    print("## Actor workloads: Sieveplate vs Kameo, Ractor, Actix, Orleans\n")
    if machines:
        print("Machines (each ran every configuration, interleaved):\n")
        for m, d in sorted(machines.items()):
            print(f"- {m}: {d}")
        print()
    vers = {}
    for (cfg, w), a in agg.items():
        vers.setdefault(cfg, a["version"])
    print("Versions: " + ", ".join(f"{c} {vers[c]}" for c in configs if c in vers) + "\n")
    print("Each cell: median over every machine × pass (each itself the median of 5 timed "
          "iterations after 1 warmup); the bracket is the lowest–highest of those medians. "
          "`× sieveplate` is that row's throughput divided by the default Sieveplate row "
          "(above 1 = faster than Sieveplate), computed on the same machine and pass and then "
          "the median taken; the bracket after it is the lowest–highest of those ratios.\n")

    for w in WORKLOADS:
        present = [c for c in configs if (c, w) in agg]
        if not present:
            continue
        p = agg[(present[0], w)]["params"]
        print(f"### {w} ({', '.join(f'{k}={v:,}' if isinstance(v, int) else f'{k}={v}' for k, v in p.items())})\n")
        ex = EXTRA.get(w, [])
        print("| config | " + UNIT[w] + " | range | × sieveplate | " + " | ".join(h for _, h in ex) + " |")
        print("|---|---|---|---|" + "---|" * len(ex))
        for c in present:
            a = agg[(c, w)]
            ratio = (f"{a['ratio']:.2f}× ({a['ratio_min']:.2f}–{a['ratio_max']:.2f})"
                     if a.get("ratio") is not None else "—")
            extras = " | ".join(fmt(a.get(k)) for k, _ in ex)
            print(f"| {c} | {fmt(a['ops_per_s'])} | {fmt(a['min'])}–{fmt(a['max'])} | {ratio} | {extras} |")
        print()

    if errors:
        print("### Errors\n")
        for e in errors:
            print(f"- {e.get('config') or e['impl']} {e['workload']} (machine {e.get('machine')}): {e['error']}")
        print()

    if out_json:
        pathlib.Path(out_json).write_text(json.dumps(
            {f"{c}/{w}": a for (c, w), a in sorted(agg.items())}, indent=1, sort_keys=True))


if __name__ == "__main__":
    main()
