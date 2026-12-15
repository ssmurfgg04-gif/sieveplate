#!/usr/bin/env python3
"""Enforce the durability contract on `sieveplate-validate` RESULT lines.

Usage: check_probes.py results.txt
Exit 1 if any invariant is violated. Prints a one-line verdict per probe."""
import json, sys

def load(path):
    out = []
    for line in open(path):
        if line.startswith("RESULT "):
            out.append(json.loads(line[7:]))
    return out

rows = load(sys.argv[1])
bad = 0
def check(name, ok, detail):
    global bad
    print(f"  {'PASS' if ok else 'FAIL'}  {name}: {detail}")
    if not ok:
        bad += 1

seen = {r["test"] for r in rows}
for need in ("torn_object_heal", "eventlog_two_openers", "gc_vs_concurrent_put", "sigkill_recovery"):
    check(f"probe ran: {need}", need in seen, "present" if need in seen else "MISSING")

for r in rows:
    t = r["test"]
    if t == "torn_object_heal":
        check("torn object is healed by put()", r["healed"] is True, r["get_after_reput"])
    elif t == "eventlog_two_openers":
        check("second EventLog opener refused", r["second_open"] == "refused", r["second_open"])
        check("log still opens + verifies afterwards", r["after"] == "chain ok", r["after"])
    elif t == "gc_vs_concurrent_put":
        check("gc never fails a concurrent put", r["put_calls_failed_by_gc"] == 0, str(r["put_calls_failed_by_gc"]))
        check("gc never deletes an object it was told is reachable", r["reachable_deleted_by_its_own_gc"] == 0,
              f'{r["reachable_deleted_by_its_own_gc"]} violations over {r["gc_runs"]} gc runs')
    elif t == "sigkill_recovery":
        for k in ("missing_objects", "corrupt_objects", "missing_events", "chain_verify_failures", "eventlog_open_failures"):
            check(f"sigkill: {k} == 0", r[k] == 0, str(r[k]))
sys.exit(1 if bad else 0)
