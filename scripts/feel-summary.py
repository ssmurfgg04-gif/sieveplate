"""Before/after table from the RESULT lines of feel-ab.yml."""
import collections
import json
import statistics
import sys

rows = collections.defaultdict(list)
for line in open(sys.argv[1]):
    who, js = line.split(" ", 1)
    r = json.loads(js)
    for f in ("p50_ms", "p99_ms", "per_s", "start_ms", "recover_ms", "ready_ms"):
        if f in r:
            key = (r["case"], r["state"], r.get("round", ""), f)
            rows[key, who].append(r[f])
print("| case | state | round | number | before | after | after / before |")
print("|---|---|---|---|---|---|---|")
for k in dict.fromkeys(k for k, _ in rows):
    b, a = (rows.get((k, w)) for w in ("before", "after"))
    if not a or not b:
        continue
    b, a = statistics.median(b), statistics.median(a)
    print("| " + " | ".join(map(str, k)) + f" | {b:,.6g} | {a:,.6g} | {a / b if b else 0:.2f}x |")
