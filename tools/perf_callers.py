#!/usr/bin/env python3
"""Who calls the hot leaf symbols of a `perf record -g` profile.

Reads `perf script` text on stdin. For every sample whose leaf frame matches
one of the patterns given as arguments, walks up the stack and records the
first frames that belong to the profiled program (skipping libc, kernel
and runtime glue), then prints the most common caller chains per pattern
with their share of all samples.

    perf script -i x.data | tools/perf_callers.py futex_wake lll_lock
"""
import collections
import re
import sys

SKIP = re.compile(
    r"\[unknown\]|libc\.so|kernel|vdso|::poll|catch_unwind|call_once|"
    r"poll_future|poll_inner|with_mut|budget|run_task|<tokio::runtime|"
    r"tokio::runtime::task|std::sys::backtrace|thread_start|clone3|start_thread"
)


def samples(stream):
    cur = []
    for line in stream:
        line = line.rstrip("\n")
        if not line.strip():
            if cur:
                yield cur
            cur = []
            continue
        if line.startswith((" ", "\t")):
            parts = line.strip().split(None, 1)
            if len(parts) == 2:
                cur.append(parts[1])
        else:
            cur = []
    if cur:
        yield cur


def main():
    pats = sys.argv[1:]
    total = 0
    hits = {p: collections.Counter() for p in pats}
    for frames in samples(sys.stdin):
        total += 1
        leaf = frames[0]
        for p in pats:
            if p in leaf:
                chain = [f for f in frames[1:] if not SKIP.search(f)][:3]
                chain = [re.sub(r"\s*\(.*\)$", "", f)[:90] for f in chain]
                hits[p][" <- ".join(chain) or "(no program frame)"] += 1
                break
    for p in pats:
        n = sum(hits[p].values())
        print(f"== {p}: {100.0 * n / max(total, 1):.2f}% of samples")
        for chain, c in hits[p].most_common(12):
            print(f"  {100.0 * c / max(total, 1):5.2f}%  {chain}")


if __name__ == "__main__":
    main()
