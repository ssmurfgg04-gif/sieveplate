#!/usr/bin/env python3
"""What a message costs in `sieve kit run`, alone and in a cluster.

SIEVE_BIN=... PYTHONPATH=kits/python/src:kits/python/tests \\
    scripts/kit-cluster-bench.py [store prefix, e.g. s3:bench]
Everything runs on this one computer: a machine more adds no power here.
"""

import statistics
import sys
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from app import Account, Batches, app

store = sys.argv[1] if len(sys.argv) > 1 else f"fs:{tempfile.mkdtemp()}/store"


def measure(label, hosts):
    keys = [f"k{i}" for i in range(60)]
    for i, k in enumerate(keys):
        hosts[i % len(hosts)].cell(Account, k).deposit(1)
    time.sleep(5)  # until the cells are shared out

    def one(i):
        t = time.perf_counter()
        hosts[0].cell(Account, keys[i % len(keys)]).deposit(1)
        return 1000 * (time.perf_counter() - t)

    waits = statistics.quantiles(map(one, range(600)), n=100)
    n, per = 48, 100
    t = time.perf_counter()
    with ThreadPoolExecutor(n) as pool:
        list(pool.map(lambda j: [hosts[j % len(hosts)].cell(Account, f"w{j}").deposit(1) for _ in range(per)], range(n)))
    rate = n * per / (time.perf_counter() - t)
    t = time.perf_counter()
    for _ in range(50):
        hosts[0].cell(Batches, "b").ten("sink")
    while len(hosts[0].cell(Account, "sink").read()["log"]) < 500:
        time.sleep(0.02)
    pair = 500 / (time.perf_counter() - t)
    print(f"| {label} | {waits[49]:.1f} / {waits[98]:.1f} | {rate:,.0f} | {pair:,.0f} |", flush=True)


def cluster(n):
    it = f"{store}-{uuid.uuid4().hex[:8]}"
    d = tempfile.mkdtemp()
    ctx = [app.running("--cluster", it, "--node", f"m{i}", data=f"{d}/m{i}") for i in range(n)]
    hosts = [c.__enter__() for c in ctx]
    try:
        measure(f"cluster of {n}", hosts)
    finally:
        for c in ctx:
            c.__exit__(None, None, None)


print("| host | one client, answer after p50 / p99 ms | 48 clients, messages/s | one cell to one other, messages/s |")
print("|---|---|---|---|")
with app.running() as alone:
    measure("alone", [alone])
for n in (1, 2, 4):
    cluster(n)
