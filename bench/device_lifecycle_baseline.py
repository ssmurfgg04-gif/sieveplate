import json
import os
import pathlib
import shutil
import sqlite3
import sys
import tempfile
import time


def rss_kb():
    try:
        for line in open("/proc/self/status"):
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except Exception:
        pass
    return 0


def dir_bytes(p):
    root = pathlib.Path(p)
    return sum(f.stat().st_size for f in root.rglob("*") if f.is_file())


class Dev:
    __slots__ = ("counter", "last_seen", "status")

    def __init__(self, counter=0, last_seen=0, status="ok"):
        self.counter = counter
        self.last_seen = last_seen
        self.status = status

    def handle(self, msg_value, ts):
        # device state + message handling
        self.counter += msg_value
        self.last_seen = ts
        if self.counter % 100 == 0:
            self.status = "warm"
        else:
            self.status = "ok"


def run_sqlite_actor(n, msg_n):
    d = tempfile.mkdtemp(prefix="py-fleet-")
    path = os.path.join(d, "fleet.db")
    con = sqlite3.connect(path)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute(
        "CREATE TABLE devices(id INTEGER PRIMARY KEY, counter INTEGER NOT NULL, last_seen INTEGER NOT NULL, status TEXT NOT NULL)"
    )
    con.commit()

    t0 = time.time()
    active = {}
    rows = []
    for i in range(n):
        active[i] = Dev()
        rows.append((i, 0, 0, "ok"))
    con.executemany("INSERT INTO devices(id,counter,last_seen,status) VALUES(?,?,?,?)", rows)
    con.commit()
    create_ms = int((time.time() - t0) * 1000)
    rss_create = rss_kb()
    store_create = dir_bytes(d)

    t1 = time.time()
    for i in range(msg_n):
        active[i].handle(1, i)
    con.executemany(
        "UPDATE devices SET counter=?,last_seen=?,status=? WHERE id=?",
        [(active[i].counter, active[i].last_seen, active[i].status, i) for i in range(msg_n)],
    )
    con.commit()
    msg_ms = int((time.time() - t1) * 1000)

    # sleep: persist all state, drop in-memory objects
    t2 = time.time()
    con.executemany(
        "INSERT OR REPLACE INTO devices(id,counter,last_seen,status) VALUES(?,?,?,?)",
        [(i, d.counter, d.last_seen, d.status) for i, d in active.items()],
    )
    con.commit()
    active.clear()
    con.close()
    evict_ms = int((time.time() - t2) * 1000)
    rss_sleep = rss_kb()
    store_sleep = dir_bytes(d)

    # wake: reload selected devices and handle one message
    t3 = time.time()
    con = sqlite3.connect(path)
    active = {}
    for i in range(msg_n):
        row = con.execute(
            "SELECT counter,last_seen,status FROM devices WHERE id=?", (i,)
        ).fetchone()
        dev = Dev(row[0], row[1], row[2])
        dev.handle(1, msg_n + i)
        active[i] = dev
    wake_ms = int((time.time() - t3) * 1000)
    rss_wake = rss_kb()
    con.close()
    shutil.rmtree(d, ignore_errors=True)

    return {
        "engine": "python_actor_sqlite",
        "n": n,
        "msg_n": msg_n,
        "create_ms": create_ms,
        "create_per_s": n * 1000 / max(create_ms, 1),
        "msg_ms": msg_ms,
        "msg_per_s": msg_n * 1000 / max(msg_ms, 1),
        "evict_ms": evict_ms,
        "wake_n": msg_n,
        "wake_ms": wake_ms,
        "wake_per_s": msg_n * 1000 / max(wake_ms, 1),
        "rss_create_kb": rss_create,
        "rss_sleep_kb": rss_sleep,
        "rss_wake_kb": rss_wake,
        "store_create_bytes": store_create,
        "store_evict_bytes": store_sleep,
        "note": "Python in-memory actors + SQLite persistence. Includes state+message+sleep/wake. No isolation/caps/runtime scheduler.",
    }


def main():
    engine = sys.argv[1] if len(sys.argv) > 1 else "sqlite_actor"
    n = int(sys.argv[2]) if len(sys.argv) > 2 else 10000
    msg_n = min(n, int(sys.argv[3]) if len(sys.argv) > 3 else 100000)
    if engine == "sqlite_actor":
        print("RESULT " + json.dumps(run_sqlite_actor(n, msg_n)))
    else:
        raise SystemExit(f"unknown engine: {engine}")


if __name__ == "__main__":
    main()
