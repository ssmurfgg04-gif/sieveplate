"""Several `sieve kit run` hosts that share one app's cells."""

import os
import random
import signal
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from app import Account, Agent, Batches, app
from test_kit import fails, until

from sieveplate import CellError

# How soon a dead machine is given up. By default it is 10 seconds; tests that
# kill none leave it at that, so that a slow test machine is not taken for one.
FAST = ["--lease-ttl-ms", "1500", "--loss-hold-ms", "700"]


class Machines:
    """Hosts of one cluster, each started like a developer would."""

    def __init__(self, tmp_path):
        self.dir, self.n, self.all = tmp_path, 0, []
        self.lock = threading.Lock()
        s3 = os.environ.get("KIT_CLUSTER")  # e.g. s3:kits
        self.store = f"{s3}-{uuid.uuid4().hex}" if s3 else f"fs:{tmp_path / 'store'}"

    def start(self, times=FAST):
        self.n += 1
        name = f"m{self.n}"
        cluster = ["--cluster", self.store, "--node", name]
        host = app.running(*cluster, *times, data=str(self.dir / name))
        client = host.__enter__()
        client.host = host
        with self.lock:
            self.all.append(client)
        return client

    def some(self, rng=random):
        with self.lock:
            return rng.choice(self.all)

    def kill(self, client):
        client.process.send_signal(signal.SIGKILL)
        with self.lock:
            self.all.remove(client)
        client.host.__exit__(None, None, None)

    def stop(self, client):
        with self.lock:
            self.all.remove(client)
        client.host.__exit__(None, None, None)


@pytest.fixture
def machines(tmp_path):
    m = Machines(tmp_path)
    yield m
    for c in list(m.all):
        m.stop(c)


def patient(f, limit=40.0):
    """The answer, however long the machines need to sort themselves out."""
    end = time.monotonic() + limit
    while True:
        try:
            return f()
        except CellError as e:
            assert e.code in ("unavailable", "timeout") and time.monotonic() < end, repr(e)
            time.sleep(0.05)


def test_any_machine_answers_for_any_cell(machines):
    a, b = machines.start([]), machines.start([])
    with ThreadPoolExecutor(10) as p:
        list(p.map(lambda i: [a, b][i % 2].cell(Account, f"k{i % 20}").deposit(1), range(200)))
    for c in (a, b):
        assert [c.cell(Account, f"k{i}").read()["balance"] for i in range(20)] == [10] * 20
    # Chains that cross cells, outside functions and timers, from both ends.
    for c in (a, b):
        for i in range(10):
            g = c.cell(Agent, f"g{i}")
            assert g.pay(f"k{i}", 1).startswith(f"Account/k{i} now has 1")
            assert g.charge(f"k{i}", 500) == "handled: insufficient funds for 500"
            assert g.delegate("yo")["text"] == "YO"
            assert g.two_steps("abc") == "!abc"
            assert g.remind(0.01) == "ding"
        with fails("unknown", "no message 'nope'"):
            c.cell(Account, "k1").nope()
    # One leaves in good order: the other has everything at once.
    machines.stop(a)
    t = time.monotonic()
    with ThreadPoolExecutor(10) as p:
        got = list(p.map(lambda i: patient(b.cell(Account, f"k{i}").read)["balance"], range(20)))
    assert got == [12] * 10 + [10] * 10
    assert time.monotonic() - t < 10


def test_moves_do_not_repeat_an_outside_call(machines, tmp_path):
    a = machines.start([])
    files = [tmp_path / f"n{i}" for i in range(12)]
    with ThreadPoolExecutor(12) as p:
        calls = [p.submit(a.cell(Agent, f"a{i}").note, str(f), "ran", 3) for i, f in enumerate(files)]
        until(lambda: sum(f.exists() for f in files), lambda n: n == 12)
        # Another machine joins and would like half of the cells.
        b = machines.start([])
        for i in range(12):
            b.cell(Agent, f"other{i}").note(str(tmp_path / f"o{i}"), "ran")
        assert [c.result() for c in calls] == [1] * 12
        time.sleep(2)
    assert [f.read_text() for f in files] == ["ran\n"] * 12
    assert [b.cell(Agent, f"a{i}").read() for i in range(12)] == [["noted"]] * 12


def under_load(machines, disturb, rounds):
    """Batches of ten messages from several cells to one, over all machines,
    while `disturb` does something to one of them after another. Every batch a
    sender saved arrives whole, once and in order, and every batch a caller
    got an answer for is saved."""
    rng = random.Random(int(os.environ.get("KIT_SEED", 0)))
    senders = [f"b{i}" for i in range(4)]
    answered, stop = dict.fromkeys(senders, 0), threading.Event()
    for _ in range(3):
        machines.start()

    def load(key):
        mine = random.Random(f"{key}{os.environ.get('KIT_SEED')}")
        while not stop.is_set():
            try:
                machines.some(mine).cell(Batches, key).ten(f"sink-{key}")
                answered[key] += 1
            except CellError as e:
                assert e.code in ("unavailable", "timeout"), repr(e)
            time.sleep(0.05)

    threads = [threading.Thread(target=load, args=(k,)) for k in senders]
    for t in threads:
        t.start()
    for _ in range(rounds):
        before = dict(answered)
        until(lambda: dict(answered), lambda n: all(n[k] >= before[k] + 3 for k in senders), 40)
        time.sleep(rng.uniform(0, 0.4))
        disturb(rng)
    until(lambda: dict(answered), lambda n: all(n[k] >= before[k] + 6 for k in senders), 40)
    stop.set()
    for t in threads:
        t.join()
    c = machines.some(rng)
    for k in senders:
        saved = patient(c.cell(Batches, k).sent)
        assert saved >= 10 * answered[k] >= 60
        sink = c.cell(Account, f"sink-{k}")
        got = until(lambda: patient(sink.read), lambda r: len(r["log"]) >= saved, 40)["log"]
        assert got == list(range(saved)), k


def test_killed_machines_lose_and_repeat_nothing(machines):
    def kill(rng):
        machines.kill(machines.some(rng))
        machines.start()

    under_load(machines, kill, 4)


def test_machines_that_stand_still_lose_and_repeat_nothing(machines):
    """For about as long as their claim lasts: some go on with it afterwards,
    others find that their cells have gone."""

    def freeze(rng):
        c = machines.some(rng)
        c.process.send_signal(signal.SIGSTOP)
        time.sleep(rng.uniform(1.3, 1.9))
        c.process.send_signal(signal.SIGCONT)

    under_load(machines, freeze, 6)


def test_an_answer_finds_its_way_past_a_killed_machine(machines, tmp_path):
    """`boss` waits for `helper`, which waits for something outside. Whoever
    of the two machines dies, the answer arrives in the end, once."""
    a, b = machines.start(), machines.start()
    bosses = [f"boss{i}" for i in range(6)]
    f = tmp_path / "n"

    def ask(key):
        try:
            a.cell(Agent, key).delegate_note(str(f), 2)
        except CellError:
            pass  # its machine is gone

    with ThreadPoolExecutor(6) as p:
        list(p.map(lambda k: a.cell(Agent, k).read(), bosses))
        calls = [p.submit(ask, k) for k in bosses]
        # Once every boss has asked: what is not saved yet dies with its machine.
        until(lambda: f.exists() and f.read_text().count("\n"), lambda n: n >= 6)
        machines.kill(a)
        for c in calls:
            c.result()
    for k in bosses:
        r = until(lambda: patient(b.cell(Agent, k).read), bool, 60)
        assert len(r) == 1 and isinstance(r[0], int), r
    assert patient(b.cell(Agent, "helper").read).count("noted") == 6


def test_machines_talk_https(machines, monkeypatch, tmp_path, capfd):
    make = Path(__file__).parents[3] / "deploy" / "make-certs.sh"
    for name in ("ours", "other"):
        subprocess.run([make, tmp_path / name, "127.0.0.1"], check=True, capture_output=True)
    ours, other = tmp_path / "ours", tmp_path / "other"
    monkeypatch.setenv("SIEVE_API_TLS_CERT", str(ours / "127.0.0.1.pem"))
    monkeypatch.setenv("SIEVE_API_TLS_KEY", str(ours / "127.0.0.1.key"))
    monkeypatch.setenv("SSL_CERT_FILE", str(ours / "ca.pem"))
    monkeypatch.setenv("SIEVE_PEER_CA_FILE", str(ours / "ca.pem"))
    a, b = machines.start(), machines.start()
    assert a.url.startswith("https://")
    for i in range(12):
        [a, b][i % 2].cell(Account, f"k{i}").deposit(1)
        assert [a, b][i % 2].cell(Agent, "g").pay(f"k{i}", 1).startswith(f"Account/k{i} now has 2")
    assert all(b.cell(Account, f"k{i}").read()["balance"] == 2 for i in range(12))
    # An address that says http, although nothing answers there.
    monkeypatch.setenv("SIEVE_API_URL", "http://127.0.0.1:1")
    with pytest.raises(RuntimeError):
        machines.start()
    assert "speaks https:// only" in capfd.readouterr().err
    monkeypatch.delenv("SIEVE_API_URL")
    # One that trusts neither: it gets none of their cells, nor through to them.
    monkeypatch.setenv("SIEVE_PEER_CA_FILE", str(other / "ca.pem"))
    c = machines.start()
    with fails("unavailable", "certificate"):
        c.cell(Account, "k0").read()


def test_data_of_one_machine_is_not_taken_for_a_clusters(tmp_path, capfd):
    data = str(tmp_path / "d")
    store = ["--cluster", f"fs:{tmp_path / 's'}", "--node", "m1"]
    with app.running(data=data) as c:
        c.cell(Account, "a").deposit(1)
    with pytest.raises(RuntimeError), app.running(*store, data=data):
        pass
    assert "has cells of a machine on its own" in capfd.readouterr().err
    with app.running(*store, data=data + "2"):
        pass
    with pytest.raises(RuntimeError), app.running(data=data + "2"):
        pass
    assert "belongs to a machine in a cluster" in capfd.readouterr().err
    with pytest.raises(RuntimeError), app.running(*store[:2]):
        pass
    assert "--node or SIEVE_NODE" in capfd.readouterr().err
