import json
import os
import random
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from app import Account, Agent, Batches, Snoop, app

from sieveplate import App, Cell, CellError, Refused, connect, message


@pytest.fixture(scope="module", params=["alone", "in a cluster"])
def run(request, tmp_path_factory):
    store = f"fs:{tmp_path_factory.mktemp('store')}"
    cluster = [] if request.param == "alone" else ["--cluster", store, "--node", "m1"]
    with app.running("--turn-timeout-ms", "1500", *cluster) as client:
        yield client


def until(f, ok, limit=15.0):
    """Wait for it, as long as there is progress: `limit` seconds without
    any is a failure, a slow machine is not."""
    last, end = None, 0.0
    while True:
        v = f()
        if ok(v):
            return v
        if v != last:
            last, end = v, time.monotonic() + limit
        assert time.monotonic() < end, f"still {str(v)[:300]}"
        time.sleep(0.02)


def fails(code, match):
    class Check:
        def __enter__(self):
            self.r = pytest.raises(CellError, match=match)
            self.e = self.r.__enter__()

        def __exit__(self, *a):
            self.r.__exit__(*a)
            assert self.e.value.code == code
            return True

    return Check()


# --- undo -----------------------------------------------------------------


def test_a_refused_message_is_undone(run):
    a = run.cell(Account, "alice")
    assert a.deposit(100) == 100
    with pytest.raises(Refused, match="insufficient funds"):
        a.withdraw(500)
    assert a.read() == {"balance": 100, "log": [100], "key": "alice", "caller": "client"}
    assert a.withdraw(amount=30) == 70


def test_bugs_hangs_and_crashes_are_undone(run):
    a = run.cell(Account, "bugs")
    a.deposit(1)
    with fails("failed", r"AttributeError.*app\.py:\d+"):
        a.bug()
    with fails("failed", r"self\.log\[1\] is a set"):
        a.bad_state()
    with fails("crashed", "no answer after 1500 ms"):
        a.hang()
    with fails("crashed", "stopped"):
        a.die()
    assert a.read()["balance"] == 1


def test_default_state_is_never_shared(run):
    run.cell(Account, "d1").deposit(1)
    assert run.cell(Account, "d2").read()["log"] == []


# --- values and names -----------------------------------------------------


@pytest.mark.parametrize("key", ["a@b.com", "../../etc", "ünï cødé/1", "%2F"])
def test_any_key(run, key):
    assert run.cell(Account, key).deposit(1) == 1
    assert run.cell(Account, key).read()["key"] == key


def test_values_come_back_as_they_went_in(run):
    v = {"a": [1, 1.5, None, True, "ü\n\u2028"], "big": 10**40, "neg": -(10**30)}
    assert run.cell(Account, "keep").keep(v) == v
    assert run.cell(Account, "keep").read()["log"] == [v]


def test_wrong_arguments(run):
    with fails("invalid", "missing a required argument: 'amount'"):
        run.cell(Account, "alice").deposit()
    with fails("invalid", "unexpected keyword"):
        run.cell(Account, "alice").deposit(1, tip=2)
    with fails("invalid", "too long"):
        run.cell(Account, "x" * 300).read()


# --- outside calls, other cells, timers -------------------------------------


def test_outside_calls_answer_through_the_cell(run):
    g = run.cell(Agent, "one")
    r = g.ask("hi")
    assert (r["text"], r["from"]) == ("HI", "outside:ask_model")
    assert len(r["call_id"]) > 8
    assert g.ask_direct("abc") == "cba"
    assert g.ask_then_change() == "now"
    assert g.two_steps("abc") == "!abc"
    assert g.read() == [["user", "hi"], ["model", "HI"], "!abc"]


def test_outside_failures(run):
    g = run.cell(Agent, "two")
    with fails("failed", r"ValueError: the model is down \(app\.py:\d+\)"):
        g.try_broken()
    assert g.try_broken(handle=True).startswith("handled: ValueError")
    with fails("timeout", "500 ms"):
        g.too_slow()


def test_a_failed_message_starts_nothing(run, tmp_path):
    never, ok = tmp_path / "never", tmp_path / "ok"
    with pytest.raises(Refused):
        run.cell(Agent, "three").note_then_fail(str(never))
    run.cell(Agent, "three").note(str(ok), "ok")
    assert ok.read_text() == "ok\n"
    assert not never.exists()
    assert run.cell(Account, "victim").read()["balance"] == 0


def test_cells_work_together(run):
    g = run.cell(Agent, "four")
    assert g.pay("bob", 5) == "Account/bob now has 5"
    assert g.charge("bob", 50) == "handled: insufficient funds for 50"
    assert run.cell(Account, "bob").read()["balance"] == 5
    assert g.delegate("yo")["text"] == "YO"
    assert g.remind(0.05) == "ding"


def test_messages_arrive_once_and_in_order(run):
    run.cell(Agent, "five").many(40)
    r = until(run.cell(Account, "ordered").read, lambda r: len(r["log"]) >= 40)
    assert r["log"] == list(range(40))


def test_oneway(run):
    assert run.cell(Account, "ow", oneway=True).deposit(3) is None
    until(run.cell(Account, "ow").read, lambda r: r["balance"] == 3)
    with fails("unknown", "no message 'nope'"):
        run.cell(Account, "ow", oneway=True).nope()


def test_many_callers_lose_nothing(run):
    with ThreadPoolExecutor(20) as p:
        list(p.map(lambda i: run.cell(Account, f"p{i % 5}").deposit(1), range(200)))
    assert [run.cell(Account, f"p{i}").read()["balance"] for i in range(5)] == [40] * 5


# --- permissions ------------------------------------------------------------


def test_a_cell_can_do_only_what_it_was_given(run):
    g = run.cell(Agent, "six")
    with fails("denied", "not allowed to message Agent/stranger"):
        g.not_allowed()
    with fails("unknown", "no message 'reset'"):
        g.reach_inside()
    assert g.read() == []
    s = run.cell(Snoop, "s")
    with fails("denied", "Snoop is not allowed to run 'ask_model'"):
        s.run_model()
    with fails("failed", r"use self\.run\(ask_model"):
        s.call_directly()
    with fails("unknown", "internal"):
        run.cell(Account, "alice").reset()
    with fails("unknown", "no cell type Nope"):
        run.cell("Nope", "x").hi()


def test_handler_code_is_locked_down(run, tmp_path):
    s = run.cell(Snoop, "jail")
    with fails("failed", "PermissionError|OSError"):
        s.network(int(run.url.rsplit(":")[-1]))
    with fails("failed", "PermissionError"):
        s.write(str(tmp_path / "w"))
    assert not (tmp_path / "w").exists()
    with fails("failed", "PermissionError"):
        s.signal(run.process.pid)
    secret = Path.home() / f".kit-secret-{os.getpid()}"
    secret.write_text("secret")
    try:
        with fails("failed", "PermissionError"):
            s.look(str(secret))
    finally:
        secret.unlink()
    env = s.environment()
    assert "HOME" not in env and "USER" not in env
    if sys.platform == "linux":
        with fails("failed", "PermissionError"):
            s.other_environment()


def test_web_pages_are_kept_out(run):
    for headers in ({"origin": "https://evil.example"}, {"host": "evil.example"}):
        req = urllib.request.Request(f"{run.url}/v1/cells/Account/alice/deposit", b"[1]", headers)
        with pytest.raises(urllib.error.HTTPError) as e:
            urllib.request.urlopen(req)
        assert e.value.code == 403


def test_token(monkeypatch):
    monkeypatch.setenv("SIEVE_API_TOKEN", "0123456789abcdef-secret")
    with app.running() as c:
        assert c.cell(Account, "a").deposit(1) == 1
        with fails("unauthorized", "token"):
            connect(c.url, "wrong").cell(Account, "a").read()


def test_https(monkeypatch, tmp_path):
    make = Path(__file__).parents[3] / "deploy" / "make-certs.sh"
    for d in ("ours", "other"):
        subprocess.run([make, tmp_path / d, "127.0.0.1"], check=True, stdout=subprocess.DEVNULL)
    ours = tmp_path / "ours"
    monkeypatch.setenv("SIEVE_API_TLS_CERT", str(ours / "127.0.0.1.pem"))
    monkeypatch.setenv("SIEVE_API_TLS_KEY", str(ours / "127.0.0.1.key"))
    monkeypatch.setenv("SSL_CERT_FILE", str(ours / "ca.pem"))
    with app.running() as c:
        assert c.url.startswith("https://127.0.0.1:")
        assert c.cell(Account, "a").deposit(1) == 1
        assert c.cell(Account, "a").deposit(1) == 2
        monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "other" / "ca.pem"))
        with fails("unavailable", "CERTIFICATE_VERIFY_FAILED"):
            connect(c.url).cell(Account, "a").read()
        with fails("unavailable", "not a sieveplate app"):
            connect(c.url.replace("https:", "http:")).cell(Account, "a").read()


# --- restarts -----------------------------------------------------------------


def test_cells_survive_a_stop(tmp_path):
    data = str(tmp_path / "data")
    with app.running(data=data) as c:
        c.cell(Account, "alice").deposit(7)
        c.cell(Agent, "a").note(str(tmp_path / "n"), "once")
    with app.running(data=data) as c:
        assert c.cell(Account, "alice").read()["balance"] == 7
        assert c.cell(Agent, "a").read() == ["noted"]
    assert (tmp_path / "n").read_text() == "once\n"


def test_an_outside_call_cut_off_by_a_crash_runs_again(tmp_path):
    data, f = str(tmp_path / "data"), tmp_path / "n"
    with app.running(data=data) as c:
        t = threading.Thread(target=lambda: _quiet(lambda: c.cell(Agent, "a").note(str(f), "tried", 50)))
        t.start()
        until(f.exists, bool)
        c.process.kill()
        t.join()
    with app.running(data=data) as c:
        until(c.cell(Agent, "a").read, bool)
        assert c.cell(Agent, "a").read() == ["noted"]
    assert f.read_text() == "tried\ntried\n"


def test_a_message_that_waits_long_is_not_repeated_by_a_crash(tmp_path):
    """Its answer is out for minutes, a hundred others come by, the host dies:
    the cell must still know that it has the message."""
    data, f = str(tmp_path / "data"), tmp_path / "n"
    with app.running(data=data) as c:
        t = threading.Thread(target=lambda: _quiet(lambda: c.cell(Agent, "boss").delegate_note(str(f), 50)))
        t.start()
        until(f.exists, bool)
        with ThreadPoolExecutor(20) as ex:
            list(ex.map(lambda i: c.cell(Agent, f"b{i}").delegate("hi"), range(100)))
        c.process.kill()
        t.join()
    with app.running(data=data) as c:
        until(c.cell(Agent, "boss").read, bool)
        time.sleep(0.3)
        assert c.cell(Agent, "helper").read().count("noted") == 1
    # The outside call itself was cut off, so that one runs again.
    assert f.read_text() == "tried\ntried\n"


def _quiet(f):
    try:
        return f()
    except CellError:
        return None


def test_killing_the_host_at_any_moment_loses_and_repeats_nothing(tmp_path):
    """Batches of ten messages from one cell to another, with the host killed
    (SIGKILL) under load. Every batch the sender saved must arrive whole,
    once and in order, and every batch a caller got an answer for is saved."""
    data, rng, answered = str(tmp_path / "data"), random.Random(int(os.environ.get("KIT_SEED", 0))), [0]
    for _ in range(5):
        with app.running(data=data) as c:

            def load():
                while _quiet(lambda: c.cell(Batches, "b").ten()) is not None:
                    answered[0] += 1
                    time.sleep(0.005)

            t = threading.Thread(target=load)
            before = answered[0]
            t.start()
            until(lambda: answered[0], lambda n: n >= before + 5)
            time.sleep(rng.uniform(0, 0.4))
            c.process.send_signal(signal.SIGKILL)
            t.join()
    with app.running(data=data) as c:
        saved = c.cell(Batches, "b").sent()
        assert saved >= answered[0] >= 25
        got = until(c.cell(Account, "sink").read, lambda r: len(r["log"]) >= saved)["log"]
    assert got == list(range(saved))


# --- mistakes ----------------------------------------------------------------


def test_mistakes_are_explained_when_the_app_loads():
    a = App("x")
    with pytest.raises(TypeError, match="needs a default"):

        class NoDefault(Cell):
            n: int

    with pytest.raises(TypeError, match="handlers are plain functions"):

        class Async(Cell):
            @message
            async def go(self):
                pass

    with pytest.raises(TypeError, match="already has a 'run'"):

        class Taken(Cell):
            @message
            def run(self):
                pass

    with pytest.raises(TypeError, match="not an outside function"):
        a.cell(may_run=[print])(type("B", (Cell,), {}))
    with pytest.raises(TypeError, match="extends Cell"):
        a.cell(int)


def test_undeclared_state_is_refused():
    c = Account._make("k", "client", None)
    with pytest.raises(AttributeError, match="no state called 'balence'"):
        c.balence = 1


def test_an_app_that_does_not_load_says_why(tmp_path, capfd):
    bad = tmp_path / "bad.py"
    bad.write_text("import nope_not_there\n")
    from sieveplate._launch import running

    with pytest.raises(RuntimeError, match="did not start"):
        with running(str(bad), [], None):
            pass
    assert "nope_not_there" in capfd.readouterr().err


def test_command_line(run):
    def sh(*a, **env):
        return subprocess.run([sys.executable, "-m", "sieveplate", *a], capture_output=True, text=True, env={**os.environ, **env})

    ok = sh("call", "Account/cli", "deposit", "5", SIEVEPLATE_URL=run.url)
    assert (ok.returncode, json.loads(ok.stdout)) == (0, 5)
    no = sh("call", "Account/cli", "withdraw", "50", SIEVEPLATE_URL=run.url)
    assert (no.returncode, no.stderr) == (1, "refused: insufficient funds\n")
    assert "there is no file nope.py" in sh("run", "nope.py").stderr
    assert sh().returncode == 2
