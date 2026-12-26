"""The app the tests run. Every promise of the kit has a cell here."""

import asyncio
import os
import socket
import time
from pathlib import Path

from sieveplate import App, Cell, Refused, call_id, message

app = App("kit-tests")


@app.outside
def ask_model(prompt: str) -> dict:
    return {"text": prompt.upper(), "call_id": call_id(), "pid": os.getpid()}


@app.outside
def join(words: list) -> str:
    return " ".join(words)


@app.outside
async def ask_async(prompt: str) -> str:
    await asyncio.sleep(0.01)
    return prompt[::-1]


@app.outside(timeout=0.5)
def slow(seconds: float) -> str:
    time.sleep(seconds)
    return "done"


@app.outside
def broken() -> None:
    raise ValueError("the model is down")


@app.outside
def note(path: str, line: str, pause: float = 0) -> None:
    """Leaves a trace outside, so tests can see if and how often it ran.
    Only the first run pauses."""
    with open(path, "a") as f:
        first = f.tell() == 0
        f.write(line + "\n")
    if first:
        time.sleep(pause)


@app.cell
class Account(Cell):
    balance: int = 0
    log: list = []

    @message
    def deposit(self, amount: int) -> int:
        self.balance += amount
        self.log.append(amount)
        return self.balance

    @message
    def withdraw(self, amount: int) -> int:
        self.log.append(-amount)
        self.balance -= amount
        if self.balance < 0:
            raise Refused("insufficient funds")
        return self.balance

    @message
    def read(self) -> dict:
        return {"balance": self.balance, "log": self.log, "key": self.key, "caller": self.caller}

    @message
    def bug(self) -> None:
        self.balance = 999
        self.log[0].nothing

    @message
    def hang(self) -> None:
        self.balance = 999
        while True:
            pass

    @message
    def die(self) -> None:
        self.balance = 999
        os._exit(3)

    @message
    def keep(self, value: object) -> object:
        self.log = [value]
        return value

    @message
    def bad_state(self) -> None:
        self.log.append({1, 2})

    def reset(self) -> None:
        self.balance = 0


@app.cell(may_run=[ask_model, ask_async, join, slow, broken, note], may_message=[Account, "Agent/helper"])
class Agent(Cell):
    history: list = []

    @message
    def ask(self, text: str):
        self.history.append(["user", text])
        return self.run(ask_model, text).and_then(self.answered)

    def answered(self, reply: dict) -> dict:
        self.history.append(["model", reply["text"]])
        return {"text": reply["text"], "call_id": reply["call_id"], "from": self.caller}

    @message
    def ask_then_change(self):
        words = ["now"]
        later = self.run(join, words)
        words[0] = "later"
        return later

    @message
    def ask_direct(self, text: str):
        return self.run(ask_async, text)

    @message
    def two_steps(self, text: str):
        return self.run(ask_async, text).and_then(self.second)

    def second(self, reply: str):
        return self.run(ask_async, reply + "!").and_then(self.third)

    def third(self, reply: str) -> str:
        self.history.append(reply)
        return reply

    @message
    def try_broken(self, handle: bool = False):
        later = self.run(broken)
        return later.and_then(self.answered).or_else(self.gave_up) if handle else later

    def gave_up(self, why: str, amount: int = 0) -> str:
        self.history.append(why)
        return f"handled: {why}" + (f" for {amount}" if amount else "")

    @message
    def too_slow(self):
        return self.run(slow, 3)

    @message
    def note_then_fail(self, path: str) -> None:
        self.run(note, path, "must never be written")
        self.cell(Account, "victim").deposit(1000)
        raise Refused("changed my mind")

    @message
    def note(self, path: str, line: str, pause: float = 0):
        return self.run(note, path, line, pause).and_then(self.noted)

    def noted(self, _: None) -> int:
        self.history.append("noted")
        return len(self.history)

    @message
    def pay(self, to: str, amount: int):
        return self.cell(Account, to).deposit(amount).and_then(self.paid)

    def paid(self, balance: int) -> str:
        self.history.append(["paid", self.caller, balance])
        return f"{self.caller} now has {balance}"

    @message
    def charge(self, whom: str, amount: int):
        return self.cell(Account, whom).withdraw(amount).and_then(self.paid).or_else(self.gave_up, amount)

    @message
    def delegate(self, text: str):
        """Another agent's answer, which itself needs a model, is my answer."""
        return self.cell(Agent, "helper").ask(text).and_then(self.third)

    @message
    def delegate_note(self, path: str, pause: float):
        return self.cell(Agent, "helper").note(path, "tried", pause).and_then(self.third)

    @message
    def many(self, n: int) -> None:
        for i in range(n):
            self.cell(Account, "ordered").deposit(i)

    @message
    def remind(self, seconds: float):
        return self.after(seconds, self.third, "ding")

    @message
    def not_allowed(self) -> None:
        self.history.append("not allowed")
        self.cell(Agent, "stranger").ask("hi")

    @message
    def reach_inside(self) -> None:
        self.cell(Account, "alice").reset()

    @message
    def read(self) -> list:
        return self.history


@app.cell(may_message=[Account])
class Batches(Cell):
    n: int = 0

    @message
    def ten(self, to: str = "sink") -> int:
        for _ in range(10):
            self.cell(Account, to).deposit(self.n)
            self.n += 1
        return self.n

    @message
    def sent(self) -> int:
        return self.n


@app.cell
class Snoop(Cell):
    """Handlers that try what a locked-down worker must not manage."""

    tries: int = 0

    @message
    def run_model(self):
        self.tries += 1
        return self.run(ask_model, "please")

    @message
    def call_directly(self) -> object:
        return ask_model("please")

    @message
    def network(self, port: int) -> str:
        with socket.create_connection(("127.0.0.1", port), 2):
            return "connected"

    @message
    def write(self, path: str) -> str:
        Path(path).write_text("x")
        return "written"

    @message
    def signal(self, pid: int) -> None:
        os.kill(os.getpid(), 0)  # itself: fine
        os.kill(pid, 0)

    @message
    def look(self, path: str) -> str:
        return Path(path).read_text()[:20]

    @message
    def environment(self) -> list:
        return sorted(os.environ)

    @message
    def other_environment(self) -> list:
        """Secrets of the outside process, through /proc."""
        found = []
        for p in Path("/proc").iterdir():
            if p.name.isdigit() and int(p.name) != os.getpid():
                try:
                    (p / "environ").read_bytes()
                    found.append(p.name)
                except OSError:
                    pass
        return found
