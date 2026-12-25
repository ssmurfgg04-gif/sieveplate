# sieveplate for Python

Cells for AI agents and other things that must not lose or corrupt their
work. A cell is a class with state. Each message to it either succeeds and is
on disk, or fails and never happened.

## Install

<!-- When 0.1.0 is on PyPI, replace this section with:
pip install sieveplate        # Linux or macOS, Python 3.10+; no Rust needed
-->
Not on PyPI yet, so for now you build it from source. That takes Linux or
macOS, Python 3.10+, git, a C compiler and [Rust](https://rustup.rs):

```bash
# the sieve program, which runs your cells; the slow part, a few minutes
cargo install --locked --no-default-features \
  --git https://github.com/ssmurfgg04-gif/sieveplate sieveplate-ctl
# the Python package
pip install "sieveplate @ git+https://github.com/ssmurfgg04-gif/sieveplate#subdirectory=kits/python"
```

`cargo install sieveplate-ctl` without `--git` gets 1.0.0 from crates.io,
which is older than the kits and cannot run them.

## Quick start

Save this as `app.py`:

```python
from sieveplate import App, Cell, Refused, message

app = App("bank")


@app.cell
class Account(Cell):
    balance: int = 0

    @message
    def deposit(self, amount: int) -> int:
        self.balance += amount
        return self.balance

    @message
    def withdraw(self, amount: int) -> int:
        self.balance -= amount
        if self.balance < 0:
            raise Refused("insufficient funds")  # the line above never happened
        return self.balance
```

Run it, and in a second terminal send it messages:

```bash
sieveplate run app.py

sieveplate call Account/alice deposit 100     # 100
sieveplate call Account/alice withdraw 500    # refused: insufficient funds
sieveplate call Account/alice withdraw 30     # 70
```

`Account/alice` came to life with its first message. Stop the app with
Ctrl-C, start it again, and she still has 70. From Python:

```python
from sieveplate import connect

alice = connect().cell("Account", "alice")
alice.deposit(5)
```

## Calling a model, or anything else outside

Handlers have no network and cannot write files. What touches the world is a
function of its own, marked `@app.outside`. A handler asks for it; it runs
once the message is saved; the result comes back as a new message:

```python
@app.outside(timeout=60)
def ask_model(history: list) -> str:
    ...  # any package, any API; your environment variables are there


@app.cell(may_run=[ask_model])
class Assistant(Cell):
    history: list = []

    @message
    def ask(self, text: str):
        self.history.append({"role": "user", "content": text})
        return self.run(ask_model, self.history).and_then(self.answered)

    def answered(self, reply: str) -> str:
        self.history.append({"role": "assistant", "content": reply})
        return reply
```

Returning the call means: whoever asked gets the final answer.
`.or_else(self.gave_up)` handles a failure. `self.cell(Budget, "team").spend(1)`
sends a message to another cell the same way, `self.after(60, self.remind)`
one to itself, later. The whole of it is in
[`examples/agent.py`](https://github.com/ssmurfgg04-gif/sieveplate/blob/main/kits/python/examples/agent.py).

## Testing

```python
from app import Account, app

def test_overdraw():
    with app.running() as client:          # a throwaway copy on a free port
        assert client.cell(Account, "a").deposit(5) == 5
```

## Good to know

- State is the annotated attributes: plain values, lists, and dicts with
  string keys.
- A cell can message only the cells in its `may_message` and run only the
  functions in its `may_run`. Methods without `@message` are closed to
  everyone but the cell itself.
- A crash can make an outside function run twice, never a message.
  `call_id()` is the same both times: use it as an idempotency key.
- Module-level variables are not state. They are neither undone nor saved.
- Create API clients inside outside functions (or lazily): handlers load the
  same file without your environment variables.

[What exactly is promised, and where it ends](https://github.com/ssmurfgg04-gif/sieveplate/blob/main/docs/kits.md)
