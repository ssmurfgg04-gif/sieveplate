<div align="center">

# sieveplate

**A Rust actor runtime where every message is a transaction and idle actors sleep on disk.**

[![CI](https://github.com/ssmurfgg04-gif/sieveplate/actions/workflows/ci.yml/badge.svg)](./.github/workflows/ci.yml)
[![macOS](https://github.com/ssmurfgg04-gif/sieveplate/actions/workflows/macos.yml/badge.svg)](./.github/workflows/macos.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](./LICENSE)

</div>

An actor here is called a **cell**: some private state and a handler that
takes one message at a time.

- **A failed message never happened.** If the handler returns an error or
  panics, its changes are undone and nothing it wanted to send goes out.
- **Idle cells leave memory.** The next message wakes them, within a
  millisecond or two even from disk. So you can keep one cell per user, device
  or AI agent.
- **A cell reaches only what you allow.** It can message a cell only if it
  was given permission for that one.

You write cells in Rust, or in [Python or TypeScript](#python-and-typescript).

It is early: version 1.0, one developer, not yet used in production.

## Try it

You need [Rust](https://rustup.rs) and Linux or macOS.

```bash
git clone https://github.com/ssmurfgg04-gif/sieveplate && cd sieveplate
cargo run -p sieveplate-ctl --profile quick --no-default-features -- demo
```

The demo sends a cell some messages, makes one fail and shows the undo, puts
the cell to sleep and wakes it, then destroys it and restores it from disk.
The first build takes about 2 minutes on a 4-core machine.

## Write a cell

```rust
/// A cell is a plain struct. Its state must round-trip through bytes.
#[derive(Default)]
struct Account {
    balance: u64,
    withdrawals: u64,
}

#[async_trait]
impl Cell for Account {
    // One message = one transactional turn. Returning Err rolls back
    // every change the turn made, as if the message never arrived.
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        let amount = || u64::from_le_bytes(env.payload[..8].try_into().unwrap());
        match env.kind.as_str() {
            "deposit" => self.balance += amount(),
            "withdraw" => {
                self.withdrawals += 1; // changed first...
                if amount() > self.balance {
                    // ...so refusing here also undoes the line above
                    return Err(CellError::Other("insufficient funds".into()));
                }
                self.balance -= amount();
            }
            "read" => ctx.set_reply(self.snapshot()?),
            other => return Err(CellError::Other(format!("unknown message {other}"))),
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok([self.balance.to_le_bytes(), self.withdrawals.to_le_bytes()].concat())
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        self.balance = u64::from_le_bytes(data[..8].try_into().unwrap());
        self.withdrawals = u64::from_le_bytes(data[8..16].try_into().unwrap());
        Ok(())
    }
}
```

That is the cell from
[`hello_cell.rs`](crates/sieveplate-engine/examples/hello_cell.rs). The rest
of the file starts a host and sends it messages. Run it with
`cargo run -p sieveplate-engine --no-default-features --example hello_cell`:

```text
withdraw 500: insufficient funds
balance=100 withdrawals=0
balance=100 withdrawals=0
```

The refused withdrawal left no trace, and the last line was answered by a cell
that had just been put to sleep.

To use it in your own project:

```toml
[dependencies]
sieveplate-core = "1"
sieveplate-engine = { version = "1", default-features = false }
async-trait = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

**1.0.0 on crates.io is older than this page.** Only the `main` branch has the
Python and TypeScript kits, WebAssembly cells in `sieve run`, messages that
survive a crash of the receiver, and the cluster speeds below. To get those, use
`git = "https://github.com/ssmurfgg04-gif/sieveplate"` in place of the version
for both crates.

## Python and TypeScript

The same cells without writing Rust. The packages are not on PyPI or npm yet,
so for now you build them from source:
[Python](kits/python/README.md#install) ·
[TypeScript](kits/typescript/README.md#install).

## What it promises, and where that ends

| Promise | Where it ends |
|---|---|
| **Undo.** A failed message changes nothing. | A file written or an API called inside a handler stays written or called. |
| **Saved.** An answer from a `durable` cell means its new state is on disk. | A `fast` cell answers first and can lose its latest changes in a crash. |
| **Delivered once.** What a durable cell sends arrives once, even if either side crashes. | Replies, and calls waiting for one, are lost with the process. |
| **Permissions.** A cell reaches only the cells it was given. | Rust cells share one process, so this stops mistakes, not hostile code. Run untrusted code as a `process` (Linux) or `wasm` cell. |
| **Failover.** In [cluster mode](docs/cluster-mode.md), a dead machine's cells move to the others with every confirmed write. | A machine that joins takes its share of the cells, counted by number, not by load. One cell always runs on one machine. |
| **Private links.** Traffic between linked hosts is always encrypted and authenticated. | The HTTP API and the connection to S3 storage are plain HTTP until you [set up HTTPS](docs/tls.md). |

How each is done and which test shows it: [guarantees](docs/guarantees.md).
What is missing or unproven: [limitations](docs/LIMITATIONS.md).

## How fast it is

Everything here was measured on GitHub's shared 4-core runners in December
2026. Expect other numbers on your machine.

| | |
|---|---|
| Wake a small sleeping cell | 27 to 53 µs (median, 14 runs) |
| Wake 1,000 random cells out of a million, 1 to 16 KiB each on disk | 1.9 ms per cell |
| Call a cell and get the answer, in one process | 14 to 29 µs (median, same runs) |
| Durable write, one at a time | 0.6 ms each |
| Durable writes, 2,048 waiting at once | about 8,800 a second |
| Memory per sleeping cell | 416 to 576 bytes, plus its permissions and timers; its state is on disk |
| CPU for 100,000 sleeping cells | 0.1% of one core |

**Against other actor frameworks** it is slower more often than faster. Same
machines, same work; sieveplate, with `fast` cells, is 1. Above 1 is faster than
sieveplate:

| | Kameo | Ractor | Actix, spread over cores | Actix, on one | Orleans |
|---|---|---|---|---|---|
| ping-pong | 0.80 | 1.15 | 6.19 | 6.41 | 0.16 |
| ring | 1.96 | 3.04 | 0.17 | 20.1 | 0.83 |
| fan-out | 1.14 | 3.05 | 0.47 | 2.61 | 0.72 |
| mailbox pressure | 1.18 | 1.63 | 1.42 | 2.35 | 0.55 |
| supervision | 1.28 | 3.12 | 1.86 | 2.05 | 1.14 |
| spawn, message, stop | 1.94 | 3.17 | 3.79 | 1.48 | 0.23 |

Part of the gap is that sieveplate also logs its work, so that cells survive a
restart. Kameo, Ractor and Actix keep nothing on disk.
[Method and full tables](comparisons/actors/RESULTS.md).

**In a cluster**, 3 nodes confirm 6,110 writes a second and 8 nodes 9,802.
A machine that joins has its share of 518 cells after 2 to 4 seconds.
When one is killed, its cells are back in 2.5 to 3 seconds with 1-second
timeouts; the default timeouts make that 10 seconds or more. None of 65 million
confirmed writes was lost or applied twice. All the nodes ran on one runner, so
this shows how it behaves, not what separate machines would do.
[Setup and full tables](docs/multi-node-results.md).

## Platforms

Linux and macOS, both tested on every change. Not Windows. `process` cells,
`sieve exec` (a sandbox for single commands) and file and eBPF event sources
need Linux.

## Find your way

- **Run it:** [the `sieve` program and system files](docs/sieve.md) ·
  [HTTP API](docs/http-api.md) · [cluster mode](docs/cluster-mode.md) ·
  [deploying](docs/deploy.md) · [upgrading](docs/upgrades.md)
- **Understand it:** [architecture](ARCHITECTURE.md) ·
  [durability](docs/durability-classes.md) · [security](SECURITY.md) ·
  [compared with similar projects](docs/compared-with.md)
- **Everything else:** [docs](docs/README.md)

Contributions are welcome: [CONTRIBUTING.md](CONTRIBUTING.md). Licensed under
[Apache-2.0](LICENSE). In plants, a sieve plate is the wall between two living
cells, with holes that let signals through and can be closed.
