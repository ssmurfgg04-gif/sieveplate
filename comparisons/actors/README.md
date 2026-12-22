# Actor workloads: Sieveplate vs Kameo, Ractor, Actix and Orleans

Sieveplate's own microbenchmarks (turn latency, cell creation, wake-up)
say little about how it does on the workloads actor frameworks are usually
compared on. This directory is an apples-to-apples suite for that: the same
seven workloads, written once per framework against one spec, run on the
same machines, with the same output format.

Results: [RESULTS.md](RESULTS.md). Raw RESULT lines for every run are kept
in the workflow artifacts (`actor-compare-*`), and the run that produced
RESULTS.md is linked at its top.

## What is compared

| framework | version | runtime | message passing |
|---|---|---|---|
| Sieveplate (this repo) | 0.1.1 + the commit under test | one vat (single-threaded event loop) per core, round-robin placement | transactional turns: rollback point, handler, capability-checked sends, outbox flush, audit record |
| [Kameo](https://github.com/tqwewe/kameo) | 0.22.2 | tokio multi-thread, one worker per core | async actors, bounded mailboxes (default 64) |
| [Ractor](https://github.com/slawlor/ractor) | 0.16.6 | tokio multi-thread, one worker per core | async actors, unbounded mailboxes |
| [Actix](https://github.com/actix/actix) | 0.13.6 | one single-threaded arbiter per core | `do_send` tells, `send().await` asks |
| [Orleans](https://github.com/dotnet/orleans) | 9.1.2 on .NET 8 | one co-hosted silo, .NET thread pool, server GC | grain calls; tells are `[OneWay]` |

Sieveplate rows:

- `sieveplate`: the default fast class (`persist_on_turn = false`), full
  audit, one vat per core. This is the row the `× sieveplate` ratios use.
- `sieveplate-audit-none`: per-turn audit records off.
- `sieveplate-1vat`: everything in one vat (one core).
- `sieveplate-base` (only when the workflow's `baseline_ref` input is set):
  that ref's Sieveplate, default settings, run interleaved on the same
  machines as a same-hardware before/after.

Actix rows: `actix` spreads actors round-robin over one arbiter per core
(so most messages cross threads, as with Sieveplate's vats); `actix-local`
puts every actor on one arbiter. Both are legitimate deployments and they
differ a lot, so both are shown.

None of the in-memory frameworks persist anything. Sieveplate's durable
class (`persist_on_turn = true`) is not in this suite; its costs are in
[BENCHMARKS.md](../../BENCHMARKS.md).

## The workloads

Sizes below are `--scale 1.0` (the published runs). Every iteration checks
its own result (counts, echo values, rounds) and fails the run if it is
wrong.

| workload | what runs | reported |
|---|---|---|
| **pingpong** | two actors exchange 200,000 ping/pong round trips (tells); then an outside caller makes 20,000 sequential asks to one of them | msgs/s, ask p50/p99 |
| **ring** | 1,000 actors in a ring pass one token 1,000,000 hops | hops/s, time to spawn the 1,000 actors |
| **fanout** | one dispatcher scatters work to 1,000 workers (100 xorshift steps each), gathers 1,000 replies, 100 rounds | msgs/s, round p50/p99 |
| **pressure** | 16 producers flood one consumer with 1,000,000 messages (200 xorshift steps each); mailbox capacity 1,024 where the framework has bounded mailboxes (Sieveplate, Kameo, Actix; Ractor's are unbounded); Orleans has none, so its producers await each call | msgs/s, max backlog, peak RSS growth |
| **supervision** | one supervised worker gets 200,000 messages; every 1,000th is poison and makes the handler fail; the driver then asks for a flush | msgs/s, failures handled, restarts, messages lost |
| **mixed** | 64 clients each run 1,000 sessions: spawn an actor, 3 tells, 1 ask (1,000 xorshift steps, plus a tell to a shared stats actor), stop the actor | sessions/s, session p50/p99, peak RSS growth |
| **distributed** | two nodes: node A makes 20,000 sequential asks to an actor on node B, then sends 200,000 one-way messages to another actor there | remote asks/s, ask p50/p99, one-way msgs/s |

Timing covers only the measured activity: actor creation and teardown are
outside the timed region except in `mixed` (where they are the point) and
`ring`'s separately reported spawn time.

### How each framework handles the failure in `supervision`

The failure semantics differ, and the numbers only make sense with them:

| framework | failure | what happens | queued messages |
|---|---|---|---|
| Sieveplate | handler panics | the turn rolls back (state restored, its sends dropped) and the cell keeps its mailbox; with `max_restarts = 0`, when a processing batch ends on a failed turn the vat also respawns the cell from its template, so a non-durable cell loses whatever its `init` message set (the port keeps its poison rate process-wide for that reason) | kept |
| Kameo | handler panics | `Spawn::supervise` restarts the actor (one-for-one, unlimited) on the same `ActorRef` | kept (mailbox reused) |
| Ractor | handler panics | the supervisor gets `ActorFailed` and spawns a new worker; the driver resends to the new ref after the first failed send | **lost**: they die with the old mailbox, poison included |
| Actix | `ctx.stop()` | `Supervisor` restarts the actor on the same `Addr` (actix cannot recover from a panic in a handler; it unwinds the arbiter) | kept |
| Orleans | grain method throws | the exception goes to the caller (dropped for one-way calls); the activation stays | kept |

### Distributed setup

Two containers on one Docker bridge network, each pinned to its own half of
the runner's cores (node B: cpus 2-3, node A: 0-1). This measures the
remote path (serialization, framing, encryption where the framework has it,
TCP through a veth pair and a bridge), not a physical network between two
machines, and not scaling across many machines. GitHub-hosted runners
cannot accept connections from each other, so a real multi-machine run
needs other infrastructure.

| framework | transport | lookup | one-way ordering |
|---|---|---|---|
| Sieveplate | SIEVE1 link: hybrid post-quantum handshake, ChaCha20-Poly1305 per frame (always on) | port addressing | FIFO per link, so one final ask confirms every send |
| Ractor | `ractor_cluster`, plain TCP (its default; TLS available, not used) | process groups | FIFO per node session |
| Kameo | libp2p: TCP + Noise + Yamux, Kademlia registry | `RemoteActorRef::lookup` | none: the driver polls until all arrived; tells are paced at 64 acknowledged in flight because an unpaced burst exceeds Yamux's 100 sub-streams ("max sub-streams reached") |
| Orleans | node A is an Orleans client, node B a silo; plain TCP to the gateway | grain identity | none guaranteed: the driver polls |
| Actix | — | — | no remote actors (`actix` dropped them); no row |

## Fairness rules

- Same spec, same parameters, same correctness checks for every framework
  (`common/src/lib.rs`; the C# mirror is in `orleans/Program.cs`).
- Same machine for every row of a comparison: each `run` job executes
  every configuration on one runner, interleaved, in a shuffled order per
  pass. Three jobs means three machines; the summary shows the spread.
- Idiomatic APIs and default settings unless the spec needs otherwise
  (bounded mailbox in `pressure`, supervision in `supervision`). Ractor
  is built without its `message_span_propogation` tracing feature.
- Each cell is the median of 5 timed iterations after 1 warmup; RESULTS.md
  takes the median of those medians over all machines and passes, with the
  lowest and highest alongside.
- Release builds, `lto = "thin"`, `codegen-units = 1` for all Rust ports;
  Orleans `-c Release` with server GC and tiered PGO.

## Reproduce

On GitHub: run the `actor-comparison` workflow (inputs: `scale`,
`passes`). Locally (Linux):

```bash
cd comparisons/actors
cargo build --release
./target/release/bench-sieveplate all --iters 5 --warmup 1
./target/release/bench-kameo all --iters 5 --warmup 1
./target/release/bench-ractor all --iters 5 --warmup 1
./target/release/bench-actix all --iters 5 --warmup 1            # add --placement local for actix-local
(cd orleans && dotnet run -c Release -- all --iters 5 --warmup 1)

# two nodes (here on one host; the workflow uses two containers)
./target/release/bench-sieveplate dist-server --listen 127.0.0.1:7400 &
./target/release/bench-sieveplate distributed --peer 127.0.0.1:7400
(cd distributed && cargo build --release)   # dist-ractor, dist-kameo

# summarize RESULT lines: one folder per machine, each with results.log
python3 summarize.py RAW_DIR
```

`--scale 0.1` gives a quick run. Each binary prints one `RESULT {json}`
line per workload on stdout and progress on stderr.

## Layout

```text
common/        workload parameters, timing, percentiles, RSS sampling, output
sieveplate/    Sieveplate cells (also the two-node mode)
kameo/ ractor/ actix/   single-node ports
orleans/       Orleans grains + driver (single node and two-node)
distributed/   Ractor and Kameo two-node ports (own workspace: ractor's
               `cluster` feature changes how every message type is declared)
summarize.py   RESULT lines -> Markdown tables
```
