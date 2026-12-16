# ADR-0010: Target workload and scope freeze

Status: accepted
Date: 2026-12-16

## Context

Sieveplate grew to ~46k lines across 14 crates: runtime core, fabric with
hybrid-PQ links, jail, wasm, a bootable OS image, microVMs, eBPF-capable
sensors, a versioned "hearth" tree, datalog, 2PC, replication. Breadth ran
ahead of depth: until December 2026 the core fsynced the disk on every
message and scanned every sleeping cell every 50 ms.

Measurements point to where Sieveplate is strong (wake ~50 µs; ~0.5 KB per
sleeping cell; 1M cells on a small box; rollback, capabilities and an audit
chain per turn) and where it is not (raw message throughput vs Akka/Erlang).

## Decision

### Target workload

**Millions of mostly-sleeping, stateful, capability-secured, auditable
entities** — devices, assets, meters, contracts, compliance records — that
wake on events, change a little, and must be recoverable and provable.

The scoreboard is: cost per sleeping entity, wake latency, durable change
cost, recovery time, audit/proof, and multi-node durability. Raw
actor-messaging throughput (Savina) is tracked so it does not regress
badly, not chased.

### Scope

| Tier | Crates | Rule |
|---|---|---|
| Core | store, core, cells, engine, fabric, sysdef, ctl, jail, senses | Full CI on every commit; all new work goes here |
| Tooling | validate, testkit | Full CI |
| **Frozen** | **os**, **microvm**, **hearth** | Must compile and pass clippy on every commit; tests and the QEMU boot run weekly; **no new features** |

Unfreezing a crate needs a short written case tying it to the target
workload (an ADR amendment).

## Consequences

- Per-commit CI is shorter; attention goes to the persistence core
  (ADR-0009), operations and real workloads.
- The OS image and microVM demos stay reproducible weekly but are not
  advertised as supported.
- `senses` stays core: it is the ingest path (timer/tcp/file signals) for
  the target workload.
