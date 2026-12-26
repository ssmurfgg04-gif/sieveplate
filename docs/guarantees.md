# What sieveplate guarantees

The short version is in the [README](../README.md#what-it-promises-and-where-that-ends).
This page says how each guarantee is made, where it holds, and which test or
CI workflow shows it. What is missing: [LIMITATIONS.md](LIMITATIONS.md).

Test names are files in `crates/sieveplate-ctl/tests/` unless a path is given.

## Messages and state

| Guarantee | How | Holds for | Shown by |
|---|---|---|---|
| A failed message changes nothing | The cell's state is saved before the handler runs and put back if it returns an error or panics. What it wanted to send is dropped. | All cells. Not for what a handler does outside its cell. | `vertical_slice.rs`, `wasm.rs`. Process cells do the same (`crates/sieveplate-jail/src/worker.rs`) but have no test of their own for it. |
| Idle cells cost no CPU | A cell past its idle time is written to the content-addressed store and leaves memory. References to it stay valid; the next message restores it. | A process cell's whole process ends and is started again. WebAssembly cells get a new instance per message anyway. | `vertical_slice.rs`, workflow `fix-ab` |
| An answer means saved, or it does not | Per cell: `durable` answers after the state and its log record are synced to disk, `fast` after the turn in memory. Durable is the default in a system file. | See [durability-classes.md](durability-classes.md) | workflow `durability` |
| Saved messages arrive once | What a durable cell sends is saved with its state and stays in an outbox until the receiver has committed it. After a crash it is sent again, and the receiver drops repeats by key (the last 100,000 per vat). | Not for `fast` senders, replies, or calls waiting for an answer | `saved_sends.rs`, `duplicate_delivery.rs`, `crates/sieveplate-engine/tests/cluster_mail.rs` |
| A call never hangs | If the turn fails, the caller gets the error. If the other host is gone, its waiting calls fail at once, over any number of hops. | All cells and host links | `adversarial.rs`, `mesh.rs` |
| Overload is refused, not dropped | Each vat limits how many senders may wait (65,536 by default). Beyond that a sender gets `Overloaded`; saved messages are tried again later. | Per vat | `storm_is_shed_with_bounded_waiters_and_no_loss`, `relay_retries_overloaded_until_all_arrive` |

## Permissions and isolation

| Guarantee | How | Holds for | Shown by |
|---|---|---|---|
| A cell reaches only what it was given | A send or call is looked up in the cell's capability table. For process and WebAssembly cells the host checks every message again. | Thread cells share a process with the host, so this is not a wall against hostile Rust code | `crates/sieveplate-core`, `adversarial.rs` |
| A `process` cell cannot open files or sockets, or start programs | One OS process per cell: seccomp lets through a fixed list of calls, Landlock limits files (kernel 5.13+), empty environment, resource limits | Linux | `jail.rs`, `adversarial.rs` |
| A `wasm` cell sees only its own state folder | Any `wasm32-wasip1` program in Wasmtime, one instance per message ([ABI](wasm-abi.md)) | Linux and macOS, `wasm` feature | `wasm.rs`, `wasm_run.rs` |

Details and scope: [SECURITY.md](../SECURITY.md).

## Storage

| Guarantee | How | Holds for | Shown by |
|---|---|---|---|
| Damage is noticed | Every stored object is checked against its hash when read. Log records are hash-chained and checked when opened. `sieve store scrub` checks what nobody reads. | Accidents and partial edits. The chain has no key, so someone who can write to the folder can rewrite it all. | `adversarial.rs`, `compaction_scrub.rs` |
| A save that failed is not reported as done | Memory follows the disk, not the other way round: a transaction decision, a created or destroyed batch and an undone transaction count only once they are saved, and a retry tries again | Single creates and destroys are saved with the next durable write, not waited for | `vat_tests.rs`, `transaction.rs`, `lost_failures.rs` |
| Cells come back after a restart | The log holds each cell's definition and latest snapshot. Unfinished multi-cell transactions are settled with their coordinator. | Thread, process and WebAssembly cells | `restart_recovery.rs`, `out_of_vat_recovery.rs`, `tx_participant_crash.rs`, `tx_remote_inquiry.rs` |
| Cleaning up deletes nothing that is needed | Compaction stops at the last checkpoint, the oldest unsettled message and the oldest open transaction | `sieve store` commands and the host | `compaction_scrub.rs` |
| New versions read old data | [upgrades.md](upgrades.md) | Every release so far | workflow `upgrade` |

## Several machines

| Guarantee | How | Holds for | Shown by |
|---|---|---|---|
| Links are private and authenticated | X25519 with ML-KEM-768 for the key, Ed25519 with ML-DSA-65 for identity, ChaCha20-Poly1305 for each frame; replays are refused. There is no unencrypted mode. | Links between hosts | `adversarial.rs`, `crates/sieveplate-fabric` |
| Nothing goes to a server whose certificate is not trusted, valid and its own | TLS 1.2 or 1.3; no switch turns the check off, and nothing falls back to plain HTTP | `https://` addresses of the storage and of other nodes' APIs ([tls.md](tls.md)). Plain HTTP is the default. | `s3_tls.rs`, `https.rs` in the store and ctl crates, workflow `tls` |
| Hosts reach each other through others | Messages are relayed over any number of hosts; routes through a dead host are withdrawn | Linked hosts | `mesh.rs` |
| Host keys can be changed | A statement signed by the old and the new key; peers switch at the next connection | Linked hosts | `identity_rotation.rs` |
| One cell, one owner | Each node renews one claim in a shared store, and an owner that was replaced can no longer save. Takeover was crash-tested at every step. | Cluster mode | `fencing_cluster.rs` and `node_sessions.rs` in the engine and store crates, workflow `objstore-fencing` |
| A dead node's confirmed writes are kept | The next owner starts from the last confirmed save | Cluster mode; [what "confirmed" means](durability-tiers-and-fencing.md#where-a-save-is-acknowledged) | workflow `cluster-scale` |
| A machine that joins gets its share, and nothing is lost on the way | A cell is saved and its claim released before the next node takes it | Cluster mode, every kind of cell, and the kits; counted by number, not by load | `cluster_balance.rs`, `cluster_guests.rs`, `kits/python/tests/test_cluster.py`, workflow `cluster-join` |
| A minority of stores may be down | Paxos over an odd number of independent buckets | `quorum:` stores. Buckets that go back in time are not tolerated. | `quorum_faults.rs`, `quorum_cluster.rs` in the store and engine crates |

## Whole systems

- **Repeatable.** A system file and the versions of its cell types give one
  hash. Every applied plan is stored, so `sieve rollback` applies the one
  before.
- **Copy and upgrade live.** A cell and the cells it owns can be cloned as
  one unit, or not at all. A new version of a cell type is taken over between
  two messages, or when a sleeping cell wakes (`facets.rs`,
  `live_upgrade.rs`).
- **Tested with faults.** Each CI run plays 1,000 seeded runs of several hosts
  with dropped, repeated and reordered messages and cut links (workflow
  `rehearsal`). A failure prints its seed.
