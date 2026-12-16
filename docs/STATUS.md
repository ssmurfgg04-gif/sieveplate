# Project status (handoff for a fresh session)

Updated 2026-12-16. Read this + CLAUDE.md instead of replaying old chats.

## On main (3d49057), all CI green
Recovery for every cell kind, durable 2PC participants + remote inquiry,
exactly-once relayed sends, reachability gc, safe compaction + scrub,
durability classes (fast/durable), group commit, lazy audit flush, deadline
idle index, batched eviction, bounded overload, object-store tier + lease
fencing + placement, capability sessions, facets, live upgrade, seeded
fault testkit, security audit (13/17 fixed), Savina/YCSB/THP/workerd suites.

## In flight (branches `validation-*`, one clone each under /home/claude/wt-*)
| Branch | Closes |
|---|---|
| validation-sharded-log | single host log; durable throughput falling with vats |
| validation-consensus | no consensus (quorum store over 3/5 object stores) |
| validation-delta-commit | durable cost growing with cell state |
| validation-turn-throughput | Savina gap vs Akka; + per-cell audit levels |
| validation-security-close | SA-12, SA-15, SA-16, SA-17 |
| validation-wasm-replay | deterministic replay durability for wasm cells |
| validation-scope | ADR-0009/0010, scope freeze, CLAUDE.md, CI helpers |

## Merge procedure
1. Branch green on its own (`tools/ci_wait.sh <branch> <sha>`).
2. Integration branch `validation-integration`: merge all green branches
   onto main, resolve, clippy default + `--all-features`, push, wait green.
3. Fast-forward main. Update known limits + README numbers from runner data.
