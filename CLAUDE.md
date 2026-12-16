# Sieveplate — working notes for Claude sessions and agents

Rust workspace, binary `sieve`. Target workload and scope: docs/adr/0010.
Persistence direction: docs/adr/0009 (log-first core). Open limits:
docs/round4-recovery-and-validation-2026-12-15.md ("Known limits").

## Hard-won gotchas (each cost hours before — don't rediscover)

- **Fetch every branch explicitly.** Clones track only `main`:
  `git fetch origin "+refs/heads/*:refs/remotes/origin/*"`. Without it,
  `git merge origin/<branch>` silently does nothing.
- **CI only runs on `main` and `validation-*` branches.** Name work branches
  `validation-<topic>`. Never push to `main` directly; merge after green.
- **`HostConfig` literals** need
  `max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS`
  (`crate::` inside sieveplate-engine).
- **`sieveplate-validate` gates modules behind feature `cells`.** Clippy with
  BOTH `--workspace --all-targets` and `--all-features`. When merging its
  `main.rs`, re-check every `#[cfg(feature = "cells")]` line: conflict
  resolution easily drops one.
- **Security workflow caps the number of `unsafe` sites.** Prefer safe std
  APIs (`File::lock`/`unlock`). New unsafe needs `// SAFETY:` and a
  documented cap raise.
- **Event-log flock**: process-cell workers fork; `EventLog::drop` releases
  the lock explicitly. Don't regress it.
- **Workflow apt steps**: `sudo apt-get update || true && ...` (runner
  images sometimes ship a broken third-party repo).
- **Test timing**: lease/timer tests flake under CI load below ~1 s budgets.

## Saving tokens (usage limits are shared across all surfaces)

- **Never run `cargo test --workspace` locally** (2 vCPU sandbox). Run the
  one test target you touched; let CI run the rest.
- **Wait for CI with one call**: `tools/ci_wait.sh <branch> <sha>` blocks
  until done and prints only workflow status + failing tests. Don't poll.
- **Never dump logs**: `grep`/`tail` them. `tools/ci_status.py <branch> [sha]`
  for a one-screen status.
- **Mutation-check new tests** (revert the fix, confirm the test fails),
  once, locally on the single test.
- Read only the functions you change; use `grep -n` to locate them first.
- Final reports: under 300 words — branch, sha, CI per workflow,
  before/after numbers, what is not done.

## Layout

core crates: store, core, cells, engine, fabric, sysdef, ctl, jail, senses ·
tooling: validate, testkit · frozen (ADR-0010): os, microvm, hearth.
Benchmarks: docs/benchmarks-standard-2026-12-15.md, `bench-results/<sha>.csv`.
