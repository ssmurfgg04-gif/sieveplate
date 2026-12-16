# Hackathon entry package: Smart Infrastructure (Devpost)

Status: entry text ready to paste. Submission itself needs a Devpost
account login (one manual step, cannot be automated here).
Deadline check: listed as 10 days left on Dec 16, 2026. Confirm the date
on the Devpost page before submitting.

## Project name

Sieveplate: a million workers asleep on one cheap computer

## Tagline (one line)

One tiny persistent worker per solar panel, sensor or meter. Asleep it
costs storage bytes only. A message wakes it in microseconds. If the
computer dies, every worker comes back from its snapshot.

## The story

Infrastructure operators watch millions of things: panels, inverters,
meters, sensors. The standard stack charges per site and per message:
a small server per site, a messages broker, a time series database.
At a million assets that is roughly 40,000 dollars a month in our
model, about 4 cents per asset per month, forever, mostly for idle
monitoring.

Sieveplate flips the unit. Every asset gets its own governed cell:
state, code, log and security boundary in one object. Cells sleep in
a content addressed store and wake on message. Measured on one
laptop class machine in our December 2026 sprint:

- 1M cells created and slept, 0 errors
- 2,253 bytes of RAM per sleeping cell (2.11 GiB for a million)
- wake in tens of microseconds, scale flat to 1M
- wake storms lose nothing (blocking backpressure, 0 dropped)
- kill and restart at 100k cells: ready in 21.3 seconds, no sampled loss
- estimated fleet cost at 1M assets: 17 to 1,173 dollars a month total,
  depending on how much history you keep (full model in ECONOMICS.md)

Known weaknesses, printed on the same page: idle checking cost at 1M
sleepers, sleep to real disk speed, and capabilities on restore. The
fixes for the first two have landed on main since the sprint (deadline
indexed eviction, batched flush). Honesty is the pitch: every number
links to raw CSV and JSON in the repo.

## Try it (judges, 60 seconds)

Live interactive demo, no account: https://sieveplate-demo.vercel.app
Send events, wake a storm, kill the computer, restart it. Then open
the playground section and break a worker safely.

Deeper run, local:

```bash
git clone https://github.com/ssmurfgg04-gif/sieveplate
cd sieveplate
cargo run -p sieveplate-ctl --release -- demo
cargo run -p sieveplate-engine --release --example million_cells -- 100000
cargo run -p sieveplate-ctl --release -- bench --suite all
```

## Built with

Rust (workspace of 12 crates), content addressed store, hash chained
event log, embedded Datalog, capability tables, hybrid post-quantum
SIEVE1 links (X25519 plus ML-KEM-768, Ed25519 plus ML-DSA-65),
Wasmtime for Wasm cells, seccomp and Landlock for process cells.
Static web demo in plain HTML, CSS and JavaScript, deployed on Vercel.

## What judges should check

1. The kill and restart moment on the demo page.
2. FINAL-BENCHMARK-REPORT.md in the repo root: method, percentiles,
   machine spec, and the not-measured list.
3. ECONOMICS.md: fleet cost model with assumptions stated.
4. LIMITATIONS.md: what is proven, partial, and unproven.

## Submission checklist

- Devpost account and team profile (manual, owner login)
- Paste project description from this file
- Demo link: https://sieveplate-demo.vercel.app
- Repo link: https://github.com/ssmurfgg04-gif/sieveplate
- Optional but strong: 60 second screen recording of kill and restart
  on the demo page (phone recording is fine)
- License is Apache 2.0 (repo LICENSE file)
