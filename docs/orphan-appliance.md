# The orphan appliance

A short writeup on a real pain, and what a cell runtime does about it.
Plain words on purpose. No simulation is claimed as proof here.

## The pain

Devices people paid for have died because a company on the internet died first.

- Revolv: a home automation hub. Nest bought it, then shut the service down in 2016. The hub in people's homes stopped working.
- Insteon: home automation again. The company collapsed in 2022 and its servers went dark. Remotes in homes stopped doing their one job until other people revived the system.
- Stadia controller: a game controller tied to a cloud service. When the service shut down in 2023, owners needed a special unlock mode just to use it as a plain Bluetooth controller.
- Jibo: a home robot. When its servers were switched off in 2019, it gave a goodbye message and became a paperweight.

None of these failed because the hardware broke. The hardware was fine. The brain was rented from a server, the server went away, and the device had no local brain of its own.

The same shape is now everywhere: cars, fridges, inverters, doorbells, farm sensors. Buy the thing, and you quietly rent its brain by subscription.

## What changes with a cell per device

In Sieveplate the device brain is a cell that lives on the device side computer (a hub, a gateway, a small box in the cupboard), not in a vendor cloud.

- The rules live with the device. Lights at sunset, inverter curtailment, lock schedules: these are cell state and code in the local store.
- Sleep is free, so one hub can hold a brain per device for a whole home or a whole farm, asleep until something happens.
- When the vendor dies, nothing critical dies with it. Local rules keep running. The device may lose phone apps and cloud dashboards. It does not lose its job.
- When the hub itself dies, the whole home moves by copying hashes. Snapshot the store, restore on new hardware, everything is back. No re-pairing tour of every device.
- Keys stay local. A revoked or lost key is a local decision, recorded in the local log.

## What this does not fix

Honesty box, same as the repo LIMITATIONS.md:

- Dead hardware stays dead. A cell cannot resurrect a burnt motor board.
- Radios and carriers still die. A tracker on a shut down mobile network stays offline no matter what software it runs.
- Safety certification still applies to things that can hurt people. Local brains do not waive that.
- Someone still has to sell and support the hardware. This fixes the software hostage problem, not business reality.

## The one demo that would prove it

Not a simulation. One real orphaned gadget people can touch:

1. Take a discarded router class Linux box or a retired home hub (the kind that is e-waste today).
2. Run its old job as a Sieveplate cell, local rules only, network cable optional.
3. Pull the network. The job keeps working.
4. Copy the store to a different cheap box. The job moves. No setup tour.

That demo fits in a shoebox and a shoebox budget. It is the difference between a story and a proof.

## Venue survey: where each of the eight ideas can be shown without accounts

Written Dec 2026. "Prove" means a public place where a stranger can run or watch the thing and check the numbers themselves. Benchmark existence is stated plainly, including where there is none.

| # | Idea | No-auth place to show it | Benchmark or proof standard |
|---|---|---|---|
| 1 | Orphan appliance | This writeup plus a shoebox demo video on GitHub. No live site needed because the point is offline. | None specific. Proof is the gadget demo above. |
| 2 | Weekend event app | Static web app (Vercel or GitHub Pages, no login). Our fleet page already proves the shape. | Your own load test. No standard suite fits event apps. |
| 3 | Spot fleet that evacuates | Interactive web simulator (done, on our Vercel page). Real proof needs a cloud account by definition, so the drill script in the repo is the portable artifact. | Cloud spot price pages are the cost proof. No standard benchmark. |
| 4 | Agent jailbreak arena | GitHub repo with scored attack corpus. Public agent safety suites exist to borrow tasks from: AgentHarm, OSWorld, SWE-bench (well known public suites, recheck current versions before citing scores). | Yes, those suites. Escape-before-commit zero is our pass mark, theirs is task success or harm refusal. |
| 5 | Reachability auditor | Repo example, runnable with cargo. No website needed. | Correctness tests, not benchmarks. The repo security audit docs are the reference. |
| 6 | Offline week then sync | Two laptop demo script in the repo, plus the local-first community lists (localfirstconf.com) where such tools get listed. | No standard sync benchmark. Proof is the drill: offline, reconnect, hash diff size. |
| 7 | Move house restore | Video demo plus the store backup and restore commands already in the CLI. | Timed drill. No standard suite. |
| 8 | Zero-config playground | Done: the playground section of our Vercel page, no account. Real Rust version runs from the one-command demo in the README. Browser Rust playgrounds (play.rust-lang.org) cover snippets only. | The million_cells example is the runnable benchmark. |

Bottom line: ideas 2, 5 and 8 can be proved in public today with no accounts. Ideas 1, 3, 6 and 7 need either owned gadgets or a cloud bill for full proof, and the honest move is to ship the drill scripts and say so. Idea 4 can borrow the public agent safety suites instead of inventing scores.
