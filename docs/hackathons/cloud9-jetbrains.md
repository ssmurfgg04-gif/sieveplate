# Hackathon entry concept: Cloud9 x JetBrains (Devpost)

Status: concept package and build plan. Deadline listed as 27 days
left on Dec 16, 2026 (confirm on Devpost). Themes listed: databases,
gaming, Machine Learning/AI. This entry targets the gaming angle.

## Project name

RoomCells: one actor per game room, asleep between matches

## Tagline

Every game room is a persistent cell. Players send capability-checked
messages, turns are transactional (a bad move rolls back), rooms sleep
for free between matches, and a crashed server brings every room back
from its snapshot with nobody losing their seat.

## Why this fits

Game backends are the classic durable actor workload: per room or per
player state, bursty activity, idle most of the time, painful when a
server dies mid-match. Rivet and Cloudflare Durable Objects proved
the demand. Sieveplate adds what they do not have as primitives:
whole-turn rollback, capability-gated sends between cells, Datalog
queries over the event log, and a content addressed store where a
room snapshot is a hash you can copy to any machine.

## Demo build plan (inside the 27 day window)

Week 1: room server on the Engine Host API.

- One cell per room (template with room state: players, scores, phase).
- Players are cells too; sends between player and room carry SEND
  capabilities only. A player cannot write to another room. Pure
  function of the cap table.
- Moves are turns: apply move, validate, commit. Illegal move in
  the same turn rolls back cleanly, including any messages it tried
  to send (failed sends fail fast, no hang).

Week 2: sleep, storm, crash drills on camera.

- Idle rooms evict to the CAS (scale to zero). Next join wakes the room.
- Load drill: open 10k rooms, sleep them, wake storm, measure with
  the existing million_cells harness and bench suites.
- Crash drill: SIGKILL mid-match, restart, room state back, in-flight
  calls fail fast instead of hanging (existing peer crash detection).
- Snapshot a finished match, branch it, replay the other branch.
  Show the Datalog query over the event log: every move, who sent it.

Week 3: polish and entry assets.

- Browser client using the web playground pattern from web/index.html
  (join room, make a move, watch rollback on an illegal move).
- 90 second video: create room, play, kill server, restart, match
  continues, branch the finished match.
- Entry text from the draft below, numbers from fresh benchq runs
  stamped with machine spec (benchq meta.json per run).

## Draft entry copy

Rooms are where game state lives and dies. Sieveplate gives every room
its own cell: state, rules, log and security boundary in one object.
Between matches the room sleeps in a content addressed store for
about two kilobytes of RAM. A join wakes it in microseconds. Moves
are transactional turns, so an illegal move rolls back whole, sends
included. Players talk to rooms only through capability gated
channels. Kill the server mid-match and every room comes back from
its snapshot, badges intact (fixed on current main), in-flight calls
failing fast instead of hanging.

Measured on one laptop class machine: 1M cells slept with zero
errors, wake storms with zero dropped messages, restart at 100k
cells ready in 21.3 seconds. Full sprint report in the repo:
FINAL-BENCHMARK-REPORT.md. Honest gaps in LIMITATIONS.md.

## Submission checklist

- Devpost account login (manual step, owner only)
- Demo video (week 3 plan above)
- Live demo link if the browser client is hosted (same Vercel project
  or a /rooms path, no account for judges)
- Repo link with the room server example under examples/
- License Apache 2.0 already in repo

## Risks and honest scope

- Multi-machine matchmaking and global leaderboards are out of scope.
  One host, many rooms, is the demo. Cross-host links exist (mesh)
  but are not the demo path.
- No anti-cheat claims. Capability checks limit what a player cell
  can send, not what a modified client can attempt to send. The
  server side validates every move in the turn, that is the claim.
- Numbers quoted from the sprint are single-host. The entry video
  should say so.
