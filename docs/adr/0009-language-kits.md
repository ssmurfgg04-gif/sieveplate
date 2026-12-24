# ADR-0009: Language kits run cells in a locked-down worker process

Status: accepted
Date: 2026-12-24

## Context

Many people who build AI agents write TypeScript or Python, not Rust. The HTTP
API lets them call cells but not write them. A kit for them must keep what
makes a cell worth using: a failed message is fully undone, permissions are
strict, an idle cell sleeps and keeps its state.

## Options tried

Measured on one 4 vCPU Linux VM, Dec 24, with a cell that adds a number to a
JSON state:

| | Worker process | WebAssembly cell |
|---|---|---|
| Handler call, p50 | Node 0.03 ms, Python 0.02 ms | fresh instance: QuickJS 0.3 ms, CPython 0.9 ms |
| Start after an edit | under 0.1 s | CPython: 8 s to build, 5 s to compile |
| Size per app | none | CPython: 18 MB |
| Packages | any | no native ones (pydantic, numpy), no Node APIs |
| Memory between messages | shared globals | none: fresh sandbox each time |
| Limits enforced by | the operating system (Linux, macOS) | the WebAssembly runtime, everywhere |

Tools: `componentize-py` 0.26 on wasmtime 51, `quickjs-emscripten`; these are
the raw calls, without storage.

WebAssembly is the stricter sandbox, and fast enough. But an agent builder
would lose the packages and the edit-and-run loop they work with, and would
still need a normal process for model calls, because a handler that calls out
cannot be undone in any sandbox.

## Decision

1. Handlers run in an ordinary Node or Python process with no network, no file
   writes and no secrets (Landlock and seccomp on Linux, `sandbox-exec` on
   macOS). If that cannot be enforced the app does not start.
2. The process holds nothing that matters. It gets state and message, and
   returns new state and *wishes* (messages, outside calls, timers). The host,
   which is Rust, checks them against the declared permissions and commits
   both in one turn of an ordinary thread cell.
3. Handlers do not call out. Slow or external work is a named outside
   function, run by a second, normal process after the turn is saved. Its
   result comes back as a new message. So a failed message never leaves a
   trace outside, and a slow model holds up nobody.
4. Wishes are part of the asking cell's state until they are done, and a cell
   that got a message remembers its id for as long (the runner tells it when it
   can forget it), so a crash repeats no message. A turn is saved as its list
   of changes, not as the whole cell. An index of
   cells that may have some is written before the first one is saved, so that
   a restart finds them without waking every cell.
5. The kits ship the `sieve` program in their packages, so nobody needs Rust.

## Consequences

- No public Rust API changes: it is all in the `sieve` program.
- State outside the cell (module globals) is not undone. The docs say so.
- Cells of one app share processes and are one trust domain. WebAssembly cells
  remain the answer for code you do not trust. The protocol does not depend on
  what runs the handler, so a WebAssembly runner can be added behind it.
- A handler cannot `await` a model. It asks, and a second handler gets the
  answer. That is more to write than an inline call, and it is what makes
  undo mean something.
- Decision 4 does not lean on the runtime's own outbox for messages between
  cells. When it was made, a committed send was ticked off when the receiving
  vat's queue took it, not when the receiver had committed, so a kill in
  between lost it. That is fixed (#93, see
  [durability classes](../durability-classes.md)); the kits keep their own
  record, which also covers calls to code outside the runtime.
