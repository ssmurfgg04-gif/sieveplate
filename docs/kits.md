# Language kits: cells in TypeScript and Python

Two packages let you write cells without Rust. Start with the quick start of
[Python](../kits/python/README.md) or [TypeScript](../kits/typescript/README.md).
This page says what is promised, how, and where it ends.

Both kits start the same host, `sieve kit run`, which is part of the `sieve`
program the packages bring along. Your code runs in two processes: handlers in
a locked-down one, outside functions in a normal one. State, undo, permissions
and storage stay in the host.

```text
client ──HTTP──▶ sieve kit run ──▶ handler process   no network, no file writes
                 state · undo        (state + message in, new state + wishes out)
                 permissions   ──▶ outside process   your normal rights
                 storage             (model calls, APIs, files)
```

## What is promised

| | Promise | How |
|---|---|---|
| Undo | A message that fails changes nothing: not the state, not other cells, nothing outside. "Fails" covers a refusal, an exception, a hang (`--turn-timeout-ms`), and a dead process | The handler works on a copy. The host takes the new state and the wishes together, in one saved turn, or not at all |
| Saved | A caller that got an answer can rely on it after a crash | A kit cell is a [durable](durability-classes.md) cell |
| Permissions | A cell reaches only the cells in its `may_message` and the functions in its `may_run`. Its internal handlers answer to nobody else | Checked in the host for every wish; a violation fails the message |
| Lock-down | Handler code has no network, cannot write files or signal other processes, reads only the system, the language runtime and the app's project, and does not see your environment variables | Linux: Landlock and seccomp. macOS: `sandbox-exec`. If the machine cannot do it, the app does not start (`--no-sandbox` overrides) |
| Messages between cells | Arrive once, in the order one cell sent them to another, also if the host is killed at any moment | Wishes are saved with the state; the receiver remembers the id of every message it has applied until the sender has saved that it is done |
| Sleep | A cell without messages for 30 seconds (`sleep_after`) leaves memory and keeps its state | Scale-to-zero of thread cells |

`kits/python/tests/test_kit.py` and `kits/typescript/test/kit.test.ts` test each
row on Linux and macOS, including a host killed with SIGKILL under load.

## Where it ends

- **Outside calls cannot be undone.** That is why they start only after the
  message that asked for them is saved: a failed message never sends the
  e-mail. If a later step fails, the call has still happened.
- **An outside call can run twice.** If the host dies during one, it runs
  again at the next start (its result is applied once). `call_id()` /
  `callId()` is the same both times. A call that fails or times out is not
  repeated; `or_else` / `orElse` decides what happens. A timed-out function
  may go on running in the background.
- **Memory outside the state is not undone.** Module-level variables live as
  long as the handler process, are shared by the cells that run in it, and
  vanish at a restart. Do not keep anything there that matters.
- **The lock-down protects you from handler code, not cells from each
  other's code.** All cells of an app run in the same processes: treat an app
  as one trust domain. For untrusted code use a
  [WebAssembly cell](wasm-abi.md), which gets a fresh sandbox per message.
- **Handlers can read the app's project folder**, including a `.env` file and
  the saved cells if they are in it (as by default). They have no way to send it out except through an outside
  function.
- **One machine.** `sieve kit run` does not join a [cluster](cluster-mode.md)
  yet.
- **No Windows.** Linux needs a kernel with Landlock (5.13 or newer).
- **State is JSON**, at most 8 MiB per cell. Only the part that changed is
  written to disk, but the handler gets all of it with every message. Keep big
  things elsewhere and their address in the cell.
- **One message at a time from one cell to another**, each saved before the
  next: a few hundred a second per pair of cells. Different cells run side by
  side.

## Calling cells

From Python and TypeScript use the kit's client. From anything else, HTTP:

```bash
curl http://127.0.0.1:7790/v1/cells/Account/alice/deposit -d '[100]'
# {"result":100}
```

| Request | Answer |
|---|---|
| `POST /v1/cells/{Type}/{key}/{message}`, body a JSON list of arguments (or `{"args": [], "kwargs": {}}`) | `200 {"result": ...}` once the whole chain of steps is done |
| the same with `?oneway=1` | `202` as soon as the message is on disk |
| `GET /v1/app` | what the app declares |
| `GET /v1/health` | `200`, no token needed |

Errors are `{"error": {"code": ..., "message": ...}}`:

| code | HTTP | meaning |
|---|---|---|
| `refused` | 409 | the handler said no (`Refused`) |
| `failed` | 500 | the handler or outside function raised an error |
| `denied` | 403 | a cell tried something it has no permission for |
| `unknown` | 404 | no such cell type or message |
| `invalid` | 400 | arguments that do not fit, a bad key or body |
| `crashed` | 502 | the handler process died or hung; the message is undone |
| `timeout` | 504 | no answer in time; an outside step may still finish |
| `unavailable` | 503 | overloaded or shutting down |

The API listens on `127.0.0.1:7790`. Set `SIEVE_API_TOKEN` (16 characters or
more) to require it as a bearer token; `--listen` on an address other machines
can reach refuses to start without one. Without a token, requests from web
pages are refused. With
`SIEVE_API_TLS_CERT` and `SIEVE_API_TLS_KEY` it speaks HTTPS ([tls.md](tls.md)).

## Operating it

- Everything is in `--data` (default `./.sieveplate`). Back it up with
  `sieve store backup --root .sieveplate --destination ...` (`sieveplate
  sieve store ...` runs the bundled program).
- Changing code: stop, change, start. New state fields get their defaults in
  old cells. A removed cell type keeps its data and answers `unknown`.
- `--workers N` (default 2) runs N handler processes. Cells are spread over 8
  event loops, so a slow handler holds up at most its own loop. Slow work
  belongs in outside functions, of which 64 run at once.
- Old versions of cells and the log are tidied up once an hour.

## Releasing

Both kits share one version (`kits/python/pyproject.toml`,
`kits/typescript/package.json`, its lock file) of their own, separate from the
crates. The `kits` workflow builds and tests the real packages;
`kits-publish`, run by hand on main with `publish kits <version>`, uploads
exactly those. Its first lines say which accounts it needs. Before the first
release, put the short install lines back into both kits' READMEs (they stand
there in a comment, and `kits-publish` refuses until it is done) and into the
"Python and TypeScript" section of the main README.

Another language needs only the [protocol](kit-protocol.md). Why it is built
this way: [ADR-0009](adr/0009-language-kits.md).
