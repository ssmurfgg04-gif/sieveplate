# The `sieve` program and system files

`sieve` runs cells from a system file, without a Rust program of your own.
From this repository, start it with
`cargo run -p sieveplate-ctl --release -- <command>`, or install it:

```bash
cargo install --locked --git https://github.com/ssmurfgg04-gif/sieveplate sieveplate-ctl
```

Without `--git` you get 1.0.0 from crates.io, which cannot run WebAssembly
cells from a system file or the [language kits](kits.md).

## A system file

[`examples/system.toml`](../examples/system.toml), with a second cell added:

```toml
[system]
name = "demo"

[[sense]]                   # where messages come from: here, a timer
name = "tick"
kind = "timer"
period_ms = 500

[[cell]]
name = "counter"
vat = "core"                # the event loop it runs on
template = "builtin:counter"
sleep_after_ms = 250        # leaves memory after this long without a message
durability = "durable"      # the default; or "fast"

[[cell]]
name = "untrusted"
template = "builtin:kv"
isolation = "process"       # its own locked-down OS process; Linux only
[[cell.caps]]               # the only cell it may message
to = "core/counter"
rights = ["send", "call"]

[[route]]                   # every tick sends "add" to the counter
from = "sense:tick"
to = "core/counter"
name = "add"
```

```bash
sieve run -f system.toml --root ./runtime     # until Ctrl-C; state is in ./runtime
```

More sections: `[api]` ([HTTP API](http-api.md)), `[cluster]`
([cluster mode](cluster-mode.md)), `[network]` (links to other hosts:
`listen`, `peers`), `[web_search]` ([add-on](web-search-addon.md)). For
WebAssembly cells see
[`examples/wasm-cells`](../examples/wasm-cells/README.md).

## Changing a system

```bash
sieve apply -f system.toml --root ./runtime   # check it and record it as a plan
sieve plan -f system.toml --root ./runtime    # what differs from the recorded plan
sieve status --root ./runtime                 # the recorded plan
sieve rollback --root ./runtime               # back to the plan before
```

## Looking after the data

Stop the host first for `backup`, `gc` and `compact`; they refuse to run
beside one.

```bash
sieve store verify --root ./runtime           # check the log's hash chain
sieve store scrub --root ./runtime            # re-hash stored objects to find damage
sieve store backup --root ./runtime --destination ./backup
sieve store restore --backup ./backup --destination ./restored
sieve store query 'turn_ok(S, C, M, U)?' --root ./runtime   # ask the log, in Datalog
```

## Other commands

| Command | What it does |
|---|---|
| `sieve demo` | The tour from the README |
| `sieve exec -- <command>` | Runs one command without network or file access beyond system folders, and leaves no process behind ([what it enforces](../SECURITY.md#2a-sieve-exec-one-off-commands-ai-agent-tool-mode)). Linux only. |
| `sieve top -f system.toml` | Live view in the terminal |
| `sieve metrics export` | One snapshot of a system's metrics; for a running one use [`/metrics`](deploy.md#health-and-metrics) |
| `sieve bench --suite all` | Benchmarks, each with what it measures; `--suite linux` measures plain Linux calls for scale, `--suite million` 100,000 and 1,000,000 cells |
| `sieve hearth` | Versioned snapshots with branches and diffs |
| `sieve identity show`, `rotate` | The host's key for links to other hosts |
| `sieve kit run` | Started for you by the [Python and TypeScript kits](kits.md) |
| `sieve bus` | Demo: three hosts linked through a GitHub issue ([workflow](../.github/workflows/three-host-demo.yml)) |

`sieve <command> --help` lists every option.
