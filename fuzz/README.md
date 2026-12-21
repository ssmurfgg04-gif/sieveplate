# Sieveplate parser fuzz targets

libFuzzer targets for the hostile-input parsers: three in
`crates/sieveplate-store` and four that read bytes from the network. Every target must return cleanly (Ok or Err)
on arbitrary bytes; a panic is a found bug.

| Target | Parser surface | Entry points exercised |
| --- | --- | --- |
| `eventlog_segment` | event-log segment files (`events.log`, `events.log.seg-N`) | `EventRecord` serde parse per line; `EventLog::read_records`; `EventLog::verify_path` (segment discovery, chain walk, torn-tail handling) |
| `snapshot_manifest` | chunk/snapshot manifests stored as CAS objects | `ChunkManifest` JSON parse (the `get_manifest` parser); `materialize` against an empty store; `chunk_hashes` (nonzero sizes only, zero is a documented caller-bug panic); private snapshot-manifest parser via public `get_snapshot` |
| `network_handshake` | SIEVE1 handshake frames from a peer | `secure::read_hs` (length cap, bincode `HsFrame` decode) via `sieveplate_fabric::fuzz_hooks` |
| `network_sealed_frame` | sealed link frames | `net::read_sealed` (length limit, per-peer budget, discard of oversized bodies) |
| `bus_batch` | bus batch splitter | `bus::split_frames` (`u32-be len | frame`*) |
| `modbus_response` | Modbus/TCP read-holding response from a field device | `sieveplate_senses::modbus::parse_read_holding_response` |
| `compress_framing` | ZSP1 compressed-object framing | `decompress` on raw input and on a magic-biased variant (valid magic forced, first 4 bytes as the length header) so mutations reach the zstd decoder; round-trip assert on sane outputs |

## Layout

Standard cargo-fuzz layout. This crate is its own workspace (empty
`[workspace]` table in `fuzz/Cargo.toml`) and is deliberately not a
member of the root workspace, so a plain `cargo build` at the repo
root never builds these targets. Seed corpora live in
`fuzz/corpus/<target>/`.

## Prerequisites

cargo-fuzz is not installed on the dev machine (checked 2026-12-17:
`cargo fuzz --version` reports no such subcommand), and installing it
needs network plus a nightly-capable toolchain for sanitizer builds.
On a machine with network:

```sh
cargo install cargo-fuzz --locked
rustup toolchain install nightly   # if stable cannot build sanitizers
```

## Build and run

```sh
cd fuzz
cargo fuzz build
cargo fuzz list

# short smoke campaign per target (bounded):
cargo fuzz run eventlog_segment fuzz/corpus/eventlog_segment -- -max_total_time=60 -max_len=65536
cargo fuzz run snapshot_manifest fuzz/corpus/snapshot_manifest -- -max_total_time=60 -max_len=65536
cargo fuzz run compress_framing fuzz/corpus/compress_framing -- -max_total_time=60 -max_len=65536

# longer campaigns: drop -max_total_time, add -fork=N on multi-core
# boxes, and keep -max_len bounded so iterations stay cheap. The
# snapshot_manifest snapshot path does real CAS IO per accepted input,
# so it is the slowest target per iteration.
cargo fuzz run eventlog_segment fuzz/corpus/eventlog_segment -max_len=1MiB
```

Crashes land in `fuzz/artifacts/<target>/`. Minimize and reduce before
committing a reproducer:

```sh
cargo fuzz tmin eventlog_segment fuzz/artifacts/eventlog_segment/crash-<sha>
```

## Offline verification status

cargo-fuzz unavailable on the dev machine, so as a fallback the three
targets were compile-checked and run over the seed corpus plus
generated mutations (every truncation of each small seed, byte-flip
variants) through a throwaway local stub of the `libfuzzer-sys`
`fuzz_target!` macro (outside the repo, in `/tmp/opencode/fuzzcheck`).
That stub expands the same macro shape to a `main` that reads one file
or stdin and calls the target body once. This verifies the target code
compiles against the real `sieveplate-store` API and returns cleanly
on the seed/mutation set. It is not a libFuzzer campaign: no coverage
guidance, no sanitizer build, far fewer iterations. First real
campaigns still need the commands above on a networked machine.

One trivial panic found by inspection while preparing these targets
and fixed in the same change: `chunkdedup::materialize` preallocated
`total_len` bytes from a stored manifest, so a manifest claiming
`total_len = u64::MAX` panicked with a capacity overflow instead of
returning an error. The preallocation is now capped at 64 MiB (the
exact-length check after the loop is unchanged) and
`corpus/snapshot_manifest/hostile-total-len` pins the regression.

Known intentional panic, excluded by the target: `chunk_hashes` with
`chunk_size == 0` panics by documented contract (caller bug, not
input). The `snapshot_manifest` target never passes zero.

## CI notes (not wired up yet)

Suggested first CI job, once a networked runner is acceptable (this
repo's durability workflow is the model): a `workflow_dispatch`-only
job that installs nightly + cargo-fuzz, builds all targets, runs each
for a fixed `-max_total_time` (start at 120s), and uploads
`fuzz/artifacts/` on failure. Long campaigns belong on Kaggle via
`kaggle-run` with the corpus checked in here as seeds; upload any new
crash corpus entries back to `fuzz/corpus/<target>/` with the fix.
Do not run fuzzing in blocking PR CI until iteration cost and flake
rate are known from the dispatch-only job.
