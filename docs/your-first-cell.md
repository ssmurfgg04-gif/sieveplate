# Your first cell

A cell is a small transactional actor: private state, one message at a
time, and the runtime takes care of rollback, sleep, persistence and
restart. The full program is
[`crates/sieveplate-engine/examples/first_cell.rs`](../crates/sieveplate-engine/examples/first_cell.rs):

```bash
cargo run -p sieveplate-engine --example first_cell
```

```text
vote ada    -> 1
vote grace  -> 1
vote ada    -> 2
vote ' '    -> vote: empty name (rolled back)
top         -> ada=2
after restart, top -> ada=2
```

## 1. Add the dependency

```toml
[dependencies]
sieveplate = { git = "https://github.com/ssmurfgg04-gif/sieveplate" }  # or "0.1" once on crates.io
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
async-trait = "0.1"
```

## 2. Write the cell

Implement three methods: `handle` (one message = one turn), `snapshot` and
`restore` (state to and from bytes).

```rust
#[async_trait]
impl Cell for Tally {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            "vote" => { /* change state; ctx.set_reply(..) */ }
            other => return Err(CellError::Other(format!("unknown kind {other}"))),
        }
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> { /* serialize */ }
    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> { /* deserialize */ }
}
```

Returning `Err` (or panicking) rolls the turn back: state returns to what
it was before the message, and no message the turn tried to send leaves.

## 3. Register a template and create the cell

```rust
host.registry.register("app:tally", Arc::new(TallyTemplate));
host.create_cell(&CellSpec { name: "votes".into(), template: "app:tally".into(),
    persist_on_turn: true, sleep_after_ms: Some(1_000), /* ... */ }).await?;
```

- `persist_on_turn: true`: the reply leaves only after the turn is on disk.
- `sleep_after_ms`: an idle cell is written out and costs no CPU; the next
  message wakes it.

## 4. Call it

From Rust: `host.fabric.call(Port::new("demo", "core", "votes"), "vote", payload, timeout)`.
From any language: run it under `sieve run` with an `[api]` section and
call `POST /v1/call/core/votes/vote` ([HTTP API](http-api.md)).

## 5. Restart

Start a host on the same directory and call `recover_cells()`: every cell
comes back at its last committed state. Across machines, use
[cluster mode](cluster-mode.md).

## Without Rust

Any `wasm32-wasip1` program can be a cell (`isolation = "wasm"`); see
`examples/system-wasm.toml` and [wasm-abi.md](wasm-abi.md).
