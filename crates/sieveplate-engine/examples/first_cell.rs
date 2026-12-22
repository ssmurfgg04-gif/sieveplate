//! Your first cell, end to end (walk-through: docs/your-first-cell.md).
//!
//!     cargo run -p sieveplate-engine --example first_cell
//!
//! A `tally` cell counts votes. It shows the four things a cell gets from
//! the runtime: transactional turns (a failed turn rolls back), replies,
//! durable state (`persist_on_turn`), and recovery after a restart.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sieveplate_core::{BoxedCell, Cell, CellError, CellFactory, Envelope, Port, TurnCtx};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};

/// The cell: private state + a message handler.
#[derive(Default)]
struct Tally {
    votes: BTreeMap<String, u64>,
}

#[async_trait]
impl Cell for Tally {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            "vote" => {
                let name = String::from_utf8(env.payload.clone())
                    .map_err(|_| CellError::Other("vote: payload must be UTF-8".into()))?;
                // Change state first, validate after: an Err rolls the whole
                // turn back, so a rejected vote leaves no trace.
                *self.votes.entry(name.clone()).or_default() += 1;
                if name.trim().is_empty() {
                    return Err(CellError::Other("vote: empty name".into()));
                }
                ctx.set_reply(self.votes[&name].to_le_bytes().to_vec());
            }
            "top" => {
                let best = self.votes.iter().max_by_key(|(_, n)| **n);
                let text = best.map(|(k, n)| format!("{k}={n}")).unwrap_or_default();
                ctx.set_reply(text.into_bytes());
            }
            other => return Err(CellError::Other(format!("tally: unknown kind {other}"))),
        }
        Ok(())
    }

    // State in and out of bytes: used for rollback, sleep and persistence.
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        serde_json::to_vec(&self.votes).map_err(|e| CellError::Other(e.to_string()))
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        self.votes = serde_json::from_slice(data).map_err(|e| CellError::Other(e.to_string()))?;
        Ok(())
    }
}

/// The template: how the runtime builds a fresh cell.
struct TallyTemplate;

impl CellFactory for TallyTemplate {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::new(Tally::default()))
    }
    fn descriptor(&self) -> String {
        "app:tally/v1".into()
    }
}

fn host(root: &std::path::Path) -> Result<Host, Box<dyn std::error::Error>> {
    let host = Host::start(
        HostConfig {
            host: "demo".into(),
            vats: vec!["core".into()],
            mailbox_capacity: 1024,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        root,
    )?;
    host.registry.register("app:tally", Arc::new(TallyTemplate));
    Ok(host)
}

async fn call(h: &Host, kind: &str, payload: &[u8]) -> Result<Vec<u8>, CellError> {
    h.fabric
        .call(
            Port::new("demo", "core", "votes"),
            kind,
            payload.to_vec(),
            Duration::from_secs(5),
        )
        .await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::env::temp_dir().join(format!("sieve-first-cell-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);

    let h = host(&root)?;
    h.create_cell(&CellSpec {
        name: "votes".into(),
        vat: "core".into(),
        template: "app:tally".into(),
        caps: vec![],
        sleep_after_ms: Some(1_000), // asleep (no CPU) after 1 s idle
        persist_on_turn: true,       // reply only after the turn is on disk
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    })
    .await?;

    for v in ["ada", "grace", "ada"] {
        let n = call(&h, "vote", v.as_bytes()).await?;
        println!("vote {v:<6} -> {}", u64::from_le_bytes(n[..8].try_into()?));
    }
    let bad = call(&h, "vote", b" ").await;
    println!("vote ' '    -> {} (rolled back)", bad.unwrap_err());
    let top = call(&h, "top", b"").await?;
    println!("top         -> {}", String::from_utf8_lossy(&top));

    // Restart the host on the same directory: the cell comes back as it was.
    h.shutdown().await;
    drop(h);
    let h = host(&root)?;
    h.recover_cells().await?;
    let top = call(&h, "top", b"").await?;
    println!("after restart, top -> {}", String::from_utf8_lossy(&top));
    assert_eq!(top, b"ada=2");
    h.shutdown().await;
    Ok(())
}
