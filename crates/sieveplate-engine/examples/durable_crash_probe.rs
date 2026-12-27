//! Durable-mode mid-crash probe.
//! Run: create N counter cells (persist_on_turn=true), send pipelined increments,
//! then caller kills the process at a random point.
//! Verify: reopen, read every counter. Every value must be a valid integer (no torn state).

use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use std::time::Duration;

const HOST: &str = "crash";
const VAT: &str = "v0";

fn port(name: &str) -> sieveplate_core::Port {
    sieveplate_core::Port::new(HOST, VAT, name)
}

async fn make_host(root: &std::path::Path) -> Result<Host, Box<dyn std::error::Error>> {
    Ok(Host::start(
        HostConfig {
            host: HOST.into(),
            vats: vec![VAT.into()],
            mailbox_capacity: 8192,
            worker_exe: None,
            drain_on_shutdown: false,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        root,
    )?)
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "run".into());
    let root = std::path::PathBuf::from(
        std::env::args()
            .nth(2)
            .unwrap_or_else(|| "/tmp/sp-durable-crash".into()),
    );
    let n: usize = std::env::args()
        .nth(3)
        .and_then(|v| v.parse().ok())
        .unwrap_or(100);
    let conc: usize = std::env::args()
        .nth(4)
        .and_then(|v| v.parse().ok())
        .unwrap_or(32);

    if mode == "run" {
        std::fs::create_dir_all(&root)?;
        let host = make_host(&root).await?;
        for i in 0..n {
            host.create_cell_deferred(&CellSpec {
                name: format!("c{i}"),
                vat: VAT.into(),
                template: "builtin:counter".into(),
                caps: vec![],
                sleep_after_ms: None,
                persist_on_turn: true,
                max_restarts: 3,
                isolation: Isolation::Thread,
                sandbox: Default::default(),
                audit: Default::default(),
            })
            .await?;
        }
        println!("READY n={n} conc={conc}");
        let host = std::sync::Arc::new(host);
        let mut seq: u64 = 0;
        loop {
            let mut set: tokio::task::JoinSet<
                Result<(), Box<dyn std::error::Error + Send + Sync>>,
            > = tokio::task::JoinSet::new();
            for i in 0..n {
                let h = host.clone();
                let name = format!("c{i}");
                set.spawn(async move {
                    h.fabric
                        .call(port(&name), "add", b"1".to_vec(), Duration::from_secs(30))
                        .await
                        .map(|_| ())
                        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })
                });
                seq += 1;
                if set.len() >= conc {
                    if let Some(r) = set.join_next().await {
                        let _ = r
                            .map_err(|e| format!("join: {e}"))?
                            .map_err(|e| e.to_string());
                    }
                }
                if seq.is_multiple_of(500) {
                    println!("PROGRESS seq={seq}");
                }
            }
            while let Some(r) = set.join_next().await {
                let _ = r
                    .map_err(|e| format!("join: {e}"))?
                    .map_err(|e| e.to_string());
            }
        }
    } else if mode == "verify" {
        let host = make_host(&root).await?;
        let _ = host.recover_cells().await?;
        let mut bad = 0usize;
        let mut ok = 0usize;
        let mut total = 0i64;
        for i in 0..n {
            let r = host
                .fabric
                .call(
                    port(&format!("c{i}")),
                    "get",
                    b"".to_vec(),
                    Duration::from_secs(10),
                )
                .await;
            match r {
                Ok(bytes) => {
                    let s = String::from_utf8_lossy(&bytes).trim().to_string();
                    let parsed = s.parse::<i64>().ok().or_else(|| {
                        if bytes.len() == 8 {
                            Some(u64::from_le_bytes(bytes.clone().try_into().ok()?) as i64)
                        } else {
                            None
                        }
                    });
                    match parsed {
                        Some(v) if v >= 0 => {
                            ok += 1;
                            total += v;
                        }
                        _ => {
                            eprintln!("BAD cell=c{i} value={s:?} bytes={bytes:?}");
                            bad += 1;
                        }
                    }
                }
                Err(e) => {
                    eprintln!("ERR cell=c{i} err={e}");
                    bad += 1;
                }
            }
        }
        host.shutdown().await;
        println!("VERIFY ok={ok} bad={bad} n={n} total={total} persist=true");
        if bad > 0 {
            std::process::exit(2);
        }
    } else {
        eprintln!("unknown mode {mode}");
        std::process::exit(2);
    }
    Ok(())
}
