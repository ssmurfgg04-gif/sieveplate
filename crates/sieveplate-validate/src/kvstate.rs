//! Durable turn latency vs `builtin:kv` state size.
//!
//! One durable kv cell is filled to roughly 1 KB / 100 KB / 1 MB / 10 MB
//! (100 entries of size/100 bytes each), then small durable puts (100 B
//! value, one hot key) are timed. With whole-state snapshots per durable
//! turn the latency grows with the state; with delta commits it should be
//! roughly flat for small writes.
//!
//! `kv-state <dir> [--sizes 1024,102400,1048576,10485760] [--ops 300]`

use crate::pct;
use sieveplate_core::Port;
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use std::time::{Duration, Instant};

fn flag(a: &[String], name: &str) -> Option<String> {
    a.iter()
        .position(|x| x == name)
        .and_then(|i| a.get(i + 1).cloned())
}

async fn put(h: &Host, p: &Port, k: &str, v: &str) -> anyhow::Result<()> {
    h.fabric
        .call(
            p.clone(),
            "put",
            serde_json::to_vec(&serde_json::json!({"k": k, "v": v}))?,
            Duration::from_secs(120),
        )
        .await?;
    Ok(())
}

pub fn run(a: &[String]) -> anyhow::Result<()> {
    let dir = std::path::PathBuf::from(a.first().cloned().unwrap_or_else(|| "/tmp".into()));
    let sizes: Vec<usize> = flag(a, "--sizes")
        .unwrap_or_else(|| "1024,102400,1048576,10485760".into())
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .collect();
    let ops: usize = flag(a, "--ops").and_then(|s| s.parse().ok()).unwrap_or(300);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        for size in sizes {
            let root = dir.join(format!("kvstate-{size}"));
            let _ = std::fs::remove_dir_all(&root);
            let h = Host::start(
                HostConfig {
                    host: "g".into(),
                    vats: vec!["v0".into()],
                    mailbox_capacity: 4096,
                    worker_exe: None,
                    drain_on_shutdown: true,
                    max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
                },
                &root,
            )?;
            h.create_cell(&CellSpec {
                name: "kv".into(),
                vat: "v0".into(),
                template: "builtin:kv".into(),
                caps: vec![],
                sleep_after_ms: None,
                persist_on_turn: true,
                max_restarts: 0,
                isolation: Isolation::Thread,
                sandbox: Default::default(),
                audit: Default::default(),
            })
            .await?;
            let p = Port::new("g", "v0", "kv");
            let val = "x".repeat((size / 100).max(1));
            for i in 0..100 {
                put(&h, &p, &format!("fill{i:03}"), &val).await?;
            }
            let small = "s".repeat(100);
            for _ in 0..20 {
                put(&h, &p, "hot", &small).await?;
            }
            let n = if size >= 10 << 20 { ops.min(100) } else { ops };
            let mut v = Vec::with_capacity(n);
            let t0 = Instant::now();
            for i in 0..n {
                let s = Instant::now();
                put(&h, &p, &format!("hot{}", i % 8), &small).await?;
                v.push(s.elapsed().as_secs_f64() * 1e6);
            }
            let el = t0.elapsed().as_secs_f64();
            let j = serde_json::json!({"suite":"kv-state","test":"durable_kv_put",
                "state_bytes":size,"n":n,"ops_s":((n as f64)/el).round(),
                "p50_us":pct(&mut v,0.5),"p99_us":pct(&mut v,0.99),"max_us":pct(&mut v,1.0)});
            println!("RESULT {j}");
            h.shutdown().await;
            let _ = std::fs::remove_dir_all(&root);
        }
        Ok(())
    })
}
