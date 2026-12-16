//! Object tier + lease fencing measurements (two hosts = two processes).
//!
//! * `takeover <bucket> <trials> <ttl_ms> <hold_ms>` — per trial: spawn a
//!   holder PROCESS that owns a cell and renews its lease, SIGKILL it at a
//!   pseudo-random point in its renew cycle, and time until this process
//!   (the standby host) serves the cell (lease claimed after expiry +
//!   confirmed-loss hold, state imported from the bucket, a read answered
//!   with the acknowledged value).
//! * `tier-bench <bucket> <n> <state_bytes>` — checkpoint ack latency and
//!   throughput per durability tier (off / async / durable).
//!
//! `<bucket>` is `fs:<dir>` or `s3:<prefix>` (S3 settings from
//! `SIEVE_S3_*`).

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context};
use sieveplate_engine::ObjectTier;
use sieveplate_engine::{CellSpec, ClusterNode, DurabilityTier, Host, HostConfig, Isolation};
use sieveplate_store::{FsBucket, LeaseConfig, ObjectStore, S3Bucket, S3Config};

use crate::pct;

pub fn open_bucket(spec: &str) -> anyhow::Result<Arc<dyn ObjectStore>> {
    if let Some(d) = spec.strip_prefix("fs:") {
        return Ok(Arc::new(FsBucket::open(d)?));
    }
    if let Some(p) = spec.strip_prefix("s3:") {
        let cfg = S3Config::from_env().ok_or_else(|| anyhow!("SIEVE_S3_* not set"))?;
        return Ok(Arc::new(S3Bucket::open(cfg, p)?));
    }
    Err(anyhow!("bucket spec must be fs:<dir> or s3:<prefix>"))
}

fn kv(name: &str) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: "builtin:kv".into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn host(name: &str, root: &std::path::Path) -> anyhow::Result<Arc<Host>> {
    let _ = std::fs::remove_dir_all(root);
    Ok(Arc::new(Host::start(
        HostConfig {
            host: name.into(),
            vats: vec!["core".into()],
            mailbox_capacity: 4096,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        root,
    )?))
}

fn lease_cfg(ttl_ms: u64, hold_ms: u64) -> LeaseConfig {
    LeaseConfig {
        ttl: Duration::from_millis(ttl_ms),
        loss_hold: Duration::from_millis(hold_ms),
        safety_margin: Duration::from_millis((ttl_ms / 10).max(10)),
    }
}

fn put_json(k: &str, v: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({"k": k, "v": v})).unwrap()
}

/// Child: own `cell`, checkpoint an acknowledged value, renew forever.
pub fn holder(a: &[String]) -> anyhow::Result<()> {
    let bucket = open_bucket(&a[0])?;
    let cell = a[1].clone();
    let ttl: u64 = a[2].parse()?;
    let hold: u64 = a[3].parse()?;
    let root = std::path::PathBuf::from(&a[4]);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let node = ClusterNode::new(host("holder", &root)?, bucket, lease_cfg(ttl, hold));
        node.create(&kv(&cell)).await?;
        node.call(
            "core",
            &cell,
            "put",
            put_json("k", &format!("acked-{cell}")),
        )
        .await?;
        node.checkpoint("core", &cell).await?;
        println!("READY");
        use std::io::Write;
        std::io::stdout().flush()?;
        loop {
            tokio::time::sleep(Duration::from_millis(ttl / 4)).await;
            let lost = node.renew_all();
            if !lost.is_empty() {
                eprintln!("holder lost {lost:?}");
            }
        }
    })
}

/// Parent: the standby host.
pub fn takeover(a: &[String]) -> anyhow::Result<()> {
    let spec = a[0].clone();
    let trials: usize = a.get(1).and_then(|s| s.parse().ok()).unwrap_or(20);
    let ttl: u64 = a.get(2).and_then(|s| s.parse().ok()).unwrap_or(1000);
    let hold: u64 = a.get(3).and_then(|s| s.parse().ok()).unwrap_or(10_000);
    let bucket = open_bucket(&spec)?;
    let exe = std::env::current_exe()?;
    let work = std::env::temp_dir().join(format!("sieve-takeover-{}", std::process::id()));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let standby = Arc::new(ClusterNode::new(
            host("standby", &work.join("standby"))?,
            bucket.clone(),
            lease_cfg(ttl, hold),
        ));
        // Keep adopted leases alive while the trial reads them back.
        let _renew = standby.start_renewal();
        let mut ms = Vec::new();
        let tag = sieveplate_store::fencing::wall_ms();
        for i in 0..trials {
            let cell = format!("t{tag}x{ttl}x{hold}x{i}");
            let mut child = Command::new(&exe)
                .args([
                    "takeover-holder",
                    &spec,
                    &cell,
                    &ttl.to_string(),
                    &hold.to_string(),
                    &work.join(format!("holder{i}")).to_string_lossy(),
                ])
                .stdout(Stdio::piped())
                .spawn()
                .context("spawn holder")?;
            let mut line = String::new();
            BufReader::new(child.stdout.take().unwrap()).read_line(&mut line)?;
            if line.trim() != "READY" {
                let _ = child.kill();
                return Err(anyhow!("holder did not become ready: {line:?}"));
            }
            // Kill at a pseudo-random point of the renew cycle.
            let jitter = u64::from_le_bytes(crate::blob(i as u64 + 1, 8).try_into().unwrap())
                % (ttl / 4).max(1);
            tokio::time::sleep(Duration::from_millis(jitter)).await;
            child.kill()?; // SIGKILL
            let t0 = Instant::now();
            child.wait()?;
            loop {
                match standby.adopt("core", &cell, None).await {
                    Ok(_) => break,
                    Err(_) if t0.elapsed() < Duration::from_millis(ttl + hold + 30_000) => {
                        tokio::time::sleep(Duration::from_millis(2)).await
                    }
                    Err(e) => return Err(anyhow!("takeover never happened: {e}")),
                }
            }
            let v = standby
                .call("core", &cell, "get", b"k".to_vec())
                .await
                .map_err(|e| anyhow!("standby read: {e}"))?;
            let dt = t0.elapsed().as_secs_f64() * 1e3;
            if v != format!("acked-{cell}").into_bytes() {
                return Err(anyhow!("trial {i}: acknowledged value lost"));
            }
            ms.push(dt);
            standby.host.destroy_cell("core", &cell).await?;
        }
        let (mn, mx) = (
            ms.iter().cloned().fold(f64::MAX, f64::min),
            ms.iter().cloned().fold(0.0, f64::max),
        );
        let p50 = pct(&mut ms.clone(), 0.50);
        let p95 = pct(&mut ms.clone(), 0.95);
        println!(
            "RESULT {}",
            serde_json::json!({
                "bench": "takeover", "backend": bucket.kind(), "trials": trials,
                "ttl_ms": ttl, "hold_ms": hold,
                "p50_ms": p50, "p95_ms": p95, "min_ms": mn, "max_ms": mx,
                "zero_loss": true,
            })
        );
        standby.host.shutdown().await;
        let _ = std::fs::remove_dir_all(&work);
        Ok(())
    })
}

/// Checkpoint ack latency + throughput per tier.
pub fn tier_bench(a: &[String]) -> anyhow::Result<()> {
    let bucket = open_bucket(&a[0])?;
    let n: usize = a.get(1).and_then(|s| s.parse().ok()).unwrap_or(200);
    let state: usize = a.get(2).and_then(|s| s.parse().ok()).unwrap_or(4096);
    let root = std::env::temp_dir().join(format!("sieve-tierbench-{}", std::process::id()));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let h = host("tb", &root)?;
        h.create_cell(&kv("b")).await?;
        let port = sieveplate_core::Port::new("tb", "core", "b");
        let big = "x".repeat(state);
        h.fabric
            .call(port.clone(), "put", put_json("big", &big), Duration::from_secs(5))
            .await?;
        for mode in [
            DurabilityTier::Off,
            DurabilityTier::Async,
            DurabilityTier::Durable,
        ] {
            let tier = ObjectTier::new(bucket.clone(), mode);
            let mut lat = Vec::with_capacity(n);
            let t0 = Instant::now();
            for i in 0..n {
                h.fabric
                    .call(
                        port.clone(),
                        "put",
                        put_json("i", &i.to_string()),
                        Duration::from_secs(5),
                    )
                    .await?;
                let s = Instant::now();
                tier.checkpoint_cell(&h, "core", "b", 1).await?;
                lat.push(s.elapsed().as_secs_f64() * 1e6);
            }
            let ack_elapsed = t0.elapsed().as_secs_f64();
            tier.flush();
            let drained = t0.elapsed().as_secs_f64();
            let errs = tier.take_errors();
            if !errs.is_empty() {
                return Err(anyhow!("{mode:?} upload errors: {errs:?}"));
            }
            println!(
                "RESULT {}",
                serde_json::json!({
                    "bench": "tier", "backend": bucket.kind(), "mode": format!("{mode:?}").to_lowercase(),
                    "n": n, "state_bytes": state,
                    "ack_p50_us": pct(&mut lat.clone(), 0.50),
                    "ack_p95_us": pct(&mut lat.clone(), 0.95),
                    "ack_per_s": n as f64 / ack_elapsed,
                    "durable_per_s": n as f64 / drained,
                })
            );
        }
        h.shutdown().await;
        let _ = std::fs::remove_dir_all(&root);
        Ok(())
    })
}
