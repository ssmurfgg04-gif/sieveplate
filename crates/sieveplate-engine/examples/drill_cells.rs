//! Backup/restore drill helper: populate a persistent store with N cells
//! and leave it asleep on disk, or reopen a restored store, count its
//! cells, and wake a sample. Used by tools/drill_backup_restore.sh.
//!
//! Unlike million_cells (which destroys every cell before exiting to
//! check for leaks), populate stops after scale-to-zero + shutdown, so
//! the store on disk is a real backup candidate: `sieve store backup`
//! refuses a root a running host holds open, so populate must exit (and
//! release the event-log flock) before the backup step runs.
//!
//! Run:
//!   cargo run -p sieveplate-engine --release --example drill_cells -- populate <root> <n>
//!   cargo run -p sieveplate-engine --release --example drill_cells -- verify <root> <n> <sample>
//!
//! Human progress goes to stderr; stdout gets one JSON object (last line).

use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use std::time::Instant;

fn host_config() -> HostConfig {
    HostConfig {
        host: "drill".into(),
        vats: vec!["core".into()],
        mailbox_capacity: 4096,
        worker_exe: None,
        drain_on_shutdown: true,
        max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
    }
}

fn cell_spec(i: u64) -> CellSpec {
    CellSpec {
        name: format!("m{i}"),
        vat: "core".into(),
        template: "builtin:echo".into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn populate(root: &std::path::Path, n: u64) -> Result<(), Box<dyn std::error::Error>> {
    if root.exists() {
        let nonempty = std::fs::read_dir(root)?.next().is_some();
        if nonempty {
            return Err(
                format!("populate: root {} exists and is not empty", root.display()).into(),
            );
        }
    }
    let rt = runtime();
    rt.block_on(async {
        let host = Host::start(host_config(), root)?;
        let t0 = Instant::now();
        for i in 0..n {
            host.create_cell_deferred(&cell_spec(i)).await?;
            if i > 0 && i % 10_000 == 0 {
                eprintln!("populate: created {i}/{n} cells");
            }
        }
        let create_s = t0.elapsed().as_secs_f64();
        // Bulk evict, one flush per chunk, same path idle passivation uses.
        let t1 = Instant::now();
        const CHUNK: u64 = 10_000;
        let mut start = 0u64;
        while start < n {
            let end = (start + CHUNK).min(n);
            let names: Vec<String> = (start..end).map(|i| format!("m{i}")).collect();
            let results = host.scale_to_zero_many("core", &names).await?;
            for r in &results {
                r.as_ref().map_err(|e| e.to_string())?;
            }
            eprintln!("populate: asleep through {end}/{n} cells");
            start = end;
        }
        let evict_s = t1.elapsed().as_secs_f64();
        host.shutdown().await;
        println!(
            "{}",
            serde_json::json!({
                "mode": "populate",
                "cells": n,
                "create_s": create_s,
                "evict_s": evict_s,
            })
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    })
}

fn sample_indices(n: u64, sample: u64) -> Vec<u64> {
    if n == 0 || sample == 0 {
        return Vec::new();
    }
    if sample >= n {
        return (0..n).collect();
    }
    if sample == 1 {
        return vec![0];
    }
    (0..sample).map(|k| k * (n - 1) / (sample - 1)).collect()
}

fn verify(root: &std::path::Path, n: u64, sample: u64) -> Result<(), Box<dyn std::error::Error>> {
    let rt = runtime();
    let (count_ok, woke, status_count) = rt.block_on(async {
        let host = Host::start(host_config(), root)?;
        let t0 = Instant::now();
        let rep = host.recover_cells().await?;
        let recovered = rep.recovered.len() as u64;
        let fresh = rep.fresh.len() as u64;
        let missing = rep.missing_snapshot.len() as u64;
        let failed = rep.failed.len() as u64;
        let status_count = host.cells_status().await.len() as u64;
        let count_ok = missing == 0 && failed == 0 && recovered + fresh == n && status_count == n;
        let mut woke = 0u64;
        if count_ok {
            for i in sample_indices(n, sample) {
                host.wake("core", &format!("m{i}")).await?;
                woke += 1;
            }
        }
        eprintln!(
            "verify: recovered {} fresh {} missing {} failed {} status {} woke {} in {:.2}s",
            recovered,
            fresh,
            missing,
            failed,
            status_count,
            woke,
            t0.elapsed().as_secs_f64()
        );
        host.shutdown().await;
        Ok::<(bool, u64, u64), Box<dyn std::error::Error>>((count_ok, woke, status_count))
    })?;
    let expected_woke = sample_indices(n, sample).len() as u64;
    let ok = count_ok && woke == expected_woke;
    println!(
        "{}",
        serde_json::json!({
            "mode": "verify",
            "cells_expected": n,
            "status_count": status_count,
            "count_ok": count_ok,
            "sample": sample,
            "woke": woke,
            "ok": ok,
        })
    );
    if ok {
        Ok(())
    } else {
        Err("verify: cell count or sample wake failed (see JSON above)".into())
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let mode = args.get(1).map(|s| s.as_str()).unwrap_or("");
    let root = args
        .get(2)
        .map(std::path::PathBuf::from)
        .unwrap_or_default();
    let n: u64 = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(0);
    match mode {
        "populate" => {
            if n == 0 {
                return Err("usage: drill_cells populate <root> <n>".into());
            }
            populate(&root, n)
        }
        "verify" => {
            let sample: u64 = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(32);
            verify(&root, n, sample)
        }
        _ => Err("usage: drill_cells populate <root> <n> | verify <root> <n> <sample>".into()),
    }
}
