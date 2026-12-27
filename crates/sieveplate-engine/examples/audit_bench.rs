//! The slow spots named by the code audit of 26 December 2026. Uses only the
//! public API of older trees, so the same file builds against them
//! (`audit-ab.yml` does that).
//!
//! `audit_bench <case> <dir> ...`, one `RESULT {json}` line per number:
//!
//! * `storm <dir> <cells> <k>...`: k sleeping cells of a vat of `cells` get a
//!   message at once, with nothing of them in the page cache (needs root, or
//!   `sudo` without a password)
//! * `state <dir>`: one small change to a durable Rust cell that hands over
//!   its whole state, by state size
//! * `ledger <dir>`: one transaction's four steps in the coordinator's
//!   ledger, by the number of transactions it already holds
//! * `turns <dir>`: small messages to cells that are awake, in memory and
//!   durable: what the other cases must not cost
//! * `cells <dir>`: make and destroy single cells, one caller or 64

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sieveplate_core::{
    BoxedCell, Cell, CellError, CellFactory, Envelope, Port, TransactionCoordinator,
    TransactionParticipant, TurnCtx,
};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};

const LIMIT: Duration = Duration::from_secs(600);

/// A count and ballast that does not compress or repeat. `size` makes it
/// that big; anything else adds one, in the middle of the state.
#[derive(Default)]
struct Ballast(Vec<u8>);

fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut x = (seed + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.extend_from_slice(&x.to_le_bytes());
    }
    out.truncate(len);
    out
}

#[async_trait::async_trait]
impl Cell for Ballast {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        if env.kind == "size" {
            let p: Vec<u64> = env
                .payload
                .chunks(8)
                .map(|c| u64::from_le_bytes(c.try_into().unwrap()))
                .collect();
            self.0 = noise(p[0] as usize, p[1]);
        } else {
            let at = self.0.len() / 2;
            if let Some(b) = self.0.get_mut(at) {
                *b = b.wrapping_add(1);
            }
        }
        ctx.set_reply(vec![1]);
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(self.0.clone())
    }
    fn restore(&mut self, d: &[u8]) -> Result<(), CellError> {
        self.0 = d.to_vec();
        Ok(())
    }
}

struct Make;
impl CellFactory for Make {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::<Ballast>::default())
    }
    fn descriptor(&self) -> String {
        "ballast/v1".into()
    }
}

fn host(dir: &Path) -> Host {
    let h = Host::start(
        HostConfig {
            host: "b".into(),
            vats: vec!["v".into()],
            mailbox_capacity: 4096,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: 1_000_000,
        },
        dir,
    )
    .unwrap();
    h.registry.register("ballast", Arc::new(Make));
    h
}

async fn cell(h: &Host, name: &str, durable: bool) {
    h.create_cell(&CellSpec {
        name: name.into(),
        vat: "v".into(),
        template: "ballast".into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: durable,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    })
    .await
    .unwrap();
}

async fn call(h: &Host, name: &str, kind: &str, payload: Vec<u8>) {
    h.fabric
        .call(Port::new("b", "v", name), kind, payload, LIMIT)
        .await
        .unwrap();
}

fn size(len: usize, seed: usize) -> Vec<u8> {
    [(len as u64).to_le_bytes(), (seed as u64).to_le_bytes()].concat()
}

fn pct(ms: &mut [f64], p: f64) -> f64 {
    ms.sort_by(f64::total_cmp);
    ms[((ms.len() - 1) as f64 * p) as usize]
}

async fn storm(dir: &Path, cells: usize, ks: &[usize]) {
    let h = Arc::new(host(dir));
    let name = |i: usize| format!("c{i}");
    for from in (0..cells).step_by(2_000) {
        let part: Vec<usize> = (from..cells.min(from + 2_000)).collect();
        // (Together: each waits for the disk.)
        let made = part.iter().map(|&i| {
            let h = Arc::clone(&h);
            tokio::spawn(async move { cell(&h, &format!("c{i}"), false).await })
        });
        for c in made.collect::<Vec<_>>() {
            c.await.unwrap();
        }
        // 1 to 16 KiB, most of them small.
        let calls = part.iter().map(|&i| {
            let h = Arc::clone(&h);
            let len = 1024 << (i.wrapping_mul(2_654_435_761) % 17 / 4).min(4);
            tokio::spawn(async move { call(&h, &format!("c{i}"), "size", size(len, i)).await })
        });
        for c in calls.collect::<Vec<_>>() {
            c.await.unwrap();
        }
        let names: Vec<String> = part.iter().map(|&i| name(i)).collect();
        for r in h.scale_to_zero_many("v", &names).await.unwrap() {
            r.unwrap();
        }
    }
    let mut next = 0;
    for &k in ks {
        let dropped = std::process::Command::new("sudo")
            .args(["-n", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"])
            .status()
            .is_ok_and(|s| s.success());
        let started = Instant::now();
        let calls: Vec<_> = (0..k)
            .map(|j| {
                // Far apart, and never the same cell twice.
                let i = (next + j).wrapping_mul(7_919) % cells;
                let h = Arc::clone(&h);
                tokio::spawn(async move {
                    call(&h, &format!("c{i}"), "add", vec![]).await;
                    started.elapsed().as_secs_f64() * 1e3
                })
            })
            .collect();
        next += k;
        let mut ms = Vec::with_capacity(k);
        for c in calls {
            ms.push(c.await.unwrap());
        }
        println!(
            "RESULT {}",
            serde_json::json!({"case": "storm", "size": k, "unit": "ms until all answered",
                "value": started.elapsed().as_secs_f64() * 1e3,
                "p50_ms": pct(&mut ms, 0.5), "cells": cells, "cold": dropped})
        );
    }
    h.shutdown().await;
}

async fn state(dir: &Path) {
    let h = host(dir);
    for (len, n) in [
        (100, 400),
        (1 << 10, 400),
        (4 << 10, 400),
        (16 << 10, 400),
        (100 << 10, 200),
        (1 << 20, 100),
        (10 << 20, 20),
    ] {
        let name = format!("s{len}");
        cell(&h, &name, true).await;
        call(&h, &name, "size", size(len, 1)).await;
        let mut ms = Vec::new();
        for _ in 0..n {
            let t = Instant::now();
            call(&h, &name, "add", vec![]).await;
            ms.push(t.elapsed().as_secs_f64() * 1e3);
        }
        let p99 = pct(&mut ms, 0.99);
        println!(
            "RESULT {}",
            serde_json::json!({"case": "state", "size": len, "unit": "ms per message",
                "value": pct(&mut ms, 0.5), "p99_ms": p99})
        );
    }
    h.shutdown().await;
}

fn ledger(dir: &Path) {
    let parts = |i: usize| {
        (0..2)
            .map(|p| TransactionParticipant {
                port: format!("b/v/cell-{i}-{p}"),
                rollback_hash: "a".repeat(64),
            })
            .collect::<Vec<_>>()
    };
    for held in [0usize, 1_000, 10_000, 100_000] {
        let path = dir.join(format!("{held}")).join("transactions.json");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        // As every version so far has written it.
        let old: Vec<_> = (0..held)
            .map(|i| {
                serde_json::json!({"id": format!("tx-{i}"), "idempotency_key": format!("old-{i}"),
                    "participants": parts(i), "phase": "committed",
                    "prepare_epoch": 1, "commit_epoch": i})
            })
            .collect();
        std::fs::write(&path, serde_json::to_vec_pretty(&old).unwrap()).unwrap();
        let mut c = TransactionCoordinator::open(&path).unwrap();
        let mut ms = Vec::new();
        let started = Instant::now();
        for i in 0..200 {
            let t = Instant::now();
            let tx = c.begin(format!("new-{i}"), parts(i)).unwrap();
            c.prepare(&tx.id).unwrap();
            c.commit(&tx.id, 1).unwrap();
            ms.push(t.elapsed().as_secs_f64() * 1e3);
            if started.elapsed() > Duration::from_secs(20) {
                break;
            }
        }
        println!(
            "RESULT {}",
            serde_json::json!({"case": "ledger", "size": held, "unit": "ms per transaction",
                "value": pct(&mut ms, 0.5)})
        );
    }
}

async fn turns(dir: &Path) {
    let h = Arc::new(host(dir));
    for (kind, durable, per) in [("in memory", false, 20_000), ("durable", true, 1_000)] {
        for i in 0..64 {
            cell(&h, &format!("{durable}{i}"), durable).await;
        }
        let started = Instant::now();
        let senders: Vec<_> = (0..16)
            .map(|s| {
                let h = Arc::clone(&h);
                tokio::spawn(async move {
                    for m in 0..per {
                        let c = format!("{durable}{}", (s * 4 + m) % 64);
                        call(&h, &c, "add", vec![]).await;
                    }
                })
            })
            .collect();
        for s in senders {
            s.await.unwrap();
        }
        println!(
            "RESULT {}",
            serde_json::json!({"case": format!("turns, {kind}"), "size": 16, "unit": "messages/s",
                "value": (16 * per) as f64 / started.elapsed().as_secs_f64()})
        );
    }
    h.shutdown().await;
}

async fn cells(dir: &Path) {
    let h = Arc::new(host(dir));
    for callers in [1usize, 64] {
        let per = 2_000 / callers.min(4);
        for making in [true, false] {
            let started = Instant::now();
            let all: Vec<_> = (0..callers)
                .map(|s| {
                    let h = Arc::clone(&h);
                    tokio::spawn(async move {
                        let mut us = Vec::with_capacity(per);
                        for m in 0..per {
                            let name = format!("{callers}-{s}-{m}");
                            let t = Instant::now();
                            if making {
                                cell(&h, &name, true).await;
                            } else {
                                h.destroy_cell("v", &name).await.unwrap();
                            }
                            us.push(t.elapsed().as_secs_f64() * 1e3);
                        }
                        us
                    })
                })
                .collect();
            let mut ms = Vec::new();
            for c in all {
                ms.extend(c.await.unwrap());
            }
            let rate = ms.len() as f64 / started.elapsed().as_secs_f64();
            let what = if making { "make" } else { "destroy" };
            for (unit, value) in [("ms, median", pct(&mut ms, 0.5)), ("cells/s", rate)] {
                println!(
                    "RESULT {}",
                    serde_json::json!({"case": format!("{what} a cell"), "size": callers,
                        "unit": unit, "value": value, "p99_ms": pct(&mut ms, 0.99)})
                );
            }
        }
    }
    h.shutdown().await;
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let dir = Path::new(&args[1]);
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir).unwrap();
    let nums: Vec<usize> = args[2..].iter().map(|a| a.parse().unwrap()).collect();
    let rt = tokio::runtime::Runtime::new().unwrap();
    match args[0].as_str() {
        "storm" => rt.block_on(storm(dir, nums[0], &nums[1..])),
        "state" => rt.block_on(state(dir)),
        "ledger" => ledger(dir),
        "turns" => rt.block_on(turns(dir)),
        "cells" => rt.block_on(cells(dir)),
        other => panic!("no case '{other}'"),
    }
    let _ = std::fs::remove_dir_all(dir);
}
