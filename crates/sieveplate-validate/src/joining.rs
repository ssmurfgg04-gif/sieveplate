//! `failover ... join`: a node joins a cluster under load (see the module
//! docs of [`crate::failover`]).

use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context};

use crate::failover::{cell_name, read_back, writer, CellStat, Conn, Nodes, Reply, Shared};
use crate::pct;

async fn owned(c: &mut Conn, node: usize) -> Option<u64> {
    match c.req(node, "OWNED").await {
        Reply::Line(l) => l.strip_prefix("OWNED ")?.trim().parse().ok(),
        _ => None,
    }
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

/// Wait for READY; the rest of the output is of no interest.
fn ready(k: &mut Child) -> anyhow::Result<()> {
    let mut line = String::new();
    BufReader::new(k.stdout.take().context("no stdout")?).read_line(&mut line)?;
    if !line.starts_with("READY") {
        return Err(anyhow!("node did not become ready: {line:?}"));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn drive(
    bucket: &str,
    trials: usize,
    ttl: u64,
    hold: u64,
    per_node: usize,
    nwriters: usize,
    load_s: f64,
    nodes: usize,
    base: u16,
    mode: &str,
) -> anyhow::Result<()> {
    if !["join", "join-kill-giver", "join-kill-joiner"].contains(&mode) || nodes < 2 {
        return Err(anyhow!("unknown mode {mode}, or fewer than 2 nodes"));
    }
    crate::netns::require_netns()?;
    let exe = std::env::current_exe()?.to_string_lossy().into_owned();
    let backend = crate::fencing::open_bucket(bucket)?.kind().to_string();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let old = nodes - 1;
    let each = (per_node * nodes).div_ceil(old);
    let total = each * old;
    for trial in 0..trials {
        let prefix = format!("j{}t{trial}", sieveplate_store::fencing::wall_ms());
        let port0 = base + (trial as u16 % 50) * 10;
        // Every trial starts on an empty bucket: this one ends by killing all
        // nodes at once, and what that leaves behind is work for the next.
        let bucket = &bucket
            .split(',')
            .map(|b| format!("{b}t{trial}"))
            .collect::<Vec<_>>()
            .join(",");
        let start = |i: usize, cells: usize| -> anyhow::Result<Child> {
            let mut argv = crate::netns::wrap_cmd(i);
            argv.push(exe.clone());
            let args = [
                "failover-node".to_string(),
                bucket.to_string(),
                format!("n{i}"),
                (port0 + i as u16).to_string(),
                ttl.to_string(),
                hold.to_string(),
                cells.to_string(),
                prefix.clone(),
            ];
            Command::new(&argv[0])
                .args(&argv[1..])
                .args(args)
                .env("SIEVE_VALIDATE_BALANCE", "1")
                .stdout(Stdio::piped())
                .spawn()
                .context("spawn node")
        };
        let mut kids = Nodes(Vec::new());
        for i in 0..old {
            kids.0.push(Some(start(i, each)?));
        }
        for k in kids.0.iter_mut().flatten() {
            ready(k)?;
        }
        let cells: Vec<String> = (0..old)
            .flat_map(|i| (0..each).map(move |j| (i, j)))
            .map(|(i, j)| cell_name(&prefix, i, j))
            .collect();
        let owner: HashMap<String, usize> = cells
            .iter()
            .enumerate()
            .map(|(k, c)| (c.clone(), k / each))
            .collect();
        let sh = Arc::new(Shared {
            stats: Mutex::new(
                cells
                    .iter()
                    .map(|c| (c.clone(), CellStat::default()))
                    .collect(),
            ),
            owner: Mutex::new(owner.clone()),
            kill_at: Mutex::new(None),
            stop: AtomicBool::new(false),
            acks: AtomicU64::new(0),
            lat: Mutex::new(Vec::new()),
            t0: Instant::now(),
        });
        let conn = || Conn {
            nodes,
            base_port: port0,
            ips: crate::netns::node_ips(nodes),
            conns: HashMap::new(),
        };
        let limit = Duration::from_millis(ttl + hold + 60_000);
        rt.block_on(async {
            let mut js = tokio::task::JoinSet::new();
            for w in 0..nwriters {
                let mine = cells.iter().skip(w).step_by(nwriters).cloned().collect();
                js.spawn(writer(sh.clone(), mine, nodes, port0, None));
            }
            let rate = |sh: Arc<Shared>, d: Duration| async move {
                let a = sh.acks.load(Ordering::Relaxed);
                let t = Instant::now();
                tokio::time::sleep(d).await;
                (sh.acks.load(Ordering::Relaxed) - a) as f64 / t.elapsed().as_secs_f64()
            };
            let steady = Duration::from_secs_f64((load_s * 0.4).max(1.0));
            tokio::time::sleep(Duration::from_secs(1)).await;
            let before = rate(sh.clone(), steady).await;
            let mut c = conn();

            // The join.
            let mut usual = Vec::new();
            for s in sh.stats.lock().unwrap().values_mut() {
                usual.push(std::mem::take(&mut s.max_gap_ms));
            }
            let acks0 = sh.acks.load(Ordering::Relaxed);
            let t = Instant::now();
            kids.0.push(Some(start(old, 0)?));
            let joiner = kids.0[old].as_mut().context("joiner")?;
            tokio::task::block_in_place(|| ready(joiner))?;
            let up = t.elapsed();
            let share = (total / nodes) as u64;
            let kill_after = match mode {
                "join" => None,
                // Somewhere in the middle, elsewhere each time.
                _ => Some((share * (trial as u64 % 3 + 1) / 4).max(1)),
            };
            let mut first = None;
            let mut even = None;
            while t.elapsed() < limit {
                let n = owned(&mut c, old).await.unwrap_or(0);
                if n > 0 && first.is_none() {
                    first = Some(t.elapsed());
                }
                if kill_after.is_some_and(|k| n >= k) {
                    break;
                }
                if n >= share {
                    let mut all = vec![n];
                    for i in 0..old {
                        all.push(owned(&mut c, i).await.unwrap_or(0));
                    }
                    let (min, max) = (all.iter().min(), all.iter().max());
                    if all.iter().sum::<u64>() == total as u64
                        && max.zip(min).is_some_and(|(a, b)| a - b <= 1)
                    {
                        even = Some(t.elapsed());
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(3)).await;
            }
            let while_moving = (sh.acks.load(Ordering::Relaxed) - acks0) as f64
                / t.elapsed().as_secs_f64();
            let mut back = None;
            if kill_after.is_some() {
                let victim = if mode == "join-kill-joiner" { old } else { trial % old };
                if let Some(mut k) = kids.0[victim].take() {
                    k.kill()?;
                    *sh.kill_at.lock().unwrap() = Some(Instant::now());
                    k.wait()?;
                }
                let t = Instant::now();
                while t.elapsed() < limit {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    let st = sh.stats.lock().unwrap();
                    if st.values().all(|s| s.recovered_ms.is_some()) {
                        back = Some(t.elapsed());
                        break;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
            let after = rate(sh.clone(), steady).await;
            sh.stop.store(true, Ordering::Relaxed);
            while js.join_next().await.is_some() {}

            // Check every counter, and who has it.
            let (mut loss, mut dup, mut acked, mut unsure, mut twice) = (0u64, 0u64, 0u64, 0u64, 0u64);
            let (mut moved, mut stayed) = (Vec::new(), Vec::new());
            let now = sh.owner.lock().unwrap().clone();
            for cell in &cells {
                let v = read_back(&mut c, cell, now[cell], Duration::from_secs(30))
                    .await
                    .ok_or_else(|| anyhow!("could not read back {cell}"))?;
                let mut serving = 0;
                for (i, _) in kids.0.iter().enumerate().filter(|(_, k)| k.is_some()) {
                    if let Reply::Line(l) = c.req(i, &format!("GET {cell}")).await {
                        serving += u64::from(l.starts_with("VAL "));
                    }
                }
                // (Cells may still move between two of these questions.)
                twice += u64::from(serving > 1 && kill_after.is_none());
                let st = sh.stats.lock().unwrap();
                let s = &st[cell];
                acked += s.acked;
                unsure += s.uncertain;
                loss += s.acked.saturating_sub(v);
                dup += v.saturating_sub(s.acked + s.uncertain);
                if v < s.acked || v > s.acked + s.uncertain {
                    eprintln!("LOSS or DUP {cell}: value {v}, acked {}, uncertain {}", s.acked, s.uncertain);
                }
                if now[cell] == owner[cell] { &mut stayed } else { &mut moved }.push(s.max_gap_ms);
            }
            println!(
                "RESULT {}",
                serde_json::json!({
                    "bench": "join-trial", "backend": backend, "mode": mode, "trial": trial,
                    "nodes": nodes, "cells": total, "writers": nwriters, "ttl_ms": ttl, "hold_ms": hold,
                    "ready_ms": ms(up), "first_cell_ms": first.map(ms), "even_ms": even.map(ms),
                    "moved": moved.len(),
                    "moved_wait_p50_ms": pct(&mut moved, 0.5), "moved_wait_p99_ms": pct(&mut moved, 0.99),
                    "stayed_wait_p50_ms": pct(&mut stayed, 0.5), "stayed_wait_p99_ms": pct(&mut stayed, 0.99),
                    "before_wait_p50_ms": pct(&mut usual, 0.5), "before_wait_p99_ms": pct(&mut usual, 0.99),
                    "writes_s_before": before, "writes_s_moving": while_moving, "writes_s_after": after,
                    "all_cells_back_ms": back.map(ms),
                    "acked": acked, "uncertain": unsure, "acked_lost": loss, "duplicates": dup,
                    "served_twice": twice,
                })
            );
            if kill_after.is_none() && even.is_none() {
                return Err(anyhow!("trial {trial}: the shares never got even"));
            }
            if kill_after.is_some() && back.is_none() {
                return Err(anyhow!("trial {trial}: some cells never came back"));
            }
            Ok(())
        })?;
    }
    Ok(())
}
