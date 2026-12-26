//! Million-cell probe: memory economics + wake storm (backlog §2.1-2.3).
//!
//! Creates N cells, measures RSS per awake cell, evicts them all
//! (scale-to-zero), measures RSS per asleep cell, then wakes all of them
//! (a wake storm) and finally destroys everything to check for leaks.
//!
//! Run: cargo run -p sieveplate-engine --release --example million_cells -- [N] [single|bulk]
//! Modes: `single` evicts one cell per scale_to_zero call. `bulk`
//! evicts in chunks of 10,000 via scale_to_zero_many (one flush per
//! chunk), the same batch path idle passivation uses. In bulk mode
//! the JSON latency samples are per-chunk averages, labelled via
//! `evict_latency_sample`.
//! Output: human table on stderr, JSON on stdout.

use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use std::time::Instant;

fn pct(sorted: &mut [u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    sorted.sort_unstable();
    let idx = (((sorted.len() as f64) - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1).and_then(|v| v.parse().ok()))
        })
        .unwrap_or(0)
}

fn dir_size(path: &std::path::Path) -> u64 {
    fn rec(p: &std::path::Path) -> u64 {
        let mut s = 0u64;
        if let Ok(rd) = std::fs::read_dir(p) {
            for e in rd.flatten() {
                let ft = match e.file_type() {
                    Ok(t) => t,
                    Err(_) => continue,
                };
                if ft.is_dir() {
                    s += rec(&e.path());
                } else {
                    s += e.metadata().map(|m| m.len()).unwrap_or(0);
                }
            }
        }
        s
    }
    rec(path)
}

fn main() {
    let n: u64 = std::env::args()
        .nth(1)
        .and_then(|a| a.parse().ok())
        .unwrap_or(100_000);
    let sample: usize = 400;
    let root = std::env::temp_dir().join(format!("sieve-mc-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let ev = rt.block_on(async {
        let nvats: usize = std::env::args()
            .nth(3)
            .and_then(|a| a.parse().ok())
            .unwrap_or(1);
        let vat_names: Vec<String> = (0..nvats.max(1))
            .map(|i| if i == 0 { "core".to_string() } else { format!("v{i}") })
            .collect();
        let host = Host::start(
            HostConfig {
                host: "probe".into(),
                vats: vat_names.clone(),
                mailbox_capacity: 4096,
                worker_exe: None,
                drain_on_shutdown: true,
                max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
            },
            &root,
        )
        .unwrap();
        let rss0 = rss_kb();
        let t0 = Instant::now();

        // create N cells, sampling the first `sample` create latencies
        let mut lat = Vec::with_capacity(sample);
        for i in 0..n {
            let cell = CellSpec {
                name: format!("m{i}"),
                vat: vat_names[(i as usize) % vat_names.len()].clone(),
                template: "builtin:echo".into(),
                caps: vec![],
                sleep_after_ms: None,
                persist_on_turn: true,
                max_restarts: 3,
                isolation: Isolation::Thread,
                sandbox: Default::default(),
                audit: Default::default(),
            };
            if (i as usize) < sample {
                let s = Instant::now();
                host.create_cell_deferred(&cell).await.unwrap();
                lat.push(s.elapsed().as_micros() as u64);
            } else {
                host.create_cell_deferred(&cell).await.unwrap();
            }
        }
        let create_total = t0.elapsed();
        let rss_awake = rss_kb();
        let awake_bytes = ((rss_awake - rss0) * 1024) / n;
        let cp50 = pct(&mut lat, 0.50);
        let cp99 = pct(&mut lat, 0.99);

        // evict everything: scale-to-zero (snapshot -> CAS stub)
        let bulk = std::env::args().nth(2).map(|a| a == "bulk").unwrap_or(false);
        let mut evict_lat = Vec::with_capacity(sample);
        let t1 = Instant::now();
        if bulk {
            const CHUNK: u64 = 10_000;
            for (vi, vat) in vat_names.iter().enumerate() {
                let mut start = vi as u64;
                while start < n {
                    let end = (start + CHUNK * vat_names.len() as u64).min(n);
                    let names: Vec<String> = (start..end)
                        .step_by(vat_names.len().max(1))
                        .map(|i| format!("m{i}"))
                        .collect();
                    let cs = Instant::now();
                    let results = host.scale_to_zero_many(vat, &names).await.unwrap();
                    for r in &results {
                        r.as_ref().unwrap();
                    }
                    if (evict_lat.len() as u64) < sample as u64 {
                        let per = cs.elapsed().as_micros() / names.len() as u128;
                        for _ in 0..names.len().min(sample - evict_lat.len()) {
                            evict_lat.push(per as u64);
                        }
                    }
                    start = end;
                }
            }
        } else {
            for i in 0..n {
                let name = format!("m{i}");
                if (i as usize) < sample {
                    let s = Instant::now();
                    host.scale_to_zero(&vat_names[(i as usize) % vat_names.len()], &name).await.unwrap();
                    evict_lat.push(s.elapsed().as_micros() as u64);
                } else {
                    host.scale_to_zero(&vat_names[(i as usize) % vat_names.len()], &name).await.unwrap();
                }
            }
        }
        let evict_total = t1.elapsed();
        host.trim_allocator();
        let rss_asleep = rss_kb();
        let asleep_bytes = ((rss_asleep - rss0) * 1024) / n;
        let ep50 = pct(&mut evict_lat, 0.50);
        let ep99 = pct(&mut evict_lat, 0.99);

        // wake storm: restore every stub
        let mut wake_lat = Vec::with_capacity(sample);
        let t2 = Instant::now();
        if bulk {
            const WCHUNK: u64 = 10_000;
            for (vi, vat) in vat_names.iter().enumerate() {
                let mut start = vi as u64;
                while start < n {
                    let end = (start + WCHUNK * vat_names.len() as u64).min(n);
                    let names: Vec<String> = (start..end)
                        .step_by(vat_names.len().max(1))
                        .map(|i| format!("m{i}"))
                        .collect();
                    let cs = Instant::now();
                    let results = host.wake_many(vat, &names).await.unwrap();
                    for r in &results {
                        r.as_ref().unwrap();
                    }
                    if (wake_lat.len() as u64) < sample as u64 {
                        let per = cs.elapsed().as_micros() / names.len() as u128;
                        for _ in 0..names.len().min(sample - wake_lat.len()) {
                            wake_lat.push(per as u64);
                        }
                    }
                    start = end;
                }
            }
        } else {
            for i in 0..n {
                let name = format!("m{i}");
                let vat = &vat_names[(i as usize) % vat_names.len()];
                if (i as usize) < sample {
                    let s = Instant::now();
                    host.wake(vat, &name).await.unwrap();
                    wake_lat.push(s.elapsed().as_micros() as u64);
                } else {
                    host.wake(vat, &name).await.unwrap();
                }
            }
        }
        let wake_total = t2.elapsed();
        let rss_reawake = rss_kb();
        let wp50 = pct(&mut wake_lat, 0.50);
        let wp95 = pct(&mut wake_lat, 0.95);
        let wp99 = pct(&mut wake_lat, 0.99);

        // destroy everything; check RSS returns toward baseline
        let mut del_lat = Vec::with_capacity(sample);
        let t3 = Instant::now();
        for i in 0..n {
            let name = format!("m{i}");
            if (i as usize) < sample {
                let s = Instant::now();
                host.destroy_cell_deferred(&vat_names[(i as usize) % vat_names.len()], &name).await.unwrap();
                del_lat.push(s.elapsed().as_micros() as u64);
            } else {
                host.destroy_cell_deferred(&vat_names[(i as usize) % vat_names.len()], &name).await.unwrap();
            }
        }
        let del_total = t3.elapsed();
        host.trim_allocator();
        let rss_after_del = rss_kb();
        let dp50 = pct(&mut del_lat, 0.50);
        let dp99 = pct(&mut del_lat, 0.99);

        // storage footprint + compaction reclaim
        let store_bytes = dir_size(&root);
        let log = host.event_log();
        let log_len = log.len().unwrap();
        let t4 = Instant::now();
        let compacted = log.compact(log_len.saturating_sub(100)).unwrap();
        let compact_s = t4.elapsed().as_secs_f64();
        let store_bytes_after = dir_size(&root);

        host.shutdown().await;

        let j = serde_json::json!({
            "cells": n,
            "evict_mode": if bulk { "bulk" } else { "single" },
            "vats": vat_names.len(),
            "wake_latency_sample": if bulk { "chunk_average" } else { "per_cell" },
            "evict_batch_size": if bulk { 10000 } else { 1 },
            "evict_latency_sample": if bulk { "chunk_average" } else { "per_cell" },
            "rss_baseline_kb": rss0,
            "rss_awake_kb": rss_awake,
            "rss_asleep_kb": rss_asleep,
            "rss_reawake_kb": rss_reawake,
            "rss_after_delete_kb": rss_after_del,
            "awake_bytes_per_cell": awake_bytes,
            "asleep_bytes_per_cell": asleep_bytes,
            "create_p50_us": cp50, "create_p99_us": cp99,
            "create_total_s": create_total.as_secs_f64(),
            "create_us_per_cell": (create_total.as_micros() as f64) / n as f64,
            "evict_p50_us": ep50, "evict_p99_us": ep99,
            "evict_total_s": evict_total.as_secs_f64(),
            "evict_us_per_cell": (evict_total.as_micros() as f64) / n as f64,
            "wake_p50_us": wp50, "wake_p95_us": wp95, "wake_p99_us": wp99,
            "wake_total_s": wake_total.as_secs_f64(),
            "wake_us_per_cell": (wake_total.as_micros() as f64) / n as f64,
            "destroy_p50_us": dp50, "destroy_p99_us": dp99,
            "destroy_total_s": del_total.as_secs_f64(),
            "wake_throughput_cells_per_s": n as f64 / wake_total.as_secs_f64(),
            "store_bytes_all": store_bytes,
            "store_bytes_after_compact": store_bytes_after,
            "compact_deleted_segments": compacted,
            "compact_s": compact_s,
            "event_log_records": log_len,
            "disk_bytes_per_cell": store_bytes as f64 / n as f64,
        });
        eprintln!(
            "cells {n}: awake {awake_bytes} B/cell, asleep {asleep_bytes} B/cell | create {:.1} µs/cell (p50 {cp50}µs), evict {:.1} µs/cell, wake-all {:.1} µs/cell ({:.0} cells/s), destroy {:.1} µs/cell",
            (create_total.as_micros() as f64) / n as f64,
            (evict_total.as_micros() as f64) / n as f64,
            (wake_total.as_micros() as f64) / n as f64,
            n as f64 / wake_total.as_secs_f64(),
            (del_total.as_micros() as f64) / n as f64,
        );
        eprintln!(
            "rss: base {rss0} kB -> awake {rss_awake} kB -> asleep {rss_asleep} kB -> re-awake {rss_reawake} kB -> after-delete {rss_after_del} kB"
        );
        eprintln!(
            "disk: {store_bytes} B total ({:.1} B/cell) -> {store_bytes_after} B after compact (removed {compacted} segments in {compact_s:.2}s); log records {log_len}",
            store_bytes as f64 / n as f64
        );
        j
    });

    println!("{}", serde_json::to_string_pretty(&ev).unwrap());
}
