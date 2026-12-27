//! Realistic-state cell probe (backlog item 15): the million_cells ladder
//! uses empty echo workers only, so this mirrors it with cells that carry
//! a few capability grants, one durable timer each, and a queued backlog
//! of echo envelopes. Compare its bytes-per-cell against million_cells at
//! the same N to price realistic state.
//!
//! Run: cargo run -p sieveplate-engine --release --example realistic_cells -- [N] [vats]
//! (note: unlike million_cells, argv[2] here is the vat count, not a mode)
//! Defaults: N=2000, vats=1. The default N is small on purpose: the timer
//! queue rewrites its whole file on every schedule (see sieveplate-core
//! timer tests), so scheduling one timer per cell is roughly quadratic
//! today and the timer-schedule seconds are reported separately below.
//! Output: human table on stderr, JSON on stdout.

use sieveplate_core::{DurableTimer, Envelope, Port};
use sieveplate_engine::{CapSpec, CellSpec, Host, HostConfig, Isolation};
use std::time::Instant;

const CAPS_PER_CELL: usize = 3;
const BACKLOG_PER_CELL: usize = 3;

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
        .unwrap_or(2_000);
    let nvats: usize = std::env::args()
        .nth(2)
        .and_then(|a| a.parse().ok())
        .unwrap_or(1);
    let root = std::env::temp_dir().join(format!("sieve-real-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let ev = rt.block_on(async {
        let vat_names: Vec<String> = (0..nvats.max(1))
            .map(|i| {
                if i == 0 {
                    "core".to_string()
                } else {
                    format!("v{i}")
                }
            })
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
        let vat_of = |i: u64| vat_names[(i as usize) % vat_names.len()].clone();
        let rss0 = rss_kb();

        // Create N cells, each carrying CAPS_PER_CELL grants.
        let t0 = Instant::now();
        for i in 0..n {
            let vat = vat_of(i);
            let name = format!("r{i}");
            let caps = vec![
                CapSpec {
                    to: format!("{vat}/{name}"),
                    rights: vec!["send".into(), "call".into()],
                },
                CapSpec {
                    to: format!("{vat}/r0"),
                    rights: vec!["send".into()],
                },
                CapSpec {
                    to: format!("{vat}/r1"),
                    rights: vec!["call".into()],
                },
            ];
            host.create_cell_deferred(&CellSpec {
                name,
                vat,
                template: "builtin:echo".into(),
                caps,
                sleep_after_ms: None,
                // State footprint probe, not an fsync probe: durable-turn
                // costs are covered by the ctl test suite.
                persist_on_turn: false,
                max_restarts: 3,
                isolation: Isolation::Thread,
                sandbox: Default::default(),
                audit: Default::default(),
            })
            .await
            .unwrap();
        }
        let create_total = t0.elapsed();

        // One durable timer per cell, all due far in the future so none
        // fire during the probe.
        let deadline = sieveplate_core::now_ms() + 3_600_000;
        let t1 = Instant::now();
        for i in 0..n {
            host.schedule_timer(DurableTimer {
                id: format!("tm-{i}"),
                deadline_ms: deadline,
                target: format!("probe/{}/r{i}", vat_of(i)),
                kind: "__timer".into(),
                payload: vec![0u8; 8],
                idempotency_key: format!("realistic-{i}"),
                firing_epoch: 0,
            })
            .unwrap();
        }
        let timer_total = t1.elapsed();
        let timers_path = root.join("timers.json");
        let timer_file_bytes = std::fs::metadata(&timers_path)
            .map(|m| m.len())
            .unwrap_or(0);

        // Queued backlog: fire-and-forget echo envelopes per cell. RSS is
        // sampled right after enqueue; turns may already have drained
        // some of them, which the JSON labels honestly.
        let t2 = Instant::now();
        for i in 0..n {
            let port = Port::new("probe", vat_of(i), format!("r{i}"));
            for k in 0..BACKLOG_PER_CELL {
                host.fabric
                    .deliver(Envelope::new(
                        port.clone(),
                        "echo",
                        format!("backlog-{i}-{k}").into_bytes(),
                    ))
                    .await
                    .unwrap();
            }
        }
        let backlog_total = t2.elapsed();
        let rss_queued = rss_kb();
        let queued_bytes = ((rss_queued - rss0) * 1024) / n;

        // Evict everything (snapshot to CAS stub), then wake and destroy,
        // mirroring million_cells phases.
        let t3 = Instant::now();
        for i in 0..n {
            host.scale_to_zero(&vat_of(i), &format!("r{i}"))
                .await
                .unwrap();
        }
        let evict_total = t3.elapsed();
        host.trim_allocator();
        let rss_asleep = rss_kb();
        let asleep_bytes = ((rss_asleep - rss0) * 1024) / n;

        let t4 = Instant::now();
        for i in 0..n {
            host.wake(&vat_of(i), &format!("r{i}")).await.unwrap();
        }
        let wake_total = t4.elapsed();
        let rss_reawake = rss_kb();

        let t5 = Instant::now();
        for i in 0..n {
            host.destroy_cell_deferred(&vat_of(i), &format!("r{i}"))
                .await
                .unwrap();
        }
        let destroy_total = t5.elapsed();
        host.trim_allocator();
        let rss_after_del = rss_kb();

        let store_bytes = dir_size(&root);
        host.shutdown().await;

        serde_json::json!({
            "cells": n,
            "vats": vat_names.len(),
            "caps_per_cell": CAPS_PER_CELL,
            "timers_per_cell": 1,
            "backlog_per_cell": BACKLOG_PER_CELL,
            "rss_baseline_kb": rss0,
            "rss_queued_kb": rss_queued,
            "rss_asleep_kb": rss_asleep,
            "rss_reawake_kb": rss_reawake,
            "rss_after_delete_kb": rss_after_del,
            "queued_bytes_per_cell": queued_bytes,
            "asleep_bytes_per_cell": asleep_bytes,
            "create_total_s": create_total.as_secs_f64(),
            "create_us_per_cell": create_total.as_micros() as f64 / n as f64,
            "timer_schedule_total_s": timer_total.as_secs_f64(),
            "timer_schedule_us_per_cell": timer_total.as_micros() as f64 / n as f64,
            "timer_file_bytes": timer_file_bytes,
            "timer_file_bytes_per_timer": timer_file_bytes as f64 / n as f64,
            "backlog_enqueue_total_s": backlog_total.as_secs_f64(),
            "evict_total_s": evict_total.as_secs_f64(),
            "evict_us_per_cell": evict_total.as_micros() as f64 / n as f64,
            "wake_total_s": wake_total.as_secs_f64(),
            "wake_us_per_cell": wake_total.as_micros() as f64 / n as f64,
            "destroy_total_s": destroy_total.as_secs_f64(),
            "store_bytes_all": store_bytes,
            "disk_bytes_per_cell": store_bytes as f64 / n as f64,
        })
    });

    println!("{}", serde_json::to_string_pretty(&ev).unwrap());
    eprintln!(
        "realistic cells {}: queued {} B/cell, asleep {} B/cell | create {:.1} us/cell, \
         timer-schedule {:.1} us/cell ({} B/timer), evict {:.1} us/cell, wake {:.1} us/cell, \
         disk {:.1} B/cell",
        ev["cells"].as_u64().unwrap_or(0),
        ev["queued_bytes_per_cell"].as_u64().unwrap_or(0),
        ev["asleep_bytes_per_cell"].as_u64().unwrap_or(0),
        ev["create_us_per_cell"].as_f64().unwrap_or(0.0),
        ev["timer_schedule_us_per_cell"].as_f64().unwrap_or(0.0),
        ev["timer_file_bytes_per_timer"].as_f64().unwrap_or(0.0),
        ev["evict_us_per_cell"].as_f64().unwrap_or(0.0),
        ev["wake_us_per_cell"].as_f64().unwrap_or(0.0),
        ev["disk_bytes_per_cell"].as_f64().unwrap_or(0.0),
    );
}
