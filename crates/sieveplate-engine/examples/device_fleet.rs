//! Realistic device-fleet benchmark: one cell per device.
//! Each device is a builtin:counter cell with its own state and lifecycle.
//! Measures create, telemetry messages, sleep (scale_to_zero), wake,
//! RSS and store size. Heavy runs should go to Kaggle or GitHub runners.
//!
//! Usage: device_fleet <devices> <vats> <msg_rounds> <concurrency> <persist_on_turn:1|0>
//! Example: device_fleet 100000 4 1 256 1

use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use std::time::Instant;

const HOST: &str = "fleet";
const TEMPLATE: &str = "builtin:counter";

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

fn dir_bytes(path: &std::path::Path) -> u64 {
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

fn port(vat: &str, name: &str) -> sieveplate_core::Port {
    sieveplate_core::Port::new(HOST, vat, name)
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let n: usize = std::env::args()
        .nth(1)
        .and_then(|v| v.parse().ok())
        .unwrap_or(10_000);
    let vats_n: usize = std::env::args()
        .nth(2)
        .and_then(|v| v.parse().ok())
        .unwrap_or(4);
    let rounds: usize = std::env::args()
        .nth(3)
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let concurrency: usize = std::env::args()
        .nth(4)
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let persist_on_turn: bool = std::env::args().nth(5).map(|v| v != "0").unwrap_or(true);

    let store_dir =
        std::env::temp_dir().join(format!("sp-fleet-{n}-{vats_n}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&store_dir);
    std::fs::create_dir_all(&store_dir)?;
    let vats: Vec<String> = (0..vats_n).map(|i| format!("v{i}")).collect();
    let host = Host::start(
        HostConfig {
            host: HOST.into(),
            vats: vats.clone(),
            mailbox_capacity: 4096,
            worker_exe: None,
            drain_on_shutdown: false,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        &store_dir,
    )?;

    let t0 = Instant::now();
    for i in 0..n {
        let vat = vats[i % vats_n].clone();
        host.create_cell_deferred(&CellSpec {
            name: format!("dev{i}"),
            vat,
            template: TEMPLATE.into(),
            caps: vec![],
            sleep_after_ms: None,
            persist_on_turn,
            max_restarts: 3,
            isolation: Isolation::Thread,
            sandbox: Default::default(),
            audit: Default::default(),
        })
        .await?;
        if i > 0 && i % 100_000 == 0 {
            eprintln!("created {i}/{n}");
        }
    }
    let create_ms = t0.elapsed().as_millis();
    let rss_create_kb = rss_kb();
    let store_create_bytes = dir_bytes(&store_dir);

    let msg_n = n.min(100_000) * rounds;
    let t1 = Instant::now();
    let host = std::sync::Arc::new(host);
    let mut set: tokio::task::JoinSet<Result<u128, Box<dyn std::error::Error + Send + Sync>>> =
        tokio::task::JoinSet::new();
    let mut sent = 0usize;
    let mut lat_us: Vec<u128> = Vec::with_capacity(msg_n);
    for r in 0..rounds {
        for i in 0..n.min(100_000) {
            let vat = vats[i % vats_n].clone();
            let host = host.clone();
            set.spawn(async move {
                let t = Instant::now();
                host.fabric
                    .call(
                        port(&vat, &format!("dev{i}")),
                        "add",
                        b"1".to_vec(),
                        std::time::Duration::from_secs(30),
                    )
                    .await
                    .map(|_| t.elapsed().as_micros())
                    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })
            });
            sent += 1;
            if set.len() >= concurrency {
                if let Some(r) = set.join_next().await {
                    lat_us.push(
                        r.map_err(|e| format!("join: {e}"))?
                            .map_err(|e| e.to_string())?,
                    );
                }
            }
        }
        eprintln!("msg round {}/{rounds} sent={sent}", r + 1);
    }
    while let Some(r) = set.join_next().await {
        lat_us.push(
            r.map_err(|e| format!("join: {e}"))?
                .map_err(|e| e.to_string())?,
        );
    }
    let msg_ms = t1.elapsed().as_millis();
    lat_us.sort_unstable();
    let p50 = *lat_us.get(lat_us.len() / 2).unwrap_or(&0);
    let p99 = *lat_us.get(lat_us.len() * 99 / 100).unwrap_or(&0);
    let pmax = *lat_us.last().unwrap_or(&0);
    let host = std::sync::Arc::try_unwrap(host).map_err(|_| "host still in use")?;

    let t2 = Instant::now();
    for (vi, vat) in vats.iter().enumerate() {
        let names: Vec<String> = (0..n)
            .filter(|i| i % vats_n == vi)
            .map(|i| format!("dev{i}"))
            .collect();
        let _ = host.scale_to_zero_many(vat, &names).await?;
    }
    let evict_ms = t2.elapsed().as_millis();
    let rss_sleep_kb = rss_kb();
    let store_evict_bytes = dir_bytes(&store_dir);

    let wake_n = n.min(100_000);
    let t3 = Instant::now();
    for (vi, vat) in vats.iter().enumerate() {
        let names: Vec<String> = (0..wake_n)
            .filter(|i| i % vats_n == vi)
            .map(|i| format!("dev{i}"))
            .collect();
        let _ = host.wake_many(vat, &names).await?;
    }
    let wake_ms = t3.elapsed().as_millis();
    let rss_wake_kb = rss_kb();

    println!(
        "RESULT {{\"n\":{n},\"vats\":{vats_n},\"rounds\":{rounds},\"concurrency\":{concurrency},\"persist_on_turn\":{persist_on_turn},\"create_ms\":{create_ms},\"create_per_s\":{:.1},\"msg_n\":{msg_n},\"msg_ms\":{msg_ms},\"msg_per_s\":{:.1},\"msg_p50_us\":{p50},\"msg_p99_us\":{p99},\"msg_pmax_us\":{pmax},\"evict_ms\":{evict_ms},\"wake_n\":{wake_n},\"wake_ms\":{wake_ms},\"wake_per_s\":{:.1},\"rss_create_kb\":{rss_create_kb},\"rss_sleep_kb\":{rss_sleep_kb},\"rss_wake_kb\":{rss_wake_kb},\"store_create_bytes\":{store_create_bytes},\"store_evict_bytes\":{store_evict_bytes},\"rss_per_cell_create_bytes\":{:.1},\"rss_per_cell_sleep_bytes\":{:.1}}}",
        (n as f64) * 1000.0 / (create_ms.max(1) as f64),
        (msg_n as f64) * 1000.0 / (msg_ms.max(1) as f64),
        (wake_n as f64) * 1000.0 / (wake_ms.max(1) as f64),
        (rss_create_kb as f64) * 1024.0 / (n as f64),
        (rss_sleep_kb as f64) * 1024.0 / (n as f64),
    );

    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&store_dir);
    Ok(())
}
