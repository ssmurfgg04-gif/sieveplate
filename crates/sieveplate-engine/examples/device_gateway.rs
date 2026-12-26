//! End-to-end device gateway demo.
//! One cell per device. Telemetry is pipelined. Idle devices sleep, wake on demand.
//! Crash/restart keeps device state.
//!
//! Usage:
//!   device_gateway run <root> <devices> <messages> [concurrency]
//!   device_gateway verify <root> <devices> <expected_total>
//!   device_gateway run-kill <root> <devices> <messages> [concurrency]
//!
//! run: create devices, send messages, snapshot manifest, evict, verify, shutdown.
//! run-kill: create devices, send messages, then exit(9) mid-flight (crash sim).
//! verify: restore from manifest, read totals, compare.

use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use std::io::Write;
use std::time::{Duration, Instant};

const HOST: &str = "gateway";
const VAT: &str = "devices";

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

fn manifest_path(root: &std::path::Path) -> std::path::PathBuf {
    root.join("manifest.tsv")
}

async fn write_manifest(
    host: &Host,
    root: &std::path::Path,
    devices: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut f = std::fs::File::create(manifest_path(root))?;
    for i in 0..devices {
        let name = format!("dev{i}");
        let hash = host.snapshot_cell(VAT, &name).await?;
        // also read value
        let v = host
            .fabric
            .call(port(&name), "get", b"".to_vec(), Duration::from_secs(10))
            .await?;
        let n: u64 = if v.len() >= 8 {
            u64::from_le_bytes(v[..8].try_into().unwrap())
        } else {
            0
        };
        writeln!(f, "{name}\t{hash}\t{n}")?;
    }
    f.sync_all()?;
    Ok(())
}

type ManifestEntry = (String, String, u64);

fn read_manifest(root: &std::path::Path) -> Result<Vec<ManifestEntry>, Box<dyn std::error::Error>> {
    let s = std::fs::read_to_string(manifest_path(root))?;
    let mut out = Vec::new();
    for line in s.lines() {
        let mut parts = line.splitn(3, '\t');
        let name = parts.next().unwrap_or("").to_string();
        let hash = parts.next().unwrap_or("").to_string();
        let total: u64 = parts.next().unwrap_or("0").parse().unwrap_or(0);
        if !name.is_empty() {
            out.push((name, hash, total));
        }
    }
    Ok(out)
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "run".into());
    let root = std::path::PathBuf::from(
        std::env::args()
            .nth(2)
            .unwrap_or_else(|| "/tmp/sp-gateway".into()),
    );
    let devices: usize = std::env::args()
        .nth(3)
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000);
    let messages: usize = std::env::args()
        .nth(4)
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000);
    let concurrency: usize = std::env::args()
        .nth(5)
        .and_then(|v| v.parse().ok())
        .unwrap_or(128);

    if mode == "run" || mode == "run-kill" || mode == "send" {
        std::fs::create_dir_all(&root)?;
        let host = make_host(&root).await?;
        if mode != "send" {
            for i in 0..devices {
                host.create_cell_deferred(&CellSpec {
                    name: format!("dev{i}"),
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
        } else {
            // restore existing cells by name from manifest (if present) or just wake on demand
            if manifest_path(&root).exists() {
                let manifest = read_manifest(&root)?;
                for (name, hash, _) in &manifest {
                    let _ = host
                        .restore_cell_deferred(VAT, name, "builtin:counter", hash, false)
                        .await;
                }
            }
        }
        let t0 = Instant::now();
        let host = std::sync::Arc::new(host);
        let mut set: tokio::task::JoinSet<Result<(), Box<dyn std::error::Error + Send + Sync>>> =
            tokio::task::JoinSet::new();
        for i in 0..messages {
            let h = host.clone();
            let name = format!("dev{}", i % devices);
            set.spawn(async move {
                h.fabric
                    .call(port(&name), "add", b"1".to_vec(), Duration::from_secs(30))
                    .await
                    .map(|_| ())
                    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })
            });
            if set.len() >= concurrency {
                if let Some(r) = set.join_next().await {
                    let inner = r.map_err(|e| format!("join: {e}"))?;
                    inner.map_err(|e| e.to_string())?;
                }
            }
            if mode == "run-kill" && i == messages / 2 {
                eprintln!("run-kill: exiting mid-flight at i={i}");
                std::process::exit(9);
            }
        }
        while let Some(r) = set.join_next().await {
            let inner = r.map_err(|e| format!("join: {e}"))?;
            inner.map_err(|e| e.to_string())?;
        }
        let msg_ms = t0.elapsed().as_millis();

        let host = std::sync::Arc::try_unwrap(host).map_err(|_| "host still in use")?;
        write_manifest(&host, &root, devices).await?;
        let names: Vec<String> = (0..devices).map(|i| format!("dev{i}")).collect();
        let t1 = Instant::now();
        let _ = host.scale_to_zero_many(VAT, &names).await?;
        let evict_ms = t1.elapsed().as_millis();
        host.shutdown().await;
        println!("RESULT {{\"mode\":\"{mode}\",\"devices\":{devices},\"messages\":{messages},\"concurrency\":{concurrency},\"msg_ms\":{msg_ms},\"msg_per_s\":{:.1},\"evict_ms\":{evict_ms}}}", (messages as f64)*1000.0/(msg_ms.max(1) as f64));
    } else if mode == "verify" || mode == "verify-min" {
        let manifest = read_manifest(&root)?;
        if manifest.is_empty() {
            return Err("empty manifest".into());
        }
        let host = make_host(&root).await?;
        let mut total: u64 = 0;
        let mut expected: u64 = 0;
        let mut bad = 0usize;
        for (name, hash, exp) in &manifest {
            expected += *exp;
            // restore from manifest snapshot (works after restart/eviction)
            let _ = host
                .restore_cell_deferred(VAT, name, "builtin:counter", hash, false)
                .await;
            let v = host
                .fabric
                .call(port(name), "get", b"".to_vec(), Duration::from_secs(10))
                .await?;
            let n: u64 = if v.len() >= 8 {
                u64::from_le_bytes(v[..8].try_into().unwrap())
            } else {
                u64::MAX
            };
            if n != *exp {
                bad += 1;
                eprintln!("MISMATCH {name} got={n} expected={exp}");
            }
            total += n;
        }
        host.shutdown().await;
        println!(
            "VERIFY devices={} total={} expected={} bad={bad}",
            manifest.len(),
            total,
            expected
        );
        let arg_expected: u64 = std::env::args()
            .nth(4)
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        if bad > 0 {
            std::process::exit(2);
        }
        if mode == "verify-min" {
            let min_total = arg_expected;
            if min_total > 0 && total < min_total {
                eprintln!("TOTAL_BELOW_MIN total={total} min={min_total}");
                std::process::exit(2);
            }
        } else {
            if arg_expected > 0 && total != arg_expected {
                eprintln!("TOTAL_MISMATCH total={total} expected={arg_expected}");
                std::process::exit(2);
            }
        }
    } else {
        eprintln!("unknown mode {mode}");
        std::process::exit(2);
    }
    Ok(())
}
