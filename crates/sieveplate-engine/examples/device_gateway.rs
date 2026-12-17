//! Small end-to-end device gateway demo.
//! One cell per device. Telemetry is pipelined. Idle devices sleep, wake on demand.
//! Crash/restart keeps device state.
//!
//! Usage:
//!   device_gateway run <root> <devices> <messages>
//!   device_gateway verify <root> <devices> <expected_total>

use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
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

    if mode == "run" {
        std::fs::create_dir_all(&root)?;
        let host = make_host(&root).await?;
        for i in 0..devices {
            host.create_cell(&CellSpec {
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
            if set.len() >= 128 {
                if let Some(r) = set.join_next().await {
                    r.map_err(|e| format!("join: {e}"))?
                        .map_err(|e| e.to_string())?;
                }
            }
        }
        while let Some(r) = set.join_next().await {
            r.map_err(|e| format!("join: {e}"))?
                .map_err(|e| e.to_string())?;
        }
        let msg_ms = t0.elapsed().as_millis();

        // sleep all idle devices
        let names: Vec<String> = (0..devices).map(|i| format!("dev{i}")).collect();
        let t1 = Instant::now();
        let _ = host.scale_to_zero_many(VAT, &names).await?;
        let evict_ms = t1.elapsed().as_millis();

        // wake one and read to prove state survived
        host.wake(VAT, "dev0").await?;
        let v = host
            .fabric
            .call(port("dev0"), "get", b"".to_vec(), Duration::from_secs(10))
            .await?;
        let v = String::from_utf8_lossy(&v).to_string();

        let host = std::sync::Arc::try_unwrap(host).map_err(|_| "host still in use")?;
        host.shutdown().await;
        println!(
            "RESULT {{\"mode\":\"run\",\"devices\":{devices},\"messages\":{messages},\"msg_ms\":{msg_ms},\"msg_per_s\":{:.1},\"evict_ms\":{evict_ms},\"dev0\":\"{v}\"}}",
            (messages as f64) * 1000.0 / (msg_ms.max(1) as f64)
        );
    } else if mode == "verify" {
        let host = make_host(&root).await?;
        let expected_total: i64 = std::env::args()
            .nth(4)
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let mut total = 0i64;
        for i in 0..devices {
            host.wake(VAT, &format!("dev{i}")).await?;
            let v = host
                .fabric
                .call(
                    port(&format!("dev{i}")),
                    "get",
                    b"".to_vec(),
                    Duration::from_secs(10),
                )
                .await?;
            let n: i64 = String::from_utf8_lossy(&v).trim().parse().unwrap_or(-1);
            if n < 0 {
                eprintln!("BAD dev{i} value={:?}", String::from_utf8_lossy(&v));
                std::process::exit(2);
            }
            total += n;
        }
        host.shutdown().await;
        println!("VERIFY total={total} expected={expected_total} devices={devices}");
        if expected_total > 0 && total != expected_total {
            std::process::exit(2);
        }
    } else {
        eprintln!("unknown mode {mode}");
        std::process::exit(2);
    }
    Ok(())
}
