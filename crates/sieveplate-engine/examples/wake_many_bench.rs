use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use std::time::Instant;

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

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let n: usize = std::env::args()
        .nth(1)
        .and_then(|v| v.parse().ok())
        .unwrap_or(500);
    let mode = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "many".to_string());
    let store_dir = std::env::temp_dir().join(format!("sp-wakebench-{}-{}", std::process::id(), n));
    let _ = std::fs::remove_dir_all(&store_dir);
    std::fs::create_dir_all(&store_dir)?;

    let host = Host::start(
        HostConfig {
            host: "wakebench".into(),
            vats: vec!["v".into()],
            mailbox_capacity: 4096,
            worker_exe: None,
            drain_on_shutdown: false,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        &store_dir,
    )?;

    let t0 = Instant::now();
    for i in 0..n {
        let cell = CellSpec {
            name: format!("c{i}"),
            vat: "v".into(),
            template: "builtin:echo".into(),
            caps: vec![],
            sleep_after_ms: None,
            persist_on_turn: true,
            max_restarts: 3,
            isolation: Isolation::Thread,
            sandbox: Default::default(),
            audit: Default::default(),
        };
        host.create_cell_deferred(&cell).await?;
    }
    let create_ms = t0.elapsed().as_millis();

    for i in 0..n {
        host.scale_to_zero("v", &format!("c{i}")).await?;
    }
    let rss_sleep_kb = rss_kb();

    let t1 = Instant::now();
    match mode.as_str() {
        "single" => {
            for i in 0..n {
                host.wake("v", &format!("c{i}")).await?;
            }
        }
        _ => {
            let names: Vec<String> = (0..n).map(|i| format!("c{i}")).collect();
            let _ = host.wake_many("v", &names).await?;
        }
    }
    let wake_ms = t1.elapsed().as_millis();
    let rss_wake_kb = rss_kb();

    println!(
        "{{\"n\":{n},\"mode\":\"{mode}\",\"create_ms\":{create_ms},\"wake_ms\":{wake_ms},\"wake_ms_per_cell\":{:.4},\"rss_sleep_kb\":{rss_sleep_kb},\"rss_wake_kb\":{rss_wake_kb}}}",
        (wake_ms as f64) / (n as f64)
    );

    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&store_dir);
    Ok(())
}
