//! vat-perf <dir> [idle_ns=10000,100000] [sleep_n=5000] [turns=5000]
//!
//! Vat hot/idle-path costs, measured through the public Host API so the
//! same harness builds against older commits for before/after numbers:
//! - idle CPU: process CPU time (utime+stime) over 10 s with N sleeping cells
//! - sleep rate: cells/s scaled to zero by idle eviction, on a real disk dir
//! - durable turns/s: persist_on_turn=true `put` calls fired as a queued burst
use sieveplate_core::Port;
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

/// Process CPU seconds (user + system) from /proc/self/stat.
fn cpu_s() -> f64 {
    let s = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let rest = s.rsplit_once(')').map(|(_, r)| r).unwrap_or("");
    let f: Vec<&str> = rest.split_whitespace().collect();
    let tick = |i: usize| f.get(i).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
    // After ')': state(0) ppid(1) ... utime(11) stime(12), in clock ticks.
    (tick(11) + tick(12)) / 100.0
}

fn spec(name: String, sleep_after_ms: Option<u64>, persist: bool) -> CellSpec {
    CellSpec {
        name,
        vat: "core".into(),
        template: "builtin:kv".into(),
        caps: vec![],
        sleep_after_ms,
        persist_on_turn: persist,
        max_restarts: 0,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn start(root: &std::path::Path) -> anyhow::Result<Arc<Host>> {
    let _ = std::fs::remove_dir_all(root);
    Ok(Arc::new(Host::start(
        HostConfig {
            host: "v".into(),
            vats: vec!["core".into()],
            mailbox_capacity: 4096,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        root,
    )?))
}

async fn sleeping(host: &Host) -> anyhow::Result<usize> {
    let (st, _) = host.status().await?;
    Ok(st.iter().map(|v| v.sleeping.len()).sum())
}

async fn create_all(
    host: &Arc<Host>,
    n: usize,
    prefix: &str,
    sleep_after_ms: Option<u64>,
    persist: bool,
    put_bytes: usize,
) -> anyhow::Result<()> {
    let sem = Arc::new(Semaphore::new(256));
    let mut js = JoinSet::new();
    for i in 0..n {
        let (h, permit) = (host.clone(), sem.clone().acquire_owned().await?);
        let name = format!("{prefix}{i}");
        js.spawn(async move {
            h.create_cell_deferred(&spec(name.clone(), sleep_after_ms, persist))
                .await?;
            if put_bytes > 0 {
                let v: String = crate::blob(i as u64 + 1, put_bytes / 2)
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect();
                let payload = serde_json::to_vec(&serde_json::json!({"k":"s","v":v}))?;
                h.fabric
                    .call(
                        Port::new("v", "core", &name),
                        "put",
                        payload,
                        Duration::from_secs(600),
                    )
                    .await?;
            }
            drop(permit);
            Ok::<(), anyhow::Error>(())
        });
        while js.len() > 1024 {
            if let Some(r) = js.join_next().await {
                r??;
            }
        }
    }
    while let Some(r) = js.join_next().await {
        r??;
    }
    Ok(())
}

pub fn run(a: &[String]) -> anyhow::Result<()> {
    let dir = std::path::PathBuf::from(a.first().map(String::as_str).unwrap_or("vat-perf"));
    let idle_ns: Vec<usize> = a
        .get(1)
        .map(|s| s.split(',').filter_map(|x| x.parse().ok()).collect())
        .unwrap_or_else(|| vec![10_000, 100_000]);
    let sleep_n: usize = a.get(2).and_then(|s| s.parse().ok()).unwrap_or(5_000);
    let turns: usize = a.get(3).and_then(|s| s.parse().ok()).unwrap_or(5_000);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        // 1. Idle CPU with N sleeping cells.
        for &n in &idle_ns {
            let host = start(&dir.join(format!("idle-{n}")))?;
            let t0 = Instant::now();
            create_all(&host, n, "i", Some(200), false, 0).await?;
            let create_s = t0.elapsed().as_secs_f64();
            let deadline = Instant::now() + Duration::from_secs(1800);
            while sleeping(&host).await? < n {
                anyhow::ensure!(Instant::now() < deadline, "cells never all slept");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            let all_sleep_s = t0.elapsed().as_secs_f64();
            tokio::time::sleep(Duration::from_secs(1)).await;
            let (c0, w0) = (cpu_s(), Instant::now());
            tokio::time::sleep(Duration::from_secs(10)).await;
            let (c1, w1) = (cpu_s(), w0.elapsed().as_secs_f64());
            println!("RESULT {}", serde_json::json!({"test":"vat_idle_cpu","sleeping_cells":n,
                "idle_window_s":w1,"cpu_s":c1-c0,"core_pct":(c1-c0)/w1*100.0,
                "create_s":create_s,"until_all_sleeping_s":all_sleep_s,"rss_mb":crate::rss_kb()/1024}));
            host.shutdown().await;
        }

        // 2. Sleep rate: unique 1 KiB state per cell, idle-evicted together.
        {
            let root = dir.join("sleep");
            let host = start(&root)?;
            let t0 = Instant::now();
            create_all(&host, sleep_n, "s", Some(30_000), false, 1024).await?;
            let create_s = t0.elapsed().as_secs_f64();
            let deadline = Instant::now() + Duration::from_secs(3600);
            let mut first: Option<Instant> = None;
            loop {
                let s = sleeping(&host).await?;
                if s > 0 && first.is_none() {
                    first = Some(Instant::now());
                }
                if s >= sleep_n {
                    break;
                }
                anyhow::ensure!(Instant::now() < deadline, "sleep phase timed out");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let span = first.map(|f| f.elapsed().as_secs_f64()).unwrap_or(0.0).max(0.05);
            println!("RESULT {}", serde_json::json!({"test":"vat_sleep_rate","cells":sleep_n,
                "state_bytes":1024,"create_s":create_s,"evict_span_s":span,
                "cells_per_s":(sleep_n as f64/span).round(),"dir":root.display().to_string(),
                "note":"span = first observed stub .. all sleeping (50 ms poll)"}));
            host.shutdown().await;
        }

        // 3. Ack durability classes: Fast (persist_on_turn=false, ack after
        //    the in-memory turn) vs Durable (persist_on_turn=true, ack after
        //    the group-committed fsynced turn record). Throughput and per-call
        //    ack latency, serial (1 in flight) and as a queued burst.
        for (class, persist) in [("fast", false), ("durable", true)] {
            for (cells, in_flight, n) in [(1usize, 1usize, 3000usize), (1, 2048, turns), (64, 2048, turns)] {
                let host = start(&dir.join(format!("turns-{class}-{cells}-{in_flight}")))?;
                create_all(&host, cells, "t", None, persist, 0).await?;
                let sem = Arc::new(Semaphore::new(in_flight));
                let t0 = Instant::now();
                let mut js = JoinSet::new();
                for j in 0..n {
                    let h = host.clone();
                    let permit = sem.clone().acquire_owned().await?;
                    let name = format!("t{}", j % cells);
                    js.spawn(async move {
                        let payload = serde_json::to_vec(&serde_json::json!({"k":format!("k{}", j % 16),"v":j}))?;
                        let c0 = Instant::now();
                        h.fabric
                            .call(Port::new("v", "core", &name), "put", payload, Duration::from_secs(600))
                            .await?;
                        drop(permit);
                        Ok::<f64, anyhow::Error>(c0.elapsed().as_secs_f64() * 1e3)
                    });
                }
                let mut lat = Vec::with_capacity(n);
                while let Some(r) = js.join_next().await {
                    lat.push(r??);
                }
                let s = t0.elapsed().as_secs_f64();
                println!("RESULT {}", serde_json::json!({"test":"vat_durability_class","class":class,
                    "persist_on_turn":persist,"cells":cells,"in_flight":in_flight,"turns":n,"seconds":s,
                    "turns_per_s":(n as f64/s).round(),"ack_p50_ms":crate::pct(&mut lat,0.5),
                    "ack_p99_ms":crate::pct(&mut lat,0.99)}));
                host.shutdown().await;
            }
        }
        Ok(())
    })
}
