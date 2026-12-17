//! Measurement gaps left by the sprint benches:
//! - durable turn (persist_on_turn = true) vs non-durable turn, with p99
//! - vats × senders matrix (1,2,4,8 vats × 1,4,16 senders): turns/s,
//!   event-log records/s (measured from the log's own record count), p50/p99
//! - wake of a cell holding ~500 B of real state vs an empty cell
//!
//! All latencies are reported in microseconds with sub-µs precision.

use crate::pct;
use sieveplate_core::{Envelope, Port};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn spec(name: &str, vat: &str, template: &str, persist: bool) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: vat.into(),
        template: template.into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: persist,
        max_restarts: 0,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn start(root: &std::path::Path, nvats: usize) -> anyhow::Result<Arc<Host>> {
    let _ = std::fs::remove_dir_all(root);
    Ok(Arc::new(Host::start(
        HostConfig {
            host: "g".into(),
            vats: (0..nvats).map(|i| format!("v{i}")).collect(),
            mailbox_capacity: 4096,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        root,
    )?))
}

async fn stop(h: Arc<Host>) {
    if let Ok(h) = Arc::try_unwrap(h) {
        h.shutdown().await;
    }
}

fn lat(label: &str, extra: serde_json::Value, mut v: Vec<f64>, el: Option<f64>) {
    let n = v.len();
    let mut j = serde_json::json!({"suite":"gaps","test":label,"n":n,
        "p50_us":pct(&mut v,0.5),"p95_us":pct(&mut v,0.95),"p99_us":pct(&mut v,0.99),"max_us":pct(&mut v,1.0)});
    if let Some(el) = el {
        j["ops_s"] = ((n as f64) / el).round().into();
    }
    if let serde_json::Value::Object(m) = extra {
        for (k, val) in m {
            j[k] = val;
        }
    }
    println!("RESULT {j}");
}

async fn add(h: &Host, p: &Port) -> anyhow::Result<()> {
    h.fabric
        .call(
            p.clone(),
            "add",
            1u64.to_le_bytes().to_vec(),
            Duration::from_secs(60),
        )
        .await?;
    Ok(())
}

/// gaps <dir>
pub fn run(a: &[String]) -> anyhow::Result<()> {
    let dir = std::path::PathBuf::from(a.first().cloned().unwrap_or_else(|| "/tmp".into()));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        // GAPS_MATRIX_ONLY=1: only the vats x senders matrix (A/B runs).
        let matrix_only = std::env::var("GAPS_MATRIX_ONLY").is_ok_and(|v| v == "1");
        // 1. turn round trip: non-durable vs durable.
        for persist in [false, true] {
            if matrix_only {
                break;
            }
            let h = start(&dir.join("gaps-turn"), 1)?;
            h.create_cell(&spec("c", "v0", "builtin:counter", persist)).await?;
            let p = Port::new("g", "v0", "c");
            for _ in 0..100 {
                add(&h, &p).await?;
            }
            let n = if persist { 2000 } else { 5000 };
            let mut v = Vec::with_capacity(n);
            let t0 = Instant::now();
            for _ in 0..n {
                let s = Instant::now();
                add(&h, &p).await?;
                v.push(s.elapsed().as_secs_f64() * 1e6);
            }
            let el = t0.elapsed().as_secs_f64();
            lat(
                if persist { "turn_durable" } else { "turn_nondurable" },
                serde_json::json!({"persist_on_turn":persist,"vats":1,"senders":1}),
                v,
                Some(el),
            );
            stop(h).await;
        }

        // 2. vats x senders matrix (non-durable), plus durable at 1/2/4/8 vats.
        let mut cases: Vec<(usize, usize, bool)> = Vec::new();
        for v in [1usize, 2, 4, 8] {
            for s in [1usize, 4, 16] {
                cases.push((v, s, false));
            }
        }
        for v in [1usize, 2, 4, 8] {
            cases.push((v, 16, true));
        }
        for v in [1usize, 2, 4] {
            cases.push((v, 4, true));
        }
        // GAPS_CASES="8:16:1,8:4:0" (vats:senders:durable): only these rows.
        if let Ok(sel) = std::env::var("GAPS_CASES") {
            let want: Vec<String> = sel.split(',').map(str::to_string).collect();
            cases.retain(|(v, s, d)| want.contains(&format!("{v}:{s}:{}", *d as u8)));
        }
        for (nv, ns, persist) in cases {
            let h = start(&dir.join("gaps-matrix"), nv)?;
            let mut ports = Vec::new();
            for i in 0..nv {
                let vat = format!("v{i}");
                h.create_cell(&spec("c", &vat, "builtin:counter", persist)).await?;
                ports.push(Port::new("g", &vat, "c"));
            }
            for p in &ports {
                for _ in 0..20 {
                    add(&h, p).await?;
                }
            }
            let total: usize = if persist { 4000 } else { 40_000 };
            let per = total / ns;
            let rec0 = h.log.len()?;
            let t0 = Instant::now();
            let mut js = tokio::task::JoinSet::new();
            for s in 0..ns {
                let h = h.clone();
                let ports = ports.clone();
                js.spawn(async move {
                    let mut v = Vec::with_capacity(per);
                    for i in 0..per {
                        let p = &ports[(s + i) % ports.len()];
                        let st = Instant::now();
                        add(&h, p).await?;
                        v.push(st.elapsed().as_secs_f64() * 1e6);
                    }
                    Ok::<_, anyhow::Error>(v)
                });
            }
            let mut all = Vec::new();
            while let Some(r) = js.join_next().await {
                all.extend(r??);
            }
            let el = t0.elapsed().as_secs_f64();
            let rec = h.log.len()? - rec0;
            {
                let m = &h.metrics;
                let st = h.store.stats()?;
                let fs = h.log.fsync_stats();
                println!("PROBE {}", serde_json::json!({"vats":nv,"senders":ns,"persist":persist,
                    "group_commits":m.counter("group_commits"),"group_commit_turns":m.counter("group_commit_turns"),
                    "store_flush":m.summarize("probe_store_flush_us"),"commit":m.summarize("probe_commit_us"),"log_flush":m.summarize("probe_log_flush_us"),
                    "cas_flush_calls":st.flush_calls,"cas_flush_coalesced":st.flush_coalesced,
                    "log_rounds":fs.rounds,"log_requests":fs.requests,"log_files_synced":fs.files_synced}));
            }
            lat(
                "vats_x_senders",
                serde_json::json!({"vats":nv,"senders":ns,"persist_on_turn":persist,
                    "turns_s":(all.len() as f64/el).round(),"log_records":rec,
                    "log_rec_s":(rec as f64/el).round()}),
                all,
                Some(el),
            );
            stop(h).await;
        }

        // 3. wake: empty cell vs ~500 B of state (KV, persist_on_turn).
        for (label, bytes) in [("wake_empty", 0usize), ("wake_500b", 500)] {
            if matrix_only {
                break;
            }
            let h = start(&dir.join("gaps-wake"), 1)?;
            h.create_cell(&spec("s", "v0", "builtin:kv", true)).await?;
            let p = Port::new("g", "v0", "s");
            if bytes > 0 {
                // 500 B of JSON-encoded state: 4 keys of ~110 hex chars.
                for k in 0..4 {
                    let v: String = crate::blob(k, 55).iter().map(|x| format!("{x:02x}")).collect();
                    let body = serde_json::to_vec(&serde_json::json!({"k":format!("key{k}"),"v":v}))?;
                    h.fabric.call(p.clone(), "put", body, Duration::from_secs(10)).await?;
                }
            }
            let snap_len = {
                let hash = h.snapshot_cell("v0", "s").await?;
                h.store.get(&hash)?.map(|b| b.len()).unwrap_or(0)
            };
            let mut direct = Vec::new();
            let mut by_msg = Vec::new();
            for i in 0..220 {
                h.scale_to_zero("v0", "s").await?;
                let s = Instant::now();
                h.wake("v0", "s").await?;
                let d = s.elapsed().as_secs_f64() * 1e6;
                h.scale_to_zero("v0", "s").await?;
                let s = Instant::now();
                h.fabric
                    .call(p.clone(), Envelope::KIND_PING, Vec::new(), Duration::from_secs(10))
                    .await?;
                let m = s.elapsed().as_secs_f64() * 1e6;
                if i >= 20 {
                    direct.push(d);
                    by_msg.push(m);
                }
            }
            lat(
                &format!("{label}_direct"),
                serde_json::json!({"snapshot_bytes":snap_len,"path":"Host::wake"}),
                direct,
                None,
            );
            lat(
                &format!("{label}_first_message"),
                serde_json::json!({"snapshot_bytes":snap_len,"path":"ping to sleeping cell (wake+turn+reply)"}),
                by_msg,
                None,
            );
            stop(h).await;
        }
        let _ = std::fs::remove_dir_all(dir.join("gaps-turn"));
        let _ = std::fs::remove_dir_all(dir.join("gaps-matrix"));
        let _ = std::fs::remove_dir_all(dir.join("gaps-wake"));
        Ok(())
    })
}
