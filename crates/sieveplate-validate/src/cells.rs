use crate::{pct, rss_kb};
use sieveplate_core::{Envelope, Port};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

fn hexval(seed: u64, len: usize) -> String {
    let b = crate::blob(seed, len / 2);
    let mut s = String::with_capacity(len);
    for x in b {
        s.push_str(&format!("{x:02x}"));
    }
    s
}

/// cells <dir> <N>: N heterogeneous KV cells (1/4/16 KiB unique state), evict all,
/// then wake storms of increasing size; reports RSS, disk, p50/p95/p99/max.
pub fn run(a: &[String]) -> anyhow::Result<()> {
    let dir = std::path::PathBuf::from(&a[0]);
    let n: usize = a.get(1).and_then(|s| s.parse().ok()).unwrap_or(50_000);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let root = dir.join("cells");
        let _ = std::fs::remove_dir_all(&root);
        let host = Arc::new(Host::start(HostConfig {
            host: "v".into(), vats: vec!["core".into()], mailbox_capacity: 4096,
            worker_exe: None, drain_on_shutdown: true , max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS }, &root)?);
        let base = rss_kb();
        let sem = Arc::new(Semaphore::new(512));
        let t0 = Instant::now();
        let mut js = JoinSet::new();
        for i in 0..n {
            let (h, sm) = (host.clone(), sem.clone());
            let permit = sm.acquire_owned().await?;
            js.spawn(async move {
                let name = format!("c{i}");
                h.create_cell_deferred(&CellSpec { name: name.clone(), vat: "core".into(), template: "builtin:kv".into(),
                    caps: vec![], sleep_after_ms: None, persist_on_turn: false, max_restarts: 0,
                    isolation: Isolation::Thread, sandbox: Default::default() , audit: Default::default() }).await?;
                let sz = [1024usize, 4096, 16384][i % 3];
                let payload = serde_json::to_vec(&serde_json::json!({"k":"state","v":hexval(i as u64, sz)}))?;
                h.fabric.call(Port::new("v","core",&name), "put", payload, Duration::from_secs(120)).await?;
                h.scale_to_zero("core", &name).await?;
                drop(permit);
                Ok::<(), anyhow::Error>(())
            });
            while js.len() > 2048 { js.join_next().await; }
        }
        while let Some(r) = js.join_next().await { r??; }
        let create_s = t0.elapsed().as_secs_f64();
        let ft = Instant::now();
        host.store.flush()?;
        let flush_s = ft.elapsed().as_secs_f64();
        let rss_sleep = rss_kb();
        let st = host.store.stats()?;
        println!("RESULT {}", serde_json::json!({"test":"cells_create_evict","cells":n,"seconds":create_s,"cells_per_s":(n as f64/create_s).round(),
            "final_flush_s":flush_s,"rss_baseline_mb":base/1024,"rss_after_all_sleeping_mb":rss_sleep/1024,
            "rss_bytes_per_sleeping_cell":((rss_sleep-base)*1024) as f64/n as f64,
            "cas_objects":st.objects,"cas_gb":st.bytes as f64/1e9,"avg_state_kb":(st.bytes as f64/st.objects.max(1) as f64)/1024.0}));
        // Wake storms
        for k in [1_000usize, 10_000, 100_000, 1_000_000] {
            if k > n { break; }
            let t0 = Instant::now();
            let mut js = JoinSet::new();
            for j in 0..k {
                let h = host.clone();
                // spread over the keyspace pseudo-randomly
                let idx = (j.wrapping_mul(2654435761)) % n;
                js.spawn(async move {
                    let name = format!("c{idx}");
                    h.fabric.call(Port::new("v","core",&name), Envelope::KIND_PING, Vec::new(), Duration::from_secs(900)).await
                        .map(|_| t0.elapsed().as_secs_f64()*1e3)
                });
            }
            let mut lat = Vec::with_capacity(k); let mut err = 0;
            while let Some(r) = js.join_next().await { match r? { Ok(v)=>lat.push(v), Err(_)=>err+=1 } }
            let tot = t0.elapsed().as_secs_f64();
            println!("RESULT {}", serde_json::json!({"test":"wake_storm","simultaneous":k,"errors":err,"drain_s":tot,"wakes_per_s":(k as f64/tot).round(),
                "p50_ms":pct(&mut lat,0.5),"p95_ms":pct(&mut lat,0.95),"p99_ms":pct(&mut lat,0.99),"max_ms":pct(&mut lat,1.0),
                "rss_mb":rss_kb()/1024}));
        }
        Ok(())
    })
}
