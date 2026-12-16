//! Deterministic-replay vs snapshot-per-turn durability for wasm cells.
//! `cargo run --release -p sieveplate-engine --example replay_bench`
//! Prints a markdown table (docs/deterministic-replay.md).
use std::sync::Arc;
use std::time::{Duration, Instant};

use sieveplate_core::{Metrics, Port, Promises};
use sieveplate_engine::wasm_cell::WasmCellManager;
use sieveplate_engine::wasm_replay::{ReplayCell, ReplayConfig};
use sieveplate_fabric::Fabric;
use sieveplate_store::{ContentStore, EventLog};

fn pct(v: &mut [u64], p: f64) -> u64 {
    v.sort_unstable();
    v[((v.len() as f64 - 1.0) * p) as usize]
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let kit = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/cells/replay-kit.wasm")
        .canonicalize()
        .unwrap();
    let root = std::env::temp_dir().join(format!("replay-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let store = Arc::new(ContentStore::open(root.join("objects")).unwrap());
    let log = Arc::new(EventLog::open(root.join("events.jsonl")).unwrap());
    let m = Arc::new(WasmCellManager::new(
        Arc::clone(&store),
        &root,
        Arc::new(Metrics::new()),
    ));
    // SA-16: allowlist the directory of the committed kit
    let mut dirs = m.module_dirs();
    dirs.push(kit.parent().unwrap().to_path_buf());
    m.set_module_dirs(dirs);
    m.set_log(Arc::clone(&log));
    let fabric = Fabric::new("bench", Promises::new());
    println!("| workload | mode | turns | turns/s | p50 us | p99 us |\n|---|---|---|---|---|---|");
    for (wl, n) in [("counter", 400u64), ("kv-1MiB", 200)] {
        for mode in ["snapshot", "replay"] {
            let name = format!("{}-{}", wl.replace("-1MiB", ""), mode);
            let tpl = if mode == "replay" {
                format!("wasm:{}#deterministic", kit.display())
            } else {
                format!("wasm:{}", kit.display())
            };
            m.create(&fabric, name.clone(), "b".into(), tpl, vec![], None)
                .await
                .unwrap();
            let port = Port::new("bench", "b", &name);
            let call = |i: u64| {
                let (k, p) = if wl == "counter" {
                    ("add", 1u64.to_le_bytes().to_vec())
                } else {
                    let mut p = (i as u32).to_le_bytes().to_vec();
                    p.extend_from_slice(&[7u8; 32]);
                    ("kvput", p)
                };
                fabric.call(port.clone(), k, p, Duration::from_secs(60))
            };
            call(0).await.unwrap(); // warm + 1 MiB state for kv
            let mut lat = Vec::new();
            let t0 = Instant::now();
            for i in 0..n {
                let t = Instant::now();
                call(i).await.unwrap();
                lat.push(t.elapsed().as_micros() as u64);
            }
            let tps = n as f64 / t0.elapsed().as_secs_f64();
            println!(
                "| {wl} | {mode} | {n} | {tps:.0} | {} | {} |",
                pct(&mut lat, 0.5),
                pct(&mut lat, 0.99)
            );
            m.destroy(&fabric, "b", &name).unwrap();
        }
    }
    m.wait_pumps(Duration::from_secs(5)).await;
    // Recovery time vs turns since checkpoint.
    println!("\n| workload | turns since checkpoint | recovery ms |\n|---|---|---|");
    let module = std::fs::read(&kit).unwrap();
    let root2 = root.clone();
    tokio::task::spawn_blocking(move || recovery(&root2, &module))
        .await
        .unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

fn recovery(root: &std::path::Path, module: &[u8]) {
    for wl in ["counter", "kv-1MiB"] {
        for k in [0u64, 100, 1000] {
            let r = root.join(format!("rec-{wl}-{k}"));
            let st = Arc::new(ContentStore::open(r.join("objects")).unwrap());
            let lg = Arc::new(EventLog::open(r.join("events.jsonl")).unwrap());
            let cfg = ReplayConfig {
                checkpoint_every: 0,
                checkpoint_bytes: 0,
                digest_every: 16,
                ..Default::default()
            };
            let (c, _) = ReplayCell::open(
                "b",
                "c",
                module,
                r.join("st"),
                Arc::clone(&st),
                Arc::clone(&lg),
                cfg.clone(),
            )
            .unwrap();
            let line = |kind: &str, p: Vec<u8>| {
                use base64::Engine as _;
                let mut v = serde_json::to_vec(&serde_json::json!({"op":"turn","kind":kind,
                    "payload_b64": base64::engine::general_purpose::STANDARD.encode(p),"reply_to":null,"from":null})).unwrap();
                v.push(b'\n');
                v
            };
            if wl != "counter" {
                c.turn(line("kvput", vec![0; 8])).unwrap();
            }
            c.checkpoint().unwrap();
            for i in 0..k {
                let l = if wl == "counter" {
                    line("add", 1u64.to_le_bytes().to_vec())
                } else {
                    let mut p = (i as u32).to_le_bytes().to_vec();
                    p.extend_from_slice(&[7; 32]);
                    line("kvput", p)
                };
                c.turn(l).unwrap();
            }
            let d = c.digest();
            drop(c);
            let t = Instant::now();
            let (c2, s) = ReplayCell::open("b", "c", module, r.join("st2"), st, lg, cfg).unwrap();
            let ms = t.elapsed().as_secs_f64() * 1e3;
            assert_eq!(c2.digest(), d);
            assert_eq!(s.replayed, k);
            println!("| {wl} | {k} | {ms:.1} |");
        }
    }
}
