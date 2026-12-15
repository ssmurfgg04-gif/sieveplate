use crate::{blob, pct};
use sieveplate_store::{ContentStore, EventLog};
use std::sync::Arc;
use std::time::Instant;

fn tmp(tag: &str, base: Option<&String>) -> std::path::PathBuf {
    let b = base
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let p = b.join(format!("sv-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

/// store-bench <basedir> <objsize> : matrix of durable-write strategies.
pub fn run(a: &[String]) -> anyhow::Result<()> {
    let size: usize = a.get(1).and_then(|s| s.parse().ok()).unwrap_or(4096);
    let dir = tmp("cas", a.first());
    let store = Arc::new(ContentStore::open(dir.join("s"))?);
    let mut seed = 0u64;
    let per_thread_ops = 400usize;

    // A. put() (fsync per object), N writer threads.
    for threads in [1usize, 2, 4, 8, 16, 32] {
        let t0 = Instant::now();
        let base = seed;
        seed += (threads * per_thread_ops) as u64;
        let hs: Vec<_> = (0..threads)
            .map(|t| {
                let s = store.clone();
                std::thread::spawn(move || {
                    let mut lat = Vec::new();
                    for i in 0..per_thread_ops {
                        let d = blob(base + (t * per_thread_ops + i) as u64, size);
                        let st = Instant::now();
                        s.put(&d).unwrap();
                        lat.push(st.elapsed().as_secs_f64() * 1e3);
                    }
                    lat
                })
            })
            .collect();
        let mut all: Vec<f64> = hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
        let el = t0.elapsed().as_secs_f64();
        let n = all.len();
        println!(
            "RESULT {}",
            serde_json::json!({"test":"put_sync","threads":threads,"size":size,"ops_s":(n as f64/el).round(),
            "p50_ms":pct(&mut all,0.5),"p95_ms":pct(&mut all,0.95),"p99_ms":pct(&mut all,0.99)})
        );
    }

    // B. put_deferred x batch + flush, measuring the WHOLE durable txn.
    for threads in [1usize, 4, 8, 32] {
        for batch in [10usize, 50, 100, 500, 1000] {
            let rounds = (2000 / batch).max(3);
            let t0 = Instant::now();
            let base = seed;
            seed += (threads * rounds * batch) as u64;
            let hs: Vec<_> = (0..threads)
                .map(|t| {
                    let s = store.clone();
                    std::thread::spawn(move || {
                        let mut lat = Vec::new();
                        for r in 0..rounds {
                            let st = Instant::now();
                            for i in 0..batch {
                                let d = blob(base + (((t * rounds + r) * batch) + i) as u64, size);
                                s.put_deferred(&d).unwrap();
                            }
                            s.flush().unwrap();
                            lat.push(st.elapsed().as_secs_f64() * 1e3);
                        }
                        lat
                    })
                })
                .collect();
            let mut all: Vec<f64> = hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
            let el = t0.elapsed().as_secs_f64();
            let objs = threads * rounds * batch;
            println!(
                "RESULT {}",
                serde_json::json!({"test":"deferred_flush","threads":threads,"batch":batch,"size":size,
                "obj_s":(objs as f64/el).round(),"txn_p50_ms":pct(&mut all,0.5),"txn_p95_ms":pct(&mut all,0.95),"txn_p99_ms":pct(&mut all,0.99)})
            );
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

/// evlog-bench <basedir> : append throughput, plain and with durable flush.
pub fn evlog(a: &[String]) -> anyhow::Result<()> {
    let dir = tmp("ev", a.first());
    for writers in [1usize, 2, 4, 8, 16, 32] {
        for durable in [false, true] {
            let log = Arc::new(EventLog::open(
                dir.join(format!("e-{writers}-{durable}.jsonl")),
            )?);
            let n = if durable { 300 } else { 20000 };
            let t0 = Instant::now();
            let hs: Vec<_> = (0..writers)
                .map(|w| {
                    let l = log.clone();
                    std::thread::spawn(move || {
                        let mut lat = Vec::new();
                        for i in 0..n {
                            let st = Instant::now();
                            l.append(
                                "bench",
                                vec![("w".into(), w.to_string()), ("i".into(), i.to_string())],
                            )
                            .unwrap();
                            if durable {
                                l.flush().unwrap();
                            }
                            lat.push(st.elapsed().as_secs_f64() * 1e3);
                        }
                        lat
                    })
                })
                .collect();
            let mut all: Vec<f64> = hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
            let el = t0.elapsed().as_secs_f64();
            println!(
                "RESULT {}",
                serde_json::json!({"test":"evlog_append","writers":writers,"durable_each":durable,
                "ops_s":(all.len() as f64/el).round(),"p50_ms":pct(&mut all,0.5),"p95_ms":pct(&mut all,0.95),"p99_ms":pct(&mut all,0.99)})
            );
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
