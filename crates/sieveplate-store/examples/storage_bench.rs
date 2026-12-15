//! Durable-write storage benchmark (backlog §1.1).
//!
//! Measures the costs the in-process bench suite does not: real fsync-bound
//! durable writes, deferred group commit, flush batch scaling, event-log
//! append throughput and log compaction. Every row states what it measures.
//! Every CAS configuration (thread count / batch size) runs against its own
//! FRESH store root and reports objects_new vs objects_existing, so a
//! mis-shared root (identical data riding the existence shortcut across
//! configurations) is visible in the output instead of silently inflating
//! throughput.
//!
//! Run: cargo run -p sieveplate-store --release --example storage_bench
//! Output: human table on stderr, JSON summary on stdout.

use sieveplate_store::{content_hash, ContentStore, EventLog};
use std::collections::HashMap;
use std::fs;
use std::sync::Arc;
use std::thread;
use std::time::Instant;

fn pct(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (((sorted.len() as f64) - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn stats(samples: &mut [u64]) -> (u64, u64, u64, f64, f64) {
    samples.sort_unstable();
    let n = samples.len() as f64;
    let mean = samples.iter().sum::<u64>() as f64 / n.max(1.0);
    (
        pct(samples, 0.50),
        pct(samples, 0.95),
        pct(samples, 0.99),
        mean,
        n,
    )
}

fn rss_kb() -> u64 {
    fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1).and_then(|v| v.parse().ok()))
        })
        .unwrap_or(0)
}

fn unique_data(tag: &str, t: usize, i: u64, j: u64, len: usize) -> Vec<u8> {
    let mut v = Vec::with_capacity(len);
    v.extend_from_slice(format!("{tag}:{t}:{i}:{j}").as_bytes());
    let mut x = (t as u64) ^ i.wrapping_mul(0x9E3779B97F4A7C15) ^ j.rotate_left(32);
    while v.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        v.extend_from_slice(&x.to_le_bytes());
    }
    v.truncate(len);
    v
}

/// A fresh store root for ONE configuration: any previous run's directory
/// is removed first, so every configuration writes into an empty store and
/// cannot ride the existence shortcut on data left by earlier ones.
fn config_root(base: &str, name: &str) -> String {
    let p = format!("{base}/{name}");
    let path = std::path::Path::new(&p);
    if path.exists() {
        fs::remove_dir_all(path).unwrap();
    }
    fs::create_dir_all(path).unwrap();
    p
}

fn dir_size(path: &str) -> u64 {
    fn rec(p: &std::path::Path) -> u64 {
        let mut s = 0u64;
        if let Ok(rd) = fs::read_dir(p) {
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
    rec(std::path::Path::new(path))
}

fn main() {
    let base = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/tmp/storage-bench".to_string());
    fs::create_dir_all(&base).unwrap();
    let fs_type = fs::read_to_string("/proc/mounts")
        .ok()
        .and_then(|m| {
            m.lines()
                .find(|l| l.split_whitespace().nth(1) == Some(base.as_str()))
                .map(|l| l.split_whitespace().nth(2).unwrap_or("?").to_string())
        })
        .unwrap_or_else(|| "?".into());

    eprintln!("== storage_bench on {fs_type} ({base}) ==");
    eprintln!("rss at start: {} kB", rss_kb());
    let mut out = serde_json::json!({"fs": fs_type, "path": base});

    // ---- 1. durable put: fsync per object, N threads -----------------------
    {
        let mut results = serde_json::Map::new();
        for &threads in &[1usize, 2, 4, 8] {
            // FRESH store root per thread-count configuration: reusing one
            // root let later configs hit the existence shortcut on data
            // written by earlier ones (old benchmark bug).
            let root = config_root(&base, &format!("dput-t{threads}"));
            let store = Arc::new(ContentStore::open(&root).unwrap());
            let iters = 150u64 / threads as u64 + 25;
            let mut tx_lat = Vec::new();
            let mut written: HashMap<String, u64> = HashMap::new();
            let t0 = Instant::now();
            let mut handles = Vec::new();
            for t in 0..threads {
                let store = store.clone();
                handles.push(thread::spawn(move || {
                    let mut value = Vec::new();
                    let mut objs: Vec<(String, u64)> = Vec::new();
                    for i in 0..iters {
                        let data = unique_data("dput", t, i, 0, 4096);
                        let s = Instant::now();
                        let h = store.put(&data).unwrap();
                        value.push(s.elapsed().as_micros() as u64);
                        objs.push((h, data.len() as u64));
                    }
                    (value, objs)
                }));
            }
            for h in handles {
                let (lat, objs) = h.join().unwrap();
                tx_lat.extend(lat);
                for (hash, len) in objs {
                    written.entry(hash).or_insert(len);
                }
            }
            let total = t0.elapsed();
            let n = tx_lat.len() as f64;
            let (p50, p95, p99, mean, _) = stats(&mut tx_lat);
            let ops = n / total.as_secs_f64();
            // Store-side ground truth: how many puts wrote a new object vs
            // took the existing-object path (verified fsync or repair).
            let st = store.stats().unwrap();
            let objects_existing = st.puts_existing_verified + st.puts_existing_repaired;
            let logical: u64 = written.values().sum();
            let physical = dir_size(&root);
            eprintln!(
                "put (fsync/object, 4KiB) x{threads}T: {ops:8.0} obj/s  p50 {p50}µs p95 {p95}µs p99 {p99}µs mean {mean:.0}µs | new {} exist {objects_existing} (verified {} repaired {}) logical {:.1}MiB physical {:.1}MiB",
                st.puts_new,
                st.puts_existing_verified,
                st.puts_existing_repaired,
                logical as f64 / (1024.0 * 1024.0),
                physical as f64 / (1024.0 * 1024.0),
            );
            results.insert(
                format!("x{threads}"),
                serde_json::json!({"ops_s": ops, "p50_us": p50, "p95_us": p95, "p99_us": p99, "n": n as u64,
                    "objects_new": st.puts_new, "objects_existing": objects_existing,
                    "objects_existing_verified": st.puts_existing_verified,
                    "objects_existing_repaired": st.puts_existing_repaired,
                    "logical_bytes": logical, "physical_bytes": physical}),
            );
        }
        out["durable_put_fsync_per_object_4k"] = results.into();
    }

    // ---- 2. deferred put + flush: the complete durable transaction --------
    {
        let batch = 10usize;
        let mut results = serde_json::Map::new();
        for &threads in &[1usize, 2, 4, 8] {
            // FRESH store root per thread-count configuration (old bug: one
            // root shared across configs rode the existence shortcut).
            let root = config_root(&base, &format!("dfl-t{threads}"));
            let store = Arc::new(ContentStore::open(&root).unwrap());
            let txs = 60u64 / threads as u64 + 10;
            let mut tx_lat = Vec::new();
            let mut written: HashMap<String, u64> = HashMap::new();
            let mut existing_hits = 0u64;
            let t0 = Instant::now();
            let mut handles = Vec::new();
            for t in 0..threads {
                let store = store.clone();
                handles.push(thread::spawn(move || {
                    let mut value = Vec::new();
                    let mut objs: Vec<(String, u64)> = Vec::new();
                    for i in 0..txs {
                        let s = Instant::now();
                        for j in 0..batch {
                            let data = unique_data("df", t, i, j as u64, 4096);
                            store.put_deferred(&data).unwrap();
                            objs.push((content_hash(&data), data.len() as u64));
                        }
                        store.flush().unwrap();
                        value.push(s.elapsed().as_micros() as u64);
                    }
                    (value, objs)
                }));
            }
            for h in handles {
                let (lat, objs) = h.join().unwrap();
                tx_lat.extend(lat);
                for (hash, len) in objs {
                    if written.insert(hash, len).is_some() {
                        existing_hits += 1;
                    }
                }
            }
            let total = t0.elapsed();
            let (p50, p95, p99, mean, n) = stats(&mut tx_lat);
            let objs = n * batch as f64;
            let tx_ops = n / total.as_secs_f64();
            let obj_ops = objs / total.as_secs_f64();
            let objects_new = written.len() as u64;
            let logical: u64 = written.values().sum();
            let physical = dir_size(&root);
            eprintln!(
                "deferred+flush (10 obj/tx, 4KiB) x{threads}T: {obj_ops:8.0} obj/s ({tx_ops:.0} tx/s)  p50 {p50}µs p95 {p95}µs p99 {p99}µs mean {mean:.0}µs | new {objects_new} exist {existing_hits} logical {:.1}MiB physical {:.1}MiB",
                logical as f64 / (1024.0 * 1024.0),
                physical as f64 / (1024.0 * 1024.0),
            );
            results.insert(
                format!("x{threads}"),
                serde_json::json!({"obj_s": obj_ops, "tx_s": tx_ops, "p50_us": p50, "p95_us": p95, "p99_us": p99, "n_tx": n as u64,
                    "objects_new": objects_new, "objects_existing": existing_hits,
                    "logical_bytes": logical, "physical_bytes": physical}),
            );
        }
        out["deferred_put_flush_10obj_4k"] = results.into();
    }

    // ---- 3. flush batch scaling: 10..1000 objects per flush ---------------
    {
        let mut results = serde_json::Map::new();
        for &batch in &[10usize, 50, 100, 500, 1000] {
            // FRESH store root per batch-size configuration (old bug: one
            // root shared across batch sizes rode the existence shortcut,
            // because the small-batch data is a subset of the large-batch
            // data for overlapping (round, index) pairs).
            let root = config_root(&base, &format!("fb-b{batch}"));
            let store = Arc::new(ContentStore::open(&root).unwrap());
            let rounds = (2000 / batch).max(4);
            let mut flush_lat = Vec::new();
            let mut put_lat = Vec::new();
            let mut written: HashMap<String, u64> = HashMap::new();
            let mut existing_hits = 0u64;
            for r in 0..rounds {
                let mut datas = Vec::with_capacity(batch);
                for j in 0..batch {
                    datas.push(unique_data("fb", r, j as u64, 0, 4096));
                }
                let s = Instant::now();
                for d in &datas {
                    store.put_deferred(d).unwrap();
                    if written.insert(content_hash(d), d.len() as u64).is_some() {
                        existing_hits += 1;
                    }
                }
                let mid = Instant::now();
                store.flush().unwrap();
                flush_lat.push(mid.elapsed().as_micros() as u64);
                put_lat.push(s.elapsed().as_micros() as u64);
            }
            let (p50, p95, p99, mean, n) = stats(&mut flush_lat);
            let (tp50, _, _, _, _) = stats(&mut put_lat);
            let obj_ops = n * batch as f64 / (mean * n / 1e6);
            let objects_new = written.len() as u64;
            let logical: u64 = written.values().sum();
            let physical = dir_size(&root);
            eprintln!(
                "flush batch {batch:5}: flush p50 {p50}µs p95 {p95}µs p99 {p99}µs mean {mean:.0}µs | full tx p50 {tp50}µs | {obj_ops:.0} obj/s durable | new {objects_new} exist {existing_hits} logical {:.1}MiB physical {:.1}MiB",
                logical as f64 / (1024.0 * 1024.0),
                physical as f64 / (1024.0 * 1024.0),
            );
            results.insert(
                format!("b{batch}"),
                serde_json::json!({"flush_p50_us": p50, "flush_p95_us": p95, "flush_p99_us": p99, "flush_mean_us": mean, "tx_p50_us": tp50, "obj_s": obj_ops, "n_flush": n as u64,
                    "objects_new": objects_new, "objects_existing": existing_hits,
                    "logical_bytes": logical, "physical_bytes": physical}),
            );
        }
        out["flush_batch_scaling_4k"] = results.into();
    }

    // ---- 4. event log: append throughput, N threads, one writer ----------
    {
        let log_path = format!("{}/events-{}.jsonl", base, std::process::id());
        let log = Arc::new(EventLog::open(&log_path).unwrap());
        let mut results = serde_json::Map::new();
        for &threads in &[1usize, 4, 8] {
            let iters = 30_000u64 / threads as u64 + 5_000;
            let mut handles = Vec::new();
            let t0 = Instant::now();
            for t in 0..threads {
                let log = log.clone();
                handles.push(thread::spawn(move || {
                    for i in 0..iters {
                        log.append(
                            "bench",
                            vec![
                                ("t".into(), t.to_string()),
                                ("i".into(), i.to_string()),
                                ("payload".into(), "x".repeat(48)),
                            ],
                        )
                        .unwrap();
                    }
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
            let total = t0.elapsed();
            let n = (iters * threads as u64) as f64;
            let ops = n / total.as_secs_f64();
            eprintln!(
                "event-log append (writer thread) x{threads}T: {ops:9.0} rec/s  ({n:.0} records in {:.2}s)",
                total.as_secs_f64()
            );
            results.insert(format!("x{threads}"), serde_json::json!({"rec_s": ops}));
        }
        // durable appends: flush every 200 records
        let iters = 20_000u64;
        let t0 = Instant::now();
        for i in 0..iters {
            log.append("benchd", vec![("i".into(), i.to_string())])
                .unwrap();
            if i % 200 == 199 {
                log.flush().unwrap();
            }
        }
        log.flush().unwrap();
        let total = t0.elapsed();
        let ops = iters as f64 / total.as_secs_f64();
        eprintln!("event-log append+fdatasync/200 rec: {ops:9.0} rec/s");
        results.insert(
            "append_flush_every200".to_string(),
            serde_json::json!({"rec_s": ops}),
        );
        // verify + compact
        log.verify().unwrap();
        let before = dir_size(&base) + dir_size(&log_path);
        let t0 = Instant::now();
        let deleted = log.compact(80_000).unwrap();
        let comp_s = t0.elapsed().as_secs_f64();
        let after = dir_size(&base);
        eprintln!("compact(keep>=80k): {deleted} segments deleted in {comp_s:.2}s; log dir {before} -> {after} bytes");
        results.insert(
            "compact".to_string(),
            serde_json::json!({"deleted": deleted, "s": comp_s, "log_bytes_after": after}),
        );
        out["event_log"] = results.into();
    }

    out["rss_end_kb"] = serde_json::json!(rss_kb());
    println!("{}", serde_json::to_string_pretty(&out).unwrap());
}
