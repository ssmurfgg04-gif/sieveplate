//! Event-log append throughput, A/B-able across commits (uses only the
//! stable EventLog API: open/append/len/flush). Same workload as the
//! storage_bench event-log section: x1/x4/x8 sender threads, then
//! append+fdatasync every 200 records. Reports two numbers per row:
//! `enqueue` (time until every sender returned — what storage_bench
//! measures) and `drained` (until the writer has written everything, via
//! the len() barrier). Median of 5 runs, fresh log per run.

use std::sync::Arc;
use std::thread;
use std::time::Instant;

use sieveplate_store::EventLog;

fn run(base: &str, tag: &str, threads: usize) -> (f64, f64) {
    let path = format!("{base}/ab-{tag}-{threads}-{}.jsonl", std::process::id());
    let _ = std::fs::remove_file(&path);
    let log = Arc::new(EventLog::open(&path).unwrap());
    let iters = 30_000u64 / threads as u64 + 5_000;
    let t0 = Instant::now();
    let hs: Vec<_> = (0..threads)
        .map(|t| {
            let log = log.clone();
            thread::spawn(move || {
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
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    let enq = t0.elapsed().as_secs_f64();
    let n = log.len().unwrap();
    let drained = t0.elapsed().as_secs_f64();
    assert_eq!(n, iters * threads as u64);
    let total = (iters * threads as u64) as f64;
    drop(log);
    let _ = std::fs::remove_file(&path);
    (total / enq, total / drained)
}

fn flush200(base: &str, tag: &str) -> f64 {
    let path = format!("{base}/ab-{tag}-f-{}.jsonl", std::process::id());
    let _ = std::fs::remove_file(&path);
    let log = EventLog::open(&path).unwrap();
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
    let r = iters as f64 / t0.elapsed().as_secs_f64();
    drop(log);
    let _ = std::fs::remove_file(&path);
    r
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

fn main() {
    let mut args = std::env::args().skip(1);
    let base = args.next().unwrap_or_else(|| "/tmp/evlog-ab".into());
    let tag = args.next().unwrap_or_else(|| "run".into());
    std::fs::create_dir_all(&base).unwrap();
    let mut out = serde_json::Map::new();
    for threads in [1usize, 4, 8] {
        let rs: Vec<(f64, f64)> = (0..5).map(|_| run(&base, &tag, threads)).collect();
        let e = median(rs.iter().map(|r| r.0).collect());
        let d = median(rs.iter().map(|r| r.1).collect());
        eprintln!("[{tag}] x{threads}: enqueue {e:9.0} rec/s   drained {d:9.0} rec/s");
        out.insert(
            format!("x{threads}"),
            serde_json::json!({"enqueue_rec_s": e, "drained_rec_s": d}),
        );
    }
    let f = median((0..5).map(|_| flush200(&base, &tag)).collect());
    eprintln!("[{tag}] append+fdatasync/200: {f:9.0} rec/s");
    out.insert("flush_every200_rec_s".into(), f.into());
    println!("{}", serde_json::json!({"tag": tag, "results": out}));
}
