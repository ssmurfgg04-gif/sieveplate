//! Shared workload definitions, parameters, timing and output for the
//! actor-framework comparison (see `comparisons/actors/README.md`).
//!
//! Every implementation binary (`bench-sieveplate`, `bench-kameo`,
//! `bench-ractor`, `bench-actix`; Orleans mirrors this in C#) takes the same
//! arguments and prints one `RESULT {json}` line per workload, so the
//! summarizer can compare them row by row.
//!
//! ```text
//! bench-<impl> <workload|all> [--scale 1.0] [--iters 5] [--warmup 1] [--variant name] [impl flags]
//! ```

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub const WORKLOADS: &[&str] = &[
    "pingpong",
    "ring",
    "fanout",
    "pressure",
    "supervision",
    "mixed",
];

/// Workload parameters. Counts scale with `--scale`; actor counts do not.
#[derive(Debug, Clone, Copy)]
pub struct Params {
    /// pingpong: round trips between two actors (tell/tell).
    pub pp_roundtrips: u64,
    /// pingpong: sequential request/reply asks from an outside caller.
    pub pp_asks: u64,
    /// ring: actors in the ring.
    pub ring_actors: u64,
    /// ring: token hops.
    pub ring_hops: u64,
    /// fanout: workers behind one dispatcher.
    pub fan_workers: u64,
    /// fanout: scatter/gather rounds.
    pub fan_rounds: u64,
    /// fanout: xorshift iterations per work item.
    pub fan_work: u64,
    /// pressure: concurrent producers flooding one consumer.
    pub pr_producers: u64,
    /// pressure: total messages.
    pub pr_msgs: u64,
    /// pressure: xorshift iterations per message in the consumer.
    pub pr_work: u64,
    /// pressure: mailbox capacity where the framework has bounded mailboxes.
    pub pr_capacity: u64,
    /// supervision: messages sent to the supervised worker.
    pub sup_msgs: u64,
    /// supervision: every Nth message is poison (the worker fails on it).
    pub sup_poison_every: u64,
    /// mixed: concurrent clients.
    pub mix_clients: u64,
    /// mixed: sessions per client (spawn, 3 tells, 1 ask, stop).
    pub mix_sessions: u64,
    /// mixed: xorshift iterations in each session's ask.
    pub mix_work: u64,
    /// distributed: sequential remote asks (request/reply) node A -> node B.
    pub dist_asks: u64,
    /// distributed: one-way messages node A -> node B, then one ask.
    pub dist_flood: u64,
}

impl Params {
    pub fn defaults() -> Self {
        Params {
            pp_roundtrips: 200_000,
            pp_asks: 20_000,
            ring_actors: 1_000,
            ring_hops: 1_000_000,
            fan_workers: 1_000,
            fan_rounds: 100,
            fan_work: 100,
            pr_producers: 16,
            pr_msgs: 1_000_000,
            pr_work: 200,
            pr_capacity: 1_024,
            sup_msgs: 200_000,
            sup_poison_every: 1_000,
            mix_clients: 64,
            mix_sessions: 1_000,
            mix_work: 1_000,
            dist_asks: 20_000,
            dist_flood: 200_000,
        }
    }

    pub fn scaled(f: f64) -> Self {
        let d = Self::defaults();
        let s = |v: u64| ((v as f64 * f).round() as u64).max(1);
        Params {
            pp_roundtrips: s(d.pp_roundtrips),
            pp_asks: s(d.pp_asks),
            ring_hops: s(d.ring_hops),
            fan_rounds: s(d.fan_rounds),
            pr_msgs: s(d.pr_msgs).max(d.pr_producers),
            sup_msgs: s(d.sup_msgs).max(d.sup_poison_every),
            mix_sessions: s(d.mix_sessions),
            dist_asks: s(d.dist_asks),
            dist_flood: s(d.dist_flood),
            ..d
        }
    }

    pub fn json(&self, workload: &str) -> serde_json::Value {
        use serde_json::json;
        match workload {
            "pingpong" => json!({"roundtrips": self.pp_roundtrips, "asks": self.pp_asks}),
            "ring" => json!({"actors": self.ring_actors, "hops": self.ring_hops}),
            "fanout" => {
                json!({"workers": self.fan_workers, "rounds": self.fan_rounds, "work": self.fan_work})
            }
            "pressure" => {
                json!({"producers": self.pr_producers, "msgs": self.pr_msgs, "work": self.pr_work, "capacity": self.pr_capacity})
            }
            "supervision" => json!({"msgs": self.sup_msgs, "poison_every": self.sup_poison_every}),
            "mixed" => {
                json!({"clients": self.mix_clients, "sessions_per_client": self.mix_sessions, "work": self.mix_work})
            }
            "distributed" => json!({"asks": self.dist_asks, "flood": self.dist_flood}),
            _ => json!({}),
        }
    }

    /// Supervision: number of poison messages among `sup_msgs`.
    pub fn sup_poison(&self) -> u64 {
        self.sup_msgs / self.sup_poison_every
    }

    /// Supervision: message `i` (1-based) is poison.
    pub fn is_poison(&self, i: u64) -> bool {
        i.is_multiple_of(self.sup_poison_every)
    }
}

/// The unit of CPU work every implementation performs (xorshift64). The
/// result feeds back into actor state so the optimiser cannot drop it.
#[inline]
pub fn work(seed: u64, iters: u64) -> u64 {
    let mut x = seed | 1;
    for _ in 0..iters {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
    }
    std::hint::black_box(x)
}

/// Result of one timed iteration.
#[derive(Debug, Default, Clone)]
pub struct Iter {
    pub ms: f64,
    /// Messages (or sessions, for `mixed`) completed in the timed region.
    pub ops: u64,
    /// Per-iteration metrics (latency percentiles, RSS, loss counts).
    pub extra: BTreeMap<&'static str, f64>,
}

impl Iter {
    pub fn new(ms: f64, ops: u64) -> Self {
        Iter {
            ms,
            ops,
            extra: BTreeMap::new(),
        }
    }
    pub fn with(mut self, k: &'static str, v: f64) -> Self {
        self.extra.insert(k, v);
        self
    }
}

pub fn ms_since(t: Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1e3
}

/// Percentile (nearest-rank) of a sample set; sorts in place.
pub fn pct(v: &mut [f64], p: f64) -> f64 {
    if v.is_empty() {
        return f64::NAN;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let i = ((p * v.len() as f64).ceil() as usize).clamp(1, v.len()) - 1;
    v[i]
}

/// Latency recorder: microsecond samples.
#[derive(Default)]
pub struct Lat(pub Vec<f64>);

impl Lat {
    pub fn with_capacity(n: usize) -> Self {
        Lat(Vec::with_capacity(n))
    }
    pub fn push(&mut self, since: Instant) {
        self.0.push(since.elapsed().as_secs_f64() * 1e6);
    }
    pub fn p(&mut self, p: f64) -> f64 {
        pct(&mut self.0, p)
    }
}

/// Resident set size of this process, bytes (Linux; 0 elsewhere).
pub fn rss_bytes() -> u64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    s.lines()
        .find(|l| l.starts_with("VmRSS:"))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse::<u64>().ok())
        .map(|kb| kb * 1024)
        .unwrap_or(0)
}

/// Samples RSS every 5 ms on a plain thread and keeps the peak.
pub struct RssPeak {
    stop: Arc<AtomicBool>,
    peak: Arc<AtomicU64>,
    base: u64,
    h: Option<std::thread::JoinHandle<()>>,
}

impl RssPeak {
    pub fn start() -> Self {
        let base = rss_bytes();
        let stop = Arc::new(AtomicBool::new(false));
        let peak = Arc::new(AtomicU64::new(base));
        let (s, p) = (stop.clone(), peak.clone());
        let h = std::thread::spawn(move || {
            while !s.load(Ordering::Relaxed) {
                p.fetch_max(rss_bytes(), Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(5));
            }
        });
        RssPeak {
            stop,
            peak,
            base,
            h: Some(h),
        }
    }
    /// Peak RSS growth over the starting RSS, MiB.
    pub fn stop_mib(mut self) -> f64 {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.h.take() {
            let _ = h.join();
        }
        let p = self.peak.load(Ordering::Relaxed).max(rss_bytes());
        p.saturating_sub(self.base) as f64 / (1024.0 * 1024.0)
    }
}

/// Tracks the largest observed backlog (sent minus processed).
#[derive(Default)]
pub struct Backlog {
    pub sent: AtomicU64,
    pub done: AtomicU64,
    pub max: AtomicU64,
}

impl Backlog {
    pub fn on_send(&self) {
        let s = self.sent.fetch_add(1, Ordering::Relaxed) + 1;
        // Sampled: checking every send would itself serialise producers.
        if s & 63 == 0 {
            let d = self.done.load(Ordering::Relaxed);
            self.max.fetch_max(s.saturating_sub(d), Ordering::Relaxed);
        }
    }
    pub fn on_done(&self) -> u64 {
        self.done.fetch_add(1, Ordering::Relaxed) + 1
    }
    pub fn max(&self) -> u64 {
        self.max.load(Ordering::Relaxed)
    }
}

/// Parsed command line.
pub struct Args {
    pub workloads: Vec<String>,
    pub scale: f64,
    pub iters: usize,
    pub warmup: usize,
    pub variant: Option<String>,
    raw: Vec<String>,
}

impl Args {
    pub fn parse() -> Self {
        let raw: Vec<String> = std::env::args().skip(1).collect();
        let first = raw.first().cloned().unwrap_or_else(|| "all".into());
        let workloads = if first == "all" {
            WORKLOADS.iter().map(|s| s.to_string()).collect()
        } else {
            first.split(',').map(|s| s.to_string()).collect()
        };
        let mut a = Args {
            workloads,
            scale: 1.0,
            iters: 5,
            warmup: 1,
            variant: None,
            raw,
        };
        a.scale = a.get("--scale").unwrap_or(1.0);
        a.iters = a.get("--iters").unwrap_or(5);
        a.warmup = a.get("--warmup").unwrap_or(1);
        a.variant = a.get("--variant");
        a
    }
    pub fn get<T: std::str::FromStr>(&self, name: &str) -> Option<T> {
        self.raw
            .iter()
            .position(|x| x == name)
            .and_then(|i| self.raw.get(i + 1))
            .and_then(|s| s.parse().ok())
    }
    pub fn params(&self) -> Params {
        Params::scaled(self.scale)
    }
}

pub fn threads() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}

fn cpu_model() -> String {
    std::fs::read_to_string("/proc/cpuinfo")
        .unwrap_or_default()
        .lines()
        .find(|l| l.starts_with("model name"))
        .and_then(|l| l.split(':').nth(1))
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

/// Runs every requested workload (warmup + measured iterations) and prints
/// one `RESULT` line each. `f(workload, params, iteration)` runs one
/// iteration; an `Err` (including a correctness check failure) is reported
/// as an `ERROR` line and the binary exits non-zero at the end.
pub fn run(
    impl_name: &str,
    version: &str,
    args: &Args,
    mut f: impl FnMut(&str, &Params, usize) -> Result<Iter, String>,
) {
    let p = args.params();
    let mut failed = false;
    for w in &args.workloads {
        let mut iters: Vec<Iter> = Vec::new();
        let mut err = None;
        for it in 0..args.warmup + args.iters {
            match f(w, &p, it) {
                Ok(r) => {
                    eprintln!(
                        "{impl_name} {w} it={it} ms={:.1} ops={} {:?}",
                        r.ms, r.ops, r.extra
                    );
                    if it >= args.warmup {
                        iters.push(r);
                    }
                }
                Err(e) => {
                    err = Some(e);
                    break;
                }
            }
        }
        let mut j = serde_json::json!({
            "suite": "actor-compare",
            "impl": impl_name,
            "version": version,
            "variant": args.variant.clone().unwrap_or_default(),
            "workload": w,
            "scale": args.scale,
            "params": p.json(w),
            "iters": args.iters,
            "warmup": args.warmup,
            "threads": threads(),
            "cpu": cpu_model(),
        });
        if let Some(e) = err {
            failed = true;
            j["error"] = e.into();
            println!("ERROR {j}");
            continue;
        }
        let mut ms: Vec<f64> = iters.iter().map(|i| i.ms).collect();
        let samples = ms.clone();
        let med = pct(&mut ms, 0.5);
        let ops = iters.last().map(|i| i.ops).unwrap_or(0);
        j["samples_ms"] = samples.into();
        j["median_ms"] = med.into();
        j["min_ms"] = ms.first().copied().unwrap_or(f64::NAN).into();
        j["max_ms"] = ms.last().copied().unwrap_or(f64::NAN).into();
        j["ops"] = ops.into();
        j["ops_per_s"] = ((ops as f64) / (med / 1e3)).round().into();
        let keys: Vec<&'static str> = iters
            .first()
            .map(|i| i.extra.keys().copied().collect())
            .unwrap_or_default();
        for k in keys {
            let mut v: Vec<f64> = iters
                .iter()
                .filter_map(|i| i.extra.get(k).copied())
                .collect();
            j[k] = pct(&mut v, 0.5).into();
        }
        println!("RESULT {j}");
    }
    if failed {
        std::process::exit(1);
    }
}

/// Convenience for correctness checks inside an iteration.
pub fn check(ok: bool, what: impl FnOnce() -> String) -> Result<(), String> {
    if ok {
        Ok(())
    } else {
        Err(what())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pct_nearest_rank() {
        let mut v = vec![5.0, 1.0, 3.0, 2.0, 4.0];
        assert_eq!(pct(&mut v, 0.5), 3.0);
        assert_eq!(pct(&mut v, 0.99), 5.0);
        assert_eq!(pct(&mut v, 0.0), 1.0);
    }
    #[test]
    fn poison_count() {
        let p = Params::defaults();
        let n = (1..=p.sup_msgs).filter(|&i| p.is_poison(i)).count() as u64;
        assert_eq!(n, p.sup_poison());
    }
}
