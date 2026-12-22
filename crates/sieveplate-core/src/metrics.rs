//! Lightweight metrics: counters + latency samples with p50/p95/p99.
//! Phase 5 observability, dependency-free.
//!
//! The counters and series the vat touches on every turn are fixed slots
//! ([`Ctr`], [`Ser`]): an atomic add / one uncontended lock, no map lookup
//! and no string hashing or comparison on the hot path. Every other name
//! still lives in a map. Both are read through the same name-based API
//! (`counter`, `summarize`, `snapshot_json`); `bump`/`record_us` with a
//! fixed slot's name land in that slot.

use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

macro_rules! fixed {
    ($ty:ident, $names:ident, $index:ident; $($v:ident => $n:literal,)*) => {
        /// Fixed metric slots (see the module docs).
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[repr(usize)]
        pub enum $ty {
            $($v,)*
        }
        const $names: &[&str] = &[$($n,)*];
        fn $index(name: &str) -> Option<usize> {
            match name {
                $($n => Some($ty::$v as usize),)*
                _ => None,
            }
        }
    };
}

fixed! { Ctr, CTR_NAMES, ctr_index;
    MessagesIn => "messages_in",
    TurnsOk => "turns_ok",
    TurnsFailed => "turns_failed",
    TurnsRolledBack => "turns_rolled_back",
    LocalFastPath => "local_fast_path",
    OutboxDelivered => "outbox_delivered",
    OutboxRelayed => "outbox_relayed",
    OutboxDropped => "outbox_dropped",
    GroupCommits => "group_commits",
    GroupCommitTurns => "group_commit_turns",
    TurnCommitFailed => "turn_commit_failed",
    StateBytesSerialized => "state_bytes_serialized",
    DeltaCommits => "delta_commits",
    DeltaBytes => "delta_bytes",
    DeltaCheckpoints => "delta_checkpoints",
    DeltaFallbackFull => "delta_fallback_full",
    DuplicateDeliveryDropped => "duplicate_delivery_dropped",
    SweepVisits => "sweep_visits",
    Evictions => "evictions",
    EvictBatches => "evict_batches",
    Passivations => "passivations",
    LogFlushFailed => "log_flush_failed",
    OutboxRetry => "outbox_retry",
    TimerFired => "timer_fired",
    ReplicasAcked => "replicas_acked",
    TxCommitted => "tx_committed",
    TxAborted => "tx_aborted",
}

fixed! { Ser, SER_NAMES, ser_index;
    TurnUs => "turn_us",
    WakeUs => "wake_us",
}

pub struct Metrics {
    /// Fixed counters and series, striped so that vats running on
    /// different threads never write the same cache line: each thread
    /// writes the shard it was assigned (round-robin, first use) and
    /// readers sum the shards. Before, every turn on every vat did several
    /// atomic adds on one shared line and took one shared mutex.
    shards: Box<[Shard]>,
    counters: Mutex<BTreeMap<String, u64>>,
    samples: Mutex<BTreeMap<String, Series>>,
}

/// Number of shards. Threads beyond this share shards (still correct,
/// just contended again).
const SHARDS: usize = 8;

/// One stripe of the fixed metrics, on its own cache lines.
#[repr(align(128))]
struct Shard {
    fixed: [AtomicU64; CTR_NAMES.len()],
    series: [Mutex<Series>; SER_NAMES.len()],
}

impl Default for Shard {
    fn default() -> Self {
        Shard {
            fixed: std::array::from_fn(|_| AtomicU64::new(0)),
            series: std::array::from_fn(|_| Mutex::new(Series::default())),
        }
    }
}

/// This thread's shard index.
fn shard_index() -> usize {
    use std::sync::atomic::AtomicUsize;
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static IDX: usize = NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS;
    }
    IDX.try_with(|i| *i).unwrap_or(0)
}

impl Default for Metrics {
    fn default() -> Self {
        Metrics {
            shards: (0..SHARDS).map(|_| Shard::default()).collect(),
            counters: Mutex::new(BTreeMap::new()),
            samples: Mutex::new(BTreeMap::new()),
        }
    }
}

/// Most recent [`MAX_SAMPLES`] samples of one series, as a ring: recording
/// is O(1) (the old `Vec` + `drain(0..1)` memmoved 160 KB per sample once a
/// series was full, on every turn of the vat hot path).
#[derive(Default, Clone)]
struct Series {
    buf: Vec<u64>,
    next: usize,
}

const MAX_SAMPLES: usize = 20_000;

impl Series {
    /// Cap memory: keep the most recent MAX_SAMPLES samples.
    fn push(&mut self, us: u64) {
        if self.buf.len() < MAX_SAMPLES {
            self.buf.push(us);
        } else {
            self.buf[self.next] = us;
            self.next = (self.next + 1) % MAX_SAMPLES;
        }
    }
}

/// Summary of one latency series (microseconds).
#[derive(Debug, Clone, serde::Serialize)]
pub struct Summary {
    pub n: u64,
    pub p50_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
    pub mean_us: u64,
}

/// Typed snapshot of all counters and latency summaries. This is the
/// operator-facing shape: `Host::metrics_snapshot` returns it, the `sieve`
/// CLI renders it (JSON or Prometheus text), and tests assert on it
/// directly instead of parsing JSON.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct MetricsSnapshot {
    pub counters: BTreeMap<String, u64>,
    pub series: BTreeMap<String, Summary>,
}

/// Sanitize an arbitrary counter/series name into a Prometheus-safe metric
/// name fragment: every character outside `[A-Za-z0-9_]` becomes `_`, and
/// an empty name becomes `unnamed`. Callers add the `sieveplate_` prefix,
/// so a leading digit in the original name stays valid.
pub fn sanitize_prometheus_name(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "unnamed".to_string()
    } else {
        cleaned
    }
}

impl MetricsSnapshot {
    pub fn is_empty(&self) -> bool {
        self.counters.is_empty() && self.series.is_empty()
    }

    /// Render as Prometheus text exposition format (version 0.0.4 lines).
    ///
    /// - Counters become `sieveplate_<name>_total` counters. A trailing
    ///   `_total` in the source name is stripped first so it is not
    ///   doubled. Names that collide after sanitization are summed into
    ///   one series, so the output never repeats a metric name.
    /// - Latency series become gauges per summary statistic:
    ///   `sieveplate_<name>_p50_us`, `_p95_us`, `_p99_us`, `_max_us`,
    ///   `_mean_us`, plus `_samples` (the sample count `n`). On a
    ///   sanitization collision the first series in sorted order wins
    ///   and later ones are dropped, rather than emitting invalid
    ///   duplicate HELP/TYPE blocks.
    /// - Metric names in HELP lines are the sanitized names only, so no
    ///   escaping is needed there.
    /// - An empty snapshot renders as a single comment line: a scrape
    ///   target with no samples yet is valid Prometheus input.
    pub fn to_prometheus_text(&self) -> String {
        if self.is_empty() {
            return "# sieveplate: no metrics recorded yet\n".to_string();
        }
        let mut out = String::new();
        // Counters: aggregate by sanitized, de-suffixed base name.
        let mut agg: BTreeMap<String, u64> = BTreeMap::new();
        for (name, value) in &self.counters {
            let base = sanitize_prometheus_name(name);
            let base = base.strip_suffix("_total").unwrap_or(&base).to_string();
            *agg.entry(base).or_insert(0) += *value;
        }
        for (base, value) in &agg {
            out.push_str(&format!(
                "# HELP sieveplate_{base}_total sieveplate counter {base}\n\
                 # TYPE sieveplate_{base}_total counter\n\
                 sieveplate_{base}_total {value}\n"
            ));
        }
        // Latency series: one gauge triple block per statistic.
        let mut used: Vec<String> = Vec::new();
        for (name, s) in &self.series {
            let base = sanitize_prometheus_name(name);
            if used.contains(&base) {
                continue;
            }
            used.push(base.clone());
            let stats: [(&str, u64); 6] = [
                ("p50_us", s.p50_us),
                ("p95_us", s.p95_us),
                ("p99_us", s.p99_us),
                ("max_us", s.max_us),
                ("mean_us", s.mean_us),
                ("samples", s.n),
            ];
            for (suffix, value) in stats {
                out.push_str(&format!(
                    "# HELP sieveplate_{base}_{suffix} sieveplate latency {suffix} for {base} (microseconds, except samples)\n\
                     # TYPE sieveplate_{base}_{suffix} gauge\n\
                     sieveplate_{base}_{suffix} {value}\n"
                ));
            }
        }
        out
    }
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record one sample into a fixed series.
    pub fn sample(&self, s: Ser, us: u64) {
        self.shards[shard_index()].series[s as usize]
            .lock()
            .push(us);
    }

    /// Add to a fixed counter.
    pub fn inc(&self, c: Ctr, by: u64) {
        self.shards[shard_index()].fixed[c as usize].fetch_add(by, Ordering::Relaxed);
    }

    /// Sum of a fixed counter over the shards.
    fn fixed_total(&self, i: usize) -> u64 {
        self.shards
            .iter()
            .map(|s| s.fixed[i].load(Ordering::Relaxed))
            .fold(0u64, u64::wrapping_add)
    }

    /// Samples of a fixed series, all shards (each keeps its own most
    /// recent `MAX_SAMPLES`).
    fn fixed_samples(&self, i: usize) -> Vec<u64> {
        let mut v = Vec::new();
        for s in self.shards.iter() {
            v.extend_from_slice(&s.series[i].lock().buf);
        }
        v
    }

    /// Record one latency sample in microseconds.
    pub fn record_us(&self, series: &str, us: u64) {
        if let Some(i) = ser_index(series) {
            self.shards[shard_index()].series[i].lock().push(us);
            return;
        }
        let mut map = self.samples.lock();
        // No key allocation once the series exists (hot path).
        let s = match map.get_mut(series) {
            Some(s) => s,
            None => map.entry(series.to_string()).or_default(),
        };
        s.push(us);
    }

    /// Increment a counter by one.
    pub fn count(&self, name: &str) {
        self.bump(name, 1);
    }

    /// Increment a counter by `by`.
    pub fn bump(&self, name: &str, by: u64) {
        if let Some(i) = ctr_index(name) {
            self.shards[shard_index()].fixed[i].fetch_add(by, Ordering::Relaxed);
            return;
        }
        let mut c = self.counters.lock();
        match c.get_mut(name) {
            Some(v) => *v += by,
            None => {
                c.insert(name.to_string(), by);
            }
        }
    }

    /// Current value of a counter.
    pub fn counter(&self, name: &str) -> u64 {
        if let Some(i) = ctr_index(name) {
            return self.fixed_total(i);
        }
        self.counters.lock().get(name).copied().unwrap_or(0)
    }

    /// Summarize a latency series.
    pub fn summarize(&self, series: &str) -> Option<Summary> {
        let mut v = match ser_index(series) {
            Some(i) => self.fixed_samples(i),
            None => self.samples.lock().get(series).map(|s| s.buf.clone())?,
        };
        if v.is_empty() {
            return None;
        }
        v.sort_unstable();
        let n = v.len() as u64;
        let pick = |p: f64| -> u64 {
            let idx = (((n as f64) * p).ceil() as usize)
                .saturating_sub(1)
                .min(v.len() - 1);
            v[idx]
        };
        let mean = v.iter().sum::<u64>() / n.max(1);
        Some(Summary {
            n,
            p50_us: pick(0.50),
            p95_us: pick(0.95),
            p99_us: pick(0.99),
            max_us: v[v.len() - 1],
            mean_us: mean,
        })
    }

    /// Number of samples currently kept for a series.
    pub fn sample_len(&self, series: &str) -> usize {
        if let Some(i) = ser_index(series) {
            return self
                .shards
                .iter()
                .map(|s| s.series[i].lock().buf.len())
                .sum();
        }
        self.samples.lock().get(series).map_or(0, |s| s.buf.len())
    }

    /// Typed snapshot (counters + all summaries).
    pub fn snapshot(&self) -> MetricsSnapshot {
        let mut counters = self.counters.lock().clone();
        for (i, n) in CTR_NAMES.iter().enumerate() {
            let v = self.fixed_total(i);
            if v > 0 {
                counters.insert((*n).to_string(), v);
            }
        }
        // Copy the series names out first: `summarize` re-locks `samples`
        // and std Mutex is not reentrant (holding the guard across the loop
        // would deadlock).
        let mut names: Vec<String> = self.samples.lock().keys().cloned().collect();
        names.extend(SER_NAMES.iter().map(|n| n.to_string()));
        let mut series: BTreeMap<String, Summary> = BTreeMap::new();
        for name in names {
            if let Some(s) = self.summarize(&name) {
                series.insert(name, s);
            }
        }
        MetricsSnapshot { counters, series }
    }

    /// Full snapshot (counters + all summaries) as JSON.
    pub fn snapshot_json(&self) -> serde_json::Value {
        let s = self.snapshot();
        serde_json::json!({ "counters": s.counters, "series": s.series })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn series_keeps_most_recent_window() {
        let m = Metrics::new();
        for i in 0..(MAX_SAMPLES as u64 + 500) {
            m.record_us("s", i);
        }
        assert_eq!(m.sample_len("s"), MAX_SAMPLES);
        let s = m.summarize("s").unwrap();
        assert_eq!(s.n, MAX_SAMPLES as u64);
        assert_eq!(s.max_us, MAX_SAMPLES as u64 + 499);
        // The 500 oldest samples were overwritten.
        let min = 500u64;
        assert_eq!(s.mean_us, (min + MAX_SAMPLES as u64 + 499) / 2);
        m.count("c");
        m.bump("c", 2);
        assert_eq!(m.counter("c"), 3);
    }

    #[test]
    fn snapshot_carries_counters_and_series() {
        let m = Metrics::new();
        m.bump("tx_committed", 7);
        m.record_us("turn", 100);
        m.record_us("turn", 300);
        let snap = m.snapshot();
        assert_eq!(snap.counters.get("tx_committed"), Some(&7));
        let s = snap.series.get("turn").expect("series present");
        assert_eq!(s.n, 2);
        assert_eq!(s.max_us, 300);
        // JSON shape is unchanged for existing consumers (top/status).
        let j = m.snapshot_json();
        assert_eq!(j["counters"]["tx_committed"], 7);
        assert_eq!(j["series"]["turn"]["n"], 2);
    }

    #[test]
    fn prometheus_text_sanitizes_and_prefixes() {
        let m = Metrics::new();
        m.count("tx committed!");
        m.record_us("turn latency", 100);
        m.record_us("turn latency", 300);
        let text = m.snapshot().to_prometheus_text();
        assert!(
            text.contains("# TYPE sieveplate_tx_committed__total counter\n"),
            "{text}"
        );
        assert!(
            text.contains("sieveplate_tx_committed__total 1\n"),
            "{text}"
        );
        assert!(text.contains("sieveplate_turn_latency_p50_us "), "{text}");
        assert!(
            text.contains("sieveplate_turn_latency_samples 2\n"),
            "{text}"
        );
        // No raw unsanitized name leaks into a metric line.
        assert!(!text.contains("sieveplate_tx committed"), "{text}");
        assert_eq!(sanitize_prometheus_name(""), "unnamed");
        assert_eq!(sanitize_prometheus_name("a-b.c/d"), "a_b_c_d");
    }

    #[test]
    fn prometheus_counters_do_not_double_total_and_collisions_sum() {
        let m = Metrics::new();
        m.bump("turns_total", 2);
        m.bump("a-b", 2);
        m.bump("a_b", 3);
        let text = m.snapshot().to_prometheus_text();
        assert!(text.contains("sieveplate_turns_total 2\n"), "{text}");
        assert!(!text.contains("_total_total"), "{text}");
        assert!(text.contains("sieveplate_a_b_total 5\n"), "{text}");
        assert_eq!(text.matches("sieveplate_a_b_total 5").count(), 1, "{text}");
    }

    #[test]
    fn prometheus_empty_snapshot_is_a_comment() {
        let snap = Metrics::new().snapshot();
        assert!(snap.is_empty());
        assert_eq!(
            snap.to_prometheus_text(),
            "# sieveplate: no metrics recorded yet\n"
        );
    }
    /// Counters and fixed series written from many threads (one shard
    /// each, more threads than shards) add up exactly.
    #[test]
    fn sharded_counters_sum_across_threads() {
        let m = std::sync::Arc::new(Metrics::new());
        let threads: Vec<_> = (0..(SHARDS + 3))
            .map(|t| {
                let m = m.clone();
                std::thread::spawn(move || {
                    for _ in 0..1000 {
                        m.inc(Ctr::TurnsOk, 1);
                        m.bump("turns_ok", 2);
                        m.sample(Ser::TurnUs, t as u64);
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let n = (SHARDS + 3) as u64 * 1000;
        assert_eq!(m.counter("turns_ok"), 3 * n);
        assert_eq!(m.sample_len("turn_us"), n as usize);
        assert_eq!(m.summarize("turn_us").unwrap().n, n);
        assert_eq!(m.snapshot().counters.get("turns_ok"), Some(&(3 * n)));
    }
}
