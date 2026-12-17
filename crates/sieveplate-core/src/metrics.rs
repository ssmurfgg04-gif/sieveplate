//! Lightweight metrics: counters + latency samples with p50/p95/p99.
//! Phase 5 observability, dependency-free.
//!
//! The counters and series the vat touches on every turn are fixed slots
//! ([`Ctr`], [`Ser`]): an atomic add / one uncontended lock, no map lookup
//! and no string hashing or comparison on the hot path. Every other name
//! still lives in a map. Both are read through the same name-based API
//! (`counter`, `summarize`, `snapshot_json`); `bump`/`record_us` with a
//! fixed slot's name land in that slot.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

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
    fixed: Vec<AtomicU64>,
    fixed_series: Vec<Mutex<Series>>,
    counters: Mutex<BTreeMap<String, u64>>,
    samples: Mutex<BTreeMap<String, Series>>,
}

impl Default for Metrics {
    fn default() -> Self {
        Metrics {
            fixed: (0..CTR_NAMES.len()).map(|_| AtomicU64::new(0)).collect(),
            fixed_series: (0..SER_NAMES.len())
                .map(|_| Mutex::new(Series::default()))
                .collect(),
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

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record one sample into a fixed series.
    pub fn sample(&self, s: Ser, us: u64) {
        self.fixed_series[s as usize]
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(us);
    }

    /// Add to a fixed counter.
    pub fn inc(&self, c: Ctr, by: u64) {
        self.fixed[c as usize].fetch_add(by, Ordering::Relaxed);
    }

    /// Record one latency sample in microseconds.
    pub fn record_us(&self, series: &str, us: u64) {
        if let Some(i) = ser_index(series) {
            self.fixed_series[i]
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(us);
            return;
        }
        let mut map = self.samples.lock().unwrap_or_else(|p| p.into_inner());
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
            self.fixed[i].fetch_add(by, Ordering::Relaxed);
            return;
        }
        let mut c = self.counters.lock().unwrap_or_else(|p| p.into_inner());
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
            return self.fixed[i].load(Ordering::Relaxed);
        }
        self.counters
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(name)
            .copied()
            .unwrap_or(0)
    }

    /// Summarize a latency series.
    pub fn summarize(&self, series: &str) -> Option<Summary> {
        let mut v = match ser_index(series) {
            Some(i) => self.fixed_series[i]
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .buf
                .clone(),
            None => self
                .samples
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(series)
                .map(|s| s.buf.clone())?,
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
            return self.fixed_series[i]
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .buf
                .len();
        }
        self.samples
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(series)
            .map_or(0, |s| s.buf.len())
    }

    /// Full snapshot (counters + all summaries) as JSON.
    pub fn snapshot_json(&self) -> serde_json::Value {
        let mut counters = self
            .counters
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        for (i, n) in CTR_NAMES.iter().enumerate() {
            let v = self.fixed[i].load(Ordering::Relaxed);
            if v > 0 {
                counters.insert((*n).to_string(), v);
            }
        }
        // Copy the series names out first — `summarize` re-locks `samples`
        // and std Mutex is not reentrant (holding the guard across the loop
        // would deadlock).
        let mut names: Vec<String> = self
            .samples
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect();
        names.extend(SER_NAMES.iter().map(|n| n.to_string()));
        let mut series = serde_json::Map::new();
        for name in names {
            if let Some(s) = self.summarize(&name) {
                series.insert(name, serde_json::to_value(s).unwrap());
            }
        }
        serde_json::json!({ "counters": counters, "series": series })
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
}
