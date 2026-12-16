//! Lightweight metrics: counters + latency samples with p50/p95/p99.
//! Phase 5 observability, dependency-free.

use std::collections::BTreeMap;
use std::sync::Mutex;

#[derive(Default)]
pub struct Metrics {
    counters: Mutex<BTreeMap<String, u64>>,
    samples: Mutex<BTreeMap<String, Series>>,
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

    /// Record one latency sample in microseconds.
    pub fn record_us(&self, series: &str, us: u64) {
        let mut map = self.samples.lock().unwrap_or_else(|p| p.into_inner());
        // No key allocation once the series exists (hot path).
        let s = match map.get_mut(series) {
            Some(s) => s,
            None => map.entry(series.to_string()).or_default(),
        };
        // Cap memory: keep the most recent MAX_SAMPLES samples per series.
        if s.buf.len() < MAX_SAMPLES {
            s.buf.push(us);
        } else {
            s.buf[s.next] = us;
            s.next = (s.next + 1) % MAX_SAMPLES;
        }
    }

    /// Increment a counter by one.
    pub fn count(&self, name: &str) {
        self.bump(name, 1);
    }

    /// Increment a counter by `by`.
    pub fn bump(&self, name: &str, by: u64) {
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
        self.counters
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(name)
            .copied()
            .unwrap_or(0)
    }

    /// Summarize a latency series.
    pub fn summarize(&self, series: &str) -> Option<Summary> {
        let mut v = self
            .samples
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(series)
            .map(|s| s.buf.clone())?;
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
        self.samples
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(series)
            .map_or(0, |s| s.buf.len())
    }

    /// Full snapshot (counters + all summaries) as JSON.
    pub fn snapshot_json(&self) -> serde_json::Value {
        let counters = self
            .counters
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        // Copy the series names out first — `summarize` re-locks `samples`
        // and std Mutex is not reentrant (holding the guard across the loop
        // would deadlock).
        let names: Vec<String> = self
            .samples
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect();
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
