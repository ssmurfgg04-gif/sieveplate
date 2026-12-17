//! Durable deadline scheduling.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::CellError;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DurableTimer {
    pub id: String,
    pub deadline_ms: u128,
    pub target: String,
    /// Message kind delivered to the target cell when the timer fires
    /// (`__timer` unless overridden). Serde default keeps existing timer
    /// queue files parseable.
    #[serde(default)]
    pub kind: String,
    pub payload: Vec<u8>,
    pub idempotency_key: String,
    pub firing_epoch: u64,
}

impl DurableTimer {
    pub fn effective_kind(&self) -> &str {
        if self.kind.is_empty() {
            "__timer"
        } else {
            &self.kind
        }
    }
}

pub struct TimerQueue {
    path: PathBuf,
    timers: BTreeMap<(u128, String), DurableTimer>,
}

impl TimerQueue {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, CellError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let timers = if path.exists() {
            let text = fs::read_to_string(&path)?;
            serde_json::from_str::<Vec<DurableTimer>>(&text)
                .map_err(|e| CellError::Store(format!("timer queue decode failed: {e}")))?
                .into_iter()
                .map(|timer| ((timer.deadline_ms, timer.id.clone()), timer))
                .collect()
        } else {
            BTreeMap::new()
        };
        Ok(Self { path, timers })
    }

    pub fn schedule(&mut self, timer: DurableTimer) -> Result<(), CellError> {
        if let Some(existing) = self
            .timers
            .values()
            .find(|item| item.idempotency_key == timer.idempotency_key)
        {
            // Compare semantic content, not the generated id: a resubmitted
            // schedule (same intent, freshly generated id) is a no-op, a
            // conflicting one is an error.
            if existing.deadline_ms == timer.deadline_ms
                && existing.target == timer.target
                && existing.kind == timer.kind
                && existing.payload == timer.payload
            {
                return Ok(());
            }
            return Err(CellError::Other(
                "timer idempotency key reused with different payload".to_string(),
            ));
        }
        self.timers
            .insert((timer.deadline_ms, timer.id.clone()), timer);
        self.persist()
    }

    pub fn cancel(&mut self, id: &str) -> Result<bool, CellError> {
        let key = self
            .timers
            .iter()
            .find_map(|(key, timer)| (timer.id == id).then(|| key.clone()));
        let removed = key.and_then(|key| self.timers.remove(&key)).is_some();
        if removed {
            self.persist()?;
        }
        Ok(removed)
    }

    pub fn due(&self, now_ms: u128) -> Vec<DurableTimer> {
        self.timers
            .iter()
            .take_while(|((deadline, _), _)| *deadline <= now_ms)
            .map(|(_, timer)| timer.clone())
            .collect()
    }

    pub fn remove_fired(&mut self, id: &str) -> Result<(), CellError> {
        let key = self
            .timers
            .iter()
            .find_map(|(key, timer)| (timer.id == id).then(|| key.clone()));
        if let Some(key) = key {
            self.timers.remove(&key);
            self.persist()?;
        }
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.timers.len()
    }

    pub fn is_empty(&self) -> bool {
        self.timers.is_empty()
    }

    fn persist(&self) -> Result<(), CellError> {
        let values: Vec<&DurableTimer> = self.timers.values().collect();
        let data = serde_json::to_vec_pretty(&values)
            .map_err(|e| CellError::Store(format!("timer queue encode failed: {e}")))?;
        let tmp = self.path.with_extension("json.tmp");
        fs::write(&tmp, &data)?;
        fs::File::open(&tmp)?.sync_all()?;
        fs::rename(&tmp, &self.path)?;
        if let Some(parent) = self.path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::File::open(parent)?.sync_all()?;
        }
        Ok(())
    }
}

pub fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timer_queue_persists_due_and_rejects_reused_idempotency_key() {
        let path = std::env::temp_dir().join(format!(
            "sp-timer-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut queue = TimerQueue::open(&path).unwrap();
        let timer = DurableTimer {
            id: "timer-1".into(),
            deadline_ms: 100,
            target: "host/core/cell".into(),
            kind: String::new(),
            payload: vec![1, 2, 3],
            idempotency_key: "renew-contract-1".into(),
            firing_epoch: 0,
        };
        queue.schedule(timer.clone()).unwrap();
        assert_eq!(queue.due(99).len(), 0);
        assert_eq!(queue.due(100).len(), 1);

        let mut changed = timer;
        changed.payload = vec![9];
        assert!(queue.schedule(changed).is_err());

        let reopened = TimerQueue::open(&path).unwrap();
        assert_eq!(reopened.len(), 1);
        queue.remove_fired("timer-1").unwrap();
        assert!(queue.is_empty());
    }

    /// Backlog item 11 (timer herd): N timers sharing one deadline must
    /// each fire exactly once. Scheduling cost is the thing being watched:
    /// `schedule` and `remove_fired` each rewrite the whole pretty-JSON
    /// queue file, so both phases are O(N^2) bytes written today. Numbers
    /// are printed (run with `--nocapture`) so the trend vs N can be
    /// recorded; the assertions are about exactly-once, not speed.
    fn run_timer_herd(n: usize) {
        let path = std::env::temp_dir().join(format!(
            "sp-timer-herd-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&path);
        let deadline: u128 = 1_900_000_000_000;
        let mut queue = TimerQueue::open(&path).unwrap();
        let t0 = std::time::Instant::now();
        for i in 0..n {
            queue
                .schedule(DurableTimer {
                    id: format!("herd-{i}"),
                    deadline_ms: deadline,
                    target: format!("node-a/core/cell-{i}"),
                    kind: "add".into(),
                    payload: 1u64.to_le_bytes().to_vec(),
                    idempotency_key: format!("herd-{i}"),
                    firing_epoch: 0,
                })
                .unwrap();
        }
        let schedule_s = t0.elapsed().as_secs_f64();
        let file_bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        assert_eq!(queue.len(), n);
        assert!(queue.due(deadline - 1).is_empty(), "nothing due early");
        let due = queue.due(deadline);
        assert_eq!(due.len(), n, "every herd timer is due at the deadline");
        let ids: std::collections::HashSet<&str> = due.iter().map(|t| t.id.as_str()).collect();
        assert_eq!(ids.len(), n, "each timer appears exactly once");
        for i in 0..n {
            assert!(
                ids.contains(format!("herd-{i}").as_str()),
                "missing herd-{i}"
            );
        }
        let t1 = std::time::Instant::now();
        for t in &due {
            queue.remove_fired(&t.id).unwrap();
        }
        let remove_s = t1.elapsed().as_secs_f64();
        assert!(queue.is_empty());
        assert!(queue.due(deadline).is_empty(), "fired timers never refire");
        let reopened = TimerQueue::open(&path).unwrap();
        assert_eq!(reopened.len(), 0, "removals are durable");
        eprintln!(
            "timer_herd n={n} schedule_s={schedule_s:.3} remove_all_s={remove_s:.3} \
             file_bytes={file_bytes} bytes_per_timer={:.1}",
            file_bytes as f64 / n.max(1) as f64
        );
        let _ = std::fs::remove_file(&path);
    }

    fn herd_n(default: usize) -> usize {
        std::env::var("SP_TIMER_HERD_N")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    }

    /// CI-small herd. Override size: `SP_TIMER_HERD_N=5000 cargo test -p
    /// sieveplate-core timer_herd -- --nocapture`.
    #[test]
    fn timer_herd_same_deadline_fires_exactly_once() {
        run_timer_herd(herd_n(1_000));
    }

    /// Opt-in million herd (backlog item 11). This exercises today's
    /// persist-per-schedule queue, so expect roughly quadratic wall time;
    /// run it only where that cost is acceptable and read the printed
    /// per-N trend first. Exact command:
    /// `SP_TIMER_HERD_N=1000000 cargo test -p sieveplate-core
    /// timer_herd_million --release -- --ignored --nocapture`
    #[test]
    #[ignore = "large timer herd probe (see test doc comment for exact command)"]
    fn timer_herd_million_same_deadline() {
        run_timer_herd(herd_n(1_000_000));
    }
}
