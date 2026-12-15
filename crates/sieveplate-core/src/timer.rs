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
}
