//! Durable outbox relay (L4): completes deliveries a crash interrupted.
//!
//! Vats commit every turn's outgoing messages as a CAS object pinned by the
//! `turn.ok` audit record (`outbox`/`oseq`/`n` attrs) and deliver them
//! through the fabric right after the commit. Anything the fabric rejects —
//! dead peer, host down — is handed here; the relay retries until the
//! fabric accepts, then appends an `outbox.del` mark (best-effort, no
//! flush: losing a mark costs one redelivery after restart, never a loss).
//!
//! On boot, [`RelayService::recover`] scans the event log for committed
//! but unmarked outboxes, re-queues their envelopes and reports each vat's
//! durable outbox sequence watermark so new commits never reuse an `oseq`.
//!
//! Guarantee: **at least once**. Consumers must tolerate redelivery of an
//! envelope id (idempotent verbs, promise resolution). Within one process
//! the mark is appended before the item leaves the pending set, so the
//! relay itself never duplicates a delivery.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sieveplate_core::{CellError, Envelope, Metrics, OutboxItem, OutboxRelay, Route};
use sieveplate_store::{ContentStore, EventLog};

/// Retry loop cadence. A test host can tick faster via
/// [`RelayService::with_tick_interval`].
const DEFAULT_TICK: Duration = Duration::from_millis(200);

pub struct RelayService {
    host: String,
    store: Arc<ContentStore>,
    log: Arc<EventLog>,
    fabric: Arc<dyn Route>,
    metrics: Arc<Metrics>,
    tick_interval: Duration,
    pending: Mutex<HashMap<(String, u64, u32), Envelope>>,
    /// Handle of the spawned retry loop, so shutdown can stop it and
    /// release the event log (the task holds `Arc`s that pin the flock).
    handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl RelayService {
    pub fn new(
        host: impl Into<String>,
        store: Arc<ContentStore>,
        log: Arc<EventLog>,
        fabric: Arc<dyn Route>,
        metrics: Arc<Metrics>,
    ) -> Arc<Self> {
        Arc::new(Self {
            host: host.into(),
            store,
            log,
            fabric,
            metrics,
            tick_interval: DEFAULT_TICK,
            pending: Mutex::new(HashMap::new()),
            handle: Mutex::new(None),
        })
    }

    /// Test/tuning variant with a different retry cadence.
    pub fn with_tick_interval(mut self: Arc<Self>, interval: Duration) -> Arc<Self> {
        let inner = Arc::get_mut(&mut self).expect("relay not yet shared");
        inner.tick_interval = interval;
        self
    }

    /// Boot recovery: scan the event log for committed-but-unmarked
    /// outboxes and re-queue every missing envelope. Returns each vat's
    /// highest committed `oseq` (the watermark vats resume from).
    pub fn recover(&self) -> Result<HashMap<String, u64>, CellError> {
        let records = self.log.records()?;
        let mut enqueued: Vec<(String, u64, String)> = Vec::new();
        let mut marked: HashSet<(String, u64, u32)> = HashSet::new();
        for r in &records {
            match r.kind.as_str() {
                "turn.ok" => {
                    let mut vat = None;
                    let mut hash = None;
                    let mut oseq = None;
                    for (k, v) in &r.attrs {
                        match k.as_str() {
                            "vat" => vat = Some(v.clone()),
                            "outbox" => hash = Some(v.clone()),
                            "oseq" => oseq = v.parse::<u64>().ok(),
                            _ => {}
                        }
                    }
                    if let (Some(vat), Some(hash), Some(oseq)) = (vat, hash, oseq) {
                        enqueued.push((vat, oseq, hash));
                    }
                }
                "outbox.del" => {
                    let mut vat = None;
                    let mut oseq = None;
                    let mut idx = None;
                    for (k, v) in &r.attrs {
                        match k.as_str() {
                            "vat" => vat = Some(v.clone()),
                            "oseq" => oseq = v.parse::<u64>().ok(),
                            "idx" => idx = v.parse::<u32>().ok(),
                            _ => {}
                        }
                    }
                    if let (Some(vat), Some(oseq), Some(idx)) = (vat, oseq, idx) {
                        marked.insert((vat, oseq, idx));
                    }
                }
                _ => {}
            }
        }
        // Watermarks carried across compaction (`outbox.watermark`) plus
        // every surviving `turn.ok`: never reuse an oseq whose history was
        // compacted away.
        let mut max_seq: HashMap<String, u64> = crate::compaction::outbox_watermarks(&records)
            .into_iter()
            .collect();
        let mut recovered = 0usize;
        for (vat, oseq, hash) in enqueued {
            let slot = max_seq.entry(vat.clone()).or_insert(0);
            if oseq > *slot {
                *slot = oseq;
            }
            let bytes = match self.store.get(&hash).map_err(CellError::from)? {
                Some(bytes) => bytes,
                None => {
                    // A committed outbox object is flushed before its record
                    // is appended, so absence means store corruption; the
                    // audit record still proves the send was committed.
                    self.metrics.count("outbox_object_missing");
                    tracing::error!(host = %self.host, vat = %vat, oseq, "committed outbox object missing from the CAS");
                    continue;
                }
            };
            let envelopes: Vec<Envelope> = bincode::deserialize(&bytes).map_err(|e| {
                CellError::Store(format!("outbox object {hash} decode failed: {e}"))
            })?;
            for (idx, envelope) in envelopes.into_iter().enumerate() {
                let key = (vat.clone(), oseq, idx as u32);
                if marked.contains(&key) {
                    continue;
                }
                self.pending
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .insert(key, envelope);
                recovered += 1;
            }
        }
        for _ in 0..recovered {
            self.metrics.count("outbox_recovered");
        }
        if recovered > 0 {
            tracing::info!(host = %self.host, recovered, "relay recovered committed-but-undelivered outboxes");
        }
        Ok(max_seq)
    }

    /// Spawn the retry loop, remembering its handle for [`RelayService::shutdown`].
    pub fn go(self: &Arc<Self>) {
        let this = Arc::clone(self);
        let joined = tokio::spawn(async move { this.run().await });
        *self.handle.lock().unwrap_or_else(|p| p.into_inner()) = Some(joined);
    }

    /// Stop the retry loop and wait for it to finish. Aborting mid-tick is
    /// safe: delivery is at-least-once, and the boot scan re-queues
    /// anything delivered-but-unmarked.
    pub async fn shutdown(&self) {
        let handle = self.handle.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(handle) = handle {
            handle.abort();
            let _ = handle.await;
        }
    }

    /// Retry loop: deliver pending envelopes until the fabric accepts them.
    pub async fn run(self: Arc<Self>) {
        loop {
            tokio::time::sleep(self.tick_interval).await;
            self.tick().await;
        }
    }

    async fn tick(&self) {
        let snapshot: Vec<OutboxItem> = {
            let pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
            pending
                .iter()
                .map(|((vat, oseq, idx), envelope)| OutboxItem {
                    vat: vat.clone(),
                    oseq: *oseq,
                    idx: *idx,
                    envelope: envelope.clone(),
                })
                .collect()
        };
        // Targets that shed with `Overloaded` this tick: their remaining
        // items wait for the next tick (back off, never drop).
        let mut backoff: HashSet<(sieveplate_core::Name, sieveplate_core::Name)> = HashSet::new();
        for item in snapshot {
            let target = (item.envelope.to.host.clone(), item.envelope.to.vat.clone());
            if backoff.contains(&target) {
                self.metrics.count("outbox_retry");
                continue;
            }
            match self.fabric.deliver(item.envelope.clone()).await {
                Ok(()) => {
                    let _ = self.log.append(
                        "outbox.del",
                        vec![
                            ("vat".into(), item.vat.clone()),
                            ("oseq".into(), item.oseq.to_string()),
                            ("idx".into(), item.idx.to_string()),
                        ],
                    );
                    self.pending
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&(item.vat, item.oseq, item.idx));
                    self.metrics.count("outbox_delivered");
                }
                Err(CellError::Overloaded { vat }) => {
                    // Admission control shed it: retryable. Keep it
                    // pending and back off from this vat for the rest of
                    // the tick; the next tick resumes.
                    self.metrics.count("outbox_retry");
                    self.metrics.count("outbox_overloaded");
                    tracing::debug!(host = %self.host, vat = %vat, "relay backing off: target vat overloaded");
                    backoff.insert(target);
                }
                Err(_) => {
                    // Keep for the next tick; the envelope stays pending.
                    self.metrics.count("outbox_retry");
                }
            }
        }
    }

    /// Distinct (vat, oseq) outboxes with at least one envelope still held.
    pub fn pending_outboxes(&self) -> Vec<(String, u64)> {
        let mut v: Vec<(String, u64)> = self
            .pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .map(|(vat, oseq, _)| (vat.clone(), *oseq))
            .collect();
        v.sort();
        v.dedup();
        v
    }

    pub fn pending_len(&self) -> usize {
        self.pending.lock().unwrap_or_else(|p| p.into_inner()).len()
    }
}

#[async_trait::async_trait]
impl OutboxRelay for RelayService {
    async fn submit(&self, item: OutboxItem) {
        self.pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert((item.vat, item.oseq, item.idx), item.envelope);
        self.metrics.count("outbox_relayed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sieveplate_core::{Port, Promises, VatInput};
    use sieveplate_fabric::Fabric;

    /// Relay-delivered sends into an overloaded vat are retried, never
    /// dropped: they all arrive once the vat drains.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn relay_retries_overloaded_until_all_arrive() {
        let dir = std::env::temp_dir().join(format!(
            "sp-relay-ovl-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = Arc::new(ContentStore::open(dir.join("objects")).unwrap());
        let log = Arc::new(EventLog::open(dir.join("events.jsonl")).unwrap());
        let metrics = Arc::new(Metrics::new());
        let fabric = Fabric::new("h", Promises::new());
        fabric.set_max_blocked_senders(0); // every full-mailbox send sheds
        let (tx, mut rx) = tokio::sync::mpsc::channel::<VatInput>(8);
        fabric.attach_local_vat("core", tx);
        let relay = RelayService::new(
            "h",
            store,
            log,
            Arc::new(fabric.clone()),
            Arc::clone(&metrics),
        )
        .with_tick_interval(Duration::from_millis(5));
        const N: u32 = 200;
        for i in 0..N {
            relay
                .submit(OutboxItem {
                    vat: "core".into(),
                    oseq: 1,
                    idx: i,
                    envelope: Envelope::new(
                        Port::new("h", "core", "c"),
                        "k",
                        i.to_le_bytes().to_vec(),
                    ),
                })
                .await;
        }
        relay.go();
        let mut got = HashSet::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while got.len() < N as usize && tokio::time::Instant::now() < deadline {
            // Slow consumer: the mailbox keeps filling, the relay keeps
            // getting `Overloaded` and backing off.
            if let Ok(Some(VatInput::Env(env))) =
                tokio::time::timeout(Duration::from_millis(50), rx.recv()).await
            {
                let mut b = [0u8; 4];
                b.copy_from_slice(&env.payload);
                got.insert(u32::from_le_bytes(b));
            }
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
        relay.shutdown().await;
        assert_eq!(got.len(), N as usize, "every relayed send must arrive");
        assert_eq!(relay.pending_len(), 0);
        assert!(
            metrics.counter("outbox_overloaded") > 0,
            "the storm must actually have been shed"
        );
        assert!(fabric.overloaded_total() > 0);
    }
}
