//! Durable outbox relay (L4): completes deliveries a crash interrupted.
//!
//! Vats commit every turn's outgoing messages as a CAS object pinned by the
//! `turn.ok` audit record (`outbox`/`oseq`/`n` attrs) and deliver them
//! through the fabric right after the commit. A send is done when its
//! receiver has committed (or refused) it; whoever knows that writes the
//! `outbox.del` mark (see `sieveplate_core::relay` for the contract). The
//! relay looks after every send that takes longer than that:
//!
//! - what the fabric rejects (dead peer, host down) is retried until it is
//!   accepted;
//! - what went to another host is kept until that host's receipt (`__ack`)
//!   arrives, and sent again when it does not;
//! - what a receiver here could not make durable is delivered to it again.
//!
//! It also gives the receipts for messages that came from other hosts, in
//! batches, and keeps the keys that process and wasm cells have applied
//! (vats keep their own).
//!
//! On boot, [`RelayService::recover`] scans the event log for committed
//! but unmarked outboxes, re-queues their envelopes and reports each vat's
//! durable outbox sequence watermark so new commits never reuse an `oseq`.
//!
//! Marks are best effort (no flush): losing one costs one redelivery after
//! a restart, which the receiver recognises by the message's key.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use sieveplate_core::{
    CellError, Envelope, Metrics, OutboxItem, OutboxRelay, Port, Receipts, Route, SendOrigin,
    Unsettled,
};
use sieveplate_store::{ContentStore, EventLog, EventRecord};

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;

use crate::compaction::{Sends, OUT_OF_VAT};

/// Retry loop cadence. A test host can tick faster via
/// [`RelayService::with_tick_interval`].
const DEFAULT_TICK: Duration = Duration::from_millis(200);
/// How long a receipt may take before the message is sent again: this at
/// first, doubling up to the maximum.
const RECEIPT_WAIT_MIN: Duration = Duration::from_secs(2);
const RECEIPT_WAIT_MAX: Duration = Duration::from_secs(15);
/// The same for a message that a receiver here could not settle.
const AGAIN_WAIT_MIN: Duration = Duration::from_millis(200);
const AGAIN_WAIT_MAX: Duration = Duration::from_secs(10);
/// After a restart, a message for a cell that is not here yet waits this
/// long for it to be brought back.
const CELL_GRACE: Duration = Duration::from_secs(60);
/// A message that ended its cell's process this often is given up.
const MAX_DEATHS: u32 = 5;
/// Sends of a turn up to this size are kept in the record that commits it.
const SENDS_IN_RECORD: usize = 16 * 1024;
/// Keys in one receipt.
const RECEIPT_KEYS: usize = 1024;

/// (vat, oseq, idx): one place in this host's outbox.
type Place = (String, u64, u32);

/// A send of this host that is not done yet.
struct Pending {
    envelope: Envelope,
    /// Not before then.
    next: Instant,
    /// Times it left for the other host (0 = the fabric has not taken it).
    sent: u32,
}

/// A keyed message for a cell here that the cell could not settle.
struct Again {
    envelope: Envelope,
    next: Instant,
    tries: u32,
    /// Delivered again and not heard of since.
    out: bool,
}

/// Keys of applied messages, oldest forgotten first.
#[derive(Default)]
struct KeyWindow {
    keys: HashSet<String>,
    order: VecDeque<String>,
}

impl KeyWindow {
    fn insert(&mut self, key: &str) {
        if self.keys.insert(key.to_string()) {
            self.order.push_back(key.to_string());
            if self.order.len() > crate::compaction::DEDUP_KEEP {
                if let Some(old) = self.order.pop_front() {
                    self.keys.remove(&old);
                }
            }
        }
    }
}

/// Sends of one process or wasm cell's turn, about to be committed.
pub(crate) struct StagedSends {
    oseq: u64,
    sends: Vec<Envelope>,
    pub attrs: Vec<(String, String)>,
    /// The store has to be flushed before the record is written.
    pub flush: bool,
}

pub struct RelayService {
    host: String,
    store: Arc<ContentStore>,
    log: Arc<EventLog>,
    fabric: Arc<dyn Route>,
    metrics: Arc<Metrics>,
    tick_interval: Duration,
    started: Instant,
    pending: Mutex<HashMap<Place, Pending>>,
    /// Keys re-queued at boot whose receiver has not settled them yet.
    recovered: Mutex<HashMap<String, Place>>,
    again: Mutex<HashMap<String, Again>>,
    /// Whether `recovered` or `again` may hold anything: the settle path of
    /// every committed message asks this first.
    watching: AtomicBool,
    /// The outbox that process and wasm cells here share: its last sequence
    /// number, and what tells it from the one before the data was wiped.
    out_seq: AtomicU64,
    boot: u64,
    /// Keys process and wasm cells here have applied.
    out_of_vat: Mutex<KeyWindow>,
    /// Receipts owed, per host the messages came from.
    owed: Mutex<HashMap<String, Vec<String>>>,
    owed_bell: tokio::sync::Notify,
    /// Cluster mode: who keeps the cells here saved.
    mail: std::sync::OnceLock<std::sync::Weak<crate::mail::Mail>>,
    /// Handles of the spawned loops, so shutdown can stop them and release
    /// the event log (the tasks hold `Arc`s that pin the flock).
    handles: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

fn doubled(min: Duration, times: u32, max: Duration) -> Duration {
    min.saturating_mul(1 << times.min(16)).min(max)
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
            started: Instant::now(),
            pending: Mutex::default(),
            recovered: Mutex::default(),
            again: Mutex::default(),
            watching: AtomicBool::new(false),
            out_seq: AtomicU64::new(0),
            boot: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos() as u64)
                ^ (u64::from(std::process::id()) << 40),
            out_of_vat: Mutex::default(),
            owed: Mutex::default(),
            owed_bell: tokio::sync::Notify::new(),
            mail: std::sync::OnceLock::new(),
            handles: Mutex::default(),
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
        self.recover_from(&self.log.records()?)
    }

    /// [`Self::recover`] with the log's records at hand.
    pub(crate) fn recover_from(
        &self,
        records: &[EventRecord],
    ) -> Result<HashMap<String, u64>, CellError> {
        {
            let mut applied = lock(&self.out_of_vat);
            for k in crate::compaction::dedup_keys(records, &self.store, OUT_OF_VAT) {
                applied.insert(&k);
            }
        }
        let mut enqueued: Vec<(&str, u64, Option<usize>, Sends<'_>)> = Vec::new();
        let mut marked: HashMap<(&str, u64), HashSet<u32>> = HashMap::new();
        for r in records {
            let attr = |k: &str| {
                let of_name = r.attrs.iter().find(|(n, _)| n == k);
                of_name.map(|(_, v)| v.as_str())
            };
            if let Some((owner, sends, oseq)) = crate::compaction::outbox_of(r) {
                let n = attr("n").and_then(|n| n.parse().ok());
                enqueued.push((owner, oseq, n, sends));
            } else if r.kind == "outbox.del" {
                let place = attr("oseq").and_then(|v| v.parse::<u64>().ok());
                let idx = attr("idx").and_then(|v| v.parse::<u32>().ok());
                if let (Some(vat), Some(oseq), Some(idx)) = (attr("vat"), place, idx) {
                    marked.entry((vat, oseq)).or_default().insert(idx);
                }
            }
        }
        // Watermarks carried across compaction (`outbox.watermark`) plus
        // every surviving `turn.ok`: never reuse an oseq whose history was
        // compacted away.
        let mut max_seq: HashMap<String, u64> = crate::compaction::outbox_watermarks(records)
            .into_iter()
            .collect();
        let mut recovered = 0usize;
        for (vat, oseq, n, sends) in enqueued {
            match max_seq.get_mut(vat) {
                Some(slot) => *slot = oseq.max(*slot),
                None => {
                    max_seq.insert(vat.to_string(), oseq);
                }
            }
            let done = marked.get(&(vat, oseq));
            // Nothing left of it: no need to read it. (Most of them.)
            if n.is_some_and(|n| n > 0 && done.is_some_and(|d| d.len() >= n)) {
                continue;
            }
            let stored = match sends {
                Sends::Stored(hash) => self.store.get(hash).map_err(CellError::from)?,
                Sends::Here(b) => BASE64.decode(b).ok(),
            };
            let Some(bytes) = stored else {
                // A committed outbox object is flushed before its record is
                // appended, so absence means store corruption; the audit
                // record still proves the send was committed.
                self.metrics.count("outbox_object_missing");
                tracing::error!(host = %self.host, vat = %vat, oseq, "committed outbox missing");
                continue;
            };
            let envelopes: Vec<Envelope> = bincode::deserialize(&bytes)
                .map_err(|e| CellError::Store(format!("outbox {vat}/{oseq} decode failed: {e}")))?;
            for (idx, envelope) in envelopes.into_iter().enumerate() {
                if done.is_some_and(|d| d.contains(&(idx as u32))) {
                    continue;
                }
                let place = (vat.to_string(), oseq, idx as u32);
                if let Some(key) = &envelope.dedup {
                    lock(&self.recovered).insert(key.clone(), place.clone());
                    self.watching.store(true, Ordering::Release);
                }
                lock(&self.pending).insert(
                    place,
                    Pending {
                        envelope,
                        next: Instant::now(),
                        sent: 0,
                    },
                );
                recovered += 1;
            }
        }
        if let Some(n) = max_seq.get(OUT_OF_VAT) {
            self.out_seq.store(*n, Ordering::SeqCst);
        }
        for _ in 0..recovered {
            self.metrics.count("outbox_recovered");
        }
        if recovered > 0 {
            tracing::info!(host = %self.host, recovered, "relay recovered committed-but-undelivered outboxes");
        }
        Ok(max_seq)
    }

    pub(crate) fn set_mail(&self, mail: &Arc<crate::mail::Mail>) {
        let _ = self.mail.set(Arc::downgrade(mail));
    }

    /// Spawn the loops, remembering their handles for
    /// [`RelayService::shutdown`].
    pub fn go(self: &Arc<Self>) {
        let retry = Arc::clone(self);
        let receipts = Arc::clone(self);
        lock(&self.handles).extend([
            tokio::spawn(async move { retry.run().await }),
            tokio::spawn(async move { receipts.give_receipts().await }),
        ]);
    }

    /// Stop the loops and wait for them to finish. Aborting mid-tick is
    /// safe: the boot scan re-queues anything not marked delivered.
    pub async fn shutdown(&self) {
        let handles = std::mem::take(&mut *lock(&self.handles));
        for h in &handles {
            h.abort();
        }
        for h in handles {
            let _ = h.await;
        }
    }

    /// Retry loop: deliver pending envelopes until they are done with.
    pub async fn run(self: Arc<Self>) {
        loop {
            tokio::time::sleep(self.tick_interval).await;
            self.tick().await;
        }
    }

    async fn tick(&self) {
        let now = Instant::now();
        let due: Vec<(Place, Envelope, u32)> = lock(&self.pending)
            .iter()
            .filter(|(_, p)| p.next <= now)
            .map(|(place, p)| (place.clone(), p.envelope.clone(), p.sent))
            .collect();
        // Targets that shed with `Overloaded` this tick: their remaining
        // items wait for the next tick (back off, never drop).
        let mut backoff: HashSet<(sieveplate_core::Name, sieveplate_core::Name)> = HashSet::new();
        for (place, envelope, sent) in due {
            let target = (envelope.to.host.clone(), envelope.to.vat.clone());
            if backoff.contains(&target) {
                self.metrics.count("outbox_retry");
                continue;
            }
            if let Err(CellError::Overloaded { vat }) = self.attempt(place, envelope, sent).await {
                // Admission control shed it: retryable. Keep it pending and
                // back off from this vat for the rest of the tick; the next
                // tick resumes.
                self.metrics.count("outbox_overloaded");
                tracing::debug!(host = %self.host, vat = %vat, "relay backing off: target vat overloaded");
                backoff.insert(target);
            }
        }

        let due: Vec<Envelope> = lock(&self.again)
            .values_mut()
            .filter(|a| !a.out && a.next <= now)
            .map(|a| {
                a.out = true;
                a.envelope.clone()
            })
            .collect();
        for envelope in due {
            let Some(key) = envelope.dedup.clone() else {
                continue;
            };
            self.metrics.count("outbox_retry");
            if self.fabric.deliver(envelope).await.is_err() {
                if let Some(a) = lock(&self.again).get_mut(&key) {
                    a.out = false;
                    a.next = Instant::now() + AGAIN_WAIT_MIN;
                }
            }
        }
    }

    /// Give one pending send to the fabric. It stays pending unless it is
    /// done with, or its receiver, being here, has taken charge of it.
    async fn attempt(&self, place: Place, envelope: Envelope, sent: u32) -> Result<(), CellError> {
        let keyed = envelope.dedup.is_some();
        let here = envelope.to.host == self.host;
        // (A key from 1.0 or older names no place to give a receipt for.)
        let old_key = envelope
            .dedup
            .as_deref()
            .is_some_and(|k| SendOrigin::parse(k).is_none());
        let receipts = if here || old_key {
            Receipts::Never
        } else {
            self.fabric.receipts(&envelope.to.host)
        };
        if keyed && !here && sent > 0 && receipts == Receipts::Never {
            // It went out before we knew that this host gives no receipts:
            // the link took it, that is all we will hear.
            self.done(&place);
            return Ok(());
        }
        // A receiver here settles the message itself, maybe before `deliver`
        // returns, and may hand it back: let go of it first.
        let local = keyed && here;
        if local {
            lock(&self.pending).remove(&place);
        }
        let res = self.fabric.deliver(envelope.clone()).await;
        if res.is_ok() {
            self.metrics.count("outbox_delivered");
            if local {
                return res;
            }
            if !keyed || receipts == Receipts::Never {
                self.done(&place);
            } else if let Some(p) = lock(&self.pending).get_mut(&place) {
                p.next = Instant::now() + doubled(RECEIPT_WAIT_MIN, p.sent, RECEIPT_WAIT_MAX);
                p.sent += 1;
            }
            return res;
        }
        self.metrics.count("outbox_retry");
        if let Some(p) = lock(&self.pending).get_mut(&place) {
            p.next = Instant::now();
        }
        if local {
            lock(&self.pending).insert(
                place,
                Pending {
                    envelope,
                    next: Instant::now(),
                    sent,
                },
            );
        }
        res
    }

    /// Put what a process or wasm cell sends in the outbox: gives each send
    /// its key and returns the attributes that make them part of the record
    /// that commits the turn.
    /// Once that record is durable, [`Self::release`] them.
    pub(crate) fn stage(&self, sends: Vec<Envelope>) -> Result<StagedSends, CellError> {
        let oseq = self.out_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let mut sends = sends;
        for (i, e) in sends.iter_mut().enumerate() {
            let key = SendOrigin::key(&self.host, OUT_OF_VAT, self.boot, oseq, i as u32);
            e.dedup = Some(key);
        }
        let bytes = bincode::serialize(&sends)
            .map_err(|e| CellError::Store(format!("outbox encode failed: {e}")))?;
        // Usually small enough to need no object, and no flush, of its own.
        let flush = bytes.len() > SENDS_IN_RECORD;
        let place = if flush {
            ("outbox".into(), self.store.put_deferred(&bytes)?)
        } else {
            ("sends".into(), BASE64.encode(&bytes))
        };
        let attrs = vec![
            place,
            ("oseq".into(), oseq.to_string()),
            ("n".into(), sends.len().to_string()),
        ];
        Ok(StagedSends {
            oseq,
            sends,
            attrs,
            flush,
        })
    }

    /// Deliver committed sends, in order. From here on they are looked
    /// after until their receivers are done with them.
    pub(crate) async fn release(&self, staged: StagedSends) {
        let mut due = Vec::with_capacity(staged.sends.len());
        {
            let mut pending = lock(&self.pending);
            for (i, envelope) in staged.sends.into_iter().enumerate() {
                let place = (OUT_OF_VAT.to_string(), staged.oseq, i as u32);
                pending.insert(
                    place.clone(),
                    Pending {
                        envelope: envelope.clone(),
                        // Not the retry loop's before we have tried.
                        next: Instant::now() + RECEIPT_WAIT_MIN,
                        sent: 0,
                    },
                );
                due.push((place, envelope));
            }
        }
        for (place, envelope) in due {
            let _ = self.attempt(place, envelope, 0).await;
        }
    }

    /// Mark one place of the outbox delivered and forget it.
    fn done(&self, place: &Place) {
        self.mark(&place.0, place.1, place.2);
        lock(&self.pending).remove(place);
    }

    fn mark(&self, vat: &str, oseq: u64, idx: u32) {
        let _ = self.log.append(
            "outbox.del",
            vec![
                ("vat".into(), vat.to_string()),
                ("oseq".into(), oseq.to_string()),
                ("idx".into(), idx.to_string()),
            ],
        );
    }

    /// Receipts from host `from`: its receivers are done with the messages
    /// of these keys. A host can only settle what was sent to it.
    pub fn receipts_arrived(&self, from: &str, keys: &[String]) {
        for key in keys {
            let Some(o) = SendOrigin::parse(key).filter(|o| o.host == self.host) else {
                continue;
            };
            let place = (o.vat.to_string(), o.oseq, o.idx);
            let ours = lock(&self.pending).get(&place).is_some_and(|p| {
                p.envelope.to.host == from && p.envelope.dedup.as_ref() == Some(key)
            });
            if ours {
                self.done(&place);
            }
        }
    }

    /// Send the receipts owed to other hosts, all that gathered at a time.
    async fn give_receipts(self: Arc<Self>) {
        loop {
            self.owed_bell.notified().await;
            let owed = std::mem::take(&mut *lock(&self.owed));
            for (host, keys) in owed {
                for keys in keys.chunks(RECEIPT_KEYS) {
                    let Ok(payload) = bincode::serialize(keys) else {
                        continue;
                    };
                    let env = Envelope::new(
                        Port::new(host.as_str(), "", ""),
                        Envelope::KIND_ACK,
                        payload,
                    )
                    .with_from(Port::new(self.host.as_str(), "", ""));
                    // A receipt that gets lost is given again when the
                    // message is sent again.
                    if let Err(e) = self.fabric.deliver(env).await {
                        tracing::debug!(host = %host, error = %e, "receipt not sent");
                    }
                }
            }
        }
    }

    /// Has a process or wasm cell here already applied this message? Then
    /// it is settled (again) and must not be delivered.
    pub(crate) fn is_repeat(&self, env: &Envelope) -> bool {
        let Some(key) = &env.dedup else { return false };
        if !lock(&self.out_of_vat).keys.contains(key) {
            return false;
        }
        self.metrics
            .inc(sieveplate_core::metrics::Ctr::DuplicateDeliveryDropped, 1);
        self.settle_out_of_vat(env);
        true
    }

    /// A process or wasm cell here is done with this message.
    pub(crate) fn settle_out_of_vat(&self, env: &Envelope) {
        let Some(key) = &env.dedup else { return };
        lock(&self.out_of_vat).insert(key);
        if let Some(o) = SendOrigin::parse(key).filter(|o| o.host == self.host) {
            self.mark(o.vat, o.oseq, o.idx);
        }
        self.settled(env);
    }

    /// Distinct (vat, oseq) outboxes with at least one envelope still held.
    pub fn pending_outboxes(&self) -> Vec<(String, u64)> {
        let mut v: Vec<(String, u64)> = lock(&self.pending)
            .keys()
            .map(|(vat, oseq, _)| (vat.clone(), *oseq))
            .collect();
        v.sort();
        v.dedup();
        v
    }

    pub fn pending_len(&self) -> usize {
        lock(&self.pending).len()
    }
}

#[async_trait::async_trait]
impl OutboxRelay for RelayService {
    async fn submit(&self, item: OutboxItem) {
        lock(&self.pending).insert(
            (item.vat, item.oseq, item.idx),
            Pending {
                envelope: item.envelope,
                next: Instant::now(),
                sent: 0,
            },
        );
        self.metrics.count("outbox_relayed");
    }

    fn await_receipt(&self, item: OutboxItem) {
        lock(&self.pending).insert(
            (item.vat, item.oseq, item.idx),
            Pending {
                envelope: item.envelope,
                next: Instant::now() + RECEIPT_WAIT_MIN,
                sent: 1,
            },
        );
    }

    fn settled(&self, env: &Envelope) {
        let Some(key) = &env.dedup else { return };
        if self.watching.load(Ordering::Acquire) {
            lock(&self.again).remove(key);
            let place = lock(&self.recovered).remove(key);
            // A send of ours whose key does not name its place (committed
            // by 1.0 or older): only we know which one it was.
            if let (Some(p), None) = (place, SendOrigin::parse(key)) {
                self.mark(&p.0, p.1, p.2);
            }
        }
        if let Some(o) = SendOrigin::parse(key).filter(|o| o.host != self.host) {
            lock(&self.owed)
                .entry(o.host.to_string())
                .or_default()
                .push(key.clone());
            self.owed_bell.notify_one();
        }
    }

    fn posted(&self, vat: &str, cell: &str, awaited: bool) {
        if let Some(m) = self.mail.get().and_then(std::sync::Weak::upgrade) {
            m.posted(vat, cell, awaited);
        }
    }

    fn post_read(&self, vat: &str, cell: &str, key: &str) {
        if let Some(m) = self.mail.get().and_then(std::sync::Weak::upgrade) {
            m.read(vat, cell, key);
        }
    }

    fn try_again(&self, env: &Envelope, why: Unsettled) -> bool {
        let Some(key) = &env.dedup else { return false };
        let mut again = lock(&self.again);
        let tries = again.get(key).map_or(0, |a| a.tries);
        let keep = match why {
            Unsettled::NotSaved => true,
            // Only what a restart brought back may be early.
            Unsettled::NoCell => {
                self.started.elapsed() < CELL_GRACE && lock(&self.recovered).contains_key(key)
            }
            _ => tries + 1 < MAX_DEATHS,
        };
        if !keep {
            self.metrics.count("outbox_undeliverable");
            tracing::warn!(host = %self.host, to = %env.to.to_path(), key = %key, ?why, "saved message given up");
            return false;
        }
        again.insert(
            key.clone(),
            Again {
                envelope: env.clone(),
                next: Instant::now() + doubled(AGAIN_WAIT_MIN, tries, AGAIN_WAIT_MAX),
                tries: tries + 1,
                out: false,
            },
        );
        self.watching.store(true, Ordering::Release);
        true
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

    /// Sends that 1.0 committed and never delivered: their keys name no
    /// outbox place, yet they are kept until the receiver has them, and
    /// marked then.
    #[tokio::test]
    async fn a_send_committed_by_an_older_version_is_settled() {
        let dir = std::env::temp_dir().join(format!(
            "sp-relay-old-{}-{}",
            std::process::id(),
            sieveplate_core::ids::next_id()
        ));
        let store = Arc::new(ContentStore::open(dir.join("objects")).unwrap());
        let log = Arc::new(EventLog::open(dir.join("events.jsonl")).unwrap());
        let mut env = Envelope::new(Port::new("h", "core", "c"), "k", vec![1]);
        env.dedup = Some("h/core/18a3f00d/77".into());
        let outbox = store
            .put(&bincode::serialize(&vec![env.clone()]).unwrap())
            .unwrap();
        log.append(
            "turn.ok",
            vec![
                ("vat".into(), "core".into()),
                ("cell".into(), "s".into()),
                ("outbox".into(), outbox),
                ("oseq".into(), "9".into()),
                ("n".into(), "1".into()),
            ],
        )
        .unwrap();
        let fabric = Fabric::new("h", Promises::new());
        let (tx, mut rx) = tokio::sync::mpsc::channel::<VatInput>(8);
        fabric.attach_local_vat("core", tx);
        let relay = RelayService::new(
            "h",
            store,
            Arc::clone(&log),
            Arc::new(fabric),
            Arc::new(Metrics::new()),
        );
        assert_eq!(relay.recover().unwrap()["core"], 9);
        let unacked = || crate::compaction::unacked_outboxes(&log.records().unwrap()).len();
        relay.tick().await;
        let Some(VatInput::Env(got)) = rx.recv().await else {
            panic!("not delivered");
        };
        assert_eq!(got.dedup, env.dedup);
        assert_eq!(unacked(), 1, "taken by a mailbox is not delivered");
        // The cell is not back yet: it is delivered again, a little later.
        assert!(relay.try_again(&got, Unsettled::NoCell));
        tokio::time::sleep(AGAIN_WAIT_MIN).await;
        relay.tick().await;
        assert!(matches!(rx.recv().await, Some(VatInput::Env(_))));
        relay.settled(&got);
        assert_eq!(unacked(), 0);
        relay.tick().await;
        assert!(rx.try_recv().is_err(), "settled, yet delivered again");
        // Not one of ours to wait for: no cell means refused.
        env.dedup = Some(SendOrigin::key("h", "core", 1, 10, 0));
        assert!(!relay.try_again(&env, Unsettled::NoCell));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Only the host a message went to can settle it.
    #[tokio::test]
    async fn a_receipt_from_another_host_settles_nothing() {
        let dir = std::env::temp_dir().join(format!(
            "sp-relay-forged-{}-{}",
            std::process::id(),
            sieveplate_core::ids::next_id()
        ));
        let store = Arc::new(ContentStore::open(dir.join("objects")).unwrap());
        let log = Arc::new(EventLog::open(dir.join("events.jsonl")).unwrap());
        let fabric = Arc::new(Fabric::new("a", Promises::new()));
        let relay = RelayService::new("a", store, log, fabric, Arc::new(Metrics::new()));
        let key = SendOrigin::key("a", "core", 1, 3, 1);
        let mut envelope = Envelope::new(Port::new("b", "core", "c"), "k", vec![]);
        envelope.dedup = Some(key.clone());
        relay.await_receipt(OutboxItem {
            vat: "core".into(),
            oseq: 3,
            idx: 1,
            envelope,
        });
        relay.receipts_arrived("mallory", std::slice::from_ref(&key));
        // The right host, about another boot's message in the same place.
        relay.receipts_arrived("b", &[SendOrigin::key("a", "core", 2, 3, 1)]);
        assert_eq!(relay.pending_len(), 1);
        relay.receipts_arrived("b", &[key]);
        assert_eq!(relay.pending_len(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
