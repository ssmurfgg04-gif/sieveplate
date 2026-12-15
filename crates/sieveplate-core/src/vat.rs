//! The Vat — L5 event loop with transactional turns.
//!
//! A vat is a single-threaded async event loop owning a set of cells.
//! Delivering an envelope to a cell runs one *turn*:
//!
//! 1. If the cell is asleep (evicted), restore it from the content store
//!    first — this is the "sleeping actor" wake path.
//! 2. Snapshot the cell's state (rollback point).
//! 3. Run the handler. Sends collect in an outbox; a reply payload may be
//!    set for automatic `__reply` delivery.
//! 4. Commit: for `persist_on_turn` cells everything durable happens
//!    BEFORE any delivery — snapshot → CAS (put_deferred) → store fsync →
//!    event-log append("turn.ok") + log fsync — and only then are the
//!    reply and the outbox flushed through the fabric. Any failure in the
//!    commit rolls the turn back: memory restores, NO reply and NO outbox
//!    message is delivered, the caller's promise fails and the supervisor
//!    counter is bumped (a snapshot already fsynced at that point is an
//!    unreferenced orphan GC reaps). Handler errors/panics roll back the
//!    same way.
//! 5. If the cell has been idle past its sleep policy, evict it
//!    (scale-to-zero: snapshot → store → drop from memory).
//!
//! Zero-poll discipline: the hot path is purely async (mpsc + fabric);
//! the only timer is a control-plane sweep for idle eviction.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::FutureExt;
use tokio::sync::{mpsc, oneshot};

use sieveplate_store::{ContentStore, EventLog, Hash};

use crate::cap::CapTable;
use crate::cell::{BoxedCell, RestartPolicy, SleepPolicy, TemplateRegistry, TurnCtx};
use crate::envelope::Envelope;
use crate::error::CellError;
use crate::metrics::Metrics;
use crate::port::Port;
use crate::promise::Promises;
use crate::relay::{OutboxItem, OutboxRelay};
use crate::route::Route;

/// A cell stub left behind when a cell is evicted (scaled to zero).
/// Live references stay valid: a message to the stub wakes the cell.
#[derive(Debug, Clone)]
pub struct CellStub {
    pub template: String,
    pub caps: CapTable,
    pub policy: SleepPolicy,
    /// Snapshot digest bytes (CAS hash decoded from hex).
    pub snapshot: [u8; 32],
    pub last_activity: Instant,
}

enum VatEntry {
    Live(CellEntry),
    Stub(CellStub),
}

enum WakeOutcome {
    AlreadyLive,
    Woke,
    Unknown,
}

fn hex_to_bytes32(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, chunk) in s.as_bytes().chunks(2).enumerate() {
        let hi = (chunk[0] as char).to_digit(16)? as u8;
        let lo = (chunk[1] as char).to_digit(16)? as u8;
        out[i] = (hi << 4) | lo;
    }
    Some(out)
}

fn hex_encode_bytes32(bytes: &[u8; 32]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn bytes_to_hex(b: &[u8; 32]) -> String {
    let mut s = String::with_capacity(64);
    for byte in b {
        s.push_str(&format!("{byte:02x}"));
    }
    s
}

struct CellEntry {
    cell: BoxedCell,
    caps: CapTable,
    policy: SleepPolicy,
    restart: RestartPolicy,
    template: String,
    last_snapshot: Option<[u8; 32]>,
    last_activity: Instant,
    fail_count: u32,
}

/// Control commands into a vat.
pub enum VatCtrl {
    Inject {
        name: String,
        template: String,
        cell: BoxedCell,
        caps: CapTable,
        policy: SleepPolicy,
        restart: RestartPolicy,
        reply: oneshot::Sender<Result<(), CellError>>,
    },
    Evict {
        name: String,
        reply: oneshot::Sender<Result<Hash, CellError>>,
    },
    /// Restart recovery: re-register a cell that existed before the host
    /// restarted as a sleeping stub pointing at its last committed
    /// snapshot (rebuilt lazily on first message). Logs nothing — the log
    /// already describes this cell. Fails if the name is already present.
    RecoverStub {
        name: String,
        template: String,
        caps: CapTable,
        policy: SleepPolicy,
        snapshot: Hash,
        reply: oneshot::Sender<Result<(), CellError>>,
    },
    /// Recovery of a journaled 2PC participant: re-arm the rollback point
    /// of a prepared-but-undecided transaction. Logs nothing.
    RestoreStash {
        tx: String,
        cell: String,
        rollback: Hash,
        reply: oneshot::Sender<Result<(), CellError>>,
    },
    Destroy {
        name: String,
        reply: oneshot::Sender<Result<(), CellError>>,
    },
    Snapshot {
        name: String,
        reply: oneshot::Sender<Result<Hash, CellError>>,
    },
    /// Migration export: everything needed to rebuild the cell on another
    /// host (template, caps, policy, snapshot hash). Works for sleeping
    /// cells too — the stub carries the same metadata.
    ExportState {
        name: String,
        reply: oneshot::Sender<Result<VatCellExport, CellError>>,
    },
    /// Facets: export `root` plus every cell of this vat reachable from it
    /// through capability targets, in ONE vat step (a consistent cut: no
    /// turn runs between the member snapshots). All-or-nothing.
    ExportSubtree {
        root: String,
        reply: oneshot::Sender<Result<Vec<VatCellExport>, CellError>>,
    },
    Status {
        reply: oneshot::Sender<VatStatus>,
    },
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

/// One cell's portable state, produced by [`VatCtrl::ExportState`] and
/// consumed by a migration import. The snapshot hash refers to an object
/// already durable in the source's content store; the caller transfers the
/// bytes and stores them with `ContentStore::put` on the target (the CAS
/// hash must match — content addressing is the integrity check).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct VatCellExport {
    pub name: String,
    pub template: String,
    pub persist_on_turn: bool,
    /// bincode-serialized capability table.
    pub caps: Vec<u8>,
    pub snapshot_hash: String,
}

pub enum VatInput {
    Env(Envelope),
    Ctrl(VatCtrl),
}

/// Point-in-time vat status.
#[derive(Debug, Clone, serde::Serialize)]
pub struct VatStatus {
    pub name: String,
    pub active: Vec<String>,
    pub sleeping: Vec<String>,
}

/// Handle to a running vat.
#[derive(Clone)]
pub struct VatHandle {
    pub name: String,
    tx: mpsc::Sender<VatInput>,
    task: std::sync::Arc<tokio::task::JoinHandle<()>>,
}

impl VatHandle {
    /// HARD-STOP: abort the vat task. In-flight turns are dropped
    /// mid-flight (no drain, no replies). Used by crash semantics.
    pub fn abort(&self) {
        self.task.abort();
    }

    /// Send an envelope into the vat's mailbox.
    pub async fn send_env(&self, env: Envelope) -> Result<(), CellError> {
        self.tx
            .send(VatInput::Env(env))
            .await
            .map_err(|_| CellError::VatClosed(self.name.clone()))
    }

    /// Clone the mailbox sender (the fabric stores this to route locally).
    pub fn sender(&self) -> mpsc::Sender<VatInput> {
        self.tx.clone()
    }

    pub async fn ctrl(&self, c: VatCtrl) -> Result<(), CellError> {
        self.tx
            .send(VatInput::Ctrl(c))
            .await
            .map_err(|_| CellError::VatClosed(self.name.clone()))
    }
}

/// Everything a vat needs from its environment.
/// Coordinator verdict lookup for `__tx_inquire`.
pub type TxOracle = Arc<dyn Fn(&str) -> crate::TxVerdict + Send + Sync>;

pub struct VatDeps {
    pub host: String,
    pub name: String,
    pub store: Arc<ContentStore>,
    pub log: Arc<EventLog>,
    pub metrics: Arc<Metrics>,
    pub fabric: Arc<dyn Route>,
    pub registry: Arc<TemplateRegistry>,
    pub promises: Arc<Promises>,
    pub mailbox_capacity: usize,
    /// Optional relay for committed-but-undelivered outbox items. When
    /// absent, a failed delivery is dropped (logged), as before the relay
    /// existed — documented at-most-once boundary for that configuration.
    pub relay: Option<Arc<dyn OutboxRelay>>,
    /// Durable per-vat outbox sequence to resume from (the relay's boot
    /// scan reports the highest `oseq` each vat has already committed).
    pub outbox_seq_start: u64,
    /// Coordinator verdicts for `__tx_inquire` (this host as coordinator).
    pub tx_oracle: Option<TxOracle>,
    /// Idempotency keys applied before this boot (from `turn.ok` `dk`
    /// attributes), oldest first; seeds the duplicate-delivery filter.
    pub dedup_seed: Vec<String>,
}

struct Vat {
    host: String,
    name: String,
    entries: HashMap<String, VatEntry>,
    store: Arc<ContentStore>,
    log: Arc<EventLog>,
    metrics: Arc<Metrics>,
    fabric: Arc<dyn Route>,
    registry: Arc<TemplateRegistry>,
    promises: Arc<Promises>,
    relay: Option<Arc<dyn OutboxRelay>>,
    outbox_seq: u64,
    /// Two-phase-commit participant state: (tx_id, cell) → rollback hash
    /// (hex) held between `__tx_prepare` and the coordinator's decision.
    /// Journaled: `tx.prepared` is logged and flushed BEFORE the prepare is
    /// acknowledged, and `tx.done`/`tx.abort` retires it, so a participant
    /// crash is recoverable (`VatCtrl::RestoreStash` from the log replay).
    tx_stash: HashMap<(String, String), String>,
    tx_oracle: Option<TxOracle>,
    /// Idempotency keys of relayed sends already applied (newest last).
    seen: HashSet<String>,
    seen_order: VecDeque<String>,
    boot_nonce: u64,
    /// Shutdown ack, sent only after the vat (and its log handle) is dropped.
    shutdown_ack: Option<oneshot::Sender<()>>,
}

/// Spawn a vat as a tokio task; returns its handle.
pub fn spawn(deps: VatDeps) -> VatHandle {
    let (tx, rx) = mpsc::channel(deps.mailbox_capacity);
    let vat = Vat {
        host: deps.host,
        name: deps.name.clone(),
        entries: HashMap::new(),
        store: deps.store,
        log: deps.log,
        metrics: deps.metrics,
        fabric: deps.fabric,
        registry: deps.registry,
        promises: deps.promises,
        relay: deps.relay,
        outbox_seq: deps.outbox_seq_start,
        tx_oracle: deps.tx_oracle,
        seen: deps.dedup_seed.iter().cloned().collect(),
        seen_order: deps.dedup_seed.into_iter().collect(),
        boot_nonce: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0)
            ^ ((std::process::id() as u64) << 40),
        shutdown_ack: None,
        tx_stash: HashMap::new(),
    };
    let task = std::sync::Arc::new(tokio::spawn(vat.run(rx)));
    VatHandle {
        name: deps.name,
        tx,
        task,
    }
}

impl Vat {
    fn live_entry(&self, name: &str) -> Option<&CellEntry> {
        match self.entries.get(name) {
            Some(VatEntry::Live(e)) => Some(e),
            _ => None,
        }
    }

    /// Wake a sleeping cell (restore from CAS) if present. On rebuild
    /// error the stub stays consumed (same as the previous inline paths):
    /// the caller signals failure for this envelope.
    fn wake_if_sleeping(&mut self, cname: &str) -> Result<WakeOutcome, CellError> {
        match self.entries.get(cname) {
            Some(VatEntry::Live(_)) => return Ok(WakeOutcome::AlreadyLive),
            Some(VatEntry::Stub(_)) => {}
            None => return Ok(WakeOutcome::Unknown),
        }
        let Some(VatEntry::Stub(stub)) = self.entries.remove(cname) else {
            return Ok(WakeOutcome::Unknown);
        };
        let entry = self.rebuild_from_stub(&stub)?;
        self.entries
            .insert(cname.to_string(), VatEntry::Live(entry));
        Ok(WakeOutcome::Woke)
    }

    async fn run(mut self, mut rx: mpsc::Receiver<VatInput>) {
        loop {
            // Control-plane sweep for idle eviction. The message hot path
            // never polls; this only advances scale-to-zero for idle cells.
            let sweep = tokio::time::sleep(Duration::from_millis(50));
            tokio::select! {
                biased;
                input = rx.recv() => match input {
                    None => break,
                    Some(VatInput::Ctrl(c)) => {
                        if self.handle_ctrl(c).await { break; }
                    }
                    Some(VatInput::Env(env)) => self.turn(env).await,
                },
                _ = sweep => self.sweep().await,
            }
        }
        tracing::debug!(vat = %self.name, "vat loop exited");
        // Ack only once every resource (event log flock included) is gone,
        // so a host reopened right after shutdown never races us.
        let ack = self.shutdown_ack.take();
        drop(self);
        if let Some(a) = ack {
            let _ = a.send(());
        }
    }

    // -----------------------------------------------------------------
    // The transactional turn
    // -----------------------------------------------------------------
    async fn turn(&mut self, env: Envelope) {
        // Fabric-level control envelopes never reach cells — they are
        // resolved by the router on receipt. Dropping them here breaks any
        // fault-feedback loop by construction.
        if env.kind == Envelope::KIND_REPLY || env.kind == Envelope::KIND_FAULT {
            tracing::debug!(kind = %env.kind, cell = %env.to.cell, "control envelope consumed at vat boundary");
            return;
        }
        // Kernel-level wake probe: wake the cell (restore if sleeping) and
        // reply without invoking the handler.
        if env.kind == Envelope::KIND_PING {
            self.handle_ping(env).await;
            return;
        }
        // Replication shipping: host-level service, no cell involved.
        if env.kind == Envelope::KIND_REPLICA_PUT {
            self.handle_replica_put(env).await;
            return;
        }
        // Two-phase-commit participant protocol: the vat — not the cell —
        // holds rollback points and applies the coordinator's decision.
        if env.kind.starts_with(Envelope::KIND_TX_PREFIX) {
            self.handle_tx(env).await;
            return;
        }
        if let Some(k) = &env.dedup {
            if self.seen.contains(k) {
                // Second delivery of a send we already applied (relay
                // redelivery after a crash between apply and delivery mark).
                self.metrics.count("duplicate_delivery_dropped");
                return;
            }
        }
        let started = Instant::now();
        let cname = env.to.cell.clone();

        // Wake-from-store path (sleeping actor).
        match self.wake_if_sleeping(&cname) {
            Ok(WakeOutcome::Woke) => {
                self.metrics
                    .record_us("wake_us", started.elapsed().as_micros() as u64);
                let _ = self.log.append(
                    "cell.wake",
                    vec![
                        ("cell".into(), cname.clone()),
                        ("us".into(), started.elapsed().as_micros().to_string()),
                    ],
                );
            }
            Ok(WakeOutcome::AlreadyLive) => {}
            Ok(WakeOutcome::Unknown) => {
                self.signal_failure(&env, format!("unknown cell '{cname}'"));
                return;
            }
            Err(e) => {
                tracing::warn!(cell = %cname, error = %e, "wake failed");
                self.signal_failure(&env, format!("wake failed: {e}"));
                return;
            }
        }

        // Snapshot = rollback point.
        let rollback_point = {
            let entry = self.live_entry(&cname).unwrap();
            entry.cell.snapshot()
        };

        let mut outbox: Vec<Envelope> = Vec::new();
        let mut reply: Option<Vec<u8>> = None;

        let self_port = Port::new(&self.host, &self.name, &cname);
        let outcome = {
            let entry = match self.entries.get_mut(&cname) {
                Some(VatEntry::Live(e)) => e,
                _ => unreachable!("live entry invariant"),
            };
            let CellEntry { cell, caps, .. } = &mut *entry;
            let mut ctx = TurnCtx {
                outbox: &mut outbox,
                reply: &mut reply,
                caps,
                fabric: Arc::clone(&self.fabric),
                promises: Arc::clone(&self.promises),
                self_port: self_port.clone(),
            };
            // Run the handler; panics are caught and become rollbacks.
            let fut = cell.handle(&env, &mut ctx);
            AssertUnwindSafe(fut).catch_unwind().await
        };

        let entry = match self.entries.get_mut(&cname) {
            Some(VatEntry::Live(e)) => e,
            _ => unreachable!("live entry invariant"),
        };
        let elapsed_us = started.elapsed().as_micros() as u64;

        let committed = match outcome {
            Ok(Ok(())) => {
                let persist_on_turn = entry.policy.persist_on_turn;
                if persist_on_turn {
                    // COMMIT BOUNDARY (the fix for ack-before-durability):
                    // everything durable happens here, BEFORE any delivery.
                    // Ordering: cell snapshot → CAS put_deferred → outbox
                    // object (reply + sends, same flush) → store.flush()
                    // (fsync snapshot bytes) → event-log append("turn.ok",
                    // carrying the outbox hash) + log.flush() — and only
                    // then do the reply / outbox messages leave the vat. A
                    // caller that has seen a reply therefore knows the turn
                    // is durable, and a crash between commit and delivery
                    // loses nothing: the relay redelivers from the log.
                    //
                    // Build the durable delivery set first: the auto-reply
                    // plus every outbox send, sender stamped. If the commit
                    // fails, none of these were ever visible.
                    //
                    // Failure semantics (deliberate choice): any error in
                    // this block fails the turn as *failed-but-durable-
                    // state-persisted*. Memory rolls back to the pre-turn
                    // snapshot, the delivery step below never runs (no
                    // reply, no outbox message), and the caller's promise
                    // fails, so no effect of the turn escapes and a retry
                    // re-runs the handler exactly-once. If the CAS snapshot
                    // was already flushed when a later step (typically the
                    // log flush) failed, `last_snapshot` is deliberately
                    // NOT advanced: the flushed object is an unreferenced
                    // orphan that GC reaps, and no restore path (stub /
                    // respawn / wake) can ever observe it. Rolling back
                    // memory is therefore safe precisely because the
                    // durable state was never published.
                    let self_port = Port::new(&self.host, &self.name, &cname);
                    let mut durable: Vec<Envelope> = Vec::new();
                    if let Some(pid) = env.reply_to {
                        durable.push(Envelope {
                            id: pid,
                            from: Some(self_port.clone()),
                            to: env
                                .from
                                .clone()
                                .unwrap_or_else(|| Port::new(&self.host, &self.name, "")),
                            reply_to: None,
                            depends_on: None,
                            kind: Envelope::KIND_REPLY.into(),
                            payload: reply.clone().unwrap_or_default(),
                            ttl: crate::MAX_HOPS,
                            dedup: None,
                        });
                    }
                    for mut o in outbox.drain(..) {
                        if o.from.is_none() {
                            o.from = Some(self_port.clone());
                        }
                        if o.dedup.is_none() {
                            o.dedup = Some(self.mint_dedup_key());
                        }
                        durable.push(o);
                    }
                    match self.commit_turn(
                        &cname,
                        env.kind.clone(),
                        elapsed_us,
                        &durable,
                        env.dedup.as_deref(),
                    ) {
                        Err(e) => {
                            self.metrics.count("turn_commit_failed");
                            self.rollback(
                                &cname,
                                &env,
                                &rollback_point,
                                format!("durable persistence failed: {e}"),
                                elapsed_us,
                            )
                            .await;
                            false
                        }
                        Ok((h, oseq)) => {
                            if let Some(k) = &env.dedup {
                                self.mark_seen(k);
                            }
                            self.publish_and_deliver(
                                &cname,
                                durable,
                                Some(oseq),
                                Some(h),
                                elapsed_us,
                            )
                            .await;
                            true
                        }
                    }
                } else {
                    // No per-turn durability claim was made for this cell's
                    // state (persist_on_turn = false is an explicit opt-out,
                    // including from the per-turn fsync). Deliver first;
                    // the audit record afterwards is fire-and-forget. The
                    // delivery set is built the same way but is NOT durable:
                    // a failed delivery is dropped (at-most-once boundary).
                    let self_port = Port::new(&self.host, &self.name, &cname);
                    let mut durable: Vec<Envelope> = Vec::new();
                    if let Some(pid) = env.reply_to {
                        durable.push(Envelope {
                            id: pid,
                            from: Some(self_port.clone()),
                            to: env
                                .from
                                .clone()
                                .unwrap_or_else(|| Port::new(&self.host, &self.name, "")),
                            reply_to: None,
                            depends_on: None,
                            kind: Envelope::KIND_REPLY.into(),
                            payload: reply.clone().unwrap_or_default(),
                            ttl: crate::MAX_HOPS,
                            dedup: None,
                        });
                    }
                    for mut o in outbox.drain(..) {
                        if o.from.is_none() {
                            o.from = Some(self_port.clone());
                        }
                        durable.push(o);
                    }
                    self.publish_and_deliver(&cname, durable, None, None, elapsed_us)
                        .await;
                    // Deliveries have already escaped, so a failed audit
                    // write can neither be rolled back nor retried here —
                    // but it must not be silently ignored either.
                    if let Err(e) = self.log.append(
                        "turn.ok",
                        vec![
                            ("cell".into(), cname.clone()),
                            ("msg".into(), env.kind.clone()),
                            ("us".into(), elapsed_us.to_string()),
                        ],
                    ) {
                        self.metrics.count("log_flush_failed");
                        tracing::error!(
                            cell = %cname,
                            error = %e,
                            "turn.ok append failed (audit record lost; turn already delivered, state not persisted by policy)"
                        );
                    } else if let Err(e) = self.log.flush() {
                        self.metrics.count("log_flush_failed");
                        tracing::error!(
                            cell = %cname,
                            error = %e,
                            "turn.ok flush failed (audit record may not be durable; turn already delivered, state not persisted by policy)"
                        );
                    }
                    if let Some(k) = &env.dedup {
                        self.mark_seen(k);
                    }
                    true
                }
            }
            Ok(Err(e)) => {
                self.rollback(&cname, &env, &rollback_point, e.to_string(), elapsed_us)
                    .await;
                false
            }
            Err(panic) => {
                let msg = panic_message(panic);
                self.rollback(&cname, &env, &rollback_point, msg, elapsed_us)
                    .await;
                false
            }
        };

        // Supervisor: exponential backoff restart on repeated failures.
        if !committed {
            let restart = entry_restart(&mut self.entries, &cname);
            if restart.exceeded {
                self.metrics.count("supervisor_restarts");
                let _ = self.respawn(&cname).await;
            }
        }

        // Scale-to-zero if idle past policy.
        self.maybe_evict(&cname).await;
    }

    /// The durable commit step for `persist_on_turn` cells: snapshot the
    /// cell, write it into the CAS (deferred), write the turn's durable
    /// delivery set (auto-reply + sends) as a second CAS object in the same
    /// flush, fsync both, then append the `turn.ok` audit record — carrying
    /// the outbox hash and the per-vat sequence — and fsync the event log.
    /// The log flush is the commit point: before it neither the turn nor
    /// its outbox exists; after it both are durable and the relay can
    /// complete any delivery a crash interrupted.
    fn commit_turn(
        &mut self,
        cname: &str,
        kind: String,
        elapsed_us: u64,
        durable: &[Envelope],
        dedup_key: Option<&str>,
    ) -> Result<(Hash, u64), CellError> {
        let bytes = {
            let e = self
                .live_entry(cname)
                .ok_or_else(|| CellError::NotFound(cname.to_string()))?;
            e.cell.snapshot()?
        };
        let h = sieveplate_store::put_snapshot_deferred(&self.store, &bytes)
            .map_err(CellError::from)?;
        // Transactional outbox: serialize the delivery set into its own
        // content-addressed object so the snapshot and the outgoing
        // messages reach disk in ONE store flush (one fsync batch), and the
        // `turn.ok` record pins the outbox by hash. Empty turns skip the
        // object entirely — the no-send hot path pays nothing.
        let mut outbox_attr: Option<(String, u64, usize)> = None;
        if !durable.is_empty() {
            let payload = bincode::serialize(durable)
                .map_err(|e| CellError::Store(format!("outbox encode failed: {e}")))?;
            let oh = self.store.put_deferred(&payload).map_err(CellError::from)?;
            self.outbox_seq += 1;
            outbox_attr = Some((oh, self.outbox_seq, durable.len()));
        }
        self.store.flush().map_err(CellError::from)?;
        let mut attrs = vec![
            ("cell".into(), cname.to_string()),
            ("msg".into(), kind),
            ("us".into(), elapsed_us.to_string()),
            ("vat".into(), self.name.clone()),
            // Recovery pointer: the snapshot this turn committed. It is
            // durable (store.flush above) BEFORE this record is appended.
            ("snap".into(), h.clone()),
        ];
        if let Some(k) = dedup_key {
            attrs.push(("dk".into(), k.to_string()));
        }
        if let Some((oh, oseq, n)) = &outbox_attr {
            attrs.push(("outbox".into(), oh.clone()));
            attrs.push(("oseq".into(), oseq.to_string()));
            attrs.push(("n".into(), n.to_string()));
        }
        self.log.append("turn.ok", attrs).map_err(CellError::from)?;
        self.log.flush().map_err(CellError::from)?;
        let oseq = outbox_attr.map(|(_, s, _)| s).unwrap_or(0);
        Ok((h, oseq))
    }

    /// Publish a committed turn: advance the cell's bookkeeping (including
    /// the `last_snapshot` commit pointer — only ever advanced AFTER the
    /// snapshot bytes are fsynced), then deliver the turn's durable set
    /// (auto-reply first, then sends) through the fabric. This is the ONLY
    /// place deliveries for a handler-success turn happen, and it runs only
    /// after the commit boundary succeeded.
    ///
    /// With `committed_oseq = Some`, every delivered item gets an
    /// `outbox.del` mark (best-effort: losing it to a crash costs one
    /// redelivery after restart, never a loss) and every rejected item is
    /// handed to the relay, which owns retries. With `None` (the
    /// `persist_on_turn = false` path, where nothing was durably committed)
    /// a rejected item is dropped exactly as before the relay existed.
    async fn publish_and_deliver(
        &mut self,
        cname: &str,
        durable: Vec<Envelope>,
        committed_oseq: Option<u64>,
        snapshot_hash: Option<Hash>,
        elapsed_us: u64,
    ) {
        let entry = match self.entries.get_mut(cname) {
            Some(VatEntry::Live(e)) => e,
            _ => unreachable!("live entry invariant"),
        };
        entry.last_activity = Instant::now();
        entry.fail_count = 0;
        if let Some(h) = &snapshot_hash {
            entry.last_snapshot = hex_to_bytes32(h);
        }
        for (idx, item) in durable.into_iter().enumerate() {
            let idx = idx as u32;
            match self.fabric.deliver(item.clone()).await {
                Ok(()) => {
                    self.metrics.count("outbox_delivered");
                    if let Some(oseq) = committed_oseq {
                        let _ = self.log.append(
                            "outbox.del",
                            vec![
                                ("vat".into(), self.name.clone()),
                                ("oseq".into(), oseq.to_string()),
                                ("idx".into(), idx.to_string()),
                            ],
                        );
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, idx, "outbox delivery failed");
                    match (&self.relay, committed_oseq) {
                        (Some(relay), Some(oseq)) => {
                            // The turn IS committed; the relay owns this
                            // envelope until the fabric accepts it.
                            relay
                                .submit(OutboxItem {
                                    vat: self.name.clone(),
                                    oseq,
                                    idx,
                                    envelope: item,
                                })
                                .await;
                            self.metrics.count("outbox_relayed");
                        }
                        _ => {
                            // Nothing durable to recover from — the message
                            // is dropped (at-most-once boundary).
                            self.metrics.count("outbox_dropped");
                        }
                    }
                }
            }
        }
        self.metrics.count("turns_ok");
        self.metrics.record_us("turn_us", elapsed_us);
    }

    async fn rollback(
        &mut self,
        cname: &str,
        env: &Envelope,
        rollback_point: &Result<Vec<u8>, CellError>,
        reason: String,
        elapsed_us: u64,
    ) {
        if let Ok(bytes) = rollback_point {
            if let Some(VatEntry::Live(entry)) = self.entries.get_mut(cname) {
                if let Err(e) = entry.cell.restore(bytes) {
                    tracing::error!(cell = %cname, error = %e, "rollback restore failed");
                }
            }
        }
        if let Some(VatEntry::Live(entry)) = self.entries.get_mut(cname) {
            entry.fail_count += 1;
        }
        self.metrics.count("turns_failed");
        self.metrics.count("turns_rolled_back");
        let _ = self.log.append(
            "turn.fail",
            vec![
                ("cell".into(), cname.to_string()),
                ("msg".into(), env.kind.clone()),
                ("reason".into(), reason.clone()),
                ("us".into(), elapsed_us.to_string()),
            ],
        );
        tracing::info!(cell = %cname, msg = %env.kind, %reason, "turn rolled back");
        // Fail the caller's promise (pipelined calls never hang).
        if let Some(pid) = env.reply_to {
            self.promises.resolve_fail(pid, reason.clone());
        }
        // Fault envelopes only flow to real originating cells — never to
        // empty/external destinations, which would cascade.
        if let Some(from) = &env.from {
            if !from.cell.is_empty() {
                let _ = self.fabric.deliver(self.fault_env(env, reason)).await;
            }
        }
    }

    /// Signal a pre-turn failure (unknown cell / failed wake): fail the
    /// promise, or fault the originating cell — but never cascade.
    /// Sync + fire-and-forget: delivery is spawned (no borrow across await).
    fn signal_failure(&self, env: &Envelope, reason: String) {
        if let Some(pid) = env.reply_to {
            self.promises.resolve_fail(pid, reason.clone());
        }
        if let Some(from) = &env.from {
            if !from.cell.is_empty() {
                let env = self.fault_env(env, reason.clone());
                let fabric = Arc::clone(&self.fabric);
                tokio::spawn(async move {
                    let _ = fabric.deliver(env).await;
                });
            }
        }
        tracing::debug!(reason = %reason, "failure signalled without cascade");
    }

    // -----------------------------------------------------------------
    // Sleeping actors: evict / wake
    // -----------------------------------------------------------------
    async fn maybe_evict(&mut self, cname: &str) {
        let idle = match self.live_entry(cname) {
            Some(e) => e.last_activity.elapsed(),
            None => return,
        };
        let after = self
            .live_entry(cname)
            .and_then(|e| e.policy.after_idle_ms)
            .map(Duration::from_millis);
        if let Some(after) = after {
            if idle >= after {
                // Failure is already logged inside evict(); the cell simply
                // stays live and the sweep retries after the next idle
                // window.
                let _ = self.evict(cname).await;
            }
        }
    }

    async fn sweep(&mut self) {
        let names: Vec<String> = self
            .entries
            .iter()
            .filter_map(|(n, e)| match e {
                VatEntry::Live(_) => Some(n.clone()),
                VatEntry::Stub(_) => None,
            })
            .collect();
        for n in names {
            self.maybe_evict(&n).await;
        }
    }

    /// Evict (scale to zero): snapshot → store → drop, leaving a stub.
    ///
    /// The commit point is `store.flush()`: the stub (and the hash returned
    /// to the caller — an implicit durability claim) is only published after
    /// the snapshot bytes are fsynced. Any earlier failure keeps the cell
    /// live in memory and returns `Err` instead of a hash.
    async fn evict(&mut self, cname: &str) -> Result<Hash, CellError> {
        let removed = self
            .entries
            .remove(cname)
            .ok_or_else(|| CellError::NotFound(cname.to_string()))?;
        let mut entry = match removed {
            VatEntry::Live(e) => e,
            other => {
                // Already asleep: nothing to evict. Put the stub back.
                self.entries.insert(cname.to_string(), other);
                return Err(CellError::NotFound(cname.to_string()));
            }
        };
        let bytes = match entry.cell.snapshot() {
            Ok(bytes) => bytes,
            Err(e) => {
                tracing::warn!(cell = %cname, error = %e, "snapshot failed before eviction");
                self.entries
                    .insert(cname.to_string(), VatEntry::Live(entry));
                return Err(e);
            }
        };
        let h = match sieveplate_store::put_snapshot_deferred(&self.store, &bytes) {
            Ok(h) => h,
            Err(e) => {
                tracing::warn!(cell = %cname, error = %e, "snapshot persist failed before eviction");
                self.entries
                    .insert(cname.to_string(), VatEntry::Live(entry));
                return Err(e.into());
            }
        };
        if let Err(e) = self.store.flush() {
            tracing::warn!(cell = %cname, error = %e, "snapshot flush failed before eviction");
            self.entries
                .insert(cname.to_string(), VatEntry::Live(entry));
            return Err(e.into());
        }
        let Some(snap) = hex_to_bytes32(&h) else {
            tracing::warn!(cell = %cname, hash = %h, "invalid snapshot hash before eviction");
            self.entries
                .insert(cname.to_string(), VatEntry::Live(entry));
            return Err(CellError::Store("invalid snapshot hash".into()));
        };
        entry.last_snapshot = Some(snap);
        self.entries.insert(
            cname.to_string(),
            VatEntry::Stub(CellStub {
                template: entry.template,
                caps: entry.caps,
                policy: entry.policy,
                snapshot: snap,
                last_activity: entry.last_activity,
            }),
        );
        self.metrics.count("evictions");
        let _ = self.log.append(
            "cell.evict",
            vec![
                ("cell".into(), cname.to_string()),
                ("vat".into(), self.name.clone()),
                ("snap".into(), h.clone()),
            ],
        );
        // The eviction itself is already durable (store.flush() above) and
        // the stub — the commit pointer — is published, so the eviction
        // stands; the `cell.evict` record is audit-only. A failed flush is
        // still surfaced deliberately instead of being silently ignored.
        if let Err(e) = self.log.flush() {
            self.metrics.count("log_flush_failed");
            tracing::error!(
                cell = %cname,
                error = %e,
                "cell.evict log flush failed (audit record may not be durable; eviction itself is durable)"
            );
        }
        tracing::debug!(cell = %cname, hash = %h, "cell evicted to store");
        Ok(h)
    }

    fn rebuild_from_stub(&self, stub: &CellStub) -> Result<CellEntry, CellError> {
        let bytes = sieveplate_store::get_snapshot(&self.store, &bytes_to_hex(&stub.snapshot))?
            .ok_or_else(|| CellError::Store("snapshot object missing".into()))?;
        let mut cell = self.registry.build(&stub.template)?;
        cell.restore(&bytes)?;
        Ok(CellEntry {
            cell,
            caps: stub.caps.clone(),
            policy: stub.policy.clone(),
            restart: RestartPolicy::default(),
            template: stub.template.clone(),
            last_snapshot: Some(stub.snapshot),
            last_activity: Instant::now(),
            fail_count: 0,
        })
    }

    /// Supervisor respawn: rebuild from template + last persisted snapshot.
    async fn respawn(&mut self, cname: &str) -> Result<(), CellError> {
        let (template, last_snapshot) = {
            let e = self
                .live_entry(cname)
                .ok_or(CellError::NotFound(cname.into()))?;
            (e.template.clone(), e.last_snapshot)
        };
        let mut cell = self.registry.build(&template)?;
        let mut last_snapshot_new = None;
        if let Some(h) = &last_snapshot {
            if let Some(bytes) = sieveplate_store::get_snapshot(&self.store, &bytes_to_hex(h))? {
                cell.restore(&bytes)?;
                last_snapshot_new = Some(*h);
            }
        }
        if let Some(VatEntry::Live(entry)) = self.entries.get_mut(cname) {
            entry.cell = cell;
            entry.fail_count = 0;
            entry.last_snapshot = last_snapshot_new;
            entry.last_activity = Instant::now();
        }
        let _ = self.log.append(
            "cell.restore",
            vec![
                ("cell".into(), cname.to_string()),
                (
                    "hash".into(),
                    last_snapshot.map(|b| bytes_to_hex(&b)).unwrap_or_default(),
                ),
            ],
        );
        tracing::info!(cell = %cname, "supervisor respawned cell from template");
        Ok(())
    }

    // -----------------------------------------------------------------
    // Control plane
    // -----------------------------------------------------------------
    /// Returns true when the vat should exit.
    async fn handle_ctrl(&mut self, c: VatCtrl) -> bool {
        match c {
            VatCtrl::Inject {
                name,
                template,
                cell,
                caps,
                policy,
                restart,
                reply,
            } => {
                let existed = self.entries.remove(&name).is_some();
                self.entries.insert(
                    name.clone(),
                    VatEntry::Live(CellEntry {
                        cell,
                        caps,
                        policy,
                        restart,
                        template,
                        last_snapshot: None,
                        last_activity: Instant::now(),
                        fail_count: 0,
                    }),
                );
                if !existed {
                    let _ = self
                        .log
                        .append("cell.create", vec![("cell".into(), name.clone())]);
                }
                let _ = reply.send(Ok(()));
                false
            }
            VatCtrl::RecoverStub {
                name,
                template,
                caps,
                policy,
                snapshot,
                reply,
            } => {
                let res = match (self.entries.contains_key(&name), hex_to_bytes32(&snapshot)) {
                    (true, _) => Err(CellError::Store(format!("cell {name} already present"))),
                    (false, None) => Err(CellError::Store(format!(
                        "invalid snapshot hash {snapshot}"
                    ))),
                    (false, Some(snap)) => {
                        self.entries.insert(
                            name,
                            VatEntry::Stub(CellStub {
                                template,
                                caps,
                                policy,
                                snapshot: snap,
                                last_activity: Instant::now(),
                            }),
                        );
                        Ok(())
                    }
                };
                let _ = reply.send(res);
                false
            }
            VatCtrl::RestoreStash {
                tx,
                cell,
                rollback,
                reply,
            } => {
                let res = if self.store.has(&rollback) {
                    self.tx_stash.insert((tx, cell), rollback);
                    Ok(())
                } else {
                    Err(CellError::NotFound(format!("rollback object {rollback}")))
                };
                let _ = reply.send(res);
                false
            }
            VatCtrl::Evict { name, reply } => {
                if let Some(VatEntry::Stub(stub)) = self.entries.get(&name) {
                    // Already asleep: report its snapshot hash.
                    let h = bytes_to_hex(&stub.snapshot);
                    let _ = reply.send(Ok(h));
                } else {
                    let _ = reply.send(self.evict(&name).await);
                }
                false
            }
            VatCtrl::Destroy { name, reply } => {
                let gone = self.entries.remove(&name).is_some();
                let _ = reply.send(if gone {
                    Ok(())
                } else {
                    Err(CellError::NotFound(name))
                });
                false
            }
            VatCtrl::Snapshot { name, reply } => {
                let res = match self.live_entry(&name) {
                    Some(entry) => entry.cell.snapshot().and_then(|b| {
                        let h = sieveplate_store::put_snapshot_deferred(&self.store, &b)
                            .map_err(CellError::from)?;
                        self.store.flush().map_err(CellError::from)?;
                        Ok(h)
                    }),
                    None => Err(CellError::NotFound(name.clone())),
                };
                let _ = reply.send(res);
                false
            }
            VatCtrl::ExportState { name, reply } => {
                let res = self.export_one(&name);
                let _ = reply.send(res);
                false
            }
            VatCtrl::ExportSubtree { root, reply } => {
                let _ = reply.send(self.export_subtree(&root));
                false
            }
            VatCtrl::Status { reply } => {
                let _ = reply.send(VatStatus {
                    name: self.name.clone(),
                    active: self
                        .entries
                        .iter()
                        .filter_map(|(n, e)| match e {
                            VatEntry::Live(_) => Some(n.clone()),
                            VatEntry::Stub(_) => None,
                        })
                        .collect(),
                    sleeping: self
                        .entries
                        .iter()
                        .filter_map(|(n, e)| match e {
                            VatEntry::Stub(_) => Some(n.clone()),
                            VatEntry::Live(_) => None,
                        })
                        .collect(),
                });
                false
            }
            VatCtrl::Shutdown { reply } => {
                self.shutdown_ack = Some(reply);
                true
            }
        }
    }

    fn fault_env(&self, cause: &Envelope, reason: String) -> Envelope {
        let mut env = Envelope::new(
            cause
                .from
                .clone()
                .unwrap_or_else(|| Port::new(&self.host, &self.name, "")),
            Envelope::KIND_FAULT,
            reason.into_bytes(),
        );
        env.from = Some(Port::new(&self.host, &self.name, cause.to.cell.clone()));
        env
    }

    /// `__ping`: ensure the target cell is in memory (waking it from the
    /// store if sleeping) and reply `pong` — a handler-free wake probe.
    async fn handle_ping(&mut self, env: Envelope) {
        let started = Instant::now();
        let cname = env.to.cell.clone();
        match self.wake_if_sleeping(&cname) {
            Ok(WakeOutcome::Woke) => {
                self.metrics
                    .record_us("wake_us", started.elapsed().as_micros() as u64);
                let _ = self.log.append(
                    "cell.wake",
                    vec![
                        ("cell".into(), cname.clone()),
                        ("us".into(), started.elapsed().as_micros().to_string()),
                    ],
                );
            }
            Ok(WakeOutcome::AlreadyLive) => {}
            Ok(WakeOutcome::Unknown) => {
                let _ = self
                    .fabric
                    .deliver(self.fault_env(&env, format!("unknown cell '{cname}'")))
                    .await;
                return;
            }
            Err(e) => {
                let _ = self
                    .fabric
                    .deliver(self.fault_env(&env, format!("wake failed: {e}")))
                    .await;
                return;
            }
        }
        let reply = Envelope {
            id: env.reply_to.unwrap_or_else(crate::ids::next_id),
            from: Some(Port::new(&self.host, &self.name, cname)),
            to: env
                .from
                .clone()
                .unwrap_or_else(|| Port::new(&self.host, &self.name, "")),
            reply_to: None,
            depends_on: None,
            kind: Envelope::KIND_REPLY.into(),
            payload: b"pong".to_vec(),
            ttl: crate::MAX_HOPS,
            dedup: None,
        };
        let _ = self.fabric.deliver(reply).await;
    }
}

impl Vat {
    /// Two-phase-commit participant protocol. The coordinator (a Host) asks
    /// the vat — not the cell — to hold a rollback point for a cell
    /// (`__tx_prepare`), apply the decision (`__tx_commit`), or undo to the
    /// held point (`__tx_abort`). This runs outside the transactional-turn
    /// machinery on purpose: the participant's WORK happened in ordinary
    /// committed turns before prepare; prepare/commit are bookkeeping, while
    /// abort is a restore whose result is itself persisted durably.
    async fn handle_tx(&mut self, env: Envelope) {
        let cname = env.to.cell.clone();
        let payload = String::from_utf8_lossy(&env.payload);
        let mut parts = payload.splitn(2, '\n');
        let tx_id = parts.next().unwrap_or("").trim().to_string();
        let rollback_hash = parts.next().map(str::trim).unwrap_or("").to_string();
        if tx_id.is_empty() {
            let _ = self
                .fabric
                .deliver(self.fault_env(&env, "tx payload missing tx_id".into()))
                .await;
            return;
        }
        // Coordinator-side inquiry: answered by the host's ledger, no cell.
        if env.kind == Envelope::KIND_TX_INQUIRE {
            let verdict = self
                .tx_oracle
                .as_ref()
                .map(|f| f(&tx_id))
                .unwrap_or(crate::TxVerdict::Unknown);
            let reply = self.tx_reply_env(&env, cname, verdict.as_str().as_bytes());
            let _ = self.fabric.deliver(reply).await;
            return;
        }
        // The target cell must exist (woken if sleeping) for every verb.
        match self.wake_if_sleeping(&cname) {
            Ok(WakeOutcome::Woke) => {
                let _ = self.log.append(
                    "cell.wake",
                    vec![
                        ("cell".into(), cname.clone()),
                        ("us".into(), "0".to_string()),
                    ],
                );
            }
            Ok(WakeOutcome::AlreadyLive) => {}
            Ok(WakeOutcome::Unknown) => {
                let _ = self
                    .fabric
                    .deliver(self.fault_env(&env, format!("unknown cell '{cname}'")))
                    .await;
                return;
            }
            Err(e) => {
                let _ = self
                    .fabric
                    .deliver(self.fault_env(&env, format!("wake failed: {e}")))
                    .await;
                return;
            }
        }
        match env.kind.as_str() {
            Envelope::KIND_TX_PREPARE => {
                if rollback_hash.len() != 64 {
                    let _ = self
                        .fabric
                        .deliver(
                            self.fault_env(&env, format!("invalid rollback hash for tx {tx_id}")),
                        )
                        .await;
                    return;
                }
                if !self.store.has(&rollback_hash) {
                    let _ = self
                        .fabric
                        .deliver(self.fault_env(
                            &env,
                            format!("rollback object {rollback_hash} missing for tx {tx_id}"),
                        ))
                        .await;
                    return;
                }
                // Journal first: the "ok" below is a promise that this
                // participant can still undo after a crash.
                let journaled = self
                    .log
                    .append(
                        "tx.prepared",
                        vec![
                            ("cell".into(), cname.clone()),
                            ("vat".into(), self.name.clone()),
                            ("tx".into(), tx_id.clone()),
                            ("rollback".into(), rollback_hash.clone()),
                            (
                                "coord".into(),
                                env.from
                                    .as_ref()
                                    .map(|p| p.host.clone())
                                    .unwrap_or_default(),
                            ),
                        ],
                    )
                    .and_then(|_| self.log.flush());
                if let Err(e) = journaled {
                    let _ =
                        self.fabric
                            .deliver(self.fault_env(
                                &env,
                                format!("tx {tx_id}: prepare journal failed: {e}"),
                            ))
                            .await;
                    return;
                }
                self.tx_stash.insert((tx_id, cname.clone()), rollback_hash);
                let reply = self.tx_reply_env(&env, cname, b"ok");
                let _ = self.fabric.deliver(reply).await;
            }
            Envelope::KIND_TX_COMMIT => {
                // Idempotent: a retried commit (lost reply) finds no stash.
                if self
                    .tx_stash
                    .remove(&(tx_id.clone(), cname.clone()))
                    .is_some()
                {
                    // Retire the journal entry. If this record is lost the
                    // coordinator's ledger (Committed) still resolves it.
                    let _ = self
                        .log
                        .append(
                            "tx.done",
                            vec![
                                ("cell".into(), cname.clone()),
                                ("vat".into(), self.name.clone()),
                                ("tx".into(), tx_id),
                            ],
                        )
                        .and_then(|_| self.log.flush());
                }
                let reply = self.tx_reply_env(&env, cname, b"ok");
                let _ = self.fabric.deliver(reply).await;
            }
            Envelope::KIND_TX_ABORT => {
                let undone = match self.tx_stash.remove(&(tx_id.clone(), cname.clone())) {
                    // Idempotent: an aborted-after-commit or crashed participant
                    // holds no stash and has nothing to undo.
                    None => Ok(()),
                    Some(hash) => self.tx_undo(&cname, &tx_id, &hash),
                };
                match undone {
                    Ok(()) => {
                        let reply = self.tx_reply_env(&env, cname, b"ok");
                        let _ = self.fabric.deliver(reply).await;
                    }
                    Err(e) => {
                        let _ = self
                            .fabric
                            .deliver(self.fault_env(&env, format!("tx undo failed: {e}")))
                            .await;
                    }
                }
            }
            other => {
                let _ = self
                    .fabric
                    .deliver(self.fault_env(&env, format!("unknown tx verb '{other}'")))
                    .await;
            }
        }
    }

    /// Restore a participant cell to its held rollback point and persist the
    /// restored state durably — an abort that only rewound memory would be
    /// silently undone by the next wake from the CAS.
    fn tx_undo(&mut self, cname: &str, tx_id: &str, rollback_hash: &str) -> Result<(), CellError> {
        let bytes = sieveplate_store::get_snapshot(&self.store, rollback_hash)
            .map_err(CellError::from)?
            .ok_or_else(|| CellError::NotFound(format!("rollback object {rollback_hash}")))?;
        {
            let e = self
                .entries
                .get_mut(cname)
                .ok_or_else(|| CellError::NotFound(cname.to_string()))?;
            let VatEntry::Live(e) = e else {
                return Err(CellError::NotFound(cname.to_string()));
            };
            e.cell.restore(&bytes)?;
        }
        let snap = {
            let e = self
                .entries
                .get_mut(cname)
                .ok_or_else(|| CellError::NotFound(cname.to_string()))?;
            let VatEntry::Live(e) = e else {
                return Err(CellError::NotFound(cname.to_string()));
            };
            e.cell.snapshot()?
        };
        let h =
            sieveplate_store::put_snapshot_deferred(&self.store, &snap).map_err(CellError::from)?;
        self.store.flush().map_err(CellError::from)?;
        {
            let e = self
                .entries
                .get_mut(cname)
                .ok_or_else(|| CellError::NotFound(cname.to_string()))?;
            let VatEntry::Live(e) = e else {
                return Err(CellError::NotFound(cname.to_string()));
            };
            e.last_snapshot = hex_to_bytes32(&h);
        }
        self.log
            .append(
                "tx.abort",
                vec![
                    ("cell".into(), cname.to_string()),
                    ("vat".into(), self.name.clone()),
                    ("tx".into(), tx_id.to_string()),
                    ("hash".into(), h),
                ],
            )
            .map_err(CellError::from)?;
        self.log.flush().map_err(CellError::from)?;
        Ok(())
    }

    /// Sync reply builder — the caller awaits the delivery itself, so no
    /// shared `&Vat` borrow is ever held across an await point (the vat
    /// task must stay `Send`, and `dyn Cell` is not `Sync`).
    /// Durably accept a replica bundle: store the bytes, journal the
    /// receipt, and only then ack with the bundle's content hash — the
    /// leader treats that hash as proof this replica holds exactly those
    /// bytes on disk.
    async fn handle_replica_put(&mut self, env: Envelope) {
        let mut rest: &[u8] = &env.payload;
        let mut head: Vec<String> = Vec::new();
        for _ in 0..3 {
            match rest.iter().position(|b| *b == b'\n') {
                Some(i) => {
                    head.push(String::from_utf8_lossy(&rest[..i]).to_string());
                    rest = &rest[i + 1..];
                }
                None => break,
            }
        }
        if head.len() != 3 || rest.is_empty() {
            let _ = self
                .fabric
                .deliver(self.fault_env(&env, "malformed replica bundle".into()))
                .await;
            return;
        }
        let stored = self
            .store
            .put(rest)
            .map_err(CellError::from)
            .and_then(|bundle| {
                self.log
                    .append(
                        "replica.receive",
                        vec![
                            ("cell".into(), head[1].clone()),
                            ("leader".into(), head[0].clone()),
                            ("bundle".into(), bundle.clone()),
                            ("snapshot".into(), head[2].clone()),
                        ],
                    )
                    .and_then(|_| self.log.flush())
                    .map_err(CellError::from)?;
                Ok(bundle)
            });
        match stored {
            Ok(bundle) => {
                let reply = self.tx_reply_env(&env, "__replica".into(), bundle.as_bytes());
                let _ = self.fabric.deliver(reply).await;
            }
            Err(e) => {
                let _ = self
                    .fabric
                    .deliver(self.fault_env(&env, format!("replica store failed: {e}")))
                    .await;
            }
        }
    }

    /// One cell's portable export (live: fresh durable snapshot; asleep:
    /// the stub's snapshot).
    fn export_one(&self, name: &str) -> Result<VatCellExport, CellError> {
        match self.entries.get(name) {
            Some(VatEntry::Live(e)) => e.cell.snapshot().and_then(|bytes| {
                let h = sieveplate_store::put_snapshot_deferred(&self.store, &bytes)
                    .map_err(CellError::from)?;
                self.store.flush().map_err(CellError::from)?;
                bincode::serialize(&e.caps)
                    .map(|caps| VatCellExport {
                        name: name.to_string(),
                        template: e.template.clone(),
                        persist_on_turn: e.policy.persist_on_turn,
                        caps,
                        snapshot_hash: h,
                    })
                    .map_err(|err| CellError::Store(err.to_string()))
            }),
            Some(VatEntry::Stub(s)) => bincode::serialize(&s.caps)
                .map(|caps| VatCellExport {
                    name: name.to_string(),
                    template: s.template.clone(),
                    persist_on_turn: s.policy.persist_on_turn,
                    caps,
                    snapshot_hash: hex_encode_bytes32(&s.snapshot),
                })
                .map_err(|err| CellError::Store(err.to_string())),
            None => Err(CellError::NotFound(name.to_string())),
        }
    }

    /// Members of `root`'s subtree: BFS over capability targets that name
    /// a cell of THIS vat on THIS host (root first, deterministic order).
    fn subtree_members(&self, root: &str) -> Result<Vec<String>, CellError> {
        if !self.entries.contains_key(root) {
            return Err(CellError::NotFound(root.to_string()));
        }
        let mut order = vec![root.to_string()];
        let mut seen: std::collections::HashSet<String> = order.iter().cloned().collect();
        let mut i = 0;
        while i < order.len() {
            let caps = match self.entries.get(&order[i]) {
                Some(VatEntry::Live(e)) => e.caps.list(),
                Some(VatEntry::Stub(s)) => s.caps.list(),
                None => Vec::new(),
            };
            let mut next: Vec<String> = caps
                .into_iter()
                .map(|(_, c)| c.target)
                .filter(|t| (t.host.is_empty() || t.host == self.host) && t.vat == self.name)
                .map(|t| t.cell)
                .filter(|c| self.entries.contains_key(c))
                .collect();
            next.sort();
            for c in next {
                if seen.insert(c.clone()) {
                    order.push(c);
                }
            }
            i += 1;
        }
        Ok(order)
    }

    fn export_subtree(&self, root: &str) -> Result<Vec<VatCellExport>, CellError> {
        self.subtree_members(root)?
            .iter()
            .map(|m| self.export_one(m))
            .collect()
    }

    fn mint_dedup_key(&self) -> String {
        format!(
            "{}/{}/{:x}/{}",
            self.host,
            self.name,
            self.boot_nonce,
            crate::ids::next_id()
        )
    }

    /// Remember an applied key; bounded so memory does not grow forever.
    fn mark_seen(&mut self, key: &str) {
        const WINDOW: usize = 100_000;
        if self.seen.insert(key.to_string()) {
            self.seen_order.push_back(key.to_string());
            while self.seen_order.len() > WINDOW {
                if let Some(old) = self.seen_order.pop_front() {
                    self.seen.remove(&old);
                }
            }
        }
    }

    fn tx_reply_env(&self, env: &Envelope, cname: String, payload: &[u8]) -> Envelope {
        Envelope {
            id: env.reply_to.unwrap_or_else(crate::ids::next_id),
            from: Some(Port::new(&self.host, &self.name, cname)),
            to: env
                .from
                .clone()
                .unwrap_or_else(|| Port::new(&self.host, &self.name, "")),
            reply_to: None,
            depends_on: None,
            kind: Envelope::KIND_REPLY.into(),
            payload: payload.to_vec(),
            ttl: crate::MAX_HOPS,
            dedup: None,
        }
    }
}

// Helpers -------------------------------------------------------------------

struct RestartCheck {
    exceeded: bool,
}

fn entry_restart(entries: &mut HashMap<String, VatEntry>, cname: &str) -> RestartCheck {
    let e = match entries.get(cname) {
        Some(VatEntry::Live(e)) => e,
        _ => return RestartCheck { exceeded: false },
    };
    RestartCheck {
        exceeded: e.fail_count > e.restart.max_restarts,
    }
}

fn panic_message(p: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = p.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = p.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}

/// AssertUnwindSafe re-export (keeps the vat import list tidy).
use std::panic::AssertUnwindSafe;

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Mutex as StdMutex;

    use sieveplate_store::content_hash;

    use crate::cap::{Cap, Rights};
    use crate::cell::{BoxedCell, Cell, CellFactory};
    use crate::envelope::PromiseId;
    use crate::promise::Continuation;

    /// A minimal test cell: a u64 counter that mirrors its value into a
    /// shared atomic on every mutation AND on restore. The mirror exists
    /// because with a broken store *every* turn fails the commit (even a
    /// read), so the test can only observe rolled-back memory state
    /// out-of-band.
    struct MirrorCell {
        n: u64,
        mirror: Arc<AtomicU64>,
    }

    impl MirrorCell {
        fn publish(&self) {
            self.mirror.store(self.n, Ordering::SeqCst);
        }
    }

    #[async_trait::async_trait]
    impl Cell for MirrorCell {
        async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
            match env.kind.as_str() {
                "inc" => {
                    self.n += 1;
                    self.publish();
                    ctx.set_reply(self.n.to_le_bytes().to_vec());
                }
                "inc_and_bcast" => {
                    // Mutates, emits an outbox message, and sets a reply:
                    // everything a failed commit must suppress.
                    self.n += 1;
                    self.publish();
                    ctx.set_reply(self.n.to_le_bytes().to_vec());
                    ctx.send("h/v/sink", "sink-notify", b"boom".to_vec())?;
                }
                other => return Err(CellError::Other(format!("unknown verb '{other}'"))),
            }
            Ok(())
        }

        fn snapshot(&self) -> Result<Vec<u8>, CellError> {
            Ok(self.n.to_le_bytes().to_vec())
        }

        fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
            let bytes: [u8; 8] = data
                .try_into()
                .map_err(|_| CellError::Other("bad mirror snapshot".into()))?;
            self.n = u64::from_le_bytes(bytes);
            self.publish();
            Ok(())
        }
    }

    struct MirrorFactory(Arc<AtomicU64>);

    impl CellFactory for MirrorFactory {
        fn build(&self) -> Result<BoxedCell, CellError> {
            Ok(Box::new(MirrorCell {
                n: 0,
                mirror: Arc::clone(&self.0),
            }))
        }
        fn descriptor(&self) -> String {
            "mirror/v1".into()
        }
    }

    /// A Route that records every delivered envelope and resolves promise
    /// control envelopes exactly like the real fabric does (a reply
    /// resolves its promise; the vat's deliveries are awaited inside the
    /// turn task, so the test observes them deterministically). Kinds in
    /// `fail_kinds` are rejected as an unreachable fabric would be.
    struct RecordingRoute {
        promises: Promises,
        delivered: StdMutex<Vec<Envelope>>,
        fail_kinds: StdMutex<Vec<String>>,
    }

    impl RecordingRoute {
        fn delivered(&self) -> Vec<Envelope> {
            self.delivered.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl Route for RecordingRoute {
        async fn deliver(&self, env: Envelope) -> Result<(), CellError> {
            if self
                .fail_kinds
                .lock()
                .unwrap()
                .iter()
                .any(|k| k == &env.kind)
            {
                return Err(CellError::Other(format!("route down: {}", env.kind)));
            }
            match env.kind.as_str() {
                Envelope::KIND_REPLY => {
                    self.promises.resolve_notify(env.id, env.payload.clone());
                }
                Envelope::KIND_FAULT => {
                    let reason = String::from_utf8_lossy(&env.payload).trim().to_string();
                    self.promises.resolve_fail(env.id, reason);
                }
                _ => {}
            }
            self.delivered.lock().unwrap().push(env);
            Ok(())
        }

        fn pipe_continuation(&self, _pid: PromiseId, _cont: Continuation) -> Result<(), CellError> {
            Ok(())
        }
    }

    /// Relay double that records every handed-over outbox item.
    struct RecordingRelay {
        items: StdMutex<Vec<OutboxItem>>,
    }

    impl RecordingRelay {
        fn items(&self) -> Vec<OutboxItem> {
            self.items.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl OutboxRelay for RecordingRelay {
        async fn submit(&self, item: OutboxItem) {
            self.items.lock().unwrap().push(item);
        }
    }

    /// One-shot vat fixture: real ContentStore + EventLog + recording route,
    /// with a single `persist_on_turn = true` cell named `ctr`.
    struct TestVat {
        handle: VatHandle,
        promises: Promises,
        route: Arc<RecordingRoute>,
        store: Arc<ContentStore>,
        log: Arc<EventLog>,
        mirror: Arc<AtomicU64>,
        relay: Arc<RecordingRelay>,
        /// Deleting this directory breaks every future CAS write
        /// (put_deferred cannot create its temp file) while reads of
        /// already-flushed objects still work.
        store_root: PathBuf,
        dir: PathBuf,
    }

    impl TestVat {
        fn new() -> Self {
            Self::with_options(None, 0, Vec::new())
        }

        /// Variant with an injected relay handle, a durable outbox sequence
        /// watermark and fabric-failure injection.
        fn with_options(
            relay: Option<Arc<RecordingRelay>>,
            outbox_seq_start: u64,
            fail_kinds: Vec<String>,
        ) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "sp-vat-test-{}-{}",
                std::process::id(),
                crate::ids::next_id()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let store_root = dir.join("store");
            let store = Arc::new(ContentStore::open(&store_root).unwrap());
            let log = Arc::new(EventLog::open(dir.join("events.jsonl")).unwrap());
            // ONE promise registry shared by the vat, the route and the
            // test: the route resolves replies/faults against it exactly
            // like the real fabric does.
            let promises = Promises::new();
            let route = Arc::new(RecordingRoute {
                promises: promises.clone(),
                delivered: StdMutex::new(Vec::new()),
                fail_kinds: StdMutex::new(fail_kinds),
            });
            let registry = Arc::new(TemplateRegistry::new());
            let mirror = Arc::new(AtomicU64::new(0));
            registry.register("test:mirror", Arc::new(MirrorFactory(Arc::clone(&mirror))));
            let relay = relay.unwrap_or_else(|| {
                Arc::new(RecordingRelay {
                    items: StdMutex::new(Vec::new()),
                })
            });
            let vat_relay: Option<Arc<dyn OutboxRelay>> =
                Some(Arc::clone(&relay) as Arc<dyn OutboxRelay>);
            let handle = spawn(VatDeps {
                host: "h".into(),
                name: "v".into(),
                store: Arc::clone(&store),
                log: Arc::clone(&log),
                metrics: Arc::new(Metrics::new()),
                fabric: Arc::clone(&route) as Arc<dyn Route>,
                registry,
                promises: Arc::new(promises.clone()),
                mailbox_capacity: 64,
                relay: vat_relay,
                outbox_seq_start,
                tx_oracle: None,
                dedup_seed: Vec::new(),
            });
            TestVat {
                handle,
                promises,
                route,
                store,
                log,
                mirror,
                relay,
                store_root,
                dir,
            }
        }

        /// Inject the `ctr` cell (persist_on_turn = true) with a SEND cap
        /// for the sink port used by `inc_and_bcast`.
        async fn inject(&self) {
            let mut caps = CapTable::default();
            caps.insert(Cap {
                target: Port::new("h", "v", "sink"),
                rights: Rights(Rights::SEND),
            });
            let cell: BoxedCell = Box::new(MirrorCell {
                n: 0,
                mirror: Arc::clone(&self.mirror),
            });
            let (tx, rx) = tokio::sync::oneshot::channel();
            self.handle
                .ctrl(VatCtrl::Inject {
                    name: "ctr".into(),
                    template: "test:mirror".into(),
                    cell,
                    caps,
                    policy: SleepPolicy {
                        after_idle_ms: None,
                        persist_on_turn: true,
                    },
                    restart: RestartPolicy::default(),
                    reply: tx,
                })
                .await
                .unwrap();
            rx.await.unwrap().unwrap();
        }

        /// Send one message to `ctr`; the vat resolves `pid` with the reply
        /// (or with a failure when the turn rolls back).
        async fn send(&self, kind: &str, pid: PromiseId) {
            let env = Envelope::new(Port::new("h", "v", "ctr"), kind, Vec::new())
                .with_from(Port::new("h", "", ""))
                .with_reply_to(pid);
            self.handle.send_env(env).await.unwrap();
        }
    }

    impl Drop for TestVat {
        fn drop(&mut self) {
            self.handle.abort();
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    /// The core durability regression: a persistence failure after a
    /// successful first turn must (a) fail the caller's promise, (b) deliver
    /// NO reply and NO outbox message, (c) roll the cell's memory state back
    /// to the first turn's value, and (d) leave turn.ok/turn.fail audit
    /// records consistent with what actually happened.
    #[tokio::test]
    async fn persist_failure_rolls_back_and_suppresses_delivery() {
        let tv = TestVat::new();
        tv.inject().await;

        // Turn 1: commits and replies.
        let pid1 = tv.promises.mint();
        tv.send("inc", pid1).await;
        let r1 = tv.promises.waiter(pid1).await.unwrap();
        assert_eq!(r1.unwrap(), 1u64.to_le_bytes().to_vec());
        assert_eq!(tv.mirror.load(Ordering::SeqCst), 1);

        // Inject failure: the store root disappears, so the next
        // put_deferred fails at File::create (ENOENT on <root>/tmp). The
        // event log and cell memory are unaffected.
        std::fs::remove_dir_all(&tv.store_root).unwrap();

        // Turn 2: the handler runs (mirror briefly 2), the commit fails,
        // the turn rolls back.
        let pid2 = tv.promises.mint();
        tv.send("inc_and_bcast", pid2).await;
        let r2 = tv.promises.waiter(pid2).await.unwrap();
        let reason = r2.unwrap_err();
        assert!(
            reason.contains("durable persistence failed"),
            "caller must see the durability failure, got: {reason}"
        );

        let delivered = tv.route.delivered();
        assert!(
            !delivered
                .iter()
                .any(|e| e.kind == Envelope::KIND_REPLY && e.id == pid2),
            "no reply may be delivered for a turn whose commit failed"
        );
        assert!(
            !delivered.iter().any(|e| e.kind == "sink-notify"),
            "the outbox must not be flushed for a turn whose commit failed"
        );
        assert!(
            delivered
                .iter()
                .any(|e| e.kind == Envelope::KIND_REPLY && e.id == pid1),
            "turn 1's reply was delivered while the store was healthy"
        );
        // No fault cascade: the caller is an external driver (empty cell),
        // so no fault envelope may be produced at all.
        assert!(
            !delivered.iter().any(|e| e.kind == Envelope::KIND_FAULT),
            "rollback must not fault an empty external caller"
        );

        // Memory state rolled back to the first turn's value.
        assert_eq!(
            tv.mirror.load(Ordering::SeqCst),
            1,
            "cell memory must be rolled back to the last committed value"
        );

        // Audit log matches reality: exactly one turn.ok (turn 1) and a
        // turn.fail carrying the durability reason for turn 2.
        let recs = tv.log.records().unwrap();
        let ok = recs
            .iter()
            .filter(|r| r.kind == "turn.ok")
            .filter(|r| r.attrs.iter().any(|(k, v)| k == "cell" && v == "ctr"))
            .count();
        assert_eq!(ok, 1, "exactly the committed turn may log turn.ok");
        assert!(recs.iter().any(|r| r.kind == "turn.fail"
            && r.attrs
                .iter()
                .any(|(k, v)| k == "reason" && v.contains("durable persistence failed"))));
    }

    /// Reply ordering = durability: with persist_on_turn = true, by the time
    /// the caller's reply future resolves the turn's snapshot is (a) fully
    /// fsynced — proven by a fresh store flush reporting ZERO pending files,
    /// which is only possible if the vat's commit already drained the
    /// deferred queue — and (b) present and hash-verified in the CAS.
    #[tokio::test]
    async fn reply_delivery_implies_flushed_verified_snapshot() {
        let tv = TestVat::new();
        tv.inject().await;

        let pid = tv.promises.mint();
        tv.send("inc", pid).await;
        let r = tv.promises.waiter(pid).await.unwrap();
        assert_eq!(r.unwrap(), 1u64.to_le_bytes().to_vec());

        // Delivery happened inside the same turn task, so by now the commit
        // must have flushed everything deferred in this store.
        assert_eq!(
            tv.store.flush().unwrap(),
            0,
            "the vat must flush deferred snapshot writes before delivering the reply"
        );

        // The committed snapshot hash is published, present, and verifies.
        let (tx, rx) = tokio::sync::oneshot::channel();
        tv.handle
            .ctrl(VatCtrl::Snapshot {
                name: "ctr".into(),
                reply: tx,
            })
            .await
            .unwrap();
        let h = rx.await.unwrap().unwrap();
        assert!(tv.store.has(&h), "snapshot must be in the store");
        let bytes = tv.store.get(&h).unwrap().unwrap();
        assert_eq!(content_hash(&bytes), h, "snapshot must hash-verify");
        assert_eq!(bytes, 1u64.to_le_bytes().to_vec());

        // The turn.ok audit record is part of the commit.
        let recs = tv.log.records().unwrap();
        assert!(
            recs.iter()
                .any(|r| r.kind == "turn.ok"
                    && r.attrs.iter().any(|(k, v)| k == "cell" && v == "ctr"))
        );
    }

    /// Evict is a durability claim: the returned hash's bytes must be
    /// fsynced and hash-verify, and an eviction that cannot reach durable
    /// storage must fail (keeping the cell live) instead of returning a
    /// hash.
    #[tokio::test]
    async fn evict_hash_is_flushed_and_verified_or_err() {
        let tv = TestVat::new();
        tv.inject().await;

        let pid = tv.promises.mint();
        tv.send("inc", pid).await;
        tv.promises.waiter(pid).await.unwrap().unwrap();

        let (tx, rx) = tokio::sync::oneshot::channel();
        tv.handle
            .ctrl(VatCtrl::Evict {
                name: "ctr".into(),
                reply: tx,
            })
            .await
            .unwrap();
        let h = rx.await.unwrap().unwrap();
        assert_eq!(
            tv.store.flush().unwrap(),
            0,
            "evict must flush deferred writes before returning the hash"
        );
        let bytes = tv.store.get(&h).unwrap().unwrap();
        assert_eq!(content_hash(&bytes), h);
        assert_eq!(bytes, 1u64.to_le_bytes().to_vec());

        // Status shows the stub (sleeping), and evicting again reports the
        // same hash without touching the store.
        let (stx, srx) = tokio::sync::oneshot::channel();
        tv.handle
            .ctrl(VatCtrl::Status { reply: stx })
            .await
            .unwrap();
        assert!(srx.await.unwrap().sleeping.contains(&"ctr".to_string()));

        // Unknown cell: NotFound, never a fabricated hash.
        let (gtx, grx) = tokio::sync::oneshot::channel();
        tv.handle
            .ctrl(VatCtrl::Evict {
                name: "ghost".into(),
                reply: gtx,
            })
            .await
            .unwrap();
        assert!(matches!(grx.await.unwrap(), Err(CellError::NotFound(_))));
    }

    /// With a broken store, evict must NOT return a hash it could not
    /// flush — the cell stays live in memory instead.
    #[tokio::test]
    async fn evict_with_broken_store_errors_and_keeps_cell_live() {
        let tv = TestVat::new();
        tv.inject().await;

        let pid = tv.promises.mint();
        tv.send("inc", pid).await;
        tv.promises.waiter(pid).await.unwrap().unwrap();

        std::fs::remove_dir_all(&tv.store_root).unwrap();

        let (tx, rx) = tokio::sync::oneshot::channel();
        tv.handle
            .ctrl(VatCtrl::Evict {
                name: "ctr".into(),
                reply: tx,
            })
            .await
            .unwrap();
        assert!(
            rx.await.unwrap().is_err(),
            "evict must not return a hash whose bytes it could not flush"
        );

        let (stx, srx) = tokio::sync::oneshot::channel();
        tv.handle
            .ctrl(VatCtrl::Status { reply: stx })
            .await
            .unwrap();
        let st = srx.await.unwrap();
        assert!(
            st.active.contains(&"ctr".to_string()),
            "a failed eviction must keep the cell live"
        );
        assert!(!st.sleeping.contains(&"ctr".to_string()));
    }

    /// Snapshot ctrl: the hash it returns is durable and hash-verifies.
    #[tokio::test]
    async fn snapshot_ctrl_hash_is_flushed_and_verified() {
        let tv = TestVat::new();
        tv.inject().await;

        let pid = tv.promises.mint();
        tv.send("inc", pid).await;
        tv.promises.waiter(pid).await.unwrap().unwrap();

        let (tx, rx) = tokio::sync::oneshot::channel();
        tv.handle
            .ctrl(VatCtrl::Snapshot {
                name: "ctr".into(),
                reply: tx,
            })
            .await
            .unwrap();
        let h = rx.await.unwrap().unwrap();
        assert_eq!(
            tv.store.flush().unwrap(),
            0,
            "snapshot must flush deferred writes before returning the hash"
        );
        let bytes = tv.store.get(&h).unwrap().unwrap();
        assert_eq!(content_hash(&bytes), h);
        assert_eq!(bytes, 1u64.to_le_bytes().to_vec());
    }

    /// Transactional outbox: a committed turn's delivery set (reply +
    /// sends) is durable — pinned by the `turn.ok` record — and anything
    /// the fabric rejects is handed to the relay, while accepted items get
    /// delivery marks. The turn itself still commits: a delivery failure
    /// is a delivery problem, not a turn failure.
    #[tokio::test]
    async fn committed_outbox_is_durable_and_failed_delivery_goes_to_relay() {
        let tv = TestVat::with_options(
            Some(Arc::new(RecordingRelay {
                items: StdMutex::new(Vec::new()),
            })),
            0,
            vec!["sink-notify".to_string()],
        );
        tv.inject().await;

        let pid = tv.promises.mint();
        tv.send("inc_and_bcast", pid).await;
        let r = tv.promises.waiter(pid).await.unwrap();
        assert_eq!(r.unwrap(), 1u64.to_le_bytes().to_vec());

        // The reply delivery resolves the waiter inside the turn task;
        // give the rest of the publish loop (send failure → relay, mark
        // append) a moment to finish before asserting on its side effects.
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Exactly one relayed item: the sink-notify envelope, stamped.
        let items = tv.relay.items();
        assert_eq!(items.len(), 1, "the rejected send must reach the relay");
        let item = &items[0];
        assert_eq!(item.vat, "v");
        assert_eq!(item.oseq, 1);
        assert_eq!(item.idx, 1); // 0 = reply, 1 = send
        assert_eq!(item.envelope.kind, "sink-notify");
        assert_eq!(item.envelope.payload, b"boom".to_vec());

        // The delivery set is durable and pinned by the turn.ok record.
        let recs = tv.log.records().unwrap();
        let rec = recs.iter().rev().find(|r| r.kind == "turn.ok").unwrap();
        let attr = |k: &str| {
            rec.attrs
                .iter()
                .find(|(a, _)| a == k)
                .map(|(_, v)| v.clone())
                .unwrap()
        };
        assert_eq!(attr("vat"), "v");
        assert_eq!(attr("oseq"), "1");
        assert_eq!(attr("n"), "2");
        let hash = attr("outbox");
        let bytes = tv.store.get(&hash).unwrap().unwrap();
        assert_eq!(content_hash(&bytes), hash, "outbox object must hash-verify");
        let envelopes: Vec<Envelope> = bincode::deserialize(&bytes).unwrap();
        assert_eq!(envelopes.len(), 2);
        assert_eq!(envelopes[0].kind, Envelope::KIND_REPLY);
        assert_eq!(envelopes[0].id, pid);
        assert_eq!(envelopes[1].kind, "sink-notify");
        assert_eq!(
            envelopes[1].from.as_ref().unwrap().cell,
            "ctr",
            "the vat stamps the sender on committed sends"
        );

        // The accepted delivery (the reply) got its mark.
        assert!(
            recs.iter().any(|r| r.kind == "outbox.del"
                && r.attrs.iter().any(|(k, v)| k == "oseq" && v == "1")
                && r.attrs.iter().any(|(k, v)| k == "idx" && v == "0")),
            "delivered items must be marked in the audit log"
        );

        // Memory committed: the send failure is a delivery problem, not a
        // turn failure.
        assert_eq!(tv.mirror.load(Ordering::SeqCst), 1);
    }

    /// The relay's boot scan reports each vat's durable outbox sequence
    /// watermark; a vat resumed from it never reuses an `oseq` after a
    /// restart, keeping `(vat, oseq)` a stable recovery key.
    #[tokio::test]
    async fn outbox_oseq_resumes_from_injected_watermark() {
        let tv = TestVat::with_options(None, 7, Vec::new());
        tv.inject().await;

        let pid = tv.promises.mint();
        tv.send("inc_and_bcast", pid).await;
        let r = tv.promises.waiter(pid).await.unwrap();
        assert_eq!(r.unwrap(), 1u64.to_le_bytes().to_vec());

        let recs = tv.log.records().unwrap();
        let rec = recs.iter().rev().find(|r| r.kind == "turn.ok").unwrap();
        let oseq = rec
            .attrs
            .iter()
            .find(|(k, _)| k == "oseq")
            .map(|(_, v)| v.clone())
            .unwrap();
        assert_eq!(oseq, "8", "the watermark must be respected, not reset");
    }
}
