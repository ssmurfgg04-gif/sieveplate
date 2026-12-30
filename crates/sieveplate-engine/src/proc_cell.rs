//! Process-cell backing: cells that live in jailed child processes.
//!
//! Flow of an envelope to a process cell `core/worker`:
//!
//! ```text
//! caller → fabric.deliver(env)            (env.to = host/core/worker)
//!        → proxies["core/worker"]         (per-cell mailbox)
//!        → pump task: respawn if dead     (true scale-to-zero: the OS
//!          → JailProc.stdin_tx            process is GONE when evicted)
//!            → worker __worker process    (seccomp + Landlock sandbox)
//! ```
//!
//! Emitted envelopes flow back through the pump, are **re-checked against
//! the parent's CapTable** (the worker's copy is advisory), then handed to
//! the fabric. State persists in the CAS: every committed turn ships its
//! new state (`Persist`), or of a large one what changed, so eviction loses
//! nothing.
//!
//! A committed send ([`sieveplate_core::relay`]) to a process cell is
//! settled when the worker is through with it: the worker answers in order,
//! so the pump puts a ping on either side of the message, and what comes
//! back between the two pongs is that turn's. A worker that dies in
//! between gets the message again.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use sieveplate_core::{
    Cap, CapTable, CellError, Envelope, OutboxRelay, Port, PromiseId, Promises, Rights, Route,
    Unsettled,
};
use sieveplate_jail::proto::{unpack, ParentToWorker, Shipped, MAX_FRAME};
use sieveplate_jail::{
    parent::{init_worker, spawn_process_only, spawn_worker},
    proto::WorkerToParent,
    JailPool, JailProc, SandboxPolicy,
};
use sieveplate_store::{bytepatch, read_state, ContentStore, Hash, StoreError, StoredState};
use tokio::sync::{mpsc, oneshot};

use crate::host::ChangesAllowed;
use crate::relay::RelayService;

/// Waiters for outstanding SnapshotReq calls.
type SnapshotWaiters = HashMap<u64, oneshot::Sender<Result<Hash, String>>>;
type PooledWorkerMap = HashMap<String, VecDeque<(JailProc, mpsc::Receiver<WorkerToParent>)>>;

/// Parent-side authorization for envelopes emitted by a jailed worker.
/// The worker is the untrusted side: its self-port stamp is verified AND
/// the parent CapTable is consulted on every non-reply envelope — a
/// correctly-stamped but unauthorized send is denied, as is any
/// forged/missing stamp on any envelope (replies included).
fn envelope_authorized(caps: &CapTable, self_port: &Port, env: &Envelope) -> bool {
    if env.kind == Envelope::KIND_REPLY {
        // Worker-runtime replies (explicit or auto) carry from=None by
        // construction and route by promise id; a foreign stamp is forged.
        return env.from.is_none() || env.from.as_ref() == Some(self_port);
    }
    if env.from.as_ref() != Some(self_port) {
        return false;
    }
    // Runtime-reserved kinds (2PC verbs, replica puts, pings, faults) are
    // never a cell's to emit (security audit SA-02).
    if Envelope::is_reserved_kind(&env.kind) {
        return false;
    }
    let bit = if env.reply_to.is_some() {
        Rights::CALL
    } else {
        Rights::SEND
    };
    caps.grants(&env.to, bit)
}

fn continuation_authorized(caps: &CapTable, cont: &sieveplate_core::Continuation) -> bool {
    if Envelope::is_reserved_kind(&cont.kind) {
        return false;
    }
    let bit = if cont.next.is_some() {
        Rights::CALL
    } else {
        Rights::SEND
    };
    caps.grants(&cont.to, bit)
}

/// Marks the pings that frame a message, so that they are never taken for
/// (or answer) a wake probe's promise.
const FRAME: u64 = 1 << 63;

/// A message a worker is busy with whose turn has to be told from the next:
/// a committed send, or any message to a cell that may send itself.
struct Framed {
    env: Envelope,
    begin: u64,
    end: u64,
    /// The worker has started on it.
    begun: bool,
    /// Its state change is durable, under its key.
    saved: bool,
    /// What the turn sends, and its reply if there is any: they leave once
    /// they are committed together with the state.
    sends: Vec<Envelope>,
    reply: Option<Envelope>,
}

/// The framed messages one worker process has been given, oldest first;
/// `None` once the worker is gone and they have been handed back.
type InWorker = Arc<Mutex<Option<VecDeque<Framed>>>>;

/// Most promises of one worker that are kept track of.
const WORKER_PROMISES: usize = 4096;

/// What one worker calls its promises, and what they are on this host. The
/// worker makes up its own ids; the host never uses them as they are, or a
/// hostile one could settle, fail or listen to a promise of somebody else.
#[derive(Default)]
struct WorkerPromises {
    ours: HashMap<PromiseId, PromiseId>,
    /// The other way round.
    theirs: HashMap<PromiseId, PromiseId>,
    order: VecDeque<PromiseId>,
    /// Piped onto in the turn under way, whose calls only follow when it
    /// succeeds.
    uncalled: Vec<PromiseId>,
}

impl WorkerPromises {
    /// The host's promise for the worker's `id`, made when it is new.
    fn here(&mut self, id: PromiseId, promises: &Promises) -> PromiseId {
        if let Some(pid) = self.ours.get(&id) {
            return *pid;
        }
        if self.order.len() >= WORKER_PROMISES {
            if let Some(pid) = self.order.pop_front().and_then(|o| self.ours.remove(&o)) {
                self.theirs.remove(&pid);
                promises.cancel(pid);
            }
        }
        let pid = promises.mint();
        self.ours.insert(id, pid);
        self.theirs.insert(pid, id);
        self.order.push_back(id);
        pid
    }

    /// `ctx.call`: the promise its answer settles.
    fn call(&mut self, id: PromiseId, promises: &Promises) -> PromiseId {
        self.uncalled.retain(|u| *u != id);
        self.here(id, promises)
    }

    /// `ctx.pipe` onto `on`. A worker says so before the call itself, which
    /// waits for the end of the turn.
    fn pipe(&mut self, on: PromiseId, promises: &Promises) -> PromiseId {
        if !self.ours.contains_key(&on) {
            self.uncalled.push(on);
        }
        self.here(on, promises)
    }

    /// The turn failed: the calls it piped onto are never made.
    fn turn_failed(&mut self, promises: &Promises) {
        for id in std::mem::take(&mut self.uncalled) {
            if let Some(pid) = self.ours.get(&id) {
                promises.resolve_fail(*pid, "the turn that made this call failed".into());
            }
        }
    }
}

/// The state a worker's next change is told from.
#[derive(Default)]
struct Saved {
    /// Where it is stored and named by the log; `None` = not (yet).
    at: Option<StoredState>,
    /// The state itself, when it is not (all) in the store: a save failed,
    /// and the worker went on.
    ahead: Option<Vec<u8>>,
}

impl Saved {
    fn read(&self, store: &ContentStore) -> Result<Vec<u8>, StoreError> {
        let none = |what: &str| StoreError::Integrity {
            expected: "the state this change was made to".into(),
            found: what.into(),
        };
        match (&self.ahead, &self.at) {
            (Some(b), _) => Ok(b.clone()),
            (None, Some(at)) => {
                read_state(store, at.hash())?.ok_or_else(|| none("nothing in the store"))
            }
            (None, None) => Err(none("no state")),
        }
    }

    /// The whole state that a worker shipped.
    fn whole(&self, store: &ContentStore, shipped: &Shipped) -> Result<Vec<u8>, StoreError> {
        match shipped {
            Shipped::State(s) => Ok(s.clone()),
            // The worker is not trusted: no longer than a whole one can be.
            Shipped::Change(p) if bytepatch::new_len(p).is_some_and(|n| n > MAX_FRAME as usize) => {
                Err(StoreError::Io(std::io::Error::other("state too large")))
            }
            Shipped::Change(p) => bytepatch::apply(&self.read(store)?, p),
        }
    }

    /// Store what a worker shipped (durable with the next `flush()`), as a
    /// change where that is `allowed` and pays.
    fn put(
        &self,
        store: &ContentStore,
        shipped: &Shipped,
        allowed: impl FnOnce() -> bool,
    ) -> Result<StoredState, StoreError> {
        if let (Shipped::Change(p), Some(at), None) = (shipped, &self.at, &self.ahead) {
            if bytepatch::new_len(p).is_some_and(|n| n <= MAX_FRAME as usize) && allowed() {
                if let Some(next) = at.put_change(store, p)? {
                    return Ok(next);
                }
            }
        }
        match shipped {
            Shipped::State(s) => StoredState::put_whole(store, s),
            Shipped::Change(_) => StoredState::put_whole(store, &self.whole(store, shipped)?),
        }
    }
}

/// Everything known about one process-backed cell.
pub struct ProcCell {
    pub name: String,
    pub vat: String,
    pub template: String,
    pub caps: CapTable,
    pub sandbox: SandboxPolicy,
    pub store: Arc<ContentStore>,
    pub state_hash: Mutex<Option<Hash>>,
    /// Held while a state is saved, so that a worker that is gone cannot
    /// save over the one that took its place.
    saved: Mutex<Saved>,
    proc: Mutex<Option<JailProc>>,
    snapshot_waiters: Mutex<SnapshotWaiters>,
    req_counter: AtomicU64,
    /// SA-11: promise ids this cell OWES a reply for (the `reply_to` of
    /// every envelope forwarded to the worker and not yet answered). A
    /// worker `__reply` for any other id is forged and dropped; each owed
    /// id can be answered exactly once.
    owed: Mutex<std::collections::HashSet<u64>>,
    /// Of the worker now running.
    in_worker: Mutex<InWorker>,
    /// It may send: its sends are committed with the state they come from.
    may_send: bool,
    /// Its answers wait until the state they come from is on disk.
    durable: bool,
    /// Of the worker now running.
    promises: Mutex<WorkerPromises>,
}

impl ProcCell {
    fn owe(&self, pid: u64) {
        self.owed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(pid);
    }

    /// Consume an owed reply id; `false` = not owed (forged or duplicate).
    fn settle_owed(&self, pid: u64) -> bool {
        self.owed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&pid)
    }

    fn full_name(&self) -> String {
        format!("{}/{}", self.vat, self.name)
    }

    fn stdin_sender(&self) -> Result<mpsc::Sender<ParentToWorker>, CellError> {
        let guard = self.proc.lock().unwrap_or_else(|p| p.into_inner());
        match guard.as_ref() {
            Some(p) if !p.is_dead() => Ok(p.stdin_tx.clone()),
            _ => Err(CellError::Other("worker not running".into())),
        }
    }

    /// The state a new worker starts from: the last one saved. From here on
    /// nothing that the worker before it still has under way is saved.
    fn take_over(&self) -> Result<Option<Vec<u8>>, String> {
        let mut saved = lock(&self.saved);
        *lock(&self.in_worker) = InWorker::default();
        let before = std::mem::take(&mut *saved);
        let Some(h) = lock(&self.state_hash).clone() else {
            return Ok(None);
        };
        let state = read_state(&self.store, &h)
            .and_then(|s| Ok(s.zip(StoredState::find(&self.store, &h)?)))
            .map_err(|e| format!("saved state {h}: {e}"))?;
        let (state, at) = state.ok_or_else(|| format!("saved state {h} is not in the store"))?;
        if before.at.is_some_and(|b| b == at) {
            saved.at = Some(at);
        } else {
            saved.ahead = Some(state.clone());
        }
        Ok(Some(state))
    }

    /// Wait until what the last worker wrote before it ended is dealt with.
    async fn worker_done(&self) {
        let last = Arc::clone(&lock(&self.in_worker));
        for _ in 0..2_000 {
            if lock(&last).is_none() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    fn is_running(&self) -> bool {
        self.proc
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|p| !p.is_dead())
            .unwrap_or(false)
    }
}

/// Shared, closable handle to the event log for pump tasks. After
/// `close()` returns, no pump holds (or will take) a strong log reference,
/// so the log flock is released when the host drops it.
pub struct LogGate {
    log: std::sync::Weak<sieveplate_store::EventLog>,
    closed: AtomicBool,
    inflight: std::sync::atomic::AtomicUsize,
}

impl LogGate {
    fn with<F: FnOnce(&sieveplate_store::EventLog)>(&self, f: F) {
        use std::sync::atomic::Ordering::SeqCst;
        self.inflight.fetch_add(1, SeqCst);
        if !self.closed.load(SeqCst) {
            if let Some(l) = self.log.upgrade() {
                f(&l);
            }
        }
        self.inflight.fetch_sub(1, SeqCst);
    }

    async fn close(&self) {
        use std::sync::atomic::Ordering::SeqCst;
        self.closed.store(true, SeqCst);
        let t0 = std::time::Instant::now();
        while self.inflight.load(SeqCst) > 0 && t0.elapsed() < std::time::Duration::from_secs(5) {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }
}

/// Manager for all process cells of a host.
pub struct ProcCellManager {
    pub store: Arc<ContentStore>,
    /// Where state-pointer records (`cell.pstate`) go, for restart recovery.
    log: std::sync::OnceLock<Arc<LogGate>>,
    /// Told when a saved message is done with here.
    relay: std::sync::OnceLock<std::sync::Weak<RelayService>>,
    /// States may be stored as what changed.
    changes: std::sync::OnceLock<Arc<ChangesAllowed>>,
    pub exe: PathBuf,
    cells: Mutex<HashMap<String, Arc<ProcCell>>>,
    /// Set by the first process cell ever registered: until then every
    /// "is this a process cell?" check (each destroy of a thread cell)
    /// answers without the lock or a key string.
    any: std::sync::atomic::AtomicBool,
    /// Warm workers that have exec'd + sandboxed but not yet received
    /// Init, keyed by serialized SandboxPolicy. Checkout skips the
    /// exec+sandbox segment of spawn latency; the worker is still
    /// single-use (discarded after its cell dies, never reused).
    pool: Mutex<PooledWorkerMap>,
    /// Optional external pre-warmed JailPool.
    jail_pool: Option<JailPool>,
    refilling: AtomicBool,
    /// Set at host shutdown: no new warm workers are forked after it.
    closed: AtomicBool,
}

impl ProcCellManager {
    pub fn new(store: Arc<ContentStore>, exe: PathBuf) -> Self {
        ProcCellManager {
            store,
            log: std::sync::OnceLock::new(),
            relay: std::sync::OnceLock::new(),
            changes: std::sync::OnceLock::new(),
            exe,
            cells: Mutex::new(HashMap::new()),
            any: std::sync::atomic::AtomicBool::new(false),
            pool: Mutex::new(HashMap::new()),
            jail_pool: None,
            refilling: AtomicBool::new(false),
            closed: AtomicBool::new(false),
        }
    }

    /// Attach a pre-warmed [`JailPool`] to this manager.
    pub fn with_pool(mut self, pool: JailPool) -> Self {
        self.jail_pool = Some(pool);
        self
    }

    /// Pre-warm the attached [`JailPool`], if any.
    pub async fn prewarm_pool(&self) -> Result<(), CellError> {
        if let Some(pool) = &self.jail_pool {
            pool.prewarm().await?;
        }
        Ok(())
    }

    /// Attach the event log (once, at host start).
    pub fn set_log(&self, log: Arc<sieveplate_store::EventLog>) {
        let _ = self.log.set(Arc::new(LogGate {
            log: Arc::downgrade(&log),
            closed: AtomicBool::new(false),
            inflight: std::sync::atomic::AtomicUsize::new(0),
        }));
    }

    /// Attach the outbox relay (once, at host start).
    pub(crate) fn set_relay(&self, relay: &Arc<RelayService>) {
        let _ = self.relay.set(Arc::downgrade(relay));
    }

    /// Allow states to be stored as what changed (once, at host start).
    pub(crate) fn set_changes(&self, allowed: Arc<ChangesAllowed>) {
        let _ = self.changes.set(allowed);
    }

    /// Talk to the relay about a committed send. Goes through the log gate:
    /// the relay holds the event log, which must be free after shutdown.
    /// `None` = not a committed send, or shutting down (the next start
    /// delivers it again).
    fn relay<R>(&self, env: &Envelope, f: impl FnOnce(&RelayService) -> R) -> Option<R> {
        env.dedup.as_ref()?;
        let relay = self.relay.get()?;
        let mut out = None;
        self.log
            .get()?
            .with(|_| out = relay.upgrade().map(|r| f(&r)));
        out
    }

    /// The worker ended (or never started) before it was through with `env`.
    fn worker_lost(&self, env: &Envelope) {
        self.relay(env, |r| {
            if !r.try_again(env, Unsettled::CellDied) {
                r.settle_out_of_vat(env);
            }
        });
    }

    /// Host shutdown: stop all pump access to the event log (waiting for
    /// in-flight appends), stop forking warm workers, and kill the pooled
    /// ones so no worker process outlives the host.
    pub async fn close_log(&self) {
        if let Some(g) = self.log.get() {
            g.close().await;
        }
        self.closed.store(true, Ordering::SeqCst);
        let t0 = std::time::Instant::now();
        while self.refilling.load(Ordering::SeqCst)
            && t0.elapsed() < std::time::Duration::from_secs(5)
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let pooled: Vec<_> = self
            .pool
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .drain()
            .flat_map(|(_, q)| q)
            .collect();
        for (proc_, _) in pooled {
            proc_.kill();
        }
    }

    /// Commit the turn the worker is at: its new state (`None`: unchanged)
    /// and what it sends become durable together, then the sends and the
    /// reply leave. `false`: it could not be made durable, and nothing of
    /// it has left.
    async fn commit_turn(
        &self,
        cell: &ProcCell,
        in_worker: &InWorker,
        state: Option<Shipped>,
        fabric: &sieveplate_fabric::Fabric,
    ) -> bool {
        let (key, sends, reply) = {
            let mut q = lock(in_worker);
            match q.as_mut().and_then(|q| q.front_mut()).filter(|f| f.begun) {
                Some(f) => (
                    f.env.dedup.clone(),
                    std::mem::take(&mut f.sends),
                    f.reply.take(),
                ),
                None => (None, Vec::new(), None),
            }
        };
        let matters = key.is_some() || !sends.is_empty() || (cell.durable && reply.is_some());
        let relay = self.relay.get().and_then(std::sync::Weak::upgrade);
        let staged = match &relay {
            Some(r) if !sends.is_empty() => r.stage(sends).map(Some),
            // (Nothing is held back without a relay.)
            _ => Ok(None),
        };
        // Commit-pointer discipline: state_hash advances only after the
        // bytes are fsynced, so a respawn always restores the last DURABLE
        // state. Failures keep the previous hash and are surfaced, never
        // swallowed.
        let mut saved = false;
        let mut undo = false;
        let mut release = None;
        {
            let mut last = lock(&cell.saved);
            if !Arc::ptr_eq(&lock(&cell.in_worker), in_worker) {
                // Another worker has started from an older state than this.
                return false;
            }
            let stored = staged.and_then(|staged| {
                let allowed = || self.changes.get().is_some_and(|c| c.yes());
                let at = state
                    .as_ref()
                    .map(|s| last.put(&self.store, s, allowed))
                    .transpose()?;
                self.store.flush()?;
                Ok((at, staged))
            });
            match stored {
                Ok((at, staged)) => {
                    let attrs = staged.as_ref().map_or(&[][..], |s| &s.attrs);
                    saved = Self::log_state(
                        &self.log.get().cloned(),
                        cell,
                        at.as_ref().map(|a| a.hash().as_str()),
                        key.as_deref(),
                        attrs,
                    );
                    if let (Some(at), Some(state)) = (at, &state) {
                        if saved {
                            *lock(&cell.state_hash) = Some(at.hash().clone());
                            *last = Saved {
                                at: Some(at),
                                ahead: None,
                            };
                        } else if !matters {
                            // No record names it, so gc may take it: the
                            // next one is not built on it.
                            match last.whole(&self.store, state) {
                                Ok(whole) => last.ahead = Some(whole),
                                Err(_) => undo = true,
                            }
                            *lock(&cell.state_hash) = Some(at.hash().clone());
                        }
                    }
                    if saved {
                        if let Some(f) = lock(in_worker).as_mut().and_then(|q| q.front_mut()) {
                            f.saved = true;
                        }
                        release = relay.as_ref().zip(staged);
                    }
                }
                Err(e) => {
                    if let (Some(state), false) = (&state, matters) {
                        match last.whole(&self.store, state) {
                            Ok(whole) => last.ahead = Some(whole),
                            Err(_) => undo = true,
                        }
                    }
                    tracing::warn!(
                        cell = %cell.full_name(),
                        error = %e,
                        "process-cell persistence failed; keeping last durable state"
                    );
                }
            }
        }
        if let Some((r, staged)) = release {
            r.release(staged).await;
        }
        let ok = saved || !matters;
        if let Some(rep) = reply {
            let rep = if ok {
                rep
            } else {
                failure_reply(rep.id, "turn not committed (durable persist failed)")
            };
            let _ = fabric.deliver(rep).await;
        }
        ok && !undo
    }

    /// Durably record what a turn of `cell` committed: its state (`None`:
    /// unchanged), the message `key` it applied (if that was a committed
    /// send) and what `more` says.
    fn log_state(
        log: &Option<Arc<LogGate>>,
        cell: &ProcCell,
        hash: Option<&str>,
        key: Option<&str>,
        more: &[(String, String)],
    ) -> bool {
        let mut logged = false;
        if let Some(g) = log {
            g.with(|l| {
                let mut attrs = vec![
                    ("vat".into(), cell.vat.clone()),
                    ("cell".into(), cell.name.clone()),
                ];
                if let Some(h) = hash {
                    attrs.push(("snap".into(), h.to_string()));
                }
                if let Some(k) = key {
                    attrs.push(("dk".into(), k.to_string()));
                }
                attrs.extend(more.iter().cloned());
                logged = l
                    .append("cell.pstate", attrs)
                    .and_then(|_| l.flush())
                    .is_ok();
            });
        }
        logged
    }

    pub fn get(&self, vat: &str, name: &str) -> Option<Arc<ProcCell>> {
        if !self.any.load(std::sync::atomic::Ordering::Acquire) {
            return None;
        }
        self.cells
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&format!("{vat}/{name}"))
            .cloned()
    }

    pub fn is_proc_cell(&self, vat: &str, name: &str) -> bool {
        self.get(vat, name).is_some()
    }

    /// (vat, cell, running) for every process cell.
    pub fn list(&self) -> Vec<(String, String, bool)> {
        self.cells
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .map(|c| (c.vat.clone(), c.name.clone(), c.is_running()))
            .collect()
    }

    /// Warm-pool target per sandbox policy.
    const POOL_TARGET: usize = 4;

    fn pool_key(policy: &SandboxPolicy) -> String {
        serde_json::to_string(policy).unwrap_or_default()
    }

    /// Spawn (or check out a warm worker and Init it) for one cell.
    /// Pooled workers have already exec'd and applied the sandbox;
    /// checkout only waits for the Init/Ready handshake. A pooled
    /// worker that fails Init falls back to a fresh spawn.
    pub(crate) async fn spawn_for_cell(
        self: &Arc<Self>,
        template: &str,
        restore_state: Option<Vec<u8>>,
        caps: Vec<Cap>,
        policy: &SandboxPolicy,
    ) -> Result<(JailProc, mpsc::Receiver<WorkerToParent>), CellError> {
        if let Some(pool) = &self.jail_pool {
            if let Ok((jp, rx)) = pool.acquire().await {
                if let Ok(pair) =
                    init_worker(jp, rx, template, restore_state.clone(), caps.clone()).await
                {
                    return Ok(pair);
                }
            }
        }
        let key = Self::pool_key(policy);
        let pooled = {
            let mut g = self.pool.lock().unwrap_or_else(|p| p.into_inner());
            g.get_mut(&key).and_then(|q| q.pop_front())
        };
        if let Some((jp, rx)) = pooled {
            if let Ok(pair) =
                init_worker(jp, rx, template, restore_state.clone(), caps.clone()).await
            {
                self.kick_refill(key, policy.clone());
                return Ok(pair);
            }
        }
        let pair = spawn_worker(&self.exe, template, restore_state, caps, policy).await;
        if pair.is_ok() {
            self.kick_refill(key, policy.clone());
        }
        pair
    }

    fn kick_refill(self: &Arc<Self>, key: String, policy: SandboxPolicy) {
        if self.closed.load(Ordering::SeqCst) || self.refilling.swap(true, Ordering::SeqCst) {
            return;
        }
        let mgr = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                let need = {
                    let g = mgr.pool.lock().unwrap_or_else(|p| p.into_inner());
                    Self::POOL_TARGET.saturating_sub(g.get(&key).map(|q| q.len()).unwrap_or(0))
                };
                if need == 0 || mgr.closed.load(Ordering::SeqCst) {
                    break;
                }
                match spawn_process_only(&mgr.exe, &policy).await {
                    Ok(pair) => {
                        mgr.pool
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .entry(key.clone())
                            .or_default()
                            .push_back(pair);
                    }
                    Err(_) => break,
                }
            }
            mgr.refilling.store(false, Ordering::SeqCst);
        });
    }

    /// Instantiate a process cell: spawn the worker, wire the fabric proxy,
    /// start the pumps.
    #[allow(clippy::too_many_arguments)]
    pub async fn create(
        self: &Arc<Self>,
        fabric: &sieveplate_fabric::Fabric,
        name: String,
        vat: String,
        template: String,
        caps: Vec<Cap>,
        sandbox: SandboxPolicy,
        restore_state: Option<(Vec<u8>, Option<Hash>)>,
    ) -> Result<Arc<ProcCell>, CellError> {
        self.create_as(
            fabric,
            name,
            vat,
            template,
            caps,
            sandbox,
            restore_state,
            false,
        )
        .await
    }

    /// [`ProcCellManager::create`]; the answers of a `durable` cell leave
    /// once the state they come from is on disk (needs the host's log).
    #[allow(clippy::too_many_lines)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn create_as(
        self: &Arc<Self>,
        fabric: &sieveplate_fabric::Fabric,
        name: String,
        vat: String,
        template: String,
        caps: Vec<Cap>,
        sandbox: SandboxPolicy,
        restore_state: Option<(Vec<u8>, Option<Hash>)>,
        durable: bool,
    ) -> Result<Arc<ProcCell>, CellError> {
        let cell = Arc::new(ProcCell {
            name: name.clone(),
            vat: vat.clone(),
            template: template.clone(),
            caps: CapTable::from_caps(caps.clone()),
            sandbox,
            store: Arc::clone(&self.store),
            state_hash: Mutex::new(restore_state.as_ref().and_then(|(_, h)| h.clone())),
            saved: Mutex::new(match &restore_state {
                Some((state, h)) => {
                    let at = h.as_ref().map(|h| StoredState::find(&self.store, h));
                    let at = at.transpose()?.flatten();
                    Saved {
                        ahead: at.is_none().then(|| state.clone()),
                        at,
                    }
                }
                None => Saved::default(),
            }),
            proc: Mutex::new(None),
            snapshot_waiters: Mutex::new(HashMap::new()),
            req_counter: AtomicU64::new(1),
            owed: Mutex::new(Default::default()),
            in_worker: Mutex::default(),
            may_send: self.relay.get().is_some() && caps.iter().any(|c| c.rights.has(Rights::SEND)),
            durable,
            promises: Mutex::default(),
        });

        // Spawn the jailed worker (pooled when warm; Init handshake inside).
        let (jproc, out_rx) = self
            .spawn_for_cell(
                &template,
                restore_state.map(|(s, _)| s),
                caps,
                &cell.sandbox,
            )
            .await?;
        *cell.proc.lock().unwrap_or_else(|p| p.into_inner()) = Some(jproc);

        // Inbound pump: fabric proxy mailbox → worker stdin (with respawn).
        let (in_tx, mut in_rx) = mpsc::channel::<Envelope>(256);
        fabric.attach_proxy(&vat, &name, in_tx);
        let cell2 = Arc::clone(&cell);
        let fabric2 = fabric.clone();
        let manager = Arc::clone(self);
        tokio::spawn(async move {
            while let Some(mut env) = in_rx.recv().await {
                if env.kind == Envelope::KIND_REPLY {
                    // (Settled on this host already.)
                    if let Some(id) = lock(&cell2.promises).theirs.get(&env.id).copied() {
                        env.id = id;
                    }
                }
                if manager.relay(&env, |r| r.is_repeat(&env)) == Some(true) {
                    continue;
                }
                // Scale-to-zero wake path: if the worker is dead (evicted
                // or crashed), respawn it with the persisted state first.
                let needs_spawn = !cell2.is_running();
                if needs_spawn {
                    cell2.worker_done().await;
                    let started = match cell2.take_over() {
                        Ok(restore) => {
                            let caps = cell2.caps.list().into_iter().map(|(_, c)| c).collect();
                            manager
                                .spawn_for_cell(&cell2.template, restore, caps, &cell2.sandbox)
                                .await
                        }
                        // (Never from an empty state instead.)
                        Err(why) => Err(CellError::Store(why)),
                    };
                    match started {
                        Ok((jp, out_rx2)) => {
                            *cell2.proc.lock().unwrap_or_else(|p| p.into_inner()) = Some(jp);
                            manager.start_out_pump(Arc::clone(&cell2), out_rx2, &fabric2);
                        }
                        Err(e) => {
                            tracing::warn!(
                                cell = %cell2.full_name(),
                                error = %e,
                                "respawn failed; failing in-flight call"
                            );
                            if let Some(pid) = env.reply_to {
                                let rep = fault_reply(&env, pid, &e.to_string());
                                let _ = fabric2.deliver(rep).await;
                            }
                            manager.worker_lost(&env);
                            continue;
                        }
                    }
                }
                let is_ping = env.kind == Envelope::KIND_PING;
                if let Some(pid) = env.reply_to {
                    cell2.owe(pid);
                }
                let framed = env.dedup.is_some()
                    || cell2.may_send
                    || (cell2.durable && env.reply_to.is_some());
                if framed && !is_ping {
                    if let Ok(tx) = cell2.stdin_sender() {
                        let n = FRAME | cell2.req_counter.fetch_add(2, Ordering::SeqCst);
                        let in_worker = Arc::clone(&lock(&cell2.in_worker));
                        let given = match &mut *lock(&in_worker) {
                            // Sent again while the worker is still at it.
                            Some(q)
                                if env.dedup.is_some()
                                    && q.iter().any(|f| f.env.dedup == env.dedup) =>
                            {
                                continue
                            }
                            Some(q) => {
                                q.push_back(Framed {
                                    env: env.clone(),
                                    begin: n,
                                    end: n + 1,
                                    begun: false,
                                    saved: false,
                                    sends: Vec::new(),
                                    reply: None,
                                });
                                true
                            }
                            None => false,
                        };
                        if !given {
                            manager.worker_lost(&env);
                            if let Some(pid) = env.reply_to {
                                let _ = fabric2
                                    .deliver(failure_reply(pid, "worker not running"))
                                    .await;
                            }
                            continue;
                        }
                        // A send that fails: the worker is gone, and its
                        // out pump hands the message back.
                        for m in [
                            ParentToWorker::Ping { pid: n },
                            ParentToWorker::Envelope(env),
                            ParentToWorker::Ping { pid: n + 1 },
                        ] {
                            if tx.send(m).await.is_err() {
                                break;
                            }
                        }
                    } else {
                        manager.worker_lost(&env);
                        if let Some(pid) = env.reply_to {
                            let _ = fabric2
                                .deliver(failure_reply(pid, "worker not running"))
                                .await;
                        }
                    }
                    continue;
                }
                let fwd = if is_ping {
                    ParentToWorker::Ping {
                        pid: env.reply_to.unwrap_or(0),
                    }
                } else {
                    ParentToWorker::Envelope(env)
                };
                match cell2.stdin_sender() {
                    Ok(tx) => {
                        if tx.send(fwd).await.is_err() {
                            tracing::warn!(cell = %cell2.full_name(), "worker stdin closed");
                        }
                    }
                    Err(e) => {
                        if let Some(pid) = fwd_pid(&fwd) {
                            let rep = failure_reply(pid, &e.to_string());
                            let _ = fabric2.deliver(rep).await;
                        }
                    }
                }
            }
        });

        // Outbound pump: worker stdout → capability check → fabric.
        self.start_out_pump(Arc::clone(&cell), out_rx, fabric);

        {
            let mut cells = self.cells.lock().unwrap_or_else(|p| p.into_inner());
            cells.insert(cell.full_name(), Arc::clone(&cell));
            self.any.store(true, std::sync::atomic::Ordering::Release);
        }
        Ok(cell)
    }

    /// Start the stdout pump for a freshly spawned worker.
    fn start_out_pump(
        self: &Arc<Self>,
        cell: Arc<ProcCell>,
        mut out_rx: mpsc::Receiver<WorkerToParent>,
        fabric: &sieveplate_fabric::Fabric,
    ) {
        let fabric = fabric.clone();
        let store = Arc::clone(&self.store);
        // Weak: the pump can outlive the host briefly, and must not keep the
        // event log (and its flock) alive past shutdown.
        let log = self.log.get().cloned();
        let self_port = Port::new(fabric.host(), cell.vat.clone(), cell.name.clone());
        // This worker's own list: a later worker starts an empty one.
        let in_worker: InWorker = Arc::new(Mutex::new(Some(VecDeque::new())));
        *lock(&cell.in_worker) = Arc::clone(&in_worker);
        *lock(&cell.promises) = WorkerPromises::default();
        let manager = Arc::clone(self);
        tokio::spawn(async move {
            while let Some(msg) = out_rx.recv().await {
                match msg {
                    WorkerToParent::Envelope(mut env) => {
                        if let Some(id) = env.reply_to {
                            let pid = lock(&cell.promises).call(id, fabric.promises());
                            env.reply_to = Some(pid);
                        }
                        // Parent-side authority boundary: validate the
                        // worker's self-port stamp AND re-check the parent
                        // CapTable on every non-reply envelope. The worker's
                        // own copy of both is advisory only — a jailed cell
                        // that forges frames on its stdout pipe gets neither
                        // a free pass for a wrong/missing stamp nor for an
                        // unauthorized target.
                        if !envelope_authorized(&cell.caps, &self_port, &env) {
                            tracing::warn!(
                                cell = %cell.full_name(),
                                to = %env.to.to_path(),
                                from = ?env.from,
                                "worker envelope denied by parent authorization"
                            );
                            if env.kind != Envelope::KIND_REPLY {
                                if let Some(pid) = env.reply_to {
                                    let rep = fault_reply(
                                        &env,
                                        pid,
                                        "denied by capability table (parent check)",
                                    );
                                    let _ = fabric.deliver(rep).await;
                                }
                            }
                            continue;
                        }
                        // SA-11: a reply must answer a call this cell
                        // actually received, exactly once.
                        if env.kind == Envelope::KIND_REPLY && !cell.settle_owed(env.id) {
                            tracing::warn!(
                                cell = %cell.full_name(),
                                pid = env.id,
                                "worker reply for a promise it does not owe; dropped"
                            );
                            continue;
                        }
                        // Only this side names places in an outbox.
                        env.dedup = None;
                        if cell.may_send || cell.durable {
                            let mut q = lock(&in_worker);
                            let at = q.as_mut().and_then(|q| q.front_mut()).filter(|f| f.begun);
                            match at {
                                Some(f) if env.kind == Envelope::KIND_REPLY => {
                                    // It says that the turn is done, which
                                    // includes what it sends and, for a
                                    // durable cell, what it changed.
                                    if cell.durable || !f.sends.is_empty() {
                                        f.reply = Some(env);
                                        continue;
                                    }
                                }
                                // (A call goes out at once: whoever waits
                                // for its answer is gone after a crash.)
                                Some(f) if cell.may_send && env.reply_to.is_none() => {
                                    f.sends.push(env);
                                    continue;
                                }
                                _ => {}
                            }
                        }
                        let _ = fabric.deliver(env).await;
                    }
                    WorkerToParent::Pipe { pid, mut cont } => {
                        let pid = {
                            let mut known = lock(&cell.promises);
                            let pid = known.pipe(pid, fabric.promises());
                            cont.next = cont.next.map(|n| known.here(n, fabric.promises()));
                            pid
                        };
                        if continuation_authorized(&cell.caps, &cont) {
                            let _ = fabric.pipe_continuation(pid, cont);
                        } else {
                            tracing::warn!(
                                cell = %cell.full_name(),
                                to = %cont.to.to_path(),
                                "worker continuation denied by capability table"
                            );
                            if let Some(next) = cont.next {
                                fabric.promises().resolve_fail(
                                    next,
                                    "denied by capability table (parent check)".into(),
                                );
                            }
                        }
                    }
                    WorkerToParent::Persist { state } => {
                        if !manager
                            .commit_turn(&cell, &in_worker, Some(unpack(state)), &fabric)
                            .await
                        {
                            // The worker's memory is ahead of what is
                            // durable. Undo the turn: the next worker starts
                            // from the last durable state, and a committed
                            // send is delivered again.
                            if let Some(p) = lock(&cell.proc).take() {
                                p.kill();
                            }
                            break;
                        }
                    }
                    WorkerToParent::Snapshot { req_id, state } => {
                        // Durability before ack: the snapshot is fsynced
                        // (put_deferred + flush) BEFORE the waiter resolves
                        // and BEFORE the published state_hash advances — the
                        // returned/stored hash is a durability claim. On
                        // failure the LAST DURABLE hash is kept (wiping it
                        // would make the next respawn start stateless — a
                        // data-loss bug) and the requester gets an error.
                        let waiter = cell
                            .snapshot_waiters
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .remove(&req_id);
                        let mut last = lock(&cell.saved);
                        if !Arc::ptr_eq(&lock(&cell.in_worker), &in_worker) {
                            break;
                        }
                        match StoredState::put_whole(&store, &state)
                            .and_then(|at| store.flush().map(|_| at))
                        {
                            Ok(at) => {
                                let h = at.hash().clone();
                                let logged =
                                    ProcCellManager::log_state(&log, &cell, Some(&h), None, &[]);
                                *lock(&cell.state_hash) = Some(h.clone());
                                *last = if logged {
                                    Saved {
                                        at: Some(at),
                                        ahead: None,
                                    }
                                } else {
                                    Saved {
                                        at: None,
                                        ahead: Some(state),
                                    }
                                };
                                if let Some(tx) = waiter {
                                    let _ = tx.send(Ok(h));
                                }
                            }
                            Err(e) => {
                                tracing::warn!(
                                    cell = %cell.full_name(),
                                    error = %e,
                                    "process-cell snapshot persist failed; keeping last durable hash"
                                );
                                if let Some(tx) = waiter {
                                    let _ = tx.send(Err(e.to_string()));
                                }
                            }
                        }
                    }
                    WorkerToParent::Fault { reason } => {
                        lock(&cell.promises).turn_failed(fabric.promises());
                        tracing::warn!(cell = %cell.full_name(), %reason, "worker fault");
                    }
                    WorkerToParent::Ready { .. } => {}
                    WorkerToParent::Pong { pid } if pid & FRAME != 0 => {
                        // A turn that sends without changing the state.
                        let sends = lock(&in_worker)
                            .as_ref()
                            .and_then(|q| q.front())
                            .is_some_and(|f| f.begun && f.end == pid && !f.sends.is_empty());
                        if sends && !manager.commit_turn(&cell, &in_worker, None, &fabric).await {
                            if let Some(p) = lock(&cell.proc).take() {
                                p.kill();
                            }
                            break;
                        }
                        let done = {
                            let mut g = lock(&in_worker);
                            let q = g.get_or_insert_default();
                            if let Some(f) = q.front_mut().filter(|f| f.begin == pid) {
                                f.begun = true;
                            }
                            match q.front() {
                                Some(f) if f.begun && f.end == pid => q.pop_front(),
                                _ => None,
                            }
                        };
                        if let Some(mut f) = done {
                            // (A turn that changed nothing.)
                            if let Some(rep) = f.reply.take() {
                                let _ = fabric.deliver(rep).await;
                            }
                            manager.relay(&f.env, |r| r.settle_out_of_vat(&f.env));
                        }
                    }
                    WorkerToParent::Pong { pid } => {
                        if pid != 0 {
                            fabric.promises().resolve_notify(pid, b"pong".to_vec());
                        }
                    }
                }
            }
            // The worker is gone; what it had not finished is still owed.
            lock(&cell.promises).turn_failed(fabric.promises());
            let left = lock(&in_worker).take();
            for f in left.into_iter().flatten() {
                if let Some(rep) = f.reply {
                    let _ = fabric
                        .deliver(failure_reply(
                            rep.id,
                            "worker ended before the turn was saved",
                        ))
                        .await;
                }
                if f.saved {
                    manager.relay(&f.env, |r| r.settle_out_of_vat(&f.env));
                } else {
                    manager.worker_lost(&f.env);
                }
            }
        });
    }

    /// Snapshot a process cell: ask the worker for state, store it.
    pub async fn snapshot(&self, vat: &str, name: &str) -> Result<Hash, CellError> {
        let cell = self
            .get(vat, name)
            .ok_or_else(|| CellError::NotFound(format!("{vat}/{name}")))?;
        let tx = cell.stdin_sender()?;
        let req_id = cell.req_counter.fetch_add(1, Ordering::SeqCst);
        let (wait_tx, rx) = oneshot::channel();
        cell.snapshot_waiters
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(req_id, wait_tx);
        tx.send(ParentToWorker::SnapshotReq { req_id })
            .await
            .map_err(|_| CellError::Other("worker stdin closed".into()))?;
        // Durability is guaranteed by the pump: it fsyncs the snapshot
        // (put_deferred + flush) before resolving the waiter. A failed
        // persist fails the waiter instead — never a hash whose bytes are
        // only deferred-and-unflushed.
        tokio::time::timeout(std::time::Duration::from_secs(10), rx)
            .await
            .map_err(|_| CellError::Timeout(10_000))?
            .map_err(|_| CellError::Other("snapshot waiter dropped".into()))?
            .map_err(CellError::Other)
    }

    /// Scale to zero: persist state, then KILL the process. The OS process
    /// is gone; the next message respawns it from the CAS.
    pub async fn scale_to_zero(&self, vat: &str, name: &str) -> Result<Hash, CellError> {
        let h = self.snapshot(vat, name).await?;
        if let Some(cell) = self.get(vat, name) {
            if let Some(p) = cell.proc.lock().unwrap_or_else(|p| p.into_inner()).take() {
                p.kill();
            }
        }
        Ok(h)
    }

    /// Destroy: kill + forget.
    pub async fn destroy(&self, vat: &str, name: &str) -> Result<(), CellError> {
        if let Some(cell) = self.get(vat, name) {
            if let Some(p) = cell.proc.lock().unwrap_or_else(|p| p.into_inner()).take() {
                p.kill();
            }
        }
        self.cells
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&format!("{vat}/{name}"));
        Ok(())
    }

    /// Force-wake via the kernel-level ping (respawns if needed); returns
    /// elapsed microseconds.
    pub async fn wake(
        &self,
        fabric: &sieveplate_fabric::Fabric,
        vat: &str,
        name: &str,
    ) -> Result<u64, CellError> {
        let _cell = self
            .get(vat, name)
            .ok_or_else(|| CellError::NotFound(format!("{vat}/{name}")))?;
        let start = std::time::Instant::now();
        let port = Port::new(fabric.host(), vat, name);
        let rep = fabric
            .call(
                port,
                Envelope::KIND_PING,
                Vec::new(),
                std::time::Duration::from_secs(15),
            )
            .await?;
        if rep != b"pong" {
            return Err(CellError::Other("unexpected ping reply".into()));
        }
        Ok(start.elapsed().as_micros() as u64)
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Build a failure `__reply` for an in-flight call.
fn fault_reply(env: &Envelope, pid: u64, reason: &str) -> Envelope {
    let mut rep = Envelope::new(
        env.from.clone().unwrap_or_else(|| Port::new("", "", "")),
        Envelope::KIND_REPLY,
        reason.as_bytes().to_vec(),
    );
    rep.id = pid;
    rep
}

/// The promise id a not-yet-sent message was resolving, if any.
fn fwd_pid(fwd: &ParentToWorker) -> Option<u64> {
    match fwd {
        ParentToWorker::Envelope(env) => env.reply_to,
        _ => None,
    }
}

/// Failure reply with no destination port (resolved by promise id only).
fn failure_reply(pid: u64, reason: &str) -> Envelope {
    let mut rep = Envelope::new(
        Port::new("", "", ""),
        Envelope::KIND_REPLY,
        reason.as_bytes().to_vec(),
    );
    rep.id = pid;
    rep
}

#[cfg(test)]
mod cap_gate_tests {
    use super::*;

    #[test]
    fn sa11_proc_reply_only_for_owed_promise_once() {
        let dir = std::env::temp_dir().join(format!("sp-sa11-proc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cell = ProcCell {
            name: "c".into(),
            vat: "v".into(),
            template: "t".into(),
            caps: CapTable::default(),
            sandbox: SandboxPolicy::default(),
            store: Arc::new(ContentStore::open(&dir).unwrap()),
            state_hash: Mutex::new(None),
            saved: Mutex::default(),
            proc: Mutex::new(None),
            snapshot_waiters: Mutex::new(HashMap::new()),
            req_counter: AtomicU64::new(1),
            owed: Mutex::new(Default::default()),
            in_worker: Mutex::default(),
            may_send: false,
            durable: false,
            promises: Mutex::default(),
        };
        assert!(!cell.settle_owed(7), "never delivered: forged");
        cell.owe(7);
        assert!(cell.settle_owed(7));
        assert!(!cell.settle_owed(7), "second reply: duplicate");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A process cell whose worker is this test: what it is given to say
    /// goes to the real out pump.
    struct Fake {
        dir: PathBuf,
        cell: Arc<ProcCell>,
        fabric: sieveplate_fabric::Fabric,
        says: mpsc::Sender<WorkerToParent>,
        heard: mpsc::Receiver<sieveplate_core::VatInput>,
        log: Option<Arc<sieveplate_store::EventLog>>,
        _manager: Arc<ProcCellManager>,
    }

    fn fake(tag: &str, durable: bool, with_log: bool) -> Fake {
        let dir = std::env::temp_dir().join(format!("sp-pump-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Arc::new(ContentStore::open(dir.join("objects")).unwrap());
        let manager = Arc::new(ProcCellManager::new(Arc::clone(&store), "none".into()));
        let log = with_log
            .then(|| Arc::new(sieveplate_store::EventLog::open(dir.join("events.jsonl")).unwrap()));
        if let Some(l) = &log {
            manager.set_log(Arc::clone(l));
        }
        let fabric = sieveplate_fabric::Fabric::new("h", Promises::new());
        let (tx, heard) = mpsc::channel(8);
        fabric.attach_local_vat("core", tx);
        let cell = Arc::new(ProcCell {
            name: "c".into(),
            vat: "v".into(),
            template: "t".into(),
            caps: caps(),
            sandbox: SandboxPolicy::default(),
            store,
            state_hash: Mutex::new(None),
            saved: Mutex::default(),
            proc: Mutex::new(None),
            snapshot_waiters: Mutex::default(),
            req_counter: AtomicU64::new(1),
            owed: Mutex::default(),
            in_worker: Mutex::default(),
            may_send: false,
            durable,
            promises: Mutex::default(),
        });
        let (says, out_rx) = mpsc::channel(8);
        manager.start_out_pump(Arc::clone(&cell), out_rx, &fabric);
        Fake {
            dir,
            cell,
            fabric,
            says,
            heard,
            log,
            _manager: manager,
        }
    }

    fn call_out(id: PromiseId) -> WorkerToParent {
        let to = Port::new("h", "core", "allowed");
        WorkerToParent::Envelope(
            Envelope::new(to, "get", vec![])
                .with_from(Port::new("h", "v", "c"))
                .with_reply_to(id),
        )
    }

    fn pipe_out(on: PromiseId, next: PromiseId) -> WorkerToParent {
        WorkerToParent::Pipe {
            pid: on,
            cont: sieveplate_core::Continuation {
                to: Port::new("h", "core", "allowed"),
                kind: "found".into(),
                next: Some(next),
            },
        }
    }

    const SOON: std::time::Duration = std::time::Duration::from_secs(20);

    async fn hears(f: &mut Fake) -> Envelope {
        match tokio::time::timeout(SOON, f.heard.recv()).await.unwrap() {
            Some(sieveplate_core::VatInput::Env(env)) => env,
            _ => panic!("no message"),
        }
    }

    /// `ctx.pipe` in a process cell: the answer to its call goes where it
    /// was piped, and no id the worker makes up is ever the host's.
    #[tokio::test]
    async fn a_worker_pipes_onto_its_own_calls_only() {
        let mut f = fake("pipe", false, false);
        // Somebody else's promise, whose id the worker has guessed.
        let victim = f.fabric.promises().mint();
        let waiter = f.fabric.promises().waiter(victim);
        f.says.send(pipe_out(7, victim)).await.unwrap();
        f.says.send(call_out(7)).await.unwrap();
        let call = hears(&mut f).await;
        assert_eq!(call.kind, "get");
        let pid = call.reply_to.unwrap();
        let answer = |pid, text: &[u8]| {
            let mut rep =
                Envelope::new(Port::new("h", "", ""), Envelope::KIND_REPLY, text.to_vec());
            rep.id = pid;
            rep
        };
        f.fabric.deliver(answer(pid, b"it")).await.unwrap();
        let found = hears(&mut f).await;
        assert_eq!(
            (found.kind.as_str(), &found.payload[..]),
            ("found", &b"it"[..])
        );
        assert_ne!(found.reply_to, Some(victim));
        // Nor by calling, or piping something it may not.
        f.says.send(call_out(victim)).await.unwrap();
        assert_ne!(hears(&mut f).await.reply_to, Some(victim));
        let WorkerToParent::Pipe { pid, mut cont } = pipe_out(8, victim) else {
            unreachable!()
        };
        cont.to = Port::new("h", "core", "forbidden");
        f.says
            .send(WorkerToParent::Pipe { pid, cont })
            .await
            .unwrap();
        f.says.send(call_out(9)).await.unwrap();
        hears(&mut f).await;
        f.fabric.deliver(answer(victim, b"mine")).await.unwrap();
        assert_eq!(waiter.await.unwrap().unwrap(), b"mine");
        let _ = std::fs::remove_dir_all(&f.dir);
    }

    /// The turn failed after `ctx.pipe`: its call is never made, and what
    /// was piped onto it fails now, not when promises expire.
    #[tokio::test]
    async fn a_failed_turn_fails_what_it_piped() {
        let f = fake("pipe-fault", false, false);
        f.says.send(pipe_out(7, 8)).await.unwrap();
        while lock(&f.cell.promises).ours.len() < 2 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        let next = lock(&f.cell.promises).ours[&8];
        let waiter = f.fabric.promises().waiter(next);
        let reason = "no".to_string();
        f.says.send(WorkerToParent::Fault { reason }).await.unwrap();
        let end = tokio::time::timeout(SOON, waiter).await.unwrap().unwrap();
        assert!(end.unwrap_err().contains("failed"));
        let _ = std::fs::remove_dir_all(&f.dir);
    }

    /// A caller's message is with the worker, which answers it and only then
    /// ships its state. Returns the caller's promise.
    async fn answered(f: &Fake) -> oneshot::Receiver<Result<Vec<u8>, String>> {
        let pid = f.fabric.promises().mint();
        let waiter = f.fabric.promises().waiter(pid);
        f.cell.owe(pid);
        let to = Port::new("h", "v", "c");
        let in_worker = Arc::clone(&lock(&f.cell.in_worker));
        lock(&in_worker).as_mut().unwrap().push_back(Framed {
            env: Envelope::new(to, "put", vec![]).with_reply_to(pid),
            begin: FRAME | 1,
            end: FRAME | 2,
            begun: false,
            saved: false,
            sends: Vec::new(),
            reply: None,
        });
        let mut rep = failure_reply(pid, "done");
        rep.id = pid;
        for m in [
            WorkerToParent::Pong { pid: FRAME | 1 },
            WorkerToParent::Envelope(rep),
        ] {
            f.says.send(m).await.unwrap();
        }
        waiter
    }

    #[tokio::test]
    async fn a_durable_cell_answers_once_its_state_is_saved() {
        let f = fake("durable", true, true);
        let mut waiter = answered(&f).await;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(waiter.try_recv().is_err(), "answered before the save");
        let state = sieveplate_jail::proto::pack_change(None, b"new");
        f.says
            .send(WorkerToParent::Persist { state })
            .await
            .unwrap();
        let end = tokio::time::timeout(SOON, waiter).await.unwrap().unwrap();
        assert_eq!(end.unwrap(), b"done");
        let recs = f.log.as_ref().unwrap().records().unwrap();
        assert!(recs.iter().any(|r| r.kind == "cell.pstate"));

        // A turn that changes nothing is answered when it ends.
        let end = || WorkerToParent::Pong { pid: FRAME | 2 };
        f.says.send(end()).await.unwrap();
        while !lock(&lock(&f.cell.in_worker)).as_ref().unwrap().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        let waiter = answered(&f).await;
        f.says.send(end()).await.unwrap();
        let end = tokio::time::timeout(SOON, waiter).await.unwrap().unwrap();
        assert_eq!(end.unwrap(), b"done");
        let _ = std::fs::remove_dir_all(&f.dir);
    }

    #[tokio::test]
    async fn a_durable_cell_that_cannot_save_says_so() {
        let f = fake("unsaved", true, false); // (no log to write to)
        let waiter = answered(&f).await;
        let state = sieveplate_jail::proto::pack_change(None, b"new");
        f.says
            .send(WorkerToParent::Persist { state })
            .await
            .unwrap();
        let end = tokio::time::timeout(SOON, waiter).await.unwrap().unwrap();
        let said = String::from_utf8(end.unwrap()).unwrap();
        assert!(said.contains("not committed"), "{said}");
        let _ = std::fs::remove_dir_all(&f.dir);
    }

    fn caps() -> CapTable {
        let mut t = CapTable::default();
        t.insert(Cap {
            target: Port::new("h", "core", "allowed"),
            rights: Rights(Rights::SEND | Rights::CALL),
        });
        t
    }

    fn env(from: Option<Port>, to: &str, kind: &str, reply_to: bool) -> Envelope {
        let mut e = Envelope::new(Port::new("h", "core", to), kind, vec![]);
        e.from = from;
        if reply_to {
            e.reply_to = Some(sieveplate_core::Promises::new().mint());
        }
        e
    }

    #[test]
    fn legit_send_and_call_authorized() {
        let caps = caps();
        let self_port = Port::new("h", "core", "worker");
        let send = env(Some(self_port.clone()), "allowed", "put", false);
        assert!(envelope_authorized(&caps, &self_port, &send));
        let call = env(Some(self_port.clone()), "allowed", "get", true);
        assert!(envelope_authorized(&caps, &self_port, &call));
    }

    #[test]
    fn forged_or_missing_stamp_denied() {
        let caps = caps();
        let self_port = Port::new("h", "core", "worker");
        let forged = env(
            Some(Port::new("h", "core", "someone-else")),
            "allowed",
            "put",
            false,
        );
        assert!(!envelope_authorized(&caps, &self_port, &forged));
        let unstamped = env(None, "allowed", "put", false);
        assert!(!envelope_authorized(&caps, &self_port, &unstamped));
        // Worker-runtime replies legitimately carry from=None.
        let unstamped_reply = env(None, "allowed", Envelope::KIND_REPLY, false);
        assert!(envelope_authorized(&caps, &self_port, &unstamped_reply));
        let forged_reply = env(
            Some(Port::new("h", "core", "someone-else")),
            "allowed",
            Envelope::KIND_REPLY,
            false,
        );
        assert!(!envelope_authorized(&caps, &self_port, &forged_reply));
    }

    #[test]
    fn unauthorized_target_denied_but_reply_exempt() {
        let caps = caps();
        let self_port = Port::new("h", "core", "worker");
        let bad = env(Some(self_port.clone()), "secret", "put", false);
        assert!(!envelope_authorized(&caps, &self_port, &bad));
        let reply = env(
            Some(self_port.clone()),
            "secret",
            Envelope::KIND_REPLY,
            false,
        );
        assert!(envelope_authorized(&caps, &self_port, &reply));
    }

    #[test]
    fn reserved_control_kinds_denied_even_with_caps() {
        // SA-02 regression: a jailed worker holding SEND/CALL on a target
        // must still not be able to emit runtime control kinds (2PC abort,
        // replica put, ping, fault) at it.
        let caps = caps();
        let self_port = Port::new("h", "core", "worker");
        for k in [
            Envelope::KIND_TX_ABORT,
            Envelope::KIND_TX_COMMIT,
            Envelope::KIND_TX_INQUIRE,
            Envelope::KIND_REPLICA_PUT,
            Envelope::KIND_PING,
            Envelope::KIND_FAULT,
        ] {
            let e = env(Some(self_port.clone()), "allowed", k, false);
            assert!(!envelope_authorized(&caps, &self_port, &e), "{k} allowed");
        }
        let cont = sieveplate_core::Continuation {
            to: Port::new("h", "core", "allowed"),
            kind: Envelope::KIND_REPLICA_PUT.into(),
            next: None,
        };
        assert!(!continuation_authorized(&caps, &cont));
    }

    #[test]
    fn continuation_checked_against_caps() {
        let caps = caps();
        let ok = sieveplate_core::Continuation {
            to: Port::new("h", "core", "allowed"),
            kind: "next".into(),
            next: Some(sieveplate_core::Promises::new().mint()),
        };
        assert!(continuation_authorized(&caps, &ok));
        let denied = sieveplate_core::Continuation {
            to: Port::new("h", "core", "secret"),
            kind: "next".into(),
            next: None,
        };
        assert!(!continuation_authorized(&caps, &denied));
    }
}
