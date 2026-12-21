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
//! the only timer is a control-plane deadline for idle eviction. Live
//! cells with a sleep policy sit in a min-heap keyed by their idle
//! deadline; the vat sleeps until the earliest deadline (or indefinitely
//! when there is none), so sleeping cells (stubs) cost nothing per tick.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};

/// String-keyed maps on the turn path: foldhash (randomly seeded per
/// process) instead of SipHash.
type FastMap<K, V> = HashMap<K, V, foldhash::fast::RandomState>;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::FutureExt;
use tokio::sync::{mpsc, oneshot};

use sieveplate_store::{ContentStore, EventLog, Hash};

use crate::cap::CapTable;
use crate::cell::{AuditLevel, BoxedCell, RestartPolicy, SleepPolicy, TemplateRegistry, TurnCtx};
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
    /// Shared capability table: sleeping stubs of identical cells share
    /// one allocation. Live entries own a clone (grants are mutable
    /// while running), rebuilt from this snapshot on wake.
    pub caps: std::sync::Arc<CapTable>,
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

/// One step of the sampled-audit rolling digest:
/// `d' = SHA-256(d || envelope id (u64 LE))`, starting from 32 zero bytes.
pub fn audit_digest_step(prev: &[u8; 32], env_id: u64) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(prev);
    h.update(env_id.to_le_bytes());
    h.finalize().into()
}

/// Check the sampled `turn.ok` records of one cell (in log order, e.g. from
/// `EventLog::records()`): each must advance the cell's turn `count` by
/// exactly its `sampled` interval. A removed (or reordered) sampled record
/// shows up as a count gap. Returns the number of records checked.
pub fn verify_sampled_audit(
    records: &[sieveplate_store::EventRecord],
    cell: &str,
) -> Result<usize, String> {
    let mut last: Option<u64> = None;
    let mut n_checked = 0;
    let expanded = sieveplate_store::expand_turn_batches(records);
    for r in expanded.iter().filter(|r| r.kind == "turn.ok") {
        let get = |k: &str| {
            r.attrs
                .iter()
                .find(|(a, _)| a == k)
                .map(|(_, v)| v.as_str())
        };
        if get("cell") != Some(cell) {
            continue;
        }
        let (Some(n), Some(c)) = (get("sampled"), get("count")) else {
            continue;
        };
        let n: u64 = n
            .parse()
            .map_err(|_| format!("seq {}: bad sampled", r.seq))?;
        let c: u64 = c.parse().map_err(|_| format!("seq {}: bad count", r.seq))?;
        let want = last.map_or(n, |l| l + n);
        if c != want {
            return Err(format!(
                "cell '{cell}': sampled audit gap at seq {}: count {c}, expected {want}",
                r.seq
            ));
        }
        last = Some(c);
        n_checked += 1;
    }
    Ok(n_checked)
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
    /// Only `max_restarts` of the creating `RestartPolicy` is read, so only
    /// it is kept (keeps every map slot at main's size, see the size guard).
    max_restarts: u32,
    template: String,
    last_snapshot: Option<[u8; 32]>,
    /// Delta-chain position of the committed (or staged) state, for cells
    /// with incremental state; `None` = the next durable turn writes a full
    /// checkpoint.
    chain: Option<Box<ChainPos>>,
    last_activity: Instant,
    fail_count: u32,
    /// The idle deadline this cell currently has queued in the vat's
    /// deadline heap (`None` = not queued). A heap entry whose instant does
    /// not match this value is stale and is discarded when popped (lazy
    /// invalidation), so each live cell owns at most one live heap entry
    /// and a turn never touches the heap if the cell is already queued.
    sched: Option<Instant>,
}

/// Position on a delta snapshot chain (see `sieveplate_store::deltachain`).
#[derive(Debug, Clone)]
struct ChainPos {
    base: Hash,
    head: Hash,
    dseq: u64,
    chain_bytes: u64,
    /// Byte length of the base (full) snapshot.
    state_len: u64,
}

impl ChainPos {
    fn from_restored(r: crate::cell::RestoredSnapshot) -> Self {
        ChainPos {
            base: r.base,
            head: r.head,
            dseq: r.dseq,
            chain_bytes: r.chain_bytes,
            state_len: r.base_len,
        }
    }
}

/// A delta chain gets a full checkpoint after this many links...
const DELTA_MAX_LINKS: u64 = 64;
/// ...or once its accumulated delta bytes would exceed half of the base
/// state (never less than this floor, so tiny states still chain).
const DELTA_MIN_BUDGET: u64 = 4096;

/// How a turn's memory is rolled back.
enum RollbackPoint {
    /// Full pre-turn snapshot (cells without incremental state).
    Full(Result<Vec<u8>, CellError>),
    /// The cell is tracking changes since the turn began (`delta_begin`);
    /// roll back by taking the delta and applying its undo.
    Tracked,
    /// Undo delta of a staged turn.
    Undo(Vec<u8>),
    /// The change set could not be captured: respawn from the last commit.
    Lost,
}

/// Upper bound on envelopes processed (and group-committed) together when
/// several are already queued in the mailbox.
const MAX_TURN_BATCH: usize = 64;

/// Same-vat fast-path turns run per batch before the vat looks at its
/// mailbox (and control commands) again.
const MAX_LOCAL_TURNS: usize = 1024;

fn is_special(env: &Envelope) -> bool {
    env.kind == Envelope::KIND_REPLY
        || env.kind == Envelope::KIND_FAULT
        || env.kind == Envelope::KIND_PING
        || env.kind == Envelope::KIND_REPLICA_PUT
        || env.kind.starts_with(Envelope::KIND_TX_PREFIX)
}
/// Audit-only `turn.ok` records of `persist_on_turn = false` turns are made
/// durable lazily: at most this long after the first unflushed one (or
/// sooner, by any durable commit, eviction, settle or shutdown, which all
/// fsync the same log). Their turns made no durability claim, so an
/// fdatasync per message would only cost latency.
///
/// Audit-only records are also coalesced in memory and appended as ONE
/// `turn_batch` log record per flush (mirroring `cell.wake_batch` packing,
/// see `sieveplate_store::pack_turn_batch_entries`), instead of one log
/// record per turn forever. Readers expand them back to synthetic `turn.ok`
/// records (`sieveplate_store::expand_turn_batches`): datalog facts,
/// sampled-audit verification, recovery, compaction and relay rebuild.
///
/// Durable (`persist_on_turn = true`) `turn.ok` records deliberately stay
/// one per turn. Each is a commit pointer, not audit: recovery takes the
/// latest `snap` per cell in log order, the relay rebuild keys committed
/// outboxes by `(vat, oseq)`, compaction clamps to the seq of the `turn.ok`
/// naming an unacked outbox and seeds dedup keys from `dk` attrs in log
/// order, and host boot seeds idempotency keys the same way. Those readers
/// interpret one record as exactly one cell's commit (snapshot/outbox
/// hashes, delta-chain head, dedup key); batching them would rewrite
/// crash-recovery semantics for every reader for a record-size saving that
/// is small next to the snapshot/outbox bytes the turn already writes and
/// whose fsyncs are already group-committed.
const AUDIT_FLUSH_DELAY: Duration = Duration::from_millis(5);
/// Drain the in-memory audit buffer into packed records at this many
/// pending entries even if the flush deadline has not passed (bounds memory
/// and single-record size under a sustained non-durable flood).
const AUDIT_PENDING_DRAIN_AT: usize = 1024;
/// Entries per packed `turn_batch` record.
const AUDIT_RECORD_MAX_ENTRIES: usize = 256;
/// Upper bound on cells evicted by one sweep (one store flush).
const MAX_EVICT_BATCH: usize = 4096;
/// Bounds for re-trying an eviction whose snapshot could not be made
/// durable (the cell stays live and is re-queued).
/// Idle deadlines this close together are evicted in the same batch.
const EVICT_COALESCE: Duration = Duration::from_millis(5);
const EVICT_RETRY_MIN: Duration = Duration::from_millis(50);
const EVICT_RETRY_MAX: Duration = Duration::from_secs(1);

/// A persist_on_turn turn whose handler succeeded and whose snapshot and
/// outbox objects are staged (deferred CAS writes) but NOT yet durable.
/// Nothing of it is visible until the group commit flushes the store, appends
/// and flushes its `turn.ok` record.
struct PendingTurn {
    cname: String,
    env: Envelope,
    rollback_point: RollbackPoint,
    /// Chain position before this turn staged (restored on rollback).
    prev_chain: Option<Box<ChainPos>>,
    durable: Vec<Envelope>,
    snap: Hash,
    oseq: u64,
    attrs: Vec<(String, String)>,
    elapsed_us: u64,
}

/// (snapshot hash, outbox seq, `turn.ok` attributes, chain position before
/// staging) of a staged turn.
type StagedTurn = (Hash, u64, Vec<(String, String)>, Option<Box<ChainPos>>);

#[derive(Default)]
struct TurnBatch {
    pending: Vec<PendingTurn>,
    /// Cells that ran a turn in this batch (supervisor + idle bookkeeping
    /// runs once the batch is committed).
    touched: Vec<String>,
    /// Dedup keys staged in this batch but not yet marked seen.
    dedup: HashSet<String>,
    /// A non-durable audit entry was buffered this batch; schedule the lazy
    /// audit flush once at the end.
    audit_dirty: bool,
}

/// One cell to inject via [`VatCtrl::CreateMany`]: the same payload as
/// [`VatCtrl::Inject`] minus the reply channel, plus `spec`, an opaque
/// recovery-spec JSON object (the host's stored-spec encoding) or empty
/// when the caller logs no spec. The vat copies non-empty specs verbatim
/// into the single `cell.create_batch` record so restart recovery can
/// rebuild each cell; it does not interpret them.
pub struct InjectCell {
    pub name: String,
    pub template: String,
    pub cell: BoxedCell,
    pub caps: CapTable,
    pub policy: SleepPolicy,
    pub restart: RestartPolicy,
    pub spec: String,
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
    /// Evict many cells in ONE batch: one deferred-put flush and one
    /// log flush for the whole set (see `evict_batch`). Results are in
    /// input order; already-asleep names report `NotFound`, matching
    /// the batch path used by idle passivation.
    EvictMany {
        names: Vec<String>,
        reply: oneshot::Sender<Vec<Result<Hash, CellError>>>,
    },
    /// Wake many sleeping cells in one control step (no per-cell
    /// fabric round trip). Results are wake latencies in microseconds
    /// (0 = already live), in input order.
    WakeMany {
        names: Vec<String>,
        reply: oneshot::Sender<Vec<Result<u64, CellError>>>,
    },
    /// Create many cells in ONE control step: every injection happens
    /// before any turn runs, and exactly one `cell.create_batch` log
    /// record (plus one flush) covers the whole set. Results are in
    /// input order.
    CreateMany {
        cells: Vec<InjectCell>,
        reply: oneshot::Sender<Vec<Result<(), CellError>>>,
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
    /// Destroy many cells in ONE control step with exactly one
    /// `cell.destroy_batch` log record (and one flush) for the whole
    /// set. Results are in input order; missing names report
    /// `NotFound`.
    DestroyMany {
        names: Vec<String>,
        reply: oneshot::Sender<Vec<Result<(), CellError>>>,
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
    /// Barrier: replies once everything this vat staged before it (turns,
    /// evictions, snapshots, audit records) is fsynced.
    Settle {
        reply: oneshot::Sender<Result<(), CellError>>,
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
    /// Audit level (travels with the cell on migration).
    #[serde(default)]
    pub audit: AuditLevel,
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

    /// Wait until every turn, eviction and checkpoint this vat accepted
    /// before the call is durable (store + event log fsynced).
    pub async fn await_checkpoint_settled(&self) -> Result<(), CellError> {
        let (tx, rx) = oneshot::channel();
        self.ctrl(VatCtrl::Settle { reply: tx }).await?;
        rx.await
            .map_err(|_| CellError::VatClosed(self.name.clone()))?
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
    /// Placement policy consulted at the passivation point for cells whose
    /// idle policy has `migrate = true`. `None` = migrate is a no-op.
    pub idle_hook: Option<Arc<dyn crate::cell::IdleHook>>,
}

struct Vat {
    host: String,
    name: String,
    entries: FastMap<String, VatEntry>,
    store: Arc<ContentStore>,
    log: Arc<EventLog>,
    /// Host-wide group committer shared with the store's other vats.
    committer: Arc<crate::committer::Committer>,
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
    /// Idle-deadline index: (deadline, cell) for live cells with a sleep
    /// policy. Lazily invalidated (see `CellEntry::sched`).
    deadlines: BinaryHeap<Reverse<(Instant, String)>>,
    /// When pending audit-only records must be fsynced (None = nothing pending).
    audit_flush_at: Option<Instant>,
    /// Sampled-audit state per cell: (turn count, rolling digest).
    audit_digests: FastMap<String, (u64, [u8; 32])>,
    /// Buffered audit-only `turn.ok` attribute sets not yet appended to the
    /// log; drained as packed `turn_batch` records on flush (see
    /// `AUDIT_FLUSH_DELAY`).
    audit_pending: Vec<Vec<(String, String)>>,
    idle_hook: Option<Arc<dyn crate::cell::IdleHook>>,
    /// Same-vat fast path: envelopes released by a committed turn of this
    /// vat to a cell of this vat. They are run before any new mailbox input
    /// is admitted, in the order they were released (per-sender FIFO holds:
    /// every same-vat send of a sender takes this queue). They never leave
    /// the vat, so they skip the fabric lookup and the mailbox round trip.
    local: VecDeque<Envelope>,
    #[allow(dead_code)]
    mvcc: crate::mvcc::MvccStore<String, Vec<u8>>,
}

/// Spawn a vat as a tokio task; returns its handle.
pub fn spawn(deps: VatDeps) -> VatHandle {
    let (tx, rx) = mpsc::channel(deps.mailbox_capacity);
    let vat = Vat {
        host: deps.host,
        name: deps.name.clone(),
        entries: FastMap::default(),
        committer: crate::committer::Committer::for_store(&deps.store),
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
        deadlines: BinaryHeap::new(),
        audit_flush_at: None,
        audit_digests: FastMap::default(),
        audit_pending: Vec::new(),
        idle_hook: deps.idle_hook,
        local: VecDeque::new(),
        mvcc: crate::mvcc::MvccStore::new(),
    };
    let task = std::sync::Arc::new(tokio::spawn(vat.run(rx)));
    VatHandle {
        name: deps.name,
        tx,
        task,
    }
}

impl Vat {
    #[allow(dead_code)]
    pub fn mvcc(&self) -> &crate::mvcc::MvccStore<String, Vec<u8>> {
        &self.mvcc
    }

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
        self.schedule(cname);
        Ok(WakeOutcome::Woke)
    }

    /// Queue a live cell's idle deadline unless one is already queued.
    /// O(log n) on the heap, and a no-op on the hot path for a cell that is
    /// already queued (its later activity is picked up lazily on pop).
    fn schedule(&mut self, cname: &str) {
        if let Some(VatEntry::Live(e)) = self.entries.get_mut(cname) {
            if e.sched.is_some() {
                return;
            }
            if let Some(idle) = e.policy.idle_policy() {
                let d = e.last_activity + idle.after;
                e.sched = Some(d);
                self.deadlines.push(Reverse((d, cname.to_string())));
            }
        }
    }

    /// Re-queue a cell whose eviction failed at a fixed instant (the same
    /// instant for every cell of a failed batch, so they retry together).
    fn schedule_retry(&mut self, cname: &str, at: Instant) {
        if let Some(VatEntry::Live(e)) = self.entries.get_mut(cname) {
            if e.policy.after_idle_ms.is_none() {
                e.sched = None;
                return;
            }
            e.sched = Some(at);
            self.deadlines.push(Reverse((at, cname.to_string())));
        }
    }

    fn retry_delay(policy: &SleepPolicy) -> Duration {
        Duration::from_millis(policy.after_idle_ms.unwrap_or(0))
            .clamp(EVICT_RETRY_MIN, EVICT_RETRY_MAX)
    }

    /// Store flush used by the batched commit points (test hook aware).
    fn store_flush(&self) -> Result<usize, CellError> {
        #[cfg(test)]
        {
            let key = Arc::as_ptr(&self.store) as usize;
            let fail = test_hooks::with(key, |h| {
                h.store_flushes += 1;
                h.fail_store_flush
            });
            if fail {
                return Err(CellError::Store("injected store flush failure".into()));
            }
        }
        self.store.flush().map_err(CellError::from)
    }

    /// Test hooks of a group commit (injected store-flush failure, flush
    /// and coverage counters); a no-op outside unit tests. The commit
    /// itself runs on the host-wide [`crate::committer::Committer`].
    fn commit_test_hooks(&self, turns: usize) -> Result<(), CellError> {
        #[cfg(test)]
        {
            let key = Arc::as_ptr(&self.store) as usize;
            let fail = test_hooks::with(key, |h| {
                h.store_flushes += 1;
                h.fail_store_flush
            });
            if fail {
                return Err(CellError::Store("injected store flush failure".into()));
            }
            let delivered = self.metrics.counter("outbox_delivered");
            test_hooks::with(key, |h| h.group_flushes.push((turns, delivered)));
        }
        let _ = turns;
        Ok(())
    }

    async fn run(mut self, mut rx: mpsc::Receiver<VatInput>) {
        loop {
            if !self.local.is_empty() {
                // Same-vat sends are pending: keep turning without blocking,
                // but admit whatever the mailbox already holds (bounded) so
                // external senders and control commands are not starved.
                let mut batch = Vec::new();
                let mut ctrl = None;
                let mut closed = false;
                while batch.len() < MAX_TURN_BATCH {
                    match rx.try_recv() {
                        Ok(VatInput::Env(e)) => batch.push(e),
                        Ok(VatInput::Ctrl(c)) => {
                            ctrl = Some(c);
                            break;
                        }
                        Err(mpsc::error::TryRecvError::Empty) => break,
                        Err(mpsc::error::TryRecvError::Disconnected) => {
                            closed = true;
                            break;
                        }
                    }
                }
                if closed && batch.is_empty() {
                    // Mailbox gone: a send into it would have failed, so
                    // the pending same-vat sends are dropped the same way.
                    self.local.clear();
                    break;
                }
                // Timers still fire under a sustained same-vat stream.
                let now = Instant::now();
                if self.audit_flush_at.is_some_and(|t| t <= now) {
                    self.flush_audit_async();
                }
                if self
                    .deadlines
                    .peek()
                    .is_some_and(|Reverse((t, _))| *t <= now)
                {
                    self.sweep().await;
                }
                self.process_batch(batch).await;
                if let Some(c) = ctrl {
                    if self.handle_ctrl(c).await {
                        break;
                    }
                }
                continue;
            }
            // Control-plane deadline for idle eviction: sleep until the
            // earliest queued idle deadline, or forever when no live cell
            // has one. The message hot path never polls, and sleeping
            // cells are not in the index at all.
            let idle = self.deadlines.peek().map(|Reverse((t, _))| *t);
            let next = match (idle, self.audit_flush_at) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            let input = tokio::select! {
                biased;
                input = rx.recv() => input,
                _ = sleep_until_opt(next) => {
                    let now = Instant::now();
                    if self.audit_flush_at.is_some_and(|t| t <= now) {
                        // timed audit flush: handed to the log's fsync
                        // coordinator, never blocks the vat thread
                        self.flush_audit_async();
                    }
                    if idle.is_some_and(|t| t <= now) {
                        self.sweep().await;
                    }
                    continue;
                }
            };
            match input {
                None => break,
                Some(VatInput::Ctrl(c)) => {
                    if self.handle_ctrl(c).await {
                        break;
                    }
                }
                Some(VatInput::Env(env)) => {
                    // Drain whatever is already queued (bounded) so the
                    // persist_on_turn turns of the batch share ONE store
                    // flush and ONE log flush (group commit). A control
                    // command ends the batch and runs after it, in order.
                    let mut batch = vec![env];
                    let mut ctrl = None;
                    while batch.len() < MAX_TURN_BATCH {
                        match rx.try_recv() {
                            Ok(VatInput::Env(e)) => batch.push(e),
                            Ok(VatInput::Ctrl(c)) => {
                                ctrl = Some(c);
                                break;
                            }
                            Err(_) => break,
                        }
                    }
                    self.process_batch(batch).await;
                    if let Some(c) = ctrl {
                        if self.handle_ctrl(c).await {
                            break;
                        }
                    }
                }
            }
        }
        tracing::debug!(vat = %self.name, "vat loop exited");
        if self.audit_flush_at.is_some() || !self.audit_pending.is_empty() {
            self.flush_audit();
        }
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
    /// Run a batch of envelopes. Handler turns run one after another as
    /// before; persist_on_turn turns are staged and group-committed: one
    /// store flush + one `turn.ok` log flush for all of them, and only then
    /// are their replies / outbox sends released and their dedup keys
    /// marked seen. Protocol envelopes (ping, tx, replica, control) first
    /// commit everything staged so far, then run unchanged.
    /// Deadline path: queue the audit fsync on the log's coordinator thread
    /// and return at once (audit records only; nothing waits on them).
    /// Append buffered audit-only entries as packed `turn_batch` records
    /// (one per `AUDIT_RECORD_MAX_ENTRIES` entries). Append failures lose
    /// that chunk's audit (deliveries already escaped; same policy as the
    /// previous per-turn append) but are metered and logged, never silent.
    fn drain_audit_pending(&mut self) {
        if self.audit_pending.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.audit_pending);
        let mut ok_batches = 0u64;
        let mut ok_records = 0u64;
        for chunk in pending.chunks(AUDIT_RECORD_MAX_ENTRIES) {
            let packed = sieveplate_store::pack_turn_batch_entries(chunk);
            let attrs = vec![
                ("vat".into(), self.name.clone()),
                ("n".into(), chunk.len().to_string()),
                ("turns".into(), packed),
            ];
            if let Err(e) = self.log.append(sieveplate_store::TURN_BATCH_KIND, attrs) {
                self.metrics.count("log_flush_failed");
                self.metrics.count("audit_turn_batch_dropped");
                tracing::error!(
                    entries = chunk.len(),
                    error = %e,
                    "turn_batch append failed (audit records lost; turns already delivered, state not persisted by policy)"
                );
            } else {
                ok_batches += 1;
                ok_records += chunk.len() as u64;
            }
        }
        if ok_batches > 0 {
            self.metrics.bump("audit_turn_batches", ok_batches);
            self.metrics.bump("audit_turn_records_batched", ok_records);
        }
    }

    fn flush_audit_async(&mut self) {
        self.audit_flush_at = None;
        self.drain_audit_pending();
        #[cfg(test)]
        test_hooks::with(Arc::as_ptr(&self.store) as usize, |h| h.audit_flushes += 1);
        if let Err(e) = self.log.flush_async() {
            self.metrics.count("log_flush_failed");
            tracing::error!(error = %e, "turn.ok async flush could not be queued");
        }
    }

    /// Fsync pending audit-only `turn.ok` records synchronously (shutdown).
    fn flush_audit(&mut self) {
        self.audit_flush_at = None;
        self.drain_audit_pending();
        #[cfg(test)]
        test_hooks::with(Arc::as_ptr(&self.store) as usize, |h| h.audit_flushes += 1);
        if let Err(e) = self.log.flush() {
            self.metrics.count("log_flush_failed");
            tracing::error!(
                error = %e,
                "turn.ok flush failed (audit record may not be durable; turns already delivered, state not persisted by policy)"
            );
        }
    }

    async fn process_batch(&mut self, batch: Vec<Envelope>) {
        let mut tb = TurnBatch::default();
        for env in batch {
            if is_special(&env) {
                self.commit_group(&mut tb).await;
                self.special_turn(env).await;
            } else {
                self.run_turn(env, &mut tb).await;
            }
        }
        // Same-vat sends released by the turns above (and by earlier
        // batches), in release order, bounded per batch. A durable turn's
        // sends are only released after its group commit, so commit before
        // draining whenever something is staged.
        let mut local_turns = 0;
        loop {
            if self.local.is_empty() {
                self.commit_group(&mut tb).await;
                if self.local.is_empty() {
                    break;
                }
            }
            if local_turns >= MAX_LOCAL_TURNS {
                break;
            }
            let Some(env) = self.local.pop_front() else {
                continue;
            };
            local_turns += 1;
            self.run_turn(env, &mut tb).await;
        }
        self.commit_group(&mut tb).await;
        if tb.audit_dirty && self.audit_flush_at.is_none() {
            // Audit-only records of persist_on_turn = false turns (already
            // delivered by policy): flushed lazily, see AUDIT_FLUSH_DELAY.
            self.audit_flush_at = Some(Instant::now() + AUDIT_FLUSH_DELAY);
        }
        let mut seen_cells: HashSet<String> = HashSet::new();
        for cname in std::mem::take(&mut tb.touched) {
            if !seen_cells.insert(cname.clone()) {
                continue;
            }
            // Supervisor: exponential backoff restart on repeated failures.
            let restart = entry_restart(&mut self.entries, &cname);
            if restart.exceeded {
                self.metrics.count("supervisor_restarts");
                let _ = self.respawn(&cname).await;
            }
            self.schedule(&cname);
            // Scale-to-zero if idle past policy.
            self.maybe_evict(&cname).await;
        }
    }

    async fn special_turn(&mut self, env: Envelope) {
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
        self.handle_tx(env).await;
    }

    async fn run_turn(&mut self, env: Envelope, tb: &mut TurnBatch) {
        if let Some(k) = &env.dedup {
            if self.seen.contains(k) || tb.dedup.contains(k) {
                // Second delivery of a send we already applied (relay
                // redelivery after a crash between apply and delivery mark).
                self.metrics
                    .inc(crate::metrics::Ctr::DuplicateDeliveryDropped, 1);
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
        if tb.touched.last() != Some(&cname) {
            tb.touched.push(cname.clone());
        }

        // Rollback point: a full pre-turn snapshot, or — for durable cells
        // with incremental state — change tracking from the current state
        // (no whole-state serialization on the durable path).
        let rollback_point = {
            let entry = match self.entries.get_mut(&cname) {
                Some(VatEntry::Live(e)) => e,
                _ => unreachable!("live entry invariant"),
            };
            if entry.policy.persist_on_turn && entry.cell.delta_begin() {
                RollbackPoint::Tracked
            } else {
                let snap = entry.cell.snapshot();
                if let Ok(b) = &snap {
                    self.metrics
                        .inc(crate::metrics::Ctr::StateBytesSerialized, b.len() as u64);
                }
                RollbackPoint::Full(snap)
            }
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

        let persist_on_turn = match self.entries.get(&cname) {
            Some(VatEntry::Live(e)) => e.policy.persist_on_turn,
            _ => unreachable!("live entry invariant"),
        };
        let elapsed_us = started.elapsed().as_micros() as u64;

        match outcome {
            Ok(Ok(())) => {
                // Build the delivery set: the auto-reply plus every outbox
                // send, sender stamped.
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
                    if persist_on_turn && o.dedup.is_none() {
                        o.dedup = Some(self.mint_dedup_key());
                    }
                    durable.push(o);
                }
                if persist_on_turn {
                    // COMMIT BOUNDARY (the fix for ack-before-durability):
                    // everything durable happens BEFORE any delivery.
                    // Ordering: cell snapshot → CAS put_deferred → outbox
                    // object (reply + sends) → [group] store.flush() (fsync
                    // snapshot bytes) → event-log append("turn.ok", carrying
                    // the outbox hash) + log.flush() — and only then do the
                    // reply / outbox messages leave the vat. A caller that
                    // has seen a reply therefore knows the turn is durable,
                    // and a crash between commit and delivery loses
                    // nothing: the relay redelivers from the log.
                    //
                    // Failure semantics (deliberate choice): any error in
                    // the commit fails the turn as *failed-but-durable-
                    // state-persisted*. Memory rolls back to the pre-turn
                    // snapshot, no reply / outbox message is ever sent, and
                    // the caller's promise fails, so no effect of the turn
                    // escapes and a retry re-runs the handler exactly-once.
                    // If the CAS snapshot was already flushed when a later
                    // step (typically the log flush) failed, `last_snapshot`
                    // is deliberately NOT advanced: the flushed object is an
                    // unreferenced orphan that GC reaps, and no restore path
                    // (stub / respawn / wake) can ever observe it.
                    // Incremental state: capture this turn's redo/undo.
                    let (rollback_point, redo) = match rollback_point {
                        RollbackPoint::Tracked => {
                            match self.entries.get_mut(&cname).and_then(|e| match e {
                                VatEntry::Live(e) => e.cell.take_delta(),
                                VatEntry::Stub(_) => None,
                            }) {
                                Some(Ok(d)) => (RollbackPoint::Undo(d.undo), (Some(d.redo), true)),
                                // Change set unavailable: commit a FULL
                                // snapshot of current memory as a new chain
                                // base, so the commit always matches memory.
                                Some(Err(e)) => {
                                    tracing::warn!(cell = %cname, error = %e, "take_delta failed; full snapshot");
                                    self.metrics.count("delta_fallback_full");
                                    (RollbackPoint::Lost, (None, true))
                                }
                                None => (RollbackPoint::Lost, (None, true)),
                            }
                        }
                        other => (other, (None, false)),
                    };
                    let (redo, rebase) = redo;
                    let staged = self.stage_turn(
                        &cname,
                        env.kind.clone(),
                        elapsed_us,
                        &durable,
                        env.dedup.as_deref(),
                        redo,
                        rebase,
                    );
                    match staged {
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
                        }
                        Ok((snap, oseq, attrs, prev_chain)) => {
                            if let Some(k) = &env.dedup {
                                tb.dedup.insert(k.clone());
                            }
                            tb.pending.push(PendingTurn {
                                cname,
                                env,
                                rollback_point,
                                prev_chain,
                                durable,
                                snap,
                                oseq,
                                attrs,
                                elapsed_us,
                            });
                        }
                    }
                } else {
                    // No per-turn durability claim was made for this cell's
                    // state (persist_on_turn = false is an explicit opt-out,
                    // including from the per-turn fsync). Deliver first;
                    // the audit record afterwards is fire-and-forget (its
                    // flush is batched). A failed delivery is dropped
                    // (at-most-once boundary).
                    self.publish_and_deliver(&cname, durable, None, None, elapsed_us)
                        .await;
                    // Deliveries have already escaped, so a failed audit
                    // write can neither be rolled back nor retried here —
                    // but it must not be silently ignored either.
                    let audit = match self.entries.get(&cname) {
                        Some(VatEntry::Live(e)) => e.policy.audit,
                        _ => AuditLevel::Full,
                    };
                    let attrs = match audit {
                        AuditLevel::Full => Some(vec![
                            ("cell".into(), cname.clone()),
                            ("msg".into(), env.kind.clone()),
                            ("us".into(), elapsed_us.to_string()),
                        ]),
                        AuditLevel::None => None,
                        AuditLevel::Sampled(n) => {
                            let st = match self.audit_digests.get_mut(&cname) {
                                Some(st) => st,
                                None => self.audit_digests.entry(cname.clone()).or_default(),
                            };
                            st.0 += 1;
                            st.1 = audit_digest_step(&st.1, env.id);
                            if st.0 % u64::from(n.max(1)) == 0 {
                                Some(vec![
                                    ("cell".into(), cname.clone()),
                                    ("msg".into(), env.kind.clone()),
                                    ("us".into(), elapsed_us.to_string()),
                                    ("sampled".into(), n.to_string()),
                                    ("count".into(), st.0.to_string()),
                                    ("digest".into(), bytes_to_hex(&st.1)),
                                ])
                            } else {
                                None
                            }
                        }
                    };
                    // Buffer instead of appending one log record per turn:
                    // drained as packed `turn_batch` records on the lazy
                    // audit flush (see AUDIT_FLUSH_DELAY). The push cannot
                    // fail; append errors surface at drain time.
                    if let Some(a) = attrs {
                        self.audit_pending.push(a);
                        tb.audit_dirty = true;
                        if self.audit_pending.len() >= AUDIT_PENDING_DRAIN_AT {
                            self.drain_audit_pending();
                        }
                    } else if audit != AuditLevel::None {
                        tb.audit_dirty = true;
                    }
                    if let Some(k) = &env.dedup {
                        self.mark_seen(k);
                    }
                }
            }
            Ok(Err(e)) => {
                self.rollback(&cname, &env, &rollback_point, e.to_string(), elapsed_us)
                    .await;
            }
            Err(panic) => {
                let msg = panic_message(panic);
                self.rollback(&cname, &env, &rollback_point, msg, elapsed_us)
                    .await;
            }
        }
    }

    /// Stage a persist_on_turn turn: snapshot the cell and write it into the
    /// CAS (deferred), and write the turn's durable delivery set (auto-reply
    /// plus sends) as a second deferred CAS object. Returns the `turn.ok`
    /// attributes — carrying the outbox hash and the per-vat sequence — for
    /// the group commit. Nothing here is durable or visible yet.
    #[allow(clippy::too_many_arguments)]
    fn stage_turn(
        &mut self,
        cname: &str,
        kind: String,
        elapsed_us: u64,
        durable: &[Envelope],
        dedup_key: Option<&str>,
        redo: Option<Vec<u8>>,
        rebase: bool,
    ) -> Result<StagedTurn, CellError> {
        let prev_chain = self
            .live_entry(cname)
            .ok_or_else(|| CellError::NotFound(cname.to_string()))?
            .chain
            .clone();
        // Delta link when the cell tracks its changes and the chain is
        // within budget; otherwise a full checkpoint (as before).
        let link = match (&redo, &prev_chain) {
            // Read-only / no-op turn: the state is unchanged, so the turn
            // commits the current chain head again (no new object at all).
            (Some(redo), Some(c)) if redo.is_empty() => Some((None, c.clone())),
            (Some(redo), Some(c))
                if c.dseq < DELTA_MAX_LINKS
                    && c.chain_bytes + redo.len() as u64
                        <= (c.state_len / 2).max(DELTA_MIN_BUDGET) =>
            {
                let (hh, dh) = sieveplate_store::put_delta_deferred(
                    &self.store,
                    &c.base,
                    &c.head,
                    c.dseq + 1,
                    c.chain_bytes,
                    redo,
                )
                .map_err(CellError::from)?;
                self.metrics.inc(crate::metrics::Ctr::DeltaCommits, 1);
                self.metrics
                    .inc(crate::metrics::Ctr::DeltaBytes, redo.len() as u64);
                Some((
                    Some(dh),
                    Box::new(ChainPos {
                        base: c.base.clone(),
                        head: hh,
                        dseq: c.dseq + 1,
                        chain_bytes: c.chain_bytes + redo.len() as u64,
                        state_len: c.state_len,
                    }),
                ))
            }
            _ => None,
        };
        let (h, new_chain, delta_attrs) = match link {
            Some((dh, pos)) => {
                let mut attrs = Vec::new();
                if pos.dseq > 0 {
                    attrs.push(("base".to_string(), pos.base.clone()));
                    if let Some(dh) = dh {
                        attrs.push(("delta".to_string(), dh));
                    }
                    attrs.push(("dseq".to_string(), pos.dseq.to_string()));
                }
                (pos.head.clone(), Some(pos), attrs)
            }
            None => {
                let bytes = {
                    let e = self
                        .live_entry(cname)
                        .ok_or_else(|| CellError::NotFound(cname.to_string()))?;
                    e.cell.snapshot()?
                };
                self.metrics
                    .bump("state_bytes_serialized", bytes.len() as u64);
                let h = sieveplate_store::put_snapshot_deferred(&self.store, &bytes)
                    .map_err(CellError::from)?;
                let pos = (redo.is_some() || rebase).then(|| {
                    Box::new(ChainPos {
                        base: h.clone(),
                        head: h.clone(),
                        dseq: 0,
                        chain_bytes: 0,
                        state_len: bytes.len() as u64,
                    })
                });
                if pos.is_some() {
                    self.metrics.count("delta_checkpoints");
                }
                (h, pos, Vec::new())
            }
        };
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
        let mut attrs = vec![
            ("cell".into(), cname.to_string()),
            ("msg".into(), kind),
            ("us".into(), elapsed_us.to_string()),
            ("vat".into(), self.name.clone()),
            // Recovery pointer: the snapshot this turn committed. It is
            // durable (group store flush) BEFORE this record is appended.
            ("snap".into(), h.clone()),
        ];
        attrs.extend(delta_attrs);
        if let Some(k) = dedup_key {
            attrs.push(("dk".into(), k.to_string()));
        }
        if let Some((oh, oseq, n)) = &outbox_attr {
            attrs.push(("outbox".into(), oh.clone()));
            attrs.push(("oseq".into(), oseq.to_string()));
            attrs.push(("n".into(), n.to_string()));
        }
        let oseq = outbox_attr.map(|(_, s, _)| s).unwrap_or(0);
        // Everything staged: advance the (uncommitted) chain position so a
        // later turn of the same batch links onto this one. A failed group
        // commit puts `prev_chain` back.
        if let Some(VatEntry::Live(e)) = self.entries.get_mut(cname) {
            e.chain = new_chain;
        }
        Ok((h, oseq, attrs, prev_chain))
    }

    /// Group commit of every staged turn: ONE store flush (fsync all staged
    /// snapshot + outbox objects), append every `turn.ok`, ONE log flush —
    /// the commit point. Only after it succeeds are dedup keys marked seen
    /// and replies / outbox sends released. On any failure every staged
    /// turn fails: memory rolls back (in reverse, so each cell ends at the
    /// rollback point of its earliest staged turn), promises fail, nothing
    /// is delivered.
    async fn commit_group(&mut self, tb: &mut TurnBatch) {
        if tb.pending.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut tb.pending);
        tb.dedup.clear();
        let res = match self.commit_test_hooks(pending.len()) {
            Err(e) => Err(e),
            Ok(()) => {
                let turn_ok = pending.iter().map(|p| p.attrs.clone()).collect();
                self.committer.commit(Arc::clone(&self.log), turn_ok).await
            }
        };
        match res {
            Err(e) => {
                self.metrics
                    .bump("turn_commit_failed", pending.len() as u64);
                for p in pending.into_iter().rev() {
                    if let Some(VatEntry::Live(e)) = self.entries.get_mut(&p.cname) {
                        e.chain = p.prev_chain.clone();
                    }
                    self.rollback(
                        &p.cname,
                        &p.env,
                        &p.rollback_point,
                        format!("durable persistence failed: {e}"),
                        p.elapsed_us,
                    )
                    .await;
                }
            }
            Ok(()) => {
                self.metrics.inc(crate::metrics::Ctr::GroupCommits, 1);
                self.metrics
                    .bump("group_commit_turns", pending.len() as u64);
                for p in pending {
                    if let Some(k) = &p.env.dedup {
                        self.mark_seen(k);
                    }
                    self.publish_and_deliver(
                        &p.cname,
                        p.durable,
                        Some(p.oseq),
                        Some(p.snap),
                        p.elapsed_us,
                    )
                    .await;
                }
            }
        }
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
            if self.is_same_vat_cell(&item) {
                // Same-vat fast path: accepted into this vat's own queue
                // (the equivalent of the fabric accepting it into this
                // vat's mailbox, without the round trip).
                self.local.push_back(item);
                self.metrics.inc(crate::metrics::Ctr::OutboxDelivered, 1);
                self.metrics.inc(crate::metrics::Ctr::LocalFastPath, 1);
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
                continue;
            }
            match self.fabric.deliver(item.clone()).await {
                Ok(()) => {
                    self.metrics.inc(crate::metrics::Ctr::OutboxDelivered, 1);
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
                            self.metrics.inc(crate::metrics::Ctr::OutboxRelayed, 1);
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
        self.metrics.inc(crate::metrics::Ctr::TurnsOk, 1);
        self.metrics.sample(crate::metrics::Ser::TurnUs, elapsed_us);
    }

    /// An envelope the fast path may keep inside this vat: a plain message
    /// (not a reply, fault, ping, replica or 2PC envelope) to a cell this
    /// vat hosts (live or sleeping). Process-isolated cells are not vat
    /// entries, so their fabric proxy is never bypassed.
    fn is_same_vat_cell(&self, env: &Envelope) -> bool {
        env.to.host == self.host
            && env.to.vat == self.name
            && !env.to.cell.is_empty()
            && !is_special(env)
            && self.entries.contains_key(&env.to.cell)
    }

    async fn rollback(
        &mut self,
        cname: &str,
        env: &Envelope,
        rollback_point: &RollbackPoint,
        reason: String,
        elapsed_us: u64,
    ) {
        let mut respawn = false;
        if let Some(VatEntry::Live(entry)) = self.entries.get_mut(cname) {
            let undo = match rollback_point {
                // A restore that fails, or a pre-turn snapshot that was
                // never taken, leaves the turn's partial writes in memory:
                // fall through to the respawn below (review I4).
                RollbackPoint::Full(Ok(bytes)) => entry.cell.restore(bytes).map(|()| None),
                RollbackPoint::Full(Err(e)) => Err(CellError::Other(format!(
                    "no pre-turn snapshot to roll back to: {e}"
                ))),
                RollbackPoint::Tracked => match entry.cell.take_delta() {
                    Some(Ok(d)) => Ok(Some(d.undo)),
                    Some(Err(e)) => Err(e),
                    None => Err(CellError::Other("delta tracking lost".into())),
                },
                RollbackPoint::Undo(u) => Ok(Some(u.clone())),
                RollbackPoint::Lost => Err(CellError::Other("change set not captured".into())),
            };
            let res = undo.and_then(|u| match u {
                Some(u) if !u.is_empty() => entry.cell.apply_delta(&u),
                _ => Ok(()),
            });
            if let Err(e) = res {
                tracing::error!(cell = %cname, error = %e, "delta rollback failed; respawning from the last commit");
                entry.chain = None;
                respawn = true;
            }
        }
        if respawn {
            if let Err(e) = self.respawn(cname).await {
                // Never serve a cell whose memory holds a failed turn's
                // partial changes: put it to sleep on its last committed
                // snapshot (the next message rebuilds it from there), or
                // drop it from the vat when it never committed one.
                self.fault_cell(cname, &e);
            }
        }
        if let Some(VatEntry::Live(entry)) = self.entries.get_mut(cname) {
            entry.fail_count += 1;
        }
        self.metrics.inc(crate::metrics::Ctr::TurnsFailed, 1);
        self.metrics.inc(crate::metrics::Ctr::TurnsRolledBack, 1);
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
        let due = match self.live_entry(cname) {
            Some(e) => match e.policy.idle_policy() {
                Some(idle) => e.last_activity.elapsed() >= idle.after,
                None => false,
            },
            None => return,
        };
        if due {
            // Failure is already logged inside evict_batch(); the cell
            // simply stays live and is re-queued for a retry.
            let _ = self.passivate(&[cname.to_string()]).await;
        }
    }

    /// Pop every due idle deadline (bounded), validate it lazily against the
    /// cell's current activity, and evict all truly idle cells as ONE batch.
    /// Cost is proportional to the deadlines that came due — never to the
    /// number of cells, and sleeping stubs are not in the index at all.
    async fn sweep(&mut self) {
        // Deadlines falling due within the coalescing window are evicted
        // with this batch (a few ms early) so they share its flush.
        let now = Instant::now() + EVICT_COALESCE;
        let mut due: Vec<String> = Vec::new();
        let mut visited: u64 = 0;
        while let Some(Reverse((t, _))) = self.deadlines.peek() {
            if *t > now || due.len() >= MAX_EVICT_BATCH {
                break;
            }
            let Some(Reverse((t, name))) = self.deadlines.pop() else {
                break;
            };
            visited += 1;
            let Some(VatEntry::Live(e)) = self.entries.get_mut(&name) else {
                continue; // stale: evicted / destroyed since it was queued
            };
            if e.sched != Some(t) {
                continue; // stale: superseded by a newer queued deadline
            }
            let Some(idle) = e.policy.idle_policy() else {
                e.sched = None;
                continue;
            };
            let real = e.last_activity + idle.after;
            if real > now {
                // Activity since it was queued: push the real deadline.
                e.sched = Some(real);
                self.deadlines.push(Reverse((real, name)));
            } else {
                e.sched = None;
                due.push(name);
            }
        }
        if visited > 0 {
            self.metrics.inc(crate::metrics::Ctr::SweepVisits, visited);
        }
        if !due.is_empty() {
            self.passivate(&due).await;
        }
    }

    /// THE passivation point: every idle-deadline passivation goes through
    /// here (sweep and the post-turn check). Cells whose idle policy asks
    /// for migration are first offered to the placement policy (no-op when
    /// the vat has none), then the whole set is evicted as one batch.
    async fn passivate(&mut self, names: &[String]) -> Vec<Result<Hash, CellError>> {
        if let Some(hook) = self.idle_hook.clone() {
            for n in names {
                if let Some(VatEntry::Live(e)) = self.entries.get(n) {
                    if let Some(idle) = e.policy.idle_policy().filter(|p| p.migrate) {
                        self.metrics.count("idle_migrate_offered");
                        hook.on_idle(&self.name, n, &idle);
                    }
                }
            }
        }
        self.metrics.count("passivations");
        self.evict_batch(names).await
    }

    /// Everything this vat has staged is durable: drain deferred CAS writes
    /// and fsync the event log. Because the vat is a single task, a reply
    /// to this means every earlier turn, eviction and checkpoint of this vat
    /// has settled.
    fn settle(&mut self) -> Result<(), CellError> {
        self.drain_audit_pending();
        self.store.flush().map_err(CellError::from)?;
        self.log.flush().map_err(CellError::from)
    }

    /// Evict (scale to zero) one cell: a batch of one.
    async fn evict(&mut self, cname: &str) -> Result<Hash, CellError> {
        self.evict_batch(&[cname.to_string()])
            .await
            .pop()
            .unwrap_or_else(|| Err(CellError::NotFound(cname.to_string())))
    }

    /// Create a batch of cells in one control step: inject every cell
    /// (same replacement semantics as `Inject`), then append ONE
    /// `cell.create_batch` record covering the whole set and flush it
    /// once, before any queued turn can run. The record packs
    /// `name=template` per cell (the evict/wake batch convention) and,
    /// when callers supplied recovery specs, carries them verbatim in
    /// `specs` as a JSON array so restart recovery needs no per-cell
    /// `cell.spec` records. A repeated name in the batch keeps its
    /// first position but its last template/spec (last inject wins,
    /// matching sequential `Inject`). Results are in input order.
    fn create_batch(&mut self, cells: Vec<InjectCell>) -> Vec<Result<(), CellError>> {
        let mut results = Vec::with_capacity(cells.len());
        // (name, template, spec) in first-seen order, plus a name index.
        let mut packed: Vec<(String, String, String)> = Vec::new();
        let mut packed_idx: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        for item in cells {
            let InjectCell {
                name,
                template,
                cell,
                caps,
                policy,
                restart,
                spec,
            } = item;
            self.entries.remove(&name);
            self.entries.insert(
                name.clone(),
                VatEntry::Live(CellEntry {
                    cell,
                    caps,
                    policy,
                    max_restarts: restart.max_restarts,
                    template: template.clone(),
                    last_snapshot: None,
                    chain: None,
                    last_activity: Instant::now(),
                    fail_count: 0,
                    sched: None,
                }),
            );
            self.schedule(&name);
            match packed_idx.get(&name) {
                Some(&i) => packed[i] = (name, template, spec),
                None => {
                    packed_idx.insert(name.clone(), packed.len());
                    packed.push((name, template, spec));
                }
            }
            results.push(Ok(()));
        }
        if !packed.is_empty() {
            let packed_cells: Vec<String> = packed
                .iter()
                .map(|(n, t, _)| {
                    format!(
                        "{}={}",
                        sieveplate_store::escape_turn_batch_value(n),
                        sieveplate_store::escape_turn_batch_value(t)
                    )
                })
                .collect();
            let mut attrs = vec![
                ("vat".into(), self.name.clone()),
                ("n".into(), packed.len().to_string()),
                ("cells".into(), packed_cells.join(";")),
            ];
            let specs: Vec<&str> = packed.iter().map(|(_, _, s)| s.as_str()).collect();
            let specs_nonempty = specs.iter().filter(|s| !s.is_empty()).count();
            if specs_nonempty == specs.len() {
                attrs.push(("specs".into(), format!("[{}]", specs.join(","))));
            } else if specs_nonempty != 0 {
                tracing::warn!(
                    vat = %self.name,
                    total = specs.len(),
                    specs = specs_nonempty,
                    "cell.create_batch mixed spec/non-spec cells; omitting specs (recovery will skip this batch)"
                );
            }
            if let Err(e) = self.log.append("cell.create_batch", attrs) {
                self.metrics.count("log_flush_failed");
                tracing::error!(error = %e, "cell.create_batch append failed (batch specs may not be durable)");
            } else {
                let n = packed.len() as u64;
                self.metrics.bump("creates", n);
                self.metrics.count("create_batches");
                if let Err(e) = self.log.flush() {
                    self.metrics.count("log_flush_failed");
                    tracing::error!(
                        error = %e,
                        "cell.create_batch log flush failed (batch specs may not be durable)"
                    );
                }
            }
        }
        results
    }

    /// Destroy a batch of cells in one control step: remove every
    /// present cell, then append ONE `cell.destroy_batch` record and
    /// flush it once. Results are in input order; missing (or repeated)
    /// names report `NotFound`.
    fn destroy_batch(&mut self, names: &[String]) -> Vec<Result<(), CellError>> {
        let mut results = Vec::with_capacity(names.len());
        let mut removed: Vec<String> = Vec::new();
        for name in names {
            if self.entries.remove(name).is_some() {
                removed.push(name.clone());
                results.push(Ok(()));
            } else {
                results.push(Err(CellError::NotFound(name.clone())));
            }
        }
        if !removed.is_empty() {
            let packed_cells: Vec<String> = removed
                .iter()
                .map(|n| sieveplate_store::escape_turn_batch_value(n))
                .collect();
            let append = self.log.append(
                "cell.destroy_batch",
                vec![
                    ("vat".into(), self.name.clone()),
                    ("n".into(), removed.len().to_string()),
                    ("cells".into(), packed_cells.join(";")),
                ],
            );
            if let Err(e) = append {
                self.metrics.count("log_flush_failed");
                tracing::error!(error = %e, "cell.destroy_batch append failed (removals may not be durable)");
            } else {
                self.metrics.bump("destroys", removed.len() as u64);
                self.metrics.count("destroy_batches");
                if let Err(e) = self.log.flush() {
                    self.metrics.count("log_flush_failed");
                    tracing::error!(
                        error = %e,
                        "cell.destroy_batch log flush failed (removals may not be durable)"
                    );
                }
            }
        }
        results
    }

    /// Evict a batch of cells: snapshot → deferred CAS put for each, then
    /// ONE `store.flush()` — the commit point for all of them — then publish
    /// every stub, append the `cell.evict` audit records and ONE log flush.
    ///
    /// Durability contract (unchanged from the per-cell path): a stub (and
    /// the hash returned to the caller — an implicit durability claim) is
    /// only published after its snapshot bytes are fsynced. A cell whose
    /// snapshot / put fails stays live and gets `Err`; if the shared flush
    /// fails, EVERY staged cell stays live and gets `Err`. Cells kept live
    /// are re-queued for a retry. Results are in input order.
    async fn evict_batch(&mut self, names: &[String]) -> Vec<Result<Hash, CellError>> {
        let mut results: Vec<Option<Result<Hash, CellError>>> =
            (0..names.len()).map(|_| None).collect();
        let retry_at = Instant::now();
        let mut failed_live: Vec<(String, Duration)> = Vec::new();
        // (index, name, entry, hash, decoded hash)
        type Staged = (usize, String, CellEntry, Hash, [u8; 32]);
        let mut staged: Vec<Staged> = Vec::new();
        for (i, cname) in names.iter().enumerate() {
            let Some(removed) = self.entries.remove(cname) else {
                results[i] = Some(Err(CellError::NotFound(cname.clone())));
                continue;
            };
            let entry = match removed {
                VatEntry::Live(e) => e,
                other => {
                    // Already asleep: nothing to evict. Put the stub back.
                    self.entries.insert(cname.clone(), other);
                    results[i] = Some(Err(CellError::NotFound(cname.clone())));
                    continue;
                }
            };
            let base_hash = entry.last_snapshot.as_ref().map(bytes_to_hex);
            let staged_hash = entry
                .cell
                .snapshot()
                .and_then(|bytes| {
                    let h = sieveplate_store::content_hash(&bytes);
                    if base_hash.as_deref() == Some(h.as_str()) {
                        // Snapshot unchanged since last persisted commit; no CAS write needed.
                        return Ok(h);
                    }
                    sieveplate_store::put_snapshot_deferred_with_base(
                        &self.store,
                        &bytes,
                        base_hash.as_deref(),
                    )
                    .map_err(CellError::from)
                })
                .and_then(|h| match hex_to_bytes32(&h) {
                    Some(b) => Ok((h, b)),
                    None => Err(CellError::Store("invalid snapshot hash".into())),
                });
            match staged_hash {
                Ok((h, b)) => staged.push((i, cname.clone(), entry, h, b)),
                Err(e) => {
                    tracing::warn!(cell = %cname, error = %e, "snapshot persist failed before eviction");
                    failed_live.push((cname.clone(), Self::retry_delay(&entry.policy)));
                    self.entries.insert(cname.clone(), VatEntry::Live(entry));
                    results[i] = Some(Err(e));
                }
            }
        }
        if !staged.is_empty() {
            match self.store_flush() {
                Err(e) => {
                    let msg = e.to_string();
                    tracing::warn!(cells = staged.len(), error = %msg, "snapshot flush failed before eviction; all cells of the batch stay live");
                    for (i, cname, entry, _, _) in staged {
                        failed_live.push((cname.clone(), Self::retry_delay(&entry.policy)));
                        self.entries.insert(cname, VatEntry::Live(entry));
                        results[i] = Some(Err(CellError::Store(format!(
                            "snapshot flush failed before eviction: {msg}"
                        ))));
                    }
                }
                Ok(_) => {
                    let n = staged.len() as u64;
                    let mut packed: Vec<String> = Vec::with_capacity(staged.len());
                    for (i, cname, entry, h, snap) in staged {
                        self.entries.insert(
                            cname.clone(),
                            VatEntry::Stub(CellStub {
                                template: entry.template,
                                caps: std::sync::Arc::new(entry.caps),
                                policy: entry.policy,
                                snapshot: snap,
                                last_activity: entry.last_activity,
                            }),
                        );
                        packed.push(format!(
                            "{}={h}",
                            sieveplate_store::escape_turn_batch_value(&cname)
                        ));
                        tracing::debug!(cell = %cname, hash = %h, "cell evicted to store");
                        results[i] = Some(Ok(h));
                    }
                    if packed.len() > 1 {
                        let _ = self.log.append(
                            "cell.evict_batch",
                            vec![
                                ("vat".into(), self.name.clone()),
                                ("n".into(), packed.len().to_string()),
                                ("cells".into(), packed.join(";")),
                            ],
                        );
                    } else if let Some(one) = packed.first() {
                        if let Some((cname, h)) = one.split_once('=') {
                            let _ = self.log.append(
                                "cell.evict",
                                vec![
                                    ("cell".into(), cname.to_string()),
                                    ("vat".into(), self.name.clone()),
                                    ("snap".into(), h.to_string()),
                                ],
                            );
                        }
                    }
                    self.metrics.inc(crate::metrics::Ctr::Evictions, n);
                    self.metrics.count("evict_batches");
                    // The evictions are already durable (store flush above)
                    // and the stubs — the commit pointers — are published,
                    // so they stand; the `cell.evict` records are audit-only.
                    // A failed flush is still surfaced deliberately.
                    if let Err(e) = self.log.flush() {
                        self.metrics.count("log_flush_failed");
                        tracing::error!(
                            error = %e,
                            "cell.evict log flush failed (audit records may not be durable; evictions themselves are durable)"
                        );
                    }
                }
            }
        }
        for (cname, delay) in failed_live {
            self.schedule_retry(&cname, retry_at + delay);
        }
        results
            .into_iter()
            .map(|r| r.unwrap_or_else(|| Err(CellError::Store("evict: no result".into()))))
            .collect()
    }

    fn rebuild_from_stub(&self, stub: &CellStub) -> Result<CellEntry, CellError> {
        Self::rebuild_from_stub_parts(&self.registry, &self.store, stub)
    }

    fn rebuild_from_stub_parts(
        registry: &TemplateRegistry,
        store: &ContentStore,
        stub: &CellStub,
    ) -> Result<CellEntry, CellError> {
        let mut cell = registry.build(&stub.template)?;
        let restored =
            crate::cell::restore_from_store(&mut cell, store, &bytes_to_hex(&stub.snapshot))?
                .ok_or_else(|| CellError::Store("snapshot object missing".into()))?;
        let chain = cell
            .supports_delta()
            .then(|| Box::new(ChainPos::from_restored(restored)));
        Ok(CellEntry {
            chain,
            cell,
            caps: (*stub.caps).clone(),
            policy: stub.policy.clone(),
            max_restarts: RestartPolicy::default().max_restarts,
            template: stub.template.clone(),
            last_snapshot: Some(stub.snapshot),
            last_activity: Instant::now(),
            fail_count: 0,
            sched: None,
        })
    }

    /// Supervisor respawn: rebuild from template + last persisted snapshot.
    /// A cell whose rollback AND respawn failed: its memory may hold a
    /// failed turn's partial changes, so it must not stay live (review
    /// I4). With a committed snapshot it becomes a sleeping stub on that
    /// snapshot (a later message wakes it from committed state); without
    /// one (it never committed) it is removed from the vat.
    fn fault_cell(&mut self, cname: &str, why: &CellError) {
        let Some(VatEntry::Live(entry)) = self.entries.remove(cname) else {
            return;
        };
        let snapshot = entry.last_snapshot;
        if let Some(snap) = snapshot {
            self.entries.insert(
                cname.to_string(),
                VatEntry::Stub(CellStub {
                    template: entry.template,
                    caps: std::sync::Arc::new(entry.caps),
                    policy: entry.policy,
                    snapshot: snap,
                    last_activity: entry.last_activity,
                }),
            );
        }
        let _ = self.log.append(
            "cell.fault",
            vec![
                ("cell".into(), cname.to_string()),
                ("error".into(), why.to_string()),
                (
                    "action".into(),
                    if snapshot.is_some() {
                        "sleep"
                    } else {
                        "remove"
                    }
                    .into(),
                ),
            ],
        );
        tracing::error!(
            cell = %cname,
            error = %why,
            "rollback and respawn both failed; cell taken out of service"
        );
    }

    async fn respawn(&mut self, cname: &str) -> Result<(), CellError> {
        let (template, last_snapshot) = {
            let e = self
                .live_entry(cname)
                .ok_or(CellError::NotFound(cname.into()))?;
            (e.template.clone(), e.last_snapshot)
        };
        let mut cell = self.registry.build(&template)?;
        let mut last_snapshot_new = None;
        let mut chain = None;
        if let Some(h) = &last_snapshot {
            if let Some(r) =
                crate::cell::restore_from_store(&mut cell, &self.store, &bytes_to_hex(h))?
            {
                last_snapshot_new = Some(*h);
                chain = cell
                    .supports_delta()
                    .then(|| Box::new(ChainPos::from_restored(r)));
            }
        }
        if let Some(VatEntry::Live(entry)) = self.entries.get_mut(cname) {
            entry.cell = cell;
            entry.chain = chain;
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
                        max_restarts: restart.max_restarts,
                        template,
                        last_snapshot: None,
                        chain: None,
                        last_activity: Instant::now(),
                        fail_count: 0,
                        sched: None,
                    }),
                );
                self.schedule(&name);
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
                                caps: std::sync::Arc::new(caps),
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
            VatCtrl::EvictMany { names, reply } => {
                let _ = reply.send(self.evict_batch(&names).await);
                false
            }
            VatCtrl::WakeMany { names, reply } => {
                // Fast path: sequential wake preserves all existing semantics
                // (including duplicate names). Parallelise only the common case:
                // >1 unique stub wakes, no duplicates.
                let mut seen: HashSet<&str> = HashSet::new();
                let mut has_dups = false;
                let mut stub_count = 0usize;
                for n in &names {
                    if !seen.insert(n.as_str()) {
                        has_dups = true;
                    }
                    if matches!(self.entries.get(n.as_str()), Some(VatEntry::Stub(_))) {
                        stub_count += 1;
                    }
                }
                if has_dups || stub_count <= 1 {
                    let mut out = Vec::with_capacity(names.len());
                    let mut packed: Vec<String> = Vec::new();
                    for name in &names {
                        let started = Instant::now();
                        match self.wake_if_sleeping(name) {
                            Ok(WakeOutcome::Woke) => {
                                let us = started.elapsed().as_micros() as u64;
                                self.metrics.sample(crate::metrics::Ser::WakeUs, us);
                                packed.push(format!(
                                    "{}={us}",
                                    sieveplate_store::escape_turn_batch_value(name)
                                ));
                                out.push(Ok(us));
                            }
                            Ok(WakeOutcome::AlreadyLive) => out.push(Ok(0)),
                            Ok(WakeOutcome::Unknown) => {
                                out.push(Err(CellError::NotFound(name.clone())))
                            }
                            Err(e) => out.push(Err(e)),
                        }
                    }
                    if packed.len() > 1 {
                        let _ = self.log.append(
                            "cell.wake_batch",
                            vec![
                                ("vat".into(), self.name.clone()),
                                ("n".into(), packed.len().to_string()),
                                ("cells".into(), packed.join(";")),
                            ],
                        );
                    } else if let Some(one) = packed.first() {
                        if let Some((cname, us)) = one.split_once('=') {
                            let _ = self.log.append(
                                "cell.wake",
                                vec![
                                    ("cell".into(), cname.to_string()),
                                    ("us".into(), us.to_string()),
                                ],
                            );
                        }
                    }
                    let _ = reply.send(out);
                } else {
                    // Parallel rebuild: identify stubs/live/unknown in input order,
                    // rebuild stubs on blocking threads, then apply on this vat task.
                    enum WakeSlot {
                        AlreadyLive,
                        Unknown(String),
                        Stub(String, CellStub),
                    }
                    let mut slots: Vec<WakeSlot> = Vec::with_capacity(names.len());
                    let mut stub_idxs: Vec<usize> = Vec::new();
                    for name in &names {
                        match self.entries.get(name) {
                            Some(VatEntry::Live(_)) => slots.push(WakeSlot::AlreadyLive),
                            Some(VatEntry::Stub(_)) => {
                                if let Some(VatEntry::Stub(stub)) = self.entries.remove(name) {
                                    stub_idxs.push(slots.len());
                                    slots.push(WakeSlot::Stub(name.clone(), stub));
                                } else {
                                    slots.push(WakeSlot::Unknown(name.clone()));
                                }
                            }
                            None => slots.push(WakeSlot::Unknown(name.clone())),
                        }
                    }

                    let mut rebuilt: Vec<(usize, Result<CellEntry, CellError>, u128)> =
                        Vec::with_capacity(stub_idxs.len());
                    let mut joins = tokio::task::JoinSet::new();
                    for idx in stub_idxs {
                        if let WakeSlot::Stub(_, ref stub) = slots[idx] {
                            let registry = Arc::clone(&self.registry);
                            let store = Arc::clone(&self.store);
                            let stub = stub.clone();
                            joins.spawn_blocking(move || {
                                let started = Instant::now();
                                let r = Self::rebuild_from_stub_parts(&registry, &store, &stub);
                                (idx, r, started.elapsed().as_micros())
                            });
                        }
                    }
                    while let Some(res) = joins.join_next().await {
                        match res {
                            Ok(v) => rebuilt.push(v),
                            Err(e) => {
                                tracing::error!(error = %e, "wake rebuild task failed");
                            }
                        }
                    }
                    rebuilt.sort_by_key(|(idx, _, _)| *idx);

                    let mut apply: HashMap<usize, Result<u64, CellError>> = HashMap::new();
                    let mut packed: Vec<String> = Vec::new();
                    for (idx, r, us) in rebuilt {
                        match r {
                            Ok(entry) => {
                                let cname = match &slots[idx] {
                                    WakeSlot::Stub(n, _) => n.clone(),
                                    _ => String::new(),
                                };
                                self.entries.insert(cname.clone(), VatEntry::Live(entry));
                                self.schedule(&cname);
                                let us = us as u64;
                                self.metrics.sample(crate::metrics::Ser::WakeUs, us);
                                packed.push(format!(
                                    "{}={us}",
                                    sieveplate_store::escape_turn_batch_value(&cname)
                                ));
                                apply.insert(idx, Ok(us));
                            }
                            Err(e) => {
                                apply.insert(idx, Err(e));
                            }
                        }
                    }

                    let mut out = Vec::with_capacity(slots.len());
                    for (i, slot) in slots.iter().enumerate() {
                        match slot {
                            WakeSlot::AlreadyLive => out.push(Ok(0)),
                            WakeSlot::Unknown(name) => {
                                out.push(Err(CellError::NotFound(name.clone())))
                            }
                            WakeSlot::Stub(_, _) => {
                                out.push(apply.remove(&i).unwrap_or_else(|| {
                                    Err(CellError::Store("wake rebuild missing result".into()))
                                }));
                            }
                        }
                    }

                    if packed.len() > 1 {
                        let _ = self.log.append(
                            "cell.wake_batch",
                            vec![
                                ("vat".into(), self.name.clone()),
                                ("n".into(), packed.len().to_string()),
                                ("cells".into(), packed.join(";")),
                            ],
                        );
                    } else if let Some(one) = packed.first() {
                        if let Some((cname, us)) = one.split_once('=') {
                            let _ = self.log.append(
                                "cell.wake",
                                vec![
                                    ("cell".into(), cname.to_string()),
                                    ("us".into(), us.to_string()),
                                ],
                            );
                        }
                    }
                    let _ = reply.send(out);
                }
                false
            }
            VatCtrl::CreateMany { cells, reply } => {
                let _ = reply.send(self.create_batch(cells));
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
            VatCtrl::DestroyMany { names, reply } => {
                let _ = reply.send(self.destroy_batch(&names));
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
            VatCtrl::Settle { reply } => {
                let _ = reply.send(self.settle());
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
        {
            let e = self
                .entries
                .get_mut(cname)
                .ok_or_else(|| CellError::NotFound(cname.to_string()))?;
            let VatEntry::Live(e) = e else {
                return Err(CellError::NotFound(cname.to_string()));
            };
            // Chain-aware (the rollback point may be a delta head).
            crate::cell::restore_from_store(&mut e.cell, &self.store, rollback_hash)?
                .ok_or_else(|| CellError::NotFound(format!("rollback object {rollback_hash}")))?;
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
            e.chain = None;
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
                        audit: e.policy.audit,
                        caps,
                        snapshot_hash: h,
                    })
                    .map_err(|err| CellError::Store(err.to_string()))
            }),
            Some(VatEntry::Stub(s)) => {
                // Exports are portable full snapshots: a stub resting on a
                // delta chain is materialized (base + deltas, verified) and
                // stored as one full snapshot first.
                let mut snapshot_hash = hex_encode_bytes32(&s.snapshot);
                if sieveplate_store::is_delta_snapshot(&self.store, &snapshot_hash)? {
                    let bytes = crate::cell::materialize_snapshot(
                        &self.registry,
                        &s.template,
                        &self.store,
                        &snapshot_hash,
                    )?
                    .ok_or_else(|| CellError::Store("snapshot object missing".into()))?;
                    snapshot_hash = sieveplate_store::put_snapshot(&self.store, &bytes)?;
                }
                bincode::serialize(&s.caps)
                    .map(|caps| VatCellExport {
                        name: name.to_string(),
                        template: s.template.clone(),
                        persist_on_turn: s.policy.persist_on_turn,
                        audit: s.policy.audit,
                        caps,
                        snapshot_hash,
                    })
                    .map_err(|err| CellError::Store(err.to_string()))
            }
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

fn entry_restart(entries: &mut FastMap<String, VatEntry>, cname: &str) -> RestartCheck {
    let e = match entries.get(cname) {
        Some(VatEntry::Live(e)) => e,
        _ => return RestartCheck { exceeded: false },
    };
    RestartCheck {
        exceeded: e.fail_count > e.max_restarts,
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

/// Sleep until `t`, or forever when there is no deadline.
async fn sleep_until_opt(t: Option<Instant>) {
    match t {
        Some(t) => tokio::time::sleep_until(tokio::time::Instant::from_std(t)).await,
        None => std::future::pending::<()>().await,
    }
}

#[cfg(test)]
pub(crate) mod test_hooks {
    //! Per-store fault injection / observation for the vat unit tests,
    //! keyed by the `ContentStore` Arc address of the vat under test.
    use std::collections::HashMap;
    use std::sync::Mutex;

    #[derive(Default)]
    pub struct Hooks {
        pub fail_store_flush: bool,
        pub store_flushes: u64,
        /// (turns covered, deliveries already released) per group flush.
        pub group_flushes: Vec<(usize, u64)>,
        /// Lazy fsyncs of audit-only (persist_on_turn = false) records.
        pub audit_flushes: u64,
    }

    static HOOKS: Mutex<Option<HashMap<usize, Hooks>>> = Mutex::new(None);

    pub fn with<R>(key: usize, f: impl FnOnce(&mut Hooks) -> R) -> R {
        let mut g = HOOKS.lock().unwrap_or_else(|p| p.into_inner());
        f(g.get_or_insert_with(HashMap::new).entry(key).or_default())
    }
}

/// AssertUnwindSafe re-export (keeps the vat import list tidy).
use std::panic::AssertUnwindSafe;

#[cfg(test)]
#[path = "vat_tests.rs"]
mod tests;

#[cfg(test)]
mod entry_size_guard {
    /// Every sleeping cell costs one `VatEntry` in the vat's hash map (times
    /// the map's bucket overhead), so its size sets memory per cell at
    /// millions of cells. Main was 184 B before the validation merges; the
    /// delta chain position is boxed and only `max_restarts` is kept to stay
    /// there. This guard stops a new inline field from quietly growing it.
    #[test]
    fn vat_entry_stays_small() {
        let size = std::mem::size_of::<super::VatEntry>();
        assert!(size <= 184, "VatEntry grew to {size} bytes (main: 184)");
    }
}
