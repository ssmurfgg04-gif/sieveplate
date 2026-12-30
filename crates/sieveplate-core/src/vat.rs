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
type FastSet<K> = HashSet<K, foldhash::fast::RandomState>;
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
use crate::port::{Name, Port};
use crate::post::{Post, PostKey, Seen, Verdict};
use crate::promise::Promises;
use crate::relay::{OutboxItem, OutboxRelay, SendOrigin, Unsettled};
use crate::route::{Receipts, Route};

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
    /// How the committed (or staged) state is stored, for the next durable
    /// turn to build on; `None` = that one stores the whole state.
    chain: Option<Box<Saved>>,
    last_activity: Instant,
    fail_count: u32,
    /// The idle deadline this cell currently has queued in the vat's
    /// deadline heap (`None` = not queued). A heap entry whose instant does
    /// not match this value is stale and is discarded when popped (lazy
    /// invalidation), so each live cell owns at most one live heap entry
    /// and a turn never touches the heap if the cell is already queued.
    sched: Option<Instant>,
}

/// How a cell's last saved state is stored.
#[derive(Debug, Clone)]
enum Saved {
    /// A cell with incremental state: its place on a chain of deltas.
    Delta(ChainPos),
    /// Any other cell with more than a little state: its chunks.
    Chunks(sieveplate_store::StoredChunks),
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
    fn restored(r: crate::cell::RestoredSnapshot) -> Box<Saved> {
        Box::new(Saved::Delta(Self::from_restored(r)))
    }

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

/// A vat that has just answered several callers waits up to 1 ms for the first
/// to send again, unless this many other vats are busy with durable turns.
const WAIT_BELOW_BUSY_VATS: usize = 4;

/// Upper bound on envelopes processed (and group-committed) together when
/// several are already queued in the mailbox.
const MAX_TURN_BATCH: usize = 64;
/// Threads that read the states of sleeping cells for one vat at a time
/// (see [`Vat::wake_ahead`]).
const WAKE_THREADS: usize = 32;
/// Room for this many cells is always kept (see [`Vat::give_back_room`]).
const KEEP_ROOM: usize = 1024;

/// Same-vat fast-path turns run per batch before the vat looks at its
/// mailbox (and control commands) again.
const MAX_LOCAL_TURNS: usize = 1024;
/// Deferred cross-vat sends (see `Vat::remote_out`) are released at the
/// latest after this many are queued or this many same-vat turns ran, so
/// deferral never holds a send longer than about one mailbox batch.
const REMOTE_FLUSH_AT: usize = 64;

fn is_special(env: &Envelope) -> bool {
    // Every runtime kind starts with "__" (`Envelope::is_reserved_kind`):
    // one byte compare rejects every ordinary message.
    if !env.kind.as_bytes().starts_with(b"__") {
        return false;
    }
    env.kind == Envelope::KIND_REPLY
        || env.kind == Envelope::KIND_FAULT
        || env.kind == Envelope::KIND_PING
        || env.kind == Envelope::KIND_REPLICA_PUT
        || env.kind == Envelope::KIND_ACK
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
    cname: Name,
    env: Envelope,
    rollback_point: RollbackPoint,
    /// Chain position before this turn staged (restored on rollback).
    prev_chain: Option<Box<Saved>>,
    durable: Vec<Envelope>,
    /// Sends for the cell's [`Post`], once the turn is committed.
    posted: Vec<Envelope>,
    /// If the message came from a post: its stream, and what had been read
    /// of that before.
    read: Option<(String, Option<Seen>)>,
    snap: Hash,
    oseq: u64,
    attrs: Vec<(String, String)>,
    elapsed_us: u64,
}

/// (snapshot hash, outbox seq, `turn.ok` attributes, chain position before
/// staging) of a staged turn.
type StagedTurn = (Hash, u64, Vec<(String, String)>, Option<Box<Saved>>);

#[derive(Default)]
struct TurnBatch {
    pending: Vec<PendingTurn>,
    /// Cells that ran a turn in this batch (supervisor + idle bookkeeping
    /// runs once the batch is committed).
    touched: Vec<Name>,
    /// Dedup keys staged in this batch but not yet marked seen.
    dedup: HashSet<String>,
    /// A non-durable audit entry was buffered this batch; schedule the lazy
    /// audit flush once at the end.
    audit_dirty: bool,
    /// Marks this vat active for the host-wide group committer.
    active: Option<crate::committer::ActiveGuard>,
}

/// Audit-only entries of non-durable turns, packed in place in
/// `turn_batch` form as each turn ends (the bytes
/// `sieveplate_store::pack_turn_batch_entries` would produce), so a turn's
/// audit record costs no allocation of its own.
#[derive(Default)]
struct AuditBuf {
    /// Packed chunks of exactly `AUDIT_RECORD_MAX_ENTRIES` entries, oldest
    /// first.
    full: Vec<String>,
    /// The chunk being filled, and its entry count.
    cur: String,
    cur_n: usize,
}

/// Decimal digits of `v` in `buf`, without the `fmt` machinery (same text
/// as `v.to_string()`; this runs once per audited turn).
fn fmt_u64(mut v: u64, buf: &mut [u8; 20]) -> &str {
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    // Only ASCII digits were written.
    std::str::from_utf8(&buf[i..]).unwrap_or("0")
}

impl AuditBuf {
    fn is_empty(&self) -> bool {
        self.full.is_empty() && self.cur_n == 0
    }

    fn len(&self) -> usize {
        self.full.len() * AUDIT_RECORD_MAX_ENTRIES + self.cur_n
    }

    fn push<'a>(&mut self, attrs: impl IntoIterator<Item = (&'a str, &'a str)>) {
        if self.cur_n == AUDIT_RECORD_MAX_ENTRIES {
            let cap = self.cur.len();
            self.full
                .push(std::mem::replace(&mut self.cur, String::with_capacity(cap)));
            self.cur_n = 0;
        }
        sieveplate_store::push_turn_batch_entry(&mut self.cur, self.cur_n == 0, attrs);
        self.cur_n += 1;
    }

    /// The `audit: full` entry of one turn: `cell`, `msg`, `us`.
    fn push_full(&mut self, cell: &str, kind: &str, us: u64) {
        let mut buf = [0u8; 20];
        let num = fmt_u64(us, &mut buf);
        if self.cur_n == AUDIT_RECORD_MAX_ENTRIES {
            let cap = self.cur.len();
            self.full
                .push(std::mem::replace(&mut self.cur, String::with_capacity(cap)));
            self.cur_n = 0;
        }
        sieveplate_store::push_turn_batch_full(&mut self.cur, self.cur_n == 0, cell, kind, num);
        self.cur_n += 1;
    }

    /// Every pending chunk with its entry count, oldest first; the buffer is
    /// left empty (the current chunk's capacity is kept).
    fn take_chunks(&mut self) -> Vec<(String, usize)> {
        let mut out: Vec<(String, usize)> = std::mem::take(&mut self.full)
            .into_iter()
            .map(|c| (c, AUDIT_RECORD_MAX_ENTRIES))
            .collect();
        if self.cur_n > 0 {
            let cap = self.cur.len();
            out.push((
                std::mem::replace(&mut self.cur, String::with_capacity(cap)),
                self.cur_n,
            ));
            self.cur_n = 0;
        }
        out
    }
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

/// One cell's portable description together with its state bytes.
pub type CellState = Result<(VatCellExport, Vec<u8>), CellError>;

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

/// A cell's state and its [`Post`], if it has one.
pub type CellStatePost = (CellState, Option<Post>);

/// Requests that travel beside the mailbox because [`VatCtrl`] is an
/// exhaustive public enum: another variant would break code that matches
/// on it. Any control step serves them first, in order.
enum SideRequest {
    /// [`VatHandle::export_posts`]
    Export {
        names: Vec<String>,
        reply: oneshot::Sender<Vec<CellStatePost>>,
    },
    /// [`VatHandle::set_post`]
    SetPost { name: String, post: Post },
    /// [`VatHandle::settle_post`]
    SettlePost {
        name: String,
        birth: u64,
        to: String,
        through: u64,
    },
    /// [`VatHandle::recover_stubs`]
    RecoverStubs {
        stubs: Vec<RecoveredStub>,
        reply: oneshot::Sender<Vec<Result<(), CellError>>>,
    },
}
type SideQueue = Arc<std::sync::Mutex<Vec<SideRequest>>>;

/// A sleeping cell to register again after a restart
/// ([`VatHandle::recover_stubs`]).
#[derive(Debug, Clone)]
pub struct RecoveredStub {
    pub name: String,
    pub template: String,
    pub caps: CapTable,
    pub policy: SleepPolicy,
    /// Hash of its last committed snapshot.
    pub snapshot: String,
}

/// Handle to a running vat.
#[derive(Clone)]
pub struct VatHandle {
    pub name: String,
    tx: mpsc::Sender<VatInput>,
    side: SideQueue,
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
        self.answer(rx).await?
    }

    /// The vat's answer to a [`VatCtrl`]. A question that reaches the
    /// mailbox just as the vat is stopped stays there unread, for as long as
    /// anybody could still send: waiting for the answer alone would have no
    /// end.
    async fn answer<T>(&self, mut rx: oneshot::Receiver<T>) -> Result<T, CellError> {
        tokio::select! {
            biased;
            r = &mut rx => r.ok(),
            _ = self.tx.closed() => rx.try_recv().ok(),
        }
        .ok_or_else(|| CellError::VatClosed(self.name.clone()))
    }

    pub async fn ctrl(&self, c: VatCtrl) -> Result<(), CellError> {
        self.tx
            .send(VatInput::Ctrl(c))
            .await
            .map_err(|_| CellError::VatClosed(self.name.clone()))
    }

    /// The current state of several cells, taken in one vat step (no turn
    /// runs in between) and handed over in memory: nothing is written to
    /// the local content store, and `snapshot_hash` is left empty. One
    /// result per name, in order.
    pub async fn export_states(&self, names: Vec<String>) -> Result<Vec<CellState>, CellError> {
        let v = self.export_posts(names).await?;
        Ok(v.into_iter().map(|(state, _)| state).collect())
    }

    /// [`Self::export_states`], with each cell's [`Post`] as of that moment.
    pub async fn export_posts(&self, names: Vec<String>) -> Result<Vec<CellStatePost>, CellError> {
        let (reply, rx) = oneshot::channel();
        self.aside(SideRequest::Export { names, reply });
        self.serve_side(rx).await
    }

    /// [`VatCtrl::RecoverStub`] for many cells in one step. One result per
    /// cell, in order.
    pub async fn recover_stubs(
        &self,
        stubs: Vec<RecoveredStub>,
    ) -> Result<Vec<Result<(), CellError>>, CellError> {
        let (reply, rx) = oneshot::channel();
        self.aside(SideRequest::RecoverStubs { stubs, reply });
        self.serve_side(rx).await
    }

    /// Give a cell a [`Post`]: from now on, what it sends to other cells
    /// waits there for whoever keeps the cell. Call it before the cell is
    /// made or imported; the post goes when the cell is destroyed.
    pub fn set_post(&self, name: &str, post: Post) {
        self.aside(SideRequest::SetPost {
            name: name.to_string(),
            post,
        });
    }

    /// The receiver `to` (its key in the sender's [`Post::out`]) has saved
    /// every message up to number `through`: they leave the post of `name`
    /// with its next export.
    pub fn settle_post(&self, name: &str, birth: u64, to: &str, through: u64) {
        self.aside(SideRequest::SettlePost {
            name: name.to_string(),
            birth,
            to: to.to_string(),
            through,
        });
    }

    fn aside(&self, r: SideRequest) {
        self.side.lock().unwrap_or_else(|p| p.into_inner()).push(r);
    }

    /// Have the vat serve the side queue, and take the answer from `rx`.
    async fn serve_side<T>(&self, mut rx: oneshot::Receiver<T>) -> Result<T, CellError> {
        let closed = || CellError::VatClosed(self.name.clone());
        // Any control step serves the queue first; waking nobody does
        // nothing else. Its answer also tells whether the vat is alive.
        let (bell, rung) = oneshot::channel();
        self.ctrl(VatCtrl::WakeMany {
            names: Vec::new(),
            reply: bell,
        })
        .await?;
        self.answer(rung).await?;
        rx.try_recv().map_err(|_| closed())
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
    side: SideQueue,
    entries: FastMap<String, VatEntry>,
    /// How many cells `entries` has room for (see [`Vat::give_back_room`]).
    most_entries: usize,
    /// A cell was woken since this was last looked at: more of the waiting
    /// messages may be for sleeping cells (see [`Vat::wake_ahead`]).
    woke: bool,
    /// Turns saved by the last group commit.
    answered: usize,
    /// The mail of the cells that have a post (cluster mode), awake or not.
    posts: FastMap<String, Post>,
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
    /// Buffered audit-only `turn.ok` entries not yet appended to the log,
    /// already packed in `turn_batch` form; drained as packed records on
    /// flush (see `AUDIT_FLUSH_DELAY`).
    audit: AuditBuf,
    /// Reused per-turn buffers (turn-path allocation work): the outbox a
    /// non-durable turn collects its sends in, the batch bookkeeping, the
    /// set that dedups touched cells, and the mailbox batch. Each keeps its
    /// capacity, so a warm vat turns without growing them again.
    turn_outbox: Vec<Envelope>,
    tb_spare: TurnBatch,
    touched_seen: FastSet<Name>,
    batch_buf: Vec<Envelope>,
    idle_hook: Option<Arc<dyn crate::cell::IdleHook>>,
    /// Same-vat fast path: envelopes released by a committed turn of this
    /// vat to a cell of this vat. They are run before any new mailbox input
    /// is admitted, in the order they were released (per-sender FIFO holds:
    /// every same-vat send of a sender takes this queue). They never leave
    /// the vat, so they skip the fabric lookup and the mailbox round trip.
    local: VecDeque<Envelope>,
    /// Cross-vat sends of committed non-durable turns, released in order
    /// at the end of the batch (or earlier, see [`REMOTE_FLUSH_AT`])
    /// instead of mid-turn. Waking the receiving vat as the LAST thing this
    /// vat does before it yields lets the scheduler run the receiver on
    /// this same worker thread; a wake-up followed by more work on this
    /// vat hands the receiver to another (often parked) thread instead.
    remote_out: Vec<Envelope>,
    #[allow(dead_code)]
    mvcc: crate::mvcc::MvccStore<String, Vec<u8>>,
}

/// Spawn a vat as a tokio task; returns its handle.
pub fn spawn(deps: VatDeps) -> VatHandle {
    let (tx, rx) = mpsc::channel(deps.mailbox_capacity);
    let side = SideQueue::default();
    let vat = Vat {
        side: side.clone(),
        posts: FastMap::default(),
        host: deps.host,
        name: deps.name.clone(),
        entries: FastMap::default(),
        most_entries: 0,
        woke: false,
        answered: 0,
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
        audit: AuditBuf::default(),
        turn_outbox: Vec::new(),
        tb_spare: TurnBatch::default(),
        touched_seen: FastSet::default(),
        batch_buf: Vec::new(),
        idle_hook: deps.idle_hook,
        local: VecDeque::new(),
        remote_out: Vec::new(),
        mvcc: crate::mvcc::MvccStore::new(),
    };
    let task = std::sync::Arc::new(tokio::spawn(vat.run(rx)));
    VatHandle {
        name: deps.name,
        tx,
        side,
        task,
    }
}

impl Vat {
    #[allow(dead_code)]
    pub fn mvcc(&self) -> &crate::mvcc::MvccStore<String, Vec<u8>> {
        &self.mvcc
    }

    /// Whether waking `name` gets a `cell.wake` audit record: not for a
    /// cell with `audit: none` (review N3: every wake appended one
    /// regardless). Wake records are audit-only; recovery never reads them.
    fn wake_audited(&self, name: &str) -> bool {
        self.live_entry(name)
            .is_none_or(|e| e.policy.audit != crate::cell::AuditLevel::None)
    }

    fn live_entry(&self, name: &str) -> Option<&CellEntry> {
        match self.entries.get(name) {
            Some(VatEntry::Live(e)) => Some(e),
            _ => None,
        }
    }

    /// Wake a sleeping cell (restore from CAS) if present. On rebuild
    /// error the cell stays asleep and the caller signals failure for this
    /// envelope.
    fn wake_if_sleeping(&mut self, cname: &str) -> Result<WakeOutcome, CellError> {
        match self.entries.get(cname) {
            Some(VatEntry::Live(_)) => return Ok(WakeOutcome::AlreadyLive),
            Some(VatEntry::Stub(stub)) => {
                // The stub stays until the cell is there: a state that
                // cannot be read now can be read later.
                let entry = self.rebuild_from_stub(stub)?;
                self.entries
                    .insert(cname.to_string(), VatEntry::Live(entry));
            }
            None => return Ok(WakeOutcome::Unknown),
        }
        self.schedule(cname);
        self.woke = true;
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
        // One timer for the whole loop, re-armed only when the deadline
        // changes: a fresh `sleep_until` per idle wait registered and
        // dropped a timer-wheel entry on every message of a cross-vat
        // chain (the audit flush deadline stays the same for 5 ms).
        let timer = tokio::time::sleep_until(tokio::time::Instant::now());
        tokio::pin!(timer);
        let mut armed: Option<Instant> = None;
        loop {
            if !self.local.is_empty() {
                // Same-vat sends are pending: keep turning without blocking,
                // but admit whatever the mailbox already holds (bounded) so
                // external senders and control commands are not starved.
                let mut batch = std::mem::take(&mut self.batch_buf);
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
                self.process_batch(&mut batch).await;
                self.batch_buf = batch;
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
            if next != armed {
                if let Some(t) = next {
                    timer.as_mut().reset(tokio::time::Instant::from_std(t));
                }
                armed = next;
            }
            let input = tokio::select! {
                biased;
                input = rx.recv() => input,
                _ = &mut timer, if armed.is_some() => {
                    armed = None;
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
                    let mut batch = std::mem::take(&mut self.batch_buf);
                    batch.push(env);
                    // Several callers were just answered, all at once. Most
                    // are about to send again: let those that wait for this
                    // thread do so, or this batch takes the first few and
                    // the rest wait for a commit of their own.
                    let mut ctrl = None;
                    if std::mem::take(&mut self.answered) > 1 {
                        tokio::task::yield_now().await;
                        // Several senders were just answered; give them a moment
                        // to enqueue the next turn so one durable commit covers
                        // more work. Event-driven: returns as soon as a message
                        // arrives. Not when many vats are busy: their commits
                        // are grouped already, and the wait only adds to them
                        // (8 vats, 16 senders: -15%; 4 vats: +26%).
                        if batch.len() < MAX_TURN_BATCH
                            && self.committer.others_active(&self.log) < WAIT_BELOW_BUSY_VATS
                        {
                            match tokio::time::timeout(
                                std::time::Duration::from_millis(1),
                                rx.recv(),
                            )
                            .await
                            {
                                Ok(Some(VatInput::Env(e))) => batch.push(e),
                                Ok(Some(VatInput::Ctrl(c))) => ctrl = Some(c),
                                Ok(None) | Err(_) => {}
                            }
                        }
                    }
                    while ctrl.is_none() && batch.len() < MAX_TURN_BATCH {
                        match rx.try_recv() {
                            Ok(VatInput::Env(e)) => batch.push(e),
                            Ok(VatInput::Ctrl(c)) => {
                                ctrl = Some(c);
                                break;
                            }
                            Err(_) => break,
                        }
                    }
                    self.process_batch(&mut batch).await;
                    self.batch_buf = batch;
                    if let Some(c) = ctrl {
                        if self.handle_ctrl(c).await {
                            break;
                        }
                    }
                }
            }
        }
        tracing::debug!(vat = %self.name, "vat loop exited");
        if self.audit_flush_at.is_some() || !self.audit.is_empty() {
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

// Split out for review (N6): one file per part of the vat.
mod control;
mod sleep;
mod turn;
mod txn;
