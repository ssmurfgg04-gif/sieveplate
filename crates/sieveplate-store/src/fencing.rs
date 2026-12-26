//! Lease fencing for cell ownership across hosts — multi-node durability
//! WITHOUT consensus. All coordination is conditional writes on one
//! bucket ([`crate::objstore::ObjectStore`]).
//!
//! * **Lease** (`lease/<id>`): `{holder, incarnation, expires_wall_ms,
//!   released}`. Claimed with `IfAbsent` / `IfMatch(etag)` so exactly one
//!   claimer wins each transition.
//! * **Expiry is wall + monotonic.** Another host judges expiry by the wall
//!   clock in the record; the holder judges its *own* validity by a
//!   monotonic deadline taken *before* the claim write (so the holder
//!   always believes it expires no later than others do, minus
//!   `safety_margin` for clock skew).
//! * **Confirmed-loss hold.** An expired (not released) lease is taken over
//!   only after the claimer has watched the *same* lease version (ETag)
//!   stay expired for `loss_hold` (default 10 s) — a holder that was only
//!   slow (GC pause, partition healing) gets that window to renew.
//! * **Incarnations.** Each successful claim by a new holder bumps the
//!   incarnation. Every checkpoint write carries it; [`CheckpointStore`]
//!   keeps a per-id high-water mark and rejects lower incarnations with
//!   [`FenceError::StaleIncarnation`]. The claimer fences the HWM up to its
//!   new incarnation *before* reading state (claim-time guard), so a zombie
//!   old holder cannot land a write after the new holder read.
//! * **Fenced delete** tombstones the HWM (incarnation kept), so a stale
//!   writer cannot resurrect a deleted checkpoint.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::objstore::{ObjError, ObjectStore, PutCond};
use crate::savelog::{follow, Fold, History, Steps};
use crate::session::SessionDirectory;

/// Fencing errors.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FenceError {
    #[error("stale incarnation for {id}: wrote {wrote}, high-water mark {hwm}")]
    StaleIncarnation { id: String, wrote: u64, hwm: u64 },
    #[error("lease {id} held by {holder} (incarnation {incarnation}) for {remaining_ms} ms more")]
    Held {
        id: String,
        holder: String,
        incarnation: u64,
        remaining_ms: u64,
    },
    #[error("lease {id} expired; confirmed-loss hold has {remaining_ms} ms left")]
    LossHold { id: String, remaining_ms: u64 },
    #[error("lease {id} lost (someone else wrote it)")]
    Lost { id: String },
    #[error("lease {id} contended; retry")]
    Contended { id: String },
    #[error("checkpoint {id} was deleted at incarnation {incarnation}")]
    Deleted { id: String, incarnation: u64 },
    #[error("bucket: {0}")]
    Obj(#[from] ObjError),
    #[error("codec: {0}")]
    Codec(String),
}

pub fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Lease timing constants.
#[derive(Debug, Clone, Copy)]
pub struct LeaseConfig {
    pub ttl: Duration,
    /// Confirmed-loss hold before taking over an expired lease: a holder
    /// that was only slow and renews within it keeps the lease. Zero: no
    /// longer than it takes to be sure that the holder has stopped, which is
    /// a whole TTL without a renewal, as seen by the node that takes over.
    pub loss_hold: Duration,
    /// Subtracted from the holder's own monotonic deadline (clock skew).
    pub safety_margin: Duration,
}

impl LeaseConfig {
    /// The hold after an expiry read off the wall clock. It has to make up
    /// for clocks that differ, so there always is one.
    pub(crate) fn hold_by_clock(&self) -> Duration {
        if self.loss_hold.is_zero() {
            self.ttl
        } else {
            self.loss_hold
        }
    }
}

impl Default for LeaseConfig {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(5),
            loss_hold: Duration::from_secs(10),
            safety_margin: Duration::from_millis(250),
        }
    }
}

/// On-bucket lease record.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LeaseRecord {
    pub holder: String,
    pub incarnation: u64,
    pub expires_wall_ms: u64,
    pub released: bool,
}

/// The stored form of a lease. `node` and `session` are set when the lease
/// is bound to a node session ([`crate::session`]): it then has no expiry of
/// its own and is valid exactly as long as that session is. Such a record
/// carries [`BOUND_EXPIRES_MS`] and a tagged holder, so a build from before
/// sessions sees a lease that somebody else holds, and leaves it alone.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct WireLease {
    pub holder: String,
    pub incarnation: u64,
    pub expires_wall_ms: u64,
    pub released: bool,
    /// Of a released lease: the node expected to claim it next, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
}

/// `expires_wall_ms` of a session-bound lease (2^53 - 1: exact in every JSON
/// reader).
pub(crate) const BOUND_EXPIRES_MS: u64 = (1 << 53) - 1;

impl WireLease {
    /// `(node, session id)` if this lease is bound to a session.
    pub fn bound(&self) -> Option<(&str, &str)> {
        if self.released {
            return None;
        }
        Some((self.node.as_deref()?, self.session.as_deref()?))
    }
}

/// A lease this process holds.
#[derive(Debug, Clone)]
pub struct Held {
    pub id: String,
    pub incarnation: u64,
    pub etag: String,
    /// Monotonic validity deadline (holder's own view).
    pub valid_until: Instant,
}

impl Held {
    pub fn is_valid(&self) -> bool {
        Instant::now() < self.valid_until
    }
}

/// Claims, renews and releases leases for one holder.
pub struct LeaseManager {
    store: Arc<dyn ObjectStore>,
    holder: String,
    cfg: LeaseConfig,
    /// Loss hold for timed leases.
    suspects: LossWatch,
    /// Node sessions that session-bound leases refer to.
    sessions: Arc<SessionDirectory>,
}

/// Confirmed-loss hold: how long one version (ETag) of an expired record has
/// been watched.
#[derive(Default)]
pub(crate) struct LossWatch(Mutex<HashMap<String, (String, Instant)>>);

impl LossWatch {
    pub fn forget(&self, id: &str) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).remove(id);
    }

    /// Record that `id` was seen expired at `etag`; the hold still left
    /// (zero: the loss is confirmed).
    pub fn watch(&self, id: &str, etag: &str, hold: Duration) -> Duration {
        let mut s = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let ent = s
            .entry(id.to_string())
            .or_insert_with(|| (etag.to_string(), Instant::now()));
        if ent.0 != etag {
            *ent = (etag.to_string(), Instant::now());
        }
        hold.saturating_sub(ent.1.elapsed())
    }
}

/// What [`claim_check`] found.
pub(crate) enum Claimable {
    /// No record: create it with `IfAbsent` at incarnation 1.
    Absent,
    /// Take it over with `IfMatch(etag)`; the last incarnation is given.
    Yes { incarnation: u64, etag: String },
}

pub(crate) fn lease_key(id: &str) -> String {
    format!("lease/{id}")
}

/// Read a stored lease.
pub(crate) fn read_wire(
    store: &dyn ObjectStore,
    id: &str,
) -> Result<Option<(WireLease, String)>, FenceError> {
    match store.get(&lease_key(id))? {
        None => Ok(None),
        Some((b, etag)) => {
            let r = serde_json::from_slice(&b).map_err(|e| FenceError::Codec(e.to_string()))?;
            Ok(Some((r, etag)))
        }
    }
}

/// May this lease record be taken over now? Shared by timed and
/// session-bound claims: released leases at once, timed leases after their
/// expiry plus the loss hold, bound leases once their session is gone
/// (which this call brings about when the session's loss is confirmed).
pub(crate) fn claim_check(
    id: &str,
    cur: Option<(WireLease, String)>,
    watch: &LossWatch,
    sessions: &SessionDirectory,
    loss_hold: Duration,
) -> Result<Claimable, FenceError> {
    let Some((rec, etag)) = cur else {
        return Ok(Claimable::Absent);
    };
    let yes = Claimable::Yes {
        incarnation: rec.incarnation,
        etag: etag.clone(),
    };
    if rec.released {
        watch.forget(id);
        return Ok(yes);
    }
    if let Some((node, sid)) = rec.bound() {
        sessions.end(node, sid).map_err(|e| e.for_lease(id, &rec))?;
        return Ok(yes);
    }
    let now = wall_ms();
    if rec.expires_wall_ms > now {
        watch.forget(id);
        return Err(FenceError::Held {
            id: id.into(),
            holder: rec.holder,
            incarnation: rec.incarnation,
            remaining_ms: rec.expires_wall_ms - now,
        });
    }
    let left = watch.watch(id, &etag, loss_hold);
    if !left.is_zero() {
        return Err(FenceError::LossHold {
            id: id.into(),
            remaining_ms: left.as_millis() as u64,
        });
    }
    Ok(yes)
}

impl FenceError {
    /// Restate a session's refusal for one lease bound to it.
    fn for_lease(self, lease: &str, rec: &WireLease) -> Self {
        match self {
            FenceError::Held {
                holder,
                remaining_ms,
                ..
            } => FenceError::Held {
                id: lease.into(),
                holder,
                incarnation: rec.incarnation,
                remaining_ms,
            },
            FenceError::LossHold { remaining_ms, .. } => FenceError::LossHold {
                id: lease.into(),
                remaining_ms,
            },
            FenceError::Contended { .. } => FenceError::Contended { id: lease.into() },
            e => e,
        }
    }
}

impl LeaseManager {
    pub fn new(store: Arc<dyn ObjectStore>, holder: &str, cfg: LeaseConfig) -> Self {
        let sessions = Arc::new(SessionDirectory::new(store.clone(), holder, cfg));
        Self::with_sessions(store, holder, cfg, sessions)
    }

    /// Like [`LeaseManager::new`], sharing a session directory (and its
    /// cache) with a [`crate::session::NodeSession`].
    pub fn with_sessions(
        store: Arc<dyn ObjectStore>,
        holder: &str,
        cfg: LeaseConfig,
        sessions: Arc<SessionDirectory>,
    ) -> Self {
        Self {
            store,
            holder: holder.to_string(),
            cfg,
            suspects: LossWatch::default(),
            sessions,
        }
    }

    pub fn holder(&self) -> &str {
        &self.holder
    }

    pub fn config(&self) -> LeaseConfig {
        self.cfg
    }

    /// Current lease record (if any). For a lease bound to a node session
    /// the holder is that node and the expiry is the session's (0 once the
    /// session has ended).
    pub fn read(&self, id: &str) -> Result<Option<(LeaseRecord, String)>, FenceError> {
        let Some((r, etag)) = read_wire(self.store.as_ref(), id)? else {
            return Ok(None);
        };
        let (holder, expires_wall_ms) = match r.bound() {
            Some((node, sid)) => (node.to_string(), self.sessions.expiry(node, sid)?),
            None => (r.node.unwrap_or(r.holder), r.expires_wall_ms),
        };
        Ok(Some((
            LeaseRecord {
                holder,
                incarnation: r.incarnation,
                expires_wall_ms,
                released: r.released,
            },
            etag,
        )))
    }

    /// Who may serve `id` right now (by the wall-clock record), if anyone.
    pub fn owner(&self, id: &str) -> Result<Option<String>, FenceError> {
        Ok(self
            .read(id)?
            .and_then(|(r, _)| (!r.released && r.expires_wall_ms > wall_ms()).then_some(r.holder)))
    }

    /// Whom to ask for `id`: its owner or, for the moment between two owners,
    /// the node that is about to claim it ([`crate::session::NodeSession::release_to`]).
    pub fn owner_or_next(&self, id: &str) -> Result<Option<String>, FenceError> {
        let Some((r, _)) = read_wire(self.store.as_ref(), id)? else {
            return Ok(None);
        };
        if r.released {
            return Ok(r.node);
        }
        let (holder, expires) = match r.bound() {
            Some((node, sid)) => (node.to_string(), self.sessions.expiry(node, sid)?),
            None => (r.node.unwrap_or(r.holder), r.expires_wall_ms),
        };
        Ok((expires > wall_ms()).then_some(holder))
    }

    fn write(
        &self,
        id: &str,
        incarnation: u64,
        cond: PutCond,
        started: Instant,
    ) -> Result<Held, FenceError> {
        let rec = LeaseRecord {
            holder: self.holder.clone(),
            incarnation,
            expires_wall_ms: wall_ms() + self.cfg.ttl.as_millis() as u64,
            released: false,
        };
        let body = serde_json::to_vec(&rec).map_err(|e| FenceError::Codec(e.to_string()))?;
        match self.store.put(&lease_key(id), &body, cond) {
            Ok(etag) => Ok(Held {
                id: id.to_string(),
                incarnation,
                etag,
                valid_until: started + self.cfg.ttl.saturating_sub(self.cfg.safety_margin),
            }),
            Err(ObjError::PreconditionFailed) => Err(FenceError::Contended { id: id.into() }),
            Err(e) => Err(e.into()),
        }
    }

    /// Try to claim `id`. Never blocks: returns `Held`/`LossHold`/
    /// `Contended` for the caller to retry.
    pub fn claim(&self, id: &str) -> Result<Held, FenceError> {
        let started = Instant::now();
        let cur = read_wire(self.store.as_ref(), id)?;
        if let Some((rec, etag)) = &cur {
            if rec.holder == self.holder && !rec.released {
                // Re-claim our own lease: same incarnation if still live.
                let inc = if rec.expires_wall_ms > wall_ms() {
                    rec.incarnation
                } else {
                    rec.incarnation + 1
                };
                return self.write(id, inc, PutCond::IfMatch(etag.clone()), started);
            }
        }
        match claim_check(
            id,
            cur,
            &self.suspects,
            &self.sessions,
            self.cfg.hold_by_clock(),
        )? {
            Claimable::Absent => self.write(id, 1, PutCond::IfAbsent, started),
            Claimable::Yes { incarnation, etag } => {
                let r = self.write(id, incarnation + 1, PutCond::IfMatch(etag), started);
                if r.is_ok() {
                    self.suspects.forget(id);
                }
                r
            }
        }
    }

    /// Claim, retrying through hold/contention, up to `timeout`.
    pub fn claim_blocking(&self, id: &str, timeout: Duration) -> Result<Held, FenceError> {
        let deadline = Instant::now() + timeout;
        loop {
            match self.claim(id) {
                Ok(h) => return Ok(h),
                Err(
                    e @ (FenceError::Held { .. }
                    | FenceError::LossHold { .. }
                    | FenceError::Contended { .. }),
                ) => {
                    if Instant::now() >= deadline {
                        return Err(e);
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Renew a held lease (same incarnation). `Lost` if anyone else wrote.
    pub fn renew(&self, held: &Held) -> Result<Held, FenceError> {
        let started = Instant::now();
        match self.write(
            &held.id,
            held.incarnation,
            PutCond::IfMatch(held.etag.clone()),
            started,
        ) {
            Err(FenceError::Contended { id }) => Err(FenceError::Lost { id }),
            r => r,
        }
    }

    /// Voluntarily release (next claimer skips the loss hold).
    pub fn release(&self, held: &Held) -> Result<(), FenceError> {
        let rec = LeaseRecord {
            holder: self.holder.clone(),
            incarnation: held.incarnation,
            expires_wall_ms: 0,
            released: true,
        };
        let body = serde_json::to_vec(&rec).map_err(|e| FenceError::Codec(e.to_string()))?;
        match self.store.put(
            &lease_key(&held.id),
            &body,
            PutCond::IfMatch(held.etag.clone()),
        ) {
            Ok(_) => Ok(()),
            Err(ObjError::PreconditionFailed) => Err(FenceError::Lost {
                id: held.id.clone(),
            }),
            Err(e) => Err(e.into()),
        }
    }
}

/// Per-id checkpoint metadata = the incarnation high-water mark.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CkptMeta {
    pub incarnation: u64,
    pub seq: u64,
    pub data_key: Option<String>,
    pub deleted: bool,
}

/// What a checkpoint's data object holds, if it is not the whole state: the
/// patches ([`crate::bytepatch`]) that lead on from an older data object.
///
/// So that reading one costs two rounds of the bucket however long the chain
/// is, it names all the objects before it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ChainObject {
    head: ChainHead,
    patches: Vec<Arc<[u8]>>,
}

/// First line of a chain object. The patches follow it, then the SHA-256 of
/// everything before.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ChainHead {
    /// Data objects before this one: a whole state, then chain objects.
    before: Vec<String>,
    /// Bytes of patches in the whole chain, this object included.
    patched: u64,
    /// Lengths of the patches in this object.
    patches: Vec<u64>,
}

/// Most chain objects behind one whole state.
const CHAIN_OBJECTS: usize = 16;
/// Patches on a whole state may take half its size, and at least this much.
const CHAIN_BYTES: u64 = 4096;
/// A state up to this size is written whole.
const WHOLE_BELOW: usize = 16 * 1024;

impl ChainObject {
    fn new(before: Vec<String>, patched: u64, patches: Vec<Arc<[u8]>>) -> Self {
        Self {
            head: ChainHead {
                before,
                patched,
                patches: patches.iter().map(|p| p.len() as u64).collect(),
            },
            patches,
        }
    }

    fn encode(&self) -> Result<Vec<u8>, FenceError> {
        let mut b = serde_json::to_vec(&self.head).map_err(|e| FenceError::Codec(e.to_string()))?;
        b.push(b'\n');
        for p in &self.patches {
            b.extend_from_slice(p);
        }
        let sum = Sha256::digest(&b);
        b.extend_from_slice(&sum);
        Ok(b)
    }

    fn decode(b: &[u8]) -> Result<Self, FenceError> {
        let bad = |m: &str| FenceError::Codec(format!("checkpoint patches: {m}"));
        let (body, sum) = b.split_last_chunk::<32>().ok_or_else(|| bad("too short"))?;
        if Sha256::digest(body).as_slice() != sum {
            return Err(bad("checksum mismatch"));
        }
        let at = body.iter().position(|c| *c == b'\n');
        let (head, rest) = body.split_at(at.ok_or_else(|| bad("no header"))?);
        let head: ChainHead = serde_json::from_slice(head).map_err(|e| bad(&e.to_string()))?;
        let (mut rest, mut patches) = (&rest[1..], Vec::new());
        for n in &head.patches {
            let n = usize::try_from(*n).unwrap_or(usize::MAX);
            let (p, r) = rest.split_at_checked(n).ok_or_else(|| bad("truncated"))?;
            patches.push(Arc::from(p));
            rest = r;
        }
        Ok(Self { head, patches })
    }
}

/// Is `key` the name of a [`ChainObject`]?
fn is_chain(key: &str) -> bool {
    key.rsplit('/').next().is_some_and(|n| n.starts_with("c-"))
}

/// Length of the state a patch leads to.
fn patched_len(p: &[u8]) -> u64 {
    p.first_chunk::<8>().map_or(0, |b| u64::from_le_bytes(*b))
}

/// Read a data object and, if it is part of a chain, what it builds on.
/// `None`: something of it is gone, so it has been replaced meanwhile.
fn read_data(store: &dyn ObjectStore, key: &str) -> Result<Option<Vec<u8>>, FenceError> {
    let Some(b) = store.get_blob(key)? else {
        return Ok(None);
    };
    if !is_chain(key) {
        return Ok(Some(b));
    }
    let top = ChainObject::decode(&b)?;
    let mut whole = Vec::new();
    let mut patches = Vec::new();
    let read = crate::parallel(&top.head.before, CHAIN_OBJECTS + 1, |k| store.get_blob(k));
    for (k, r) in top.head.before.iter().zip(read) {
        match r? {
            None => return Ok(None),
            Some(b) if is_chain(k) => patches.extend(ChainObject::decode(&b)?.patches),
            Some(b) => whole = b,
        }
    }
    patches.extend(top.patches);
    follow(&whole, &patches).map(Some)
}

/// Delete a data object that no checkpoint names any more, and what it
/// builds on. Best effort.
fn delete_data(store: &dyn ObjectStore, key: &str) {
    if is_chain(key) {
        if let Ok(Some(b)) = store.get_blob(key) {
            for k in ChainObject::decode(&b).map_or(Vec::new(), |c| c.head.before) {
                let _ = store.delete_blob(&k);
            }
        }
    }
    let _ = store.delete_blob(key);
}

/// Incarnation-fenced checkpoint store over a bucket.
///
/// A checkpoint is one data object with the whole state, or a chain: a whole
/// state and patches on it, so that a large state of which little changed
/// need not be written again. Data objects are immutable and sequence-named, so they are written with
/// [`ObjectStore::put_blob`] (no consensus round on a quorum bucket); only
/// the meta record goes through a conditional write. The meta record this
/// store last wrote or read is cached with its ETag, so a writer that keeps
/// ownership skips re-reading it: a stale cache only costs one failed
/// conditional write and a re-read.
pub struct CheckpointStore {
    store: Arc<dyn ObjectStore>,
    cache: Mutex<HashMap<String, (CkptMeta, String)>>,
    /// When set, superseded data objects are deleted off the caller's path.
    deleter: Option<Mutex<mpsc::Sender<String>>>,
}

fn meta_key(id: &str) -> String {
    format!("ckpt/{id}/meta")
}

impl CheckpointStore {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            cache: Mutex::new(HashMap::new()),
            deleter: None,
        }
    }

    /// Like [`CheckpointStore::new`], but superseded data objects are deleted
    /// by a background thread instead of before `put` returns. A crash can
    /// leave one superseded object behind, as a crash between the meta write
    /// and the delete always could.
    pub fn with_background_deletes(store: Arc<dyn ObjectStore>) -> Self {
        let (tx, rx) = mpsc::channel::<String>();
        let bucket = store.clone();
        let _ = std::thread::Builder::new()
            .name("sieve-ckpt-gc".into())
            .spawn(move || {
                while let Ok(k) = rx.recv() {
                    delete_data(bucket.as_ref(), &k);
                }
            });
        Self {
            store,
            cache: Mutex::new(HashMap::new()),
            deleter: Some(Mutex::new(tx)),
        }
    }

    fn drop_data(&self, key: String) {
        match &self.deleter {
            Some(tx) => {
                let _ = tx.lock().unwrap_or_else(|p| p.into_inner()).send(key);
            }
            None => delete_data(self.store.as_ref(), &key),
        }
    }

    /// Meta for a write: the cached copy if there is one.
    fn meta_for_write(&self, id: &str) -> Result<Option<(CkptMeta, String)>, FenceError> {
        if let Some(c) = self
            .cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(id)
            .cloned()
        {
            return Ok(Some(c));
        }
        self.meta(id)
    }

    pub fn bucket(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    pub fn meta(&self, id: &str) -> Result<Option<(CkptMeta, String)>, FenceError> {
        let m = match self.store.get(&meta_key(id))? {
            None => None,
            Some((b, e)) => Some((
                serde_json::from_slice::<CkptMeta>(&b)
                    .map_err(|e| FenceError::Codec(e.to_string()))?,
                e,
            )),
        };
        let mut c = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        match &m {
            Some(x) => {
                if c.len() > 100_000 {
                    c.clear();
                }
                c.insert(id.to_string(), x.clone());
            }
            None => {
                c.remove(id);
            }
        }
        Ok(m)
    }

    fn cas_meta(&self, id: &str, m: &CkptMeta, prev: Option<&str>) -> Result<bool, FenceError> {
        let body = serde_json::to_vec(m).map_err(|e| FenceError::Codec(e.to_string()))?;
        let cond = match prev {
            None => PutCond::IfAbsent,
            Some(e) => PutCond::IfMatch(e.to_string()),
        };
        let r = self.store.put(&meta_key(id), &body, cond);
        let mut c = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        match r {
            Ok(etag) => {
                c.insert(id.to_string(), (m.clone(), etag));
                Ok(true)
            }
            Err(ObjError::PreconditionFailed) => {
                c.remove(id);
                Ok(false)
            }
            Err(e) => {
                // Outcome unknown (a quorum write may have landed).
                c.remove(id);
                Err(e.into())
            }
        }
    }

    /// Every write gets its own key: two writers that work from the same
    /// record (a slow owner and the node draining its session) must not
    /// overwrite each other's data behind a record already written.
    ///
    /// A write that brings the checkpoint up to a save of the owner's save
    /// log carries the incarnation and version of that save in its name: see
    /// [`CheckpointStore::holds_save`].
    fn data_key(
        id: &str,
        kind: char,
        incarnation: u64,
        seq: u64,
        save: Option<(u64, u64)>,
    ) -> String {
        static N: AtomicU64 = AtomicU64::new(0);
        static PROCESS: OnceLock<u64> = OnceLock::new();
        let p = PROCESS.get_or_init(|| {
            let mut r = [0u8; 8];
            let _ = getrandom::fill(&mut r);
            u64::from_le_bytes(r) ^ wall_ms().rotate_left(20) ^ u64::from(std::process::id())
        });
        let n = N.fetch_add(1, Ordering::Relaxed);
        let v = save
            .map(|(i, v)| format!("-v{i:016x}-{v:016x}"))
            .unwrap_or_default();
        format!("ckpt/{id}/{kind}-{incarnation:016x}-{seq:016x}-{p:016x}{n:x}{v}")
    }

    /// Does the checkpoint `meta` describes hold save number `version` of
    /// `incarnation`, or a later one? Each owner numbers its own saves, so
    /// numbers compare within one incarnation only. The save log may still
    /// name an older save than the checkpoint has (in a pack kept for
    /// another cell's sake), and that one must not replace it.
    pub fn holds_save(meta: &CkptMeta, incarnation: u64, version: u64) -> bool {
        Self::save_held(meta).is_some_and(|(i, v)| i == incarnation && v >= version)
    }

    /// `(incarnation, version)` of the save the checkpoint holds, if it
    /// holds one.
    fn save_held(meta: &CkptMeta) -> Option<(u64, u64)> {
        let name = meta.data_key.as_deref()?.rsplit('/').next()?;
        let (i, v) = name.rsplit_once("-v")?.1.split_once('-')?;
        let hex = |s| u64::from_str_radix(s, 16).ok();
        Some((hex(i)?, hex(v)?))
    }

    /// Write a checkpoint under `incarnation`. Rejects with
    /// `StaleIncarnation` if the HWM is higher. Returns the new seq.
    pub fn put(&self, id: &str, incarnation: u64, bytes: &[u8]) -> Result<u64, FenceError> {
        self.put_version(id, incarnation, None, bytes)
    }

    /// [`CheckpointStore::put`] of a state numbered in the owner's save log.
    pub(crate) fn put_version(
        &self,
        id: &str,
        incarnation: u64,
        version: Option<u64>,
        bytes: &[u8],
    ) -> Result<u64, FenceError> {
        let mut fresh = false;
        loop {
            let cur = if fresh {
                self.meta(id)?
            } else {
                self.meta_for_write(id)?
            };
            let (hwm, seq, old_key) = match &cur {
                Some((m, _)) => (m.incarnation, m.seq, m.data_key.clone()),
                None => (0, 0, None),
            };
            if incarnation < hwm {
                // The cache may be behind: only a fresh read can refuse.
                if !fresh {
                    fresh = true;
                    continue;
                }
                return Err(FenceError::StaleIncarnation {
                    id: id.into(),
                    wrote: incarnation,
                    hwm,
                });
            }
            let save = version.map(|v| (incarnation, v));
            let data_key = Self::data_key(id, 'd', incarnation, seq + 1, save);
            self.store.put_blob(&data_key, bytes)?;
            let m = CkptMeta {
                incarnation,
                seq: seq + 1,
                data_key: Some(data_key.clone()),
                deleted: false,
            };
            if self.cas_meta(id, &m, cur.as_ref().map(|(_, e)| e.as_str()))? {
                if let Some(k) = old_key {
                    if k != data_key {
                        self.drop_data(k);
                    }
                }
                return Ok(seq + 1);
            }
            // Lost the race: drop our orphan and re-evaluate.
            let _ = self.store.delete_blob(&data_key);
        }
    }

    /// The owner writes a save its session acknowledged into the ordinary
    /// checkpoint, unless the cell moved on: a newer incarnation owns it, or
    /// it was deleted. `Ok(false)`: moved on, nothing written.
    pub(crate) fn restore(&self, f: &Fold) -> Result<bool, FenceError> {
        self.put_unless_moved_on(&f.history, f.save.incarnation, Some(&f.save.bytes))
    }

    /// Like [`CheckpointStore::restore`], on behalf of an owner whose session
    /// is over: also raises the high-water mark to the *next* incarnation.
    /// That shuts out the old owner (which may be half way through writing an
    /// older state), and makes repeating this harmless: whoever comes second
    /// finds the mark raised and leaves the cell to its next owner, which
    /// will claim it with exactly that incarnation.
    pub(crate) fn hand_over(&self, h: &History) -> Result<bool, FenceError> {
        self.put_unless_moved_on(h, h.incarnation + 1, None)
    }

    fn put_unless_moved_on(
        &self,
        h: &History,
        write_as: u64,
        state: Option<&[u8]>,
    ) -> Result<bool, FenceError> {
        let id = h.id.as_str();
        let mut replaced = 0;
        loop {
            let cur = self.meta(id)?;
            let etag = cur.as_ref().map(|(_, e)| e.as_str());
            let (seq, old_key) = match &cur {
                Some((m, _)) if m.incarnation > h.incarnation || m.deleted => return Ok(false),
                // The checkpoint is as new as this save, or newer.
                Some((m, _))
                    if m.incarnation == h.incarnation
                        && Self::holds_save(m, h.incarnation, h.version) =>
                {
                    let mut m = m.clone();
                    m.incarnation = write_as;
                    if write_as == h.incarnation || self.cas_meta(id, &m, etag)? {
                        return Ok(true);
                    }
                    continue;
                }
                Some((m, _)) => (m.seq, m.data_key.clone()),
                None => (0, None),
            };
            let have = cur
                .as_ref()
                .and_then(|(m, _)| Self::save_held(m))
                .filter(|(i, _)| *i == h.incarnation)
                .map(|(_, v)| v);
            let Some((kind, body)) = self.data_for(h, have, old_key.as_deref(), state)? else {
                // Replaced while we were reading it: look again.
                replaced += 1;
                if replaced > 20 {
                    return Err(FenceError::Contended { id: id.into() });
                }
                continue;
            };
            let save = Some((h.incarnation, h.version));
            let data_key = Self::data_key(id, kind, write_as, seq + 1, save);
            self.store.put_blob(&data_key, &body)?;
            let m = CkptMeta {
                incarnation: write_as,
                seq: seq + 1,
                data_key: Some(data_key.clone()),
                deleted: false,
            };
            if self.cas_meta(id, &m, etag)? {
                if let Some(k) = old_key.filter(|_| kind == 'd') {
                    self.drop_data(k);
                }
                return Ok(true);
            }
            let _ = self.store.delete_blob(&data_key);
        }
    }

    /// The data object that brings the checkpoint from save `have` (stored
    /// at `old_key`) to the newest save of `h`, and its kind: patches (`c`)
    /// where they are the smaller part, else the whole state (`d`), which is
    /// `state` if the caller has it. `None`: `old_key` is gone.
    fn data_for(
        &self,
        h: &History,
        have: Option<u64>,
        old_key: Option<&str>,
        state: Option<&[u8]>,
    ) -> Result<Option<(char, Vec<u8>)>, FenceError> {
        if let Some(b) = state.filter(|b| b.len() <= WHOLE_BELOW) {
            return Ok(Some(('d', b.to_vec())));
        }
        let (steps, old_key) = match (h.steps(have), old_key) {
            // Everything it takes is in the log.
            (
                Some(Steps {
                    whole: Some(w),
                    patches,
                }),
                _,
            ) => {
                let b = match state {
                    Some(b) => b.to_vec(),
                    None => follow(&w, &patches)?,
                };
                return Ok(Some(('d', b)));
            }
            (Some(s), Some(k)) => (s, k),
            _ => {
                return state.map(|b| Some(('d', b.to_vec()))).ok_or_else(|| {
                    FenceError::Codec(format!(
                        "{}: what leads to save {} is missing (its checkpoint holds {have:?})",
                        h.id, h.version
                    ))
                })
            }
        };
        let (mut before, mut patched) = (vec![old_key.to_string()], 0);
        if is_chain(old_key) {
            let Some(b) = self.store.get_blob(old_key)? else {
                return Ok(None);
            };
            let old = ChainObject::decode(&b)?;
            before.splice(0..0, old.head.before);
            patched = old.head.patched;
        }
        patched += steps.patches.iter().map(|p| p.len() as u64).sum::<u64>();
        let len = steps.patches.last().map_or(0, |p| patched_len(p));
        if before.len() <= CHAIN_OBJECTS && patched <= (len / 2).max(CHAIN_BYTES) {
            let c = ChainObject::new(before, patched, steps.patches);
            return Ok(Some(('c', c.encode()?)));
        }
        let b = match state {
            Some(b) => b.to_vec(),
            None => match read_data(self.store.as_ref(), old_key)? {
                Some(old) => follow(&old, &steps.patches)?,
                None => return Ok(None),
            },
        };
        Ok(Some(('d', b)))
    }

    /// The state that `h` leads to, from what the log and this cell's
    /// checkpoint hold. `None`: the checkpoint is as new, or newer.
    pub(crate) fn resolve(&self, h: &History) -> Result<Option<Vec<u8>>, FenceError> {
        for _ in 0..20 {
            let cur = self.meta(&h.id)?;
            if cur
                .as_ref()
                .is_some_and(|(m, _)| m.incarnation > h.incarnation)
            {
                return Ok(None);
            }
            let held = cur.as_ref().and_then(|(m, _)| Self::save_held(m));
            let have = held.filter(|(i, _)| *i == h.incarnation).map(|(_, v)| v);
            if have.is_some_and(|v| v >= h.version) {
                return Ok(None);
            }
            let missing = || FenceError::Codec(format!("{}: part of a save is missing", h.id));
            let steps = h.steps(have).ok_or_else(missing)?;
            if let Some(w) = &steps.whole {
                return follow(w, &steps.patches).map(Some);
            }
            let key = cur.and_then(|(m, _)| m.data_key).ok_or_else(missing)?;
            if let Some(b) = read_data(self.store.as_ref(), &key)? {
                return follow(&b, &steps.patches).map(Some);
            }
        }
        Err(FenceError::Contended { id: h.id.clone() })
    }

    /// Raise the HWM to `incarnation` without changing data (claim-time
    /// guard). Stale if the HWM is already higher.
    pub fn fence(&self, id: &str, incarnation: u64) -> Result<(), FenceError> {
        loop {
            let cur = self.meta(id)?;
            let mut m = cur.as_ref().map(|(m, _)| m.clone()).unwrap_or(CkptMeta {
                incarnation: 0,
                seq: 0,
                data_key: None,
                deleted: false,
            });
            if incarnation < m.incarnation {
                return Err(FenceError::StaleIncarnation {
                    id: id.into(),
                    wrote: incarnation,
                    hwm: m.incarnation,
                });
            }
            if incarnation == m.incarnation && cur.is_some() {
                return Ok(());
            }
            m.incarnation = incarnation;
            if self.cas_meta(id, &m, cur.as_ref().map(|(_, e)| e.as_str()))? {
                return Ok(());
            }
        }
    }

    /// [`CheckpointStore::fence`], then read the checkpoint the fenced record
    /// points at. Once the high-water mark is raised no older incarnation
    /// can replace it, so the record is not read a second time.
    pub fn fence_and_get(&self, id: &str, incarnation: u64) -> Result<Option<Vec<u8>>, FenceError> {
        self.fence(id, incarnation)?;
        let cached = self
            .cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(id)
            .filter(|(m, _)| m.incarnation == incarnation)
            .map(|(m, _)| m.clone());
        let Some(m) = cached else {
            return Ok(self.get(id)?.map(|(_, _, b)| b));
        };
        let Some(k) = m.data_key.filter(|_| !m.deleted) else {
            return Ok(None);
        };
        match read_data(self.store.as_ref(), &k)? {
            Some(b) => Ok(Some(b)),
            // Replaced since (same incarnation): follow the new record.
            None => Ok(self.get(id)?.map(|(_, _, b)| b)),
        }
    }

    /// Latest checkpoint: `(incarnation, seq, bytes)`.
    pub fn get(&self, id: &str) -> Result<Option<(u64, u64, Vec<u8>)>, FenceError> {
        let mut last = None;
        loop {
            let Some((m, _)) = self.meta(id)? else {
                return Ok(None);
            };
            if m.deleted {
                return Ok(None);
            }
            let Some(k) = m.data_key else {
                return Ok(None);
            };
            if let Some(b) = read_data(self.store.as_ref(), &k)? {
                return Ok(Some((m.incarnation, m.seq, b)));
            }
            // Replaced between the two reads, unless the record stands.
            if last.as_ref() == Some(&k) {
                return Err(FenceError::Obj(ObjError::Io(format!(
                    "checkpoint {id} meta points at missing {k}"
                ))));
            }
            last = Some(k);
        }
    }

    /// Fenced delete: tombstone (HWM kept) then remove data.
    pub fn delete(&self, id: &str, incarnation: u64) -> Result<(), FenceError> {
        loop {
            let Some((m, etag)) = self.meta(id)? else {
                return Ok(());
            };
            if incarnation < m.incarnation {
                return Err(FenceError::StaleIncarnation {
                    id: id.into(),
                    wrote: incarnation,
                    hwm: m.incarnation,
                });
            }
            let t = CkptMeta {
                incarnation,
                seq: m.seq,
                data_key: None,
                deleted: true,
            };
            if self.cas_meta(id, &t, Some(&etag))? {
                if let Some(k) = m.data_key {
                    delete_data(self.store.as_ref(), &k);
                }
                return Ok(());
            }
        }
    }

    /// Ids with a live (non-deleted) checkpoint.
    pub fn ids(&self) -> Result<Vec<String>, FenceError> {
        let mut out = Vec::new();
        for k in self.store.list("ckpt/")? {
            if let Some(id) = k
                .strip_prefix("ckpt/")
                .and_then(|r| r.strip_suffix("/meta"))
            {
                if let Some((m, _)) = self.meta(id)? {
                    if !m.deleted && m.data_key.is_some() {
                        out.push(id.to_string());
                    }
                }
            }
        }
        Ok(out)
    }
}
