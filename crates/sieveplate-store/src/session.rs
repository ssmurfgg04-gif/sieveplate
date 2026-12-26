//! Node sessions: one claim per node instead of one per cell.
//!
//! A node process opens one **session** (`session/<node>/<sid>`) and renews
//! that single record; every cell lease it takes is *bound* to the session
//! and has no expiry of its own. Renewing costs one conditional write per
//! interval however many cells the node owns.
//!
//! * **Validity.** The holder trusts its session until a monotonic deadline
//!   taken before the last successful renewal was sent (minus the safety
//!   margin). Everybody else judges by the wall-clock expiry in the record,
//!   plus the confirmed-loss hold, as for a timed lease.
//! * **Ending a session.** Before anyone takes a cell from a session, that
//!   session is *ended* with a conditional write on its record. A holder
//!   that was only slow renews against the old ETag, fails, and knows it is
//!   out. There is no moment at which both sides can be right.
//! * **Sessions are never reused.** Every process start (and every loss)
//!   makes a new, unique `sid`. A lease bound to a session whose record is
//!   gone is free: the record is written before the first lease is bound to
//!   it, and removed only after the session has ended.
//! * **Saves travel with the claim.** The write that renews the session also
//!   commits the node's saves ([`crate::savelog`]), so they commit exactly
//!   if the node still owned its cells. A session that ends with saves in it
//!   is first **fenced** (no more writes), then drained into the ordinary
//!   checkpoints, and only then **ended**: its cells cannot be claimed in
//!   between, so a new owner never starts from an older state.
//! * **Restart.** A node may end earlier sessions of its own name at once
//!   (the operator guarantees node names are unique, as for timed leases).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::bytepatch;
use crate::fencing::{
    claim_check, lease_key, read_wire, wall_ms, CheckpointStore, Claimable, FenceError, Held,
    LeaseConfig, LossWatch, WireLease, BOUND_EXPIRES_MS,
};
use crate::objstore::{ObjError, ObjectStore, PutCond};
use crate::parallel;
use crate::replica_journal::{JournalError, ReplicaJournal};
use crate::savelog::{decode_parts, encode_parts, Follows, History, Save, SaveLog, COLD_AFTER};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Lifecycle of a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum SessionState {
    /// The node renews it.
    Live,
    /// Over: it can never be renewed. It still holds saves that have to go
    /// to the ordinary checkpoints before its cells may be claimed.
    Fenced,
    /// Over, and its cells may be claimed.
    Ended,
}

/// On-bucket session record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SessionRecord {
    pub node: String,
    pub sid: String,
    /// Bumped by the owner on every write, so an owner whose write got no
    /// answer can tell whether it landed.
    pub rev: u64,
    pub expires_wall_ms: u64,
    /// How long the owner trusts this record after sending it, at most.
    #[serde(default)]
    pub ttl_ms: u64,
    pub state: SessionState,
    /// Identifies one logical write across its retries.
    #[serde(default)]
    pub op: String,
    /// Save packs this record builds on ([`crate::savelog`]). Small saves
    /// follow the record itself.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub packs: Vec<u64>,
    /// The node that keeps this node's newest saves on its disk until the
    /// bucket has them. While one is named, only its journal can complete
    /// this session's saves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica: Option<Replica>,
    /// Where this node takes other nodes' saves, and the key that proves a
    /// caller can read the bucket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica_listener: Option<ReplicaListener>,
    /// How many cells the node owned when it wrote this, if it gives some
    /// away to a node that has fewer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cells: Option<u64>,
}

/// A replica: a node, and which journal on it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Replica {
    pub node: String,
    pub journal: String,
    /// The bucket had every save up to this version when the replica was
    /// named: what its journal still has from before then is outdated.
    pub since: u64,
}

/// How to reach a node's replica journal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaListener {
    pub addr: String,
    pub key: String,
}

/// A live node that takes other nodes' saves.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReplicaPeer {
    pub node: String,
    pub sid: String,
    pub listener: ReplicaListener,
}

impl ReplicaPeer {
    pub fn new(node: &str, sid: &str, listener: ReplicaListener) -> Self {
        Self {
            node: node.to_string(),
            sid: sid.to_string(),
            listener,
        }
    }
}

/// `session/<node>/<sid>`.
fn session_key(node: &str, sid: &str) -> String {
    format!("session/{node}/{sid}")
}

/// `(node, sid)` of a session key.
fn parse_key(key: &str) -> Option<(&str, &str)> {
    key.strip_prefix("session/")?.rsplit_once('/')
}

fn pack_prefix(node: &str, sid: &str) -> String {
    format!("pack/{node}/{sid}/")
}

fn pack_key(node: &str, sid: &str, n: u64) -> String {
    format!("{}{n:012}", pack_prefix(node, sid))
}

/// A session record as stored: one line of JSON, then (if there are any) the
/// encoded inline saves.
#[derive(Clone)]
struct Stored {
    rec: SessionRecord,
    inline: Vec<u8>,
    etag: String,
}

impl Stored {
    fn has_saves(&self) -> bool {
        !self.rec.packs.is_empty() || !self.inline.is_empty() || self.rec.replica.is_some()
    }
}

fn read_session(store: &dyn ObjectStore, key: &str) -> Result<Option<Stored>, FenceError> {
    let Some((mut b, etag)) = store.get(key)? else {
        return Ok(None);
    };
    let inline = match b.iter().position(|c| *c == b'\n') {
        Some(i) => {
            let rest = b.split_off(i + 1);
            b.pop();
            rest
        }
        None => Vec::new(),
    };
    let rec = serde_json::from_slice(&b).map_err(|e| FenceError::Codec(e.to_string()))?;
    Ok(Some(Stored { rec, inline, etag }))
}

fn encode(rec: &SessionRecord, inline: &[u8]) -> Result<Vec<u8>, FenceError> {
    let mut b = serde_json::to_vec(rec).map_err(|e| FenceError::Codec(e.to_string()))?;
    if !inline.is_empty() {
        b.push(b'\n');
        b.extend_from_slice(inline);
    }
    Ok(b)
}

/// 128 random bits, hex.
pub fn random_id() -> String {
    let mut r = [0u8; 16];
    if getrandom::fill(&mut r).is_err() {
        // No system randomness: unique per process, time and call.
        static N: AtomicU64 = AtomicU64::new(0);
        let d = Sha256::new()
            .chain_update(std::process::id().to_le_bytes())
            .chain_update(wall_ms().to_le_bytes())
            .chain_update(N.fetch_add(1, Ordering::Relaxed).to_le_bytes())
            .finalize();
        r.copy_from_slice(&d[..16]);
    }
    hex::encode(r)
}

/// Unique session id: start time (so ids sort by age) plus a random part.
fn new_sid() -> String {
    format!("{:012x}-{}", wall_ms(), &random_id()[..16])
}

// ---------------------------------------------------------------- directory

/// What one node knows about a session.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SessionPhase {
    /// Renewed recently.
    Live,
    /// Expired; the confirmed-loss hold has this much left.
    Lapsed {
        hold_left: Duration,
        replica: Option<String>,
    },
    /// Fenced: its last saves are on their way to the checkpoints (or wait
    /// for the replica named here, the only node that has them all).
    Fenced { replica: Option<String> },
    /// Ended or removed: its cells may be claimed.
    Gone,
}

#[derive(Clone)]
struct Seen {
    gone: bool,
    /// Gone, and what it left in the bucket was cleaned up.
    swept: bool,
    /// Expiry last read. A live session is not read again before then,
    /// unless this node watches it closely.
    until_ms: u64,
    read_at: Instant,
    /// Its loss was confirmed at the last read.
    lapsed: bool,
    listener: Option<ReplicaListener>,
    /// [`SessionRecord::cells`].
    cells: Option<u64>,
}

/// Something looked at in vain: looked at again less and less often.
#[derive(Clone, Copy)]
struct Backoff {
    since: Instant,
    next: Instant,
}

impl Backoff {
    fn start() -> Self {
        let now = Instant::now();
        Self {
            since: now,
            next: now,
        }
    }
    fn due(&self) -> bool {
        self.next <= Instant::now()
    }
    /// In vain again: pause for `share` of the time so far, up to `most`.
    fn again(&mut self, share: f64, most: Duration) {
        let now = Instant::now();
        self.next = now + now.duration_since(self.since).mul_f64(share).min(most);
    }
}

/// A fenced session whose last saves only its (absent) replica has. Not
/// looked at again before `look`, unless its record goes away.
struct Waiting {
    replica: Option<String>,
    look: Backoff,
}

/// Every node's sessions, as seen from one process (cached).
pub struct SessionDirectory {
    store: Arc<dyn ObjectStore>,
    me: String,
    cfg: LeaseConfig,
    /// Set by [`NodeSession`]: this process *is* node `me`, so other
    /// sessions of that name are its own past ones.
    is_node: AtomicBool,
    /// This process's own session, from before its record is written.
    own: Mutex<Option<String>>,
    watch: LossWatch,
    /// How long each record has not changed.
    unchanged: LossWatch,
    /// Sessions read more often than others.
    close: Mutex<HashSet<String>>,
    seen: Mutex<HashMap<String, Seen>>,
    last_list: Mutex<Option<Instant>>,
    /// Keys in the last listing.
    listed: Mutex<HashSet<String>>,
    /// One session is ended at a time: the many claims that follow a node's
    /// death wait for the first instead of all doing the same.
    ending: Mutex<()>,
    /// Where the saves of an ended session go.
    ckpts: CheckpointStore,
    /// The journal this node keeps for others.
    journal: OnceLock<Arc<ReplicaJournal>>,
    /// Give a dead node's replica up after this long (`None`: never).
    replica_lost_after: Mutex<Option<Duration>>,
    replica_wait: LossWatch,
    waiting: Mutex<HashMap<String, Waiting>>,
    /// Listed keys without a record that this process never saw one under:
    /// deleted long ago, or about to be created.
    absent: Mutex<HashMap<String, Backoff>>,
    warnings: Mutex<Vec<String>>,
}

/// Most checkpoint writes a drain or fold runs at once.
const FOLD_PARALLEL: usize = 16;

impl SessionDirectory {
    pub fn new(store: Arc<dyn ObjectStore>, me: &str, cfg: LeaseConfig) -> Self {
        Self {
            ckpts: CheckpointStore::new(store.clone()),
            journal: OnceLock::new(),
            replica_lost_after: Mutex::new(None),
            replica_wait: LossWatch::default(),
            waiting: Mutex::new(HashMap::new()),
            absent: Mutex::new(HashMap::new()),
            warnings: Mutex::new(Vec::new()),
            store,
            me: me.to_string(),
            cfg,
            is_node: AtomicBool::new(false),
            own: Mutex::new(None),
            watch: LossWatch::default(),
            unchanged: LossWatch::default(),
            close: Mutex::default(),
            seen: Mutex::new(HashMap::new()),
            last_list: Mutex::new(None),
            listed: Mutex::new(HashSet::new()),
            ending: Mutex::new(()),
        }
    }

    /// This node keeps other nodes' saves in `journal`.
    pub fn set_journal(&self, journal: Arc<ReplicaJournal>) {
        let _ = self.journal.set(journal);
    }

    /// When a node and its replica are both gone, take the node's cells over
    /// from the bucket alone after this long, giving up the saves only those
    /// two had. `None` (the default) waits for either of them to return.
    pub fn set_replica_lost_after(&self, after: Option<Duration>) {
        *lock(&self.replica_lost_after) = after;
    }

    /// Things an operator has to know, since the last call.
    pub fn take_warnings(&self) -> Vec<String> {
        std::mem::take(&mut *lock(&self.warnings))
    }

    fn note(&self, key: &str, gone: bool, until_ms: u64) {
        self.note_full(key, gone, until_ms, None, None)
    }

    fn note_full(
        &self,
        key: &str,
        gone: bool,
        until_ms: u64,
        listener: Option<ReplicaListener>,
        cells: Option<u64>,
    ) {
        let mut s = lock(&self.seen);
        if s.len() > 10_000 {
            s.retain(|_, v| !v.gone);
        }
        s.insert(
            key.to_string(),
            Seen {
                gone,
                swept: false,
                until_ms,
                read_at: Instant::now(),
                lapsed: false,
                listener,
                cells,
            },
        );
        drop(s);
        if gone {
            self.watch.forget(key);
            self.unchanged.forget(key);
            self.replica_wait.forget(key);
            lock(&self.waiting).remove(key);
        }
    }

    /// `key` is fenced and waits for its replica, and it is too early to look
    /// again. A cluster can sit in this state for hours; it must not keep
    /// every node reading the same record.
    fn still_waiting(&self, key: &str) -> Option<SessionPhase> {
        let w = lock(&self.waiting);
        let w = w.get(key).filter(|w| !w.look.due())?;
        lock(&self.listed)
            .contains(key)
            .then(|| SessionPhase::Fenced {
                replica: w.replica.clone(),
            })
    }

    fn wait_for_replica(&self, key: &str, replica: Option<String>, left_ms: u64) {
        let mut w = lock(&self.waiting);
        let w = w.entry(key.to_string()).or_insert(Waiting {
            replica: None,
            look: Backoff::start(),
        });
        w.replica = replica;
        w.look
            .again(0.25, (self.cfg.ttl * 5).min(Duration::from_millis(left_ms)));
    }

    fn cached(&self, key: &str) -> Option<Seen> {
        lock(&self.seen).get(key).cloned()
    }

    /// Read one session record and remember what it says. `None`: gone.
    fn look(&self, key: &str) -> Result<Option<Stored>, FenceError> {
        let r = read_session(self.store.as_ref(), key)?;
        match r {
            Some(st) if st.rec.state == SessionState::Live => {
                self.note_full(
                    key,
                    false,
                    st.rec.expires_wall_ms,
                    st.rec.replica_listener.clone(),
                    st.rec.cells,
                );
                Ok(Some(st))
            }
            Some(st) if st.rec.state == SessionState::Fenced => {
                self.note(key, false, 0);
                Ok(Some(st))
            }
            _ => {
                self.note(key, true, 0);
                Ok(None)
            }
        }
    }

    /// Has the owner of this live record, just read, lost it? `None`: no
    /// sign of that. Otherwise what is left of the wait until that is sure:
    /// the first of
    ///
    /// - this node has seen the same record for as long as its owner trusts
    ///   it, and the loss hold after that. The owner counts from before it
    ///   sent the record, so it has stopped by then, whatever its clock or
    ///   ours says.
    /// - the record's expiry has passed, and the loss hold after it (which
    ///   makes up for clocks that differ).
    fn lapse(&self, key: &str, st: &Stored) -> Option<Duration> {
        let trusted = match st.rec.ttl_ms {
            // (Of a build that did not say.)
            0 => Duration::MAX,
            ms => Duration::from_millis(ms).saturating_add(self.cfg.loss_hold),
        };
        let mut left = self.unchanged.watch(key, &st.etag, trusted);
        if st.rec.expires_wall_ms > wall_ms() {
            self.watch.forget(key);
            if !left.is_zero() {
                return None;
            }
        } else {
            left = left.min(self.watch.watch(key, &st.etag, self.cfg.hold_by_clock()));
        }
        if left.is_zero() {
            if let Some(s) = lock(&self.seen).get_mut(key) {
                s.lapsed = true;
            }
        }
        Some(left)
    }

    /// Is this the session this very process has, or is just opening? (Its
    /// record can be read before [`NodeSession::sid`] tells.) Any other one of
    /// its node is a past one.
    pub fn is_own(&self, node: &str, sid: &str) -> bool {
        node == self.me && lock(&self.own).as_deref() == Some(sid)
    }

    /// Read these sessions (node, sid) more often than once per TTL, so that
    /// their loss is noticed as soon as it can be: a read of each every sixth
    /// of a TTL.
    pub fn watch_closely(&self, sessions: &[(String, String)]) {
        *lock(&self.close) = sessions.iter().map(|(n, s)| session_key(n, s)).collect();
    }

    /// Other live nodes that take saves, as last seen.
    pub fn replica_peers(&self) -> Vec<ReplicaPeer> {
        let now = wall_ms();
        let mut v: Vec<ReplicaPeer> = lock(&self.seen)
            .iter()
            .filter(|(_, s)| !s.gone && s.until_ms > now)
            .filter_map(|(k, s)| {
                let (node, sid) = parse_key(k)?;
                let listener = s.listener.clone()?;
                (node != self.me).then(|| ReplicaPeer {
                    node: node.to_string(),
                    sid: sid.to_string(),
                    listener,
                })
            })
            .collect();
        v.sort_by(|a, b| (&a.node, &a.sid).cmp(&(&b.node, &b.sid)));
        v
    }

    /// The other live nodes that give cells away, and how many each has, as
    /// last seen (up to a TTL ago). Reads nothing.
    pub fn cell_counts(&self) -> Vec<(String, u64)> {
        let now = wall_ms();
        let mut newest: HashMap<&str, (&str, u64)> = HashMap::new();
        let seen = lock(&self.seen);
        for (k, s) in seen.iter().filter(|(_, s)| !s.gone && s.until_ms > now) {
            let (Some((node, sid)), Some(n)) = (parse_key(k), s.cells) else {
                continue;
            };
            // (Ids sort by age.)
            if node != self.me && newest.get(node).is_none_or(|(have, _)| *have < sid) {
                newest.insert(node, (sid, n));
            }
        }
        let mut v: Vec<(String, u64)> = newest
            .into_iter()
            .map(|(node, (_, n))| (node.to_string(), n))
            .collect();
        v.sort();
        v
    }

    /// `node` says it has `cells` cells now.
    pub fn note_cell_count(&self, node: &str, cells: u64) {
        for (k, s) in lock(&self.seen).iter_mut() {
            if !s.gone && s.cells.is_some() && parse_key(k).is_some_and(|(n, _)| n == node) {
                s.cells = Some(cells);
            }
        }
    }

    /// Wall-clock expiry of a session; 0 once it has ended.
    pub fn expiry(&self, node: &str, sid: &str) -> Result<u64, FenceError> {
        let key = session_key(node, sid);
        if let Some(s) = self.cached(&key) {
            if s.gone {
                return Ok(0);
            }
            if s.until_ms > wall_ms() {
                return Ok(s.until_ms);
            }
        }
        Ok(self
            .look(&key)?
            .filter(|s| s.rec.state == SessionState::Live)
            .map_or(0, |s| s.rec.expires_wall_ms))
    }

    /// Make sure a session is over, so the leases bound to it can be taken.
    /// `Held` while it is live, `LossHold` while its loss is unconfirmed.
    /// Ends it (once) when the loss is confirmed.
    pub fn end(&self, node: &str, sid: &str) -> Result<(), FenceError> {
        let key = session_key(node, sid);
        let own_past =
            node == self.me && self.is_node.load(Ordering::Relaxed) && !self.is_own(node, sid);
        let refuse_live = |until: u64| FenceError::Held {
            id: key.clone(),
            holder: node.to_string(),
            incarnation: 0,
            remaining_ms: until.saturating_sub(wall_ms()),
        };
        if let Some(s) = self.cached(&key) {
            if s.gone {
                return Ok(());
            }
            if !own_past && s.until_ms > wall_ms() && !s.lapsed {
                return Err(refuse_live(s.until_ms));
            }
        }
        let hold = |left_ms: u64| FenceError::LossHold {
            id: key.clone(),
            remaining_ms: left_ms,
        };
        if self.still_waiting(&key).is_some() {
            return Err(hold(1));
        }
        let _one = lock(&self.ending);
        if self.cached(&key).is_some_and(|s| s.gone) {
            return Ok(());
        }
        if self.still_waiting(&key).is_some() {
            return Err(hold(1));
        }
        let Some(mut st) = self.look(&key)? else {
            return Ok(());
        };
        if st.rec.state == SessionState::Live {
            if !own_past {
                let Some(left) = self.lapse(&key, &st) else {
                    return Err(refuse_live(st.rec.expires_wall_ms));
                };
                if !left.is_zero() {
                    return Err(FenceError::LossHold {
                        id: key,
                        remaining_ms: (left.as_millis() as u64).max(1),
                    });
                }
            }
            st.rec.state = if st.has_saves() {
                SessionState::Fenced
            } else {
                SessionState::Ended
            };
            st.etag = self.replace(&key, &st)?;
            if st.rec.state == SessionState::Ended {
                self.note(&key, true, 0);
                self.remove_ended(&key, node, sid);
                return Ok(());
            }
            self.note(&key, false, 0);
        }
        self.drain(&key, &st).inspect_err(|e| {
            if let FenceError::LossHold { remaining_ms, .. } = e {
                let replica = st.rec.replica.as_ref().map(|r| r.node.clone());
                self.wait_for_replica(&key, replica, *remaining_ms);
            }
        })?;
        let (node, sid) = (st.rec.node.clone(), st.rec.sid.clone());
        st.rec.state = SessionState::Ended;
        st.rec.packs.clear();
        st.rec.replica = None;
        st.inline.clear();
        match self.replace(&key, &st) {
            Ok(_) => {}
            // Another node drained it as well and was faster.
            Err(FenceError::Contended { .. }) if self.look(&key)?.is_none() => {}
            Err(e) => return Err(e),
        }
        self.note(&key, true, 0);
        self.remove_ended(&key, &node, &sid);
        Ok(())
    }

    /// Remove what an ended session leaves in the bucket. A missing record
    /// means the same as an ended one. Best effort: a later sweep finds what
    /// is left. `true`: nothing is.
    fn remove_ended(&self, key: &str, node: &str, sid: &str) -> bool {
        let packs = self.store.list(&pack_prefix(node, sid));
        let mut all = packs.is_ok();
        for k in packs.unwrap_or_default() {
            all &= self.store.delete_blob(&k).is_ok();
        }
        self.store.delete(key).is_ok() && all
    }

    fn replace(&self, key: &str, st: &Stored) -> Result<String, FenceError> {
        match self.store.put(
            key,
            &encode(&st.rec, &st.inline)?,
            PutCond::IfMatch(st.etag.clone()),
        ) {
            Ok(etag) => Ok(etag),
            Err(ObjError::PreconditionFailed) => Err(FenceError::Contended { id: key.into() }),
            Err(e) => Err(e.into()),
        }
    }

    /// Every save a fenced session holds, newest per cell.
    fn collect_saves(&self, key: &str, st: &Stored) -> Result<Vec<History>, FenceError> {
        let mut all = if st.inline.is_empty() {
            Vec::new()
        } else {
            decode_parts(&st.inline)?
        };
        let packs = parallel(&st.rec.packs, 8, |n| {
            let k = pack_key(&st.rec.node, &st.rec.sid, *n);
            match self.store.get_blob(&k)? {
                Some(b) => decode_parts(&b),
                None => Err(FenceError::Codec(format!("{key}: pack {n} is missing"))),
            }
        });
        for p in packs {
            all.extend(p?);
        }
        let Some(r) = &st.rec.replica else {
            return Ok(History::collect(all));
        };
        // The replica may have acknowledged saves the bucket never got: only
        // its own journal, the very one the record names, can tell.
        let mine = self
            .journal
            .get()
            .filter(|j| {
                r.node == self.me && self.is_node.load(Ordering::Relaxed) && j.id() == r.journal
            })
            .map(|j| j.seal_and_read(&st.rec.node, &st.rec.sid));
        match mine {
            Some(Ok(v)) => {
                all.extend(v.into_iter().filter(|s| s.version > r.since));
                return Ok(History::collect(all));
            }
            Some(Err(JournalError::Unknown)) | None => {}
            Some(Err(e)) => return Err(FenceError::Codec(e.to_string())),
        }
        let give_up = *lock(&self.replica_lost_after);
        let left = self
            .replica_wait
            .watch(key, &st.etag, give_up.unwrap_or(Duration::MAX));
        if give_up.is_none() || !left.is_zero() {
            return Err(FenceError::LossHold {
                id: key.into(),
                remaining_ms: left.as_millis().clamp(1, u64::MAX as u128) as u64,
            });
        }
        lock(&self.warnings).push(format!(
            "node {} and its replica {} are both gone: taking its cells over from the bucket \
             alone. Saves acknowledged after the last upload are lost.",
            st.rec.node, r.node
        ));
        Ok(History::collect(all))
    }

    /// Move a fenced session's saves into the ordinary checkpoints. Safe to
    /// repeat, and to run on several nodes at once.
    fn drain(&self, key: &str, st: &Stored) -> Result<(), FenceError> {
        let saves = self.collect_saves(key, st)?;
        parallel(&saves, FOLD_PARALLEL, |s| self.ckpts.hand_over(s))
            .into_iter()
            .try_for_each(|r| r.map(|_| ()))
    }

    /// Keys of sessions, and whether each of them has a record for sure. Of
    /// the others, those this process never saw a record of are read here: no
    /// record is no proof that a session is over (its first write may be
    /// under way), so such a key is left out for now, not marked gone.
    fn list_sessions(&self) -> Result<(HashSet<String>, bool), FenceError> {
        let (keys, exact) = self.store.list_candidates("session/")?;
        let mut present: HashSet<String> = keys.into_iter().collect();
        if exact {
            return Ok((present, true));
        }
        let new: Vec<String> = {
            let seen = lock(&self.seen);
            let mut absent = lock(&self.absent);
            absent.retain(|k, _| present.contains(k));
            let new = present.iter().filter(|k| !seen.contains_key(*k));
            new.cloned().collect()
        };
        let due: Vec<String> = {
            let absent = lock(&self.absent);
            let due = |k: &&String| absent.get(*k).is_none_or(Backoff::due);
            new.iter().filter(due).cloned().collect()
        };
        let read = parallel(&due, 8, |k| read_session(self.store.as_ref(), k));
        let mut absent = lock(&self.absent);
        for (k, r) in due.iter().zip(read) {
            let b = absent.entry(k.clone()).or_insert_with(Backoff::start);
            match r {
                Ok(Some(_)) => {
                    absent.remove(k);
                }
                Ok(None) => b.again(1.0, self.cfg.ttl * 100),
                // Left out this time, tried again next time.
                Err(_) => {}
            }
        }
        for k in &new {
            if absent.contains_key(k) {
                present.remove(k);
            }
        }
        Ok((present, false))
    }

    /// Bring the view up to date: list the sessions (at most every quarter
    /// TTL), and read those whose last known expiry has passed. A cluster of
    /// N nodes costs each node about N reads per TTL, however many cells it
    /// has (and more for those it watches closely). Starts the loss hold of
    /// every session found expired.
    pub fn refresh(&self) -> Result<Vec<(String, String, SessionPhase)>, FenceError> {
        let list_now = {
            let mut l = lock(&self.last_list);
            let due = l.is_none_or(|t| t.elapsed() >= self.cfg.ttl / 4);
            if due {
                *l = Some(Instant::now());
            }
            due
        };
        if list_now {
            let (present, exact) = match self.list_sessions() {
                Ok(x) => x,
                Err(e) => {
                    *lock(&self.last_list) = None;
                    return Err(e);
                }
            };
            let mut s = lock(&self.seen);
            for k in &present {
                s.entry(k.clone()).or_insert(Seen {
                    gone: false,
                    swept: false,
                    until_ms: 0,
                    read_at: Instant::now(),
                    lapsed: false,
                    listener: None,
                    cells: None,
                });
            }
            // Not listed: removed, or created after the listing was taken.
            // Only a read of the record itself decides.
            for (k, v) in s.iter_mut() {
                if !v.gone && !(exact && present.contains(k)) {
                    v.until_ms = 0;
                }
            }
            drop(s);
            *lock(&self.listed) = present;
        }
        let known: Vec<(String, Seen)> = lock(&self.seen)
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let now = wall_ms();
        let phase = |(key, _): &(String, Seen)| {
            if let Some(p) = self.still_waiting(key) {
                return Some(p);
            }
            Some(match self.look(key).ok()? {
                None => SessionPhase::Gone,
                Some(s) if s.rec.state == SessionState::Fenced => SessionPhase::Fenced {
                    replica: s.rec.replica.map(|r| r.node),
                },
                Some(s) => match self.lapse(key, &s) {
                    None => SessionPhase::Live,
                    Some(hold_left) => SessionPhase::Lapsed {
                        hold_left,
                        replica: s.rec.replica.map(|r| r.node),
                    },
                },
            })
        };
        // At most one read per session, several at once: a loaded bucket
        // may need 100 ms for each, and all of it adds to takeover time.
        let close = lock(&self.close).clone();
        let (reads, rest): (Vec<_>, Vec<_>) = known.into_iter().partition(|(k, s)| {
            let often = || s.read_at.elapsed() >= self.cfg.ttl / 6 && close.contains(k);
            !s.gone && (s.until_ms <= now || s.lapsed || often())
        });
        let phases = parallel(&reads, 8, phase);
        Ok(rest
            .iter()
            .map(|k| {
                let p = if k.1.gone {
                    SessionPhase::Gone
                } else {
                    SessionPhase::Live
                };
                (k, Some(p))
            })
            .chain(reads.iter().zip(phases))
            .filter_map(|((key, _), p)| {
                let (node, sid) = parse_key(key)?;
                Some((node.to_string(), sid.to_string(), p?))
            })
            .collect())
    }

    /// Clean up after sessions that are over: records whose removal did not
    /// happen when they ended, and journals kept here for them.
    pub fn sweep_ended(&self) {
        let left: Vec<String> = {
            let listed = lock(&self.listed);
            let mut seen = lock(&self.seen);
            // Neither recorded nor asked about any more.
            seen.retain(|k, v| !v.gone || listed.contains(k));
            seen.iter()
                .filter(|(_, v)| v.gone && !v.swept)
                .map(|(k, _)| k.clone())
                .collect()
        };
        // Known to have ended: an ended session never changes again.
        parallel(&left, 8, |k| {
            if let Some((node, sid)) = parse_key(k) {
                if self.remove_ended(k, node, sid) {
                    if let Some(v) = lock(&self.seen).get_mut(k) {
                        v.swept = true;
                    }
                }
            }
        });
        if let Some(j) = self.journal.get() {
            for (node, sid) in j.sessions() {
                // `look` says gone only after reading the record (or its
                // absence) from the bucket.
                if matches!(self.look(&session_key(&node, &sid)), Ok(None)) {
                    j.discard(&node, &sid);
                }
            }
        }
    }
}

// ---------------------------------------------------------------- owner side

/// A cell lease bound to this node's session.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BoundLease {
    pub id: String,
    pub incarnation: u64,
    pub etag: String,
    pub sid: Arc<str>,
}

#[derive(Clone)]
struct Current {
    sid: Arc<str>,
    rev: u64,
    etag: String,
    valid_until: Instant,
}

/// The current session's saves.
#[derive(Default)]
struct Saves {
    sid: Option<Arc<str>>,
    log: SaveLog,
    replica: Option<Replica>,
    last_batch: Option<Instant>,
}

/// What a commit does about the replica.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplicaChange {
    Keep,
    /// From now on this journal on this node has to be asked at takeover.
    /// It must already have begun one for the session.
    Set {
        node: String,
        journal: String,
    },
    /// The bucket has everything; no replica counts any more.
    Clear,
}

/// This node's own session, and the cell leases bound to it.
pub struct NodeSession {
    store: Arc<dyn ObjectStore>,
    node: String,
    cfg: LeaseConfig,
    dir: Arc<SessionDirectory>,
    cur: Mutex<Option<Current>>,
    /// Serializes writes of the session record.
    io: Mutex<()>,
    /// Loss holds of timed leases met while claiming.
    watch: LossWatch,
    saves: Mutex<Saves>,
    listener: OnceLock<ReplicaListener>,
    /// [`SessionRecord::cells`], plus one; 0: not told to others.
    cells: AtomicU64,
    folding: Mutex<()>,
}

/// Run a bucket call, giving up on *waiting* for it after `limit`. A request
/// caught by a silent network partition otherwise holds its caller for the
/// client's whole socket timeout, long after the network came back. The
/// call itself may still land later; every caller treats a timeout as
/// "outcome unknown".
fn bounded<T: Send + 'static>(
    limit: Duration,
    f: impl FnOnce() -> Result<T, ObjError> + Send + 'static,
) -> Result<T, ObjError> {
    let (tx, rx) = mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("sieve-session-io".into())
        .spawn(move || {
            let _ = tx.send(f());
        })?;
    rx.recv_timeout(limit)
        .unwrap_or_else(|_| Err(ObjError::Io(format!("no answer within {limit:?}"))))
}

impl NodeSession {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        node: &str,
        cfg: LeaseConfig,
        dir: Arc<SessionDirectory>,
    ) -> Self {
        dir.is_node.store(true, Ordering::Relaxed);
        Self {
            store,
            node: node.to_string(),
            cfg,
            dir,
            cur: Mutex::new(None),
            io: Mutex::new(()),
            watch: LossWatch::default(),
            saves: Mutex::new(Saves::default()),
            listener: OnceLock::new(),
            cells: AtomicU64::new(0),
            folding: Mutex::new(()),
        }
    }

    /// Advertise that this node takes other nodes' saves at `addr`. Returns
    /// the key callers have to prove they know. Before the first claim.
    pub fn advertise_replica(&self, addr: &str) -> String {
        self.listener
            .get_or_init(|| ReplicaListener {
                addr: addr.to_string(),
                key: format!("{}{}", random_id(), random_id()),
            })
            .key
            .clone()
    }

    /// Tell the other nodes, with the next renewal or save, how many cells
    /// this one has: it gives some away to a node with fewer.
    pub fn set_cell_count(&self, cells: usize) {
        self.cells.store(cells as u64 + 1, Ordering::Relaxed);
    }

    pub fn directory(&self) -> &Arc<SessionDirectory> {
        &self.dir
    }

    /// The current session id, if this node may act on it right now.
    pub fn current(&self) -> Option<Arc<str>> {
        lock(&self.cur)
            .as_ref()
            .filter(|c| Instant::now() < c.valid_until)
            .map(|c| c.sid.clone())
    }

    /// Is a lease taken under session `sid` still good?
    pub fn is_valid(&self, sid: &str) -> bool {
        lock(&self.cur)
            .as_ref()
            .is_some_and(|c| *c.sid == *sid && Instant::now() < c.valid_until)
    }

    /// Does this node have a session it may act on right now?
    pub fn is_open(&self) -> bool {
        self.current().is_some()
    }

    /// This process's current session id, even if it needs renewing.
    pub fn sid(&self) -> Option<Arc<str>> {
        lock(&self.cur).as_ref().map(|c| c.sid.clone())
    }

    /// Monotonic deadline of the current session.
    pub fn valid_until(&self) -> Option<Instant> {
        lock(&self.cur).as_ref().map(|c| c.valid_until)
    }

    fn io_limit(&self) -> Duration {
        self.cfg.ttl.max(Duration::from_secs(2))
    }

    /// Trust the session until `expires_wall_ms`, seen from a write sent at
    /// `sent`.
    fn install(&self, sid: &Arc<str>, rev: u64, etag: String, expires_wall_ms: u64, sent: Instant) {
        // A record found by re-reading may come from an earlier attempt:
        // never trust it past the expiry it carries.
        let by_wall =
            Instant::now() + Duration::from_millis(expires_wall_ms.saturating_sub(wall_ms()));
        let valid_until = (sent + self.cfg.ttl)
            .min(by_wall)
            .checked_sub(self.cfg.safety_margin)
            .unwrap_or(sent);
        *lock(&self.cur) = Some(Current {
            sid: sid.clone(),
            rev,
            etag,
            valid_until,
        });
    }

    fn put(&self, key: &str, body: Vec<u8>, cond: PutCond) -> Result<String, ObjError> {
        let (store, key) = (self.store.clone(), key.to_string());
        bounded(self.io_limit(), move || store.put(&key, &body, cond))
    }

    fn record(&self, sid: &str, rev: u64) -> SessionRecord {
        SessionRecord {
            node: self.node.clone(),
            sid: sid.to_string(),
            rev,
            expires_wall_ms: wall_ms() + self.cfg.ttl.as_millis() as u64,
            ttl_ms: self.cfg.ttl.as_millis() as u64,
            state: SessionState::Live,
            op: random_id(),
            packs: Vec::new(),
            replica: None,
            replica_listener: self.listener.get().cloned(),
            cells: self.cells.load(Ordering::Relaxed).checked_sub(1),
        }
    }

    fn open(&self) -> Result<Arc<str>, FenceError> {
        let sent = Instant::now();
        let sid: Arc<str> = Arc::from(new_sid());
        let rec = self.record(&sid, 1);
        *lock(&self.dir.own) = Some(sid.to_string());
        // Unique id: if the outcome is unknown the next try uses a new one,
        // and a record that did land simply expires unused.
        let etag = self.put(
            &session_key(&self.node, &sid),
            encode(&rec, &[])?,
            PutCond::IfAbsent,
        )?;
        *lock(&self.saves) = Saves {
            sid: Some(sid.clone()),
            ..Default::default()
        };
        self.install(&sid, 1, etag, rec.expires_wall_ms, sent);
        Ok(sid)
    }

    /// Renew the session (or open the first one). `Lost`: somebody ended it;
    /// every lease bound to it is gone and the next call opens a new one.
    /// Any other error leaves it as it was, usable until its deadline.
    pub fn renew(&self) -> Result<Arc<str>, FenceError> {
        let _io = lock(&self.io);
        self.renew_locked()
    }

    /// [`NodeSession::renew`], unless a commit did that a moment ago (within
    /// a quarter TTL). For a loop that calls it every third of a TTL.
    pub fn keep_alive(&self) -> Result<Arc<str>, FenceError> {
        let fresh = |c: &Current| {
            let full = self.cfg.ttl.saturating_sub(self.cfg.safety_margin);
            c.valid_until > Instant::now() + full.saturating_sub(self.cfg.ttl / 4)
        };
        if let Some(c) = lock(&self.cur).as_ref().filter(|c| fresh(c)) {
            return Ok(c.sid.clone());
        }
        self.renew()
    }

    fn renew_locked(&self) -> Result<Arc<str>, FenceError> {
        let Some(sid) = self.sid() else {
            return self.open();
        };
        self.write_record(&sid, &[], ReplicaChange::Keep, false)?;
        Ok(sid)
    }

    fn lost(&self, sid: &str) -> FenceError {
        let key = session_key(&self.node, sid);
        let mut cur = lock(&self.cur);
        if cur.as_ref().is_some_and(|c| *c.sid == *sid) {
            *cur = None;
            *lock(&self.dir.own) = None;
        }
        FenceError::Lost { id: key }
    }

    /// Write the session record: renews the session and commits `batch`
    /// plus whatever the replica has and the bucket does not. With `insist`
    /// a failing bucket is retried until the session's deadline.
    fn write_record(
        &self,
        sid: &Arc<str>,
        batch: &[Save],
        change: ReplicaChange,
        insist: bool,
    ) -> Result<(), FenceError> {
        let key = session_key(&self.node, sid);
        let Some(mut base) = lock(&self.cur).clone().filter(|c| c.sid == *sid) else {
            return Err(FenceError::Lost { id: key });
        };
        let may_retry = || insist && Instant::now() < base.valid_until;
        let (plan, replica) = {
            let mut s = lock(&self.saves);
            let replica = match change {
                ReplicaChange::Keep => s.replica.clone(),
                ReplicaChange::Set { node, journal } => Some(Replica {
                    node,
                    journal,
                    // This record takes everything numbered so far along
                    // (saves are numbered and committed under one lock).
                    since: s.log.last_version(),
                }),
                ReplicaChange::Clear => None,
            };
            (s.log.plan(batch), replica)
        };
        if let Some((n, parts)) = &plan.pack {
            let (k, body) = (
                pack_key(&self.node, sid, *n),
                Arc::<[u8]>::from(encode_parts(parts.iter())),
            );
            loop {
                let (store, k, body) = (self.store.clone(), k.clone(), body.clone());
                match bounded(self.io_limit(), move || store.put_blob(&k, &body)) {
                    Ok(()) => break,
                    Err(_) if may_retry() => std::thread::sleep(Duration::from_millis(20)),
                    Err(e) => return Err(e.into()),
                }
            }
        }
        let inline = if plan.inline.is_empty() {
            Vec::new()
        } else {
            encode_parts(plan.inline.iter())
        };
        let mut rec = self.record(sid, 0);
        rec.packs = plan.packs.clone();
        rec.replica = replica.clone();
        let mut conflicts = 0u32;
        let (rev, etag, expires, sent) = loop {
            let sent = Instant::now();
            rec.rev = base.rev + 1;
            rec.expires_wall_ms = wall_ms() + self.cfg.ttl.as_millis() as u64;
            let body = encode(&rec, &inline)?;
            match self.put(&key, body, PutCond::IfMatch(base.etag.clone())) {
                Ok(etag) => break (rec.rev, etag, rec.expires_wall_ms, sent),
                Err(ObjError::PreconditionFailed) => {
                    // Ended by somebody, or an attempt of ours landed
                    // without an answer.
                    let (store, k) = (self.store.clone(), key.clone());
                    let now = bounded(self.io_limit(), move || Ok(read_session(&*store, &k)));
                    match now {
                        Ok(Ok(Some(r))) if r.rec.state == SessionState::Live => {
                            if r.rec.op == rec.op {
                                break (r.rec.rev, r.etag, r.rec.expires_wall_ms, sent);
                            }
                            if r.rec.rev > base.rev {
                                // An earlier write we had given up on. This
                                // record replaces all of it.
                                base.rev = r.rec.rev;
                                base.etag = r.etag;
                                continue;
                            }
                            // Unchanged: a transient conflict (S3 409).
                            conflicts += 1;
                            if conflicts > 5 && !may_retry() {
                                return Err(FenceError::Contended { id: key });
                            }
                            std::thread::sleep(Duration::from_millis(5 * conflicts.min(10) as u64));
                        }
                        Ok(Ok(_)) => {
                            self.dir.note(&key, false, 0);
                            return Err(self.lost(sid));
                        }
                        Ok(Err(e)) if !may_retry() => return Err(e),
                        Err(e) if !may_retry() => return Err(e.into()),
                        _ => std::thread::sleep(Duration::from_millis(20)),
                    }
                }
                Err(_) if may_retry() => std::thread::sleep(Duration::from_millis(20)),
                Err(e) => return Err(e.into()),
            }
        };
        self.install(sid, rev, etag, expires, sent);
        {
            let mut s = lock(&self.saves);
            s.log.landed(&plan, batch);
            s.replica = replica;
            if !batch.is_empty() {
                s.last_batch = Some(Instant::now());
            }
        }
        if !plan.dropped.is_empty() {
            let (store, node, sid) = (self.store.clone(), self.node.clone(), sid.clone());
            // Best effort, off this path; the end of the session sweeps up.
            let _ = std::thread::Builder::new()
                .name("sieve-pack-gc".into())
                .spawn(move || {
                    for n in plan.dropped {
                        let _ = store.delete_blob(&pack_key(&node, &sid, n));
                    }
                });
        }
        Ok(())
    }

    /// Number the current states of some cells for saving under `sid`, and
    /// find out what changed in them. One caller at a time, which commits
    /// them (or hands them to the replica) before it numbers more.
    /// `Lost` if that session is over.
    pub fn number(
        &self,
        sid: &str,
        states: Vec<(String, u64, Vec<u8>)>,
    ) -> Result<Vec<Save>, FenceError> {
        let current = |s: &Saves| {
            let same = s.sid.as_deref() == Some(sid) && self.sid().as_deref() == Some(sid);
            same.then_some(()).ok_or_else(|| self.over(sid))
        };
        let before: Vec<_> = {
            let mut s = lock(&self.saves);
            current(&s)?;
            states
                .iter()
                .map(|(id, inc, b)| s.log.compare_with(id, *inc, b.len()))
                .collect()
        };
        // Compared without the lock: it takes a while for a large state.
        let follows: Vec<Option<Follows>> = states
            .iter()
            .zip(&before)
            .map(|((_, _, b), before)| {
                let (from, old) = before.as_ref()?;
                let patch = bytepatch::diff(old, b, b.len() / 2)?.into();
                Some(Follows { from: *from, patch })
            })
            .collect();
        let mut s = lock(&self.saves);
        current(&s)?;
        let mut out = Vec::with_capacity(states.len());
        for (((id, incarnation, bytes), before), follows) in
            states.into_iter().zip(before).zip(follows)
        {
            if before.is_some() {
                s.log.compared(&id, follows.is_some());
            }
            let version = s.log.next_version();
            out.push(Save {
                follows,
                ..Save::whole(&id, incarnation, version, bytes)
            });
        }
        Ok(out)
    }

    /// Commit saves to the bucket: durable there when this returns `Ok`.
    ///
    /// A failing bucket is retried until the session's own deadline. If the
    /// outcome is still unknown then, the session is given up as a whole
    /// (`Lost`): every cell goes back to its last acknowledged save, on this
    /// node or another, so a save reported as failed is not kept by accident
    /// in memory here.
    pub fn commit(
        &self,
        sid: &Arc<str>,
        batch: &[Save],
        change: ReplicaChange,
    ) -> Result<(), FenceError> {
        let _io = lock(&self.io);
        match self.write_record(sid, batch, change, true) {
            Ok(()) => Ok(()),
            Err(e @ FenceError::Lost { .. }) => Err(e),
            Err(_) => Err(self.lost(sid)),
        }
    }

    /// The replica confirmed these saves on its disk: they count as saved.
    /// The next commit or renewal takes them to the bucket.
    pub fn replicated(&self, sid: &str, batch: Vec<Save>) {
        let mut s = lock(&self.saves);
        if s.sid.as_deref() == Some(sid) {
            s.log.replicated(batch);
            s.last_batch = Some(Instant::now());
        }
    }

    /// Saves up to this version need no replica any more.
    pub fn sent_through(&self) -> u64 {
        lock(&self.saves).log.sent_through()
    }

    /// Does the replica have saves the bucket does not?
    pub fn has_unsent(&self) -> bool {
        lock(&self.saves).log.has_unsent()
    }

    /// The replica the bucket record names now.
    pub fn replica(&self) -> Option<Replica> {
        lock(&self.saves).replica.clone()
    }

    /// Move committed saves of quiet cells into their ordinary checkpoints
    /// (all of them once no save has arrived for a whole TTL). Returns how
    /// many. One run at a time; a second caller returns at once.
    pub fn fold(&self) -> usize {
        let Ok(_one) = self.folding.try_lock() else {
            return 0;
        };
        let (sid, todo) = {
            let mut s = lock(&self.saves);
            let idle = s.last_batch.is_none_or(|t| t.elapsed() >= self.cfg.ttl);
            let quiet_for = if idle { Duration::ZERO } else { COLD_AFTER };
            (s.sid.clone(), s.log.due_folds(quiet_for, 256))
        };
        let Some(sid) = sid else { return 0 };
        let done = parallel(&todo, FOLD_PARALLEL / 2, |v| {
            self.is_valid(&sid) && self.dir.ckpts.restore(v).is_ok()
        });
        let mut s = lock(&self.saves);
        if s.sid.as_ref() != Some(&sid) {
            return 0;
        }
        let mut n = 0;
        for (v, ok) in todo.iter().zip(done) {
            if ok {
                s.log.folded(&v.save.id, v.save.version);
                n += 1;
            }
        }
        n
    }

    /// Before one cell is released: bring its ordinary checkpoint up to its
    /// last acknowledged save.
    pub fn settle(&self, lease: &BoundLease) -> Result<(), FenceError> {
        // After any fold under way: that may be writing an older save.
        let _one = lock(&self.folding);
        let save = {
            let s = lock(&self.saves);
            if s.sid.as_ref() != Some(&lease.sid) {
                return Err(self.over(&lease.sid));
            }
            s.log.unfolded(&lease.id, lease.incarnation)
        };
        if let Some(v) = save {
            self.dir.ckpts.restore(&v)?;
            let mut s = lock(&self.saves);
            if s.sid.as_ref() == Some(&lease.sid) {
                s.log.folded(&v.save.id, v.save.version);
            }
        }
        Ok(())
    }

    /// Write a cell's ordinary checkpoint directly, before giving the cell
    /// up: `bytes` must include everything acknowledged for it, and nothing
    /// may be saved for it afterwards.
    pub fn final_checkpoint(&self, lease: &BoundLease, bytes: &[u8]) -> Result<u64, FenceError> {
        let _one = lock(&self.folding);
        let version = {
            let mut s = lock(&self.saves);
            if s.sid.as_ref() != Some(&lease.sid) {
                return Err(self.over(&lease.sid));
            }
            // Newer than any save of this cell the log may still name.
            s.log.next_version()
        };
        let seq = self
            .dir
            .ckpts
            .put_version(&lease.id, lease.incarnation, Some(version), bytes)?;
        self.drop_cell(lease);
        Ok(seq)
    }

    fn over(&self, sid: &str) -> FenceError {
        FenceError::Lost {
            id: session_key(&self.node, sid),
        }
    }

    fn drop_cell(&self, lease: &BoundLease) {
        let mut s = lock(&self.saves);
        if s.sid.as_ref() == Some(&lease.sid) {
            s.log.drop_cell(&lease.id);
        }
    }

    /// A session to claim a cell in: the current one, renewed first when half
    /// of it is used up (whoever claims still has to load the cell before it
    /// can serve), else a new one.
    fn ensure(&self) -> Result<Arc<str>, FenceError> {
        let roomy = || {
            lock(&self.cur)
                .as_ref()
                .filter(|c| c.valid_until > Instant::now() + self.cfg.ttl / 2)
                .map(|c| c.sid.clone())
        };
        if let Some(s) = roomy() {
            return Ok(s);
        }
        let _io = lock(&self.io);
        if let Some(s) = roomy() {
            return Ok(s);
        }
        match self.renew_locked() {
            Err(FenceError::Lost { .. }) => self.renew_locked(),
            // It could not be renewed now, but it still stands.
            Err(e) => self.current().ok_or(e),
            r => r,
        }
    }

    /// Claim a cell for this node's session. Never blocks on another holder:
    /// `Held` / `LossHold` / `Contended` are for the caller to retry.
    /// Claiming a cell this session already holds returns the same lease,
    /// with the cell's checkpoint brought up to its last save.
    pub fn claim(&self, id: &str) -> Result<BoundLease, FenceError> {
        let sid = self.ensure()?;
        let cur = read_wire(self.store.as_ref(), id)?;
        let (incarnation, cond) = match &cur {
            Some((r, etag)) if r.bound() == Some((self.node.as_str(), &*sid)) => {
                let l = BoundLease {
                    id: id.to_string(),
                    incarnation: r.incarnation,
                    etag: etag.clone(),
                    sid,
                };
                // The caller starts from the ordinary checkpoint, so that
                // must hold whatever this session acknowledged before.
                self.settle(&l)?;
                return Ok(l);
            }
            // Bound to a session of ours that another thread just opened.
            Some((r, _))
                if r.bound().is_some_and(|(n, s)| {
                    n == self.node && self.sid().is_some_and(|c| *c == *s)
                }) =>
            {
                return Err(FenceError::Contended { id: id.into() });
            }
            // A timed lease of this node from a build before sessions.
            Some((r, etag)) if !r.released && r.node.is_none() && r.holder == self.node => {
                (r.incarnation + 1, PutCond::IfMatch(etag.clone()))
            }
            _ => match claim_check(id, cur, &self.watch, &self.dir, self.cfg.hold_by_clock())? {
                Claimable::Absent => (1, PutCond::IfAbsent),
                Claimable::Yes { incarnation, etag } => (incarnation + 1, PutCond::IfMatch(etag)),
            },
        };
        // Ending another node's session and bringing its saves over can take
        // most of this node's own.
        let sid = self.ensure()?;
        let rec = WireLease {
            holder: format!("{}#{sid}", self.node),
            incarnation,
            expires_wall_ms: BOUND_EXPIRES_MS,
            released: false,
            node: Some(self.node.clone()),
            session: Some(sid.to_string()),
        };
        let etag = self.write(id, &rec, cond)?;
        self.watch.forget(id);
        Ok(BoundLease {
            id: id.to_string(),
            incarnation,
            etag,
            sid,
        })
    }

    /// Claim, retrying through hold/contention, up to `timeout`.
    pub fn claim_blocking(&self, id: &str, timeout: Duration) -> Result<BoundLease, FenceError> {
        let deadline = Instant::now() + timeout;
        loop {
            match self.claim(id) {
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
                r => return r,
            }
        }
    }

    fn write(&self, id: &str, rec: &WireLease, cond: PutCond) -> Result<String, FenceError> {
        let body = serde_json::to_vec(rec).map_err(|e| FenceError::Codec(e.to_string()))?;
        match self.store.put(&lease_key(id), &body, cond) {
            Ok(etag) => Ok(etag),
            Err(ObjError::PreconditionFailed) => Err(FenceError::Contended { id: id.into() }),
            Err(e) => Err(e.into()),
        }
    }

    /// Give one cell up: the next claimer takes it at once, starting from its
    /// ordinary checkpoint, so [`NodeSession::settle`] it (or write its
    /// [`NodeSession::final_checkpoint`]) first. `Lost` if the lease belongs
    /// to a session that is over: its cells are freed by ending it, which
    /// takes care of its saves.
    pub fn release(&self, lease: &BoundLease) -> Result<(), FenceError> {
        self.release_to(lease, None)
    }

    /// [`NodeSession::release`], saying which node is about to claim it: until
    /// it has, callers are sent there. Only a hint; anybody may claim it.
    pub fn release_to(&self, lease: &BoundLease, next: Option<&str>) -> Result<(), FenceError> {
        if self.sid().as_ref() != Some(&lease.sid) {
            return Err(self.over(&lease.sid));
        }
        let rec = WireLease {
            holder: self.node.clone(),
            incarnation: lease.incarnation,
            expires_wall_ms: 0,
            released: true,
            node: next.map(str::to_string),
            session: None,
        };
        match self.write(&lease.id, &rec, PutCond::IfMatch(lease.etag.clone())) {
            Ok(_) => Ok(()),
            Err(FenceError::Contended { id }) => Err(FenceError::Lost { id }),
            Err(e) => Err(e),
        }
    }

    /// Leave for good. Cells still bound to the session can be claimed by
    /// others at once, so stop serving them first. If some of its saves are
    /// not in ordinary checkpoints yet, others drain them first.
    pub fn close(&self) -> Result<(), FenceError> {
        let _io = lock(&self.io);
        let Some(sid) = self.sid() else {
            return Ok(());
        };
        if self.replica().is_some() {
            // Without this the cells would have to wait for the replica.
            let _ = self.write_record(&sid, &[], ReplicaChange::Clear, true);
        }
        let Some(c) = lock(&self.cur).take() else {
            return Ok(());
        };
        // `end` treats it as a past session of this node.
        *lock(&self.dir.own) = None;
        self.dir.end(&self.node, &c.sid)
    }

    /// Restate a bound lease as a [`Held`] with the session's deadline.
    pub fn as_held(&self, l: &BoundLease) -> Held {
        Held {
            id: l.id.clone(),
            incarnation: l.incarnation,
            etag: l.etag.clone(),
            valid_until: lock(&self.cur)
                .as_ref()
                .filter(|c| c.sid == l.sid)
                .map(|c| c.valid_until)
                .unwrap_or_else(Instant::now),
        }
    }
}

/// Every save that is so far only in the save log of some session, live or
/// not, newest per cell: what a restore from the bucket alone has to put on
/// top of the ordinary checkpoints. Saves that only a replica has on its
/// disk are not in the bucket and not in here.
pub fn logged_saves(store: &Arc<dyn ObjectStore>) -> Result<Vec<Save>, FenceError> {
    let mut best: HashMap<String, History> = HashMap::new();
    for key in store.list("session/")? {
        let Some(st) = read_session(store.as_ref(), &key)? else {
            continue;
        };
        let mut all = if st.inline.is_empty() {
            Vec::new()
        } else {
            decode_parts(&st.inline)?
        };
        for n in &st.rec.packs {
            let k = pack_key(&st.rec.node, &st.rec.sid, *n);
            match store.get_blob(&k)? {
                Some(b) => all.extend(decode_parts(&b)?),
                None => return Err(FenceError::Codec(format!("{key}: pack {n} is missing"))),
            }
        }
        for h in History::collect(all) {
            if best
                .get(&h.id)
                .is_none_or(|have| have.incarnation < h.incarnation)
            {
                best.insert(h.id.clone(), h);
            }
        }
    }
    let ckpts = CheckpointStore::new(store.clone());
    let mut out = Vec::new();
    for h in best.into_values() {
        if let Some(b) = ckpts.resolve(&h)? {
            out.push(Save::whole(&h.id, h.incarnation, h.version, b));
        }
    }
    Ok(out)
}

/// Which session a stored lease is bound to, for an orphan scan.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum LeaseState {
    /// Bound to `(node, sid)`.
    Bound { node: String, sid: String },
    /// A timed lease (written by a [`crate::LeaseManager`]).
    Timed { expires_wall_ms: u64 },
    /// Released: free to claim.
    Released,
}

/// Read a lease's state (one bucket read; `None`: no such lease).
pub fn lease_state(store: &dyn ObjectStore, id: &str) -> Result<Option<LeaseState>, FenceError> {
    Ok(read_wire(store, id)?.map(|(r, _)| {
        if r.released {
            LeaseState::Released
        } else if let Some((node, sid)) = r.bound() {
            LeaseState::Bound {
                node: node.to_string(),
                sid: sid.to_string(),
            }
        } else {
            LeaseState::Timed {
                expires_wall_ms: r.expires_wall_ms,
            }
        }
    }))
}
