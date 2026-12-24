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
//! * **Restart.** A node may end earlier sessions of its own name at once
//!   (the operator guarantees node names are unique, as for timed leases).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::fencing::{
    claim_check, lease_key, read_wire, wall_ms, Claimable, FenceError, Held, LeaseConfig,
    LossWatch, WireLease, BOUND_EXPIRES_MS,
};
use crate::objstore::{ObjError, ObjectStore, PutCond};

/// An ended session's record is removed this long after its last expiry.
const KEEP_ENDED_MS: u64 = 10 * 60 * 1000;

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
    /// Over: it can never be renewed, and its cells may be claimed.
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
    pub state: SessionState,
}

/// `session/<node>/<sid>`.
fn session_key(node: &str, sid: &str) -> String {
    format!("session/{node}/{sid}")
}

/// `(node, sid)` of a session key.
fn parse_key(key: &str) -> Option<(&str, &str)> {
    key.strip_prefix("session/")?.rsplit_once('/')
}

fn read_session(
    store: &dyn ObjectStore,
    key: &str,
) -> Result<Option<(SessionRecord, String)>, FenceError> {
    match store.get(key)? {
        None => Ok(None),
        Some((b, etag)) => Ok(Some((
            serde_json::from_slice(&b).map_err(|e| FenceError::Codec(e.to_string()))?,
            etag,
        ))),
    }
}

fn encode(rec: &SessionRecord) -> Result<Vec<u8>, FenceError> {
    serde_json::to_vec(rec).map_err(|e| FenceError::Codec(e.to_string()))
}

/// Unique session id: start time (so ids sort by age) plus a random part.
fn new_sid(node: &str) -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    use std::hash::{BuildHasher, Hasher};
    let os_random = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();
    let d = Sha256::new()
        .chain_update(node.as_bytes())
        .chain_update(std::process::id().to_le_bytes())
        .chain_update(N.fetch_add(1, Ordering::Relaxed).to_le_bytes())
        .chain_update(os_random.to_le_bytes())
        .finalize();
    format!("{:012x}-{}", wall_ms(), hex::encode(&d[..8]))
}

// ---------------------------------------------------------------- directory

/// What one node knows about a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SessionPhase {
    /// Renewed recently.
    Live,
    /// Expired; the confirmed-loss hold has this much left.
    Lapsed { hold_left: Duration },
    /// Ended or removed: its cells may be claimed.
    Gone,
}

#[derive(Clone, Copy)]
struct Seen {
    gone: bool,
    /// Expiry last read. A live session is not read again before then.
    until_ms: u64,
}

/// Every node's sessions, as seen from one process (cached).
pub struct SessionDirectory {
    store: Arc<dyn ObjectStore>,
    me: String,
    cfg: LeaseConfig,
    /// Set by [`NodeSession`]: this process *is* node `me`, so other
    /// sessions of that name are its own past ones.
    is_node: AtomicBool,
    watch: LossWatch,
    seen: Mutex<HashMap<String, Seen>>,
    last_list: Mutex<Option<Instant>>,
    /// One session is ended at a time: the many claims that follow a node's
    /// death wait for the first instead of all doing the same.
    ending: Mutex<()>,
}

impl SessionDirectory {
    pub fn new(store: Arc<dyn ObjectStore>, me: &str, cfg: LeaseConfig) -> Self {
        Self {
            store,
            me: me.to_string(),
            cfg,
            is_node: AtomicBool::new(false),
            watch: LossWatch::default(),
            seen: Mutex::new(HashMap::new()),
            last_list: Mutex::new(None),
            ending: Mutex::new(()),
        }
    }

    fn note(&self, key: &str, gone: bool, until_ms: u64) {
        let mut s = lock(&self.seen);
        if s.len() > 10_000 {
            s.retain(|_, v| !v.gone);
        }
        s.insert(key.to_string(), Seen { gone, until_ms });
        drop(s);
        if gone {
            self.watch.forget(key);
        }
    }

    fn cached(&self, key: &str) -> Option<Seen> {
        lock(&self.seen).get(key).copied()
    }

    /// Read one session record and remember what it says.
    fn look(&self, key: &str) -> Result<Option<(SessionRecord, String)>, FenceError> {
        let r = read_session(self.store.as_ref(), key)?;
        match &r {
            Some((rec, _)) if rec.state == SessionState::Live => {
                self.note(key, false, rec.expires_wall_ms)
            }
            _ => self.note(key, true, 0),
        }
        Ok(r.filter(|(rec, _)| rec.state == SessionState::Live))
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
            .map(|(r, _)| r.expires_wall_ms)
            .unwrap_or(0))
    }

    /// Make sure a session is over, so the leases bound to it can be taken.
    /// `Held` while it is live, `LossHold` while its loss is unconfirmed.
    /// Ends it (once) when the loss is confirmed.
    pub fn end(&self, node: &str, sid: &str) -> Result<(), FenceError> {
        let key = session_key(node, sid);
        let own_past = node == self.me && self.is_node.load(Ordering::Relaxed);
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
            if !own_past && s.until_ms > wall_ms() {
                return Err(refuse_live(s.until_ms));
            }
        }
        let _one = lock(&self.ending);
        if self.cached(&key).is_some_and(|s| s.gone) {
            return Ok(());
        }
        let Some((mut rec, etag)) = self.look(&key)? else {
            return Ok(());
        };
        if !own_past {
            if rec.expires_wall_ms > wall_ms() {
                self.watch.forget(&key);
                return Err(refuse_live(rec.expires_wall_ms));
            }
            let left = self.watch.watch(&key, &etag, self.cfg.loss_hold);
            if !left.is_zero() {
                return Err(FenceError::LossHold {
                    id: key,
                    remaining_ms: (left.as_millis() as u64).max(1),
                });
            }
        }
        rec.state = SessionState::Ended;
        match self.store.put(&key, &encode(&rec)?, PutCond::IfMatch(etag)) {
            Ok(_) => {
                self.note(&key, true, 0);
                Ok(())
            }
            Err(ObjError::PreconditionFailed) => Err(FenceError::Contended { id: key }),
            Err(e) => Err(e.into()),
        }
    }

    /// Bring the view up to date: list the sessions (at most every quarter
    /// TTL), and read those whose last known expiry has passed. A cluster of
    /// N nodes costs each node about N reads per TTL, however many cells it
    /// has. Starts the loss hold of every session found expired.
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
            let present: std::collections::HashSet<String> = match self.store.list("session/") {
                Ok(k) => k.into_iter().collect(),
                Err(e) => {
                    *lock(&self.last_list) = None;
                    return Err(e.into());
                }
            };
            let mut s = lock(&self.seen);
            for k in &present {
                s.entry(k.clone()).or_insert(Seen {
                    gone: false,
                    until_ms: 0,
                });
            }
            // Not listed: removed, or created after the listing was taken.
            // Only a read of the record itself decides.
            for (k, v) in s.iter_mut() {
                if !v.gone && !present.contains(k) {
                    v.until_ms = 0;
                }
            }
        }
        let known: Vec<(String, Seen)> = lock(&self.seen)
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        let now = wall_ms();
        let mut out = Vec::with_capacity(known.len());
        for (key, s) in known {
            let Some((node, sid)) = parse_key(&key) else {
                continue;
            };
            let phase = if s.gone {
                SessionPhase::Gone
            } else if s.until_ms > now {
                SessionPhase::Live
            } else {
                match self.look(&key) {
                    Ok(None) => SessionPhase::Gone,
                    Ok(Some((r, _))) if r.expires_wall_ms > now => {
                        self.watch.forget(&key);
                        SessionPhase::Live
                    }
                    Ok(Some((_, etag))) => SessionPhase::Lapsed {
                        hold_left: self.watch.watch(&key, &etag, self.cfg.loss_hold),
                    },
                    Err(_) => continue,
                }
            };
            out.push((node.to_string(), sid.to_string(), phase));
        }
        Ok(out)
    }

    /// Remove records of sessions that ended long ago.
    pub fn sweep_ended(&self) {
        let gone: Vec<String> = lock(&self.seen)
            .iter()
            .filter(|(_, v)| v.gone)
            .map(|(k, _)| k.clone())
            .collect();
        for key in gone {
            match read_session(self.store.as_ref(), &key) {
                Ok(Some((r, _)))
                    if r.state == SessionState::Ended
                        && r.expires_wall_ms + KEEP_ENDED_MS < wall_ms() =>
                {
                    let _ = self.store.delete(&key);
                }
                Ok(None) => {
                    lock(&self.seen).remove(&key);
                }
                _ => {}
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
    rec: SessionRecord,
    etag: String,
    valid_until: Instant,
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
        }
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

    fn install(&self, rec: SessionRecord, etag: String, sent: Instant) {
        // A record found by re-reading may come from an earlier attempt:
        // never trust it past the expiry it carries.
        let by_wall =
            Instant::now() + Duration::from_millis(rec.expires_wall_ms.saturating_sub(wall_ms()));
        let valid_until = (sent + self.cfg.ttl)
            .min(by_wall)
            .checked_sub(self.cfg.safety_margin)
            .unwrap_or(sent);
        let mut cur = lock(&self.cur);
        let sid = match cur.as_ref() {
            Some(c) if *c.sid == *rec.sid => c.sid.clone(),
            _ => Arc::from(rec.sid.as_str()),
        };
        *cur = Some(Current {
            sid,
            rec,
            etag,
            valid_until,
        });
    }

    fn put(&self, rec: &SessionRecord, cond: PutCond) -> Result<String, FenceError> {
        let (store, key, body) = (
            self.store.clone(),
            session_key(&rec.node, &rec.sid),
            encode(rec)?,
        );
        Ok(bounded(self.io_limit(), move || {
            store.put(&key, &body, cond)
        })?)
    }

    fn open(&self) -> Result<Arc<str>, FenceError> {
        let sent = Instant::now();
        let rec = SessionRecord {
            node: self.node.clone(),
            sid: new_sid(&self.node),
            rev: 1,
            expires_wall_ms: wall_ms() + self.cfg.ttl.as_millis() as u64,
            state: SessionState::Live,
        };
        // Unique id: if the outcome is unknown the next try uses a new one,
        // and a record that did land simply expires unused.
        let etag = self.put(&rec, PutCond::IfAbsent)?;
        self.install(rec, etag, sent);
        Ok(self.sid().expect("just installed"))
    }

    /// Renew the session (or open the first one). `Lost`: somebody ended it;
    /// every lease bound to it is gone and the next call opens a new one.
    /// Any other error leaves it as it was, usable until its deadline.
    pub fn renew(&self) -> Result<Arc<str>, FenceError> {
        let _io = lock(&self.io);
        self.renew_locked()
    }

    fn renew_locked(&self) -> Result<Arc<str>, FenceError> {
        let Some(c) = lock(&self.cur).clone() else {
            return self.open();
        };
        let mut tries = 0;
        loop {
            let sent = Instant::now();
            let mut rec = c.rec.clone();
            rec.rev += 1;
            rec.expires_wall_ms = wall_ms() + self.cfg.ttl.as_millis() as u64;
            match self.put(&rec, PutCond::IfMatch(c.etag.clone())) {
                Ok(etag) => {
                    self.install(rec, etag, sent);
                    return Ok(c.sid);
                }
                Err(FenceError::Obj(ObjError::PreconditionFailed)) => {
                    // Ended by somebody, or an earlier attempt of ours
                    // landed without an answer.
                    let key = session_key(&self.node, &c.sid);
                    let (store, k) = (self.store.clone(), key.clone());
                    let now = bounded(self.io_limit(), move || Ok(read_session(&*store, &k)))??;
                    match now {
                        Some((r, etag)) if r.state == SessionState::Live => {
                            if r.rev > c.rec.rev {
                                self.install(r, etag, sent);
                                return Ok(c.sid);
                            }
                            // Unchanged: a transient conflict (S3 409).
                            tries += 1;
                            if tries >= 5 {
                                return Err(FenceError::Contended { id: key });
                            }
                            std::thread::sleep(Duration::from_millis(5 * tries));
                        }
                        _ => {
                            self.dir.note(&key, true, 0);
                            *lock(&self.cur) = None;
                            return Err(FenceError::Lost { id: key });
                        }
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// A session this node may act on: the current one if it is valid, else
    /// renewed or newly opened.
    fn ensure(&self) -> Result<Arc<str>, FenceError> {
        if let Some(s) = self.current() {
            return Ok(s);
        }
        let _io = lock(&self.io);
        if let Some(s) = self.current() {
            return Ok(s);
        }
        match self.renew_locked() {
            Err(FenceError::Lost { .. }) => self.renew_locked(),
            r => r,
        }
    }

    /// Claim a cell for this node's session. Never blocks on another holder:
    /// `Held` / `LossHold` / `Contended` are for the caller to retry.
    /// Claiming a cell this session already holds returns the same lease.
    pub fn claim(&self, id: &str) -> Result<BoundLease, FenceError> {
        let sid = self.ensure()?;
        let cur = read_wire(self.store.as_ref(), id)?;
        let (incarnation, cond) = match &cur {
            Some((r, etag)) if r.bound() == Some((self.node.as_str(), &*sid)) => {
                return Ok(BoundLease {
                    id: id.to_string(),
                    incarnation: r.incarnation,
                    etag: etag.clone(),
                    sid,
                });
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
            _ => match claim_check(id, cur, &self.watch, &self.dir, self.cfg.loss_hold)? {
                Claimable::Absent => (1, PutCond::IfAbsent),
                Claimable::Yes { incarnation, etag } => (incarnation + 1, PutCond::IfMatch(etag)),
            },
        };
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

    /// Give one cell up: the next claimer takes it at once.
    pub fn release(&self, lease: &BoundLease) -> Result<(), FenceError> {
        let rec = WireLease {
            holder: self.node.clone(),
            incarnation: lease.incarnation,
            expires_wall_ms: 0,
            released: true,
            node: None,
            session: None,
        };
        match self.write(&lease.id, &rec, PutCond::IfMatch(lease.etag.clone())) {
            Ok(_) => Ok(()),
            Err(FenceError::Contended { id }) => Err(FenceError::Lost { id }),
            Err(e) => Err(e),
        }
    }

    /// Leave for good: remove the session record. Cells still bound to it
    /// can be claimed by others at once, so stop serving them first.
    pub fn close(&self) -> Result<(), FenceError> {
        let _io = lock(&self.io);
        let Some(c) = lock(&self.cur).take() else {
            return Ok(());
        };
        let key = session_key(&self.node, &c.sid);
        self.store.delete(&key)?;
        self.dir.note(&key, true, 0);
        Ok(())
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
