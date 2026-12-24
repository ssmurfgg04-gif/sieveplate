//! Consensus over shared storage: [`QuorumStore`] is an [`ObjectStore`]
//! replicated over N independent buckets (3 or 5 — fs dirs, MinIO/S3
//! buckets), with every key a linearizable compare-and-swap register
//! decided by single-decree Paxos run *over storage* (Disk Paxos / CASPaxos
//! style: the acceptors are objects on the backends, and each acceptor
//! step is one conditional write on its backend).
//!
//! Model (stated precisely, also in `docs/durability-tiers-and-fencing.md`):
//!
//! * **Faults: crash-stop / omission, not Byzantine.** A backend may be
//!   down, slow, partitioned from some clients, lose a reply after
//!   applying a write, or serve stale *reads* (its conditional writes are
//!   still checked against its real state). A backend must not lose an
//!   acknowledged write (no rollback to an old snapshot) and must not lie.
//!   A backend restored from an old snapshot is a fault this module does
//!   not tolerate: remove it from the set instead.
//! * **Safety under any timing.** No two different values are ever decided
//!   for one key version; an acknowledged write is never lost while the
//!   backends obey the model, regardless of clock skew, pauses or message
//!   delays. Safety does not depend on leases.
//! * **Liveness needs a majority.** An operation completes iff a majority
//!   (⌊N/2⌋+1) of backends answer; with a majority down every write fails
//!   with `ObjError::Io` and is never acknowledged. Dueling proposers back
//!   off randomly, for a window measured in rounds; losing a conditional write to another proposer on a
//!   backend that answers is contention, retried like a rejection, never
//!   counted as that backend failing; an operation that cannot decide within
//!   [`QuorumConfig::op_timeout`] fails with `Io` (outcome unknown if a
//!   partial accept happened — never reported as success).
//!
//! Per-key protocol (ballot = `(counter, proposer)`):
//! 1. *Prepare*: on each backend, CAS the acceptor record's `promised` to
//!    `b` iff `b > promised`; the reply carries `(accepted_ballot, value)`.
//!    Wait for a majority of promises; take the value with the highest
//!    accepted ballot as the current state.
//! 2. Evaluate the caller's condition (`IfAbsent` / `IfMatch(etag)` / none)
//!    against that state. If it fails and the state was not already
//!    accepted at the same ballot by a majority, the current state is
//!    re-accepted unchanged (so a failure is never reported against a value
//!    that could still vanish).
//! 3. *Accept*: on each backend, CAS `(promised, accepted, value) = (b, b,
//!    new)` iff `b >= promised`. A majority of accepts = decided.
//!
//! ETags are per-write ids (`q` + 128-bit random op id), stable across
//! re-proposals, so `IfMatch` has no ABA. A proposer that sees its own op
//! id decided after a lost round reports success exactly once.
//!
//! Reads run a prepare round with the identity change: the value with the
//! highest accepted ballot among a majority of promises is the state. If
//! that majority already holds it at one ballot it is decided and returned
//! (one round); otherwise it is re-accepted on every reachable backend
//! first (read repair of laggards, two rounds). Because every promise is a
//! conditional write checked against the backend's real state, a backend
//! serving stale GETs cannot make a read return an old value. An opt-in
//! [`QuorumConfig::fast_reads`] answers from one parallel GET when a
//! majority agree — valid only if backend GETs are linearizable.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::objstore::{validate_key, ObjError, ObjectStore, PutCond};

/// `(counter, proposer id)`, totally ordered.
pub type Ballot = (u64, u64);

const MAGIC: &[u8; 4] = b"QRG1";

/// A decided value: payload plus the write's id (the ETag).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QVal {
    pub op: String,
    pub bytes: Vec<u8>,
}

/// Acceptor record stored at `<key>` on each backend.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Acceptor {
    promised: Ballot,
    accepted: Ballot,
    /// `None` = absent (never written, or deleted).
    value: Option<QVal>,
}

#[derive(Serialize, Deserialize)]
struct Header {
    p: Ballot,
    a: Ballot,
    op: Option<String>,
}

impl Acceptor {
    fn encode(&self) -> Vec<u8> {
        let h = Header {
            p: self.promised,
            a: self.accepted,
            op: self.value.as_ref().map(|v| v.op.clone()),
        };
        let hj = serde_json::to_vec(&h).expect("header encodes");
        let body = self
            .value
            .as_ref()
            .map(|v| v.bytes.as_slice())
            .unwrap_or(&[]);
        let mut out = Vec::with_capacity(8 + hj.len() + body.len());
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&(hj.len() as u32).to_le_bytes());
        out.extend_from_slice(&hj);
        out.extend_from_slice(body);
        out
    }

    fn decode(b: &[u8]) -> Result<Self, ObjError> {
        let bad = || ObjError::Io("quorum: corrupt acceptor record".into());
        if b.len() < 8 || &b[..4] != MAGIC {
            return Err(bad());
        }
        let n = u32::from_le_bytes(b[4..8].try_into().unwrap()) as usize;
        if b.len() < 8 + n {
            return Err(bad());
        }
        let h: Header = serde_json::from_slice(&b[8..8 + n]).map_err(|_| bad())?;
        Ok(Self {
            promised: h.p,
            accepted: h.a,
            value: h.op.map(|op| QVal {
                op,
                bytes: b[8 + n..].to_vec(),
            }),
        })
    }
}

/// Tunables.
#[derive(Debug, Clone, Copy)]
pub struct QuorumConfig {
    /// Give up (Io) if no decision within this time.
    pub op_timeout: Duration,
    /// Conditional-write retries per acceptor step. When they run out on a
    /// backend whose reads stay stale, that backend counts as failed for
    /// this step; when they run out because other proposers kept winning,
    /// the whole round is retried (with backoff) instead.
    pub acceptor_retries: u32,
    /// Answer reads from one parallel GET when a majority agree, without a
    /// conditional write. Only safe when every backend's GET is
    /// linearizable (fs, MinIO, AWS S3 are); a backend serving stale reads
    /// (cache, lagging replica) breaks it. Off by default: reads then cost
    /// one conditional-write round (two when repairing).
    pub fast_reads: bool,
}

impl Default for QuorumConfig {
    fn default() -> Self {
        Self {
            op_timeout: Duration::from_secs(10),
            acceptor_retries: 6,
            fast_reads: false,
        }
    }
}

/// Deliberately broken variants, used only to prove that the seeded
/// fault tests detect protocol bugs (mutation check).
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuorumMutation {
    None,
    /// Treat a single acceptor as a quorum.
    QuorumOfOne,
    /// Ignore previously accepted values in phase 1 (classic Paxos bug).
    IgnoreAccepted,
}

struct Backend {
    store: Arc<dyn ObjectStore>,
    /// key → (acceptor, backend etag) last seen by this client.
    ///
    /// Several steps on one key and backend can run at once (a phase
    /// returns at a majority; its stragglers keep running in the
    /// background), and they finish in any order. An entry is therefore
    /// only replaced by a step that started from it (see
    /// [`Backend::remember`]); otherwise a straggler finishing late would
    /// put back an etag the backend no longer has. On a backend serving
    /// stale GETs that cached etag is the only way this client can write
    /// there, so losing it cost the backend for the rest of the run (a
    /// one-down, one-stale set then had no majority).
    cache: Mutex<HashMap<String, (Acceptor, String)>>,
    /// Test hook: hold cache updates of steps started while set.
    gate: Mutex<Option<Arc<CacheGate>>>,
}

/// Test hook ([`QuorumStore::hold_cache_updates`]): steps started while a
/// gate is set block just before updating the client cache, after their
/// conditional write, until [`CacheGate::release`]. This replays, on
/// demand, a straggler from an earlier phase updating the cache after a
/// later step already did.
#[doc(hidden)]
pub struct CacheGate {
    /// (released, steps running, steps held)
    state: Mutex<(bool, usize, usize)>,
    cv: std::sync::Condvar,
}

impl CacheGate {
    fn begin(&self) {
        self.state.lock().unwrap().1 += 1;
        self.cv.notify_all();
    }
    fn end(&self) {
        self.state.lock().unwrap().1 -= 1;
        self.cv.notify_all();
    }
    fn hold(&self) {
        let mut g = self.state.lock().unwrap();
        g.2 += 1;
        self.cv.notify_all();
        while !g.0 {
            g = self.cv.wait(g).unwrap();
        }
        g.2 -= 1;
        self.cv.notify_all();
    }
    /// Wait until every gated step has either ended or is held, and at
    /// least one is held. Returns the number held (0 on timeout).
    pub fn wait_settled(&self, timeout: Duration) -> usize {
        let end = Instant::now() + timeout;
        let mut g = self.state.lock().unwrap();
        while !(g.2 >= 1 && g.1 == g.2) {
            let now = Instant::now();
            if now >= end {
                return 0;
            }
            g = self.cv.wait_timeout(g, end - now).unwrap().0;
        }
        g.2
    }
    /// Let every held step finish, and wait until all gated steps ended.
    pub fn release(&self) {
        let mut g = self.state.lock().unwrap();
        g.0 = true;
        self.cv.notify_all();
        while g.1 > 0 {
            g = self.cv.wait(g).unwrap();
        }
    }
}

/// Ends a gated step on every return path.
struct GateGuard(Option<Arc<CacheGate>>);

impl Drop for GateGuard {
    fn drop(&mut self) {
        if let Some(g) = &self.0 {
            g.end();
        }
    }
}

impl Backend {
    fn cached(&self, key: &str) -> Option<(Acceptor, String)> {
        self.cache.lock().unwrap().get(key).cloned()
    }

    /// Record `a` (backend etag `etag`), written by a step that started
    /// from `basis` (the etag its conditional write named; `None` = it
    /// wrote with IfAbsent). Replaces the entry only if the entry is still
    /// `basis`, or there is none: an entry that changed meanwhile came from
    /// a step that started later than this one, so it is at least as new.
    fn remember(&self, key: &str, basis: Option<&str>, a: Acceptor, etag: String) {
        let mut c = self.cache.lock().unwrap();
        match c.get(key) {
            Some((_, cur)) if Some(cur.as_str()) != basis => return,
            _ => {}
        }
        if c.len() > 50_000 {
            c.clear();
        }
        c.insert(key.to_string(), (a, etag));
    }

    /// Drop the entry if it is still `stale` (the etag a step just found to
    /// be out of date). A different entry is newer: keep it.
    fn forget(&self, key: &str, stale: Option<&str>) {
        let mut c = self.cache.lock().unwrap();
        if let Some((_, cur)) = c.get(key) {
            if Some(cur.as_str()) == stale {
                c.remove(key);
            }
        }
    }

    fn read(&self, key: &str) -> Result<(Acceptor, Option<String>), ObjError> {
        match self.store.get(key)? {
            None => Ok((Acceptor::default(), None)),
            Some((b, e)) => Ok((Acceptor::decode(&b)?, Some(e))),
        }
    }

    /// Atomically transform this backend's acceptor record. `step` returns
    /// `Err(higher)` to reject, `Ok(new)` to write. On success returns the
    /// record as it was before the step.
    ///
    /// A rejection needs no re-read: `promised` only grows on a backend, so
    /// a record that rejects `b`, cached or not, means the backend does too.
    ///
    /// When every try loses its conditional write, the last re-read tells
    /// two cases apart. It showed a newer record: other steps keep winning
    /// on a backend that answers ([`StepOut::Contended`], transient). It
    /// showed the very record that just failed: the backend serves stale
    /// reads, so this client cannot write there now (an error, as for a
    /// backend that is down).
    fn step(
        &self,
        key: &str,
        retries: u32,
        step: &dyn Fn(&Acceptor) -> Result<Acceptor, Ballot>,
    ) -> Result<StepOut, ObjError> {
        let gate = GateGuard(self.gate.lock().unwrap().clone());
        if let Some(g) = &gate.0 {
            g.begin();
        }
        let mut cur = self.cached(key).map(|(a, e)| (a, Some(e)));
        // The etag of the last write that failed its condition.
        let mut failed: Option<Option<String>> = None;
        let mut moved = false;
        for _ in 0..=retries {
            let (rec, etag) = match cur.take() {
                Some(x) => x,
                None => self.read(key)?,
            };
            if let Some(f) = &failed {
                moved = *f != etag;
            }
            let new = match step(&rec) {
                Err(h) => return Ok(StepOut::Rejected(h)),
                Ok(n) => n,
            };
            let cond = match &etag {
                Some(e) => PutCond::IfMatch(e.clone()),
                None => PutCond::IfAbsent,
            };
            match self.store.put(key, &new.encode(), cond) {
                Ok(e) => {
                    if let Some(g) = &gate.0 {
                        g.hold();
                    }
                    self.remember(key, etag.as_deref(), new, e);
                    return Ok(StepOut::Done(rec));
                }
                Err(ObjError::PreconditionFailed) => {
                    self.forget(key, etag.as_deref());
                    failed = Some(etag.clone());
                    // A concurrent step of this client may have cached a
                    // newer etag than a (possibly stale) GET would give.
                    cur = self
                        .cached(key)
                        .filter(|(_, e)| Some(e) != etag.as_ref())
                        .map(|(a, e)| (a, Some(e)));
                    continue;
                }
                Err(e) => {
                    // Maybe applied, reply lost: the etag is unknown now.
                    self.forget(key, etag.as_deref());
                    return Err(e);
                }
            }
        }
        if moved {
            return Ok(StepOut::Contended);
        }
        Err(ObjError::Io(
            "quorum: acceptor write keeps failing on a stale read".into(),
        ))
    }
}

/// Outcome of one acceptor step on one backend ([`Backend::step`]).
enum StepOut {
    /// Written; the record as it was before.
    Done(Acceptor),
    /// The backend already promised this higher ballot.
    Rejected(Ballot),
    /// Other steps on this key kept winning the conditional write on a
    /// backend that answers. Transient: retried in a new round, like a
    /// rejection.
    Contended,
}

/// The caller's requested change.
enum Change {
    Put(PutCond, Vec<u8>),
    Delete,
    Identity,
}

/// One decision per key at a time within this process. Proposers on one key
/// reject each other's rounds; those that share a process can simply queue.
/// (Between processes only the random pauses keep them apart.)
#[derive(Default)]
struct Turns {
    busy: Mutex<HashSet<String>>,
    freed: Condvar,
}

struct Turn<'a>(&'a Turns, String);

impl Turns {
    /// `None`: not free before `deadline`.
    fn wait(&self, key: &str, deadline: Instant) -> Option<Turn<'_>> {
        let mut busy = self.busy.lock().unwrap_or_else(|p| p.into_inner());
        while busy.contains(key) {
            let left = deadline.checked_duration_since(Instant::now())?;
            busy = self
                .freed
                .wait_timeout(busy, left)
                .unwrap_or_else(|p| p.into_inner())
                .0;
        }
        busy.insert(key.to_string());
        Some(Turn(self, key.to_string()))
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut busy = self.0.busy.lock().unwrap_or_else(|p| p.into_inner());
        busy.remove(&self.1);
        drop(busy);
        self.0.freed.notify_all();
    }
}

/// An [`ObjectStore`] over N backends with majority-quorum consensus per key.
pub struct QuorumStore {
    backends: Vec<Arc<Backend>>,
    cfg: QuorumConfig,
    proposer: u64,
    counter: AtomicU64,
    rng: AtomicU64,
    turns: Turns,
    mutation: QuorumMutation,
    /// Test hook: fail the next N writes AFTER a majority accepted (the
    /// "crash between majority write and ack" window). The write is decided;
    /// the caller sees an error.
    crash_after_accept: AtomicU32,
    /// Blob puts of this client still running on some backend, by backend
    /// key (see [`ObjectStore::put_blob`]).
    blobs_in_flight: Arc<Mutex<HashMap<String, BlobFlight>>>,
}

/// Background blob puts of one key ([`QuorumStore::blobs_in_flight`]).
#[derive(Default)]
struct BlobFlight {
    /// Backend puts not finished yet.
    pending: usize,
    /// Deleted after the latest put of the key started.
    deleted: bool,
}

fn random_u64() -> u64 {
    let mut b = [0u8; 8];
    getrandom::fill(&mut b).expect("os entropy");
    u64::from_le_bytes(b)
}

fn random_op() -> String {
    let mut b = [0u8; 16];
    getrandom::fill(&mut b).expect("os entropy");
    format!("q{}", hex::encode(b))
}

enum PhaseOut<T> {
    Ok(T),
    Rejected(Ballot),
    /// Lost to concurrent steps on a backend that answers (see
    /// [`StepOut::Contended`]).
    Contended,
    Failed(ObjError),
}

/// What one [`QuorumStore::fanout`] collected before it returned.
struct Round<T> {
    oks: Vec<(usize, T)>,
    rejected: Vec<Ballot>,
    contended: usize,
    errs: Vec<ObjError>,
}

impl<T> Round<T> {
    /// Some backend refused or lost a race this round: another round
    /// (higher ballot, after a backoff) can still decide.
    fn retryable(&self) -> bool {
        !self.rejected.is_empty() || self.contended > 0
    }
}

impl QuorumStore {
    /// Build over `backends` (an odd count ≥ 3 is required: an even count
    /// adds a failure point without adding fault tolerance).
    pub fn new(backends: Vec<Arc<dyn ObjectStore>>) -> Result<Self, ObjError> {
        Self::with_config(backends, QuorumConfig::default())
    }

    pub fn with_config(
        backends: Vec<Arc<dyn ObjectStore>>,
        cfg: QuorumConfig,
    ) -> Result<Self, ObjError> {
        if backends.len() < 3 || backends.len().is_multiple_of(2) {
            return Err(ObjError::Unsupported(format!(
                "quorum needs an odd number >= 3 of backends, got {}",
                backends.len()
            )));
        }
        Ok(Self {
            backends: backends
                .into_iter()
                .map(|store| {
                    Arc::new(Backend {
                        store,
                        cache: Mutex::new(HashMap::new()),
                        gate: Mutex::new(None),
                    })
                })
                .collect(),
            cfg,
            proposer: random_u64() | 1,
            counter: AtomicU64::new(0),
            rng: AtomicU64::new(random_u64() | 1),
            turns: Turns::default(),
            mutation: QuorumMutation::None,
            crash_after_accept: AtomicU32::new(0),
            blobs_in_flight: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    #[doc(hidden)]
    pub fn with_mutation(mut self, m: QuorumMutation) -> Self {
        self.mutation = m;
        self
    }

    /// Test hook: the next `n` successful writes report an error after the
    /// majority accepted (decided but unacknowledged).
    pub fn crash_after_accept(&self, n: u32) {
        self.crash_after_accept.store(n, Ordering::SeqCst);
    }

    /// Test hook: steps on backend `idx` that start from now on hold their
    /// client-cache update until the returned gate is released (see
    /// [`CacheGate`]). Steps started after the next call (or after
    /// [`QuorumStore::clear_cache_gate`]) are not held.
    #[doc(hidden)]
    pub fn hold_cache_updates(&self, idx: usize) -> Arc<CacheGate> {
        let g = Arc::new(CacheGate {
            state: Mutex::new((false, 0, 0)),
            cv: std::sync::Condvar::new(),
        });
        *self.backends[idx].gate.lock().unwrap() = Some(g.clone());
        g
    }

    #[doc(hidden)]
    pub fn clear_cache_gate(&self, idx: usize) {
        *self.backends[idx].gate.lock().unwrap() = None;
    }

    fn take_crash_token(&self) -> bool {
        let mut n = self.crash_after_accept.load(Ordering::SeqCst);
        while n > 0 {
            match self.crash_after_accept.compare_exchange(
                n,
                n - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(cur) => n = cur,
            }
        }
        false
    }

    pub fn len(&self) -> usize {
        self.backends.len()
    }

    pub fn is_empty(&self) -> bool {
        self.backends.is_empty()
    }

    pub fn majority(&self) -> usize {
        match self.mutation {
            QuorumMutation::QuorumOfOne => 1,
            _ => self.backends.len() / 2 + 1,
        }
    }

    fn next_ballot(&self) -> Ballot {
        (
            self.counter.fetch_add(1, Ordering::SeqCst) + 1,
            self.proposer,
        )
    }

    fn observe(&self, b: Ballot) {
        self.counter.fetch_max(b.0, Ordering::SeqCst);
    }

    /// Random pause before round `attempt + 1`, after a round that took
    /// `round`. The window grows with the attempt and is measured in rounds,
    /// not fixed time: on a slow backend (a disk that fsyncs under its lock)
    /// one round can take 100 ms or more, and proposers that came back
    /// sooner than a round lasts kept pre-empting each other until none
    /// decided before `op_timeout` (seen on the Intel Mac runner: 8 racers,
    /// 0 winners). Jitter keeps them out of lockstep. The longest window is
    /// a quarter of `op_timeout`: a flat 1 s was less than a few of the
    /// slowest rounds, and some races still ended without a decision.
    fn backoff(&self, attempt: u32, round: Duration) {
        // splitmix64 over an atomic Weyl sequence: every call, from any
        // thread, draws a different value (racers stay out of lockstep).
        let mut x = self
            .rng
            .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
            .wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^= x >> 31;
        let unit = round.max(Duration::from_micros(200));
        let window = unit
            .saturating_mul(1u32 << attempt.min(5))
            .min(Duration::from_secs(1).max(self.cfg.op_timeout / 4));
        let us = window.as_micros().max(1) as u64;
        std::thread::sleep(Duration::from_micros(x % us));
    }

    /// Run `f` on every backend in parallel; return as soon as `need`
    /// successes arrived or `need` became impossible. Stragglers finish in
    /// the background (their effects are valid protocol steps).
    fn fanout<T: Send + 'static>(
        &self,
        need: usize,
        f: impl Fn(&Backend) -> PhaseOut<T> + Send + Sync + 'static,
    ) -> Round<T> {
        let f = Arc::new(f);
        let (tx, rx) = mpsc::channel();
        for (i, b) in self.backends.iter().enumerate() {
            let (f, b, tx) = (f.clone(), b.clone(), tx.clone());
            std::thread::spawn(move || {
                let _ = tx.send((i, f(&b)));
            });
        }
        drop(tx);
        let n = self.backends.len();
        let mut r = Round {
            oks: Vec::new(),
            rejected: Vec::new(),
            contended: 0,
            errs: Vec::new(),
        };
        let mut done = 0;
        while let Ok((i, out)) = rx.recv() {
            done += 1;
            match out {
                PhaseOut::Ok(t) => r.oks.push((i, t)),
                PhaseOut::Rejected(b) => r.rejected.push(b),
                PhaseOut::Contended => r.contended += 1,
                PhaseOut::Failed(e) => r.errs.push(e),
            }
            if r.oks.len() >= need || r.oks.len() + (n - done) < need {
                break;
            }
        }
        r
    }

    fn unavailable(&self, errs: &[ObjError], what: &str) -> ObjError {
        let first = errs.first().map(|e| e.to_string()).unwrap_or_default();
        ObjError::Io(format!(
            "quorum: {what}: fewer than {} of {} backends answered ({} failed; first: {first})",
            self.majority(),
            self.backends.len(),
            errs.len()
        ))
    }

    /// One consensus decision on `key`. Returns the decided state after the
    /// change, or the condition failure.
    fn decide(&self, key: &str, change: Change) -> Result<Option<QVal>, ObjError> {
        let op = random_op();
        let deadline = Instant::now() + self.cfg.op_timeout;
        let Some(_turn) = self.turns.wait(key, deadline) else {
            return Err(ObjError::Io(format!(
                "quorum: no decision on {key} within {:?} (others were being decided)",
                self.cfg.op_timeout
            )));
        };
        let need = self.majority();
        let retries = self.cfg.acceptor_retries;
        let mut maybe_applied = false;
        let mut attempt = 0u32;
        loop {
            if Instant::now() > deadline {
                return Err(ObjError::Io(format!(
                    "quorum: no decision on {key} within {:?}{}",
                    self.cfg.op_timeout,
                    if maybe_applied {
                        " (outcome unknown)"
                    } else {
                        ""
                    }
                )));
            }
            attempt += 1;
            let round_start = Instant::now();
            let b = self.next_ballot();

            // ---- phase 1: prepare
            let k = key.to_string();
            let round = self.fanout(need, move |be| {
                match be.step(&k, retries, &|a: &Acceptor| {
                    if b > a.promised {
                        Ok(Acceptor {
                            promised: b,
                            ..a.clone()
                        })
                    } else {
                        Err(a.promised)
                    }
                }) {
                    Ok(StepOut::Done(prev)) => PhaseOut::Ok((prev.accepted, prev.value)),
                    Ok(StepOut::Rejected(h)) => PhaseOut::Rejected(h),
                    Ok(StepOut::Contended) => PhaseOut::Contended,
                    Err(e) => PhaseOut::Failed(e),
                }
            });
            if round.oks.len() < need {
                if !round.retryable() {
                    return Err(self.unavailable(&round.errs, "prepare"));
                }
                for h in round.rejected {
                    self.observe(h);
                }
                self.backoff(attempt, round_start.elapsed());
                continue;
            }
            let promises = round.oks;
            let (cur_ballot, cur) = if self.mutation == QuorumMutation::IgnoreAccepted {
                ((0, 0), None)
            } else {
                promises
                    .iter()
                    .max_by_key(|(_, (ab, _))| *ab)
                    .map(|(_, (ab, v))| (*ab, v.clone()))
                    .unwrap()
            };
            let settled = promises.iter().all(|(_, (ab, _))| *ab == cur_ballot);

            // Our own write already decided (a previous round's accept won).
            let own = cur.as_ref().map(|v| v.op == op).unwrap_or(false);
            let mut fail: Option<ObjError> = None;
            let new: Option<QVal> = if own {
                cur.clone()
            } else {
                match &change {
                    Change::Identity => cur.clone(),
                    Change::Delete => None,
                    Change::Put(cond, bytes) => {
                        let ok = match cond {
                            PutCond::None => true,
                            PutCond::IfAbsent => cur.is_none(),
                            PutCond::IfMatch(e) => {
                                cur.as_ref().map(|v| &v.op == e).unwrap_or(false)
                            }
                        };
                        if ok {
                            Some(QVal {
                                op: op.clone(),
                                bytes: bytes.clone(),
                            })
                        } else {
                            fail = Some(if maybe_applied {
                                ObjError::Io(format!(
                                    "quorum: write to {key} outcome unknown (partially accepted, then superseded)"
                                ))
                            } else {
                                ObjError::PreconditionFailed
                            });
                            cur.clone()
                        }
                    }
                }
            };
            let unchanged = new == cur;
            if unchanged && settled && cur_ballot != (0, 0) {
                // Already decided by a majority at that ballot: nothing to write.
                return match fail {
                    Some(e) => Err(e),
                    None => Ok(cur),
                };
            }
            if unchanged && settled && cur.is_none() {
                // Absent on a majority and never accepted: absent is decided.
                return match fail {
                    Some(e) => Err(e),
                    None => Ok(None),
                };
            }

            // ---- phase 2: accept
            let (k, nv) = (key.to_string(), new.clone());
            let round = self.fanout(need, move |be| {
                let nv = nv.clone();
                match be.step(&k, retries, &move |a: &Acceptor| {
                    if b >= a.promised {
                        Ok(Acceptor {
                            promised: b,
                            accepted: b,
                            value: nv.clone(),
                        })
                    } else {
                        Err(a.promised)
                    }
                }) {
                    Ok(StepOut::Done(_)) => PhaseOut::Ok(()),
                    Ok(StepOut::Rejected(h)) => PhaseOut::Rejected(h),
                    Ok(StepOut::Contended) => PhaseOut::Contended,
                    Err(e) => PhaseOut::Failed(e),
                }
            });
            if round.oks.len() >= need {
                if let Some(e) = fail {
                    return Err(e);
                }
                if !unchanged && self.take_crash_token() {
                    return Err(ObjError::Io(
                        "quorum: injected crash after majority accept, before ack".into(),
                    ));
                }
                return Ok(new);
            }
            if !round.oks.is_empty() && !unchanged {
                maybe_applied = true;
            }
            if !round.retryable() {
                let mut e = self.unavailable(&round.errs, "accept");
                if maybe_applied {
                    if let ObjError::Io(s) = &mut e {
                        s.push_str(" (outcome unknown)");
                    }
                }
                return Err(e);
            }
            for h in round.rejected {
                self.observe(h);
            }
            self.backoff(attempt, round_start.elapsed());
        }
    }

    /// Linearizable read: one read of a majority that agrees, or a repairing
    /// round.
    ///
    /// A record that is being rewritten all the time (a node's session) can
    /// be caught with no two backends alike. A full round then would compete
    /// with the writer and hold up both, so the read is first repeated a few
    /// times, longer while newer writes keep arriving. If nobody finishes
    /// the write, a full round does, once: from then on a majority agrees.
    fn read(&self, key: &str) -> Result<Option<QVal>, ObjError> {
        if !self.cfg.fast_reads {
            return self.decide(key, Change::Identity);
        }
        let mut newest = None;
        // Reads left to see a newer write arrive, or this one settle.
        let mut patience = READ_AGAIN;
        for _ in 0..READ_AGAIN * 3 {
            let t = Instant::now();
            match self.read_once(key)? {
                Ok(v) => return Ok(v),
                Err(seen) if newest.is_some_and(|n| seen <= n) => patience -= 1,
                Err(seen) => {
                    newest = Some(seen);
                    patience = READ_AGAIN;
                }
            }
            if patience == 0 {
                break;
            }
            // A round of the writer takes about as long as a few reads.
            let once = t.elapsed().max(Duration::from_millis(1));
            std::thread::sleep(once * (1 << (READ_AGAIN - patience)));
        }
        // Nobody is finishing this: decide (and write back) here.
        self.decide(key, Change::Identity)
    }

    /// One read of all backends: the value a majority agrees on, or the
    /// highest ballot seen where they disagree.
    fn read_once(&self, key: &str) -> Result<Result<Option<QVal>, Ballot>, ObjError> {
        let need = self.majority();
        let (tx, rx) = mpsc::channel();
        for (i, b) in self.backends.iter().enumerate() {
            let (b, tx, k) = (b.clone(), tx.clone(), key.to_string());
            std::thread::spawn(move || {
                let _ = tx.send((i, b.read(&k)));
            });
        }
        drop(tx);
        let n = self.backends.len();
        let mut groups: HashMap<Ballot, (usize, Option<QVal>)> = HashMap::new();
        let (mut done, mut answered) = (0, 0);
        while let Ok((_, r)) = rx.recv() {
            done += 1;
            if let Ok((a, _)) = r {
                answered += 1;
                let g = groups.entry(a.accepted).or_insert((0, a.value));
                g.0 += 1;
                // Decided, whatever the others say: had a newer write been
                // decided before this read began, one of these backends
                // would have shown it.
                if self.mutation != QuorumMutation::IgnoreAccepted {
                    if let Some((_, v)) = groups.values().find(|(c, _)| *c >= need) {
                        return Ok(Ok(v.clone()));
                    }
                }
            }
            if answered + (n - done) < need {
                break;
            }
        }
        if answered < need && groups.len() <= 1 {
            return Err(ObjError::Io(format!(
                "quorum: read {key}: fewer than {need} of {n} backends answered"
            )));
        }
        Ok(Err(groups.into_keys().max().unwrap_or_default()))
    }

    /// Record keys (deleted ones included) and blobs under `prefix`.
    fn union(&self, prefix: &str) -> Result<(Vec<String>, BTreeSet<String>), ObjError> {
        // Union of keys from a majority of backends (any decided key was
        // accepted by a majority, so it appears).
        let need = self.majority();
        let p = prefix.to_string();
        let Round { oks, errs, .. } = self.fanout(need, move |be| match be.store.list(&p) {
            Ok(v) => PhaseOut::Ok(v),
            Err(e) => PhaseOut::Failed(e),
        });
        if oks.len() < need {
            return Err(self.unavailable(&errs, "list"));
        }
        let mut keys: BTreeSet<String> = BTreeSet::new();
        let mut blobs: BTreeSet<String> = BTreeSet::new();
        for k in oks.into_iter().flat_map(|(_, v)| v) {
            match k.strip_prefix(BLOB_PREFIX) {
                Some(b) => {
                    blobs.insert(b.to_string());
                }
                None => {
                    keys.insert(k);
                }
            }
        }
        // Blobs (see put_blob) are listed by presence: written to a
        // majority, deleted from every reachable backend. The listing asks
        // every backend, not the first majority to answer: that majority
        // can be a stale-read backend (its listing frozen) plus one whose
        // put of a new blob is still in flight, and miss a blob that a
        // majority already holds.
        let p = blob_key_prefix(prefix);
        let results: Vec<Result<Vec<String>, ObjError>> = std::thread::scope(|sc| {
            let hs: Vec<_> = self
                .backends
                .iter()
                .map(|b| {
                    let p = &p;
                    sc.spawn(move || b.store.list(p))
                })
                .collect();
            hs.into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err(ObjError::Io("blob list panicked".into())))
                })
                .collect()
        });
        let (oks, errs): (Vec<_>, Vec<_>) = results.into_iter().partition(|r| r.is_ok());
        if oks.len() < need {
            let errs: Vec<ObjError> = errs.into_iter().filter_map(|r| r.err()).collect();
            return Err(self.unavailable(&errs, "list"));
        }
        for k in oks.into_iter().flat_map(|r| r.unwrap_or_default()) {
            if let Some(b) = k.strip_prefix(BLOB_PREFIX) {
                blobs.insert(b.to_string());
            }
        }
        let keys = keys
            .into_iter()
            .filter(|k| validate_key(k).is_ok())
            .collect();
        Ok((keys, blobs))
    }

    /// Number of backends currently answering a trivial list (diagnostics).
    pub fn reachable(&self) -> usize {
        self.backends
            .iter()
            .filter(|b| b.store.list("~probe/").is_ok())
            .count()
    }
}

/// Backend namespace for blobs (see [`ObjectStore::put_blob`]).
const BLOB_PREFIX: &str = "qblob/";

fn blob_key(key: &str) -> String {
    format!("{BLOB_PREFIX}{key}")
}

fn blob_key_prefix(prefix: &str) -> String {
    format!("{BLOB_PREFIX}{prefix}")
}

/// Most reads one listing runs at once.
const LIST_READERS: usize = 16;
/// Reads that find no majority and nothing newer before a full round.
const READ_AGAIN: u32 = 3;

impl ObjectStore for QuorumStore {
    fn put(&self, key: &str, bytes: &[u8], cond: PutCond) -> Result<String, ObjError> {
        validate_key(key)?;
        match self.decide(key, Change::Put(cond, bytes.to_vec()))? {
            Some(v) => Ok(v.op),
            None => Err(ObjError::Io("quorum: put decided absent".into())),
        }
    }

    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjError> {
        validate_key(key)?;
        Ok(self.read(key)?.map(|v| (v.bytes, v.op)))
    }

    fn delete(&self, key: &str) -> Result<(), ObjError> {
        validate_key(key)?;
        self.decide(key, Change::Delete).map(|_| ())
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, ObjError> {
        let (keys, blobs) = self.union(prefix)?;
        // Drop tombstones by a linearizable read of each key.
        let present = crate::parallel(&keys, LIST_READERS, |k| self.read(k));
        let mut out = Vec::new();
        for (k, p) in keys.into_iter().zip(present) {
            if p?.is_some() {
                out.push(k);
            }
        }
        out.extend(blobs);
        out.sort();
        out.dedup();
        Ok(out)
    }

    fn list_candidates(&self, prefix: &str) -> Result<(Vec<String>, bool), ObjError> {
        let (mut keys, blobs) = self.union(prefix)?;
        keys.extend(blobs);
        keys.sort();
        keys.dedup();
        Ok((keys, false))
    }

    /// Blobs skip consensus: a write-once key needs no ordering, only
    /// presence on a majority before the pointer to it is decided. Any later
    /// reader that saw the pointer reaches at least one replica holding it.
    /// Stored raw (not as an acceptor record) under `qblob/<key>` on each
    /// backend, so blob and consensus keys never mix.
    ///
    /// The put returns at a majority; the other backends' puts finish in
    /// the background. A [`ObjectStore::delete_blob`] of the key that comes
    /// meanwhile must not be undone by one of them landing late (the blob
    /// would be back on that backend and listed for good), so each one
    /// checks, after its put, whether the key was deleted since, and if so
    /// deletes it again on its backend.
    fn put_blob(&self, key: &str, bytes: &[u8]) -> Result<(), ObjError> {
        validate_key(key)?;
        let need = self.majority();
        let (k, b) = (blob_key(key), Arc::new(bytes.to_vec()));
        {
            let mut f = self.blobs_in_flight.lock().unwrap();
            let e = f.entry(k.clone()).or_default();
            e.pending += self.backends.len();
            e.deleted = false;
        }
        let flights = self.blobs_in_flight.clone();
        let Round { oks, errs, .. } = self.fanout(need, move |be| {
            let r = be.store.put(&k, &b, PutCond::None);
            let deleted = {
                let mut f = flights.lock().unwrap();
                let e = f.get_mut(&k).expect("blob put in flight");
                e.pending -= 1;
                let d = e.deleted;
                if e.pending == 0 {
                    f.remove(&k);
                }
                d
            };
            if deleted && r.is_ok() {
                let _ = be.store.delete(&k);
            }
            match r {
                Ok(_) => PhaseOut::Ok(()),
                Err(e) => PhaseOut::Failed(e),
            }
        });
        if oks.len() >= need {
            Ok(())
        } else {
            Err(self.unavailable(&errs, "blob put"))
        }
    }
    fn get_blob(&self, key: &str) -> Result<Option<Vec<u8>>, ObjError> {
        validate_key(key)?;
        let (tx, rx) = mpsc::channel();
        for b in &self.backends {
            let (b, tx, k) = (b.clone(), tx.clone(), blob_key(key));
            std::thread::spawn(move || {
                let _ = tx.send(b.store.get(&k));
            });
        }
        drop(tx);
        let (mut absent, mut errs) = (0usize, Vec::new());
        while let Ok(r) = rx.recv() {
            match r {
                Ok(Some((bytes, _))) => return Ok(Some(bytes)),
                Ok(None) => absent += 1,
                Err(e) => errs.push(e),
            }
        }
        if absent >= self.majority() {
            Ok(None)
        } else {
            Err(self.unavailable(&errs, "blob get"))
        }
    }
    /// Deletes on every reachable backend (not just a majority), so a
    /// listing right after shows no stragglers when all backends are up.
    /// Puts of the key still finishing in the background delete it again
    /// when they land (see [`ObjectStore::put_blob`]).
    fn delete_blob(&self, key: &str) -> Result<(), ObjError> {
        validate_key(key)?;
        let k = blob_key(key);
        if let Some(e) = self.blobs_in_flight.lock().unwrap().get_mut(&k) {
            e.deleted = true;
        }
        let results: Vec<Result<(), ObjError>> = std::thread::scope(|sc| {
            let hs: Vec<_> = self
                .backends
                .iter()
                .map(|b| {
                    let k = &k;
                    sc.spawn(move || b.store.delete(k))
                })
                .collect();
            hs.into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err(ObjError::Io("blob delete panicked".into())))
                })
                .collect()
        });
        let errs: Vec<ObjError> = results.into_iter().filter_map(|r| r.err()).collect();
        if self.backends.len() - errs.len() >= self.majority() {
            Ok(())
        } else {
            Err(self.unavailable(&errs, "blob delete"))
        }
    }

    fn kind(&self) -> &'static str {
        "quorum"
    }

    fn durability_boundary(&self) -> &'static str {
        "put returns after a majority of backends durably accepted it (each backend's own boundary); survives loss of any minority of backends"
    }
}

// ---------------------------------------------------------------- faults

/// Fault-injection wrapper for tests and fault drills.
///
/// Modes: `Up`, `Down` (every call fails), `StaleReads` (GET serves a
/// snapshot frozen when the mode was set; writes are still checked against
/// the real state), plus a seeded random fault rate where a call either
/// fails before reaching the backend or is applied and its reply lost.
pub struct FaultyBucket {
    inner: Arc<dyn ObjectStore>,
    mode: AtomicU8,
    snapshot: Mutex<HashMap<String, (Vec<u8>, String)>>,
    /// Probability (per mille) of a fault per call.
    fault_permille: AtomicU32,
    rng: AtomicU64,
    /// Extra latency per call (µs).
    delay_us: AtomicU64,
}

/// [`FaultyBucket`] mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultMode {
    Up = 0,
    Down = 1,
    StaleReads = 2,
}

impl FaultyBucket {
    pub fn new(inner: Arc<dyn ObjectStore>, seed: u64) -> Self {
        Self {
            inner,
            mode: AtomicU8::new(0),
            snapshot: Mutex::new(HashMap::new()),
            fault_permille: AtomicU32::new(0),
            rng: AtomicU64::new(seed | 1),
            delay_us: AtomicU64::new(0),
        }
    }

    pub fn set_mode(&self, m: FaultMode) {
        if m == FaultMode::StaleReads {
            let mut snap = HashMap::new();
            if let Ok(keys) = self.inner.list("") {
                for k in keys {
                    if let Ok(Some(v)) = self.inner.get(&k) {
                        snap.insert(k, v);
                    }
                }
            }
            *self.snapshot.lock().unwrap() = snap;
        }
        self.mode.store(m as u8, Ordering::SeqCst);
    }

    pub fn mode(&self) -> FaultMode {
        match self.mode.load(Ordering::SeqCst) {
            1 => FaultMode::Down,
            2 => FaultMode::StaleReads,
            _ => FaultMode::Up,
        }
    }

    pub fn set_fault_permille(&self, p: u32) {
        self.fault_permille.store(p.min(1000), Ordering::SeqCst);
    }

    pub fn set_delay(&self, d: Duration) {
        self.delay_us.store(d.as_micros() as u64, Ordering::SeqCst);
    }

    fn roll(&self) -> u64 {
        let mut x = self.rng.load(Ordering::Relaxed);
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng.store(x, Ordering::Relaxed);
        x
    }

    /// `Some(before)` when a fault fires: `before=true` fails without
    /// applying, `false` applies then loses the reply.
    fn fault(&self) -> Result<Option<bool>, ObjError> {
        let d = self.delay_us.load(Ordering::Relaxed);
        if d > 0 {
            std::thread::sleep(Duration::from_micros(d));
        }
        if self.mode() == FaultMode::Down {
            return Err(ObjError::Io("faulty: backend down".into()));
        }
        let p = self.fault_permille.load(Ordering::Relaxed) as u64;
        if p == 0 {
            return Ok(None);
        }
        let x = self.roll();
        if x % 1000 < p {
            Ok(Some(x & (1 << 20) == 0))
        } else {
            Ok(None)
        }
    }
}

impl ObjectStore for FaultyBucket {
    fn put(&self, key: &str, bytes: &[u8], cond: PutCond) -> Result<String, ObjError> {
        match self.fault()? {
            Some(true) => Err(ObjError::Io("faulty: dropped request".into())),
            Some(false) => {
                let _ = self.inner.put(key, bytes, cond);
                Err(ObjError::Io("faulty: lost reply".into()))
            }
            None => self.inner.put(key, bytes, cond),
        }
    }
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjError> {
        if self.fault()?.is_some() {
            return Err(ObjError::Io("faulty: dropped read".into()));
        }
        if self.mode() == FaultMode::StaleReads {
            return Ok(self.snapshot.lock().unwrap().get(key).cloned());
        }
        self.inner.get(key)
    }
    fn delete(&self, key: &str) -> Result<(), ObjError> {
        match self.fault()? {
            Some(true) => Err(ObjError::Io("faulty: dropped request".into())),
            Some(false) => {
                let _ = self.inner.delete(key);
                Err(ObjError::Io("faulty: lost reply".into()))
            }
            None => self.inner.delete(key),
        }
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, ObjError> {
        if self.fault()?.is_some() {
            return Err(ObjError::Io("faulty: dropped list".into()));
        }
        if self.mode() == FaultMode::StaleReads {
            let mut v: Vec<String> = self
                .snapshot
                .lock()
                .unwrap()
                .keys()
                .filter(|k| k.starts_with(prefix))
                .cloned()
                .collect();
            v.sort();
            return Ok(v);
        }
        self.inner.list(prefix)
    }
    fn kind(&self) -> &'static str {
        self.inner.kind()
    }
    fn durability_boundary(&self) -> &'static str {
        self.inner.durability_boundary()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::objstore::MemBucket;

    #[test]
    fn acceptor_roundtrip() {
        let a = Acceptor {
            promised: (3, 7),
            accepted: (2, 9),
            value: Some(QVal {
                op: "qabc".into(),
                bytes: vec![0, 1, 2, 255],
            }),
        };
        assert_eq!(Acceptor::decode(&a.encode()).unwrap(), a);
        let e = Acceptor::default();
        assert_eq!(Acceptor::decode(&e.encode()).unwrap(), e);
        assert!(Acceptor::decode(b"junk").is_err());
    }

    #[test]
    fn even_or_small_sets_refused() {
        let m = || Arc::new(MemBucket::new()) as Arc<dyn ObjectStore>;
        assert!(QuorumStore::new(vec![m(), m()]).is_err());
        assert!(QuorumStore::new(vec![m(), m(), m(), m()]).is_err());
        assert!(QuorumStore::new(vec![m(), m(), m()]).is_ok());
    }

    #[test]
    fn blobs_need_a_majority_and_list_beside_consensus_keys() {
        let mems: Vec<Arc<MemBucket>> = (0..3).map(|_| Arc::new(MemBucket::new())).collect();
        let down = Arc::new(FaultyBucket::new(mems[2].clone(), 1));
        down.set_mode(FaultMode::Down);
        let backends: Vec<Arc<dyn ObjectStore>> = vec![
            mems[0].clone(),
            mems[1].clone(),
            down.clone() as Arc<dyn ObjectStore>,
        ];
        let q = QuorumStore::new(backends).unwrap();
        q.put("c/x/meta", b"m", PutCond::None).unwrap();
        q.put_blob("c/x/d-1", b"data").unwrap();
        // Stored raw under the blob namespace, not as an acceptor record.
        assert_eq!(
            mems[0].get("qblob/c/x/d-1").unwrap().unwrap().0,
            b"data".to_vec()
        );
        assert_eq!(q.get_blob("c/x/d-1").unwrap(), Some(b"data".to_vec()));
        assert_eq!(q.get_blob("c/x/d-2").unwrap(), None);
        assert_eq!(
            q.list("c/x/").unwrap(),
            vec!["c/x/d-1".to_string(), "c/x/meta".to_string()]
        );
        // One live replica is enough to read it back.
        mems[0].delete("qblob/c/x/d-1").unwrap();
        assert_eq!(q.get_blob("c/x/d-1").unwrap(), Some(b"data".to_vec()));
        q.delete_blob("c/x/d-1").unwrap();
        assert_eq!(q.get_blob("c/x/d-1").unwrap(), None);
        assert_eq!(q.list("c/x/").unwrap(), vec!["c/x/meta".to_string()]);
        // Two of three down: a blob write cannot reach a majority.
        let d2 = Arc::new(FaultyBucket::new(mems[1].clone(), 2));
        d2.set_mode(FaultMode::Down);
        let q2 = QuorumStore::new(vec![
            mems[0].clone() as Arc<dyn ObjectStore>,
            d2 as Arc<dyn ObjectStore>,
            down as Arc<dyn ObjectStore>,
        ])
        .unwrap();
        assert!(q2.put_blob("c/y/d-1", b"z").is_err());
    }
}
