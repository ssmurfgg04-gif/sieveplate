//! Host-wide group committer for durable turns.
//!
//! Every vat used to run its own commit inline: flush the content store,
//! append its `turn.ok` records, flush its log shard — blocking a tokio
//! worker for the whole round and covering only that vat's batch. With
//! many senders spread over several vats each vat's batch shrank to one
//! or two turns, every vat paid a full fsync round for them, and the
//! blocked workers starved the vats waiting to run (16 senders on 2-8 vats
//! was slower than on 1).
//!
//! Now a vat hands its staged batch to ONE committer thread per content
//! store and awaits the reply without holding a worker. The one exception
//! is a single busy vat: while recent rounds held only that vat, it
//! commits inline as before (no thread hand-off per commit, which cost a
//! lone vat 6-13% on 4-core runners), as long as no round is running and
//! nothing is queued. Inline commits block the vat while they sync, so
//! with two or more busy vats they would stop each vat staging its next
//! batch; then every batch goes to the thread. The thread takes
//! every batch queued since its last round and commits them together: one
//! store flush (it covers every object staged before any of the batches
//! was queued), every batch's `turn.ok` appends, one log flush over the
//! union of the vats' shards ([`EventLog::flush_many`]). Batches that
//! arrive while a round runs form the next round, so the round size
//! follows the load across all vats, as it does for one busy vat.
//!
//! Failure isolation matches the per-vat commit: a store flush error fails
//! every batch of the round (none was acknowledged), an append error fails
//! only its own batch, a log flush error fails the batches whose shards it
//! covered. A failed batch is rolled back by its vat as before.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use sieveplate_store::{ContentStore, EventLog};
use tokio::sync::oneshot;

use crate::error::CellError;

struct CommitReq {
    log: Arc<EventLog>,
    turn_ok: Vec<Vec<(String, String)>>,
    reply: oneshot::Sender<Result<(), CellError>>,
}

/// One committer thread per content store, shared by every vat of it.
pub(crate) struct Committer {
    tx: Mutex<mpsc::Sender<CommitReq>>,
    shared: Arc<Shared>,
}

/// State the committer thread shares with vats that commit inline.
struct Shared {
    store: Arc<ContentStore>,
    /// Held for the whole of a round, by the thread or an inline commit.
    round: Mutex<()>,
    /// Batches sent to the thread and not yet taken by it.
    queued: AtomicUsize,
    /// The vat allowed to commit inline ([`vat_key`]), or 0 for none: set
    /// by the thread after two rounds in a row held only that vat, cleared
    /// when a round holds another vat or several.
    solo: AtomicUsize,
}

fn registry() -> &'static Mutex<HashMap<usize, Weak<Committer>>> {
    static R: OnceLock<Mutex<HashMap<usize, Weak<Committer>>>> = OnceLock::new();
    R.get_or_init(|| Mutex::new(HashMap::new()))
}

impl Committer {
    /// The committer for `store`, started on first use. It holds the store
    /// alive, so its address cannot be reused while the entry is live; the
    /// thread exits when the last vat drops its handle.
    pub(crate) fn for_store(store: &Arc<ContentStore>) -> Arc<Committer> {
        let key = Arc::as_ptr(store) as usize;
        let mut reg = registry().lock().unwrap_or_else(|p| p.into_inner());
        reg.retain(|_, w| w.strong_count() > 0);
        if let Some(c) = reg.get(&key).and_then(Weak::upgrade) {
            return c;
        }
        let (tx, rx) = mpsc::channel();
        let shared = Arc::new(Shared {
            store: Arc::clone(store),
            round: Mutex::new(()),
            queued: AtomicUsize::new(0),
            solo: AtomicUsize::new(0),
        });
        let sh = Arc::clone(&shared);
        std::thread::Builder::new()
            .name("sieve-commit".into())
            .spawn(move || run(sh, rx))
            .expect("spawn group committer thread");
        let c = Arc::new(Committer {
            tx: Mutex::new(tx),
            shared,
        });
        reg.insert(key, Arc::downgrade(&c));
        c
    }

    /// Commit one vat's staged batch: returns once its objects are durable
    /// and its `turn.ok` records are fdatasynced (or the round failed).
    ///
    /// A vat that has been the only committer lately commits its batch
    /// itself, inline, when no round is running and nothing is queued, as
    /// it did before the committer existed. Every other batch goes to the
    /// thread and is committed with the others queued with it.
    pub(crate) async fn commit(
        &self,
        log: Arc<EventLog>,
        turn_ok: Vec<Vec<(String, String)>>,
    ) -> Result<(), CellError> {
        let (reply, rx) = oneshot::channel();
        let req = CommitReq {
            log,
            turn_ok,
            reply,
        };
        let sh = &self.shared;
        // Scoped so no guard is held across the await below.
        let req = {
            let me = vat_key(&req);
            let inline = if sh.solo.load(Ordering::Acquire) == me
                && sh.queued.load(Ordering::Acquire) == 0
            {
                sh.round.try_lock().ok()
            } else {
                None
            };
            match inline {
                Some(_round) => {
                    commit_round(&sh.store, vec![req]);
                    None
                }
                None => Some(req),
            }
        };
        if let Some(req) = req {
            sh.queued.fetch_add(1, Ordering::AcqRel);
            let sent = self.tx.lock().unwrap_or_else(|p| p.into_inner()).send(req);
            if sent.is_err() {
                sh.queued.fetch_sub(1, Ordering::AcqRel);
                return Err(CellError::Store("group committer stopped".into()));
            }
        }
        rx.await
            .map_err(|_| CellError::Store("group committer stopped".into()))?
    }
}

/// Bounds on how long a round waits for the batches it expects: half of
/// the previous round's commit time, clamped to this range.
const GATHER_MIN: Duration = Duration::from_micros(100);
const GATHER_MAX: Duration = Duration::from_millis(2);
/// Rounds remembered when estimating how many batches a round should get.
const GATHER_HISTORY: usize = 8;
/// Longest pause of the vat-pairing guess after it waited in vain, in rounds.
const PAIRING_BACKOFF_MAX: u32 = 64;

/// `SIEVE_COMMIT_GATHER_US` pins the wait (0 turns gathering off).
fn gather_override() -> Option<Duration> {
    std::env::var("SIEVE_COMMIT_GATHER_US")
        .ok()
        .and_then(|v| v.parse().ok())
        .map(Duration::from_micros)
}

/// Collect a round's batches: everything already queued, then (until
/// `want` batches or the deadline) whatever arrives.
fn gather(
    rx: &mpsc::Receiver<CommitReq>,
    queued: &AtomicUsize,
    first: CommitReq,
    want: usize,
    max: Duration,
) -> Vec<CommitReq> {
    let mut reqs = vec![first];
    while let Ok(r) = rx.try_recv() {
        queued.fetch_sub(1, Ordering::AcqRel);
        reqs.push(r);
    }
    let deadline = Instant::now() + max;
    while reqs.len() < want {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        match rx.recv_timeout(deadline - now) {
            Ok(r) => {
                queued.fetch_sub(1, Ordering::AcqRel);
                reqs.push(r);
                while let Ok(r) = rx.try_recv() {
                    queued.fetch_sub(1, Ordering::AcqRel);
                    reqs.push(r);
                }
            }
            Err(_) => break,
        }
    }
    reqs
}

/// How many batches the next round should wait for, and how long.
///
/// A round finishing releases its vats at once; each runs its next turns
/// and queues a batch, but the first batch would start the next round
/// alone and the rest would wait a whole round for the one after. Two
/// signals say more batches are coming:
///
/// * recent rounds carried several batches (`history`), and
/// * the round that just finished held other vats than the batch that
///   opens this one. Two busy vats otherwise settle into strict
///   alternation, A's round then B's round, each with half the turns, and
///   the history never shows more than one batch per round. A guess that
///   waits in vain (one caller hopping between vats, nothing else queued)
///   pauses this signal for exponentially more rounds, so a lone caller
///   pays the wait rarely.
///
/// The wait is bounded by half of the last round's commit time: a batch
/// that misses the round waits a whole round for the next one.
struct GatherPolicy {
    history: [usize; GATHER_HISTORY],
    round: usize,
    prev_vats: Vec<usize>,
    pairing_off: u32,
    backoff: u32,
    last_commit: Duration,
    fixed: Option<Duration>,
}

impl GatherPolicy {
    fn new(fixed: Option<Duration>) -> Self {
        Self {
            history: [1; GATHER_HISTORY],
            round: 0,
            prev_vats: Vec::new(),
            pairing_off: 0,
            backoff: 0,
            last_commit: GATHER_MIN * 2,
            fixed,
        }
    }

    /// (want, max wait, whether `want` came from the pairing guess).
    fn plan(&mut self, first_vat: usize) -> (usize, Duration, bool) {
        let max = self
            .fixed
            .unwrap_or_else(|| (self.last_commit / 2).clamp(GATHER_MIN, GATHER_MAX));
        let hist = self.history.iter().copied().max().unwrap_or(1);
        let mut want = hist;
        let mut paired = false;
        if self.pairing_off > 0 {
            self.pairing_off -= 1;
        } else {
            let mut vats = self.prev_vats.clone();
            if !vats.contains(&first_vat) {
                vats.push(first_vat);
            }
            if vats.len() > want {
                want = vats.len();
                paired = true;
            }
        }
        (want, max, paired)
    }

    fn done(&mut self, vats: Vec<usize>, want: usize, paired: bool, commit: Duration) {
        let got = vats.len();
        self.history[self.round % GATHER_HISTORY] = got;
        self.round += 1;
        if paired {
            if got < want {
                self.backoff = (self.backoff.max(1) * 2).min(PAIRING_BACKOFF_MAX);
                self.pairing_off = self.backoff;
            } else {
                self.backoff = 0;
            }
        }
        self.prev_vats = vats;
        self.last_commit = commit;
    }
}

fn run(sh: Arc<Shared>, rx: mpsc::Receiver<CommitReq>) {
    let mut policy = GatherPolicy::new(gather_override());
    while let Ok(first) = rx.recv() {
        sh.queued.fetch_sub(1, Ordering::AcqRel);
        let (want, max, paired) = policy.plan(vat_key(&first));
        let reqs = gather(&rx, &sh.queued, first, want, max);
        let mut vats: Vec<usize> = Vec::with_capacity(reqs.len());
        for r in &reqs {
            let k = vat_key(r);
            if !vats.contains(&k) {
                vats.push(k);
            }
        }
        let round = sh.round.lock().unwrap_or_else(|p| p.into_inner());
        let t0 = Instant::now();
        commit_round(&sh.store, reqs);
        let took = t0.elapsed();
        drop(round);
        sh.solo
            .store(solo_vat(&vats, &policy.prev_vats), Ordering::Release);
        policy.done(vats, want, paired, took);
    }
}

/// The vat that may commit inline after a round of `vats` that followed a
/// round of `prev`: the lone vat of two single-vat rounds in a row, else
/// none (0).
fn solo_vat(vats: &[usize], prev: &[usize]) -> usize {
    match (vats, prev) {
        ([v], [p]) if v == p => *v,
        _ => 0,
    }
}

/// Identity of the vat that queued `r` (each vat has its own log handle).
fn vat_key(r: &CommitReq) -> usize {
    Arc::as_ptr(&r.log) as usize
}

fn commit_round(store: &ContentStore, reqs: Vec<CommitReq>) {
    // Every request was queued after its vat staged its objects, so
    // this flush (which begins now) covers all of them.
    if let Err(e) = store.flush() {
        let msg = e.to_string();
        for r in reqs {
            let _ = r.reply.send(Err(CellError::Store(msg.clone())));
        }
        return;
    }
    let mut appended = Vec::with_capacity(reqs.len());
    for r in reqs {
        // Crash-model injection site: state objects (snapshots, delta
        // links, outboxes) are durable, no `turn.ok` names them yet.
        // One hit fails one vat's group commit, as before.
        if let Err(m) = sieveplate_store::failpoint::check("vat.commit.before_turn_ok") {
            let _ = r.reply.send(Err(CellError::Store(m)));
            return;
        }
        let mut err = None;
        for a in &r.turn_ok {
            if let Err(e) = r.log.append("turn.ok", a.clone()) {
                err = Some(CellError::from(e));
                break;
            }
        }
        match err {
            Some(e) => {
                let _ = r.reply.send(Err(e));
            }
            None => appended.push(r),
        }
    }
    if appended.is_empty() {
        return;
    }
    let logs: Vec<&EventLog> = appended.iter().map(|r| r.log.as_ref()).collect();
    let res = EventLog::flush_many(&logs).map_err(|e| e.to_string());
    drop(logs);
    for r in appended {
        let _ = r.reply.send(match &res {
            Ok(()) => Ok(()),
            Err(m) => Err(CellError::Store(m.clone())),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn only_a_lone_busy_vat_commits_inline() {
        assert_eq!(solo_vat(&[7], &[7]), 7);
        assert_eq!(solo_vat(&[7], &[]), 0, "one round is not enough");
        assert_eq!(solo_vat(&[7], &[8]), 0, "alternating vats");
        assert_eq!(solo_vat(&[7, 8], &[7]), 0, "several vats in a round");
        assert_eq!(solo_vat(&[7], &[7, 8]), 0);
    }

    #[test]
    fn one_vat_never_waits() {
        let mut p = GatherPolicy::new(None);
        for _ in 0..20 {
            let (want, _, paired) = p.plan(1);
            assert_eq!(want, 1);
            assert!(!paired);
            p.done(vec![1], want, paired, MS);
        }
    }

    #[test]
    fn alternating_vats_are_paired_and_stay_paired() {
        let mut p = GatherPolicy::new(None);
        p.done(vec![1], 1, false, MS);
        // B opens the next round right after A's: expect A back.
        let (want, max, paired) = p.plan(2);
        assert_eq!(want, 2);
        assert!(paired);
        assert_eq!(max, MS / 2);
        p.done(vec![2, 1], want, paired, MS);
        // From now on the history alone asks for both.
        for _ in 0..20 {
            let (want, _, _) = p.plan(1);
            assert_eq!(want, 2);
            p.done(vec![1, 2], want, false, MS);
        }
    }

    #[test]
    fn a_lone_caller_hopping_between_vats_backs_off() {
        let mut p = GatherPolicy::new(None);
        let mut waits = 0;
        let mut prev = 0usize;
        for i in 0..400usize {
            let vat = i % 8 + 1;
            let (want, _, paired) = p.plan(vat);
            if want > 1 {
                waits += 1;
            }
            // Nobody else ever shows up.
            p.done(vec![vat], want, paired, MS);
            prev = vat;
        }
        assert!(prev > 0);
        // Backoff doubles up to 64 rounds: a handful of vain waits, not 400.
        assert!(waits <= 12, "waited in {waits} of 400 rounds");
    }

    #[test]
    fn wait_is_half_the_last_commit_clamped() {
        let mut p = GatherPolicy::new(None);
        p.done(vec![1], 1, false, Duration::from_micros(50));
        assert_eq!(p.plan(1).1, GATHER_MIN);
        p.done(vec![1], 1, false, Duration::from_millis(30));
        assert_eq!(p.plan(1).1, GATHER_MAX);
        let mut f = GatherPolicy::new(Some(Duration::ZERO));
        f.done(vec![1], 1, false, MS);
        assert_eq!(f.plan(2).1, Duration::ZERO);
    }
}
