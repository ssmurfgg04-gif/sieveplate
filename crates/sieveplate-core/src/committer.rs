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
//! is an uncontended committer: while recent commits never met a running
//! round or a queued batch (one busy vat, or one caller hopping between
//! vats), a vat commits inline as before, with no thread hand-off per
//! commit (the hop cost such callers 6-22% on 4-core runners). Inline
//! commits block the vat while they sync, so as soon as a batch finds a
//! round running or another batch queued, every batch goes to the thread
//! until it has seen [`QUIET_ROUNDS`] single-batch rounds again. The
//! thread takes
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

use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use sieveplate_store::{ContentStore, EventLog};
use tokio::sync::oneshot;

use crate::error::CellError;

struct CommitReq {
    log: Arc<EventLog>,
    turn_ok: Vec<Vec<(String, String)>>,
    reply: oneshot::Sender<Result<(), CellError>>,
}

impl CommitReq {
    /// Answer the vat, releasing this request's log handle FIRST. The
    /// waiting vat may finish, shut its host down and reopen the log as
    /// soon as the answer lands; a handle still held here would keep the
    /// log's flock and fail that reopen with "already open".
    fn answer(self, res: Result<(), CellError>) {
        let CommitReq {
            log,
            turn_ok,
            reply,
        } = self;
        drop(turn_ok);
        drop(log);
        let _ = reply.send(res);
    }
}

/// One committer thread per content store, shared by every vat of it.
pub(crate) struct Committer {
    tx: Mutex<mpsc::Sender<CommitReq>>,
    shared: Arc<Shared>,
}

/// Marks a vat as running a batch while it stages durable turns and awaits
/// their commit. Dropping it unmarks the vat; the final commit of a batch
/// does so before delivering replies, so a lone caller hopping to the next
/// vat never looks like a second busy vat.
pub(crate) struct ActiveGuard {
    shared: Arc<Shared>,
    key: usize,
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        let mut map = self.shared.active.lock();
        if let Some(n) = map.get_mut(&self.key) {
            *n -= 1;
            if *n == 0 {
                map.remove(&self.key);
            }
        }
    }
}

/// State the committer thread shares with vats that commit inline.
struct Shared {
    store: Arc<ContentStore>,
    /// Held for the whole of a round, by the thread or an inline commit.
    round: Mutex<()>,
    /// Batches sent to the thread and not yet taken by it.
    queued: AtomicUsize,
    /// Uncontended commits in a row (see [`next_quiet`]); inline commits
    /// are allowed from [`QUIET_ROUNDS`] on.
    quiet: AtomicUsize,
    /// Vats currently running a batch that may commit (staging or awaiting
    /// its commit). Two busy vats commit while both are active even when
    /// they stage in alternation; letting either commit inline would turn
    /// every turn into its own fsync round and defeat cross-vat group commit.
    active: Mutex<HashMap<usize, usize>>,
}

/// Single-batch, uncontended rounds in a row after which vats commit inline.
const QUIET_ROUNDS: usize = 2;

/// The quiet count after a thread round of `batches` batches that left
/// `queued` batches waiting: a lone batch with nothing behind it extends the
/// run, anything else (a gathered round, a queue) ends it.
fn next_quiet(prev: usize, batches: usize, queued: usize) -> usize {
    if batches == 1 && queued == 0 {
        prev.saturating_add(1)
    } else {
        0
    }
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
        let mut reg = registry().lock();
        reg.retain(|_, w| w.strong_count() > 0);
        if let Some(c) = reg.get(&key).and_then(Weak::upgrade) {
            return c;
        }
        let (tx, rx) = mpsc::channel();
        let shared = Arc::new(Shared {
            store: Arc::clone(store),
            round: Mutex::new(()),
            queued: AtomicUsize::new(0),
            quiet: AtomicUsize::new(0),
            active: Mutex::new(HashMap::new()),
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

    /// Mark a vat as running a batch that may commit; see [`ActiveGuard`].
    pub(crate) fn active(&self, log: &Arc<EventLog>) -> ActiveGuard {
        let key = Arc::as_ptr(log) as usize;
        *self.shared.active.lock().entry(key).or_insert(0) += 1;
        ActiveGuard {
            shared: Arc::clone(&self.shared),
            key,
        }
    }

    /// How many vats other than this one are running a batch that may commit.
    pub(crate) fn others_active(&self, log: &Arc<EventLog>) -> usize {
        let key = Arc::as_ptr(log) as usize;
        let map = self.shared.active.lock();
        map.len() - usize::from(map.contains_key(&key))
    }

    /// Commit one vat's staged batch: returns once its objects are durable
    /// and its `turn.ok` records are fdatasynced (or the round failed).
    ///
    /// While commits are uncontended, a vat commits its batch itself,
    /// inline, as it did before the committer existed. A batch that finds a
    /// round running, a batch queued, or another vat running a batch ends
    /// that, and goes to the thread to be committed with the others queued
    /// with it.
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
        let my_key = vat_key(&req);
        // Scoped so no guard is held across the await below.
        let req = {
            let solo = sh.active.lock().keys().all(|&k| k == my_key);
            let guard = if solo && sh.queued.load(Ordering::Acquire) == 0 {
                sh.round.try_lock()
            } else {
                None
            };
            match guard {
                Some(_round) if sh.quiet.load(Ordering::Acquire) >= QUIET_ROUNDS => {
                    commit_round(&sh.store, vec![req]);
                    None
                }
                // Uncontended but not quiet long enough yet: the thread's
                // single-batch rounds build the quiet count.
                Some(_) => Some(req),
                None => {
                    sh.quiet.store(0, Ordering::Release);
                    Some(req)
                }
            }
        };
        if let Some(req) = req {
            sh.queued.fetch_add(1, Ordering::AcqRel);
            let sent = self.tx.lock().send(req);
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

    /// (want, max wait, whether `want` came from a live pairing guess).
    fn plan(&mut self, first_vat: usize, active_vats: usize) -> (usize, Duration, bool) {
        let mut max = self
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
        // Live signal: another vat is actively running a batch that will
        // commit. Wait for it to arrive (event-driven recv wake) instead of
        // committing alone and forcing alternation. Do not apply pairing
        // backoff to this signal; it reflects current activity, not a guess.
        let active = active_vats.clamp(1, 16);
        if active > 1 && active > want {
            want = active;
            paired = false; // active-driven, not pairing-guess backoff
        }
        if active > 1 && self.fixed.is_none() {
            // Give the peer time to finish its turn and enqueue. This is a
            // max wait bound; gather returns as soon as the request arrives.
            max = max.max(Duration::from_millis(1)).min(GATHER_MAX);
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

fn instrument_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("SIEVE_COMMIT_INSTRUMENT").is_some())
}

#[derive(Default, Clone, Copy)]
struct RoundTiming {
    flush_us: u64,
    append_us: u64,
    sync_us: u64,
    appended: usize,
}

fn run(sh: Arc<Shared>, rx: mpsc::Receiver<CommitReq>) {
    let mut policy = GatherPolicy::new(gather_override());
    let instrument = instrument_enabled();
    while let Ok(first) = rx.recv() {
        sh.queued.fetch_sub(1, Ordering::AcqRel);
        let active_vats = sh.active.lock().len().max(1);
        let (want, max, paired) = policy.plan(vat_key(&first), active_vats);
        let gather_t0 = Instant::now();
        let reqs = gather(&rx, &sh.queued, first, want, max);
        let gather_us = gather_t0.elapsed().as_micros() as u64;
        let batches = reqs.len();
        let mut vats: Vec<usize> = Vec::with_capacity(reqs.len());
        for r in &reqs {
            let k = vat_key(r);
            if !vats.contains(&k) {
                vats.push(k);
            }
        }
        let queued_after = sh.queued.load(Ordering::Acquire);
        let round = sh.round.lock();
        let t0 = Instant::now();
        let rt = commit_round(&sh.store, reqs);
        let took = t0.elapsed();
        drop(round);
        if instrument {
            eprintln!(
                "{{\"kind\":\"commit.round\",\"batches\":{},\"distinct_vats\":{},\"active_vats\":{},\"want\":{},\"max_ms\":{},\"gather_us\":{},\"flush_us\":{},\"append_us\":{},\"sync_us\":{},\"appended\":{},\"total_us\":{},\"queued_after\":{},\"paired\":{}}}",
                batches,
                vats.len(),
                active_vats,
                want,
                max.as_millis(),
                gather_us,
                rt.flush_us,
                rt.append_us,
                rt.sync_us,
                rt.appended,
                took.as_micros() as u64,
                queued_after,
                paired
            );
        }
        let q = next_quiet(
            sh.quiet.load(Ordering::Acquire),
            batches,
            sh.queued.load(Ordering::Acquire),
        );
        sh.quiet.store(q, Ordering::Release);
        policy.done(vats, want, paired, took);
    }
}

/// Identity of the vat that queued `r` (each vat has its own log handle).
fn vat_key(r: &CommitReq) -> usize {
    Arc::as_ptr(&r.log) as usize
}

fn commit_round(store: &ContentStore, reqs: Vec<CommitReq>) -> RoundTiming {
    let mut rt = RoundTiming::default();
    // Every request was queued after its vat staged its objects, so
    // this flush (which begins now) covers all of them.
    // A round of several vats' batches syncs its many files concurrently
    // (they share journal commits); one vat's batch lets the store choose
    // by the disk's measured latency, since thread spawns cost a lone
    // turn as much as they save on a fast disk.
    let several = reqs.iter().skip(1).any(|r| vat_key(r) != vat_key(&reqs[0]));
    let t0 = Instant::now();
    let flushed = if several {
        store.flush_spread()
    } else {
        store.flush()
    };
    rt.flush_us = t0.elapsed().as_micros() as u64;
    if let Err(e) = flushed {
        let msg = e.to_string();
        for r in reqs {
            r.answer(Err(CellError::Store(msg.clone())));
        }
        return rt;
    }
    let mut appended = Vec::with_capacity(reqs.len());
    let t0 = Instant::now();
    for r in reqs {
        // Crash-model injection site: state objects (snapshots, delta
        // links, outboxes) are durable, no `turn.ok` names them yet.
        // One hit fails one vat's group commit, as before.
        // Only this request fails; the rest of the round goes on (the old
        // `return` dropped the reply channels of every later request,
        // which no real failure does: review N5).
        if let Err(m) = sieveplate_store::failpoint::check("vat.commit.before_turn_ok")
            .and_then(|()| test_fail_before_turn_ok())
        {
            r.answer(Err(CellError::Store(m)));
            continue;
        }
        let mut err = None;
        for a in &r.turn_ok {
            if let Err(e) = r.log.append("turn.ok", a.clone()) {
                err = Some(CellError::from(e));
                break;
            }
        }
        match err {
            Some(e) => r.answer(Err(e)),
            None => appended.push(r),
        }
    }
    rt.append_us = t0.elapsed().as_micros() as u64;
    rt.appended = appended.len();
    if appended.is_empty() {
        return rt;
    }
    let logs: Vec<&EventLog> = appended.iter().map(|r| r.log.as_ref()).collect();
    let t0 = Instant::now();
    let res = EventLog::flush_many(&logs);
    rt.sync_us = t0.elapsed().as_micros() as u64;
    drop(logs);
    for r in appended {
        let outcome = match &res {
            Ok(()) => Ok(()),
            // The shared flush failed for SOME shard. Answer each vat by
            // its own shards (review I3): a vat whose shards are healthy
            // gets a flush of its own (its turn.ok is durable once that
            // returns Ok), and a vat whose shard failed is told so; its
            // unsynced turn.ok records were cut by the failure, so the
            // failed turn cannot come back after a restart.
            Err(_) => r.log.flush(),
        };
        r.answer(outcome.map_err(|e| CellError::Store(e.to_string())));
    }
    rt
}

#[cfg(not(test))]
#[inline(always)]
fn test_fail_before_turn_ok() -> Result<(), String> {
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// Thread-local twin of the global `vat.commit.before_turn_ok`
    /// failpoint, so a unit test that calls `commit_round` directly cannot
    /// interfere with other tests' commits running in parallel.
    static FAIL_BEFORE_TURN_OK: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn test_fail_before_turn_ok() -> Result<(), String> {
    FAIL_BEFORE_TURN_OK.with(|c| match c.get() {
        0 => Ok(()),
        n => {
            c.set(n - 1);
            Err("failpoint vat.commit.before_turn_ok (thread-local)".into())
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(log: &Arc<EventLog>, n: &str) -> (CommitReq, oneshot::Receiver<Result<(), CellError>>) {
        let (reply, rx) = oneshot::channel();
        (
            CommitReq {
                log: Arc::clone(log),
                turn_ok: vec![vec![("n".into(), n.into())]],
                reply,
            },
            rx,
        )
    }

    /// Review I3: one vat's failed shard fsync in a shared round must fail
    /// only that vat's commit. The old code failed every vat of the round,
    /// so a turn whose `turn.ok` WAS made durable was reported failed and
    /// came back after a restart.
    #[test]
    fn a_failed_shard_fails_only_its_own_vat_in_a_shared_round() {
        let dir = std::env::temp_dir().join(format!("sp-commit-i3-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = ContentStore::open(dir.join("store")).unwrap();
        let host = EventLog::open(dir.join("events.jsonl")).unwrap();
        let a = Arc::new(host.for_shard("va").unwrap());
        let b = Arc::new(host.for_shard("vb").unwrap());
        a.inject_sync_faults(1);
        let (ra, mut rxa) = req(&a, "a");
        let (rb, mut rxb) = req(&b, "b");
        commit_round(&store, vec![ra, rb]);
        assert!(rxa.try_recv().unwrap().is_err(), "vat a's fsync failed");
        assert!(rxb.try_recv().unwrap().is_ok(), "vat b's turn is durable");
        drop((a, b, host));
        let host = EventLog::open(dir.join("events.jsonl")).unwrap();
        let ns: Vec<String> = host
            .records()
            .unwrap()
            .into_iter()
            .filter(|r| r.kind == "turn.ok")
            .map(|r| r.attrs[0].1.clone())
            .collect();
        assert_eq!(
            ns,
            vec!["b".to_string()],
            "only the acknowledged turn survives"
        );
        drop(host);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Review N5: the crash-model failpoint fails one request; every
    /// other request of the round still gets an answer (the old early
    /// `return` dropped their reply channels).
    #[test]
    fn failpoint_fails_one_request_and_answers_the_rest() {
        let dir = std::env::temp_dir().join(format!("sp-commit-n5-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = ContentStore::open(dir.join("store")).unwrap();
        let host = EventLog::open(dir.join("events.jsonl")).unwrap();
        let a = Arc::new(host.for_shard("va").unwrap());
        let b = Arc::new(host.for_shard("vb").unwrap());
        FAIL_BEFORE_TURN_OK.with(|c| c.set(1));
        let (ra, mut rxa) = req(&a, "a");
        let (rb, mut rxb) = req(&b, "b");
        commit_round(&store, vec![ra, rb]);
        assert!(rxa.try_recv().unwrap().is_err());
        assert!(
            rxb.try_recv().unwrap().is_ok(),
            "the second request lost its reply"
        );
        drop((a, b, host));
        let _ = std::fs::remove_dir_all(&dir);
    }

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn only_uncontended_commits_go_inline() {
        assert_eq!(next_quiet(0, 1, 0), 1);
        assert!(
            next_quiet(1, 1, 0) >= QUIET_ROUNDS,
            "two quiet rounds allow inline"
        );
        assert_eq!(next_quiet(5, 2, 0), 0, "a gathered round ends it");
        assert_eq!(next_quiet(5, 1, 1), 0, "a queued batch ends it");
        assert_eq!(next_quiet(usize::MAX, 1, 0), usize::MAX);
    }

    #[test]
    fn one_vat_never_waits() {
        let mut p = GatherPolicy::new(None);
        for _ in 0..20 {
            let (want, _, paired) = p.plan(1, 1);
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
        let (want, max, paired) = p.plan(2, 1);
        assert_eq!(want, 2);
        assert!(paired);
        assert_eq!(max, MS / 2);
        p.done(vec![2, 1], want, paired, MS);
        // From now on the history alone asks for both.
        for _ in 0..20 {
            let (want, _, _) = p.plan(1, 1);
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
            let (want, _, paired) = p.plan(vat, 1);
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
        assert_eq!(p.plan(1, 1).1, GATHER_MIN);
        p.done(vec![1], 1, false, Duration::from_millis(30));
        assert_eq!(p.plan(1, 1).1, GATHER_MAX);
        let mut f = GatherPolicy::new(Some(Duration::ZERO));
        f.done(vec![1], 1, false, MS);
        assert_eq!(f.plan(2, 1).1, Duration::ZERO);
    }

    #[test]
    fn active_vats_force_gather_with_event_driven_cap() {
        let mut p = GatherPolicy::new(None);
        let (want, max, paired) = p.plan(1, 2);
        assert_eq!(want, 2);
        assert!(!paired);
        assert!(max >= Duration::from_millis(1));
        assert!(max <= GATHER_MAX);
    }

    #[test]
    fn a_vat_does_not_count_itself_among_the_others() {
        let dir = std::env::temp_dir().join(format!("sp-commit-others-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Arc::new(ContentStore::open(dir.join("store")).unwrap());
        let host = EventLog::open(dir.join("events.jsonl")).unwrap();
        let a = Arc::new(host.for_shard("va").unwrap());
        let b = Arc::new(host.for_shard("vb").unwrap());
        let committer = Committer::for_store(&store);
        assert_eq!(committer.others_active(&a), 0);
        let ga = committer.active(&a);
        assert_eq!(committer.others_active(&a), 0);
        assert_eq!(committer.others_active(&b), 1);
        drop(ga);
        assert_eq!(committer.others_active(&b), 0);
        drop((committer, a, b, host));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn two_active_vats_group_commit() {
        let dir = std::env::temp_dir().join(format!("sp-commit-group-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Arc::new(ContentStore::open(dir.join("store")).unwrap());
        let host = EventLog::open(dir.join("events.jsonl")).unwrap();
        let a = Arc::new(host.for_shard("va").unwrap());
        let b = Arc::new(host.for_shard("vb").unwrap());
        let committer = Committer::for_store(&store);
        let _ga = committer.active(&a);
        let _gb = committer.active(&b);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (ra, rb) =
            rt.block_on(async {
                let ca = committer.clone();
                let cb = committer.clone();
                let la = Arc::clone(&a);
                let lb = Arc::clone(&b);
                let ha = tokio::spawn(async move {
                    ca.commit(la, vec![vec![("n".into(), "a".into())]]).await
                });
                let hb = tokio::spawn(async move {
                    cb.commit(lb, vec![vec![("n".into(), "b".into())]]).await
                });
                (ha.await.unwrap(), hb.await.unwrap())
            });
        assert!(ra.is_ok(), "vat a commit: {ra:?}");
        assert!(rb.is_ok(), "vat b commit: {rb:?}");
        let mut ns: Vec<String> = host
            .records()
            .unwrap()
            .into_iter()
            .filter(|r| r.kind == "turn.ok")
            .map(|r| r.attrs[0].1.clone())
            .collect();
        ns.sort();
        assert_eq!(ns, vec!["a".to_string(), "b".to_string()]);
        drop((_ga, _gb, a, b, host));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
