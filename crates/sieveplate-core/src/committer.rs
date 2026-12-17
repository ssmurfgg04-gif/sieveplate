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
//! store and awaits the reply without holding a worker. The thread takes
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
        let st = Arc::clone(store);
        std::thread::Builder::new()
            .name("sieve-commit".into())
            .spawn(move || run(st, rx))
            .expect("spawn group committer thread");
        let c = Arc::new(Committer { tx: Mutex::new(tx) });
        reg.insert(key, Arc::downgrade(&c));
        c
    }

    /// Commit one vat's staged batch: returns once its objects are durable
    /// and its `turn.ok` records are fdatasynced (or the round failed).
    pub(crate) async fn commit(
        &self,
        log: Arc<EventLog>,
        turn_ok: Vec<Vec<(String, String)>>,
    ) -> Result<(), CellError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .send(CommitReq {
                log,
                turn_ok,
                reply,
            })
            .map_err(|_| CellError::Store("group committer stopped".into()))?;
        rx.await
            .map_err(|_| CellError::Store("group committer stopped".into()))?
    }
}

/// Longest a round waits for the batches it expects (see [`gather`]).
const GATHER_MAX: Duration = Duration::from_micros(200);
/// Rounds remembered when estimating how many batches a round should get.
const GATHER_HISTORY: usize = 8;

fn gather_max() -> Duration {
    std::env::var("SIEVE_COMMIT_GATHER_US")
        .ok()
        .and_then(|v| v.parse().ok())
        .map(Duration::from_micros)
        .unwrap_or(GATHER_MAX)
}

/// Collect a round's batches. A round finishing releases every waiting vat
/// at once; each runs its next turns in microseconds and queues a batch,
/// but the first batch would start the next round alone and the rest would
/// wait a whole round for the one after. So once the first batch is in, the
/// round waits (at most `max`, a small fraction of an fsync round) until as
/// many batches arrived as recent rounds carried. With one busy vat that is
/// one batch, so it never waits.
fn gather(
    rx: &mpsc::Receiver<CommitReq>,
    first: CommitReq,
    want: usize,
    max: Duration,
) -> Vec<CommitReq> {
    let mut reqs = vec![first];
    while let Ok(r) = rx.try_recv() {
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
                reqs.push(r);
                while let Ok(r) = rx.try_recv() {
                    reqs.push(r);
                }
            }
            Err(_) => break,
        }
    }
    reqs
}

fn run(store: Arc<ContentStore>, rx: mpsc::Receiver<CommitReq>) {
    let max = gather_max();
    let mut history = [1usize; GATHER_HISTORY];
    let mut round = 0usize;
    let stats = std::env::var("SIEVE_COMMIT_STATS").is_ok();
    let (mut n_b, mut n_t, mut wait_us, mut flush_us, mut log_us, mut short) =
        (0u64, 0u64, 0u128, 0u128, 0u128, 0u64);
    let mut hist = [0u64; 10];
    while let Ok(first) = rx.recv() {
        let tg = Instant::now();
        let want = history.iter().copied().max().unwrap_or(1);
        let reqs = gather(&rx, first, want, max);
        wait_us += tg.elapsed().as_micros();
        if reqs.len() < want {
            short += 1;
        }
        n_b += reqs.len() as u64;
        hist[reqs.len().min(9)] += 1;
        n_t += reqs.iter().map(|r| r.turn_ok.len() as u64).sum::<u64>();
        let tf = Instant::now();
        history[round % GATHER_HISTORY] = reqs.len();
        round += 1;
        // Every request was queued after its vat staged its objects, so
        // this flush (which begins now) covers all of them.
        if let Err(e) = store.flush() {
            let msg = e.to_string();
            for r in reqs {
                let _ = r.reply.send(Err(CellError::Store(msg.clone())));
            }
            continue;
        }
        flush_us += tf.elapsed().as_micros();
        let tl = Instant::now();
        let mut appended = Vec::with_capacity(reqs.len());
        for r in reqs {
            // Crash-model injection site: state objects (snapshots, delta
            // links, outboxes) are durable, no `turn.ok` names them yet.
            // One hit fails one vat's group commit, as before.
            if let Err(m) = sieveplate_store::failpoint::check("vat.commit.before_turn_ok") {
                let _ = r.reply.send(Err(CellError::Store(m)));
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
                Some(e) => {
                    let _ = r.reply.send(Err(e));
                }
                None => appended.push(r),
            }
        }
        if appended.is_empty() {
            continue;
        }
        let logs: Vec<&EventLog> = appended.iter().map(|r| r.log.as_ref()).collect();
        let res = EventLog::flush_many(&logs).map_err(|e| e.to_string());
        drop(logs);
        log_us += tl.elapsed().as_micros();
        for r in appended {
            let _ = r.reply.send(match &res {
                Ok(()) => Ok(()),
                Err(m) => Err(CellError::Store(m.clone())),
            });
        }
    }
    if stats && round > 0 {
        let r = round as f64;
        eprintln!("COMMITSTATS rounds={round} batches/round={:.2} turns/round={:.2} short={short} wait_us/round={:.0} flush_us/round={:.0} log_us/round={:.0} hist={:?}",
            n_b as f64 / r, n_t as f64 / r, wait_us as f64 / r, flush_us as f64 / r, log_us as f64 / r, hist);
    }
}
