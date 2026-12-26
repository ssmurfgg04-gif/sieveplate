//! Promise registry — L6 promise pipelining.
//!
//! The "Sleep Until Shift" / zero-blocking requirement at the orchestration
//! layer: callers never wait on a round trip to keep sending. A call returns
//! a [`PromiseId`]; further messages can be *piped* onto that promise so
//! the fabric forwards them automatically when the reply lands
//! (network-transparent composition in the spirit of Spritely Goblins'
//! promise pipelining and Google Pathways' async dataflow).
//!
//! Promises can also *fail*: the vat resolves a call's promise with an
//! error when the turn rolls back, so callers never hang.

use std::collections::HashMap;
use std::sync::Arc;

type FastMap<K, V> = HashMap<K, V, foldhash::fast::RandomState>;

use parking_lot::Mutex;

use tokio::sync::oneshot;

use crate::envelope::PromiseId;
use crate::ids::next_id;

/// Outcome of a promise.
pub type PromiseResult = Result<Vec<u8>, String>;

/// A message template waiting on a promise: when the promise resolves with
/// payload `P`, the fabric sends an envelope to `to` with kind `kind` and
/// payload `P`; its reply resolves `next` (chaining).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Continuation {
    pub to: crate::Port,
    pub kind: String,
    pub next: Option<PromiseId>,
}

/// A promise that is not settled yet.
#[derive(Default)]
struct Slot {
    waiter: Option<oneshot::Sender<PromiseResult>>,
    piped: Vec<Continuation>,
    /// When the slot was created (wall-clock limit, see
    /// [`Promises::expire_older_than`]).
    born: Option<std::time::Instant>,
}

/// Outcomes kept for late callers ([`Promises::peek`], [`Promises::pipe`],
/// [`Promises::waiter`]), oldest dropped first. A promise leaves the live
/// map the moment it settles, waited for or not: calls whose outcome nobody
/// asks for (pipelined ones) used to stay there for good.
struct Kept {
    outcomes: FastMap<PromiseId, PromiseResult>,
    order: std::collections::VecDeque<PromiseId>,
    bytes: usize,
    max: usize,
}

/// The registry is split into this many independently locked shards (by
/// promise id): every call takes the lock 3–4 times (mint, waiter, resolve,
/// cancel), and with one lock for the whole host, concurrent callers and
/// vats queued on it. The limits below are for all shards together.
const SHARDS: usize = 16;
/// Outcomes kept that a waiter has already been given.
const CLAIMED_CAP: usize = 4096;
/// Outcomes kept that nobody has been given: whoever minted the promise may
/// still come for them, so they last longer, and calls that are waited for
/// do not push them out.
const UNCLAIMED_CAP: usize = 65_536;
/// Payload bytes kept, of each of the two kinds.
const KEPT_BYTES: usize = 64 << 20;

impl Kept {
    fn new(cap: usize) -> Self {
        Kept {
            outcomes: FastMap::default(),
            order: std::collections::VecDeque::new(),
            bytes: 0,
            max: cap / SHARDS,
        }
    }

    fn size(outcome: &PromiseResult) -> usize {
        match outcome {
            Ok(v) => v.len(),
            Err(e) => e.len(),
        }
    }

    /// Keep one more; the newest always stays, whatever its size.
    fn push(&mut self, pid: PromiseId, outcome: PromiseResult) {
        self.bytes += Self::size(&outcome);
        self.outcomes.insert(pid, outcome);
        self.order.push_back(pid);
        while self.order.len() > 1
            && (self.order.len() > self.max || self.bytes > KEPT_BYTES / SHARDS)
        {
            if let Some(old) = self
                .order
                .pop_front()
                .and_then(|p| self.outcomes.remove(&p))
            {
                self.bytes -= Self::size(&old);
            }
        }
    }
}

struct State {
    live: FastMap<PromiseId, Slot>,
    claimed: Kept,
    unclaimed: Kept,
}

impl Default for State {
    fn default() -> Self {
        State {
            live: FastMap::default(),
            claimed: Kept::new(CLAIMED_CAP),
            unclaimed: Kept::new(UNCLAIMED_CAP),
        }
    }
}

impl State {
    /// The outcome of a settled promise, while it is kept.
    fn outcome(&self, pid: PromiseId) -> Option<&PromiseResult> {
        self.claimed
            .outcomes
            .get(&pid)
            .or_else(|| self.unclaimed.outcomes.get(&pid))
    }

    /// Settle `pid`: hand its waiter the outcome, keep a copy for late
    /// callers and return what was piped onto it. The caller fires that
    /// (`Ok`) or fails it (`Err`), once the lock is gone. First settlement
    /// wins; unknown ids (foreign registry) are ignored.
    fn settle(&mut self, pid: PromiseId, outcome: PromiseResult) -> Vec<Continuation> {
        let Some(slot) = self.live.remove(&pid) else {
            return Vec::new();
        };
        match slot.waiter {
            Some(tx) => {
                let _ = tx.send(outcome.clone());
                self.claimed.push(pid, outcome);
            }
            None => self.unclaimed.push(pid, outcome),
        }
        slot.piped
    }
}

struct Inner {
    shards: Box<[Mutex<State>]>,
}

impl Inner {
    fn shard(&self, pid: PromiseId) -> &Mutex<State> {
        // Ids come from per-thread blocks (`ids::next_id`): mix the bits so
        // consecutive ids of one thread spread over the shards.
        let h = pid.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 59;
        &self.shards[h as usize % SHARDS]
    }
}

/// Registry of in-flight promises. Share via `Arc`/clone.
#[derive(Clone)]
pub struct Promises {
    inner: Arc<Inner>,
}

impl Default for Promises {
    fn default() -> Self {
        Self::new()
    }
}

impl Promises {
    pub fn new() -> Self {
        Promises {
            inner: Arc::new(Inner {
                shards: (0..SHARDS).map(|_| Mutex::new(State::default())).collect(),
            }),
        }
    }

    /// Mint a fresh promise id. The slot is created eagerly so the promise
    /// is "known" from birth — this also closes the race where a reply
    /// resolves before the caller registers its waiter.
    pub fn mint(&self) -> PromiseId {
        let pid = next_id();
        self.inner
            .shard(pid)
            .lock()
            .live
            .entry(pid)
            .or_default()
            .born = Some(std::time::Instant::now());
        pid
    }

    /// Exactly-once resolution: like [`Promises::resolve_notify`] but an
    /// unknown id or an already-settled one is REJECTED with a typed error
    /// instead of being ignored (security audit SA-11).
    pub fn try_resolve(
        &self,
        pid: PromiseId,
        payload: Vec<u8>,
    ) -> Result<Vec<Continuation>, crate::session::SessionError> {
        {
            let st = self.inner.shard(pid).lock();
            if !st.live.contains_key(&pid) {
                return Err(if st.outcome(pid).is_some() {
                    crate::session::SessionError::AlreadyResolved(pid)
                } else {
                    crate::session::SessionError::UnknownPromise(pid)
                });
            }
        }
        Ok(self.resolve_notify(pid, payload))
    }

    /// Wall-clock limit: fail every still-pending promise older than
    /// `max_age` (its waiter gets an `expired` error, and so does whatever
    /// is piped onto it). Returns the expired ids. The engine runs this
    /// periodically (default limit 15 min).
    pub fn expire_older_than(&self, max_age: std::time::Duration) -> Vec<PromiseId> {
        let now = std::time::Instant::now();
        let mut dead: Vec<PromiseId> = Vec::new();
        for shard in self.inner.shards.iter() {
            let st = shard.lock();
            dead.extend(
                st.live
                    .iter()
                    .filter(|(_, s)| s.born.is_some_and(|b| now.duration_since(b) >= max_age))
                    .map(|(pid, _)| *pid),
            );
        }
        for pid in &dead {
            self.resolve_fail(
                *pid,
                format!("expired: promise exceeded wall-clock limit of {max_age:?}"),
            );
        }
        dead
    }

    /// Register a waiter. If the promise is already settled, the returned
    /// receiver is immediately ready.
    pub fn waiter(&self, pid: PromiseId) -> oneshot::Receiver<PromiseResult> {
        let (tx, rx) = oneshot::channel();
        let mut st = self.inner.shard(pid).lock();
        if let Some(done) = st.outcome(pid).cloned() {
            let _ = tx.send(done);
            return rx;
        }
        let slot = st.live.entry(pid).or_default();
        // An id this registry did not mint, or one whose outcome is no
        // longer kept: the wall-clock limit ends that wait too.
        slot.born.get_or_insert_with(std::time::Instant::now);
        slot.waiter = Some(tx);
        rx
    }

    /// Pipe a continuation onto a promise. If already resolved, the
    /// continuation is returned to the caller for immediate delivery. If
    /// the promise has failed (or is not known), so has the continuation.
    pub fn pipe(&self, pid: PromiseId, cont: Continuation) -> Option<Continuation> {
        self.pipe_or_payload(pid, cont).map(|(cont, _)| cont)
    }

    /// [`Promises::pipe`], with the payload to deliver when the promise is
    /// already resolved.
    pub fn pipe_or_payload(
        &self,
        pid: PromiseId,
        cont: Continuation,
    ) -> Option<(Continuation, Vec<u8>)> {
        let reason = {
            let mut st = self.inner.shard(pid).lock();
            if let Some(slot) = st.live.get_mut(&pid) {
                slot.piped.push(cont);
                return None;
            }
            match st.outcome(pid) {
                Some(Ok(payload)) => return Some((cont, payload.clone())),
                Some(Err(reason)) => reason.clone(),
                None => format!("promise {pid} is not known here"),
            }
        };
        if let Some(next) = cont.next {
            self.resolve_fail(next, reason);
        }
        None
    }

    /// Resolve a promise with a payload, waking the waiter and returning
    /// piped continuations for delivery. First settlement wins. Unknown
    /// ids (promises minted by a *foreign* registry — e.g. a reply hopping
    /// through this host) are ignored without allocating state.
    pub fn resolve_notify(&self, pid: PromiseId, payload: Vec<u8>) -> Vec<Continuation> {
        self.inner.shard(pid).lock().settle(pid, Ok(payload))
    }

    /// [`Promises::resolve_notify`] for a promise with nothing piped onto
    /// it: settles it (or ignores an unknown id, as `resolve_notify` does)
    /// and returns `None`. A promise with piped continuations is left
    /// untouched and the payload handed back, so the caller can take the
    /// path that fires them.
    pub fn resolve_unpiped(&self, pid: PromiseId, payload: Vec<u8>) -> Option<Vec<u8>> {
        let mut st = self.inner.shard(pid).lock();
        if st.live.get(&pid).is_some_and(|s| !s.piped.is_empty()) {
            return Some(payload);
        }
        let _ = st.settle(pid, Ok(payload));
        None
    }

    /// Fail a promise (rolled-back turn, unknown cell, ...). The waiter
    /// receives the error, and so does every promise further down the chain
    /// piped onto it: their messages will never be sent. Unknown ids are
    /// ignored (foreign registry).
    pub fn resolve_fail(&self, pid: PromiseId, reason: String) {
        let piped = {
            let mut st = self.inner.shard(pid).lock();
            st.settle(pid, Err(reason.clone()))
        };
        self.fail_piped(piped, reason);
    }

    /// Fail the promises that `piped` would have resolved, and theirs.
    fn fail_piped(&self, mut piped: Vec<Continuation>, reason: String) {
        while let Some(next) = piped.pop().map(|c| c.next) {
            if let Some(next) = next {
                let mut st = self.inner.shard(next).lock();
                piped.extend(st.settle(next, Err(reason.clone())));
            }
        }
    }

    /// Peek at a resolved promise's payload without registering a waiter.
    /// `None` for failed or pending promises.
    pub fn peek(&self, pid: PromiseId) -> Option<Vec<u8>> {
        let st = self.inner.shard(pid).lock();
        st.outcome(pid).and_then(|r| r.as_ref().ok()).cloned()
    }

    /// Drop a promise (e.g. after timeout). What is piped onto it fails.
    pub fn cancel(&self, pid: PromiseId) {
        let slot = self.inner.shard(pid).lock().live.remove(&pid);
        if let Some(slot) = slot {
            self.fail_piped(slot.piped, "the call before it was given up".into());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::port::Port;

    fn cont() -> Continuation {
        Continuation {
            to: Port::new("h", "v", "c"),
            kind: "add".into(),
            next: None,
        }
    }

    #[tokio::test]
    async fn try_resolve_rejects_unknown_and_resolved() {
        use crate::session::SessionError;
        let p = Promises::new();
        assert_eq!(
            p.try_resolve(424242, vec![]).unwrap_err(),
            SessionError::UnknownPromise(424242)
        );
        let pid = p.mint();
        let rx = p.waiter(pid);
        p.try_resolve(pid, b"ok".to_vec()).unwrap();
        assert_eq!(rx.await.unwrap().unwrap(), b"ok");
        assert_eq!(
            p.try_resolve(pid, b"evil".to_vec()).unwrap_err(),
            SessionError::AlreadyResolved(pid)
        );
    }

    #[tokio::test]
    async fn expire_older_than_fails_pending() {
        let p = Promises::new();
        let pid = p.mint();
        let rx = p.waiter(pid);
        assert!(p
            .expire_older_than(std::time::Duration::from_secs(3600))
            .is_empty());
        let dead = p.expire_older_than(std::time::Duration::ZERO);
        assert_eq!(dead, vec![pid]);
        assert!(rx.await.unwrap().unwrap_err().starts_with("expired"));
    }

    #[tokio::test]
    async fn wait_resolves() {
        let p = Promises::new();
        let pid = p.mint();
        let rx = p.waiter(pid);
        p.resolve_notify(pid, b"hello".to_vec());
        assert_eq!(rx.await.unwrap().unwrap(), b"hello");
    }

    #[tokio::test]
    async fn failure_propagates() {
        let p = Promises::new();
        let pid = p.mint();
        let rx = p.waiter(pid);
        p.resolve_fail(pid, "rolled back".into());
        assert_eq!(rx.await.unwrap().unwrap_err(), "rolled back");
    }

    #[tokio::test]
    async fn late_piping_fires_immediately() {
        let p = Promises::new();
        let pid = p.mint();
        p.resolve_notify(pid, b"x".to_vec());
        assert!(p.pipe(pid, cont()).is_some());
    }

    #[tokio::test]
    async fn early_piping_queues_until_resolve() {
        let p = Promises::new();
        let pid = p.mint();
        assert!(p.pipe(pid, cont()).is_none());
        let conts = p.resolve_notify(pid, b"x".to_vec());
        assert_eq!(conts.len(), 1);
    }

    #[tokio::test]
    async fn failed_promises_drop_continuations() {
        let p = Promises::new();
        let pid = p.mint();
        assert!(p.pipe(pid, cont()).is_none());
        p.resolve_fail(pid, "no".into());
        assert!(p.peek(pid).is_none());
        // late piping on a failed promise returns None (dropped, not fired)
        assert!(p.pipe(pid, cont()).is_none());
    }

    #[tokio::test]
    async fn wait_and_pipe_coexist() {
        let p = Promises::new();
        let pid = p.mint();
        let rx = p.waiter(pid);
        assert!(p.pipe(pid, cont()).is_none());
        let conts = p.resolve_notify(pid, b"z".to_vec());
        assert_eq!(conts.len(), 1);
        assert_eq!(rx.await.unwrap().unwrap(), b"z");
    }

    impl Promises {
        /// Promises held in full, and outcomes kept for late callers.
        fn held(&self) -> (usize, usize) {
            self.inner.shards.iter().fold((0, 0), |(l, k), s| {
                let st = s.lock();
                (
                    l + st.live.len(),
                    k + st.claimed.order.len() + st.unclaimed.order.len(),
                )
            })
        }
    }

    /// Calls nobody waits for (pipelined ones) leave nothing behind but a
    /// bounded number of outcomes.
    #[tokio::test]
    async fn promises_without_a_waiter_do_not_pile_up() {
        let p = Promises::new();
        for i in 0..200_000u32 {
            let pid = p.mint();
            if i % 3 == 0 {
                p.resolve_fail(pid, "no".into());
            } else {
                p.resolve_notify(pid, b"v".to_vec());
            }
        }
        let (live, kept) = p.held();
        assert_eq!(live, 0);
        assert!(kept <= 100_000, "{kept} outcomes kept");
    }

    /// Late callers of a promise that settled without a waiter find it.
    #[tokio::test]
    async fn an_unclaimed_outcome_is_there_for_late_callers() {
        let p = Promises::new();
        let ok = p.mint();
        p.resolve_notify(ok, b"v".to_vec());
        // Calls that do have a waiter come and go meanwhile.
        for _ in 0..20_000 {
            let pid = p.mint();
            let rx = p.waiter(pid);
            p.resolve_notify(pid, vec![]);
            rx.await.unwrap().unwrap();
        }
        assert_eq!(p.peek(ok).unwrap(), b"v");
        assert!(p.pipe(ok, cont()).is_some());
        assert_eq!(p.waiter(ok).await.unwrap().unwrap(), b"v");
        assert_eq!(p.waiter(ok).await.unwrap().unwrap(), b"v");
    }

    async fn in_time(rx: oneshot::Receiver<PromiseResult>) -> PromiseResult {
        tokio::time::timeout(std::time::Duration::from_secs(2), rx)
            .await
            .expect("the promise never settled")
            .unwrap()
    }

    fn cont_to(next: PromiseId) -> Continuation {
        Continuation {
            next: Some(next),
            ..cont()
        }
    }

    /// A chain fails as a whole: whoever waits for its end hears of a
    /// failure at its start.
    #[tokio::test]
    async fn a_failed_promise_fails_what_is_piped_onto_it() {
        let p = Promises::new();
        let (a, b, c) = (p.mint(), p.mint(), p.mint());
        assert!(p.pipe(a, cont_to(b)).is_none());
        assert!(p.pipe(b, cont_to(c)).is_none());
        let end = p.waiter(c);
        p.resolve_fail(a, "turn rolled back".into());
        assert!(in_time(end).await.unwrap_err().contains("turn rolled back"));
        // Piped onto an already failed promise: the same.
        let late = p.mint();
        assert!(p.pipe(a, cont_to(late)).is_none());
        assert!(in_time(p.waiter(late)).await.is_err());
        assert_eq!(p.held().0, 0);
    }

    /// So does cancelling it.
    #[tokio::test]
    async fn a_cancelled_promise_fails_what_is_piped_onto_it() {
        let p = Promises::new();
        let (a, b) = (p.mint(), p.mint());
        p.pipe(a, cont_to(b));
        let end = p.waiter(b);
        p.cancel(a);
        assert!(in_time(end).await.is_err());
        assert_eq!(p.held().0, 0);
    }
}
