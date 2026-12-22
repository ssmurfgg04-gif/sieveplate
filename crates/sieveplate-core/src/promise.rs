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

#[derive(Default)]
struct Slot {
    waiter: Option<oneshot::Sender<PromiseResult>>,
    piped: Vec<Continuation>,
    done: Option<PromiseResult>,
    /// When the slot was created (wall-clock limit, see
    /// [`Promises::expire_older_than`]).
    born: Option<std::time::Instant>,
}

impl Slot {
    fn settle(&mut self, outcome: PromiseResult) -> Vec<Continuation> {
        // First settlement wins (success or failure).
        if self.done.is_none() {
            self.done = Some(outcome);
        }
        if let (Some(tx), Some(done)) = (self.waiter.take(), &self.done) {
            let _ = tx.send(done.clone());
        }
        // Continuations fire only on success.
        match &self.done {
            Some(Ok(_)) => std::mem::take(&mut self.piped),
            _ => {
                self.piped.clear();
                Vec::new()
            }
        }
    }
}

/// Bounded tombstone cache for settled promises: after a slot is
/// consumed (waiter handed off), its outcome stays peekable / pipeable
/// for late callers until evicted (FIFO, SETTLED_CAP entries). This keeps
/// completed calls from accumulating live slots unboundedly (~250 B/call
/// leaked before) while preserving late pipe/peek semantics.
const SETTLED_CAP: usize = 4096;

/// The registry is split into this many independently locked shards (by
/// promise id): every call takes the lock 3–4 times (mint, waiter, resolve,
/// cancel), and with one lock for the whole host, concurrent callers and
/// vats queued on it. The settled cache keeps `SETTLED_CAP` entries in
/// total, `SETTLED_CAP / SHARDS` per shard.
const SHARDS: usize = 16;
const SETTLED_CAP_PER_SHARD: usize = SETTLED_CAP / SHARDS;

#[derive(Default)]
struct State {
    live: FastMap<PromiseId, Slot>,
    settled: FastMap<PromiseId, PromiseResult>,
    settled_order: std::collections::VecDeque<PromiseId>,
}

impl State {
    fn remember_settled(&mut self, pid: PromiseId, outcome: PromiseResult) {
        if self.settled.insert(pid, outcome).is_none() {
            self.settled_order.push_back(pid);
            while self.settled.len() > SETTLED_CAP_PER_SHARD {
                if let Some(old) = self.settled_order.pop_front() {
                    self.settled.remove(&old);
                } else {
                    break;
                }
            }
        }
    }

    /// Settle `pid` (first settlement wins). A slot whose waiter was handed
    /// the outcome is consumed into the settled cache, moving the outcome
    /// instead of cloning it again. Unknown ids: `None` (foreign registry).
    fn settle(&mut self, pid: PromiseId, outcome: PromiseResult) -> Option<Vec<Continuation>> {
        let slot = self.live.get_mut(&pid)?;
        let had_waiter = slot.waiter.is_some();
        let conts = slot.settle(outcome);
        if had_waiter {
            if let Some(done) = self.live.remove(&pid).and_then(|s| s.done) {
                self.remember_settled(pid, done);
            }
        }
        Some(conts)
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
            match st.live.get(&pid) {
                Some(slot) if slot.done.is_some() => {
                    return Err(crate::session::SessionError::AlreadyResolved(pid))
                }
                Some(_) => {}
                None if st.settled.contains_key(&pid) => {
                    return Err(crate::session::SessionError::AlreadyResolved(pid))
                }
                None => return Err(crate::session::SessionError::UnknownPromise(pid)),
            }
        }
        Ok(self.resolve_notify(pid, payload))
    }

    /// Wall-clock limit: fail every still-pending promise older than
    /// `max_age` (its waiter gets an `expired` error, continuations are
    /// dropped). Returns the expired ids. The engine runs this
    /// periodically (default limit 15 min).
    pub fn expire_older_than(&self, max_age: std::time::Duration) -> Vec<PromiseId> {
        let now = std::time::Instant::now();
        let mut dead: Vec<PromiseId> = Vec::new();
        for shard in self.inner.shards.iter() {
            let st = shard.lock();
            dead.extend(
                st.live
                    .iter()
                    .filter(|(_, s)| s.done.is_none())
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
        if let Some(slot) = st.live.get_mut(&pid) {
            match &slot.done {
                Some(done) => {
                    let _ = tx.send(done.clone());
                    if let Some(done) = st.live.remove(&pid).and_then(|s| s.done) {
                        st.remember_settled(pid, done);
                    }
                }
                None => slot.waiter = Some(tx),
            }
            return rx;
        }
        match st.settled.get(&pid).cloned() {
            Some(done) => {
                let _ = tx.send(done);
            }
            None => {
                st.live.entry(pid).or_default().waiter = Some(tx);
            }
        }
        rx
    }

    /// Pipe a continuation onto a promise. If already resolved, the
    /// continuation is returned to the caller for immediate delivery.
    pub fn pipe(&self, pid: PromiseId, cont: Continuation) -> Option<Continuation> {
        let mut st = self.inner.shard(pid).lock();
        if let Some(slot) = st.live.get_mut(&pid) {
            return match &slot.done {
                Some(Ok(_)) => Some(cont), // fire now
                Some(Err(_)) => None,      // failed promise: continuation dropped
                None => {
                    slot.piped.push(cont);
                    None
                }
            };
        }
        match st.settled.get(&pid) {
            Some(Ok(_)) => Some(cont), // settled + consumed: fire now
            _ => None,
        }
    }

    /// Resolve a promise with a payload, waking the waiter and returning
    /// piped continuations for delivery. First settlement wins. Unknown
    /// ids (promises minted by a *foreign* registry — e.g. a reply hopping
    /// through this host) are ignored without allocating state.
    pub fn resolve_notify(&self, pid: PromiseId, payload: Vec<u8>) -> Vec<Continuation> {
        self.inner
            .shard(pid)
            .lock()
            .settle(pid, Ok(payload))
            .unwrap_or_default()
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
    /// receives the error; piped continuations are dropped. Unknown ids are
    /// ignored (foreign registry).
    pub fn resolve_fail(&self, pid: PromiseId, reason: String) {
        let _ = self.inner.shard(pid).lock().settle(pid, Err(reason));
    }

    /// Peek at a resolved promise's payload without registering a waiter.
    /// `None` for failed or pending promises.
    pub fn peek(&self, pid: PromiseId) -> Option<Vec<u8>> {
        let st = self.inner.shard(pid).lock();
        st.live
            .get(&pid)
            .and_then(|s| s.done.clone())
            .and_then(|r| r.ok())
            .or_else(|| st.settled.get(&pid).and_then(|r| r.clone().ok()))
    }

    /// Drop a promise (e.g. after timeout) so late continuations fail fast.
    pub fn cancel(&self, pid: PromiseId) {
        self.inner.shard(pid).lock().live.remove(&pid);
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
}
