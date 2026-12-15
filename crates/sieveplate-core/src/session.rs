//! Capability-RPC session semantics (borrowed from dvse/celld, Cap'n
//! Proto-style CapTP): the per-peer bookkeeping that makes cross-host
//! capability calls safe.
//!
//! A [`CapSession`] is one side of a session between two hosts. It owns:
//! - an **export table**: capabilities this side handed to the peer, each
//!   with a wall-clock expiry ([`SessionConfig::export_ttl`], default
//!   15 min) after which it is broken. Exports are *disposable*
//!   ([`CapSession::dispose`]) and can be duplicated ([`CapSession::dup`]);
//!   a dup shares the original's deadline, so dup never extends authority
//!   in time.
//! - a **question table**: promises this side is waiting on. A promise is
//!   resolved **exactly once per session**: a return for an unknown id or
//!   an already-resolved id is rejected with a typed error (SA-11).
//!   Questions also expire under the same wall-clock limit.
//! - an **answer table**: results this side produced for the peer, so
//!   *pipelined* calls that target a not-yet-resolved answer can be queued
//!   and released when the answer lands (promise pipelining across hosts).
//! - **sequence numbers**: every inbound frame carries a per-session
//!   sequence number; a replayed or duplicated frame is rejected, so
//!   at-least-once transports still yield exactly-once effects.
//! - **session loss**: [`CapSession::lose`] fails every waiting question
//!   promptly with [`SessionError::Lost`] — no caller hangs on a dead peer.
//!
//! The session is transport-agnostic and clock-injectable ([`Clock`]), so
//! the deterministic fault testkit (`sieveplate-testkit`) drives it in
//! virtual time.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;

use crate::cap::Cap;

/// Export (capability) id, scoped to one session.
pub type ExportId = u64;
/// Question / answer (promise) id, scoped to one session.
pub type QuestionId = u64;

/// Default wall-clock limit on exported capabilities and promises.
pub const DEFAULT_EXPORT_TTL: Duration = Duration::from_secs(15 * 60);

/// Typed session errors. Every rejection path is explicit — nothing is
/// silently dropped.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SessionError {
    #[error("session lost: {0}")]
    Lost(String),
    #[error("unknown promise id {0}")]
    UnknownPromise(QuestionId),
    #[error("promise {0} already resolved")]
    AlreadyResolved(QuestionId),
    #[error("promise or export {0} expired (wall-clock limit)")]
    Expired(u64),
    #[error("export {0} was disposed")]
    Disposed(ExportId),
    #[error("unknown export {0}")]
    UnknownExport(ExportId),
    #[error("duplicate or replayed frame seq {0}")]
    Duplicate(u64),
    #[error("call failed: {0}")]
    Failed(String),
}

/// Time source in milliseconds. Real sessions use [`SystemClock`]; the
/// testkit and unit tests use [`ManualClock`].
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

/// Wall clock.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        crate::timer::now_ms() as u64
    }
}

/// Manually advanced clock (virtual time).
#[derive(Debug, Default, Clone)]
pub struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
    pub fn new(start_ms: u64) -> Self {
        ManualClock(Arc::new(AtomicU64::new(start_ms)))
    }
    pub fn advance(&self, d: Duration) {
        self.0.fetch_add(d.as_millis() as u64, Ordering::SeqCst);
    }
    pub fn set(&self, ms: u64) {
        self.0.store(ms, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// Session configuration.
#[derive(Debug, Clone)]
pub struct SessionConfig {
    /// Wall-clock limit on exported capabilities and outstanding promises.
    pub export_ttl: Duration,
    /// How many resolved question ids to remember for duplicate detection.
    pub resolved_window: usize,
}

impl Default for SessionConfig {
    fn default() -> Self {
        SessionConfig {
            export_ttl: DEFAULT_EXPORT_TTL,
            resolved_window: 65_536,
        }
    }
}

/// Outcome delivered to a question's waiter.
pub type SessionResult = Result<Vec<u8>, SessionError>;

/// A call queued on a promise (pipelining): fired by the caller of
/// [`CapSession::on_return`] / [`CapSession::answer`] once the promise
/// resolves successfully.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipedCall {
    pub method: String,
    pub payload: Vec<u8>,
    /// Question that the pipelined call's own result resolves.
    pub resolves: Option<QuestionId>,
}

#[derive(Debug)]
enum ExportSlot {
    Live {
        cap: Cap,
        deadline_ms: u64,
        /// Root export this one was dup()ed from (itself for roots).
        root: ExportId,
    },
    Disposed,
    Expired,
}

struct Question {
    deadline_ms: u64,
    waiter: Option<oneshot::Sender<SessionResult>>,
    piped: Vec<PipedCall>,
}

enum Answer {
    Pending {
        deadline_ms: u64,
        piped: Vec<PipedCall>,
    },
    Done(Result<Vec<u8>, String>),
}

/// One side of a capability session with one peer.
pub struct CapSession {
    pub local: String,
    pub peer: String,
    cfg: SessionConfig,
    clock: Arc<dyn Clock>,
    lost: Option<String>,
    next_export: ExportId,
    next_question: QuestionId,
    next_out_seq: u64,
    /// Inbound sequence numbers: everything `< in_floor` was seen, plus the
    /// out-of-order ones in `in_seen`.
    in_floor: u64,
    in_seen: BTreeSet<u64>,
    exports: HashMap<ExportId, ExportSlot>,
    questions: HashMap<QuestionId, Question>,
    resolved: HashMap<QuestionId, ()>,
    resolved_order: VecDeque<QuestionId>,
    answers: HashMap<QuestionId, Answer>,
}

impl CapSession {
    pub fn new(local: impl Into<String>, peer: impl Into<String>, cfg: SessionConfig) -> Self {
        Self::with_clock(local, peer, cfg, Arc::new(SystemClock))
    }

    pub fn with_clock(
        local: impl Into<String>,
        peer: impl Into<String>,
        cfg: SessionConfig,
        clock: Arc<dyn Clock>,
    ) -> Self {
        CapSession {
            local: local.into(),
            peer: peer.into(),
            cfg,
            clock,
            lost: None,
            next_export: 1,
            next_question: 1,
            next_out_seq: 1,
            in_floor: 1,
            in_seen: BTreeSet::new(),
            exports: HashMap::new(),
            questions: HashMap::new(),
            resolved: HashMap::new(),
            resolved_order: VecDeque::new(),
            answers: HashMap::new(),
        }
    }

    fn deadline(&self) -> u64 {
        self.clock
            .now_ms()
            .saturating_add(self.cfg.export_ttl.as_millis() as u64)
    }

    fn check_alive(&self) -> Result<(), SessionError> {
        match &self.lost {
            Some(r) => Err(SessionError::Lost(r.clone())),
            None => Ok(()),
        }
    }

    pub fn is_lost(&self) -> bool {
        self.lost.is_some()
    }

    // ---- sequencing -----------------------------------------------------

    /// Sequence number for the next outbound frame.
    pub fn next_seq(&mut self) -> u64 {
        let s = self.next_out_seq;
        self.next_out_seq += 1;
        s
    }

    /// Accept an inbound frame's sequence number exactly once. Duplicates
    /// and replays (including frames older than the contiguous floor) are
    /// rejected with [`SessionError::Duplicate`].
    pub fn accept_seq(&mut self, seq: u64) -> Result<(), SessionError> {
        self.check_alive()?;
        if seq < self.in_floor || self.in_seen.contains(&seq) {
            return Err(SessionError::Duplicate(seq));
        }
        self.in_seen.insert(seq);
        while self.in_seen.remove(&self.in_floor) {
            self.in_floor += 1;
        }
        Ok(())
    }

    // ---- exports (capabilities handed to the peer) ----------------------

    /// Export a capability to the peer. Expires after `export_ttl`.
    pub fn export(&mut self, cap: Cap) -> Result<ExportId, SessionError> {
        self.check_alive()?;
        let id = self.next_export;
        self.next_export += 1;
        let deadline_ms = self.deadline();
        self.exports.insert(
            id,
            ExportSlot::Live {
                cap,
                deadline_ms,
                root: id,
            },
        );
        Ok(id)
    }

    /// Duplicate an export: an independent handle (disposing one leaves
    /// the other usable) sharing the original's deadline.
    pub fn dup(&mut self, id: ExportId) -> Result<ExportId, SessionError> {
        let (cap, deadline_ms, root) = match self.lookup_slot(id)? {
            ExportSlot::Live {
                cap,
                deadline_ms,
                root,
            } => (cap.clone(), *deadline_ms, *root),
            _ => unreachable!("lookup_slot returns live slots only"),
        };
        let new = self.next_export;
        self.next_export += 1;
        self.exports.insert(
            new,
            ExportSlot::Live {
                cap,
                deadline_ms,
                root,
            },
        );
        Ok(new)
    }

    /// Dispose an export. Using it afterwards yields
    /// [`SessionError::Disposed`]; disposing twice is an error too.
    pub fn dispose(&mut self, id: ExportId) -> Result<(), SessionError> {
        self.lookup_slot(id)?;
        self.exports.insert(id, ExportSlot::Disposed);
        Ok(())
    }

    fn lookup_slot(&mut self, id: ExportId) -> Result<&ExportSlot, SessionError> {
        self.check_alive()?;
        let now = self.clock.now_ms();
        let expired = matches!(
            self.exports.get(&id),
            Some(ExportSlot::Live { deadline_ms, .. }) if now >= *deadline_ms
        );
        if expired {
            self.exports.insert(id, ExportSlot::Expired);
        }
        match self.exports.get(&id) {
            None => Err(SessionError::UnknownExport(id)),
            Some(ExportSlot::Disposed) => Err(SessionError::Disposed(id)),
            Some(ExportSlot::Expired) => Err(SessionError::Expired(id)),
            Some(s @ ExportSlot::Live { .. }) => Ok(s),
        }
    }

    /// Resolve an export id received from the peer to the capability it
    /// names — the authority check for every inbound call.
    pub fn resolve_export(&mut self, id: ExportId) -> Result<Cap, SessionError> {
        match self.lookup_slot(id)? {
            ExportSlot::Live { cap, .. } => Ok(cap.clone()),
            _ => unreachable!(),
        }
    }

    /// Live export count (diagnostics/tests).
    pub fn live_exports(&self) -> usize {
        self.exports
            .values()
            .filter(|s| matches!(s, ExportSlot::Live { .. }))
            .count()
    }

    // ---- questions (promises we wait on) --------------------------------

    /// Open a question. The receiver yields exactly one outcome: the
    /// return, an expiry, or session loss.
    pub fn ask(&mut self) -> (QuestionId, oneshot::Receiver<SessionResult>) {
        let (tx, rx) = oneshot::channel();
        let qid = self.next_question;
        self.next_question += 1;
        if let Some(r) = &self.lost {
            let _ = tx.send(Err(SessionError::Lost(r.clone())));
            return (qid, rx);
        }
        let deadline_ms = self.deadline();
        self.questions.insert(
            qid,
            Question {
                deadline_ms,
                waiter: Some(tx),
                piped: Vec::new(),
            },
        );
        (qid, rx)
    }

    /// Queue a call on an outstanding question's result (local-side
    /// pipelining). Fails for unknown or already-resolved questions.
    pub fn pipe(&mut self, qid: QuestionId, call: PipedCall) -> Result<(), SessionError> {
        self.check_alive()?;
        if self.resolved.contains_key(&qid) {
            return Err(SessionError::AlreadyResolved(qid));
        }
        match self.questions.get_mut(&qid) {
            Some(q) => {
                q.piped.push(call);
                Ok(())
            }
            None => Err(SessionError::UnknownPromise(qid)),
        }
    }

    /// A `Return` frame from the peer. Exactly once: the frame's `seq` must
    /// be new, and `qid` must name a question that is still outstanding.
    /// On success the waiter fires and the pipelined calls are returned
    /// for the caller to send.
    pub fn on_return(
        &mut self,
        seq: u64,
        qid: QuestionId,
        result: Result<Vec<u8>, String>,
    ) -> Result<Vec<PipedCall>, SessionError> {
        self.accept_seq(seq)?;
        self.settle_question(qid, result.map_err(SessionError::Failed))
    }

    fn settle_question(
        &mut self,
        qid: QuestionId,
        outcome: SessionResult,
    ) -> Result<Vec<PipedCall>, SessionError> {
        if self.resolved.contains_key(&qid) {
            return Err(SessionError::AlreadyResolved(qid));
        }
        let Some(mut q) = self.questions.remove(&qid) else {
            return Err(SessionError::UnknownPromise(qid));
        };
        self.remember_resolved(qid);
        let ok = outcome.is_ok();
        if let Some(w) = q.waiter.take() {
            let _ = w.send(outcome);
        }
        Ok(if ok { q.piped } else { Vec::new() })
    }

    fn remember_resolved(&mut self, qid: QuestionId) {
        self.resolved.insert(qid, ());
        self.resolved_order.push_back(qid);
        while self.resolved_order.len() > self.cfg.resolved_window {
            if let Some(old) = self.resolved_order.pop_front() {
                self.resolved.remove(&old);
            }
        }
    }

    /// Outstanding question count.
    pub fn outstanding(&self) -> usize {
        self.questions.len()
    }

    // ---- answers (promises the peer waits on) ---------------------------

    /// The peer asked question `qid` (inbound `Call` frame with `seq`).
    /// Registers a pending answer; duplicate calls are rejected.
    pub fn on_call(&mut self, seq: u64, qid: QuestionId) -> Result<(), SessionError> {
        self.accept_seq(seq)?;
        if self.answers.contains_key(&qid) {
            return Err(SessionError::Duplicate(seq));
        }
        let deadline_ms = self.deadline();
        self.answers.insert(
            qid,
            Answer::Pending {
                deadline_ms,
                piped: Vec::new(),
            },
        );
        Ok(())
    }

    /// Is there an answer slot (pending or done) for `qid`?
    pub fn knows_answer(&self, qid: QuestionId) -> bool {
        self.answers.contains_key(&qid)
    }

    /// Open a pending answer slot for a call executed locally on the
    /// peer's behalf (a pipelined call's own result). Idempotent.
    pub fn open_answer(&mut self, qid: QuestionId) {
        let deadline_ms = self.deadline();
        self.answers.entry(qid).or_insert(Answer::Pending {
            deadline_ms,
            piped: Vec::new(),
        });
    }

    /// The peer pipelined a call onto answer `qid` (which it has not seen
    /// resolve yet). If the answer is already done the call is returned
    /// for immediate execution (`Ok(Some)`), else queued (`Ok(None)`).
    pub fn on_pipelined_call(
        &mut self,
        seq: u64,
        target: QuestionId,
        call: PipedCall,
    ) -> Result<Option<(Vec<u8>, PipedCall)>, SessionError> {
        self.accept_seq(seq)?;
        match self.answers.get_mut(&target) {
            None => Err(SessionError::UnknownPromise(target)),
            Some(Answer::Pending { piped, .. }) => {
                piped.push(call);
                Ok(None)
            }
            Some(Answer::Done(Ok(v))) => Ok(Some((v.clone(), call))),
            Some(Answer::Done(Err(e))) => Err(SessionError::Failed(e.clone())),
        }
    }

    /// Produce the answer for `qid` exactly once. Returns the calls that
    /// were pipelined onto it (with the resolved value) for execution.
    pub fn answer(
        &mut self,
        qid: QuestionId,
        result: Result<Vec<u8>, String>,
    ) -> Result<Vec<PipedCall>, SessionError> {
        self.check_alive()?;
        match self.answers.get_mut(&qid) {
            None => Err(SessionError::UnknownPromise(qid)),
            Some(Answer::Done(_)) => Err(SessionError::AlreadyResolved(qid)),
            Some(a @ Answer::Pending { .. }) => {
                let ok = result.is_ok();
                let prev = std::mem::replace(a, Answer::Done(result));
                match prev {
                    Answer::Pending { piped, .. } if ok => Ok(piped),
                    _ => Ok(Vec::new()),
                }
            }
        }
    }

    /// The peer released answer `qid` (finish): forget it.
    pub fn finish(&mut self, qid: QuestionId) {
        self.answers.remove(&qid);
    }

    // ---- expiry and loss ------------------------------------------------

    /// Break everything past the wall-clock limit: exports become
    /// [`SessionError::Expired`], outstanding questions fail with it, and
    /// pending answers are dropped. Returns how many items were broken.
    pub fn expire(&mut self) -> usize {
        let now = self.clock.now_ms();
        let mut n = 0;
        for slot in self.exports.values_mut() {
            if matches!(slot, ExportSlot::Live { deadline_ms, .. } if now >= *deadline_ms) {
                *slot = ExportSlot::Expired;
                n += 1;
            }
        }
        let dead: Vec<QuestionId> = self
            .questions
            .iter()
            .filter(|(_, q)| now >= q.deadline_ms)
            .map(|(id, _)| *id)
            .collect();
        for qid in dead {
            let _ = self.settle_question(qid, Err(SessionError::Expired(qid)));
            n += 1;
        }
        let before = self.answers.len();
        self.answers.retain(
            |_, a| !matches!(a, Answer::Pending { deadline_ms, .. } if now >= *deadline_ms),
        );
        n + (before - self.answers.len())
    }

    /// The transport died (link EOF, crash, handshake failure): fail every
    /// waiting question at once with [`SessionError::Lost`]. Subsequent
    /// operations fail fast. Returns how many waiters were failed.
    pub fn lose(&mut self, reason: impl Into<String>) -> usize {
        let reason = reason.into();
        self.lost = Some(reason.clone());
        let qids: Vec<QuestionId> = self.questions.keys().copied().collect();
        let n = qids.len();
        for qid in qids {
            if let Some(mut q) = self.questions.remove(&qid) {
                if let Some(w) = q.waiter.take() {
                    let _ = w.send(Err(SessionError::Lost(reason.clone())));
                }
            }
        }
        self.answers.clear();
        for slot in self.exports.values_mut() {
            if matches!(slot, ExportSlot::Live { .. }) {
                *slot = ExportSlot::Expired;
            }
        }
        n
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cap::Rights;
    use crate::port::Port;

    fn sess() -> (CapSession, ManualClock) {
        let clock = ManualClock::new(1_000);
        let s = CapSession::with_clock("a", "b", SessionConfig::default(), Arc::new(clock.clone()));
        (s, clock)
    }

    fn cap() -> Cap {
        Cap {
            target: Port::new("a", "core", "counter"),
            rights: Rights::all(),
        }
    }

    #[test]
    fn capsession_seq_exactly_once() {
        let (mut s, _) = sess();
        s.accept_seq(1).unwrap();
        s.accept_seq(3).unwrap();
        assert_eq!(s.accept_seq(1), Err(SessionError::Duplicate(1)));
        assert_eq!(s.accept_seq(3), Err(SessionError::Duplicate(3)));
        s.accept_seq(2).unwrap();
        assert_eq!(s.accept_seq(2), Err(SessionError::Duplicate(2)));
        s.accept_seq(4).unwrap();
    }

    #[tokio::test]
    async fn capsession_return_unknown_or_resolved_rejected() {
        let (mut s, _) = sess();
        let (q, rx) = s.ask();
        assert_eq!(
            s.on_return(1, 999, Ok(vec![])),
            Err(SessionError::UnknownPromise(999))
        );
        s.on_return(2, q, Ok(b"v".to_vec())).unwrap();
        assert_eq!(rx.await.unwrap().unwrap(), b"v");
        // Same promise, fresh seq: still rejected (already resolved).
        assert_eq!(
            s.on_return(3, q, Ok(b"evil".to_vec())),
            Err(SessionError::AlreadyResolved(q))
        );
        // Replayed frame: rejected on seq before touching the promise.
        assert_eq!(
            s.on_return(2, q, Ok(vec![])),
            Err(SessionError::Duplicate(2))
        );
    }

    #[test]
    fn capsession_dispose_and_dup() {
        let (mut s, _) = sess();
        let e = s.export(cap()).unwrap();
        let d = s.dup(e).unwrap();
        assert_ne!(e, d);
        s.dispose(e).unwrap();
        assert_eq!(s.resolve_export(e), Err(SessionError::Disposed(e)));
        assert_eq!(s.dispose(e), Err(SessionError::Disposed(e)));
        // The dup is independent.
        assert!(s.resolve_export(d).is_ok());
        assert_eq!(s.dup(e), Err(SessionError::Disposed(e)));
    }

    #[tokio::test]
    async fn capsession_wall_clock_limit_breaks_exports_and_promises() {
        let (mut s, clock) = sess();
        let e = s.export(cap()).unwrap();
        let (q, rx) = s.ask();
        clock.advance(DEFAULT_EXPORT_TTL - Duration::from_millis(1));
        assert!(s.resolve_export(e).is_ok());
        // A dup made late does not outlive the original.
        let d = s.dup(e).unwrap();
        clock.advance(Duration::from_millis(1));
        assert_eq!(s.resolve_export(e), Err(SessionError::Expired(e)));
        assert_eq!(s.resolve_export(d), Err(SessionError::Expired(d)));
        assert!(s.expire() >= 1);
        assert_eq!(rx.await.unwrap(), Err(SessionError::Expired(q)));
        assert_eq!(
            s.on_return(1, q, Ok(vec![])),
            Err(SessionError::AlreadyResolved(q))
        );
    }

    #[tokio::test]
    async fn capsession_custom_ttl() {
        let clock = ManualClock::new(0);
        let mut s = CapSession::with_clock(
            "a",
            "b",
            SessionConfig {
                export_ttl: Duration::from_secs(2),
                ..Default::default()
            },
            Arc::new(clock.clone()),
        );
        let e = s.export(cap()).unwrap();
        clock.advance(Duration::from_secs(2));
        assert_eq!(s.resolve_export(e), Err(SessionError::Expired(e)));
    }

    #[tokio::test]
    async fn capsession_loss_fails_all_waiters_promptly() {
        let (mut s, _) = sess();
        let rxs: Vec<_> = (0..10).map(|_| s.ask().1).collect();
        assert_eq!(s.lose("link EOF"), 10);
        for rx in rxs {
            let r = tokio::time::timeout(Duration::from_millis(50), rx)
                .await
                .expect("no hang")
                .unwrap();
            assert_eq!(r, Err(SessionError::Lost("link EOF".into())));
        }
        // New questions fail immediately too.
        let (_, rx) = s.ask();
        assert!(matches!(rx.await.unwrap(), Err(SessionError::Lost(_))));
    }

    #[test]
    fn capsession_pipelined_answer_releases_queued_calls() {
        let (mut s, _) = sess();
        s.on_call(1, 7).unwrap();
        let call = PipedCall {
            method: "add".into(),
            payload: vec![1],
            resolves: Some(8),
        };
        assert_eq!(s.on_pipelined_call(2, 7, call.clone()).unwrap(), None);
        let released = s.answer(7, Ok(b"cap".to_vec())).unwrap();
        assert_eq!(released, vec![call.clone()]);
        assert_eq!(
            s.answer(7, Ok(vec![])),
            Err(SessionError::AlreadyResolved(7))
        );
        // Late pipelined call on a done answer runs immediately.
        let r = s.on_pipelined_call(3, 7, call.clone()).unwrap();
        assert_eq!(r, Some((b"cap".to_vec(), call)));
    }
}
