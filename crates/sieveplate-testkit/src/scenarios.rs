//! Rehearsal scenarios. Each is a pure function of its seed.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use sieveplate_core::session::{CapSession, ManualClock, PipedCall, SessionConfig, SessionError};
use sieveplate_core::{
    TransactionCoordinator, TransactionParticipant, TransactionPhase, TxVerdict,
};

use crate::{run, Faults, Mutation, Net, Rng, World};

/// Virtual-time budget per scenario.
const LIMIT: u64 = 60_000;

// ---------------------------------------------------------------------------
// 2PC + remote transaction inquiry (real coordinator ledger)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum TxMsg {
    Prepare,
    Vote(bool),
    Commit,
    Abort,
    Ack,
    Inquire,
    Verdict(TxVerdict),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PState {
    Idle,
    Prepared,
    Committed,
    Aborted,
}

struct Participant {
    state: PState,
    votes_yes: bool,
    /// Voted yes at some point (so an abort is a coordinated abort).
    voted_yes: bool,
    last_heard: u64,
}

struct TwoPc {
    ledger_path: std::path::PathBuf,
    coord: Option<TransactionCoordinator>,
    tx: String,
    /// Volatile coordinator state (lost on crash).
    yes: HashSet<usize>,
    acked: HashSet<usize>,
    started_at: u64,
    coord_down_until: Option<u64>,
    crash_at: Option<u64>,
    parts: Vec<Participant>,
    violation: Option<String>,
    rng: Rng,
    mutation: Mutation,
}

impl TwoPc {
    fn phase(&self) -> Option<TransactionPhase> {
        // A crashed coordinator's ledger is still on disk.
        match &self.coord {
            Some(c) => c.get(&self.tx).map(|t| t.phase),
            None => TransactionCoordinator::open(&self.ledger_path)
                .ok()
                .and_then(|c| c.get(&self.tx).map(|t| t.phase)),
        }
    }

    fn verdict(&self) -> TxVerdict {
        match self.phase() {
            Some(TransactionPhase::Committed) => TxVerdict::Committed,
            Some(TransactionPhase::Aborted) => TxVerdict::Aborted,
            Some(_) => TxVerdict::Pending,
            None => TxVerdict::Unknown,
        }
    }

    fn decide(&mut self, commit: bool) {
        let Some(c) = self.coord.as_mut() else { return };
        let r = if commit {
            c.commit(&self.tx, 1).map(|_| ())
        } else {
            c.abort(&self.tx).map(|_| ())
        };
        if let Err(e) = r {
            // Deciding twice the same way is fine; the other way is not.
            let phase = c.get(&self.tx).map(|t| t.phase);
            let ok = matches!(
                (commit, phase),
                (true, Some(TransactionPhase::Committed))
                    | (false, Some(TransactionPhase::Aborted))
            );
            if !ok {
                self.violation = Some(format!("coordinator decision failed: {e}"));
            }
        }
    }
}

impl World for TwoPc {
    type M = TxMsg;

    fn deliver(&mut self, net: &mut Net<TxMsg>, from: usize, to: usize, m: TxMsg) {
        if to == 0 {
            if self.coord.is_none() {
                return;
            }
            match m {
                TxMsg::Vote(true) => {
                    self.yes.insert(from);
                }
                TxMsg::Vote(false) => self.decide(false),
                TxMsg::Ack => {
                    self.acked.insert(from);
                }
                TxMsg::Inquire
                    // Remote inquiry (SA-09: answered to participants only).
                    if (1..=self.parts.len()).contains(&from) => {
                        let v = self.verdict();
                        net.send(0, from, TxMsg::Verdict(v));
                    }
                _ => {}
            }
            return;
        }
        let now = net.now;
        let p = &mut self.parts[to - 1];
        p.last_heard = now;
        match m {
            TxMsg::Prepare => {
                if p.state == PState::Idle {
                    if p.votes_yes {
                        p.state = PState::Prepared;
                        p.voted_yes = true;
                    } else {
                        p.state = PState::Aborted;
                    }
                }
                let yes = matches!(p.state, PState::Prepared | PState::Committed);
                net.send(to, 0, TxMsg::Vote(yes));
            }
            TxMsg::Commit | TxMsg::Verdict(TxVerdict::Committed) => {
                match p.state {
                    PState::Prepared | PState::Committed => p.state = PState::Committed,
                    s => {
                        self.violation = Some(format!("participant {to} told COMMIT in {s:?}"));
                    }
                }
                if matches!(m, TxMsg::Commit) {
                    net.send(to, 0, TxMsg::Ack);
                }
            }
            TxMsg::Abort
            | TxMsg::Verdict(TxVerdict::Aborted)
            | TxMsg::Verdict(TxVerdict::Unknown) => {
                match p.state {
                    PState::Committed => {
                        self.violation = Some(format!("participant {to} told ABORT after commit"));
                    }
                    _ => p.state = PState::Aborted,
                }
                if matches!(m, TxMsg::Abort) {
                    net.send(to, 0, TxMsg::Ack);
                }
            }
            _ => {}
        }
    }

    fn tick(&mut self, net: &mut Net<TxMsg>) {
        let now = net.now;
        // Coordinator crash / restart (ledger reopened from disk).
        if self.crash_at.is_some_and(|t| now >= t) && self.coord.is_some() {
            self.coord = None;
            self.yes.clear();
            self.acked.clear();
            self.coord_down_until = Some(now + self.rng.range(50, 400));
            self.crash_at = None;
            net.down[0] = true;
        }
        if let Some(t) = self.coord_down_until {
            if now >= t {
                let mut c = match TransactionCoordinator::open(&self.ledger_path) {
                    Ok(c) => c,
                    Err(e) => {
                        self.violation = Some(format!("ledger reopen: {e}"));
                        return;
                    }
                };
                // Host recovery rule: in-doubt transactions abort.
                for tx in c.recover() {
                    let _ = c.abort(&tx.id);
                }
                self.coord = Some(c);
                self.coord_down_until = None;
                net.down[0] = false;
            }
        }
        if let Some(_c) = self.coord.as_ref() {
            match self.phase() {
                Some(TransactionPhase::Prepared) | Some(TransactionPhase::Preparing) => {
                    if self.yes.len() == self.parts.len() {
                        self.decide(true);
                    } else if now - self.started_at > 800 {
                        self.decide(false);
                    } else {
                        for i in 1..=self.parts.len() {
                            if !self.yes.contains(&i) {
                                net.send(0, i, TxMsg::Prepare);
                            }
                        }
                    }
                }
                Some(TransactionPhase::Committed) | Some(TransactionPhase::Aborted) => {
                    let m = if self.phase() == Some(TransactionPhase::Committed) {
                        TxMsg::Commit
                    } else {
                        TxMsg::Abort
                    };
                    if now.is_multiple_of(50) {
                        for i in 1..=self.parts.len() {
                            if !self.acked.contains(&i) {
                                net.send(0, i, m.clone());
                            }
                        }
                    }
                }
                None => {}
            }
        }
        // Planted bug: in-doubt participants presume commit instead of asking.
        if self.mutation == Mutation::PresumeCommit {
            for p in self.parts.iter_mut() {
                if p.state == PState::Prepared && now.saturating_sub(p.last_heard) > 100 {
                    p.state = PState::Committed;
                }
            }
        }
        // In-doubt participants ask the coordinator (remote inquiry).
        for (i, p) in self.parts.iter().enumerate() {
            if p.state == PState::Prepared
                && now.saturating_sub(p.last_heard) > 100
                && now.is_multiple_of(30)
            {
                net.send(i + 1, 0, TxMsg::Inquire);
            }
        }
    }

    fn check_safety(&self) -> Result<(), String> {
        if let Some(v) = &self.violation {
            return Err(v.clone());
        }
        let committed = self.parts.iter().any(|p| p.state == PState::Committed);
        let aborted_after_yes = self
            .parts
            .iter()
            .any(|p| p.state == PState::Aborted && p.voted_yes);
        if committed && aborted_after_yes {
            return Err("atomicity: one participant committed, another aborted".into());
        }
        if committed && self.phase() != Some(TransactionPhase::Committed) {
            return Err("participant committed without a durable COMMIT decision".into());
        }
        Ok(())
    }

    fn done(&self) -> bool {
        let phase = self.phase();
        let want = match phase {
            Some(TransactionPhase::Committed) => PState::Committed,
            Some(TransactionPhase::Aborted) => PState::Aborted,
            _ => return false,
        };
        self.coord.is_some() && self.parts.iter().all(|p| p.state == want)
    }
}

/// 2PC with lossy links, partitions, a coordinator crash and participant
/// in-doubt resolution by remote inquiry. Uses the real coordinator ledger.
pub fn two_phase_commit(
    seed: u64,
    scratch: &std::path::Path,
    mutation: Mutation,
) -> Result<(), String> {
    let mut rng = Rng::new(seed ^ 0x2bc);
    let n = rng.range(2, 4) as usize;
    let dir = scratch.join(format!("2pc-{seed}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let ledger_path = dir.join("transactions.json");
    let mut coord = TransactionCoordinator::open(&ledger_path).map_err(|e| e.to_string())?;
    let parts_spec: Vec<TransactionParticipant> = (1..=n)
        .map(|i| TransactionParticipant {
            port: format!("h{i}/core/c"),
            rollback_hash: "0".repeat(64),
        })
        .collect();
    let tx = coord
        .begin(format!("k{seed}"), parts_spec)
        .map_err(|e| e.to_string())?;
    coord.prepare(&tx.id).map_err(|e| e.to_string())?;
    let parts = (0..n)
        .map(|_| Participant {
            state: PState::Idle,
            votes_yes: rng.chance(0.85),
            voted_yes: false,
            last_heard: 0,
        })
        .collect();
    let faults = Faults::random(&mut rng, n + 1);
    let crash_at = if rng.chance(0.4) {
        Some(rng.range(0, 1_000))
    } else {
        None
    };
    let mut w = TwoPc {
        ledger_path,
        coord: Some(coord),
        tx: tx.id,
        yes: HashSet::new(),
        acked: HashSet::new(),
        started_at: 0,
        coord_down_until: None,
        crash_at,
        parts,
        violation: None,
        rng: Rng::new(seed ^ 0xc0),
        mutation,
    };
    let mut net = Net::new(n + 1, rng, faults);
    let r = run(&mut w, &mut net, LIMIT);
    let _ = std::fs::remove_dir_all(&dir);
    r
}

// ---------------------------------------------------------------------------
// Relay dedup: at-least-once outbox + receiver idempotency keys
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum RelayMsg {
    Deliver { key: String, val: u64 },
    Ack { key: String },
}

struct Relay {
    /// Durable outbox (committed sends) and durable delivered marks.
    outbox: Vec<(String, u64)>,
    marked: HashSet<String>,
    /// Volatile pending set (rebuilt from outbox − marked on restart).
    pending: HashSet<String>,
    /// Receiver: durable applied keys (turn.ok `dk`) + applied values.
    seen: HashSet<String>,
    applied: HashMap<String, u32>,
    crash_p: f64,
    lose_mark_p: f64,
    rng: Rng,
    mutation: Mutation,
}

impl World for Relay {
    type M = RelayMsg;

    fn deliver(&mut self, net: &mut Net<RelayMsg>, _from: usize, to: usize, m: RelayMsg) {
        match (to, m) {
            (1, RelayMsg::Deliver { key, val }) => {
                let fresh = self.seen.insert(key.clone());
                if fresh || self.mutation == Mutation::NoDedup {
                    *self.applied.entry(key.clone()).or_default() += 1;
                    let want = self.outbox.iter().find(|(k, _)| *k == key).map(|x| x.1);
                    if want != Some(val) {
                        self.applied.insert(key.clone(), u32::MAX);
                    }
                }
                net.send(1, 0, RelayMsg::Ack { key });
            }
            (0, RelayMsg::Ack { key })
                if self.pending.remove(&key) && !self.rng.chance(self.lose_mark_p) =>
            {
                self.marked.insert(key);
            }
            _ => {}
        }
    }

    fn tick(&mut self, net: &mut Net<RelayMsg>) {
        if self.rng.chance(self.crash_p) {
            // Sender restart: recover pending from the durable log.
            self.pending = self
                .outbox
                .iter()
                .map(|(k, _)| k.clone())
                .filter(|k| !self.marked.contains(k))
                .collect();
        }
        if net.now.is_multiple_of(30) {
            let mut keys: Vec<_> = self.pending.iter().cloned().collect();
            keys.sort();
            for k in keys {
                let val = self
                    .outbox
                    .iter()
                    .find(|(x, _)| *x == k)
                    .map(|x| x.1)
                    .unwrap_or(0);
                net.send(0, 1, RelayMsg::Deliver { key: k, val });
            }
        }
    }

    fn check_safety(&self) -> Result<(), String> {
        match self.applied.iter().find(|(_, n)| **n > 1) {
            Some((k, n)) => Err(format!("key {k} applied {n} times")),
            None => Ok(()),
        }
    }

    fn done(&self) -> bool {
        self.outbox
            .iter()
            .all(|(k, _)| self.applied.get(k) == Some(&1))
            && self.pending.is_empty()
    }
}

pub fn relay_dedup(seed: u64, mutation: Mutation) -> Result<(), String> {
    let mut rng = Rng::new(seed ^ 0x7e1a);
    let k = rng.range(1, 30);
    let outbox: Vec<(String, u64)> = (0..k)
        .map(|i| (format!("h0/core/{seed:x}/{i}"), i))
        .collect();
    let pending = outbox.iter().map(|(k, _)| k.clone()).collect();
    let faults = Faults::random(&mut rng, 2);
    let mut w = Relay {
        outbox,
        marked: HashSet::new(),
        pending,
        seen: HashSet::new(),
        applied: HashMap::new(),
        crash_p: rng.range(0, 5) as f64 / 100.0,
        lose_mark_p: rng.range(0, 30) as f64 / 100.0,
        rng: Rng::new(seed ^ 0x51),
        mutation,
    };
    let mut net = Net::new(2, rng, faults);
    run(&mut w, &mut net, LIMIT)
}

// ---------------------------------------------------------------------------
// Replication: leader → replicas, hash-verified, quorum, rogue sender
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum RepMsg {
    Put {
        leader: usize,
        version: u32,
        hash: String,
        bytes: Vec<u8>,
    },
    Ack {
        version: u32,
        hash: String,
    },
}

struct Replication {
    versions: Vec<(String, Vec<u8>)>,
    shipped: usize,
    acks: HashMap<u32, HashSet<usize>>,
    quorum: usize,
    quorum_reached: HashSet<u32>,
    /// Replica id → (version, hash, bytes) held.
    held: HashMap<usize, (u32, String, Vec<u8>)>,
    replicas: Vec<usize>,
    rogue: usize,
    corrupt_p: f64,
    rng: Rng,
    mutation: Mutation,
}

impl World for Replication {
    type M = RepMsg;

    fn deliver(&mut self, net: &mut Net<RepMsg>, from: usize, to: usize, m: RepMsg) {
        match m {
            RepMsg::Put {
                leader,
                version,
                hash,
                bytes,
            } if self.replicas.contains(&to) => {
                // SA-09: only the configured source, naming itself leader.
                if from != 0 || leader != from {
                    return;
                }
                // Content addressing is the integrity check.
                if self.mutation != Mutation::NoHashCheck
                    && sieveplate_store::content_hash(&bytes) != hash
                {
                    return;
                }
                let cur = self.held.get(&to).map(|h| h.0).unwrap_or(0);
                if version > cur {
                    self.held.insert(to, (version, hash.clone(), bytes));
                }
                let (v, h, _) = self.held.get(&to).cloned().unwrap_or_default();
                net.send(
                    to,
                    0,
                    RepMsg::Ack {
                        version: v,
                        hash: h,
                    },
                );
            }
            RepMsg::Ack { version, hash } if to == 0 => {
                // An ack for version v certifies every version <= v.
                for v in 1..=version {
                    let want = &self.versions[(v - 1) as usize].0;
                    if v == version && *want != hash {
                        return;
                    }
                    self.acks.entry(v).or_default().insert(from);
                    if self.acks[&v].len() >= self.quorum {
                        self.quorum_reached.insert(v);
                    }
                }
            }
            _ => {}
        }
    }

    fn tick(&mut self, net: &mut Net<RepMsg>) {
        if self.shipped < self.versions.len() && self.rng.chance(0.2) {
            self.shipped += 1;
        }
        if net.now.is_multiple_of(40) && self.shipped > 0 {
            let v = self.shipped as u32;
            let (hash, bytes) = self.versions[self.shipped - 1].clone();
            for &r in &self.replicas.clone() {
                let mut b = bytes.clone();
                if self.rng.chance(self.corrupt_p) && !b.is_empty() {
                    let i = self.rng.range(0, b.len() as u64 - 1) as usize;
                    b[i] ^= 0x40;
                }
                net.send(
                    0,
                    r,
                    RepMsg::Put {
                        leader: 0,
                        version: v,
                        hash: hash.clone(),
                        bytes: b,
                    },
                );
                // A rogue peer forges a bundle claiming to be the leader.
                if self.rng.chance(0.1) {
                    let evil = b"rogue".to_vec();
                    net.send(
                        self.rogue,
                        r,
                        RepMsg::Put {
                            leader: 0,
                            version: v + 100,
                            hash: sieveplate_store::content_hash(&evil),
                            bytes: evil,
                        },
                    );
                }
            }
        }
    }

    fn check_safety(&self) -> Result<(), String> {
        for (r, (v, h, b)) in &self.held {
            if sieveplate_store::content_hash(b) != *h {
                return Err(format!("replica {r} holds bytes not matching hash"));
            }
            if *v as usize > self.versions.len() || self.versions[(*v - 1) as usize].0 != *h {
                return Err(format!(
                    "replica {r} holds a version the leader never shipped"
                ));
            }
        }
        for v in &self.quorum_reached {
            let holders = self.held.values().filter(|(hv, _, _)| hv >= v).count();
            if holders < self.quorum {
                return Err(format!(
                    "quorum declared for v{v} but only {holders} replicas hold it"
                ));
            }
        }
        Ok(())
    }

    fn done(&self) -> bool {
        let last = self.versions.len() as u32;
        self.shipped == self.versions.len()
            && self.quorum_reached.contains(&last)
            && self
                .replicas
                .iter()
                .all(|r| self.held.get(r).map(|h| h.0) == Some(last))
    }
}

pub fn replication(seed: u64, mutation: Mutation) -> Result<(), String> {
    let mut rng = Rng::new(seed ^ 0x4e9);
    let r = rng.range(2, 4) as usize;
    let nv = rng.range(1, 6);
    let versions = (1..=nv)
        .map(|v| {
            let b = format!("state-{seed}-{v}").into_bytes();
            (sieveplate_store::content_hash(&b), b)
        })
        .collect();
    let faults = Faults::random(&mut rng, r + 2);
    let mut w = Replication {
        versions,
        shipped: 0,
        acks: HashMap::new(),
        quorum: r / 2 + 1,
        quorum_reached: HashSet::new(),
        held: HashMap::new(),
        replicas: (1..=r).collect(),
        rogue: r + 1,
        corrupt_p: rng.range(0, 20) as f64 / 100.0,
        rng: Rng::new(seed ^ 0x99),
        mutation,
    };
    let mut net = Net::new(r + 2, rng, faults);
    run(&mut w, &mut net, LIMIT)
}

// ---------------------------------------------------------------------------
// Capability session: exactly-once, pipelining, loss (real CapSession)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum CapMsg {
    Call { seq: u64, qid: u64, arg: u64 },
    Pipe { seq: u64, target: u64, qid: u64 },
    Return { seq: u64, qid: u64, val: u64 },
}

type Waiter = tokio::sync::oneshot::Receiver<Result<Vec<u8>, SessionError>>;

struct CapWorld {
    a: CapSession,
    b: CapSession,
    /// A: question → (receiver, outbound frame, resent verbatim on retry).
    waiting: HashMap<u64, (Waiter, CapMsg)>,
    outcomes: HashMap<u64, Result<u64, SessionError>>,
    /// B: returns already sent, by qid (re-sent on duplicate frames).
    b_returns: HashMap<u64, CapMsg>,
    b_values: HashMap<u64, u64>,
    /// B: executions per qid (must be exactly one).
    b_exec: HashMap<u64, u32>,
    /// B: pipes whose target call has not arrived yet (in-order layer).
    parked: Vec<CapMsg>,
    lose_at: Option<u64>,
    lost: bool,
    mutation: Mutation,
}

impl CapWorld {
    /// Execute answer `qid` exactly once; duplicates re-send the return.
    fn b_execute(&mut self, net: &mut Net<CapMsg>, qid: u64, val: u64) -> Vec<PipedCall> {
        let mut r = self.b.answer(qid, Ok(val.to_le_bytes().to_vec()));
        if self.mutation == Mutation::NoExactlyOnce
            && r.is_err()
            && self.b_returns.contains_key(&qid)
        {
            // Planted bug: re-execute duplicates instead of replaying.
            r = Ok(Vec::new());
        }
        match r {
            Ok(pipes) => {
                *self.b_exec.entry(qid).or_default() += 1;
                let seq = self.b.next_seq();
                let m = CapMsg::Return { seq, qid, val };
                self.b_returns.insert(qid, m.clone());
                self.b_values.insert(qid, val);
                net.send(1, 0, m);
                pipes
            }
            Err(_) => {
                if let Some(r) = self.b_returns.get(&qid).cloned() {
                    net.send(1, 0, r);
                }
                Vec::new()
            }
        }
    }

    fn b_pipe(&mut self, net: &mut Net<CapMsg>, seq: u64, target: u64, qid: u64) {
        if !self.b.knows_answer(target) {
            self.parked.push(CapMsg::Pipe { seq, target, qid });
            return;
        }
        let call = PipedCall {
            method: "inc".into(),
            payload: vec![],
            resolves: Some(qid),
        };
        match self.b.on_pipelined_call(seq, target, call) {
            Ok(Some(_)) => {
                let base = self.b_values.get(&target).copied().unwrap_or(0);
                self.b.open_answer(qid);
                self.b_execute(net, qid, base + 1);
            }
            Ok(None) => self.b.open_answer(qid),
            Err(_) => {
                if let Some(r) = self.b_returns.get(&qid).cloned() {
                    net.send(1, 0, r);
                }
            }
        }
    }

    fn collect(&mut self) {
        let qids: Vec<u64> = self.waiting.keys().copied().collect();
        for q in qids {
            let r = self.waiting.get_mut(&q).map(|w| w.0.try_recv());
            match r {
                Some(Ok(res)) => {
                    self.waiting.remove(&q);
                    let v = res.map(|b| u64::from_le_bytes(b[..8].try_into().unwrap_or([0; 8])));
                    self.outcomes.insert(q, v);
                }
                Some(Err(tokio::sync::oneshot::error::TryRecvError::Closed)) => {
                    self.waiting.remove(&q);
                    self.outcomes
                        .insert(q, Err(SessionError::Lost("waiter dropped".into())));
                }
                _ => {}
            }
        }
    }
}

impl World for CapWorld {
    type M = CapMsg;

    fn deliver(&mut self, net: &mut Net<CapMsg>, _from: usize, to: usize, m: CapMsg) {
        if to == 1 {
            match m {
                CapMsg::Call { seq, qid, arg } => match self.b.on_call(seq, qid) {
                    Err(_) if self.mutation == Mutation::NoExactlyOnce => {
                        self.b_execute(net, qid, arg * 2);
                    }
                    Ok(()) => {
                        let val = arg * 2;
                        for p in self.b_execute(net, qid, val) {
                            if let Some(next) = p.resolves {
                                self.b_execute(net, next, val + 1);
                            }
                        }
                        let parked = std::mem::take(&mut self.parked);
                        for pm in parked {
                            if let CapMsg::Pipe { seq, target, qid } = pm {
                                self.b_pipe(net, seq, target, qid);
                            }
                        }
                    }
                    Err(_) => {
                        if let Some(r) = self.b_returns.get(&qid).cloned() {
                            net.send(1, 0, r);
                        }
                    }
                },
                CapMsg::Pipe { seq, target, qid } => self.b_pipe(net, seq, target, qid),
                CapMsg::Return { .. } => {}
            }
        } else if let CapMsg::Return { seq, qid, val } = m {
            // Rejections (duplicate seq, already resolved, lost) are the
            // exactly-once guarantee working; nothing else may happen.
            if let Err(e) = self.a.on_return(seq, qid, Ok(val.to_le_bytes().to_vec())) {
                if !matches!(
                    e,
                    SessionError::Duplicate(_)
                        | SessionError::AlreadyResolved(_)
                        | SessionError::Lost(_)
                ) {
                    self.outcomes.insert(qid, Err(e));
                }
            }
            self.collect();
        }
    }

    fn tick(&mut self, net: &mut Net<CapMsg>) {
        if self.lose_at.is_some_and(|t| net.now >= t) && !self.lost {
            self.a.lose("link EOF (injected)");
            self.lost = true;
        }
        self.collect();
        if net.now.is_multiple_of(40) && !self.lost {
            let mut frames: Vec<(u64, CapMsg)> = self
                .waiting
                .iter()
                .map(|(q, (_, m))| (*q, m.clone()))
                .collect();
            frames.sort_by_key(|f| f.0);
            for (_, m) in frames {
                net.send(0, 1, m);
            }
        }
    }

    fn check_safety(&self) -> Result<(), String> {
        if let Some((q, n)) = self.b_exec.iter().find(|(_, n)| **n > 1) {
            return Err(format!("answer {q} executed {n} times"));
        }
        Ok(())
    }

    fn done(&self) -> bool {
        self.waiting.is_empty()
    }
}

pub fn cap_session(seed: u64, mutation: Mutation) -> Result<(), String> {
    let mut rng = Rng::new(seed ^ 0xca9);
    let clock = ManualClock::new(0);
    let cfg = SessionConfig::default();
    let mut a = CapSession::with_clock("a", "b", cfg.clone(), Arc::new(clock.clone()));
    let b = CapSession::with_clock("b", "a", cfg, Arc::new(clock));
    let n = rng.range(1, 20);
    let mut waiting = HashMap::new();
    let mut expect = HashMap::new();
    let mut first = Vec::new();
    for i in 0..n {
        let arg = rng.range(0, 1_000);
        let (q, rx) = a.ask();
        let seq = a.next_seq();
        let m = CapMsg::Call { seq, qid: q, arg };
        first.push(m.clone());
        waiting.insert(q, (rx, m));
        expect.insert(q, arg * 2);
        if i % 3 == 0 {
            // Pipelined call on the not-yet-returned answer.
            let (q2, rx2) = a.ask();
            let seq2 = a.next_seq();
            let m2 = CapMsg::Pipe {
                seq: seq2,
                target: q,
                qid: q2,
            };
            first.push(m2.clone());
            waiting.insert(q2, (rx2, m2));
            expect.insert(q2, arg * 2 + 1);
        }
    }
    let faults = Faults::random(&mut rng, 2);
    let lose_at = if rng.chance(0.2) {
        Some(rng.range(0, 2_000))
    } else {
        None
    };
    let mut w = CapWorld {
        a,
        b,
        waiting,
        outcomes: HashMap::new(),
        b_returns: HashMap::new(),
        b_values: HashMap::new(),
        b_exec: HashMap::new(),
        parked: Vec::new(),
        lose_at,
        lost: false,
        mutation,
    };
    let mut net = Net::new(2, rng, faults);
    for m in first {
        net.send(0, 1, m);
    }
    run(&mut w, &mut net, LIMIT)?;
    // Exactly one outcome per question: the right value, or a typed loss.
    for (q, want) in &expect {
        match w.outcomes.get(q) {
            Some(Ok(v)) if v == want => {}
            Some(Err(SessionError::Lost(_))) if w.lost => {}
            other => return Err(format!("question {q}: {other:?}, want {want}")),
        }
    }
    Ok(())
}
