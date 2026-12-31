//! Several `sieve kit run` hosts as one: a cluster of kit nodes.
//!
//! The cells are cells of a [`ClusterNode`], which sees to it that each has
//! one owner, that its saves survive that owner, and that they are shared
//! out. This module does the rest: it finds the node a message has to go to,
//! and it keeps the promises of [`super::runner`] while cells move.
//!
//! - **Who carries out what a cell asked for?** The node that has the cell.
//!   A turn's wishes are saved with its state, and begun once that save is
//!   acknowledged. A node that gets a cell from another begins what is still
//!   open in it, and the one that lost it stops ([`Net::owns`]). Before that
//!   it had asked for the cell to stay while an outside function was running,
//!   so only a crash makes one run twice.
//! - **How is a message applied once?** As on one machine, the receiver
//!   remembers its id until the sender's side says that it is done. But
//!   between machines a copy of it may still be on its way then. So every
//!   attempt has a number, under the incarnation of the sending cell's lease,
//!   and with "this one is done" goes the number of its last attempt: the
//!   receiver refuses that and everything before it from then on
//!   ([`super::proto::Fence`]).
//! - **How does an answer find who waits for it?** The address of a waiting
//!   caller names its node, or the cell on whose behalf it waits. Should the
//!   answer get lost on the way there, that cell's node asks again: the
//!   receiver then repeats its answer.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sieveplate_core::CellError;
use sieveplate_engine::{CellHold, ClusterNode, Route};

use super::cell::{cluster_name, tag, vat_of, Ran, KIT_CELL, VERB_OPEN, VERB_SYNC, WHAT_IS_OPEN};
use super::proto::{Answer, Code, Effect, KitError, Msg, News};
use super::runner::{spec, Outcome, Runner};
use super::worker::lock;
use crate::api::NOT_SENT;

/// How long a caller waits for a cell that has no owner at the moment, such
/// as after a machine has died.
const HOMELESS: Duration = Duration::from_secs(45);
/// The same for the runtime's own messages, which are tried for ever.
const HOMELESS_OWN: Duration = Duration::from_secs(5);

pub struct Net {
    pub node: Arc<ClusterNode>,
    /// Per `Type/key`: deliveries to it that this node has made or may make.
    lines: Mutex<HashMap<String, Line>>,
    attempts: AtomicU64,
    /// Per cell: the incarnation whose open effects have been begun here.
    opened: Mutex<HashMap<String, Arc<tokio::sync::Mutex<u64>>>>,
}

#[derive(Default)]
struct Line {
    sent: HashMap<String, Sent>,
    /// Cells (tag, incarnation) that the receiver knows ([`News::open`]).
    met: HashSet<(String, u64)>,
}

/// A delivery from one of this node's cells.
struct Sent {
    /// The cell it is from (`Type/key`), and its incarnation.
    src: String,
    inc: u64,
    /// Number of the last attempt; 0 = none yet.
    n: u64,
    /// The sending cell has saved that it is done.
    done: bool,
}

/// Nothing has happened: the cell is not (or no longer) on this node.
struct NotHere;

/// What kit nodes ask each other.
#[derive(Serialize, Deserialize)]
enum Ask {
    /// Give this message to a cell of yours.
    Deliver {
        to: String,
        kind: String,
        msg: Box<Msg>,
    },
    /// The answer that somebody on your node, or for a cell there, waits for.
    Settle { rid: String, out: Outcome },
}

#[derive(Serialize, Deserialize)]
enum Told {
    Ran(Result<Answer, KitError>),
    NotHere,
}

fn unavailable(m: impl Into<String>) -> KitError {
    KitError::new(Code::Unavailable, m)
}

fn place(cell: &str) -> Option<(String, String)> {
    let (t, k) = cell.split_once('/')?;
    let name = cluster_name(t, k).ok()?;
    Some((vat_of(&name), name))
}

impl Net {
    pub fn new(node: Arc<ClusterNode>) -> Self {
        Net {
            node,
            lines: Mutex::default(),
            attempts: AtomicU64::new(1),
            opened: Mutex::default(),
        }
    }

    /// Is this node still the one to carry out `e`? Also while it may do
    /// nothing at the moment, because it is late with renewing its claim:
    /// if that succeeds after all, nobody else will do it. A no is final.
    pub fn owns(&self, e: &Effect) -> bool {
        self.has(&e.src, e.inc)
    }

    fn has(&self, cell: &str, inc: u64) -> bool {
        place(cell).is_some_and(|(vat, name)| self.node.has_lease(&vat, &name, inc))
    }

    /// Of a cell (`Type/key`) that is on this node.
    fn incarnation_of(&self, cell: &str) -> Option<u64> {
        let (vat, name) = place(cell)?;
        self.node.incarnation(&vat, &name)
    }

    /// Have the cell that asked for `e` stay while the result lives. `None`:
    /// it has gone.
    pub async fn hold(&self, e: &Effect) -> Option<CellHold> {
        let (vat, name) = place(&e.src)?;
        while self.owns(e) {
            if let Some(h) = self.node.hold(&vat, &name).await {
                return self.owns(e).then_some(h);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        None
    }

    // ---- which deliveries are out there ----

    pub fn begun(&self, e: &Effect) {
        let mut l = lock(&self.lines);
        for (to, eid) in e.deliveries() {
            let s = Sent {
                src: e.src.clone(),
                inc: e.inc,
                n: 0,
                done: false,
            };
            l.entry(to).or_default().sent.insert(eid, s);
        }
    }

    /// The effect is done, and its cell has saved that.
    pub fn done(&self, e: &Effect) {
        let mut l = lock(&self.lines);
        for (to, eid) in e.deliveries() {
            let Some(line) = l.get_mut(&to) else { continue };
            match line.sent.get_mut(&eid) {
                Some(s) if s.inc == e.inc && s.n > 0 => s.done = true,
                Some(s) if s.inc == e.inc => {
                    line.sent.remove(&eid);
                }
                _ => {}
            }
            if line.sent.is_empty() {
                l.remove(&to);
            }
        }
    }

    /// The cell that asked for `e` has gone; its new owner sees to it.
    pub fn dropped(&self, e: &Effect) {
        let mut l = lock(&self.lines);
        for (to, eid) in e.deliveries() {
            let Some(line) = l.get_mut(&to) else { continue };
            if line.sent.get(&eid).is_some_and(|s| s.inc == e.inc) {
                line.sent.remove(&eid);
            }
            if line.sent.is_empty() {
                l.remove(&to);
            }
        }
    }

    /// Number this attempt, and say what the receiver can forget. `None`:
    /// the sending cell has gone.
    fn attempt(&self, to: &str, m: &Msg) -> Option<Msg> {
        let (Some(eid), Some(mut from)) = (&m.eid, m.from.clone()) else {
            return Some(m.clone());
        };
        let mut news = News::default();
        let mut l = lock(&self.lines);
        from.n = self.attempts.fetch_add(1, Ordering::Relaxed);
        let line = l.get_mut(to)?;
        let own = line.sent.get_mut(eid).filter(|s| s.inc == from.inc)?;
        own.n = from.n;
        let src = own.src.clone();
        let met = line.met.contains(&(from.tag.clone(), from.inc));
        let mut open = Vec::new();
        for (id, s) in &line.sent {
            if s.done {
                news.done.push((id.clone(), s.inc, s.n));
            } else if !met && tag(id) == from.tag && s.inc == from.inc {
                open.push(id.clone());
            }
        }
        if !met {
            // Not one that has already been dropped from the list, because
            // the cell has gone.
            if self.incarnation_of(&src) != Some(from.inc) {
                return None;
            }
            news.open = Some(open);
        }
        Some(Msg {
            from: Some(from),
            news,
            ..m.clone()
        })
    }

    /// The receiver has saved what `m` told it.
    fn heard(&self, to: &str, m: &Msg) {
        let mut l = lock(&self.lines);
        let Some(line) = l.get_mut(to) else { return };
        for (id, inc, n) in &m.news.done {
            if line
                .sent
                .get(id)
                .is_some_and(|s| (s.inc, s.n) == (*inc, *n))
            {
                line.sent.remove(id);
            }
        }
        if let (Some(f), Some(_)) = (&m.from, &m.news.open) {
            line.met.insert((f.tag.clone(), f.inc));
        }
        if line.sent.is_empty() {
            l.remove(to);
        }
    }

    /// The receiver does not remember this cell.
    fn unmet(&self, to: &str, m: &Msg) {
        if let (Some(line), Some(f)) = (lock(&self.lines).get_mut(to), &m.from) {
            line.met.remove(&(f.tag.clone(), f.inc));
        }
    }
}

impl Runner {
    fn net_of(&self) -> &Net {
        self.net.as_ref().expect("in a cluster")
    }

    /// Take part: begin what is open in cells that come here, and answer the
    /// other nodes.
    pub fn join(self: &Arc<Self>) {
        let node = &self.net_of().node;
        let mut arrivals = node.arrivals();
        node.answer_with(Arc::new(Service(Arc::downgrade(self))));
        let me = Arc::downgrade(self);
        self.spawn(async move {
            let gate = Arc::new(tokio::sync::Semaphore::new(16));
            while let Some(a) = arrivals.recv().await {
                let Some(me) = me.upgrade() else { return };
                let gate = gate.clone();
                let m = me.clone();
                me.spawn(async move {
                    let _permit = gate.acquire().await;
                    // Until it works, or the cell has gone again.
                    let mut wait = Duration::from_millis(100);
                    while m.net_of().node.has_lease(&a.vat, &a.cell, a.incarnation)
                        && m.open_up(&a.cell).await.is_err()
                    {
                        tokio::time::sleep(wait).await;
                        wait = (wait * 2).min(Duration::from_secs(5));
                    }
                });
            }
        });
    }

    /// Before anything else happens to a cell that has come here: begin what
    /// is still open in it, in the order it was asked for. Returns the
    /// incarnation for which that has been done.
    async fn open_up(self: &Arc<Self>, name: &str) -> Result<u64, NotHere> {
        let _slow = Slow(Instant::now(), "open_up", format!("{:?}", name));
        let net = self.net_of();
        let vat = vat_of(name);
        let inc = net.node.incarnation(&vat, name).ok_or(NotHere)?;
        let gate = {
            let mut all = lock(&net.opened);
            if all.len() > 1000 && all.len() > 2 * net.node.owned_count() {
                // Cells that have left. (Nobody is at one that is not here.)
                all.retain(|n, g| {
                    Arc::strong_count(g) > 1 || net.node.incarnation(&vat_of(n), n).is_some()
                });
            }
            all.entry(name.to_string()).or_default().clone()
        };
        let mut opened = gate.lock().await;
        if *opened == inc {
            return Ok(inc);
        }
        let (b, inc) = net
            .node
            .call_durable_within(&vat, name, VERB_OPEN, vec![], self.turn_limit())
            .await
            .map_err(|e| {
                tracing::debug!(cell = name, error = %e, "kit: open effects not read yet");
                NotHere
            })?;
        let open: Vec<Effect> = serde_json::from_slice(&b).unwrap_or_default();
        self.begin(open, inc);
        *opened = inc;
        Ok(inc)
    }

    fn turn_limit(&self) -> Duration {
        self.shared.pool.turn_timeout() + Duration::from_secs(60)
    }

    /// Run one message on a cell of this node.
    async fn run_here(
        self: &Arc<Self>,
        name: &str,
        kind: &str,
        payload: Vec<u8>,
    ) -> Result<Result<Vec<u8>, KitError>, NotHere> {
        let _slow = Slow(Instant::now(), "run_here", format!("{:?}", (name, kind)));
        let open = self.open_up(name).await?;
        let vat = vat_of(name);
        let r = self
            .net_of()
            .node
            .call_durable_within(&vat, name, kind, payload, self.turn_limit())
            .await;
        let infra = match r {
            Ok((b, inc)) => {
                let ran: Ran = match serde_json::from_slice(&b) {
                    Ok(r) => r,
                    Err(e) => return Ok(Err(KitError::new(Code::Failed, e.to_string()))),
                };
                // That turn is saved, and so is every one before it. (If the
                // cell has gone and come back since, what was open in it goes
                // first, and that has this turn's wishes in it.)
                if inc == open {
                    self.begin_saved(name, ran.n, inc);
                } else {
                    let _ = self.open_up(name).await;
                }
                return Ok(Ok(ran.answer.get().as_bytes().to_vec()));
            }
            Err(CellError::Other(s)) if s == "unowned" || s.starts_with("redirect:") => {
                return Err(NotHere)
            }
            Err(e @ (CellError::Overloaded { .. } | CellError::NoCap { .. })) => {
                return Ok(Err(KitError::from_cell_error(e)))
            }
            Err(e) => match KitError::said(&e) {
                Some(k) => return Ok(Err(k)),
                None => e,
            },
        };
        // The turn may have run, or may still run, and be saved with the
        // next one: whatever it asked for has to be begun then.
        let (me, name) = (self.clone(), name.to_string());
        self.spawn(async move {
            let node = me.net_of().node.clone();
            while node.has_lease(&vat, &name, open) {
                let r = node.call_durable_within(&vat, &name, VERB_SYNC, vec![], me.turn_limit());
                match r.await {
                    Ok((b, inc)) if inc == open => {
                        if let Ok(r) = serde_json::from_slice::<Ran>(&b) {
                            me.begin_saved(&name, r.n, inc);
                            return;
                        }
                    }
                    _ => {}
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        Ok(Err(unavailable(format!(
            "it is not known whether the message was applied: {infra}"
        ))))
    }

    /// Begin what turns of a cell up to number `n` asked for.
    fn begin_saved(self: &Arc<Self>, name: &str, n: u64, inc: u64) {
        // Under the lock: in the order they were asked for, whoever comes
        // first with the news that they are saved.
        let mut asked = self.shared.asked.of(name);
        let k = asked.iter().take_while(|(i, _)| *i <= n).count();
        let list: Vec<Effect> = asked.drain(..k).map(|(_, e)| e).collect();
        if !list.is_empty() {
            self.begin(list, inc);
        }
    }

    /// Tick effects off in a cell of this node.
    pub(super) async fn tick_here(self: &Arc<Self>, name: &str, list: Vec<u8>) -> bool {
        matches!(
            self.run_here(name, super::cell::VERB_DONE, list).await,
            Ok(Ok(_))
        )
    }

    /// One message to one cell, wherever it is; made on first use.
    pub(super) async fn send_net(
        self: &Arc<Self>,
        to: &str,
        kind: &str,
        m: &Msg,
        sleep_after_ms: u64,
    ) -> Result<Answer, KitError> {
        let _slow = Slow(Instant::now(), "send_net", format!("{:?}", (to, kind)));
        let net = self.net_of();
        let (vat, name) =
            place(to).ok_or_else(|| KitError::new(Code::Invalid, format!("'{to}' is no cell")))?;
        let started = Instant::now();
        let patience = if m.eid.is_some() {
            HOMELESS_OWN
        } else {
            HOMELESS
        };
        let mut wait = Duration::from_millis(20);
        let mut why = String::new();
        loop {
            let Some(m) = net.attempt(to, m) else {
                return Err(unavailable("the cell has moved"));
            };
            let r = match { let _s = Slow(Instant::now(), "find", name.clone()); net.node.find(&vat, &name).await } {
                Route::Local => self.deliver_here(&name, kind, &m).await,
                Route::Redirect(other) => {
                    let ask = Ask::Deliver {
                        to: to.to_string(),
                        kind: kind.to_string(),
                        msg: Box::new(m.clone()),
                    };
                    match self.ask(&other, &ask).await {
                        Ok(Told::Ran(r)) => Ok(r),
                        Ok(Told::NotHere) => Err(NotHere),
                        // Waiting would not change that.
                        Err(e) if e.contains(NOT_SENT) && e.contains("certificate") => {
                            Ok(Err(unavailable(format!(
                                "{to} is on {other}, which cannot be trusted ({e}); the message was not applied"
                            ))))
                        }
                        Err(e) if e.contains(NOT_SENT) => {
                            why = format!(" ({other} does not answer: {e})");
                            Err(NotHere)
                        }
                        Err(e) => Ok(Err(unavailable(format!(
                            "it is not known whether the message was applied: no answer from {other} ({e})"
                        )))),
                    }
                }
                Route::Unowned => {
                    let s = spec(&name, &vat, KIT_CELL, vec![], Some(sleep_after_ms));
                    match { let _s = Slow(Instant::now(), "adopt", name.clone()); net.node.adopt_or_create(&s).await } {
                        Ok((inc, new)) => {
                            if new {
                                self.nothing_open(&name, inc).await;
                            }
                            self.deliver_here(&name, kind, &m).await
                        }
                        Err(e) => {
                            tracing::debug!(cell = %name, error = %e, "kit: cell not taken");
                            Err(NotHere)
                        }
                    }
                }
            };
            match r {
                Ok(Err(e)) if e.message == WHAT_IS_OPEN && m.news.open.is_none() => {
                    net.unmet(to, &m);
                }
                Ok(r) => {
                    if r.is_ok() {
                        net.heard(to, &m);
                    }
                    return r;
                }
                Err(NotHere) if started.elapsed() > patience => {
                    return Err(unavailable(format!(
                        "no machine has {to} at the moment{why}; the message was not applied"
                    )))
                }
                Err(NotHere) => {
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(Duration::from_millis(500));
                }
            }
        }
    }

    async fn nothing_open(&self, name: &str, inc: u64) {
        let gate = lock(&self.net_of().opened)
            .entry(name.to_string())
            .or_default()
            .clone();
        *gate.lock().await = inc;
    }

    /// Give a message to a cell of this node. Goes on to the end if the
    /// caller hangs up: what the turn asks for must not get lost.
    async fn deliver_here(
        self: &Arc<Self>,
        name: &str,
        kind: &str,
        m: &Msg,
    ) -> Result<Result<Answer, KitError>, NotHere> {
        let payload = match serde_json::to_vec(m) {
            Ok(p) => p,
            Err(e) => return Ok(Err(KitError::new(Code::Invalid, e.to_string()))),
        };
        let (me, name, kind) = (self.clone(), name.to_string(), kind.to_string());
        let r = tokio::spawn(async move { me.run_here(&name, &kind, payload).await }).await;
        let b = match r {
            Ok(Ok(Ok(b))) => b,
            Ok(Ok(Err(e))) => return Ok(Err(e)),
            Ok(Err(NotHere)) => return Err(NotHere),
            Err(e) => return Ok(Err(unavailable(e.to_string()))),
        };
        Ok(match serde_json::from_slice(&b) {
            Ok(Answer::Failed(e)) => Err(e),
            Ok(a) => Ok(a),
            Err(e) => Err(KitError::new(Code::Failed, format!("cell answer: {e}"))),
        })
    }

    async fn ask(&self, node: &str, ask: &Ask) -> Result<Told, String> {
        let _slow = Slow(Instant::now(), "ask", format!("{:?}", (node, &self.net_of().node.id, serde_json::to_string(ask).unwrap_or_default().chars().take(90).collect::<String>())));
        let b = serde_json::to_vec(ask).map_err(|e| e.to_string())?;
        let r = self.net_of().node.ask(node, &b).await?;
        let r = r.ok_or("it has given no address")?;
        serde_json::from_slice(&r).map_err(|e| e.to_string())
    }

    /// Where an answer for the caller of `e`'s turn goes that waits for `e`.
    pub(super) fn rid_of(&self, e: &Effect) -> String {
        match &self.net {
            Some(_) => format!("{}@@{}", e.eid, e.src),
            None => e.eid.clone(),
        }
    }

    /// Pass an answer on to the node where somebody waits for it.
    pub(super) fn resolve_away(self: &Arc<Self>, rid: &str, out: Outcome) {
        let me = self.clone();
        let rid = rid.to_string();
        self.spawn(async move {
            let node = &me.net_of().node;
            for wait in [50u64, 200, 1000, 3000, 0] {
                let there = match rid.split_once("@@") {
                    // For whichever node has that cell now.
                    Some((_, src)) => match place(src) {
                        Some((vat, name)) => match node.find(&vat, &name).await {
                            Route::Redirect(n) => Some(n),
                            // Its node asks again if it still wants to know.
                            _ => None,
                        },
                        None => return,
                    },
                    None => rid.rsplit_once('@').map(|(_, n)| n.to_string()),
                };
                if let Some(n) = there.filter(|n| *n != node.id) {
                    let ask = Ask::Settle {
                        rid: rid.clone(),
                        out: out.clone(),
                    };
                    if me.ask(&n, &ask).await.is_ok() {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(wait)).await;
            }
        });
    }
}

struct Slow(Instant, &'static str, String);
impl Drop for Slow { fn drop(&mut self) { let t=self.0.elapsed(); if t > Duration::from_secs(5) { eprintln!("SLOW {} {} {:?}", self.1, self.2, t); } } }

struct Service(Weak<Runner>);

#[async_trait::async_trait]
impl sieveplate_engine::PeerService for Service {
    async fn answer(&self, question: &[u8]) -> Vec<u8> {
        let told = match (self.0.upgrade(), serde_json::from_slice(question)) {
            (Some(me), Ok(Ask::Deliver { to, kind, msg })) => match place(&to) {
                Some((_, name)) => match me.deliver_here(&name, &kind, &msg).await {
                    Ok(r) => Told::Ran(r),
                    Err(NotHere) => Told::NotHere,
                },
                None => Told::NotHere,
            },
            (Some(me), Ok(Ask::Settle { rid, out })) => {
                let _ = me.resolve_local(&rid, out);
                Told::NotHere
            }
            (None, _) => Told::NotHere,
            (_, Err(e)) => Told::Ran(Err(KitError::new(Code::Failed, format!("node: {e}")))),
        };
        serde_json::to_vec(&told).unwrap_or_default()
    }
}

/// Effects of turns that have run, in order, until they are known to be
/// saved. Only used in a cluster.
#[derive(Default)]
pub struct Asked {
    cells: Mutex<HashMap<String, Vec<(u64, Effect)>>>,
    n: AtomicU64,
}

/// One cell's list, under lock.
pub struct AskedOf<'a> {
    all: std::sync::MutexGuard<'a, HashMap<String, Vec<(u64, Effect)>>>,
    name: &'a str,
}

impl std::ops::Deref for AskedOf<'_> {
    type Target = Vec<(u64, Effect)>;
    fn deref(&self) -> &Self::Target {
        &self.all[self.name]
    }
}

impl std::ops::DerefMut for AskedOf<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.all.get_mut(self.name).expect("made in `of`")
    }
}

impl Drop for AskedOf<'_> {
    fn drop(&mut self) {
        if self.is_empty() {
            self.all.remove(self.name);
        }
    }
}

impl Asked {
    pub fn of<'a>(&'a self, name: &'a str) -> AskedOf<'a> {
        let mut all = lock(&self.cells);
        all.entry(name.to_string()).or_default();
        AskedOf { all, name }
    }

    /// Number the next turn.
    pub fn next(&self) -> u64 {
        self.n.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// A turn was undone: what is left of a cell's list is what it saves.
    pub fn undone(&self, name: &str, open: &HashSet<&str>) {
        self.of(name).retain(|(_, e)| open.contains(&*e.eid));
    }
}
