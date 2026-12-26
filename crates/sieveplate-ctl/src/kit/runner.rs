//! Carries out the wishes of saved turns: messages to other cells, outside
//! calls, and timers. Then brings the outcome back to the cell that asked,
//! as a new message, and to the caller who is still waiting, if there is one.
//!
//! What is promised, and how:
//!
//! - A wish of a failed turn is never carried out: it is part of the state
//!   that turn would have saved.
//! - A wish of a saved turn is carried out even if the host dies first: it
//!   stays in the cell that asked until it is done, and [`Runner::recover`]
//!   takes up what is left at the next start.
//! - A message is applied once: the receiving cell remembers its id until
//!   the runner tells it that the sender has saved that it is done
//!   ([`News`]); from then on nobody can send it again. An outside call has
//!   no such memory, so after a crash it can run twice; it gets the same
//!   `call_id` both times.
//! - Messages from one cell to another arrive in the order they were sent.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::value::RawValue;
use sieveplate_core::{Envelope, Port};
use sieveplate_engine::{CapSpec, CellSpec, Host, Isolation};
use tokio::sync::{mpsc, oneshot};

use super::cell::{
    cell_name, vat_of, Shared, INDEX, INDEX_VATS, KIT_CELL, KIT_INDEX, RUNNER, RUNNER_VAT,
    VERB_DONE, VERB_OPEN,
};
use super::proto::{raw, Answer, Code, Effect, KitError, Msg, News, Op};
use super::worker::{lock, Outside};

type Outcome = Result<Box<RawValue>, KitError>;
type Tick = (String, oneshot::Sender<bool>);

/// How long a cell waits for another cell's promised answer.
const CALL_TIMEOUT: Duration = Duration::from_secs(600);
/// For the runtime's own small messages.
const SOON: Duration = Duration::from_secs(60);
/// How long a stopping host lets running outside calls finish.
const STOP_GRACE: Duration = Duration::from_secs(10);
/// Tries for a message whose worker process keeps dying.
const CRASH_TRIES: u32 = 3;

pub struct Runner {
    host: Arc<Host>,
    shared: Arc<Shared>,
    outside: Outside,
    known: tokio::sync::Mutex<HashSet<String>>,
    waiters: Mutex<HashMap<String, oneshot::Sender<Outcome>>>,
    active: Mutex<HashSet<String>>,
    /// Undelivered messages per (from, to).
    lanes: Mutex<HashMap<(String, String), VecDeque<Effect>>>,
    /// Effects to tick off, per cell that asked. An entry exists while
    /// someone is at it, so what comes in meanwhile is one more write.
    ticks: Mutex<HashMap<String, Vec<Tick>>>,
    /// Per `Type/key`: deliveries an earlier run may have made and this one
    /// may make again.
    left: Mutex<HashMap<String, Vec<String>>>,
    /// Per `Type/key` that got a delivery in this run: deliveries it can
    /// forget, to be told with the next one.
    settled: Mutex<HashMap<String, Vec<String>>>,
    tasks: Mutex<tokio::task::JoinSet<()>>,
    closed: AtomicBool,
    /// Outside calls under way (until their outcome is saved).
    running: AtomicUsize,
}

impl Runner {
    pub fn new(host: Arc<Host>, shared: Arc<Shared>, outside: Outside) -> Self {
        Runner {
            host,
            shared,
            outside,
            known: Default::default(),
            waiters: Default::default(),
            active: Default::default(),
            lanes: Default::default(),
            ticks: Default::default(),
            left: Default::default(),
            settled: Default::default(),
            tasks: Default::default(),
            closed: AtomicBool::new(false),
            running: AtomicUsize::new(0),
        }
    }

    fn port(&self, vat: &str, cell: &str) -> Port {
        Port::new(&self.host.host, vat, cell)
    }

    fn spawn(self: &Arc<Self>, f: impl std::future::Future<Output = ()> + Send + 'static) {
        let mut t = lock(&self.tasks);
        while t.try_join_next().is_some() {}
        if !self.closed.load(Ordering::SeqCst) {
            t.spawn(f);
        }
    }

    /// Bring the index up and take over what an earlier run left undone.
    /// `present`: cells that recovery brought back.
    pub async fn recover(
        self: &Arc<Self>,
        present: impl Iterator<Item = String>,
    ) -> anyhow::Result<usize> {
        // The mailbox first: the relay may already be repeating old notices.
        let (tx, rx) = mpsc::channel::<Envelope>(1024);
        self.host.fabric.attach_proxy(RUNNER_VAT, RUNNER, tx);
        let mut known: HashSet<String> = present.collect();
        let mut left = Vec::new();
        for i in 0..INDEX_VATS {
            let vat = format!("kitix{i}");
            if known.insert(format!("{vat}/{INDEX}")) {
                self.host
                    .create_cell(&spec(INDEX, &vat, KIT_INDEX, vec![], None))
                    .await?;
            }
            let ix = self.port(&vat, INDEX);
            let r = self.host.fabric.call(ix.clone(), "list", vec![], SOON);
            let r = r
                .await
                .map_err(|e| anyhow::anyhow!("reading the index: {e}"))?;
            for name in serde_json::from_slice::<Vec<String>>(&r)? {
                let cell = self.port(&vat_of(&name), &name);
                // Entered, but the host died before the cell itself was saved.
                let open: Vec<Effect> = if known.contains(&format!("{}/{name}", cell.vat)) {
                    let r = self.host.fabric.call(cell, VERB_OPEN, vec![], SOON).await;
                    serde_json::from_slice(&r.map_err(|e| anyhow::anyhow!("{name}: {e}"))?)?
                } else {
                    Vec::new()
                };
                if open.is_empty() {
                    let r = self
                        .host
                        .fabric
                        .call(ix.clone(), "del", name.into_bytes(), SOON);
                    r.await?;
                } else {
                    lock(&self.shared.indexed).insert(name);
                    left.extend(open);
                }
            }
        }
        *self.known.lock().await = known;
        let n = left.len();
        for (to, eid) in left.iter().flat_map(Effect::deliveries) {
            lock(&self.left).entry(to).or_default().push(eid);
        }
        // All at once: one may be waiting for the outcome of another.
        self.begin(left);
        let me = self.clone();
        self.spawn(async move { me.mailbox(rx).await });
        Ok(n)
    }

    async fn mailbox(self: Arc<Self>, mut rx: mpsc::Receiver<Envelope>) {
        while let Some(env) = rx.recv().await {
            match serde_json::from_slice::<Vec<Effect>>(&env.payload) {
                // A notice of an earlier run, repeated by the relay: `recover`
                // has read what is still open from the cells themselves.
                Ok(l) if l.iter().any(|e| !e.eid.starts_with(&self.shared.boot)) => {}
                Ok(l) => self.begin(l),
                Err(e) => tracing::error!(error = %e, "unreadable effects"),
            }
        }
    }

    /// Start every effect that is not under way yet.
    fn begin(self: &Arc<Self>, list: Vec<Effect>) {
        let fresh: Vec<Effect> = {
            let mut a = lock(&self.active);
            list.into_iter()
                .filter(|e| a.insert(e.eid.clone()))
                .collect()
        };
        // Everyone who waits is registered before anything moves: an answer
        // can come from a later entry of the same list.
        let mut waits: HashMap<String, oneshot::Receiver<Outcome>> = fresh
            .iter()
            .filter(|e| e.wants_answer())
            .map(|e| (e.eid.clone(), self.wait_for(&e.eid)))
            .collect();
        for e in fresh {
            let me = self.clone();
            match e.wish.op {
                Op::Message => {
                    let wait = waits.remove(&e.eid);
                    if let Some(rx) = wait {
                        let (me, e) = (self.clone(), e.clone());
                        self.spawn(async move {
                            let out = match tokio::time::timeout(CALL_TIMEOUT, rx).await {
                                Ok(Ok(o)) => o,
                                Ok(Err(_)) => return, // shutting down
                                Err(_) => Err(KitError::new(
                                    Code::Timeout,
                                    format!("no answer from {}", e.wish.to),
                                )),
                            };
                            me.finish(e, out).await;
                        });
                    }
                    self.enqueue(e);
                }
                Op::Run => self.spawn(async move {
                    me.running.fetch_add(1, Ordering::SeqCst);
                    let out = me.outside.run(&e.wish.to, &e.wish.args, &e.eid).await;
                    me.finish(e, out).await;
                    me.running.fetch_sub(1, Ordering::SeqCst);
                }),
                Op::After => self.spawn(async move {
                    let now = sieveplate_core::now_ms() as u64;
                    tokio::time::sleep(Duration::from_millis(e.due_ms.saturating_sub(now))).await;
                    let out = me.deliver(&e, &e.src, &e.wish.kind, None).await;
                    me.report(&e, &e.src, &e.wish.kind, &out);
                    me.settle(e.rid.as_deref(), &out);
                    me.done(&e, out.is_ok()).await;
                }),
            }
        }
    }

    /// Register interest in the answer addressed to `rid`.
    pub fn wait_for(&self, rid: &str) -> oneshot::Receiver<Outcome> {
        let (tx, rx) = oneshot::channel();
        lock(&self.waiters).insert(rid.to_string(), tx);
        rx
    }

    pub fn forget(&self, rid: &str) {
        lock(&self.waiters).remove(rid);
    }

    fn resolve(&self, rid: &str, out: Outcome) {
        if let Some(tx) = lock(&self.waiters).remove(rid) {
            let _ = tx.send(out);
        }
    }

    /// Pass a finished step on to whoever waits for the whole chain.
    fn settle(&self, rid: Option<&str>, out: &Result<Answer, KitError>) {
        let Some(rid) = rid else { return };
        match out {
            Ok(Answer::Final(v)) => self.resolve(rid, Ok(v.clone())),
            Ok(Answer::Later) => {}
            Err(e) => self.resolve(rid, Err(e.clone())),
        }
    }

    /// One lane per (from, to): order is kept, and nothing else waits.
    fn enqueue(self: &Arc<Self>, e: Effect) {
        let lane = (e.src.clone(), e.wish.to.clone());
        {
            let mut lanes = lock(&self.lanes);
            if let Some(q) = lanes.get_mut(&lane) {
                q.push_back(e);
                return;
            }
            lanes.insert(lane.clone(), VecDeque::from([e]));
        }
        let me = self.clone();
        self.spawn(async move {
            loop {
                let next = {
                    let mut lanes = lock(&me.lanes);
                    match lanes.get_mut(&lane).and_then(VecDeque::pop_front) {
                        Some(e) => e,
                        None => {
                            lanes.remove(&lane);
                            return;
                        }
                    }
                };
                let e = next;
                if e.wants_answer() {
                    // The answer (now or later) goes to the waiting task.
                    let out = me.deliver(&e, &e.wish.to, &e.wish.kind, Some(&e.eid)).await;
                    me.settle(Some(&e.eid), &out);
                } else {
                    let out = me.deliver(&e, &e.wish.to, &e.wish.kind, None).await;
                    me.report(&e, &e.wish.to, &e.wish.kind, &out);
                    let closed = out.is_ok() && e.wish.to == e.src;
                    // The next one need not wait for this.
                    let me2 = me.clone();
                    me.spawn(async move { me2.done(&e, closed).await });
                }
            }
        });
    }

    /// Nobody waits for this one: a failure at least shows in the log.
    fn report(&self, e: &Effect, to: &str, kind: &str, out: &Result<Answer, KitError>) {
        if let (Err(err), true) = (out, e.rid.is_none()) {
            tracing::warn!("message {kind} from {} to {to} failed: {err}", e.src);
        }
    }

    /// Deliver the message of effect `e` (or its self-message). Safe to
    /// repeat: the receiver knows `eid`.
    async fn deliver(
        self: &Arc<Self>,
        e: &Effect,
        to: &str,
        kind: &str,
        rid: Option<&str>,
    ) -> Result<Answer, KitError> {
        let m = Msg {
            args: e.wish.args.clone(),
            kwargs: e.wish.kwargs.clone(),
            caller: e.caller.clone(),
            rid: match rid {
                Some(r) => Some(r.to_string()),
                None if e.wish.op == Op::After => e.rid.clone(),
                None => None,
            },
            eid: Some(e.eid.clone()),
            closes: (to == e.src).then(|| e.eid.clone()),
            internal: to == e.caller,
            oneway: false,
            news: News::default(),
        };
        self.insist(to, kind, &m).await
    }

    /// Send until the cell took it or refused it.
    async fn insist(self: &Arc<Self>, to: &str, kind: &str, m: &Msg) -> Result<Answer, KitError> {
        let mut crashes = 0;
        let mut wait = Duration::from_millis(100);
        loop {
            let r = self.send(to, kind, m).await;
            match &r {
                Err(e) if e.code == Code::Crashed => {
                    crashes += 1;
                    if crashes >= CRASH_TRIES {
                        return r;
                    }
                }
                Err(e) if matches!(e.code, Code::Unavailable | Code::Timeout) => {}
                _ => return r,
            }
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(Duration::from_secs(5));
        }
    }

    /// One message to one cell, created on first use.
    pub async fn send(self: &Arc<Self>, to: &str, kind: &str, m: &Msg) -> Result<Answer, KitError> {
        let (ty, key) = to
            .split_once('/')
            .ok_or_else(|| KitError::new(Code::Invalid, format!("'{to}' is not Type/key")))?;
        let spec_ = self
            .shared
            .pool
            .app()
            .cells
            .get(ty)
            .ok_or_else(|| KitError::new(Code::Unknown, format!("no cell type {ty}")))?;
        let name = cell_name(ty, key)?;
        let vat = vat_of(&name);
        {
            let mut known = self.known.lock().await;
            let id = format!("{vat}/{name}");
            if !known.contains(&id) {
                let caps = vec![format!("{RUNNER_VAT}/{RUNNER}")];
                // On disk with the first thing the cell saves; until then
                // the next message would make it again.
                self.host
                    .create_cell_deferred(&spec(
                        &name,
                        &vat,
                        KIT_CELL,
                        caps,
                        Some(spec_.sleep_after_ms),
                    ))
                    .await
                    .map_err(KitError::from_cell_error)?;
                known.insert(id);
            }
        }
        let bad = |e: serde_json::Error| KitError::new(Code::Invalid, e.to_string());
        let mut news = News::default();
        let payload = if m.eid.is_some() {
            news = self.news_for(to);
            let news = news.clone();
            serde_json::to_vec(&Msg { news, ..m.clone() })
        } else {
            serde_json::to_vec(m)
        }
        .map_err(bad)?;
        // The turn has its own limit; the rest is time in the queue.
        let limit = self.shared.pool.turn_timeout() + Duration::from_secs(60);
        let r = self
            .host
            .fabric
            .call(self.port(&vat, &name), kind, payload, limit)
            .await;
        if m.eid.is_some() {
            // Only a message that was saved has taught the cell anything.
            let mut s = lock(&self.settled);
            if r.is_ok() {
                s.entry(to.to_string()).or_default();
            } else if let Some(l) = s.get_mut(to) {
                l.append(&mut news.settled);
            }
        }
        let r = r.map_err(KitError::from_cell_error)?;
        serde_json::from_slice(&r)
            .map_err(|e| KitError::new(Code::Failed, format!("cell answer: {e}")))
    }

    fn news_for(&self, to: &str) -> News {
        match lock(&self.settled).get_mut(to) {
            Some(l) => News {
                settled: std::mem::take(l),
                left: None,
            },
            None => News {
                settled: Vec::new(),
                left: Some((
                    format!("{}-", self.shared.boot),
                    lock(&self.left).get(to).cloned().unwrap_or_default(),
                )),
            },
        }
    }

    /// An outside call or a call to another cell ended: tell the cell that
    /// asked, and the caller at the start of the chain.
    async fn finish(self: &Arc<Self>, e: Effect, out: Outcome) {
        let who = match e.wish.op {
            Op::Run => format!("outside:{}", e.wish.to),
            _ => e.wish.to.clone(),
        };
        let (handler, arg) = match &out {
            Ok(v) => (&e.wish.then, v.clone()),
            Err(err) => (&e.wish.failed, raw(&err.message)),
        };
        match handler {
            Some(next) => {
                let h = &next.kind;
                let mut args = vec![arg];
                args.extend(next.args.iter().cloned());
                let m = Msg {
                    args: raw(&args),
                    kwargs: None,
                    caller: who,
                    rid: e.rid.clone(),
                    eid: Some(format!("{}:r", e.eid)),
                    closes: Some(e.eid.clone()),
                    internal: true,
                    oneway: false,
                    news: News::default(),
                };
                let r = self.insist(&e.src, h, &m).await;
                self.report(&e, &e.src, h, &r);
                self.settle(e.rid.as_deref(), &r);
                self.done(&e, r.is_ok()).await;
            }
            None => {
                if let (Err(err), None) = (&out, &e.rid) {
                    tracing::warn!("{who}, asked by {}, failed: {err}", e.src);
                }
                if let Some(rid) = &e.rid {
                    self.resolve(rid, out);
                }
                self.done(&e, false).await;
            }
        }
    }

    /// The effect is done. `closed`: its cell has saved that already, with
    /// the message that brought the outcome.
    async fn done(&self, e: &Effect, closed: bool) {
        if !closed && !self.tick(e).await {
            return;
        }
        {
            let mut s = lock(&self.settled);
            for (to, eid) in e.deliveries() {
                if let Some(l) = s.get_mut(&to) {
                    l.push(eid);
                }
            }
        }
        lock(&self.active).remove(&e.eid);
    }

    /// Have `e` ticked off by the cell that asked. Whoever finds nobody at
    /// it does it for all who come meanwhile, a list at a time.
    async fn tick(&self, e: &Effect) -> bool {
        let name = e
            .src
            .split_once('/')
            .and_then(|(t, k)| cell_name(t, k).ok());
        let Some(name) = name else { return false };
        let (tx, rx) = oneshot::channel();
        let mine = {
            let mut t = lock(&self.ticks);
            let first = !t.contains_key(&name);
            t.entry(name.clone()).or_default().push((e.eid.clone(), tx));
            first
        };
        if mine {
            self.tick_off(&name).await;
        }
        rx.await.unwrap_or(false)
    }

    async fn tick_off(&self, name: &str) {
        loop {
            let batch = {
                let mut t = lock(&self.ticks);
                let l = t.get_mut(name).map(std::mem::take).unwrap_or_default();
                if l.is_empty() {
                    t.remove(name);
                    return;
                }
                l
            };
            let (eids, waiting): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
            let list = serde_json::to_vec(&eids).unwrap_or_default();
            let cell = self.port(&vat_of(name), name);
            let r = self.host.fabric.call(cell, VERB_DONE, list, SOON).await;
            if let Err(err) = &r {
                // Harmless: they are looked at again after a restart.
                tracing::warn!(error = %err, "{name}: could not tick off {eids:?}");
            }
            for tx in waiting {
                let _ = tx.send(r.is_ok());
            }
        }
    }

    pub async fn stop(&self) {
        // Nothing new starts; outside calls under way get a moment, because
        // a call cut off here runs again at the next start.
        self.closed.store(true, Ordering::SeqCst);
        let t0 = std::time::Instant::now();
        while self.running.load(Ordering::SeqCst) > 0 && t0.elapsed() < STOP_GRACE {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.host.fabric.drop_proxy(RUNNER_VAT, RUNNER);
        let mut t = std::mem::take(&mut *lock(&self.tasks));
        t.shutdown().await;
        lock(&self.waiters).clear();
        self.outside.stop().await;
    }
}

impl Effect {
    /// The messages this effect can lead to: `(Type/key, id)`.
    fn deliveries(&self) -> Vec<(String, String)> {
        let mut l = match self.wish.op {
            Op::Message => vec![(self.wish.to.clone(), self.eid.clone())],
            Op::After => vec![(self.src.clone(), self.eid.clone())],
            Op::Run => vec![],
        };
        if self.wish.then.is_some() || self.wish.failed.is_some() {
            l.push((self.src.clone(), format!("{}:r", self.eid)));
        }
        l
    }

    fn wants_answer(&self) -> bool {
        self.wish.op == Op::Message
            && (self.wish.then.is_some() || self.wish.failed.is_some() || self.rid.is_some())
    }
}

fn spec(
    name: &str,
    vat: &str,
    template: &str,
    may_send: Vec<String>,
    sleep: Option<u64>,
) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: vat.into(),
        template: template.into(),
        caps: may_send
            .into_iter()
            .map(|to| CapSpec {
                to,
                rights: vec!["send".into()],
            })
            .collect(),
        sleep_after_ms: sleep,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}
