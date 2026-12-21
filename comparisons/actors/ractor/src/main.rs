//! Ractor implementation of the actor comparison workloads.
//! Spec: `comparisons/actors/README.md`. One tokio multi-thread runtime,
//! one worker thread per core; every actor is a ractor actor.

use actor_bench_common::{self as c, check, ms_since, work, Backlog, Iter, Lat, Params, RssPeak};
use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort, SupervisionEvent};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

type Err = ActorProcessingErr;

// ---------------------------------------------------------------- pingpong

enum PP {
    Start(u64, oneshot::Sender<u64>),
    Ping(ActorRef<PP>),
    Pong,
    Echo(u64, RpcReplyPort<u64>),
}

#[derive(Default)]
struct PPState {
    peer: Option<ActorRef<PP>>,
    count: u64,
    n: u64,
    done: Option<oneshot::Sender<u64>>,
}

struct PPActor;
impl Actor for PPActor {
    type Msg = PP;
    type State = PPState;
    type Arguments = Option<ActorRef<PP>>;
    async fn pre_start(&self, _: ActorRef<PP>, peer: Self::Arguments) -> Result<PPState, Err> {
        Ok(PPState {
            peer,
            ..Default::default()
        })
    }
    async fn handle(&self, me: ActorRef<PP>, m: PP, s: &mut PPState) -> Result<(), Err> {
        match m {
            PP::Start(n, done) => {
                s.n = n;
                s.count = 1;
                s.done = Some(done);
                s.peer.as_ref().unwrap().cast(PP::Ping(me))?;
            }
            PP::Ping(from) => from.cast(PP::Pong)?,
            PP::Pong => {
                if s.count == s.n {
                    let _ = s.done.take().unwrap().send(s.count);
                } else {
                    s.count += 1;
                    s.peer.as_ref().unwrap().cast(PP::Ping(me))?;
                }
            }
            PP::Echo(v, reply) => {
                let _ = reply.send(v + 1);
            }
        }
        Ok(())
    }
}

async fn pingpong(p: &Params) -> Result<Iter, String> {
    let (pong, hp) = Actor::spawn(None, PPActor, None).await.map_err(e)?;
    let (ping, hi) = Actor::spawn(None, PPActor, Some(pong.clone()))
        .await
        .map_err(e)?;
    let (tx, rx) = oneshot::channel();
    let t0 = Instant::now();
    ping.cast(PP::Start(p.pp_roundtrips, tx)).map_err(e)?;
    let got = rx.await.map_err(e)?;
    let ms = ms_since(t0);
    check(got == p.pp_roundtrips, || format!("pingpong count {got}"))?;
    let mut lat = Lat::with_capacity(p.pp_asks as usize);
    for i in 0..p.pp_asks {
        let t = Instant::now();
        let v = pong
            .call(|r| PP::Echo(i, r), None)
            .await
            .map_err(e)?
            .ok_msg(|| "echo".to_string())?;
        lat.push(t);
        check(v == i + 1, || "echo value".into())?;
    }
    stop(&[ping.get_cell(), pong.get_cell()]).await;
    let _ = (hp.await, hi.await);
    Ok(Iter::new(ms, 2 * p.pp_roundtrips)
        .with("ask_p50_us", lat.p(0.5))
        .with("ask_p99_us", lat.p(0.99)))
}

// -------------------------------------------------------------------- ring

enum Ring {
    Next(ActorRef<Ring>),
    Tok(u64),
}
struct RingActor;
impl Actor for RingActor {
    type Msg = Ring;
    type State = (Option<ActorRef<Ring>>, mpsc::UnboundedSender<()>);
    type Arguments = mpsc::UnboundedSender<()>;
    async fn pre_start(&self, _: ActorRef<Ring>, a: Self::Arguments) -> Result<Self::State, Err> {
        Ok((None, a))
    }
    async fn handle(&self, _: ActorRef<Ring>, m: Ring, s: &mut Self::State) -> Result<(), Err> {
        match m {
            Ring::Next(r) => s.0 = Some(r),
            Ring::Tok(0) => {
                let _ = s.1.send(());
            }
            Ring::Tok(h) => s.0.as_ref().unwrap().cast(Ring::Tok(h - 1))?,
        }
        Ok(())
    }
}

async fn ring(p: &Params) -> Result<Iter, String> {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let st = Instant::now();
    let mut refs = Vec::with_capacity(p.ring_actors as usize);
    for _ in 0..p.ring_actors {
        refs.push(
            Actor::spawn(None, RingActor, tx.clone())
                .await
                .map_err(e)?
                .0,
        );
    }
    for i in 0..refs.len() {
        refs[i]
            .cast(Ring::Next(refs[(i + 1) % refs.len()].clone()))
            .map_err(e)?;
    }
    let setup = ms_since(st);
    let t0 = Instant::now();
    refs[0].cast(Ring::Tok(p.ring_hops)).map_err(e)?;
    rx.recv().await.ok_or("ring done")?;
    let ms = ms_since(t0);
    let cells: Vec<_> = refs.iter().map(|r| r.get_cell()).collect();
    stop(&cells).await;
    Ok(Iter::new(ms, p.ring_hops + 1).with("setup_ms", setup))
}

// ------------------------------------------------------------------ fanout

enum Fan {
    Start(oneshot::Sender<Vec<f64>>),
    Work(u64, ActorRef<Fan>),
    Done(u64),
}
#[derive(Default)]
struct FanState {
    workers: Vec<ActorRef<Fan>>,
    pending: u64,
    round: u64,
    rounds: u64,
    acc: u64,
    work: u64,
    t: Option<Instant>,
    lat: Vec<f64>,
    done: Option<oneshot::Sender<Vec<f64>>>,
}
struct FanActor;
impl FanActor {
    fn scatter(me: &ActorRef<Fan>, s: &mut FanState) -> Result<(), Err> {
        s.pending = s.workers.len() as u64;
        s.t = Some(Instant::now());
        for w in &s.workers {
            w.cast(Fan::Work(s.round, me.clone()))?;
        }
        Ok(())
    }
}
impl Actor for FanActor {
    type Msg = Fan;
    type State = FanState;
    type Arguments = (Vec<ActorRef<Fan>>, u64, u64);
    async fn pre_start(&self, _: ActorRef<Fan>, a: Self::Arguments) -> Result<FanState, Err> {
        Ok(FanState {
            workers: a.0,
            rounds: a.1,
            work: a.2,
            ..Default::default()
        })
    }
    async fn handle(&self, me: ActorRef<Fan>, m: Fan, s: &mut FanState) -> Result<(), Err> {
        match m {
            Fan::Start(done) => {
                s.done = Some(done);
                Self::scatter(&me, s)?;
            }
            Fan::Work(seed, from) => {
                s.acc = s.acc.wrapping_add(work(seed ^ s.acc, s.work));
                from.cast(Fan::Done(s.acc))?;
            }
            Fan::Done(v) => {
                s.acc ^= v;
                s.pending -= 1;
                if s.pending == 0 {
                    s.lat.push(s.t.unwrap().elapsed().as_secs_f64() * 1e6);
                    s.round += 1;
                    if s.round == s.rounds {
                        let _ = s.done.take().unwrap().send(std::mem::take(&mut s.lat));
                    } else {
                        Self::scatter(&me, s)?;
                    }
                }
            }
        }
        Ok(())
    }
}

async fn fanout(p: &Params) -> Result<Iter, String> {
    let mut workers = Vec::new();
    for _ in 0..p.fan_workers {
        workers.push(
            Actor::spawn(None, FanActor, (vec![], 0, p.fan_work))
                .await
                .map_err(e)?
                .0,
        );
    }
    let (d, _) = Actor::spawn(None, FanActor, (workers.clone(), p.fan_rounds, 0))
        .await
        .map_err(e)?;
    let (tx, rx) = oneshot::channel();
    let t0 = Instant::now();
    d.cast(Fan::Start(tx)).map_err(e)?;
    let mut lat = Lat(rx.await.map_err(e)?);
    let ms = ms_since(t0);
    check(lat.0.len() as u64 == p.fan_rounds, || {
        "fanout rounds".into()
    })?;
    let mut cells: Vec<_> = workers.iter().map(|r| r.get_cell()).collect();
    cells.push(d.get_cell());
    stop(&cells).await;
    Ok(Iter::new(ms, 2 * p.fan_workers * p.fan_rounds)
        .with("round_p50_us", lat.p(0.5))
        .with("round_p99_us", lat.p(0.99)))
}

// ---------------------------------------------------------------- pressure

struct Consumer;
type ConsState = (u64, Arc<Backlog>, u64, u64, Option<oneshot::Sender<u64>>);
impl Actor for Consumer {
    type Msg = u64;
    type State = ConsState;
    type Arguments = (Arc<Backlog>, u64, u64, oneshot::Sender<u64>);
    async fn pre_start(&self, _: ActorRef<u64>, a: Self::Arguments) -> Result<ConsState, Err> {
        Ok((0, a.0, a.1, a.2, Some(a.3)))
    }
    async fn handle(&self, _: ActorRef<u64>, m: u64, s: &mut ConsState) -> Result<(), Err> {
        s.0 = s.0.wrapping_add(work(m ^ s.0, s.2));
        if s.1.on_done() == s.3 {
            let _ = s.4.take().unwrap().send(s.0);
        }
        Ok(())
    }
}

async fn pressure(p: &Params) -> Result<Iter, String> {
    let bl = Arc::new(Backlog::default());
    let per = p.pr_msgs / p.pr_producers;
    let total = per * p.pr_producers;
    let (tx, rx) = oneshot::channel();
    let (cons, _) = Actor::spawn(None, Consumer, (bl.clone(), p.pr_work, total, tx))
        .await
        .map_err(e)?;
    let rss = RssPeak::start();
    let t0 = Instant::now();
    let mut hs = Vec::new();
    for pi in 0..p.pr_producers {
        let (cons, bl) = (cons.clone(), bl.clone());
        hs.push(tokio::spawn(async move {
            for i in 0..per {
                // Ractor mailboxes are unbounded: cast never waits.
                cons.cast(pi * per + i).unwrap();
                bl.on_send();
            }
        }));
    }
    for h in hs {
        h.await.map_err(e)?;
    }
    rx.await.map_err(e)?;
    let ms = ms_since(t0);
    let mib = rss.stop_mib();
    stop(&[cons.get_cell()]).await;
    Ok(Iter::new(ms, total)
        .with("peak_rss_mib", mib)
        .with("max_backlog", bl.max() as f64)
        .with("bounded", 0.0))
}

// ------------------------------------------------------------- supervision

static POISON_EVERY: AtomicU64 = AtomicU64::new(1000);

type WMsg = (u64, Option<RpcReplyPort<()>>);
type WRef = ActorRef<WMsg>;

struct Worker;
impl Actor for Worker {
    type Msg = WMsg;
    type State = Arc<AtomicU64>;
    type Arguments = Arc<AtomicU64>;
    async fn pre_start(&self, _: WRef, a: Arc<AtomicU64>) -> Result<Self::State, Err> {
        Ok(a)
    }
    async fn handle(&self, _: WRef, m: WMsg, s: &mut Self::State) -> Result<(), Err> {
        match m {
            (_, Some(r)) => {
                let _ = r.send(());
            }
            (i, None) if i % POISON_EVERY.load(Ordering::Relaxed) == 0 => panic!("poison {i}"),
            _ => {
                s.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(())
    }
}

type SupState = (Arc<Mutex<Option<WRef>>>, Arc<AtomicU64>, Arc<AtomicU64>);
struct Sup;
impl Actor for Sup {
    type Msg = ();
    type State = SupState;
    type Arguments = SupState;
    async fn pre_start(&self, me: ActorRef<()>, a: SupState) -> Result<SupState, Err> {
        let (w, _) = Actor::spawn_linked(None, Worker, a.1.clone(), me.get_cell()).await?;
        *a.0.lock().unwrap() = Some(w);
        Ok(a)
    }
    async fn handle_supervisor_evt(
        &self,
        me: ActorRef<()>,
        ev: SupervisionEvent,
        s: &mut SupState,
    ) -> Result<(), Err> {
        if let SupervisionEvent::ActorFailed(..) = ev {
            s.2.fetch_add(1, Ordering::Relaxed);
            // One-for-one restart: fresh worker with a fresh mailbox.
            let (w, _) = Actor::spawn_linked(None, Worker, s.1.clone(), me.get_cell()).await?;
            *s.0.lock().unwrap() = Some(w);
        }
        Ok(())
    }
}

async fn current(slot: &Mutex<Option<WRef>>, dead: Option<&WRef>) -> WRef {
    loop {
        let cur = slot.lock().unwrap().clone();
        if let Some(w) = cur {
            if dead.map(|d| d.get_id() != w.get_id()).unwrap_or(true) {
                return w;
            }
        }
        tokio::task::yield_now().await;
    }
}

async fn supervision(p: &Params) -> Result<Iter, String> {
    POISON_EVERY.store(p.sup_poison_every, Ordering::Relaxed);
    let slot = Arc::new(Mutex::new(None));
    let processed = Arc::new(AtomicU64::new(0));
    let restarts = Arc::new(AtomicU64::new(0));
    let (sup, _) = Actor::spawn(
        None,
        Sup,
        (slot.clone(), processed.clone(), restarts.clone()),
    )
    .await
    .map_err(e)?;
    let t0 = Instant::now();
    let mut w = current(&slot, None).await;
    let mut resent = 0u64;
    for i in 1..=p.sup_msgs {
        while w.cast((i, None)).is_err() {
            // The worker is dead: wait for the supervisor's replacement and
            // resend this message (messages already queued are gone).
            w = current(&slot, Some(&w)).await;
            resent += 1;
        }
    }
    // Drain: a call is handled after every earlier message in the mailbox.
    loop {
        match w
            .call(|r| (0, Some(r)), Some(Duration::from_secs(30)))
            .await
        {
            Ok(ractor::rpc::CallResult::Success(())) => break,
            _ => w = current(&slot, Some(&w)).await,
        }
    }
    let ms = ms_since(t0);
    let expect = p.sup_msgs - p.sup_poison();
    let got = processed.load(Ordering::Relaxed);
    let r = restarts.load(Ordering::Relaxed);
    // Poison messages queued behind a failure die with the old mailbox, so
    // restarts can be fewer than the poison count.
    check(r >= 1 && r <= p.sup_poison(), || format!("restarts {r}"))?;
    let w = slot.lock().unwrap().clone().unwrap();
    stop(&[w.get_cell(), sup.get_cell()]).await;
    Ok(Iter::new(ms, p.sup_msgs)
        .with("restarts", r as f64)
        .with("failures_handled", r as f64)
        .with("lost", expect.saturating_sub(got) as f64)
        .with("resent", resent as f64))
}

// ------------------------------------------------------------------- mixed

enum Sess {
    Add(u64),
    Compute(RpcReplyPort<u64>),
}
struct Session;
type SessState = (u64, u64, ActorRef<Stat>);
impl Actor for Session {
    type Msg = Sess;
    type State = SessState;
    type Arguments = (u64, ActorRef<Stat>);
    async fn pre_start(&self, _: ActorRef<Sess>, a: Self::Arguments) -> Result<SessState, Err> {
        Ok((0, a.0, a.1))
    }
    async fn handle(&self, _: ActorRef<Sess>, m: Sess, s: &mut SessState) -> Result<(), Err> {
        match m {
            Sess::Add(v) => s.0 = s.0.wrapping_add(v),
            Sess::Compute(r) => {
                let v = work(s.0, s.1);
                s.2.cast(Stat::Record(v))?;
                let _ = r.send(v);
            }
        }
        Ok(())
    }
}
enum Stat {
    Record(#[allow(dead_code)] u64),
    Get(RpcReplyPort<u64>),
}
struct Stats;
impl Actor for Stats {
    type Msg = Stat;
    type State = u64;
    type Arguments = ();
    async fn pre_start(&self, _: ActorRef<Stat>, _: ()) -> Result<u64, Err> {
        Ok(0)
    }
    async fn handle(&self, _: ActorRef<Stat>, m: Stat, s: &mut u64) -> Result<(), Err> {
        match m {
            Stat::Record(_) => *s += 1,
            Stat::Get(r) => {
                let _ = r.send(*s);
            }
        }
        Ok(())
    }
}

async fn mixed(p: &Params) -> Result<Iter, String> {
    let (stats, _) = Actor::spawn(None, Stats, ()).await.map_err(e)?;
    let rss = RssPeak::start();
    let t0 = Instant::now();
    let mut hs = Vec::new();
    for ci in 0..p.mix_clients {
        let (stats, n, wk) = (stats.clone(), p.mix_sessions, p.mix_work);
        hs.push(tokio::spawn(async move {
            let mut lat = Vec::with_capacity(n as usize);
            for si in 0..n {
                let t = Instant::now();
                let (s, h) = Actor::spawn(None, Session, (wk, stats.clone()))
                    .await
                    .unwrap();
                for k in 1..=3 {
                    s.cast(Sess::Add(ci * 1_000_003 + si * 7 + k)).unwrap();
                }
                let v = s.call(Sess::Compute, None).await.unwrap();
                std::hint::black_box(v.ok_msg(String::new).unwrap());
                s.stop(None);
                h.await.unwrap();
                lat.push(t.elapsed().as_secs_f64() * 1e6);
            }
            lat
        }));
    }
    let mut lat = Lat::default();
    for h in hs {
        lat.0.extend(h.await.map_err(e)?);
    }
    let ms = ms_since(t0);
    let mib = rss.stop_mib();
    let n = stats
        .call(Stat::Get, None)
        .await
        .map_err(e)?
        .ok_msg(|| "stats".to_string())?;
    let total = p.mix_clients * p.mix_sessions;
    check(n == total, || format!("stats recorded {n} of {total}"))?;
    stop(&[stats.get_cell()]).await;
    Ok(Iter::new(ms, total)
        .with("session_p50_us", lat.p(0.5))
        .with("session_p99_us", lat.p(0.99))
        .with("peak_rss_mib", mib))
}

// ------------------------------------------------------------------ driver

trait Success<T> {
    fn ok_msg(self, f: impl FnOnce() -> String) -> Result<T, String>;
}
impl<T> Success<T> for ractor::rpc::CallResult<T> {
    fn ok_msg(self, f: impl FnOnce() -> String) -> Result<T, String> {
        match self {
            ractor::rpc::CallResult::Success(v) => Ok(v),
            _ => Err(f()),
        }
    }
}

fn e(x: impl std::fmt::Debug) -> String {
    format!("{x:?}")
}

async fn stop(cells: &[ractor::ActorCell]) {
    for c in cells {
        let _ = c.stop_and_wait(None, Some(Duration::from_secs(10))).await;
    }
}

fn main() {
    let args = c::Args::parse();
    std::panic::set_hook(Box::new(|i| {
        if !i.to_string().contains("poison") {
            eprintln!("{i}");
        }
    }));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(c::threads())
        .enable_all()
        .build()
        .unwrap();
    c::run("ractor", "0.16.6", &args, |w, p, _| {
        rt.block_on(async {
            match w {
                "pingpong" => pingpong(p).await,
                "ring" => ring(p).await,
                "fanout" => fanout(p).await,
                "pressure" => pressure(p).await,
                "supervision" => supervision(p).await,
                "mixed" => mixed(p).await,
                _ => Err(format!("unknown workload {w}")),
            }
        })
    });
}
