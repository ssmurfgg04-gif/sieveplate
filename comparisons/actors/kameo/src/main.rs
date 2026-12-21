//! Kameo implementation of the actor comparison workloads.
//! Spec: `comparisons/actors/README.md`. One tokio multi-thread runtime,
//! one worker thread per core. Mailboxes are kameo's default (bounded, 64)
//! except `pressure`, which uses the shared capacity parameter.

use actor_bench_common::{self as c, check, ms_since, work, Backlog, Iter, Lat, Params, RssPeak};
use kameo::actor::{Actor, ActorRef, Spawn};
use kameo::error::Infallible;
use kameo::mailbox;
use kameo::message::{Context, Message};
use kameo::supervision::{RestartPolicy, SupervisionStrategy};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

macro_rules! simple_actor {
    ($t:ty) => {
        impl Actor for $t {
            type Args = Self;
            type Error = Infallible;
            async fn on_start(s: Self, _: ActorRef<Self>) -> Result<Self, Infallible> {
                Ok(s)
            }
        }
    };
}

// ---------------------------------------------------------------- pingpong

struct PP {
    peer: Option<ActorRef<PP>>,
    count: u64,
    n: u64,
    done: Option<oneshot::Sender<u64>>,
}
simple_actor!(PP);
struct Start(u64, oneshot::Sender<u64>);
struct Ping(ActorRef<PP>);
struct Pong;
struct Echo(u64);

impl Message<Start> for PP {
    type Reply = ();
    async fn handle(&mut self, m: Start, ctx: &mut Context<Self, ()>) {
        self.n = m.0;
        self.count = 1;
        self.done = Some(m.1);
        let me = ctx.actor_ref().clone();
        self.peer.as_ref().unwrap().tell(Ping(me)).await.unwrap();
    }
}
impl Message<Ping> for PP {
    type Reply = ();
    async fn handle(&mut self, m: Ping, _: &mut Context<Self, ()>) {
        m.0.tell(Pong).await.unwrap();
    }
}
impl Message<Pong> for PP {
    type Reply = ();
    async fn handle(&mut self, _: Pong, ctx: &mut Context<Self, ()>) {
        if self.count == self.n {
            let _ = self.done.take().unwrap().send(self.count);
        } else {
            self.count += 1;
            let me = ctx.actor_ref().clone();
            self.peer.as_ref().unwrap().tell(Ping(me)).await.unwrap();
        }
    }
}
impl Message<Echo> for PP {
    type Reply = u64;
    async fn handle(&mut self, m: Echo, _: &mut Context<Self, u64>) -> u64 {
        m.0 + 1
    }
}

fn pp(peer: Option<ActorRef<PP>>) -> PP {
    PP {
        peer,
        count: 0,
        n: 0,
        done: None,
    }
}

async fn pingpong(p: &Params) -> Result<Iter, String> {
    let pong = PP::spawn(pp(None));
    let ping = PP::spawn(pp(Some(pong.clone())));
    let (tx, rx) = oneshot::channel();
    let t0 = Instant::now();
    ping.tell(Start(p.pp_roundtrips, tx)).await.map_err(e)?;
    let got = rx.await.map_err(e)?;
    let ms = ms_since(t0);
    check(got == p.pp_roundtrips, || format!("pingpong count {got}"))?;
    let mut lat = Lat::with_capacity(p.pp_asks as usize);
    for i in 0..p.pp_asks {
        let t = Instant::now();
        let v = pong.ask(Echo(i)).await.map_err(e)?;
        lat.push(t);
        check(v == i + 1, || "echo value".into())?;
    }
    stop(&ping).await;
    stop(&pong).await;
    Ok(Iter::new(ms, 2 * p.pp_roundtrips)
        .with("ask_p50_us", lat.p(0.5))
        .with("ask_p99_us", lat.p(0.99)))
}

// -------------------------------------------------------------------- ring

struct RingA {
    next: Option<ActorRef<RingA>>,
    done: mpsc::UnboundedSender<()>,
}
simple_actor!(RingA);
struct Next(ActorRef<RingA>);
struct Tok(u64);
impl Message<Next> for RingA {
    type Reply = ();
    async fn handle(&mut self, m: Next, _: &mut Context<Self, ()>) {
        self.next = Some(m.0);
    }
}
impl Message<Tok> for RingA {
    type Reply = ();
    async fn handle(&mut self, m: Tok, _: &mut Context<Self, ()>) {
        if m.0 == 0 {
            let _ = self.done.send(());
        } else {
            self.next
                .as_ref()
                .unwrap()
                .tell(Tok(m.0 - 1))
                .await
                .unwrap();
        }
    }
}

async fn ring(p: &Params) -> Result<Iter, String> {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let st = Instant::now();
    let refs: Vec<_> = (0..p.ring_actors)
        .map(|_| {
            RingA::spawn(RingA {
                next: None,
                done: tx.clone(),
            })
        })
        .collect();
    for i in 0..refs.len() {
        refs[i]
            .tell(Next(refs[(i + 1) % refs.len()].clone()))
            .await
            .map_err(e)?;
    }
    for r in &refs {
        r.wait_for_startup().await;
    }
    let setup = ms_since(st);
    let t0 = Instant::now();
    refs[0].tell(Tok(p.ring_hops)).await.map_err(e)?;
    rx.recv().await.ok_or("ring done")?;
    let ms = ms_since(t0);
    for r in &refs {
        stop(r).await;
    }
    Ok(Iter::new(ms, p.ring_hops + 1).with("setup_ms", setup))
}

// ------------------------------------------------------------------ fanout

struct FanW {
    acc: u64,
    work: u64,
}
simple_actor!(FanW);
struct FanD {
    workers: Vec<ActorRef<FanW>>,
    pending: u64,
    round: u64,
    rounds: u64,
    acc: u64,
    t: Instant,
    lat: Vec<f64>,
    done: Option<oneshot::Sender<Vec<f64>>>,
}
simple_actor!(FanD);
struct FStart(oneshot::Sender<Vec<f64>>);
struct Work(u64, ActorRef<FanD>);
struct Done(u64);

impl FanD {
    async fn scatter(&mut self, me: &ActorRef<FanD>) {
        self.pending = self.workers.len() as u64;
        self.t = Instant::now();
        for w in &self.workers {
            w.tell(Work(self.round, me.clone())).await.unwrap();
        }
    }
}
impl Message<FStart> for FanD {
    type Reply = ();
    async fn handle(&mut self, m: FStart, ctx: &mut Context<Self, ()>) {
        self.done = Some(m.0);
        let me = ctx.actor_ref().clone();
        self.scatter(&me).await;
    }
}
impl Message<Done> for FanD {
    type Reply = ();
    async fn handle(&mut self, m: Done, ctx: &mut Context<Self, ()>) {
        self.acc ^= m.0;
        self.pending -= 1;
        if self.pending == 0 {
            self.lat.push(self.t.elapsed().as_secs_f64() * 1e6);
            self.round += 1;
            if self.round == self.rounds {
                let _ = self
                    .done
                    .take()
                    .unwrap()
                    .send(std::mem::take(&mut self.lat));
            } else {
                let me = ctx.actor_ref().clone();
                self.scatter(&me).await;
            }
        }
    }
}
impl Message<Work> for FanW {
    type Reply = ();
    async fn handle(&mut self, m: Work, _: &mut Context<Self, ()>) {
        self.acc = self.acc.wrapping_add(work(m.0 ^ self.acc, self.work));
        m.1.tell(Done(self.acc)).await.unwrap();
    }
}

async fn fanout(p: &Params) -> Result<Iter, String> {
    let workers: Vec<_> = (0..p.fan_workers)
        .map(|_| {
            FanW::spawn(FanW {
                acc: 0,
                work: p.fan_work,
            })
        })
        .collect();
    let d = FanD::spawn(FanD {
        workers: workers.clone(),
        pending: 0,
        round: 0,
        rounds: p.fan_rounds,
        acc: 0,
        t: Instant::now(),
        lat: vec![],
        done: None,
    });
    for w in &workers {
        w.wait_for_startup().await;
    }
    let (tx, rx) = oneshot::channel();
    let t0 = Instant::now();
    d.tell(FStart(tx)).await.map_err(e)?;
    let mut lat = Lat(rx.await.map_err(e)?);
    let ms = ms_since(t0);
    check(lat.0.len() as u64 == p.fan_rounds, || {
        "fanout rounds".into()
    })?;
    for w in &workers {
        stop(w).await;
    }
    stop(&d).await;
    Ok(Iter::new(ms, 2 * p.fan_workers * p.fan_rounds)
        .with("round_p50_us", lat.p(0.5))
        .with("round_p99_us", lat.p(0.99)))
}

// ---------------------------------------------------------------- pressure

struct Consumer {
    acc: u64,
    bl: Arc<Backlog>,
    work: u64,
    total: u64,
    done: Option<oneshot::Sender<u64>>,
}
simple_actor!(Consumer);
impl Message<u64> for Consumer {
    type Reply = ();
    async fn handle(&mut self, m: u64, _: &mut Context<Self, ()>) {
        self.acc = self.acc.wrapping_add(work(m ^ self.acc, self.work));
        if self.bl.on_done() == self.total {
            let _ = self.done.take().unwrap().send(self.acc);
        }
    }
}

async fn pressure(p: &Params) -> Result<Iter, String> {
    let bl = Arc::new(Backlog::default());
    let per = p.pr_msgs / p.pr_producers;
    let total = per * p.pr_producers;
    let (tx, rx) = oneshot::channel();
    let cons = Consumer::spawn_with_mailbox(
        Consumer {
            acc: 0,
            bl: bl.clone(),
            work: p.pr_work,
            total,
            done: Some(tx),
        },
        mailbox::bounded(p.pr_capacity as usize),
    );
    cons.wait_for_startup().await;
    let rss = RssPeak::start();
    let t0 = Instant::now();
    let mut hs = Vec::new();
    for pi in 0..p.pr_producers {
        let (cons, bl) = (cons.clone(), bl.clone());
        hs.push(tokio::spawn(async move {
            for i in 0..per {
                // Bounded mailbox: tell waits while the mailbox is full.
                cons.tell(pi * per + i).await.unwrap();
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
    stop(&cons).await;
    Ok(Iter::new(ms, total)
        .with("peak_rss_mib", mib)
        .with("max_backlog", bl.max() as f64)
        .with("bounded", 1.0))
}

// ------------------------------------------------------------- supervision

static POISON_EVERY: AtomicU64 = AtomicU64::new(1000);
static STARTS: AtomicU64 = AtomicU64::new(0);

#[derive(Clone)]
struct Worker {
    processed: Arc<AtomicU64>,
}
impl Actor for Worker {
    type Args = Self;
    type Error = Infallible;
    async fn on_start(s: Self, _: ActorRef<Self>) -> Result<Self, Infallible> {
        STARTS.fetch_add(1, Ordering::Relaxed);
        Ok(s)
    }
}
struct Job(u64);
struct Flush;
impl Message<Job> for Worker {
    type Reply = ();
    async fn handle(&mut self, m: Job, _: &mut Context<Self, ()>) {
        if m.0.is_multiple_of(POISON_EVERY.load(Ordering::Relaxed)) {
            panic!("poison {}", m.0);
        }
        self.processed.fetch_add(1, Ordering::Relaxed);
    }
}
impl Message<Flush> for Worker {
    type Reply = ();
    async fn handle(&mut self, _: Flush, _: &mut Context<Self, ()>) {}
}

struct Sup {
    worker: ActorRef<Worker>,
}
impl Actor for Sup {
    type Args = Arc<AtomicU64>;
    type Error = Infallible;
    fn supervision_strategy() -> SupervisionStrategy {
        SupervisionStrategy::OneForOne
    }
    async fn on_start(processed: Arc<AtomicU64>, me: ActorRef<Self>) -> Result<Self, Infallible> {
        let worker = Worker::supervise(&me, Worker { processed })
            .restart_policy(RestartPolicy::Permanent)
            .restart_limit(u32::MAX, Duration::from_secs(1))
            .spawn()
            .await;
        Ok(Sup { worker })
    }
}
struct GetWorker;
impl Message<GetWorker> for Sup {
    type Reply = ActorRef<Worker>;
    async fn handle(&mut self, _: GetWorker, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        self.worker.clone()
    }
}

async fn supervision(p: &Params) -> Result<Iter, String> {
    POISON_EVERY.store(p.sup_poison_every, Ordering::Relaxed);
    STARTS.store(0, Ordering::Relaxed);
    let processed = Arc::new(AtomicU64::new(0));
    let sup = Sup::spawn(processed.clone());
    let w = sup.ask(GetWorker).await.map_err(e)?;
    w.wait_for_startup().await;
    let t0 = Instant::now();
    let mut resent = 0u64;
    for i in 1..=p.sup_msgs {
        // Kameo restarts reuse the ActorRef and the mailbox; a tell that
        // races a restart is retried.
        while w.tell(Job(i)).await.is_err() {
            resent += 1;
            tokio::task::yield_now().await;
        }
    }
    while w.ask(Flush).await.is_err() {
        tokio::task::yield_now().await;
    }
    let ms = ms_since(t0);
    let expect = p.sup_msgs - p.sup_poison();
    let got = processed.load(Ordering::Relaxed);
    let r = STARTS.load(Ordering::Relaxed).saturating_sub(1);
    check(r >= 1 && r <= p.sup_poison(), || format!("restarts {r}"))?;
    stop(&sup).await;
    Ok(Iter::new(ms, p.sup_msgs)
        .with("restarts", r as f64)
        .with("failures_handled", r as f64)
        .with("lost", expect.saturating_sub(got) as f64)
        .with("resent", resent as f64))
}

// ------------------------------------------------------------------- mixed

struct Session {
    acc: u64,
    work: u64,
    stats: ActorRef<Stats>,
}
simple_actor!(Session);
struct Add(u64);
struct Compute;
impl Message<Add> for Session {
    type Reply = ();
    async fn handle(&mut self, m: Add, _: &mut Context<Self, ()>) {
        self.acc = self.acc.wrapping_add(m.0);
    }
}
impl Message<Compute> for Session {
    type Reply = u64;
    async fn handle(&mut self, _: Compute, _: &mut Context<Self, u64>) -> u64 {
        let v = work(self.acc, self.work);
        self.stats.tell(Record).await.unwrap();
        v
    }
}
struct Stats(u64);
simple_actor!(Stats);
struct Record;
struct Get;
impl Message<Record> for Stats {
    type Reply = ();
    async fn handle(&mut self, _: Record, _: &mut Context<Self, ()>) {
        self.0 += 1;
    }
}
impl Message<Get> for Stats {
    type Reply = u64;
    async fn handle(&mut self, _: Get, _: &mut Context<Self, u64>) -> u64 {
        self.0
    }
}

async fn mixed(p: &Params) -> Result<Iter, String> {
    let stats = Stats::spawn(Stats(0));
    let rss = RssPeak::start();
    let t0 = Instant::now();
    let mut hs = Vec::new();
    for ci in 0..p.mix_clients {
        let (stats, n, wk) = (stats.clone(), p.mix_sessions, p.mix_work);
        hs.push(tokio::spawn(async move {
            let mut lat = Vec::with_capacity(n as usize);
            for si in 0..n {
                let t = Instant::now();
                let s = Session::spawn(Session {
                    acc: 0,
                    work: wk,
                    stats: stats.clone(),
                });
                for k in 1..=3 {
                    s.tell(Add(ci * 1_000_003 + si * 7 + k)).await.unwrap();
                }
                std::hint::black_box(s.ask(Compute).await.unwrap());
                s.stop_gracefully().await.unwrap();
                s.wait_for_shutdown().await;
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
    let n = stats.ask(Get).await.map_err(e)?;
    let total = p.mix_clients * p.mix_sessions;
    check(n == total, || format!("stats recorded {n} of {total}"))?;
    stop(&stats).await;
    Ok(Iter::new(ms, total)
        .with("session_p50_us", lat.p(0.5))
        .with("session_p99_us", lat.p(0.99))
        .with("peak_rss_mib", mib))
}

// ------------------------------------------------------------------ driver

fn e(x: impl std::fmt::Debug) -> String {
    format!("{x:?}")
}

async fn stop<A: Actor>(a: &ActorRef<A>) {
    let _ = a.stop_gracefully().await;
    a.wait_for_shutdown().await;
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
    c::run("kameo", "0.22.2", &args, |w, p, _| {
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
