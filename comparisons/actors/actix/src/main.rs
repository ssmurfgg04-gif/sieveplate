//! Actix implementation of the actor comparison workloads.
//! Spec: `comparisons/actors/README.md`.
//!
//! Actix runs each actor on one single-threaded arbiter. To use every core
//! like the other frameworks, the harness starts one arbiter per core and
//! places actors round-robin over them; the two pingpong actors share an
//! arbiter (as `Actor::start` would put them). The driver runs on the
//! System thread. `--placement local` puts every actor on one arbiter. Actor-to-actor sends use `do_send` (no reply), asks use
//! `send().await`.

use actix::prelude::*;
use actix_rt::ArbiterHandle;
use actor_bench_common::{self as c, check, ms_since, work, Backlog, Iter, Lat, Params, RssPeak};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};

static ARBS: OnceLock<Vec<ArbiterHandle>> = OnceLock::new();
static NEXT: AtomicUsize = AtomicUsize::new(0);
/// `--placement local`: every actor on one arbiter (single core).
static LOCAL: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Next arbiter, round-robin (or always the first with `--placement local`).
fn arb() -> &'static ArbiterHandle {
    let a = ARBS.get().unwrap();
    if LOCAL.load(Ordering::Relaxed) {
        return &a[0];
    }
    &a[NEXT.fetch_add(1, Ordering::Relaxed) % a.len()]
}

// ---------------------------------------------------------------- pingpong

struct PP {
    peer: Option<Addr<PP>>,
    count: u64,
    n: u64,
    done: Option<oneshot::Sender<u64>>,
}
impl Actor for PP {
    type Context = Context<Self>;
}
#[derive(Message)]
#[rtype(result = "()")]
struct Start(u64, oneshot::Sender<u64>);
#[derive(Message)]
#[rtype(result = "()")]
struct Ping(Addr<PP>);
#[derive(Message)]
#[rtype(result = "()")]
struct Pong;
#[derive(Message)]
#[rtype(result = "u64")]
struct Echo(u64);

impl Handler<Start> for PP {
    type Result = ();
    fn handle(&mut self, m: Start, ctx: &mut Context<Self>) {
        self.n = m.0;
        self.count = 1;
        self.done = Some(m.1);
        self.peer.as_ref().unwrap().do_send(Ping(ctx.address()));
    }
}
impl Handler<Ping> for PP {
    type Result = ();
    fn handle(&mut self, m: Ping, _: &mut Context<Self>) {
        m.0.do_send(Pong);
    }
}
impl Handler<Pong> for PP {
    type Result = ();
    fn handle(&mut self, _: Pong, ctx: &mut Context<Self>) {
        if self.count == self.n {
            let _ = self.done.take().unwrap().send(self.count);
        } else {
            self.count += 1;
            self.peer.as_ref().unwrap().do_send(Ping(ctx.address()));
        }
    }
}
impl Handler<Echo> for PP {
    type Result = u64;
    fn handle(&mut self, m: Echo, _: &mut Context<Self>) -> u64 {
        m.0 + 1
    }
}

fn pp(peer: Option<Addr<PP>>) -> PP {
    PP {
        peer,
        count: 0,
        n: 0,
        done: None,
    }
}

async fn pingpong(p: &Params) -> Result<Iter, String> {
    let a = arb();
    let pong = PP::start_in_arbiter(a, |_| pp(None));
    let pong2 = pong.clone();
    let ping = PP::start_in_arbiter(a, move |_| pp(Some(pong2)));
    let (tx, rx) = oneshot::channel();
    let t0 = Instant::now();
    ping.do_send(Start(p.pp_roundtrips, tx));
    let got = rx.await.map_err(e)?;
    let ms = ms_since(t0);
    check(got == p.pp_roundtrips, || format!("pingpong count {got}"))?;
    let mut lat = Lat::with_capacity(p.pp_asks as usize);
    for i in 0..p.pp_asks {
        let t = Instant::now();
        let v = pong.send(Echo(i)).await.map_err(e)?;
        lat.push(t);
        check(v == i + 1, || "echo value".into())?;
    }
    stop(ping).await;
    stop(pong).await;
    Ok(Iter::new(ms, 2 * p.pp_roundtrips)
        .with("ask_p50_us", lat.p(0.5))
        .with("ask_p99_us", lat.p(0.99)))
}

// -------------------------------------------------------------------- ring

struct RingA {
    next: Option<Addr<RingA>>,
    done: mpsc::UnboundedSender<()>,
}
impl Actor for RingA {
    type Context = Context<Self>;
}
#[derive(Message)]
#[rtype(result = "()")]
struct Next(Addr<RingA>);
#[derive(Message)]
#[rtype(result = "()")]
struct Tok(u64);
impl Handler<Next> for RingA {
    type Result = ();
    fn handle(&mut self, m: Next, _: &mut Context<Self>) {
        self.next = Some(m.0);
    }
}
impl Handler<Tok> for RingA {
    type Result = ();
    fn handle(&mut self, m: Tok, _: &mut Context<Self>) {
        if m.0 == 0 {
            let _ = self.done.send(());
        } else {
            self.next.as_ref().unwrap().do_send(Tok(m.0 - 1));
        }
    }
}

async fn ring(p: &Params) -> Result<Iter, String> {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let st = Instant::now();
    let refs: Vec<_> = (0..p.ring_actors)
        .map(|_| {
            let tx = tx.clone();
            RingA::start_in_arbiter(arb(), move |_| RingA {
                next: None,
                done: tx,
            })
        })
        .collect();
    for i in 0..refs.len() {
        refs[i]
            .send(Next(refs[(i + 1) % refs.len()].clone()))
            .await
            .map_err(e)?;
    }
    let setup = ms_since(st);
    let t0 = Instant::now();
    refs[0].do_send(Tok(p.ring_hops));
    rx.recv().await.ok_or("ring done")?;
    let ms = ms_since(t0);
    for r in refs {
        stop(r).await;
    }
    Ok(Iter::new(ms, p.ring_hops + 1).with("setup_ms", setup))
}

// ------------------------------------------------------------------ fanout

struct FanW {
    acc: u64,
    work: u64,
}
impl Actor for FanW {
    type Context = Context<Self>;
}
struct FanD {
    workers: Vec<Addr<FanW>>,
    pending: u64,
    round: u64,
    rounds: u64,
    acc: u64,
    t: Instant,
    lat: Vec<f64>,
    done: Option<oneshot::Sender<Vec<f64>>>,
}
impl Actor for FanD {
    type Context = Context<Self>;
}
#[derive(Message)]
#[rtype(result = "()")]
struct FStart(oneshot::Sender<Vec<f64>>);
#[derive(Message)]
#[rtype(result = "()")]
struct Work(u64, Addr<FanD>);
#[derive(Message)]
#[rtype(result = "()")]
struct Done(u64);

impl FanD {
    fn scatter(&mut self, me: Addr<FanD>) {
        self.pending = self.workers.len() as u64;
        self.t = Instant::now();
        for w in &self.workers {
            w.do_send(Work(self.round, me.clone()));
        }
    }
}
impl Handler<FStart> for FanD {
    type Result = ();
    fn handle(&mut self, m: FStart, ctx: &mut Context<Self>) {
        self.done = Some(m.0);
        self.scatter(ctx.address());
    }
}
impl Handler<Done> for FanD {
    type Result = ();
    fn handle(&mut self, m: Done, ctx: &mut Context<Self>) {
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
                self.scatter(ctx.address());
            }
        }
    }
}
impl Handler<Work> for FanW {
    type Result = ();
    fn handle(&mut self, m: Work, _: &mut Context<Self>) {
        self.acc = self.acc.wrapping_add(work(m.0 ^ self.acc, self.work));
        m.1.do_send(Done(self.acc));
    }
}

async fn fanout(p: &Params) -> Result<Iter, String> {
    let wk = p.fan_work;
    let workers: Vec<_> = (0..p.fan_workers)
        .map(|_| FanW::start_in_arbiter(arb(), move |_| FanW { acc: 0, work: wk }))
        .collect();
    let (ws, rounds) = (workers.clone(), p.fan_rounds);
    let d = FanD::start_in_arbiter(arb(), move |_| FanD {
        workers: ws,
        pending: 0,
        round: 0,
        rounds,
        acc: 0,
        t: Instant::now(),
        lat: vec![],
        done: None,
    });
    let (tx, rx) = oneshot::channel();
    let t0 = Instant::now();
    d.do_send(FStart(tx));
    let mut lat = Lat(rx.await.map_err(e)?);
    let ms = ms_since(t0);
    check(lat.0.len() as u64 == p.fan_rounds, || {
        "fanout rounds".into()
    })?;
    for w in workers {
        stop(w).await;
    }
    stop(d).await;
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
    cap: usize,
    done: Option<oneshot::Sender<u64>>,
}
impl Actor for Consumer {
    type Context = Context<Self>;
    fn started(&mut self, ctx: &mut Context<Self>) {
        ctx.set_mailbox_capacity(self.cap);
    }
}
#[derive(Message)]
#[rtype(result = "()")]
struct Item(u64);
impl Handler<Item> for Consumer {
    type Result = ();
    fn handle(&mut self, m: Item, _: &mut Context<Self>) {
        self.acc = self.acc.wrapping_add(work(m.0 ^ self.acc, self.work));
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
    let (bl2, wk, cap) = (bl.clone(), p.pr_work, p.pr_capacity as usize);
    let cons = Consumer::start_in_arbiter(arb(), move |_| Consumer {
        acc: 0,
        bl: bl2,
        work: wk,
        total,
        cap,
        done: Some(tx),
    });
    let rss = RssPeak::start();
    let t0 = Instant::now();
    let (dtx, mut drx) = mpsc::unbounded_channel();
    for pi in 0..p.pr_producers {
        let (cons, bl, dtx) = (cons.clone(), bl.clone(), dtx.clone());
        arb().spawn(async move {
            for i in 0..per {
                // Bounded mailbox: actix has no awaiting tell, so a full
                // mailbox is retried after yielding.
                let mut m = Item(pi * per + i);
                loop {
                    match cons.try_send(m) {
                        Ok(()) => break,
                        Err(SendError::Full(back)) => {
                            m = back;
                            actix_rt::task::yield_now().await;
                        }
                        Err(SendError::Closed(_)) => panic!("consumer closed"),
                    }
                }
                bl.on_send();
            }
            let _ = dtx.send(());
        });
    }
    for _ in 0..p.pr_producers {
        drx.recv().await.ok_or("producer")?;
    }
    rx.await.map_err(e)?;
    let ms = ms_since(t0);
    let mib = rss.stop_mib();
    stop(cons).await;
    Ok(Iter::new(ms, total)
        .with("peak_rss_mib", mib)
        .with("max_backlog", bl.max() as f64)
        .with("bounded", 1.0))
}

// ------------------------------------------------------------- supervision

static RESTARTS: AtomicU64 = AtomicU64::new(0);

struct Worker {
    processed: Arc<AtomicU64>,
    poison_every: u64,
}
impl Actor for Worker {
    type Context = Context<Self>;
}
impl Supervised for Worker {
    fn restarting(&mut self, _: &mut Context<Self>) {
        RESTARTS.fetch_add(1, Ordering::Relaxed);
    }
}
#[derive(Message)]
#[rtype(result = "()")]
struct Job(u64);
#[derive(Message)]
#[rtype(result = "()")]
struct Flush;
impl Handler<Job> for Worker {
    type Result = ();
    fn handle(&mut self, m: Job, ctx: &mut Context<Self>) {
        if m.0.is_multiple_of(self.poison_every) {
            // Actix does not recover from a panic in a handler (it unwinds
            // the arbiter), so failure is signalled the supported way.
            ctx.stop();
            return;
        }
        self.processed.fetch_add(1, Ordering::Relaxed);
    }
}
impl Handler<Flush> for Worker {
    type Result = ();
    fn handle(&mut self, _: Flush, _: &mut Context<Self>) {}
}

async fn supervision(p: &Params) -> Result<Iter, String> {
    RESTARTS.store(0, Ordering::Relaxed);
    let processed = Arc::new(AtomicU64::new(0));
    let (pr, pe) = (processed.clone(), p.sup_poison_every);
    let w = Supervisor::start_in_arbiter(arb(), move |_| Worker {
        processed: pr,
        poison_every: pe,
    });
    let t0 = Instant::now();
    for i in 1..=p.sup_msgs {
        w.do_send(Job(i));
    }
    let mut resent = 0u64;
    while w.send(Flush).await.is_err() {
        resent += 1;
    }
    let ms = ms_since(t0);
    let expect = p.sup_msgs - p.sup_poison();
    let got = processed.load(Ordering::Relaxed);
    let r = RESTARTS.load(Ordering::Relaxed);
    check(r >= 1 && r <= p.sup_poison(), || format!("restarts {r}"))?;
    drop(w);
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
    stats: Addr<Stats>,
}
impl Actor for Session {
    type Context = Context<Self>;
}
#[derive(Message)]
#[rtype(result = "()")]
struct Add(u64);
#[derive(Message)]
#[rtype(result = "u64")]
struct Compute;
impl Handler<Add> for Session {
    type Result = ();
    fn handle(&mut self, m: Add, _: &mut Context<Self>) {
        self.acc = self.acc.wrapping_add(m.0);
    }
}
impl Handler<Compute> for Session {
    type Result = u64;
    fn handle(&mut self, _: Compute, _: &mut Context<Self>) -> u64 {
        let v = work(self.acc, self.work);
        self.stats.do_send(Record);
        v
    }
}
struct Stats(u64);
impl Actor for Stats {
    type Context = Context<Self>;
}
#[derive(Message)]
#[rtype(result = "()")]
struct Record;
#[derive(Message)]
#[rtype(result = "u64")]
struct Get;
impl Handler<Record> for Stats {
    type Result = ();
    fn handle(&mut self, _: Record, _: &mut Context<Self>) {
        self.0 += 1;
    }
}
impl Handler<Get> for Stats {
    type Result = u64;
    fn handle(&mut self, _: Get, _: &mut Context<Self>) -> u64 {
        self.0
    }
}

/// Stop request every actor here understands: the reply is sent once the
/// actor has entered its stopping state.
#[derive(Message)]
#[rtype(result = "()")]
struct Stop;
macro_rules! stoppable {
    ($($t:ty),*) => {$(
        impl Handler<Stop> for $t {
            type Result = ();
            fn handle(&mut self, _: Stop, ctx: &mut Context<Self>) {
                ctx.stop();
            }
        }
    )*};
}
stoppable!(PP, RingA, FanW, FanD, Consumer, Session, Stats);

async fn stop<A>(a: Addr<A>)
where
    A: Actor<Context = Context<A>> + Handler<Stop>,
{
    let _ = a.send(Stop).await;
}

async fn mixed(p: &Params) -> Result<Iter, String> {
    let stats = Stats::start_in_arbiter(arb(), |_| Stats(0));
    let rss = RssPeak::start();
    let t0 = Instant::now();
    let (ltx, mut lrx) = mpsc::unbounded_channel::<Vec<f64>>();
    for ci in 0..p.mix_clients {
        let (stats, n, wk, ltx) = (stats.clone(), p.mix_sessions, p.mix_work, ltx.clone());
        // Each client runs on an arbiter and starts its sessions there.
        arb().spawn(async move {
            let mut lat = Vec::with_capacity(n as usize);
            for si in 0..n {
                let t = Instant::now();
                let s = Session {
                    acc: 0,
                    work: wk,
                    stats: stats.clone(),
                }
                .start();
                for k in 1..=3 {
                    s.do_send(Add(ci * 1_000_003 + si * 7 + k));
                }
                std::hint::black_box(s.send(Compute).await.unwrap());
                s.send(Stop).await.unwrap();
                lat.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let _ = ltx.send(lat);
        });
    }
    let mut lat = Lat::default();
    for _ in 0..p.mix_clients {
        lat.0.extend(lrx.recv().await.ok_or("client")?);
    }
    let ms = ms_since(t0);
    let mib = rss.stop_mib();
    let n = stats.send(Get).await.map_err(e)?;
    let total = p.mix_clients * p.mix_sessions;
    check(n == total, || format!("stats recorded {n} of {total}"))?;
    stop(stats).await;
    Ok(Iter::new(ms, total)
        .with("session_p50_us", lat.p(0.5))
        .with("session_p99_us", lat.p(0.99))
        .with("peak_rss_mib", mib))
}

// ------------------------------------------------------------------ driver

fn e(x: impl std::fmt::Debug) -> String {
    format!("{x:?}")
}

fn main() {
    let args = c::Args::parse();
    let local = args.get::<String>("--placement").as_deref() == Some("local");
    LOCAL.store(local, Ordering::Relaxed);
    let sys = System::new();
    let arbiters: Vec<Arbiter> =
        sys.block_on(async { (0..c::threads()).map(|_| Arbiter::new()).collect() });
    let _ = ARBS.set(arbiters.iter().map(|a| a.handle()).collect());
    c::run("actix", "0.13.6", &args, |w, p, _| {
        NEXT.store(0, Ordering::Relaxed);
        sys.block_on(async {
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
    for a in &arbiters {
        a.stop();
    }
}
