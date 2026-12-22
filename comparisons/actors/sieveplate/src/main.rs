//! Sieveplate implementation of the actor comparison workloads.
//! Spec: `comparisons/actors/README.md`.
//!
//! Every actor is a real Sieveplate cell: thread isolation,
//! `persist_on_turn = false` (the in-memory "fast" class, the fair match
//! for in-memory actor frameworks), so each message is a transactional
//! turn (rollback point, handler, capability-checked sends, outbox flush,
//! audit record unless `--audit none`). Cells talk only through the fabric
//! with SEND capabilities. The host runs `--vats N` vats (default: one per
//! core); cells are placed round-robin over the vats, except the two
//! pingpong cells, which share a vat (as actix's two share an arbiter).
//! A fresh host is started for every iteration, outside the timed region.

use actor_bench_common::{self as c, check, ms_since, work, Backlog, Iter, Lat, Params, RssPeak};
use sieveplate_core::{AuditLevel, Cell, CellError, CellFactory, Envelope, Port, Route, TurnCtx};
use sieveplate_engine::{CapSpec, CellSpec, Host, HostConfig, Isolation};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};

const T: Duration = Duration::from_secs(120);

// ------------------------------------------------------- completion signals

static SIG: Mutex<Option<UnboundedSender<u64>>> = Mutex::new(None);
static LAT: Mutex<Vec<f64>> = Mutex::new(Vec::new());
static BACKLOG: OnceLock<Mutex<Arc<Backlog>>> = OnceLock::new();
static PROCESSED: AtomicU64 = AtomicU64::new(0);
static WORKER_BUILDS: AtomicU64 = AtomicU64::new(0);
static FAILURES: AtomicU64 = AtomicU64::new(0);
static POISON_EVERY: AtomicU64 = AtomicU64::new(1000);

fn done(v: u64) {
    if let Some(tx) = SIG.lock().unwrap().as_ref() {
        let _ = tx.send(v);
    }
}
fn arm() -> UnboundedReceiver<u64> {
    let (tx, rx) = unbounded_channel();
    *SIG.lock().unwrap() = Some(tx);
    rx
}
fn backlog() -> Arc<Backlog> {
    BACKLOG
        .get_or_init(|| Mutex::new(Arc::new(Backlog::default())))
        .lock()
        .unwrap()
        .clone()
}

fn u64p(p: &[u8]) -> u64 {
    let mut b = [0u8; 8];
    let n = p.len().min(8);
    b[..n].copy_from_slice(&p[..n]);
    u64::from_le_bytes(b)
}
fn b(v: u64) -> Vec<u8> {
    v.to_le_bytes().to_vec()
}

// -------------------------------------------------------------------- cells

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Role {
    PP,
    Ring,
    FanW,
    FanD,
    Cons,
    Worker,
    Session,
    Stats,
}

/// One cell type for every role. `peers` and the numeric config are
/// immutable after `init` (constructor arguments in the other
/// frameworks); `count`/`acc`/`aux` are the rolled-back state.
struct Bench {
    role: Role,
    peers: Vec<String>,
    n: u64,
    k: u64,
    count: u64,
    acc: u64,
    aux: u64,
    t: Option<Instant>,
}

impl Bench {
    fn new(role: Role) -> Self {
        Bench {
            role,
            peers: vec![],
            n: 0,
            k: 0,
            count: 0,
            acc: 0,
            aux: 0,
            t: None,
        }
    }
}

#[async_trait::async_trait]
impl Cell for Bench {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        let k = env.kind.as_str();
        if k == "init" {
            let v: serde_json::Value = serde_json::from_slice(&env.payload)
                .map_err(|e| CellError::Other(format!("init: {e}")))?;
            self.peers = v["peers"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|s| s.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            self.n = v["n"].as_u64().unwrap_or(0);
            self.k = v["k"].as_u64().unwrap_or(0);
            ctx.set_reply(Vec::new());
            return Ok(());
        }
        match (self.role, k) {
            (Role::PP, "start") => {
                self.n = u64p(&env.payload);
                self.count = 1;
                ctx.send(&self.peers[0], "ping", Vec::new())?;
            }
            (Role::PP, "ping") => ctx.send(&self.peers[0], "pong", Vec::new())?,
            (Role::PP, "pong") => {
                if self.count == self.n {
                    done(self.count);
                } else {
                    self.count += 1;
                    ctx.send(&self.peers[0], "ping", Vec::new())?;
                }
            }
            (Role::PP, "echo") => ctx.set_reply(b(u64p(&env.payload) + 1)),
            (Role::Ring, "tok") => {
                let h = u64p(&env.payload);
                if h == 0 {
                    done(1);
                } else {
                    ctx.send(&self.peers[0], "tok", b(h - 1))?;
                }
            }
            (Role::FanW, "w") => {
                self.acc = self
                    .acc
                    .wrapping_add(work(u64p(&env.payload) ^ self.acc, self.k));
                ctx.send(&self.peers[0], "d", b(self.acc))?;
            }
            (Role::FanD, "start") | (Role::FanD, "d") => {
                if k == "d" {
                    self.acc ^= u64p(&env.payload);
                    self.aux -= 1;
                    if self.aux > 0 {
                        return Ok(());
                    }
                    LAT.lock()
                        .unwrap()
                        .push(self.t.unwrap().elapsed().as_secs_f64() * 1e6);
                    self.count += 1;
                    if self.count == self.n {
                        done(self.count);
                        return Ok(());
                    }
                }
                self.aux = self.peers.len() as u64;
                self.t = Some(Instant::now());
                for w in &self.peers {
                    ctx.send(w, "w", b(self.count))?;
                }
            }
            (Role::Cons, "m") => {
                self.acc = self
                    .acc
                    .wrapping_add(work(u64p(&env.payload) ^ self.acc, self.k));
                if backlog().on_done() == self.n {
                    done(self.acc);
                }
            }
            (Role::Worker, "job") => {
                let i = u64p(&env.payload);
                // A process-wide setting, as in the other Rust ports: a
                // respawned non-durable cell starts from its template and
                // has lost what `init` told it.
                if i.is_multiple_of(POISON_EVERY.load(Ordering::Relaxed)) {
                    FAILURES.fetch_add(1, Ordering::Relaxed);
                    panic!("poison {i}");
                }
                PROCESSED.fetch_add(1, Ordering::Relaxed);
            }
            (Role::Worker, "flush") => ctx.set_reply(Vec::new()),
            (Role::Session, "add") => self.acc = self.acc.wrapping_add(u64p(&env.payload)),
            (Role::Session, "compute") => {
                let v = work(self.acc, u64p(&env.payload[..8]));
                let stats = std::str::from_utf8(&env.payload[8..])
                    .map_err(|e| CellError::Other(e.to_string()))?;
                ctx.send(stats, "rec", Vec::new())?;
                ctx.set_reply(b(v));
            }
            (Role::Stats, "rec") => self.count += 1,
            (Role::Stats, "get") => ctx.set_reply(b(self.count)),
            (r, k) => return Err(CellError::Other(format!("{r:?} got '{k}'"))),
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        let mut v = Vec::with_capacity(24);
        v.extend_from_slice(&self.count.to_le_bytes());
        v.extend_from_slice(&self.acc.to_le_bytes());
        v.extend_from_slice(&self.aux.to_le_bytes());
        Ok(v)
    }

    fn restore(&mut self, d: &[u8]) -> Result<(), CellError> {
        if d.len() >= 24 {
            self.count = u64p(&d[0..8]);
            self.acc = u64p(&d[8..16]);
            self.aux = u64p(&d[16..24]);
        }
        Ok(())
    }
}

struct Factory(Role);
impl CellFactory for Factory {
    fn build(&self) -> Result<sieveplate_core::BoxedCell, CellError> {
        if self.0 == Role::Worker {
            WORKER_BUILDS.fetch_add(1, Ordering::Relaxed);
        }
        Ok(Box::new(Bench::new(self.0)))
    }
    fn descriptor(&self) -> String {
        format!("actor-compare-{:?}/v1", self.0)
    }
}

const ROLES: &[(&str, Role)] = &[
    ("bench:pp", Role::PP),
    ("bench:ring", Role::Ring),
    ("bench:fanw", Role::FanW),
    ("bench:fand", Role::FanD),
    ("bench:cons", Role::Cons),
    ("bench:worker", Role::Worker),
    ("bench:session", Role::Session),
    ("bench:stats", Role::Stats),
];

// --------------------------------------------------------------------- rig

struct Cfg {
    vats: usize,
    audit: AuditLevel,
    root: std::path::PathBuf,
}

struct Rig {
    host: Arc<Host>,
    vats: Vec<String>,
    audit: AuditLevel,
    root: std::path::PathBuf,
}

impl Rig {
    fn start(cfg: &Cfg, mailbox: usize) -> Result<Rig, String> {
        let root = cfg.root.join(format!("h{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let vats: Vec<String> = (0..cfg.vats).map(|i| format!("v{i}")).collect();
        let host = Host::start(
            HostConfig {
                host: "ac".into(),
                vats: vats.clone(),
                mailbox_capacity: mailbox,
                worker_exe: None,
                drain_on_shutdown: true,
                max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
            },
            &root,
        )
        .map_err(e)?;
        for (t, r) in ROLES {
            host.registry.register(*t, Arc::new(Factory(*r)));
        }
        Ok(Rig {
            host: Arc::new(host),
            vats,
            audit: cfg.audit,
            root,
        })
    }

    fn port(&self, vat: usize, name: &str) -> Port {
        Port::new("ac", &self.vats[vat % self.vats.len()], name)
    }

    /// Create a cell with SEND caps to `peers`.
    async fn create(&self, port: &Port, template: &str, peers: &[String]) -> Result<(), String> {
        self.create_spec(port, template, peers, 0).await
    }

    async fn create_spec(
        &self,
        port: &Port,
        template: &str,
        peers: &[String],
        max_restarts: u32,
    ) -> Result<(), String> {
        self.host
            .create_cell(&CellSpec {
                name: port.cell.to_string(),
                vat: port.vat.to_string(),
                template: template.into(),
                caps: peers
                    .iter()
                    .map(|p| CapSpec {
                        to: p.clone(),
                        rights: vec!["send".into()],
                    })
                    .collect(),
                sleep_after_ms: None,
                persist_on_turn: false,
                max_restarts,
                isolation: Isolation::Thread,
                sandbox: Default::default(),
                audit: self.audit,
            })
            .await
            .map_err(e)
    }

    async fn init(&self, port: &Port, peers: &[String], n: u64, k: u64) -> Result<(), String> {
        let j = serde_json::json!({"peers": peers, "n": n, "k": k});
        self.host
            .fabric
            .call(port.clone(), "init", serde_json::to_vec(&j).unwrap(), T)
            .await
            .map(|_| ())
            .map_err(e)
    }

    async fn tell(&self, to: &Port, kind: &str, payload: Vec<u8>) -> Result<(), String> {
        self.host
            .fabric
            .deliver(Envelope::new(to.clone(), kind, payload))
            .await
            .map_err(e)
    }

    async fn ask(&self, to: &Port, kind: &str, payload: Vec<u8>) -> Result<Vec<u8>, String> {
        self.host
            .fabric
            .call(to.clone(), kind, payload, T)
            .await
            .map_err(e)
    }

    async fn stop(self) {
        if let Ok(h) = Arc::try_unwrap(self.host) {
            h.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

async fn recv(rx: &mut UnboundedReceiver<u64>, what: &str) -> Result<u64, String> {
    tokio::time::timeout(Duration::from_secs(900), rx.recv())
        .await
        .map_err(|_| format!("{what}: timed out"))?
        .ok_or_else(|| format!("{what}: signal channel closed"))
}

// ---------------------------------------------------------------- workloads

async fn pingpong(cfg: &Cfg, p: &Params) -> Result<Iter, String> {
    let rig = Rig::start(cfg, 1024)?;
    let (ping, pong) = (rig.port(0, "ping"), rig.port(0, "pong"));
    rig.create(&ping, "bench:pp", &[pong.to_path()]).await?;
    rig.create(&pong, "bench:pp", &[ping.to_path()]).await?;
    rig.init(&ping, &[pong.to_path()], 0, 0).await?;
    rig.init(&pong, &[ping.to_path()], 0, 0).await?;
    let mut rx = arm();
    let t0 = Instant::now();
    rig.tell(&ping, "start", b(p.pp_roundtrips)).await?;
    let got = recv(&mut rx, "pingpong").await?;
    let ms = ms_since(t0);
    check(got == p.pp_roundtrips, || format!("pingpong count {got}"))?;
    let mut lat = Lat::with_capacity(p.pp_asks as usize);
    for i in 0..p.pp_asks {
        let t = Instant::now();
        let v = u64p(&rig.ask(&pong, "echo", b(i)).await?);
        lat.push(t);
        check(v == i + 1, || "echo value".into())?;
    }
    rig.stop().await;
    Ok(Iter::new(ms, 2 * p.pp_roundtrips)
        .with("ask_p50_us", lat.p(0.5))
        .with("ask_p99_us", lat.p(0.99)))
}

async fn ring(cfg: &Cfg, p: &Params) -> Result<Iter, String> {
    let rig = Rig::start(cfg, 1024)?;
    let n = p.ring_actors as usize;
    let ports: Vec<Port> = (0..n).map(|i| rig.port(i, &format!("r{i}"))).collect();
    let st = Instant::now();
    for i in 0..n {
        rig.create(&ports[i], "bench:ring", &[ports[(i + 1) % n].to_path()])
            .await?;
    }
    for i in 0..n {
        rig.init(&ports[i], &[ports[(i + 1) % n].to_path()], 0, 0)
            .await?;
    }
    let setup = ms_since(st);
    let mut rx = arm();
    let t0 = Instant::now();
    rig.tell(&ports[0], "tok", b(p.ring_hops)).await?;
    recv(&mut rx, "ring").await?;
    let ms = ms_since(t0);
    rig.stop().await;
    Ok(Iter::new(ms, p.ring_hops + 1).with("setup_ms", setup))
}

async fn fanout(cfg: &Cfg, p: &Params) -> Result<Iter, String> {
    let rig = Rig::start(cfg, 4096)?;
    let w = p.fan_workers as usize;
    let d = rig.port(w, "d");
    let ws: Vec<Port> = (0..w).map(|i| rig.port(i, &format!("w{i}"))).collect();
    let wpaths: Vec<String> = ws.iter().map(|p| p.to_path()).collect();
    for port in &ws {
        rig.create(port, "bench:fanw", &[d.to_path()]).await?;
        rig.init(port, &[d.to_path()], 0, p.fan_work).await?;
    }
    rig.create(&d, "bench:fand", &wpaths).await?;
    rig.init(&d, &wpaths, p.fan_rounds, 0).await?;
    LAT.lock().unwrap().clear();
    let mut rx = arm();
    let t0 = Instant::now();
    rig.tell(&d, "start", vec![]).await?;
    let got = recv(&mut rx, "fanout").await?;
    let ms = ms_since(t0);
    check(got == p.fan_rounds, || format!("fanout rounds {got}"))?;
    let mut lat = Lat(std::mem::take(&mut *LAT.lock().unwrap()));
    rig.stop().await;
    Ok(Iter::new(ms, 2 * p.fan_workers * p.fan_rounds)
        .with("round_p50_us", lat.p(0.5))
        .with("round_p99_us", lat.p(0.99)))
}

async fn pressure(cfg: &Cfg, p: &Params) -> Result<Iter, String> {
    // The shared capacity parameter is the per-vat mailbox bound.
    let rig = Rig::start(cfg, p.pr_capacity as usize)?;
    let per = p.pr_msgs / p.pr_producers;
    let total = per * p.pr_producers;
    let cons = rig.port(0, "cons");
    rig.create(&cons, "bench:cons", &[]).await?;
    rig.init(&cons, &[], total, p.pr_work).await?;
    let bl = Arc::new(Backlog::default());
    *BACKLOG
        .get_or_init(|| Mutex::new(bl.clone()))
        .lock()
        .unwrap() = bl.clone();
    let mut rx = arm();
    let rss = RssPeak::start();
    let t0 = Instant::now();
    let mut hs = Vec::new();
    for pi in 0..p.pr_producers {
        let (fabric, cons, bl) = (rig.host.fabric.clone(), cons.clone(), bl.clone());
        hs.push(tokio::spawn(async move {
            for i in 0..per {
                // Bounded vat mailbox: deliver waits while it is full.
                fabric
                    .deliver(Envelope::new(cons.clone(), "m", b(pi * per + i)))
                    .await
                    .unwrap();
                bl.on_send();
            }
        }));
    }
    for h in hs {
        h.await.map_err(e)?;
    }
    recv(&mut rx, "pressure").await?;
    let ms = ms_since(t0);
    let mib = rss.stop_mib();
    rig.stop().await;
    Ok(Iter::new(ms, total)
        .with("peak_rss_mib", mib)
        .with("max_backlog", bl.max() as f64)
        .with("bounded", 1.0))
}

async fn supervision(cfg: &Cfg, p: &Params) -> Result<Iter, String> {
    let rig = Rig::start(cfg, 1024)?;
    let w = rig.port(0, "worker");
    // A failed turn is rolled back and the cell keeps its mailbox. With
    // max_restarts = 0 the vat supervisor also respawns the cell from its
    // template when a processing batch ends on a failed turn (a successful
    // turn in the same batch resets the count first); `restarts` counts
    // those respawns.
    rig.create_spec(&w, "bench:worker", &[], 0).await?;
    rig.init(&w, &[], 0, p.sup_poison_every).await?;
    PROCESSED.store(0, Ordering::Relaxed);
    WORKER_BUILDS.store(0, Ordering::Relaxed);
    FAILURES.store(0, Ordering::Relaxed);
    POISON_EVERY.store(p.sup_poison_every, Ordering::Relaxed);
    let t0 = Instant::now();
    for i in 1..=p.sup_msgs {
        rig.tell(&w, "job", b(i)).await?;
    }
    rig.ask(&w, "flush", vec![]).await?;
    let ms = ms_since(t0);
    let expect = p.sup_msgs - p.sup_poison();
    let got = PROCESSED.load(Ordering::Relaxed);
    let r = WORKER_BUILDS.load(Ordering::Relaxed);
    // Counted in the handler (the vat's metric counters are aggregated
    // lazily, so a snapshot right after the flush can lag).
    let rolled = FAILURES.load(Ordering::Relaxed);
    check(rolled == p.sup_poison(), || {
        format!("failures seen {rolled}")
    })?;
    rig.stop().await;
    Ok(Iter::new(ms, p.sup_msgs)
        .with("restarts", r as f64)
        .with("failures_handled", rolled as f64)
        .with("lost", expect.saturating_sub(got) as f64)
        .with("resent", 0.0))
}

async fn mixed(cfg: &Cfg, p: &Params) -> Result<Iter, String> {
    let rig = Arc::new(Rig::start(cfg, 4096)?);
    let stats = rig.port(0, "stats");
    rig.create(&stats, "bench:stats", &[]).await?;
    let rss = RssPeak::start();
    let t0 = Instant::now();
    let mut hs = Vec::new();
    for ci in 0..p.mix_clients {
        let (rig, stats, n, wk) = (rig.clone(), stats.to_path(), p.mix_sessions, p.mix_work);
        hs.push(tokio::spawn(async move {
            let mut lat = Vec::with_capacity(n as usize);
            let mut cp = b(wk);
            cp.extend_from_slice(stats.as_bytes());
            for si in 0..n {
                let t = Instant::now();
                let name = format!("s{ci}-{si}");
                let mode = std::env::var("SP_PLACE").unwrap_or_default();
                let port = if mode == "rr" {
                    rig.port(ci as usize, &name)
                } else if mode == "skip0" {
                    rig.port(1 + (ci as usize) % (rig.vats.len() - 1), &name)
                } else if mode == "w8" {
                    // vat 0 gets 1/8 of sessions
                    let x = (ci * 1000 + si) % 8;
                    let v = if x == 0 { 0 } else { 1 + (ci as usize + si as usize) % (rig.vats.len() - 1) };
                    rig.port(v, &name)
                } else {
                    Port::new("ac", rig.host.least_loaded_vat(), &name)
                };
                let t1 = Instant::now();
                rig.create(&port, "bench:session", std::slice::from_ref(&stats))
                    .await?;
                let t2 = Instant::now();
                for k in 1..=3 {
                    rig.tell(&port, "add", b(ci * 1_000_003 + si * 7 + k))
                        .await?;
                }
                let t3 = Instant::now();
                std::hint::black_box(rig.ask(&port, "compute", cp.clone()).await?);
                let t4 = Instant::now();
                rig.host
                    .destroy_cell(&port.vat, &port.cell)
                    .await
                    .map_err(e)?;
                let t5 = Instant::now();
                PH.lock().unwrap().iter_mut().zip([t2-t1,t3-t2,t4-t3,t5-t4]).for_each(|(a,d)| *a += d.as_secs_f64());
                lat.push(t.elapsed().as_secs_f64() * 1e6);
            }
            Ok::<_, String>(lat)
        }));
    }
    let mut lat = Lat::default();
    for h in hs {
        lat.0.extend(h.await.map_err(e)??);
    }
    let ms = ms_since(t0);
    { let tot = (p.mix_clients * p.mix_sessions) as f64; let ph = PH.lock().unwrap(); eprintln!("PHASES us/session create={:.0} tells={:.0} ask={:.0} destroy={:.0}", ph[0]*1e6/tot, ph[1]*1e6/tot, ph[2]*1e6/tot, ph[3]*1e6/tot); }
    let mib = rss.stop_mib();
    let n = u64p(&rig.ask(&stats, "get", vec![]).await?);
    let total = p.mix_clients * p.mix_sessions;
    check(n == total, || format!("stats recorded {n} of {total}"))?;
    if let Ok(r) = Arc::try_unwrap(rig) {
        r.stop().await;
    }
    Ok(Iter::new(ms, total)
        .with("session_p50_us", lat.p(0.5))
        .with("session_p99_us", lat.p(0.99))
        .with("peak_rss_mib", mib))
}

// -------------------------------------------------------------- distributed

/// Node B: a host with an echo cell and a sink cell, serving SIEVE1 links
/// (hybrid post-quantum handshake, ChaCha20-Poly1305 frames: the only
/// mode Sieveplate links have) until killed.
async fn dist_server(cfg: &Cfg, listen: &str) -> Result<(), String> {
    let host = Host::start(
        HostConfig {
            host: "b".into(),
            vats: (0..cfg.vats).map(|i| format!("v{i}")).collect(),
            mailbox_capacity: 4096,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        cfg.root.join("node-b"),
    )
    .map_err(e)?;
    for (t, r) in ROLES {
        host.registry.register(*t, Arc::new(Factory(*r)));
    }
    let rig = Rig {
        host: Arc::new(host),
        vats: (0..cfg.vats).map(|i| format!("v{i}")).collect(),
        audit: cfg.audit,
        root: cfg.root.join("node-b"),
    };
    let echo = Port::new("b", "v0", "echo");
    let sink = Port::new("b", "v1", "sink");
    let sink = if cfg.vats > 1 {
        sink
    } else {
        Port::new("b", "v0", "sink")
    };
    rig.create(&echo, "bench:pp", &[]).await?;
    rig.create(&sink, "bench:stats", &[]).await?;
    let link = link_cfg(&cfg.root, "b")?;
    let net = sieveplate_fabric::serve(rig.host.fabric.clone(), listen, link)
        .await
        .map_err(e)?;
    eprintln!("sieveplate node b listening on {}", net.local_addr);
    println!("READY");
    loop {
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }
}

fn link_cfg(root: &std::path::Path, tag: &str) -> Result<sieveplate_fabric::LinkConfig, String> {
    let dir = root.join(format!("identity-{tag}"));
    let identity = sieveplate_fabric::HostIdentity::load_or_create(&dir, tag).map_err(e)?;
    let peers =
        Arc::new(sieveplate_fabric::KnownPeers::open(dir.join("known_peers.json")).map_err(e)?);
    Ok(sieveplate_fabric::LinkConfig::new(identity, peers))
}

/// Node A: the driver host. One link to node B (trust on first use).
struct Dist {
    _net: sieveplate_fabric::Network,
    host: Arc<Host>,
    echo: Port,
    sink: Port,
}

async fn dist_connect(cfg: &Cfg, peer: &str) -> Result<Dist, String> {
    let host = Host::start(
        HostConfig {
            host: "a".into(),
            vats: vec!["v0".into()],
            mailbox_capacity: 4096,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        cfg.root.join("node-a"),
    )
    .map_err(e)?;
    // Every host serves (that also starts its route announcements, which
    // the reply path to node a depends on), even one that only dials out.
    let net = sieveplate_fabric::serve(
        host.fabric.clone(),
        "127.0.0.1:0",
        link_cfg(&cfg.root, "a")?,
    )
    .await
    .map_err(e)?;
    let deadline = Instant::now() + Duration::from_secs(60);
    eprintln!("node a started; connecting to {peer}");
    loop {
        let link = link_cfg(&cfg.root, "a")?;
        let r = tokio::time::timeout(
            Duration::from_secs(15),
            sieveplate_fabric::connect_peer(&host.fabric, "b", peer, &link),
        )
        .await
        .unwrap_or_else(|_| {
            Err(sieveplate_fabric::FabricError::Codec(
                "connect timed out".into(),
            ))
        });
        match r {
            Ok(()) => {
                eprintln!("linked to node b at {peer}");
                break;
            }
            Err(err) if Instant::now() < deadline => {
                eprintln!("connect {peer}: {err:?}; retrying");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(err) => return Err(e(err)),
        }
    }
    while host.fabric.mesh().hops("b") != Some(1) {
        if Instant::now() > deadline {
            return Err("route to node b never converged".into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let sink = if cfg.vats > 1 { "v1" } else { "v0" };
    Ok(Dist {
        _net: net,
        host: Arc::new(host),
        echo: Port::new("b", "v0", "echo"),
        sink: Port::new("b", sink, "sink"),
    })
}

async fn distributed(d: &Dist, p: &Params) -> Result<Iter, String> {
    let f = &d.host.fabric;
    let mut lat = Lat::with_capacity(p.dist_asks as usize);
    let t0 = Instant::now();
    for i in 0..p.dist_asks {
        let t = Instant::now();
        let v = u64p(&f.call(d.echo.clone(), "echo", b(i), T).await.map_err(e)?);
        lat.push(t);
        check(v == i + 1, || "remote echo value".into())?;
    }
    let ms = ms_since(t0);
    let before = u64p(&f.call(d.sink.clone(), "get", vec![], T).await.map_err(e)?);
    let t1 = Instant::now();
    for i in 0..p.dist_flood {
        f.deliver(Envelope::new(d.sink.clone(), "rec", b(i)))
            .await
            .map_err(e)?;
    }
    // One link, one sink vat: the ask is handled after every earlier send.
    let after = u64p(&f.call(d.sink.clone(), "get", vec![], T).await.map_err(e)?);
    let flood_s = t1.elapsed().as_secs_f64();
    check(after - before == p.dist_flood, || {
        format!("sink saw {} of {}", after - before, p.dist_flood)
    })?;
    Ok(Iter::new(ms, p.dist_asks)
        .with("ask_p50_us", lat.p(0.5))
        .with("ask_p99_us", lat.p(0.99))
        .with("flood_msgs_per_s", p.dist_flood as f64 / flood_s))
}

// ------------------------------------------------------------------ driver

fn e(x: impl std::fmt::Debug) -> String {
    format!("{x:?}")
}

fn main() {
    let args = c::Args::parse();
    if std::env::var_os("RUST_LOG").is_some() {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_writer(std::io::stderr)
            .init();
    }
    std::panic::set_hook(Box::new(|i| {
        if !i.to_string().contains("poison") {
            eprintln!("{i}");
        }
    }));
    let audit: String = args.get("--audit").unwrap_or_else(|| "full".into());
    let cfg = Cfg {
        vats: args.get("--vats").unwrap_or_else(c::threads),
        audit: audit.parse().expect("--audit full|sampled:N|none"),
        root: args
            .get::<String>("--dir")
            .map(Into::into)
            .unwrap_or_else(std::env::temp_dir)
            .join("sieveplate-actor-compare"),
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(c::threads())
        .enable_all()
        .build()
        .unwrap();
    if args.workloads == ["dist-server"] {
        let listen: String = args
            .get("--listen")
            .unwrap_or_else(|| "0.0.0.0:7400".into());
        if let Err(err) = rt.block_on(dist_server(&cfg, &listen)) {
            eprintln!("dist-server: {err}");
            std::process::exit(1);
        }
        return;
    }
    let dist = if args.workloads.iter().any(|w| w == "distributed") {
        let peer: String = args
            .get("--peer")
            .unwrap_or_else(|| "127.0.0.1:7400".into());
        Some(
            rt.block_on(dist_connect(&cfg, &peer))
                .expect("connect to node b"),
        )
    } else {
        None
    };
    c::run(
        "sieveplate",
        option_env!("SIEVEPLATE_REV").unwrap_or("0.1.1"),
        &args,
        |w, p, _| {
            rt.block_on(async {
                match w {
                    "pingpong" => pingpong(&cfg, p).await,
                    "ring" => ring(&cfg, p).await,
                    "fanout" => fanout(&cfg, p).await,
                    "pressure" => pressure(&cfg, p).await,
                    "supervision" => supervision(&cfg, p).await,
                    "mixed" => mixed(&cfg, p).await,
                    "distributed" => distributed(dist.as_ref().ok_or("no peer")?, p).await,
                    _ => Err(format!("unknown workload {w}")),
                }
            })
        },
    );
}

static PH: std::sync::Mutex<[f64; 4]> = std::sync::Mutex::new([0.0; 4]);
