//! Savina actor benchmarks implemented natively on Sieveplate cells.
//!
//! Parameters default to the shamsimam/savina defaults (see
//! `src/main/java/edu/rice/habanero/benchmarks/*/…Config.java`):
//!
//! | bench      | Savina config                        | defaults            |
//! |------------|--------------------------------------|---------------------|
//! | pingpong   | PingPongConfig.N                     | N=40,000            |
//! | threadring | ThreadRingConfig.N / R               | N=100, R=100,000    |
//! | counting   | CountingConfig.N                     | N=1,000,000         |
//! | fjthrput   | ThroughputConfig.N / A               | N=10,000, A=60      |
//! | chameneos  | ChameneosConfig.numChameneos / numMeetings | 100 / 200,000 |
//! | big        | BigConfig.N / W                      | N=20,000, W=120     |
//!
//! Every actor is a real Sieveplate cell (thread isolation,
//! `persist_on_turn = false`, so each message is a full transactional turn:
//! rollback snapshot, handler, capability-checked sends, outbox delivery,
//! `turn.ok` audit record). Actors message each other only through the
//! fabric with SEND capabilities. Completion is signalled to the driver over
//! an in-process channel (the equivalent of Akka's awaitTermination).
//!
//! Timing: wall time from the first kick-off message to the last completion
//! signal. Cell creation + `init` is measured separately (`setup_ms`), the
//! same as the Akka/Erlang ports in `bench/savina-*` (Savina itself also
//! creates a fresh ActorSystem inside each timed iteration; that cost is not
//! included on either side here).

use crate::pct;
use serde::{Deserialize, Serialize};
use sieveplate_core::{Cell, CellError, CellFactory, Envelope, Port, TurnCtx};
use sieveplate_engine::{CapSpec, CellSpec, Host, HostConfig, Isolation};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};

/// Audit level for every actor cell (`--audit full|sampled:N|none`).
static AUDIT: Mutex<sieveplate_core::AuditLevel> = Mutex::new(sieveplate_core::AuditLevel::Full);

static SIG: Mutex<Option<UnboundedSender<u64>>> = Mutex::new(None);

fn done(v: u64) {
    if let Some(tx) = SIG.lock().unwrap_or_else(|p| p.into_inner()).as_ref() {
        let _ = tx.send(v);
    }
}

fn arm() -> UnboundedReceiver<u64> {
    let (tx, rx) = unbounded_channel();
    *SIG.lock().unwrap_or_else(|p| p.into_inner()) = Some(tx);
    rx
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Role {
    #[default]
    None,
    Ping,
    Pong,
    Ring,
    Producer,
    Counter,
    Fj,
    Mall,
    Cham,
    Big,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct Cfg {
    role: String,
    /// Full port paths of the peers this actor may send to.
    peers: Vec<String>,
    /// Self port path.
    me: String,
    n: u64,
    idx: u64,
    /// Producer batch size / number of chameneos / number of big actors.
    k: u64,
}

/// Mutable per-actor state: the part a turn may roll back. Immutable
/// configuration (peer list) lives outside the snapshot, as it would in an
/// Akka actor's constructor arguments.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
struct St {
    count: u64,
    aux: u64,
    rng: u64,
    color: u8,
    waiting: Option<u64>,
    faded: u64,
}

#[derive(Default)]
struct Actor {
    role: Role,
    cfg: Cfg,
    st: St,
}

fn u64p(p: &[u8]) -> u64 {
    let mut b = [0u8; 8];
    let n = p.len().min(8);
    b[..n].copy_from_slice(&p[..n]);
    u64::from_le_bytes(b)
}

/// Savina ChameneosHelper.complement over {0,1,2}.
fn complement(a: u8, b: u8) -> u8 {
    if a == b {
        a
    } else {
        3 - a - b
    }
}

/// Savina ThroughputConfig.performComputation(37.2).
fn perform_computation(theta: f64) {
    let sint = std::hint::black_box(theta).sin();
    let res = sint * sint;
    if res <= 0.0 {
        panic!("unrealistic res {res}");
    }
}

#[async_trait::async_trait]
impl Cell for Actor {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        let k = env.kind.as_str();
        if k == "init" {
            let cfg: Cfg = serde_json::from_slice(&env.payload)
                .map_err(|e| CellError::Other(format!("init: {e}")))?;
            self.role = match cfg.role.as_str() {
                "ping" => Role::Ping,
                "pong" => Role::Pong,
                "ring" => Role::Ring,
                "producer" => Role::Producer,
                "counter" => Role::Counter,
                "fj" => Role::Fj,
                "mall" => Role::Mall,
                "cham" => Role::Cham,
                "big" => Role::Big,
                r => return Err(CellError::Other(format!("unknown role {r}"))),
            };
            self.st = St {
                rng: (cfg.idx + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1,
                color: (cfg.idx % 3) as u8,
                aux: cfg.n,
                ..Default::default()
            };
            self.cfg = cfg;
            ctx.set_reply(Vec::new());
            return Ok(());
        }
        let c = &self.cfg;
        let s = &mut self.st;
        match (self.role, k) {
            (Role::Ping, "start") => {
                ctx.send(&c.peers[0], "ping", Vec::new())?;
                s.count = 1;
            }
            (Role::Ping, "pong") => {
                if s.count == c.n {
                    done(s.count);
                } else {
                    ctx.send(&c.peers[0], "ping", Vec::new())?;
                    s.count += 1;
                }
            }
            (Role::Pong, "ping") => ctx.send(&c.peers[0], "pong", Vec::new())?,
            (Role::Ring, "tok") => {
                let h = u64p(&env.payload);
                if h == 0 {
                    done(1);
                } else {
                    ctx.send(&c.peers[0], "tok", (h - 1).to_le_bytes().to_vec())?;
                }
            }
            (Role::Producer, "start") | (Role::Producer, "more") => {
                let todo = c.k.min(c.n - s.count);
                for _ in 0..todo {
                    ctx.send(&c.peers[0], "inc", Vec::new())?;
                }
                s.count += todo;
                if s.count < c.n {
                    ctx.send(&c.me, "more", Vec::new())?;
                } else {
                    ctx.send(&c.peers[0], "get", Vec::new())?;
                }
            }
            (Role::Counter, "inc") => s.count += 1,
            (Role::Counter, "get") => done(s.count),
            (Role::Fj, "m") => {
                perform_computation(37.2);
                s.count += 1;
                if s.count == c.n {
                    done(1);
                }
            }
            (Role::Mall, "meet") => {
                let sender = u64p(&env.payload[..8]);
                if s.aux > 0 {
                    match s.waiting.take() {
                        None => s.waiting = Some(sender),
                        Some(w) => {
                            s.aux -= 1;
                            ctx.send(&c.peers[1 + w as usize], "meet", env.payload.clone())?;
                        }
                    }
                } else {
                    ctx.send(&c.peers[1 + sender as usize], "exit", Vec::new())?;
                }
            }
            (Role::Mall, "count") => {
                s.faded += 1;
                s.count += u64p(&env.payload);
                if s.faded == c.k {
                    done(s.count);
                }
            }
            (Role::Cham, "start") => {
                let mut p = c.idx.to_le_bytes().to_vec();
                p.push(s.color);
                ctx.send(&c.peers[0], "meet", p)?;
            }
            (Role::Cham, "meet") => {
                let other = u64p(&env.payload[..8]);
                s.color = complement(s.color, env.payload[8]);
                s.count += 1;
                ctx.send(&c.peers[1 + other as usize], "chg", vec![s.color])?;
                let mut p = c.idx.to_le_bytes().to_vec();
                p.push(s.color);
                ctx.send(&c.peers[0], "meet", p)?;
            }
            (Role::Cham, "chg") => {
                s.color = env.payload[0];
                s.count += 1;
                let mut p = c.idx.to_le_bytes().to_vec();
                p.push(s.color);
                ctx.send(&c.peers[0], "meet", p)?;
            }
            (Role::Cham, "exit") => {
                ctx.send(&c.peers[0], "count", s.count.to_le_bytes().to_vec())?;
            }
            (Role::Big, "ping") => {
                let from = u64p(&env.payload) as usize;
                ctx.send(&c.peers[from], "pong", Vec::new())?;
            }
            (Role::Big, "pong") | (Role::Big, "start") => {
                if s.count == c.n {
                    done(1);
                } else {
                    s.rng ^= s.rng << 13;
                    s.rng ^= s.rng >> 7;
                    s.rng ^= s.rng << 17;
                    let t = (s.rng % c.k) as usize;
                    ctx.send(&c.peers[t], "ping", c.idx.to_le_bytes().to_vec())?;
                    s.count += 1;
                }
            }
            (r, k) => return Err(CellError::Other(format!("savina: {r:?} got '{k}'"))),
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        bincode::serialize(&self.st).map_err(|e| CellError::Other(e.to_string()))
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        self.st = bincode::deserialize(data).map_err(|e| CellError::Other(e.to_string()))?;
        Ok(())
    }
}

struct Factory;
impl CellFactory for Factory {
    fn build(&self) -> Result<sieveplate_core::BoxedCell, CellError> {
        Ok(Box::<Actor>::default())
    }
    fn descriptor(&self) -> String {
        "savina-actor/v1".into()
    }
}

pub const TEMPLATE: &str = "bench:savina";

pub fn register(host: &Host) {
    host.registry.register(TEMPLATE, Arc::new(Factory));
}

/// One actor to create: (name, role, peer indices into the same plan, n, k).
struct Plan {
    names: Vec<String>,
    roles: Vec<&'static str>,
    peers: Vec<Vec<usize>>,
    n: Vec<u64>,
    k: Vec<u64>,
}

impl Plan {
    fn new() -> Self {
        Plan {
            names: vec![],
            roles: vec![],
            peers: vec![],
            n: vec![],
            k: vec![],
        }
    }
    fn add(&mut self, name: String, role: &'static str, peers: Vec<usize>, n: u64, k: u64) {
        self.names.push(name);
        self.roles.push(role);
        self.peers.push(peers);
        self.n.push(n);
        self.k.push(k);
    }
}

pub struct Rig {
    pub host: Arc<Host>,
    pub vats: Vec<String>,
}

impl Rig {
    pub fn start(root: &std::path::Path, nvats: usize) -> anyhow::Result<Self> {
        let _ = std::fs::remove_dir_all(root);
        let vats: Vec<String> = (0..nvats).map(|i| format!("v{i}")).collect();
        let host = Host::start(
            HostConfig {
                host: "sv".into(),
                vats: vats.clone(),
                mailbox_capacity: 4096,
                worker_exe: None,
                drain_on_shutdown: true,
                max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
            },
            root,
        )?;
        register(&host);
        Ok(Rig {
            host: Arc::new(host),
            vats,
        })
    }
    pub fn port(&self, i: usize, name: &str) -> Port {
        Port::new("sv", &self.vats[i % self.vats.len()], name)
    }
}

/// Create + init every actor of a plan. Returns the port of each actor.
async fn build(rig: &Rig, plan: &Plan) -> anyhow::Result<Vec<Port>> {
    let ports: Vec<Port> = plan
        .names
        .iter()
        .enumerate()
        .map(|(i, n)| rig.port(i, n))
        .collect();
    for (i, name) in plan.names.iter().enumerate() {
        let caps = plan.peers[i]
            .iter()
            .map(|&p| CapSpec {
                to: ports[p].to_path(),
                rights: vec!["send".into()],
            })
            .collect();
        let audit = *AUDIT.lock().unwrap_or_else(|p| p.into_inner());
        rig.host
            .create_cell_deferred(&CellSpec {
                name: name.clone(),
                vat: ports[i].vat.to_string(),
                template: TEMPLATE.into(),
                caps,
                sleep_after_ms: None,
                persist_on_turn: false,
                max_restarts: 0,
                isolation: Isolation::Thread,
                sandbox: Default::default(),
                audit,
            })
            .await?;
    }
    for (i, _) in plan.names.iter().enumerate() {
        let cfg = Cfg {
            role: plan.roles[i].into(),
            peers: plan.peers[i].iter().map(|&p| ports[p].to_path()).collect(),
            me: ports[i].to_path(),
            n: plan.n[i],
            idx: i as u64,
            k: plan.k[i],
        };
        rig.host
            .fabric
            .call(
                ports[i].clone(),
                "init",
                serde_json::to_vec(&cfg)?,
                Duration::from_secs(60),
            )
            .await?;
    }
    Ok(ports)
}

async fn kick(rig: &Rig, to: &Port, kind: &str, payload: Vec<u8>) -> anyhow::Result<()> {
    rig.host
        .fabric
        .deliver(Envelope::new(to.clone(), kind, payload))
        .await?;
    Ok(())
}

#[derive(Clone, Copy)]
pub struct Params {
    pub pp_n: u64,
    pub tr_n: u64,
    pub tr_r: u64,
    pub cnt_n: u64,
    pub fj_n: u64,
    pub fj_a: u64,
    pub ch_c: u64,
    pub ch_m: u64,
    pub big_n: u64,
    pub big_w: u64,
}

impl Params {
    pub fn savina_defaults() -> Self {
        Params {
            pp_n: 40_000,
            tr_n: 100,
            tr_r: 100_000,
            cnt_n: 1_000_000,
            fj_n: 10_000,
            fj_a: 60,
            ch_c: 100,
            ch_m: 200_000,
            big_n: 20_000,
            big_w: 120,
        }
    }
    pub fn scaled(f: f64) -> Self {
        let d = Self::savina_defaults();
        let s = |v: u64| ((v as f64 * f).round() as u64).max(1);
        Params {
            pp_n: s(d.pp_n),
            tr_r: s(d.tr_r),
            cnt_n: s(d.cnt_n),
            fj_n: s(d.fj_n),
            ch_m: s(d.ch_m),
            big_n: s(d.big_n),
            ..d
        }
    }
}

/// Runs one iteration of `bench`; returns (setup_ms, run_ms, messages).
async fn iteration(
    rig: &Rig,
    bench: &str,
    p: &Params,
    it: usize,
) -> anyhow::Result<(f64, f64, u64)> {
    let pre = format!("{bench}{it}-");
    let mut plan = Plan::new();
    let st = Instant::now();
    let (expect, msgs);
    match bench {
        "pingpong" => {
            plan.add(format!("{pre}ping"), "ping", vec![1], p.pp_n, 0);
            plan.add(format!("{pre}pong"), "pong", vec![0], 0, 0);
            expect = 1;
            msgs = 2 * p.pp_n;
        }
        "threadring" => {
            for i in 0..p.tr_n as usize {
                plan.add(
                    format!("{pre}r{i}"),
                    "ring",
                    vec![(i + 1) % p.tr_n as usize],
                    0,
                    0,
                );
            }
            expect = 1;
            msgs = p.tr_r + 1;
        }
        "counting" => {
            plan.add(format!("{pre}prod"), "producer", vec![1], p.cnt_n, 1000);
            plan.add(format!("{pre}cnt"), "counter", vec![], 0, 0);
            expect = 1;
            msgs = p.cnt_n + p.cnt_n / 1000 + 1;
        }
        "fjthrput" => {
            for i in 0..p.fj_a as usize {
                plan.add(format!("{pre}w{i}"), "fj", vec![], p.fj_n, 0);
            }
            expect = p.fj_a;
            msgs = p.fj_n * p.fj_a;
        }
        "chameneos" => {
            let all: Vec<usize> = (0..=p.ch_c as usize).collect();
            plan.add(format!("{pre}mall"), "mall", all.clone(), p.ch_m, p.ch_c);
            for i in 0..p.ch_c as usize {
                plan.add(format!("{pre}c{i}"), "cham", all.clone(), 0, 0);
            }
            expect = 1;
            msgs = 4 * p.ch_m + 3 * p.ch_c;
        }
        "big" => {
            let all: Vec<usize> = (0..p.big_w as usize).collect();
            for i in 0..p.big_w as usize {
                plan.add(format!("{pre}b{i}"), "big", all.clone(), p.big_n, p.big_w);
            }
            expect = p.big_w;
            msgs = 2 * p.big_n * p.big_w;
        }
        b => anyhow::bail!("unknown savina bench {b}"),
    }
    let ports = build(rig, &plan).await?;
    // Chameneos/Big actor idx must equal the peer index: chameneos peers
    // are [mall, c0..], so the chameneo idx is its plan position - 1.
    if bench == "chameneos" {
        for (i, port) in ports.iter().enumerate().skip(1) {
            let cfg = Cfg {
                role: "cham".into(),
                peers: ports.iter().map(|p| p.to_path()).collect(),
                me: port.to_path(),
                n: 0,
                idx: (i - 1) as u64,
                k: 0,
            };
            rig.host
                .fabric
                .call(
                    port.clone(),
                    "init",
                    serde_json::to_vec(&cfg)?,
                    Duration::from_secs(60),
                )
                .await?;
        }
    }
    let setup_ms = st.elapsed().as_secs_f64() * 1e3;
    let mut rx = arm();
    let t0 = Instant::now();
    match bench {
        "pingpong" => kick(rig, &ports[0], "start", vec![]).await?,
        "threadring" => kick(rig, &ports[0], "tok", p.tr_r.to_le_bytes().to_vec()).await?,
        "counting" => kick(rig, &ports[0], "start", vec![]).await?,
        "fjthrput" => {
            for _ in 0..p.fj_n {
                for port in &ports {
                    kick(rig, port, "m", vec![]).await?;
                }
            }
        }
        "chameneos" => {
            for port in &ports[1..] {
                kick(rig, port, "start", vec![]).await?;
            }
        }
        "big" => {
            for port in &ports {
                kick(rig, port, "start", vec![]).await?;
            }
        }
        _ => unreachable!(),
    }
    let mut got = 0u64;
    while got < expect {
        let v = tokio::time::timeout(Duration::from_secs(900), rx.recv())
            .await
            .map_err(|_| anyhow::anyhow!("{bench}: timed out after {got}/{expect} completions"))?
            .ok_or_else(|| anyhow::anyhow!("signal channel closed"))?;
        if bench == "counting" && v != p.cnt_n {
            anyhow::bail!("counting: counter saw {v}, expected {}", p.cnt_n);
        }
        if bench == "chameneos" && v != 2 * p.ch_m {
            anyhow::bail!("chameneos: {v} meetings counted, expected {}", 2 * p.ch_m);
        }
        got += 1;
    }
    let run_ms = t0.elapsed().as_secs_f64() * 1e3;
    for (i, name) in plan.names.iter().enumerate() {
        let _ = rig.host.destroy_cell_deferred(&ports[i].vat, name).await;
    }
    // Keep the event log bounded across iterations (millions of turn.ok
    // records per iteration); compaction is outside the timed region.
    if let Ok(n) = rig.host.log.len() {
        let _ = rig.host.log.compact(n);
    }
    Ok((setup_ms, run_ms, msgs))
}

pub fn stats(mut v: Vec<f64>) -> serde_json::Value {
    let mean = v.iter().sum::<f64>() / v.len().max(1) as f64;
    let min = v.iter().cloned().fold(f64::INFINITY, f64::min);
    let raw = v.clone();
    serde_json::json!({
        "median_ms": pct(&mut v, 0.5), "p50_ms": pct(&mut v, 0.5), "p99_ms": pct(&mut v, 0.99),
        "min_ms": min, "mean_ms": mean, "samples_ms": raw,
    })
}

fn flag<T: std::str::FromStr>(a: &[String], name: &str, d: T) -> T {
    a.iter()
        .position(|x| x == name)
        .and_then(|i| a.get(i + 1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(d)
}

/// savina <dir> [--vats V] [--iters 7] [--warmup 2] [--only a,b] [--scale 1.0] [--audit full|sampled:N|none]
pub fn run(a: &[String]) -> anyhow::Result<()> {
    let dir = std::path::PathBuf::from(a.first().cloned().unwrap_or_else(|| "/tmp".into()));
    let nvats: usize = flag(a, "--vats", 1);
    let iters: usize = flag(a, "--iters", 7);
    let warmup: usize = flag(a, "--warmup", 2);
    let scale: f64 = flag(a, "--scale", 1.0);
    let only: String = flag(a, "--only", String::new());
    let audit: String = flag(a, "--audit", "full".to_string());
    let audit: sieveplate_core::AuditLevel = audit.parse().map_err(anyhow::Error::msg)?;
    *AUDIT.lock().unwrap_or_else(|p| p.into_inner()) = audit;
    let p = Params::scaled(scale);
    let benches = [
        "pingpong",
        "threadring",
        "counting",
        "fjthrput",
        "chameneos",
        "big",
    ];
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        for bench in benches {
            if !only.is_empty() && !only.split(',').any(|o| o == bench) {
                continue;
            }
            let rig = Rig::start(&dir.join(format!("savina-{bench}-{nvats}")), nvats)?;
            let mut runs = Vec::new();
            let mut setups = Vec::new();
            let mut msgs = 0;
            for it in 0..warmup + iters {
                let (s, r, m) = iteration(&rig, bench, &p, it).await?;
                eprintln!("savina {bench} vats={nvats} it={it} run_ms={r:.1} setup_ms={s:.1}");
                if it >= warmup {
                    runs.push(r);
                    setups.push(s);
                }
                msgs = m;
            }
            let med = pct(&mut runs.clone(), 0.5);
            let params = match bench {
                "pingpong" => serde_json::json!({"N": p.pp_n}),
                "threadring" => serde_json::json!({"N": p.tr_n, "R": p.tr_r}),
                "counting" => serde_json::json!({"N": p.cnt_n}),
                "fjthrput" => serde_json::json!({"N": p.fj_n, "A": p.fj_a}),
                "chameneos" => serde_json::json!({"numChameneos": p.ch_c, "numMeetings": p.ch_m}),
                _ => serde_json::json!({"N": p.big_n, "W": p.big_w}),
            };
            let mut j = stats(runs);
            j["suite"] = "savina".into();
            j["bench"] = bench.into();
            j["impl"] = if audit == sieveplate_core::AuditLevel::Full {
                "sieveplate".into()
            } else {
                format!("sieveplate audit={audit}").into()
            };
            j["vats"] = nvats.into();
            j["scale"] = scale.into();
            j["params"] = params;
            j["iters"] = iters.into();
            j["warmup"] = warmup.into();
            j["messages"] = msgs.into();
            j["msgs_per_s"] = ((msgs as f64) / (med / 1e3)).round().into();
            j["setup_median_ms"] = pct(&mut setups, 0.5).into();
            println!("RESULT {j}");
            let h = Arc::try_unwrap(rig.host).ok();
            if let Some(h) = h {
                h.shutdown().await;
            }
            let _ = std::fs::remove_dir_all(dir.join(format!("savina-{bench}-{nvats}")));
        }
        Ok(())
    })
}
