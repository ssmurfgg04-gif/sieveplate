//! N-host message fabric: scaling and link sync past two machines.
//!
//! * `mesh-scale <nodes> <load_s> <conc> <cells> [legacy]` — the driver.
//!   Spawns `nodes` host PROCESSES that link into a full mesh over SIEVE1
//!   (hybrid post-quantum handshake, sealed frames), then measures:
//!   1. convergence: start -> every host has a direct route to every other;
//!   2. steady load: every host runs `conc` callers doing remote `add`
//!      asks on random counter cells of random OTHER hosts; total asks/s,
//!      p50/p99 per host, and CPU microseconds per ask over the cluster;
//!   3. exactly-once: every counter is read back; per host the sum must
//!      lie in `acked ..= acked + uncertain`;
//!   4. partition (when `SIEVE_PARTITION_CMD` is set): survivors keep
//!      loading while the last host is cut off (packets dropped silently)
//!      and then healed: time until survivors declare its link dead, their
//!      throughput before / during / after, time until links come back,
//!      and the exactly-once check again across the partition; then the
//!      last host is killed and restarted, and the time until every link
//!      is back is measured.
//!
//!   `legacy` runs the hosts as they behaved before link liveness: no idle
//!   timeout, each link dialed once and never redialed.
//! * `mesh-node <idx> <nodes> <base_port> <cells> <legacy>` — one host.
//!
//! Environment (all optional):
//! * `SIEVE_NODE_ADDRS` — comma list of host IPs, one per node (default
//!   127.0.0.1 for all; ports are `base_port + idx`).
//! * `SIEVE_NODE_WRAP` — command prefix for node `{i}`, e.g.
//!   `ip netns exec sv{i}` to put each node in its own network namespace.
//! * `SIEVE_PARTITION_CMD` — shell command with `{action}` (`cut` | `heal`)
//!   and `{i}` (node index).

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context};
use sieveplate_core::Port;
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use sieveplate_fabric::{HostIdentity, KnownPeers, LinkConfig};
use tokio::io::AsyncBufReadExt;

use crate::pct;

const CALL_TIMEOUT: Duration = Duration::from_secs(2);

fn node_name(i: usize) -> String {
    format!("m{i}")
}

/// Process CPU seconds (user + system).
pub fn cpu_s() -> f64 {
    let s = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    // Fields after the ")" of the command name: state is field 3.
    let rest = s.rsplit_once(')').map(|x| x.1).unwrap_or("");
    let f: Vec<&str> = rest.split_whitespace().collect();
    let t = |i: usize| f.get(i).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
    (t(11) + t(12)) / 100.0
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

// ---------------------------------------------------------------- node

pub fn node(a: &[String]) -> anyhow::Result<()> {
    let idx: usize = a[0].parse()?;
    let n: usize = a[1].parse()?;
    let base: u16 = a[2].parse()?;
    let ncells: usize = a[3].parse()?;
    let legacy = a.get(4).is_some_and(|s| s == "legacy");
    let ips = crate::netns::node_ips(n);
    let me = node_name(idx);
    // Host data is fresh per process; the identity survives a restart (a
    // restarted host keeps its keys, or TOFU-pinned peers reject it).
    let home = std::env::temp_dir().join(format!("sieve-mesh-{base}-{me}"));
    let root = home.join(format!("data-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let host = Arc::new(Host::start(
            HostConfig {
                host: me.clone(),
                vats: vec!["v0".into(), "v1".into()],
                mailbox_capacity: 4096,
                worker_exe: None,
                drain_on_shutdown: false,
                max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
            },
            &root,
        )?);
        for j in 0..ncells {
            host.create_cell_deferred(&CellSpec {
                name: format!("c{j}"),
                vat: format!("v{}", j % 2),
                template: "builtin:counter".into(),
                caps: vec![],
                sleep_after_ms: None,
                persist_on_turn: false,
                max_restarts: 3,
                isolation: Isolation::Thread,
                sandbox: Default::default(),
                audit: Default::default(),
            })
            .await?;
        }
        let dir = home.join("identity");
        let identity = HostIdentity::load_or_create(&dir, &me)?;
        let peers = Arc::new(KnownPeers::open(dir.join("known_peers.json"))?);
        let mut link = LinkConfig::new(identity, peers);
        if legacy {
            link = link.with_idle_timeout(None);
        }
        let listen = format!("{}:{}", ips[idx], base + idx as u16);
        let _net = sieveplate_fabric::serve(host.fabric.clone(), &listen, link.clone()).await?;
        // The lower index dials the higher one: one link per pair.
        for (j, ip) in ips.iter().enumerate().take(n).skip(idx + 1) {
            let addr = format!("{ip}:{}", base + j as u16);
            if legacy {
                let (f, l, peer) = (host.fabric.clone(), link.clone(), node_name(j));
                tokio::spawn(async move {
                    // Old behaviour: dial until the peer is up, then never
                    // again (`sieve run` dialed each peer once at start).
                    loop {
                        if sieveplate_fabric::connect_peer(&f, &peer, &addr, &l)
                            .await
                            .is_ok()
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                });
            } else {
                let _ = sieveplate_fabric::keep_linked(
                    &host.fabric,
                    &node_name(j),
                    &addr,
                    link.clone(),
                );
            }
        }
        say(&format!("READY {me}"));
        let t0 = Instant::now();
        {
            let host = host.clone();
            tokio::spawn(async move {
                loop {
                    if (0..n)
                        .filter(|j| *j != idx)
                        .all(|j| host.fabric.mesh().hops(&node_name(j)) == Some(1))
                    {
                        say(&format!("LINKED {:.1}", t0.elapsed().as_secs_f64() * 1e3));
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            });
        }
        let mut lines = tokio::io::BufReader::new(tokio::io::stdin()).lines();
        while let Some(line) = lines.next_line().await? {
            let host = host.clone();
            tokio::spawn(async move {
                if let Err(e) = command(host, idx, n, ncells, &line).await {
                    say(&format!("ERROR {e}"));
                }
            });
        }
        Ok(())
    })
}

fn say(s: &str) {
    let mut o = std::io::stdout().lock();
    let _ = writeln!(o, "{s}");
    let _ = o.flush();
}

async fn command(
    host: Arc<Host>,
    idx: usize,
    n: usize,
    ncells: usize,
    line: &str,
) -> anyhow::Result<()> {
    let w: Vec<&str> = line.split_whitespace().collect();
    match w.first().copied() {
        Some("LOAD") => {
            let secs: f64 = w[1].parse()?;
            let conc: usize = w[2].parse()?;
            load(host, idx, n, ncells, secs, conc).await
        }
        Some("PEERS") => {
            let up: Vec<String> = (0..n)
                .filter(|j| *j != idx && host.fabric.mesh().hops(&node_name(*j)) == Some(1))
                .map(|j| j.to_string())
                .collect();
            say(&format!("PEERS {}", up.join(",")));
            Ok(())
        }
        Some("SUM") => {
            let mut sum = 0u64;
            for j in 0..ncells {
                let v = host
                    .fabric
                    .call(
                        Port::new(&host.host, format!("v{}", j % 2), format!("c{j}")),
                        "get",
                        vec![],
                        Duration::from_secs(5),
                    )
                    .await?;
                sum += u64::from_le_bytes(v[..8].try_into()?);
            }
            say(&format!("SUM {sum}"));
            Ok(())
        }
        _ => Err(anyhow!("unknown command {line:?}")),
    }
}

async fn load(
    host: Arc<Host>,
    idx: usize,
    n: usize,
    ncells: usize,
    secs: f64,
    conc: usize,
) -> anyhow::Result<()> {
    let stop = Arc::new(AtomicBool::new(false));
    let t0 = Instant::now();
    let slots = secs.ceil() as usize + 1;
    // Per second: ok / err; per target: acked / uncertain.
    let ok_s: Arc<Vec<AtomicU64>> = Arc::new((0..slots).map(|_| AtomicU64::new(0)).collect());
    let err_s: Arc<Vec<AtomicU64>> = Arc::new((0..slots).map(|_| AtomicU64::new(0)).collect());
    let acked: Arc<Vec<AtomicU64>> = Arc::new((0..n).map(|_| AtomicU64::new(0)).collect());
    let unc: Arc<Vec<AtomicU64>> = Arc::new((0..n).map(|_| AtomicU64::new(0)).collect());
    let lat = Arc::new(Mutex::new(Vec::<f64>::new()));
    let c0 = cpu_s();
    let mut js = tokio::task::JoinSet::new();
    for k in 0..conc {
        let (host, stop, ok_s, err_s, acked, unc, lat) = (
            host.clone(),
            stop.clone(),
            ok_s.clone(),
            err_s.clone(),
            acked.clone(),
            unc.clone(),
            lat.clone(),
        );
        js.spawn(async move {
            let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ ((idx as u64) << 32) ^ (k as u64 + 1));
            let mut mine = Vec::with_capacity(1 << 16);
            while !stop.load(Ordering::Relaxed) {
                let mut t = rng.below(n - 1);
                if t >= idx {
                    t += 1;
                }
                // A client that knows the membership skips hosts with no
                // route (declared dead); until then it does not know.
                if host.fabric.mesh().hops(&node_name(t)).is_none() {
                    let alive: Vec<usize> = (0..n)
                        .filter(|j| *j != idx && host.fabric.mesh().hops(&node_name(*j)).is_some())
                        .collect();
                    if alive.is_empty() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                    t = alive[rng.below(alive.len())];
                }
                let c = rng.below(ncells);
                let port = Port::new(node_name(t), format!("v{}", c % 2), format!("c{c}"));
                let st = Instant::now();
                let r = host
                    .fabric
                    .call(port, "add", 1u64.to_le_bytes().to_vec(), CALL_TIMEOUT)
                    .await;
                let sec = (t0.elapsed().as_secs_f64() as usize).min(slots - 1);
                match r {
                    Ok(_) => {
                        ok_s[sec].fetch_add(1, Ordering::Relaxed);
                        acked[t].fetch_add(1, Ordering::Relaxed);
                        mine.push(st.elapsed().as_secs_f64() * 1e6);
                    }
                    Err(_) => {
                        // Sent or not, the outcome is unknown to us.
                        err_s[sec].fetch_add(1, Ordering::Relaxed);
                        unc[t].fetch_add(1, Ordering::Relaxed);
                        // A real client backs off a failing target.
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
            lat.lock().unwrap().extend(mine);
        });
    }
    tokio::time::sleep(Duration::from_secs_f64(secs)).await;
    stop.store(true, Ordering::Relaxed);
    while js.join_next().await.is_some() {}
    let wall = t0.elapsed().as_secs_f64();
    let cpu = cpu_s() - c0;
    let mut l = std::mem::take(&mut *lat.lock().unwrap());
    let total: u64 = acked.iter().map(|a| a.load(Ordering::Relaxed)).sum();
    let v = |x: &Arc<Vec<AtomicU64>>| {
        x.iter()
            .map(|a| a.load(Ordering::Relaxed))
            .collect::<Vec<_>>()
    };
    say(&format!(
        "LOADRESULT {}",
        serde_json::json!({
            "node": idx, "wall_s": wall, "cpu_s": cpu, "asks": total,
            "asks_s": total as f64 / wall,
            "p50_us": pct(&mut l, 0.5), "p99_us": pct(&mut l, 0.99),
            "ok_per_s": v(&ok_s), "err_per_s": v(&err_s),
            "acked_to": v(&acked), "uncertain_to": v(&unc),
        })
    ));
    Ok(())
}

// --------------------------------------------------------------- driver

struct NodeProc {
    child: Child,
    stdin: ChildStdin,
}

struct Cluster {
    nodes: Vec<NodeProc>,
    rx: mpsc::Receiver<(usize, String)>,
    /// Lines not yet consumed, per node.
    pending: Vec<Vec<String>>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for p in &mut self.nodes {
            let _ = p.child.kill();
            let _ = p.child.wait();
        }
    }
}

impl Cluster {
    fn send(&mut self, i: usize, line: &str) -> anyhow::Result<()> {
        writeln!(self.nodes[i].stdin, "{line}")?;
        self.nodes[i].stdin.flush()?;
        Ok(())
    }

    /// Next line from node `i` starting with `prefix` (others are kept).
    fn expect(&mut self, i: usize, prefix: &str, limit: Duration) -> anyhow::Result<String> {
        let deadline = Instant::now() + limit;
        loop {
            if let Some(k) = self.pending[i].iter().position(|l| l.starts_with(prefix)) {
                return Ok(self.pending[i].remove(k));
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(anyhow!("node {i}: no {prefix:?} within {limit:?}"));
            }
            match self.rx.recv_timeout(left) {
                Ok((j, l)) => {
                    if l.starts_with("ERROR") {
                        eprintln!("node {j}: {l}");
                    }
                    self.pending[j].push(l)
                }
                Err(_) => return Err(anyhow!("node {i}: no {prefix:?} within {limit:?}")),
            }
        }
    }

    fn peers(&mut self, i: usize) -> anyhow::Result<Vec<usize>> {
        self.send(i, "PEERS")?;
        let l = self.expect(i, "PEERS", Duration::from_secs(10))?;
        Ok(l["PEERS".len()..]
            .split(',')
            .filter_map(|s| s.trim().parse().ok())
            .collect())
    }

    fn sum(&mut self, i: usize) -> anyhow::Result<u64> {
        self.send(i, "SUM")?;
        let l = self.expect(i, "SUM", Duration::from_secs(60))?;
        Ok(l[4..].trim().parse()?)
    }
}

fn spawn_node(
    i: usize,
    n: usize,
    base: u16,
    ncells: usize,
    legacy: bool,
    tx: mpsc::Sender<(usize, String)>,
) -> anyhow::Result<NodeProc> {
    let exe = std::env::current_exe()?;
    let mut argv = crate::netns::wrap_cmd(i);
    argv.push(exe.to_string_lossy().into_owned());
    argv.extend([
        "mesh-node".into(),
        i.to_string(),
        n.to_string(),
        base.to_string(),
        ncells.to_string(),
        if legacy {
            "legacy".into()
        } else {
            "current".into()
        },
    ]);
    let mut child = Command::new(&argv[0])
        .args(&argv[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .with_context(|| format!("spawn node {i}: {argv:?}"))?;
    let out = child.stdout.take().unwrap();
    let stdin = child.stdin.take().unwrap();
    std::thread::spawn(move || {
        for l in BufReader::new(out).lines().map_while(Result::ok) {
            if tx.send((i, l)).is_err() {
                break;
            }
        }
    });
    Ok(NodeProc { child, stdin })
}

fn spawn_cluster(
    n: usize,
    base: u16,
    ncells: usize,
    legacy: bool,
) -> anyhow::Result<(Cluster, mpsc::Sender<(usize, String)>)> {
    let (tx, rx) = mpsc::channel();
    let mut nodes = Vec::new();
    for i in 0..n {
        nodes.push(spawn_node(i, n, base, ncells, legacy, tx.clone())?);
    }
    Ok((
        Cluster {
            nodes,
            rx,
            pending: vec![Vec::new(); n],
        },
        tx,
    ))
}

/// Time until every survivor and `victim` see each other directly.
fn await_relink(
    c: &mut Cluster,
    surv: &[usize],
    victim: usize,
    n: usize,
    limit: Duration,
) -> anyhow::Result<Option<f64>> {
    let t = Instant::now();
    while t.elapsed() < limit {
        let mut all_back = true;
        for &i in surv {
            if !c.peers(i)?.contains(&victim) {
                all_back = false;
                break;
            }
        }
        if all_back && c.peers(victim)?.len() == n - 1 {
            return Ok(Some(t.elapsed().as_secs_f64() * 1e3));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Ok(None)
}

/// Parsed LOADRESULT lines.
fn load_all(
    c: &mut Cluster,
    who: &[usize],
    secs: f64,
    conc: usize,
) -> anyhow::Result<Vec<serde_json::Value>> {
    for &i in who {
        c.send(i, &format!("LOAD {secs} {conc}"))?;
    }
    let mut out = Vec::new();
    for &i in who {
        let l = c.expect(i, "LOADRESULT", Duration::from_secs_f64(secs + 120.0))?;
        out.push(serde_json::from_str(&l["LOADRESULT ".len()..])?);
    }
    Ok(out)
}

fn arr(v: &serde_json::Value, k: &str) -> Vec<u64> {
    v[k].as_array()
        .map(|a| a.iter().map(|x| x.as_u64().unwrap_or(0)).collect())
        .unwrap_or_default()
}

fn sums(c: &mut Cluster, n: usize) -> anyhow::Result<Vec<u64>> {
    (0..n).map(|t| c.sum(t)).collect()
}

/// Exactly-once since `before`: per host the counter growth must lie in
/// `acked ..= acked + uncertain`. Returns (lost, duplicated).
fn check(
    c: &mut Cluster,
    before: &[u64],
    acked: &[u64],
    unc: &[u64],
) -> anyhow::Result<(u64, u64)> {
    let (mut lost, mut dup) = (0, 0);
    for t in 0..before.len() {
        let s = c.sum(t)? - before[t];
        if s < acked[t] {
            lost += acked[t] - s;
            eprintln!("LOSS node {t}: +{s} < acked {}", acked[t]);
        }
        if s > acked[t] + unc[t] {
            dup += s - acked[t] - unc[t];
            eprintln!(
                "DUP node {t}: +{s} > acked {} + uncertain {}",
                acked[t], unc[t]
            );
        }
    }
    Ok((lost, dup))
}

pub fn drive(a: &[String]) -> anyhow::Result<()> {
    let n: usize = a.first().and_then(|s| s.parse().ok()).unwrap_or(3);
    let secs: f64 = a.get(1).and_then(|s| s.parse().ok()).unwrap_or(10.0);
    let conc: usize = a.get(2).and_then(|s| s.parse().ok()).unwrap_or(16);
    let ncells: usize = a.get(3).and_then(|s| s.parse().ok()).unwrap_or(64);
    let legacy = a.get(4).is_some_and(|s| s == "legacy");
    let base: u16 = std::env::var("SIEVE_MESH_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(7600);
    if n < 2 {
        return Err(anyhow!("need at least 2 nodes"));
    }
    crate::netns::require_netns()?;
    for i in 0..n {
        let _ = std::fs::remove_dir_all(
            std::env::temp_dir().join(format!("sieve-mesh-{base}-{}", node_name(i))),
        );
    }
    let t0 = Instant::now();
    let (mut c, tx) = spawn_cluster(n, base, ncells, legacy)?;
    for i in 0..n {
        c.expect(i, "READY", Duration::from_secs(60))?;
    }
    let started = t0.elapsed().as_secs_f64() * 1e3;
    let mut linked = Vec::new();
    for i in 0..n {
        let l = c.expect(i, "LINKED", Duration::from_secs(60))?;
        linked.push(l[7..].trim().parse::<f64>().unwrap_or(0.0));
    }
    let converge_ms = linked.iter().cloned().fold(0.0, f64::max);
    // Warm-up, then the measured steady state on every host at once.
    let all: Vec<usize> = (0..n).collect();
    load_all(&mut c, &all, 2.0, conc)?;
    let before = sums(&mut c, n)?;
    let res = load_all(&mut c, &all, secs, conc)?;
    let mut acked = vec![0u64; n];
    let mut unc = vec![0u64; n];
    let (mut asks, mut cpu, mut errs) = (0u64, 0.0, 0u64);
    let mut p50s = Vec::new();
    let mut p99s = Vec::new();
    for r in &res {
        asks += r["asks"].as_u64().unwrap_or(0);
        cpu += r["cpu_s"].as_f64().unwrap_or(0.0);
        errs += arr(r, "err_per_s").iter().sum::<u64>();
        p50s.push(r["p50_us"].as_f64().unwrap_or(0.0));
        p99s.push(r["p99_us"].as_f64().unwrap_or(0.0));
        for (t, x) in arr(r, "acked_to").iter().enumerate() {
            acked[t] += x;
        }
        for (t, x) in arr(r, "uncertain_to").iter().enumerate() {
            unc[t] += x;
        }
    }
    let wall = res
        .iter()
        .map(|r| r["wall_s"].as_f64().unwrap_or(secs))
        .fold(0.0, f64::max);
    let (lost, dup) = check(&mut c, &before, &acked, &unc)?;
    println!(
        "RESULT {}",
        serde_json::json!({
            "bench": "mesh-steady", "nodes": n, "legacy": legacy, "netns": crate::netns::wrapped(), "conc_per_node": conc,
            "cells_per_node": ncells, "converge_ms": converge_ms,
            "asks_s": asks as f64 / wall, "asks_s_per_node": asks as f64 / wall / n as f64,
            "errors": errs,
            "p50_us_median": pct(&mut p50s.clone(), 0.5), "p99_us_max": p99s.iter().cloned().fold(0.0, f64::max),
            "cpu_us_per_ask": if asks > 0 { cpu * 1e6 / asks as f64 } else { 0.0 },
            "cpu_cores_used": cpu / wall, "start_ms": started,
            "acked": acked.iter().sum::<u64>(), "uncertain": unc.iter().sum::<u64>(),
            "lost": lost, "duplicates": dup,
        })
    );
    let before = sums(&mut c, n)?;
    if std::env::var("SIEVE_PARTITION_CMD").is_err() {
        return Ok(());
    }

    // ---- partition: cut the last host off, then heal it.
    let victim = n - 1;
    let surv: Vec<usize> = (0..victim).collect();
    let plen = 26.0;
    let (cut_at, heal_at) = (5.0, 15.0);
    for &i in &surv {
        c.send(i, &format!("LOAD {plen} {conc}"))?;
    }
    let lt0 = Instant::now();
    std::thread::sleep(Duration::from_secs_f64(cut_at));
    crate::netns::partition("cut", victim)?;
    let cut = Instant::now();
    // Detection: every survivor has dropped its direct route to the victim.
    let mut detect_ms = None;
    while cut.elapsed() < Duration::from_secs_f64(heal_at - cut_at - 0.5) {
        let mut all_gone = true;
        for &i in &surv {
            if c.peers(i)?.contains(&victim) {
                all_gone = false;
                break;
            }
        }
        if all_gone {
            detect_ms = Some(cut.elapsed().as_secs_f64() * 1e3);
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let wait = Duration::from_secs_f64(heal_at).saturating_sub(lt0.elapsed());
    std::thread::sleep(wait);
    crate::netns::partition("heal", victim)?;
    let relink_ms = await_relink(
        &mut c,
        &surv,
        victim,
        n,
        Duration::from_secs_f64(plen - heal_at - 0.5),
    )?;
    let mut pres = Vec::new();
    for &i in &surv {
        let l = c.expect(i, "LOADRESULT", Duration::from_secs(120))?;
        pres.push(serde_json::from_str::<serde_json::Value>(
            &l["LOADRESULT ".len()..],
        )?);
    }
    // Throughput per phase (whole seconds clear of the transitions).
    let mut ok = vec![0u64; plen as usize + 2];
    let mut er = vec![0u64; plen as usize + 2];
    let mut acked_p = vec![0u64; n];
    let mut unc_p = vec![0u64; n];
    for r in &pres {
        for (s, x) in arr(r, "ok_per_s").iter().enumerate() {
            ok[s] += x;
        }
        for (s, x) in arr(r, "err_per_s").iter().enumerate() {
            er[s] += x;
        }
        for (t, x) in arr(r, "acked_to").iter().enumerate() {
            acked_p[t] += x;
        }
        for (t, x) in arr(r, "uncertain_to").iter().enumerate() {
            unc_p[t] += x;
        }
    }
    let rate = |a: usize, b: usize| ok[a..b].iter().sum::<u64>() as f64 / (b - a) as f64;
    let (before_s, during_s, after_s) = (rate(1, 5), rate(6, 15), rate(19, 25));
    let (lost, dup) = check(&mut c, &before, &acked_p, &unc_p)?;
    // Restart: the victim process is killed and started again (new
    // process, same address and identity dir). Survivors must link to it
    // again by themselves.
    {
        let p = &mut c.nodes[victim];
        let _ = p.child.kill();
        let _ = p.child.wait();
    }
    c.pending[victim].clear();
    std::thread::sleep(Duration::from_millis(500));
    c.nodes[victim] = spawn_node(victim, n, base, ncells, legacy, tx.clone())?;
    c.expect(victim, "READY", Duration::from_secs(60))?;
    let restart_relink_ms = await_relink(&mut c, &surv, victim, n, Duration::from_secs(20))?;
    println!(
        "RESULT {}",
        serde_json::json!({
            "bench": "mesh-partition", "nodes": n, "legacy": legacy, "netns": crate::netns::wrapped(), "conc_per_node": conc,
            "detect_ms": detect_ms, "relink_after_heal_ms": relink_ms,
            "survivor_asks_s_before": before_s, "survivor_asks_s_during": during_s,
            "survivor_asks_s_after": after_s,
            "during_vs_before": if before_s > 0.0 { during_s / before_s } else { 0.0 },
            "after_vs_before": if before_s > 0.0 { after_s / before_s } else { 0.0 },
            "ok_per_s": ok, "err_per_s": er,
            "acked": acked_p.iter().sum::<u64>(), "uncertain": unc_p.iter().sum::<u64>(),
            "lost": lost, "duplicates": dup,
            "relink_after_restart_ms": restart_relink_ms,
        })
    );
    Ok(())
}
