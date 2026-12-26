//! Multi-node failover under durable write load.
//!
//! * `failover <bucket> <trials> <ttl_ms> <hold_ms> <cells_per_node>
//!   <writers> <load_s> [nodes] [base_port]` — per trial: start `nodes`
//!   node PROCESSES (default 3) sharing one bucket, each owning
//!   `cells_per_node` counter cells; drive durable writes (`ADD`, acked only
//!   after the bucket confirmed the checkpoint) from `writers` client tasks
//!   for `load_s` seconds; SIGKILL one node; keep writing until every cell
//!   of the dead node is served again by a survivor (automatic takeover:
//!   lease lapse + confirmed-loss hold + claim + fence + import); then read
//!   every counter back and check it against what was acknowledged.
//! * `failover-node <bucket> <node> <port> <ttl_ms> <hold_ms> <cells>
//!   <prefix>` — one node: creates its cells, renews leases, adopts
//!   orphans, serves a line protocol on 127.0.0.1:<port>:
//!   `ADD <cell>` -> `OK` | `REDIRECT <node>` | `UNOWNED` | `ERR <msg>`,
//!   `GET <cell>` -> `VAL <n>` | `REDIRECT <node>` | `UNOWNED` | `ERR <msg>`.
//!
//! Modes (argument 10): `kill` (SIGKILL), `pause` (SIGSTOP until the
//! takeover, then SIGCONT: a zombie), and, with `SIEVE_PARTITION_CMD` set
//! (see `scripts/netns-cluster.sh`), `partition` (the victim loses all
//! network traffic, silently, and is healed after the takeover) and
//! `bucket-partition` (the victim loses only the object store; clients
//! still reach it, so it is asked for its old cells: it must not serve
//! them once another node took them over — a "stale serve"). After a
//! partition heals, a second node is killed and the healed node must
//! take part in adopting its cells (it rejoined as a working member).
//! `kill-pair` (needs `SIEVE_SAVE_ACK=second-machine`) SIGKILLs the victim
//! and the node after it, its replica, at the same moment; five seconds
//! later the replica starts again on its old disk, and the victim's cells
//! must come back from it. The replica's own newest saves can be on the
//! victim's disk alone; its cells then wait for that machine, as documented,
//! so the victim starts again too before every acknowledged write is checked.
//! `join` kills nobody: all cells start on all nodes but the last, which
//! joins once the load runs, and takes its share ([`ClusterNode::start_balancing`]).
//! Reported: how long until the shares are even (and until the first cell
//! came), and how long the cells that moved kept their writers waiting.
//! `join-kill-giver` and `join-kill-joiner` SIGKILL a node that gives cells
//! away, or the one that joins, while they move.
//! Nodes can run in their own network namespaces: `SIEVE_NODE_ADDRS`
//! (one IP per node) and `SIEVE_NODE_WRAP` (`ip netns exec sv{i}`).
//! `SIEVE_OLD_NODE_EXE` runs every second node from another build (a
//! cluster in the middle of an upgrade).
//! Every node counts its object-store operations (`STATS`), reported
//! idle (lease renewal + orphan scans) and per acknowledged write.
//!
//! Correctness check per cell, with `acked` = writes that got `OK` and
//! `uncertain` = writes whose outcome the client could not know (the node
//! died or failed after the request was sent): the final counter `v` must
//! satisfy `acked <= v <= acked + uncertain`. `v < acked` is acknowledged-
//! write loss; `v > acked + uncertain` is a write applied twice. The client
//! never retries a write with an unknown outcome, so a duplicate can only
//! come from the system itself.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context};
use sieveplate_core::CellError;
use sieveplate_engine::{CellSpec, ClusterNode, Host, HostConfig, Isolation};
use sieveplate_store::LeaseConfig;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TBufReader};
use tokio::net::{TcpListener, TcpStream};

use crate::pct;

/// Object-store operations seen by one node.
#[derive(Default)]
pub struct OpCounts {
    pub get: AtomicU64,
    pub put: AtomicU64,
    pub list: AtomicU64,
    pub del: AtomicU64,
}

/// Counting decorator over any bucket.
pub struct Counted {
    pub inner: Arc<dyn sieveplate_store::ObjectStore>,
    pub ops: Arc<OpCounts>,
}

impl sieveplate_store::ObjectStore for Counted {
    fn put(
        &self,
        key: &str,
        bytes: &[u8],
        cond: sieveplate_store::PutCond,
    ) -> Result<String, sieveplate_store::ObjError> {
        self.ops.put.fetch_add(1, Ordering::Relaxed);
        self.inner.put(key, bytes, cond)
    }
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, sieveplate_store::ObjError> {
        self.ops.get.fetch_add(1, Ordering::Relaxed);
        self.inner.get(key)
    }
    fn delete(&self, key: &str) -> Result<(), sieveplate_store::ObjError> {
        self.ops.del.fetch_add(1, Ordering::Relaxed);
        self.inner.delete(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, sieveplate_store::ObjError> {
        self.ops.list.fetch_add(1, Ordering::Relaxed);
        self.inner.list(prefix)
    }
    fn list_candidates(
        &self,
        prefix: &str,
    ) -> Result<(Vec<String>, bool), sieveplate_store::ObjError> {
        self.ops.list.fetch_add(1, Ordering::Relaxed);
        self.inner.list_candidates(prefix)
    }
    fn kind(&self) -> &'static str {
        self.inner.kind()
    }
    fn durability_boundary(&self) -> &'static str {
        self.inner.durability_boundary()
    }
    fn put_blob(&self, key: &str, bytes: &[u8]) -> Result<(), sieveplate_store::ObjError> {
        self.ops.put.fetch_add(1, Ordering::Relaxed);
        self.inner.put_blob(key, bytes)
    }
    fn get_blob(&self, key: &str) -> Result<Option<Vec<u8>>, sieveplate_store::ObjError> {
        self.ops.get.fetch_add(1, Ordering::Relaxed);
        self.inner.get_blob(key)
    }
    fn delete_blob(&self, key: &str) -> Result<(), sieveplate_store::ObjError> {
        self.ops.del.fetch_add(1, Ordering::Relaxed);
        self.inner.delete_blob(key)
    }
}

const VAT: &str = "core";
/// Client back-off on a cell after a refused or failed request.
const RETRY_BACKOFF: Duration = Duration::from_millis(25);
/// A request without a reply after this long has an unknown outcome
/// (a paused node accepts connections but never answers).
const REPLY_TIMEOUT: Duration = Duration::from_secs(1);

fn counter(name: &str) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: VAT.into(),
        template: "builtin:counter".into(),
        caps: vec![],
        sleep_after_ms: None,
        // The bucket checkpoint is the durability point in cluster mode.
        persist_on_turn: false,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn lease_cfg(ttl_ms: u64, hold_ms: u64) -> LeaseConfig {
    LeaseConfig {
        ttl: Duration::from_millis(ttl_ms),
        loss_hold: Duration::from_millis(hold_ms),
        safety_margin: Duration::from_millis((ttl_ms / 10).max(10)),
    }
}

fn scan_every(ttl: u64, hold: u64) -> Duration {
    let wait = if hold == 0 { ttl } else { ttl.min(hold) };
    Duration::from_millis((wait / 5).clamp(20, 500))
}

pub(crate) fn cell_name(prefix: &str, node: usize, j: usize) -> String {
    format!("{prefix}-n{node}-c{j}")
}

// ---------------------------------------------------------------------
// Node
// ---------------------------------------------------------------------

pub fn node(a: &[String]) -> anyhow::Result<()> {
    let ops = Arc::new(OpCounts::default());
    let bucket: Arc<dyn sieveplate_store::ObjectStore> = Arc::new(Counted {
        inner: {
            // One reset from a loaded store must not kill the node at start.
            let mut b = crate::fencing::open_bucket(&a[0]);
            for _ in 0..4 {
                if b.is_ok() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(300));
                b = crate::fencing::open_bucket(&a[0]);
            }
            b?
        },
        ops: ops.clone(),
    });
    let id = a[1].clone();
    let port: u16 = a[2].parse()?;
    let ttl: u64 = a[3].parse()?;
    let hold: u64 = a[4].parse()?;
    let ncells: usize = a[5].parse()?;
    let prefix = a[6].clone();
    let idx: usize = id.trim_start_matches('n').parse()?;
    let bind_ip = crate::netns::node_ips(idx + 1)
        .get(idx)
        .cloned()
        .unwrap_or_else(|| "127.0.0.1".into());
    let root = std::env::temp_dir().join(format!("sieve-failover-{prefix}-{id}"));
    if std::env::var_os("SIEVE_KEEP_ROOT").is_none() {
        let _ = std::fs::remove_dir_all(&root);
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let host = Arc::new(Host::start(
            HostConfig {
                host: id.clone(),
                vats: vec![VAT.into()],
                mailbox_capacity: 4096,
                worker_exe: None,
                drain_on_shutdown: false,
                max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
            },
            &root,
        )?);
        if std::env::var_os("SIEVE_SAVE_ACK").is_some_and(|v| v == "second-machine") {
            std::env::set_var("SIEVE_REPLICA_LISTEN", format!("{bind_ip}:{}", port + 1000));
        }
        let node = Arc::new(ClusterNode::with_saving(
            host,
            bucket,
            lease_cfg(ttl, hold),
            sieveplate_engine::SaveOptions::from_env()?,
        )?);
        let _renew = node.start_renewal();
        // Create the cells (claim + create + durable checkpoint), 16 at once.
        let sem = Arc::new(tokio::sync::Semaphore::new(16));
        let mut js = tokio::task::JoinSet::new();
        for j in 0..ncells {
            let node = node.clone();
            let sem = sem.clone();
            let name = cell_name(&prefix, idx, j);
            js.spawn(async move {
                let _p = sem.acquire().await;
                // A slow store (quorum over 3 containers on one runner) can
                // outlast a short lease between claim and first checkpoint:
                // claim again rather than fail the trial at setup.
                let mut last = Ok(());
                for _ in 0..5 {
                    last = node.create(&counter(&name)).await;
                    if last.is_ok() {
                        break;
                    }
                    let _ = node.host.destroy_cell(VAT, &name).await;
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                last
            });
        }
        while let Some(r) = js.join_next().await {
            r??;
        }
        let scope = format!("{VAT}/{prefix}-");
        let _fo = node.start_failover(&scope, scan_every(ttl, hold), 32);
        let listener = TcpListener::bind((bind_ip.as_str(), port)).await?;
        if std::env::var_os("SIEVE_VALIDATE_BALANCE").is_some() {
            node.serve_peers(&format!("{bind_ip}:{port}"), Arc::new(LineCarrier))
                .await?;
            node.start_balancing(&scope);
        }
        println!("READY {ncells}");
        use std::io::Write;
        std::io::stdout().flush()?;
        loop {
            let (sock, _) = listener.accept().await?;
            let node = node.clone();
            let ops = ops.clone();
            tokio::spawn(async move {
                let _ = serve(node, sock, ops).await;
            });
        }
    })
}

fn refusal(e: &CellError) -> Option<String> {
    match e {
        CellError::Other(m) if m.starts_with("redirect:") => {
            Some(format!("REDIRECT {}", &m["redirect:".len()..]))
        }
        CellError::Other(m) if m == "unowned" => Some("UNOWNED".into()),
        _ => None,
    }
}

/// Nodes reach each other over the same line protocol: `PEER <hex>`.
struct LineCarrier;

#[async_trait::async_trait]
impl sieveplate_engine::PeerCarrier for LineCarrier {
    async fn carry(&self, url: &str, body: Vec<u8>) -> Result<Vec<u8>, String> {
        let ask = async {
            let s = TcpStream::connect(url).await?;
            s.set_nodelay(true)?;
            let (r, mut w) = s.into_split();
            w.write_all(format!("PEER {}\n", hex::encode(&body)).as_bytes())
                .await?;
            let mut line = String::new();
            TBufReader::new(r).read_line(&mut line).await?;
            Ok::<_, std::io::Error>(line)
        };
        let line = tokio::time::timeout(Duration::from_secs(20), ask)
            .await
            .map_err(|_| "no answer".to_string())?
            .map_err(|e| e.to_string())?;
        hex::decode(line.trim().strip_prefix("PEER ").ok_or("refused")?).map_err(|e| e.to_string())
    }
}

async fn serve(node: Arc<ClusterNode>, sock: TcpStream, ops: Arc<OpCounts>) -> anyhow::Result<()> {
    sock.set_nodelay(true)?;
    let (r, mut w) = sock.into_split();
    let mut lines = TBufReader::new(r).lines();
    while let Some(line) = lines.next_line().await? {
        let (cmd, cell) = line.split_once(' ').unwrap_or((line.as_str(), ""));
        let out = match cmd {
            "ADD" => match node
                .call_durable(VAT, cell, "add", 1u64.to_le_bytes().to_vec())
                .await
            {
                Ok(_) => "OK".to_string(),
                Err(e) => refusal(&e).unwrap_or_else(|| format!("ERR {e}")),
            },
            "GET" => match node.call(VAT, cell, "get", Vec::new()).await {
                Ok(b) if b.len() >= 8 => {
                    format!("VAL {}", u64::from_le_bytes(b[..8].try_into().unwrap()))
                }
                Ok(_) => "ERR short reply".into(),
                Err(e) => refusal(&e).unwrap_or_else(|| format!("ERR {e}")),
            },
            "PEER" => match hex::decode(cell) {
                Ok(b) => match node.take_mail(&b).await {
                    Some(a) => format!("PEER {}", hex::encode(a)),
                    None => "ERR not from a node of this cluster".into(),
                },
                Err(e) => format!("ERR {e}"),
            },
            "OWNED" => format!("OWNED {}", node.owned_count()),
            "STATS" => format!(
                "STATS {} {} {} {}",
                ops.get.load(Ordering::Relaxed),
                ops.put.load(Ordering::Relaxed),
                ops.list.load(Ordering::Relaxed),
                ops.del.load(Ordering::Relaxed)
            ),
            _ => "ERR unknown command".into(),
        };
        w.write_all(out.replace('\n', " ").as_bytes()).await?;
        w.write_all(b"\n").await?;
    }
    Ok(())
}

// ---------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------

#[derive(Default)]
pub(crate) struct CellStat {
    pub acked: u64,
    pub uncertain: u64,
    /// First acknowledged write after the kill (ms after the kill).
    pub recovered_ms: Option<f64>,
    /// Longest gap between two acknowledged writes, whole run (ms).
    pub max_gap_ms: f64,
    last_ok: Option<Instant>,
}

pub(crate) struct Shared {
    pub stats: Mutex<HashMap<String, CellStat>>,
    pub owner: Mutex<HashMap<String, usize>>,
    pub kill_at: Mutex<Option<Instant>>,
    pub stop: AtomicBool,
    pub acks: AtomicU64,
    /// (time since start, ack latency us) of acked writes.
    pub lat: Mutex<Vec<(f64, f64)>>,
    pub t0: Instant,
}

pub(crate) enum Reply {
    Line(String),
    /// Could not connect or send: nothing was applied.
    NotSent,
    /// Sent, no reply: the outcome is unknown.
    Lost,
}

pub(crate) struct Conn {
    pub nodes: usize,
    pub base_port: u16,
    pub ips: Vec<String>,
    pub conns: HashMap<
        usize,
        (
            TBufReader<tokio::net::tcp::OwnedReadHalf>,
            tokio::net::tcp::OwnedWriteHalf,
        ),
    >,
}

impl Conn {
    pub async fn req(&mut self, node: usize, line: &str) -> Reply {
        if !self.conns.contains_key(&node) {
            let addr = (self.ips[node].as_str(), self.base_port + node as u16);
            match tokio::time::timeout(Duration::from_millis(500), TcpStream::connect(addr)).await {
                Ok(Ok(s)) => {
                    let _ = s.set_nodelay(true);
                    let (r, w) = s.into_split();
                    self.conns.insert(node, (TBufReader::new(r), w));
                }
                _ => return Reply::NotSent,
            }
        }
        let (r, w) = self.conns.get_mut(&node).unwrap();
        if w.write_all(format!("{line}\n").as_bytes()).await.is_err() {
            // A write into a socket whose peer died can still "succeed"
            // into the kernel buffer; a failed write means not delivered.
            self.conns.remove(&node);
            return Reply::NotSent;
        }
        let mut s = String::new();
        match tokio::time::timeout(REPLY_TIMEOUT, r.read_line(&mut s)).await {
            Ok(Ok(n)) if n > 0 => Reply::Line(s.trim().to_string()),
            _ => {
                self.conns.remove(&node);
                Reply::Lost
            }
        }
    }
}

fn node_index(h: &str) -> Option<usize> {
    h.trim().trim_start_matches('n').parse().ok()
}

/// `stays_up`: a victim that clients still reach, and its cells: those count
/// as back only once another node serves them (the victim may go on serving
/// them until its claim runs out).
pub(crate) async fn writer(
    sh: Arc<Shared>,
    cells: Vec<String>,
    nodes: usize,
    base_port: u16,
    stays_up: Option<(usize, HashSet<String>)>,
) {
    let mut c = Conn {
        nodes,
        base_port,
        ips: crate::netns::node_ips(nodes),
        conns: HashMap::new(),
    };
    // Per-cell back-off after a refusal (a real client would not spin on
    // a cell that is mid-takeover; each refused request costs the node a
    // lease read from the bucket).
    let mut next_try: HashMap<&str, Instant> = HashMap::new();
    while !sh.stop.load(Ordering::Relaxed) {
        let mut any_ok = false;
        for cell in &cells {
            if sh.stop.load(Ordering::Relaxed) {
                break;
            }
            if next_try
                .get(cell.as_str())
                .is_some_and(|t| Instant::now() < *t)
            {
                continue;
            }
            let node = sh.owner.lock().unwrap()[cell];
            let st = Instant::now();
            let rep = c.req(node, &format!("ADD {cell}")).await;
            let now = Instant::now();
            let mut rotate = false;
            match rep {
                Reply::Line(l) if l == "OK" => {
                    any_ok = true;
                    sh.acks.fetch_add(1, Ordering::Relaxed);
                    sh.lat.lock().unwrap().push((
                        now.duration_since(sh.t0).as_secs_f64(),
                        now.duration_since(st).as_secs_f64() * 1e6,
                    ));
                    let kill = *sh.kill_at.lock().unwrap();
                    let mut stats = sh.stats.lock().unwrap();
                    let s = stats.get_mut(cell).unwrap();
                    s.acked += 1;
                    if let Some(prev) = s.last_ok {
                        s.max_gap_ms = s
                            .max_gap_ms
                            .max(now.duration_since(prev).as_secs_f64() * 1e3);
                    }
                    s.last_ok = Some(now);
                    if let Some(k) = kill {
                        let still_there = stays_up
                            .as_ref()
                            .is_some_and(|(v, c)| *v == node && c.contains(cell));
                        if s.recovered_ms.is_none() && st > k && !still_there {
                            s.recovered_ms = Some(now.duration_since(k).as_secs_f64() * 1e3);
                        }
                    }
                }
                Reply::Line(l) if l.starts_with("REDIRECT ") => {
                    match node_index(&l["REDIRECT ".len()..]) {
                        Some(n) if n < nodes => {
                            sh.owner.lock().unwrap().insert(cell.clone(), n);
                        }
                        _ => rotate = true,
                    }
                }
                Reply::Line(l) if l == "UNOWNED" => rotate = true,
                Reply::Line(_) => {
                    // ERR after the request reached the node: unknown.
                    sh.stats.lock().unwrap().get_mut(cell).unwrap().uncertain += 1;
                    rotate = true;
                }
                Reply::NotSent => rotate = true,
                Reply::Lost => {
                    sh.stats.lock().unwrap().get_mut(cell).unwrap().uncertain += 1;
                    rotate = true;
                }
            }
            if rotate {
                next_try.insert(cell.as_str(), Instant::now() + RETRY_BACKOFF);
                sh.owner
                    .lock()
                    .unwrap()
                    .insert(cell.clone(), (node + 1) % nodes);
            }
        }
        if !any_ok {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// Read a counter back, following redirects (up to `wait`).
pub(crate) async fn read_back(
    c: &mut Conn,
    cell: &str,
    guess: usize,
    wait: Duration,
) -> Result<u64, String> {
    let t = Instant::now();
    let mut node = guess;
    // What each node says last.
    let mut said: Vec<String> = vec![String::new(); c.nodes];
    while t.elapsed() < wait {
        let r = c.req(node, &format!("GET {cell}")).await;
        said[node] = match &r {
            Reply::Line(l) => l.trim().to_string(),
            _ => "no answer".into(),
        };
        match r {
            Reply::Line(l) if l.starts_with("VAL ") => {
                return l[4..].trim().parse().map_err(|_| l.clone())
            }
            Reply::Line(l) if l.starts_with("REDIRECT ") => {
                if let Some(n) = node_index(&l[9..]).filter(|n| *n < c.nodes) {
                    node = n;
                    continue;
                }
                node = (node + 1) % c.nodes;
            }
            _ => node = (node + 1) % c.nodes,
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Err(format!("{cell}: last answers {said:?}"))
}

pub(crate) struct Nodes(pub Vec<Option<Child>>);
impl Drop for Nodes {
    fn drop(&mut self) {
        for c in self.0.iter_mut().flatten() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

pub fn drive(a: &[String]) -> anyhow::Result<()> {
    let spec = a[0].clone();
    let trials: usize = a.get(1).and_then(|s| s.parse().ok()).unwrap_or(5);
    let ttl: u64 = a.get(2).and_then(|s| s.parse().ok()).unwrap_or(5000);
    let hold: u64 = a.get(3).and_then(|s| s.parse().ok()).unwrap_or(10_000);
    let per_node: usize = a.get(4).and_then(|s| s.parse().ok()).unwrap_or(64);
    let nwriters: usize = a.get(5).and_then(|s| s.parse().ok()).unwrap_or(32);
    let load_s: f64 = a.get(6).and_then(|s| s.parse().ok()).unwrap_or(10.0);
    let nodes: usize = a.get(7).and_then(|s| s.parse().ok()).unwrap_or(3);
    let base: u16 = a.get(8).and_then(|s| s.parse().ok()).unwrap_or(7400);
    // kill = SIGKILL the victim; pause = SIGSTOP it until its cells were
    // taken over, then SIGCONT (a zombie that must be fenced out);
    // partition / bucket-partition: see the module docs.
    let mode = a.get(9).cloned().unwrap_or_else(|| "kill".into());
    if mode.starts_with("join") {
        return crate::joining::drive(
            &spec, trials, ttl, hold, per_node, nwriters, load_s, nodes, base, &mode,
        );
    }
    if ![
        "kill",
        "kill-pair",
        "pause",
        "partition",
        "bucket-partition",
    ]
    .contains(&mode.as_str())
    {
        return Err(anyhow!("unknown mode {mode}"));
    }
    if mode.contains("partition") && std::env::var("SIEVE_PARTITION_CMD").is_err() {
        return Err(anyhow!("mode {mode} needs SIEVE_PARTITION_CMD"));
    }
    crate::netns::require_netns()?;
    let exe = std::env::current_exe()?;
    let mut bucket_kind = crate::fencing::open_bucket(&spec)?.kind().to_string();
    if spec.starts_with("quorum-fast:") {
        bucket_kind.push_str("-fast-reads");
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let mut pooled: Vec<f64> = Vec::new();
    let mut all_recovered: Vec<f64> = Vec::new();
    let mut rates: Vec<f64> = Vec::new();
    let (mut tot_loss, mut tot_dup, mut tot_acked, mut tot_unc) = (0u64, 0u64, 0u64, 0u64);
    let mut tot_stale = 0u64;
    let mut rejoin: Vec<f64> = Vec::new();
    let mut idle_ops: Option<f64> = None;
    let mut ops_per_write: Vec<f64> = Vec::new();
    for trial in 0..trials {
        let prefix = format!("f{}t{trial}", sieveplate_store::fencing::wall_ms());
        let port0 = base + (trial as u16 % 50) * 10;
        let mut kids = Nodes(Vec::new());
        let start = |i: usize, cells: usize, again: bool| -> anyhow::Result<Child> {
            let mut argv = crate::netns::wrap_cmd(i);
            argv.push(match std::env::var("SIEVE_OLD_NODE_EXE") {
                Ok(old) if i % 2 == 1 => old,
                _ => exe.to_string_lossy().into_owned(),
            });
            let mut cmd = Command::new(&argv[0]);
            if again {
                cmd.env("SIEVE_KEEP_ROOT", "1");
            }
            cmd.args(&argv[1..])
                .args([
                    "failover-node",
                    &spec,
                    &format!("n{i}"),
                    &(port0 + i as u16).to_string(),
                    &ttl.to_string(),
                    &hold.to_string(),
                    &cells.to_string(),
                    &prefix,
                ])
                .stdout(Stdio::piped())
                .spawn()
                .context("spawn node")
        };
        for i in 0..nodes {
            kids.0.push(Some(start(i, per_node, false)?));
        }
        for k in kids.0.iter_mut().flatten() {
            let mut line = String::new();
            BufReader::new(k.stdout.take().unwrap()).read_line(&mut line)?;
            if !line.starts_with("READY") {
                return Err(anyhow!("node did not become ready: {line:?}"));
            }
        }
        let victim = trial % nodes;
        let res = rt.block_on(run_trial(
            &mut kids,
            &prefix,
            nodes,
            per_node,
            nwriters,
            load_s,
            victim,
            port0,
            ttl,
            hold,
            &mode,
            trial == 0,
            &|i| start(i, 0, true),
        ))?;
        drop(kids);
        let mut rec: Vec<f64> = res.recovered.clone();
        pooled.extend(rec.iter().cloned());
        let all = rec.iter().cloned().fold(0.0, f64::max);
        all_recovered.push(all);
        rates.push(res.rate);
        tot_loss += res.loss;
        tot_dup += res.dup;
        tot_acked += res.acked;
        tot_unc += res.uncertain;
        tot_stale += res.stale_serves;
        if let Some(x) = res.rejoin_adopted {
            rejoin.push(x as f64);
        }
        if let Some(x) = res.idle_ops_s {
            idle_ops = Some(x);
        }
        ops_per_write.push(res.ops_per_write);
        println!(
            "RESULT {}",
            serde_json::json!({
                "bench": "failover-trial", "backend": bucket_kind, "trial": trial,
                "mode": mode, "stale_serves": res.stale_serves,
                "rejoin_adopted": res.rejoin_adopted, "idle_bucket_ops_s_per_node": res.idle_ops_s,
                "bucket_ops_per_write": res.ops_per_write,
                "nodes": nodes, "cells": nodes * per_node, "victim_cells": per_node,
                "writers": nwriters, "ttl_ms": ttl, "hold_ms": hold,
                "durable_writes_s": res.rate, "ack_p50_us": res.p50, "ack_p99_us": res.p99,
                "after_writes_s": res.rate_after,
                "takeover_p50_ms": pct(&mut rec, 0.50), "takeover_p95_ms": pct(&mut rec, 0.95),
                "all_cells_back_ms": all, "not_recovered": res.not_recovered,
                "acked": res.acked, "uncertain": res.uncertain,
                "acked_lost": res.loss, "duplicates": res.dup,
                "survivor_max_gap_ms": res.survivor_gap,
            })
        );
        if res.not_recovered > 0 {
            return Err(anyhow!(
                "trial {trial}: {} cells never came back",
                res.not_recovered
            ));
        }
    }
    println!(
        "RESULT {}",
        serde_json::json!({
            "bench": "failover", "backend": bucket_kind, "trials": trials, "nodes": nodes,
            "netns": crate::netns::wrapped(),
            "mode": mode, "stale_serves": tot_stale,
            "rejoin_adopted_min": if rejoin.is_empty() { None } else { Some(rejoin.iter().cloned().fold(f64::MAX, f64::min)) },
            "idle_bucket_ops_s_per_node": idle_ops,
            "bucket_ops_per_write_median": pct(&mut ops_per_write.clone(), 0.5),
            "cells": nodes * per_node, "writers": nwriters, "ttl_ms": ttl, "hold_ms": hold,
            "durable_writes_s_median": pct(&mut rates.clone(), 0.5),
            "takeover_p50_ms": pct(&mut pooled.clone(), 0.50),
            "takeover_p95_ms": pct(&mut pooled.clone(), 0.95),
            "takeover_max_ms": pooled.iter().cloned().fold(0.0, f64::max),
            "all_cells_back_p50_ms": pct(&mut all_recovered.clone(), 0.5),
            "all_cells_back_max_ms": all_recovered.iter().cloned().fold(0.0, f64::max),
            "acked": tot_acked, "uncertain": tot_unc,
            "acked_lost": tot_loss, "duplicates": tot_dup,
            "zero_loss": tot_loss == 0, "zero_dup": tot_dup == 0,
        })
    );
    Ok(())
}

fn signal(pid: u32, sig: &str) -> anyhow::Result<()> {
    let st = Command::new("kill")
        .args([sig, &pid.to_string()])
        .status()?;
    if !st.success() {
        return Err(anyhow!("kill {sig} {pid} failed"));
    }
    Ok(())
}

struct TrialOut {
    recovered: Vec<f64>,
    not_recovered: usize,
    rate: f64,
    rate_after: f64,
    p50: f64,
    p99: f64,
    acked: u64,
    uncertain: u64,
    loss: u64,
    dup: u64,
    survivor_gap: f64,
    stale_serves: u64,
    rejoin_adopted: Option<usize>,
    idle_ops_s: Option<f64>,
    ops_per_write: f64,
}

async fn stats_all(c: &mut Conn, alive: &[usize]) -> u64 {
    let mut tot = 0;
    for &i in alive {
        if let Reply::Line(l) = c.req(i, "STATS").await {
            tot += l
                .split_whitespace()
                .skip(1)
                .filter_map(|x| x.parse::<u64>().ok())
                .sum::<u64>();
        }
    }
    tot
}

/// Ask `node` for cells another node owns now: any value is a stale serve.
async fn stale_probe(c: &mut Conn, node: usize, cells: &[String]) -> u64 {
    let mut stale = 0;
    for cell in cells {
        if let Reply::Line(l) = c.req(node, &format!("GET {cell}")).await {
            if l.starts_with("VAL ") {
                eprintln!("STALE node {node} served {cell}: {l}");
                stale += 1;
            }
        }
    }
    stale
}

#[allow(clippy::too_many_arguments)]
async fn run_trial(
    kids: &mut Nodes,
    prefix: &str,
    nodes: usize,
    per_node: usize,
    nwriters: usize,
    load_s: f64,
    victim: usize,
    port0: u16,
    ttl: u64,
    hold: u64,
    mode: &str,
    measure_idle: bool,
    start_again: &dyn Fn(usize) -> anyhow::Result<Child>,
) -> anyhow::Result<TrialOut> {
    let pause = mode == "pause";
    let ips = crate::netns::node_ips(nodes);
    let mut probe = Conn {
        nodes,
        base_port: port0,
        ips: ips.clone(),
        conns: HashMap::new(),
    };
    let everyone: Vec<usize> = (0..nodes).collect();
    // Background bucket traffic with no writes (lease renewal + orphan
    // scans), per node.
    let idle_ops_s = if measure_idle {
        let o0 = stats_all(&mut probe, &everyone).await;
        let t = Instant::now();
        tokio::time::sleep(Duration::from_secs(5)).await;
        let o1 = stats_all(&mut probe, &everyone).await;
        Some((o1 - o0) as f64 / t.elapsed().as_secs_f64() / nodes as f64)
    } else {
        None
    };
    let mut owner = HashMap::new();
    let mut stats = HashMap::new();
    let mut all_cells = Vec::new();
    for i in 0..nodes {
        for j in 0..per_node {
            let c = cell_name(prefix, i, j);
            owner.insert(c.clone(), i);
            stats.insert(c.clone(), CellStat::default());
            all_cells.push(c);
        }
    }
    let sh = Arc::new(Shared {
        stats: Mutex::new(stats),
        owner: Mutex::new(owner),
        kill_at: Mutex::new(None),
        stop: AtomicBool::new(false),
        acks: AtomicU64::new(0),
        lat: Mutex::new(Vec::new()),
        t0: Instant::now(),
    });
    let mut js = tokio::task::JoinSet::new();
    for w in 0..nwriters {
        let mine: Vec<String> = all_cells
            .iter()
            .enumerate()
            .filter(|(k, _)| k % nwriters == w)
            .map(|(_, c)| c.clone())
            .collect();
        let stays_up = (mode == "bucket-partition").then(|| {
            let cells = (0..per_node).map(|j| cell_name(prefix, victim, j));
            (victim, cells.collect())
        });
        js.spawn(writer(sh.clone(), mine, nodes, port0, stays_up));
    }
    // Warm-up then measure the steady state on all nodes.
    let warm = (load_s * 0.2).max(1.0);
    tokio::time::sleep(Duration::from_secs_f64(warm)).await;
    let a0 = sh.acks.load(Ordering::Relaxed);
    let s0 = stats_all(&mut probe, &everyone).await;
    let tm = Instant::now();
    tokio::time::sleep(Duration::from_secs_f64(load_s - warm)).await;
    let s1 = stats_all(&mut probe, &everyone).await;
    let a1m = sh.acks.load(Ordering::Relaxed);
    let rate = (a1m - a0) as f64 / tm.elapsed().as_secs_f64();
    let ops_per_write = (s1 - s0) as f64 / (a1m - a0).max(1) as f64;
    let pre_lat: Vec<f64> = {
        let lo = warm;
        let hi = sh.t0.elapsed().as_secs_f64();
        sh.lat
            .lock()
            .unwrap()
            .iter()
            .filter(|(t, _)| *t >= lo && *t <= hi)
            .map(|(_, l)| *l)
            .collect()
    };
    // Kill.
    let victim_cells: Vec<String> = (0..per_node)
        .map(|j| cell_name(prefix, victim, j))
        .collect();
    let mut paused: Option<u32> = None;
    if mode.contains("partition") {
        let action = if mode == "partition" {
            "cut"
        } else {
            "cutbucket"
        };
        crate::netns::partition(action, victim)?;
        *sh.kill_at.lock().unwrap() = Some(Instant::now());
    } else if pause {
        let pid = kids.0[victim].as_ref().map(|c| c.id()).unwrap_or(0);
        signal(pid, "-STOP")?;
        *sh.kill_at.lock().unwrap() = Some(Instant::now());
        paused = Some(pid);
    } else if let Some(mut c) = kids.0[victim].take() {
        c.kill()?; // SIGKILL
        *sh.kill_at.lock().unwrap() = Some(Instant::now());
        if mode == "kill-pair" {
            let replica = (victim + 1) % nodes;
            if let Some(mut r) = kids.0[replica].take() {
                r.kill()?;
                r.wait()?;
            }
            c.wait()?;
            tokio::time::sleep(Duration::from_secs(5)).await;
            kids.0[replica] = Some(start_again(replica)?);
        } else {
            c.wait()?;
        }
    }
    let kill = sh.kill_at.lock().unwrap().unwrap();
    let limit = Duration::from_millis(ttl + hold + 60_000);
    loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let done = {
            let st = sh.stats.lock().unwrap();
            victim_cells.iter().all(|c| st[c].recovered_ms.is_some())
        };
        if done || kill.elapsed() > limit {
            break;
        }
    }
    if let Some(pid) = paused {
        // The zombie wakes up with requests in flight and lapsed leases:
        // it must not land a stale checkpoint nor serve its old cells.
        signal(pid, "-CONT")?;
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    let mut stale_serves = 0;
    let mut rejoin_adopted = None;
    if mode.contains("partition") {
        if mode == "bucket-partition" {
            // Clients still reach the victim; its old cells live elsewhere.
            stale_serves += stale_probe(&mut probe, victim, &victim_cells).await;
        }
        crate::netns::partition("heal", victim)?;
        // A silent partition leaves the victim's pooled bucket connections
        // stuck in TCP retransmit back-off; the S3 client's socket timeout
        // (10 s by default) bounds how long a request can stay stuck. Give
        // the healed node that long to get its bucket I/O moving again
        // before asking it to take part in an adoption.
        let settle = std::env::var("SIEVE_S3_IO_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(10_000)
            + 2_000;
        tokio::time::sleep(Duration::from_millis(settle)).await;
        stale_serves += stale_probe(&mut probe, victim, &victim_cells).await;
        // Rejoin: kill another node; the healed one must take part in
        // adopting its cells.
        if nodes >= 3 {
            let second = (victim + 1) % nodes;
            let second_cells: Vec<String> = (0..per_node)
                .map(|j| cell_name(prefix, second, j))
                .collect();
            {
                let mut st = sh.stats.lock().unwrap();
                for c in &second_cells {
                    st.get_mut(c).unwrap().recovered_ms = None;
                }
            }
            if let Some(mut ch) = kids.0[second].take() {
                ch.kill()?;
                *sh.kill_at.lock().unwrap() = Some(Instant::now());
                ch.wait()?;
            }
            let k2 = Instant::now();
            loop {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let done = {
                    let st = sh.stats.lock().unwrap();
                    second_cells.iter().all(|c| st[c].recovered_ms.is_some())
                };
                if done || k2.elapsed() > limit {
                    break;
                }
            }
            let own = sh.owner.lock().unwrap();
            rejoin_adopted = Some(second_cells.iter().filter(|c| own[*c] == victim).count());
        }
    }
    // Two more seconds on the survivors.
    let a1 = sh.acks.load(Ordering::Relaxed);
    let t1 = Instant::now();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let rate_after = (sh.acks.load(Ordering::Relaxed) - a1) as f64 / t1.elapsed().as_secs_f64();
    sh.stop.store(true, Ordering::Relaxed);
    while js.join_next().await.is_some() {}
    // Verify every counter.
    let mut c = Conn {
        nodes,
        base_port: port0,
        ips: crate::netns::node_ips(nodes),
        conns: HashMap::new(),
    };
    if mode == "kill-pair" {
        let replica = (victim + 1) % nodes;
        let mut waiting = 0;
        for j in 0..per_node {
            let cell = cell_name(prefix, replica, j);
            let short = Duration::from_millis(100);
            waiting += read_back(&mut c, &cell, replica, short).await.is_err() as usize;
        }
        if waiting > 0 {
            eprintln!("{waiting} cells wait for the disk of the machine still down");
        }
        kids.0[victim] = Some(start_again(victim)?);
    }
    let (mut loss, mut dup, mut acked, mut unc) = (0u64, 0u64, 0u64, 0u64);
    let mut survivor_gap: f64 = 0.0;
    for cell in &all_cells {
        let guess = sh.owner.lock().unwrap()[cell];
        let v = read_back(&mut c, cell, guess, Duration::from_secs(30))
            .await
            .map_err(|e| anyhow!("could not read back {e}"))?;
        let st = sh.stats.lock().unwrap();
        let s = &st[cell];
        acked += s.acked;
        unc += s.uncertain;
        if v < s.acked {
            loss += s.acked - v;
            eprintln!("LOSS {cell}: value {v} < acked {}", s.acked);
        }
        if v > s.acked + s.uncertain {
            dup += v - s.acked - s.uncertain;
            eprintln!(
                "DUP {cell}: value {v} > acked {} + uncertain {}",
                s.acked, s.uncertain
            );
        }
        if !victim_cells.contains(cell) {
            survivor_gap = survivor_gap.max(s.max_gap_ms);
        }
    }
    let st = sh.stats.lock().unwrap();
    let recovered: Vec<f64> = victim_cells
        .iter()
        .filter_map(|c| st[c].recovered_ms)
        .collect();
    let mut pl = pre_lat;
    Ok(TrialOut {
        not_recovered: victim_cells.len() - recovered.len(),
        recovered,
        rate,
        rate_after,
        p50: pct(&mut pl, 0.5),
        p99: pct(&mut pl, 0.99),
        acked,
        uncertain: unc,
        loss,
        dup,
        survivor_gap,
        stale_serves,
        rejoin_adopted,
        idle_ops_s,
        ops_per_write,
    })
}
