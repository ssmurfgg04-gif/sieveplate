//! Cells move to machines that have fewer, under load, and whoever dies
//! while they do: every acknowledged write is there, applied once, every
//! cell has one owner, and messages between cells still arrive once.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use sieveplate_core::{BoxedCell, Cell, CellError, CellFactory, Envelope, TurnCtx};
use sieveplate_engine::{
    CapSpec, CellSpec, ClusterNode, Host, HostConfig, Isolation, PeerCarrier, Route,
};
use sieveplate_store::session::{NodeSession, ReplicaChange, SessionDirectory};
use sieveplate_store::{FaultyBucket, LeaseConfig, MemBucket, ObjectStore};

const TTL: Duration = Duration::from_millis(900);

/// `add` counts, and sends the new count on to every target; `note` keeps
/// the highest count of each sender and how many it got.
#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Tally {
    n: u64,
    got: u64,
    /// Notes that did not follow the one before.
    odd: u64,
    last: HashMap<String, u64>,
}

fn num(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

#[async_trait::async_trait]
impl Cell for Tally {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            "add" => {
                self.n += 1;
                for (_, c) in ctx.capabilities() {
                    ctx.send(&c.target.to_path(), "note", self.n.to_le_bytes().to_vec())?;
                }
            }
            "note" => {
                let from = env.from.as_ref().map(|p| p.cell.to_string());
                let last = self.last.entry(from.unwrap_or_default()).or_default();
                self.odd += u64::from(num(&env.payload) != *last + 1);
                *last = num(&env.payload);
                self.got += 1;
            }
            _ => {}
        }
        let mut b = self.n.to_le_bytes().to_vec();
        b.extend(self.got.to_le_bytes());
        b.extend(self.odd.to_le_bytes());
        ctx.set_reply(b);
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        serde_json::to_vec(self).map_err(|e| CellError::Other(e.to_string()))
    }
    fn restore(&mut self, d: &[u8]) -> Result<(), CellError> {
        *self = serde_json::from_slice(d).map_err(|e| CellError::Other(e.to_string()))?;
        Ok(())
    }
}

struct Make;
impl CellFactory for Make {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::<Tally>::default())
    }
    fn descriptor(&self) -> String {
        "tally/v1".into()
    }
}

fn spec(name: &str, to: &[String]) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: "t:tally".into(),
        caps: to
            .iter()
            .map(|t| CapSpec {
                to: format!("core/{t}"),
                rights: vec!["send".into()],
            })
            .collect(),
        sleep_after_ms: None,
        persist_on_turn: false,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

/// The network between the nodes of a test, by name.
#[derive(Default)]
struct Net {
    nodes: Mutex<HashMap<String, Weak<ClusterNode>>>,
    /// Every third answer gets lost.
    lossy: AtomicBool,
    carried: AtomicUsize,
}

#[async_trait::async_trait]
impl PeerCarrier for Net {
    async fn carry(&self, url: &str, body: Vec<u8>) -> Result<Vec<u8>, String> {
        let node = self.nodes.lock().unwrap().get(url).and_then(Weak::upgrade);
        let node = node.ok_or("connection refused")?;
        let answer = node.take_mail(&body).await.ok_or("403")?;
        let n = self.carried.fetch_add(1, Ordering::SeqCst);
        if self.lossy.load(Ordering::SeqCst) && n.is_multiple_of(3) {
            return Err("connection reset".into());
        }
        Ok(answer)
    }
}

async fn join_as(
    net: &Arc<Net>,
    name: &str,
    b: &Arc<dyn ObjectStore>,
    knows_template: bool,
) -> Arc<ClusterNode> {
    static N: AtomicUsize = AtomicUsize::new(0);
    let root = std::env::temp_dir().join(format!(
        "sp-balance-{name}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&root);
    let host = Host::start(HostConfig::named(name), &root).unwrap();
    if knows_template {
        host.registry.register("t:tally", Arc::new(Make));
    }
    let cfg = LeaseConfig {
        ttl: TTL,
        loss_hold: Duration::from_millis(300),
        safety_margin: Duration::from_millis(90),
    };
    let n = Arc::new(ClusterNode::new(Arc::new(host), b.clone(), cfg));
    n.start_renewal();
    n.start_failover("", Duration::from_millis(50), 16);
    net.nodes
        .lock()
        .unwrap()
        .insert(name.into(), Arc::downgrade(&n));
    n.serve_peers(name, net.clone()).await.unwrap();
    n.start_balancing("");
    n
}

async fn join(net: &Arc<Net>, name: &str, b: &Arc<dyn ObjectStore>) -> Arc<ClusterNode> {
    join_as(net, name, b, true).await
}

async fn wait_for(what: &str, limit: Duration, mut ok: impl FnMut() -> bool) -> Duration {
    let t = Instant::now();
    while !ok() {
        assert!(t.elapsed() < limit, "{what}: not within {limit:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    t.elapsed()
}

fn counts(nodes: &[Arc<ClusterNode>]) -> Vec<usize> {
    nodes.iter().map(|n| n.owned_count()).collect()
}

fn even(nodes: &[Arc<ClusterNode>], total: usize) -> bool {
    let c = counts(nodes);
    c.iter().sum::<usize>() == total && c.iter().max().unwrap() - c.iter().min().unwrap() <= 1
}

type Nodes = Arc<Mutex<Vec<Arc<ClusterNode>>>>;

/// Clients that go by what the nodes tell them, like the HTTP API's.
#[derive(Default)]
struct Load {
    stop: AtomicBool,
    acked: Mutex<HashMap<String, u64>>,
    /// Calls whose outcome the client does not know.
    unsure: Mutex<HashMap<String, u64>>,
    refused: AtomicU64,
    all: AtomicU64,
    worst: Mutex<Duration>,
}

async fn client(load: Arc<Load>, nodes: Nodes, cell: String) {
    let mut at: Option<String> = None;
    let mut since = Instant::now();
    while !load.stop.load(Ordering::SeqCst) {
        let now = nodes.lock().unwrap().clone();
        let node = now
            .iter()
            .find(|n| Some(&n.id) == at.as_ref())
            .or_else(|| now.iter().find(|n| n.serves("core", &cell)))
            .unwrap_or(&now[0]);
        match node.call_durable("core", &cell, "add", vec![]).await {
            Ok(_) => {
                *load.acked.lock().unwrap().entry(cell.clone()).or_default() += 1;
                load.all.fetch_add(1, Ordering::SeqCst);
                let mut w = load.worst.lock().unwrap();
                *w = (*w).max(since.elapsed());
                since = Instant::now();
                at = Some(node.id.clone());
            }
            Err(CellError::Other(m)) if m.starts_with("redirect:") => {
                at = Some(m["redirect:".len()..].to_string());
                continue;
            }
            Err(CellError::Other(m)) if m == "unowned" => {
                load.refused.fetch_add(1, Ordering::SeqCst);
                at = None;
            }
            Err(_) => {
                *load.unsure.lock().unwrap().entry(cell.clone()).or_default() += 1;
                at = None;
            }
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn read(nodes: &[Arc<ClusterNode>], cell: &str) -> (u64, u64, u64) {
    let t = Instant::now();
    loop {
        for n in nodes.iter().filter(|n| n.serves("core", cell)) {
            if let Ok(b) = n.call("core", cell, "get", vec![]).await {
                return (num(&b), num(&b[8..]), num(&b[16..]));
            }
        }
        assert!(t.elapsed() < Duration::from_secs(20), "nobody has {cell}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// What was acknowledged is there, nothing more than was asked for, and
/// every note between cells arrived once and in order.
async fn check(load: &Load, nodes: &[Arc<ClusterNode>], cells: &[(String, Vec<String>)]) {
    let mut sent: HashMap<&str, u64> = HashMap::new();
    let (acked, unsure) = (
        load.acked.lock().unwrap().clone(),
        load.unsure.lock().unwrap().clone(),
    );
    for (c, to) in cells {
        let (n, ..) = read(nodes, c).await;
        let a = acked.get(c).copied().unwrap_or(0);
        let u = unsure.get(c).copied().unwrap_or(0);
        assert!(n >= a, "{c}: {a} acknowledged, {n} there");
        assert!(n <= a + u, "{c}: {a} acknowledged + {u} unsure, {n} there");
        for t in to {
            *sent.entry(t).or_default() += n;
        }
    }
    for (c, want) in sent {
        let t = Instant::now();
        let mut got = read(nodes, c).await;
        while got.1 < want && t.elapsed() < Duration::from_secs(20) {
            tokio::time::sleep(Duration::from_millis(50)).await;
            got = read(nodes, c).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        got = (got.0, read(nodes, c).await.1, read(nodes, c).await.2);
        assert_eq!(got.1, want, "{c}: notes sent and received");
        assert_eq!(got.2, 0, "{c}: notes out of order");
    }
    for (c, _) in cells {
        // None for a moment, if it is just on its way to another node.
        let t = Instant::now();
        loop {
            let owners: Vec<&str> = nodes
                .iter()
                .filter(|n| n.serves("core", c))
                .map(|n| n.id.as_str())
                .collect();
            assert!(owners.len() <= 1, "{c} is served by {owners:?}");
            if owners.len() == 1 {
                break;
            }
            assert!(t.elapsed() < Duration::from_secs(20), "nobody has {c}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// `n` cells; every fourth one sends notes to the next two.
fn ring(n: usize) -> Vec<(String, Vec<String>)> {
    (0..n)
        .map(|i| {
            let to = |d| format!("c{}", (i + d) % n);
            let to = if i % 4 == 0 {
                vec![to(1), to(2)]
            } else {
                vec![]
            };
            (format!("c{i}"), to)
        })
        .collect()
}

async fn create(node: &ClusterNode, cells: &[(String, Vec<String>)]) {
    for (c, to) in cells {
        node.create(&spec(c, to)).await.unwrap();
    }
}

fn start_load(nodes: &Nodes, cells: &[(String, Vec<String>)]) -> (Arc<Load>, Vec<Client>) {
    let load = Arc::new(Load::default());
    let js = cells
        .iter()
        .map(|(c, _)| tokio::spawn(client(load.clone(), nodes.clone(), c.clone())))
        .collect();
    (load, js)
}
type Client = tokio::task::JoinHandle<()>;

async fn stop(load: &Load, js: Vec<Client>) {
    load.stop.store(true, Ordering::SeqCst);
    for j in js {
        j.await.unwrap();
    }
}

/// One node has everything; a second and a third join while clients write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joining_node_takes_its_share_under_load() {
    let slow = Arc::new(FaultyBucket::new(Arc::new(MemBucket::new()), 5));
    let b: Arc<dyn ObjectStore> = slow.clone();
    let net = Arc::new(Net::default());
    let first = join(&net, "a", &b).await;
    let cells = ring(40);
    create(&first, &cells).await;
    slow.set_delay(Duration::from_millis(2));
    let nodes: Nodes = Arc::new(Mutex::new(vec![first]));
    let (load, js) = start_load(&nodes, &cells);
    tokio::time::sleep(Duration::from_millis(300)).await;
    for name in ["b", "c"] {
        let n = join(&net, name, &b).await;
        let all = {
            let mut l = nodes.lock().unwrap();
            l.push(n);
            l.clone()
        };
        let took = wait_for("even shares", Duration::from_secs(20), || even(&all, 40)).await;
        eprintln!("{name}: {:?} after {took:?}", counts(&all));
    }
    // And there it stays.
    let all = nodes.lock().unwrap().clone();
    let moves = |l: &[Arc<ClusterNode>]| l.iter().map(|n| n.move_stats().received).sum::<u64>();
    let before = moves(&all);
    tokio::time::sleep(TTL * 3).await;
    assert_eq!(moves(&all), before, "cells keep moving");
    stop(&load, js).await;
    let given = all.iter().map(|n| n.move_stats().given).sum::<u64>();
    // (More, if a busy machine could not take one in time and it went back.)
    assert!(given >= before, "{given} given, {before} received");
    // 20 to the second node, then 13 or 14 to the third, and a few more
    // because nobody has the exact counts of all.
    assert!((33..=42).contains(&before), "{before} moves");
    check(&load, &all, &cells).await;
    eprintln!(
        "{} writes, {before} moves, longest wait {:?}, {} refusals",
        load.all.load(Ordering::SeqCst),
        load.worst.lock().unwrap(),
        load.refused.load(Ordering::SeqCst)
    );
    // Nobody dies here, so no call may end without an answer.
    assert!(load.unsure.lock().unwrap().is_empty());
}

/// Machines join and die, givers and takers alike, while cells move between
/// them and answers get lost.
async fn kills(round_ms: u64, second: bool) {
    let slow = Arc::new(FaultyBucket::new(Arc::new(MemBucket::new()), 5));
    let b: Arc<dyn ObjectStore> = slow.clone();
    let net = Arc::new(Net::default());
    let first = join(&net, "m0", &b).await;
    let cells = ring(24);
    create(&first, &cells).await;
    let other = join(&net, "m1", &b).await;
    slow.set_delay(Duration::from_millis(3));
    net.lossy.store(true, Ordering::SeqCst);
    let nodes: Nodes = Arc::new(Mutex::new(vec![first, other]));
    let (load, js) = start_load(&nodes, &cells);
    let mut moved = 0;
    for round in 0..8u64 {
        let next = join(&net, &format!("m{}", 2 + round), &b).await;
        nodes.lock().unwrap().push(next.clone());
        // Kill as soon as something has moved: more is under way then.
        let t = Instant::now();
        while next.move_stats().received == 0 && t.elapsed() < Duration::from_secs(6) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        tokio::time::sleep(Duration::from_millis(round * round_ms % 90)).await;
        moved += next.move_stats().received;
        let dead = {
            let mut l = nodes.lock().unwrap();
            // The giver (the oldest), or the one that has just joined.
            let i = if (round % 2 == 1) == second {
                l.len() - 1
            } else {
                0
            };
            l.remove(i)
        };
        dead.crash().await;
        let left = nodes.lock().unwrap().clone();
        wait_for("takeover", Duration::from_secs(60), || {
            cells
                .iter()
                .all(|(c, _)| left.iter().any(|n| n.serves("core", c)))
        })
        .await;
        let done = load.all.load(Ordering::SeqCst);
        wait_for("clients go on", Duration::from_secs(60), || {
            load.all.load(Ordering::SeqCst) > done + 50
        })
        .await;
    }
    stop(&load, js).await;
    net.lossy.store(false, Ordering::SeqCst);
    let left = nodes.lock().unwrap().clone();
    check(&load, &left, &cells).await;
    assert!(moved > 8, "only {moved} cells moved");
    eprintln!(
        "{} writes, {moved} moves before the kills",
        load.all.load(Ordering::SeqCst)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killed_givers_and_takers_lose_nothing() {
    kills(23, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killed_takers_and_givers_lose_nothing() {
    kills(37, true).await;
}

/// A cell that moved unnoticed by the other nodes comes back as fast as any
/// other when its new owner dies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cells_that_moved_are_found_when_their_new_owner_dies() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let net = Arc::new(Net::default());
    let first = join(&net, "a", &b).await;
    let cells = ring(30);
    create(&first, &cells).await;
    let witness = join(&net, "w", &b).await;
    let two = vec![first.clone(), witness.clone()];
    wait_for("even shares", Duration::from_secs(20), || even(&two, 30)).await;
    // Both know every lease by now (a full scan has passed).
    tokio::time::sleep(TTL * 2).await;
    let taker = join(&net, "t", &b).await;
    let three = vec![first.clone(), witness.clone(), taker.clone()];
    wait_for("even shares", Duration::from_secs(20), || even(&three, 30)).await;
    taker.crash().await;
    let took = wait_for("takeover", Duration::from_secs(60), || {
        two.iter().map(|n| n.owned_count()).sum::<usize>() == 30
    })
    .await;
    eprintln!("30 cells back after {took:?}");
    // Its claim, the hold, and a second for the scans and claims; a full
    // round of re-reading would take ten claims.
    assert!(took < TTL * 5, "took {took:?}");
    let all = Load::default();
    check(&all, &two, &cells).await;
}

/// Two machines die that had each other's last saves. Their cells wait for
/// one of them to come back; the other cells are shared out all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cells_that_cannot_come_back_do_not_stop_the_sharing() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let net = Arc::new(Net::default());
    let cfg = LeaseConfig {
        ttl: TTL,
        loss_hold: Duration::from_millis(300),
        safety_margin: Duration::from_millis(90),
    };
    // A session with saves that only a replica holds, which nobody has.
    let dir = Arc::new(SessionDirectory::new(b.clone(), "lost", cfg));
    let lost = NodeSession::new(b.clone(), "lost", cfg, dir);
    lost.renew().unwrap();
    let sid = lost.sid().unwrap();
    lost.commit(
        &sid,
        &[],
        ReplicaChange::Set {
            node: "gone".into(),
            journal: "j".into(),
        },
    )
    .unwrap();
    drop(lost);
    let first = join(&net, "a", &b).await;
    let cells = ring(12);
    create(&first, &cells).await;
    tokio::time::sleep(TTL * 2).await;
    let second = join(&net, "b", &b).await;
    let both = vec![first, second];
    wait_for("even shares", Duration::from_secs(20), || even(&both, 12)).await;
    // The lost ones are still waited for.
    assert!(b.list("session/lost/").unwrap().len() == 1);
    check(&Load::default(), &both, &cells).await;
}

/// A node that cannot run the cells it asked for gives them back, and does
/// not try again and again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_cannot_run_the_cells_stops_asking() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let net = Arc::new(Net::default());
    let first = join(&net, "a", &b).await;
    let cells = ring(12);
    create(&first, &cells).await;
    let nodes: Nodes = Arc::new(Mutex::new(vec![first.clone()]));
    let (load, js) = start_load(&nodes, &cells);
    let odd = join_as(&net, "odd", &b, false).await;
    wait_for("an attempt", Duration::from_secs(20), || {
        first.move_stats().given > 0
    })
    .await;
    wait_for("the cells to come back", Duration::from_secs(20), || {
        first.owned_count() == 12
    })
    .await;
    // Its first request, for 6, and then one at a time, 1.8 s, 3.6 s, ...
    // apart. Without these pauses it would be 13 to 19 by now.
    let t = Instant::now();
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let given = first.move_stats().given;
    assert!(given <= 9, "{given} asked for in {:?}", t.elapsed());
    assert_eq!(odd.owned_count(), 0);
    odd.leave().await;
    wait_for("the cells to come back", Duration::from_secs(20), || {
        first.owned_count() == 12
    })
    .await;
    stop(&load, js).await;
    // Handed back, which takes a fraction of a second: had nobody said so,
    // their old owner would have waited for 2 s to look after them.
    let worst = *load.worst.lock().unwrap();
    assert!(worst < Duration::from_secs(2), "{worst:?}");
    check(&load, &[first], &cells).await;
}

/// Callers of a cell on its way are sent to where it will be, and wait there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leaving_and_switched_off_nodes_neither_take_nor_give() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let net = Arc::new(Net::default());
    let first = join(&net, "a", &b).await;
    let cells = ring(8);
    create(&first, &cells).await;
    let second = join(&net, "b", &b).await;
    let both = vec![first.clone(), second.clone()];
    wait_for("even shares", Duration::from_secs(20), || even(&both, 8)).await;
    let moved: Vec<&String> = cells
        .iter()
        .map(|(c, _)| c)
        .filter(|c| second.serves("core", c))
        .collect();
    assert_eq!(moved.len(), 4);
    for c in moved {
        assert_eq!(first.route("core", c), Route::Redirect("b".into()));
    }
    assert_eq!(second.leave().await, 4);
    wait_for("the rest to take over", Duration::from_secs(10), || {
        first.owned_count() == 8
    })
    .await;
    check(&Load::default(), &[first], &cells).await;
}
