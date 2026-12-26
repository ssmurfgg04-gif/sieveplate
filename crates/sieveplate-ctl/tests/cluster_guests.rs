//! Process and WebAssembly cells in a cluster: they move to nodes that join,
//! come back when a node dies, and stay what they are on a single machine:
//! a turn that fails changes nothing, and a cell sends only what it may.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use sieveplate_core::CellError;
use sieveplate_engine::{CapSpec, CellSpec, ClusterNode, Host, HostConfig, Isolation, PeerCarrier};
use sieveplate_store::{LeaseConfig, MemBucket, ObjectStore};

const TTL: Duration = Duration::from_millis(1500);
const LONG: Duration = Duration::from_secs(30);

/// One test at a time: one of them counts (and kills) this process's workers.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn num(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

fn one() -> Vec<u8> {
    1u64.to_le_bytes().to_vec()
}

fn modules() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/cells")
}

fn spec(name: &str, template: &str, isolation: Isolation) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: template.into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

/// One of each kind that this machine can run; all of them count.
fn kinds() -> Vec<CellSpec> {
    let mut all = vec![
        spec("thread", "builtin:counter", Isolation::Thread),
        spec("wasm", "wasm:counter.wasm", Isolation::Wasm),
        spec(
            "same",
            "wasm:replay-kit.wasm#deterministic",
            Isolation::Wasm,
        ),
    ];
    if cfg!(target_os = "linux") {
        all.push(spec("process", "builtin:counter", Isolation::Process));
    }
    all
}

#[derive(Default)]
struct Net(Mutex<HashMap<String, Weak<ClusterNode>>>);

#[async_trait::async_trait]
impl PeerCarrier for Net {
    async fn carry(&self, url: &str, body: Vec<u8>) -> Result<Vec<u8>, String> {
        let node = self.0.lock().unwrap().get(url).and_then(Weak::upgrade);
        let node = node.ok_or("connection refused")?;
        node.take_mail(&body).await.ok_or("403".into())
    }
}

/// A node that finds its modules in `dir`.
async fn node(
    net: &Arc<Net>,
    name: &str,
    b: &Arc<dyn ObjectStore>,
    dir: &Path,
) -> Arc<ClusterNode> {
    let root = std::env::temp_dir().join(format!("sp-guests-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let mut cfg = HostConfig::named(name);
    cfg.worker_exe = Some(env!("CARGO_BIN_EXE_sieve").into());
    let host = Host::start(cfg, &root).unwrap();
    sieveplate_cells::register_all(&host.registry);
    host.wasms.set_module_dirs(vec![dir.to_path_buf()]);
    let cfg = LeaseConfig {
        ttl: TTL,
        loss_hold: Duration::from_millis(300),
        safety_margin: Duration::from_millis(150),
    };
    let n = Arc::new(ClusterNode::new(Arc::new(host), b.clone(), cfg));
    n.start_renewal();
    n.start_failover("", Duration::from_millis(50), 16);
    net.0
        .lock()
        .unwrap()
        .insert(name.into(), Arc::downgrade(&n));
    n.serve_peers(name, net.clone()).await.unwrap();
    n
}

async fn wait_for(what: &str, mut ok: impl FnMut() -> bool) {
    let t = Instant::now();
    while !ok() {
        assert!(t.elapsed() < LONG, "{what}: not within {LONG:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn count(n: &ClusterNode, cell: &str) -> u64 {
    num(&n.call("core", cell, "get", vec![]).await.unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_turn_changes_nothing() {
    let _one = SERIAL.lock().await;
    let (net, b) = (Arc::new(Net::default()), Arc::new(MemBucket::new()));
    let b: Arc<dyn ObjectStore> = b;
    let n = node(&net, "f", &b, &modules()).await;
    for s in kinds() {
        let c = s.name.clone();
        n.create(&s).await.unwrap();
        assert_eq!(count(&n, &c).await, 0, "{c}");
        for _ in 0..3 {
            n.call_durable("core", &c, "add", one()).await.unwrap();
        }
        let e = n.call_durable("core", &c, "nonsense", vec![]).await;
        assert!(e.is_err(), "{c}: {e:?}");
        n.call_durable("core", &c, "add", one()).await.unwrap();
        assert_eq!(count(&n, &c).await, 4, "{c}");
    }
    // Templates that are not there are named at once.
    for (t, i) in [
        ("wasm:none.wasm", Isolation::Wasm),
        ("builtin:counter", Isolation::Wasm),
        ("builtin:none", Isolation::Process),
    ] {
        let e = n.create(&spec("x", t, i)).await.unwrap_err().to_string();
        assert!(
            cfg!(not(target_os = "linux")) || e.contains("none") || e.contains(t),
            "{e}"
        );
    }
    n.crash().await;
}

/// Callers keep adding while the cells move to a node that joins, and while
/// the node they are on is killed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cells_of_every_kind_move_and_come_back() {
    let _one = SERIAL.lock().await;
    let (net, b) = (Arc::new(Net::default()), Arc::new(MemBucket::new()));
    let b: Arc<dyn ObjectStore> = b;
    let first = node(&net, "a", &b, &modules()).await;
    first.start_balancing("");
    let mut cells = Vec::new();
    for i in 0..3 {
        for mut s in kinds() {
            s.name = format!("{}{i}", s.name);
            first.create(&s).await.unwrap();
            cells.push(s.name);
        }
    }
    let nodes = Arc::new(Mutex::new(vec![first.clone()]));
    let stop = Arc::new(AtomicBool::new(false));
    // (acknowledged, outcome unknown)
    let clients: Vec<_> = cells
        .iter()
        .map(|c| {
            let (c, nodes, stop) = (c.clone(), nodes.clone(), stop.clone());
            tokio::spawn(async move {
                let (mut acked, mut unsure) = (0, 0);
                while !stop.load(Ordering::SeqCst) {
                    let all = nodes.lock().unwrap().clone();
                    for n in all.iter().filter(|n| n.serves("core", &c)) {
                        match n.call_durable("core", &c, "add", one()).await {
                            Ok(_) => acked += 1,
                            Err(CellError::Other(m))
                                if m == "unowned" || m.starts_with("redirect:") => {}
                            Err(_) => unsure += 1,
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(3)).await;
                }
                (acked, unsure)
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let joined: Vec<_> = [
        node(&net, "b", &b, &modules()).await,
        node(&net, "c", &b, &modules()).await,
    ]
    .into_iter()
    .inspect(|n| {
        n.start_balancing("");
        nodes.lock().unwrap().push(n.clone());
    })
    .collect();
    let share = cells.len() / 3;
    wait_for("an even share", || {
        joined.iter().all(|n| n.owned_count() >= share)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    nodes.lock().unwrap().remove(1);
    joined[0].crash().await;
    let left = [first, joined[1].clone()];
    wait_for("the dead node's cells", || {
        left.iter().map(|n| n.owned_count()).sum::<usize>() == cells.len()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::SeqCst);
    let mut writes = 0;
    for (c, j) in cells.iter().zip(clients) {
        let (acked, unsure) = j.await.unwrap();
        writes += acked;
        let t = Instant::now();
        let there = loop {
            if let Some(n) = left.iter().find(|n| n.serves("core", c)) {
                if let Ok(v) = n.call("core", c, "get", vec![]).await {
                    break num(&v);
                }
            }
            assert!(t.elapsed() < LONG, "nobody has {c}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert!(acked > 10, "{c}: only {acked} writes");
        assert!(
            (acked..=acked + unsure).contains(&there),
            "{c}: {acked} acknowledged, {unsure} unsure, {there} there"
        );
    }
    eprintln!("{writes} writes to {} cells", cells.len());
    for n in left {
        n.crash().await;
    }
}

/// A node that lacks a module gives such cells back, and says so if asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_without_the_module_leaves_the_cell_alone() {
    let _one = SERIAL.lock().await;
    let (net, b) = (Arc::new(Net::default()), Arc::new(MemBucket::new()));
    let b: Arc<dyn ObjectStore> = b;
    let first = node(&net, "m", &b, &modules()).await;
    first.start_balancing("");
    for i in 0..4 {
        let s = spec(&format!("w{i}"), "wasm:counter.wasm", Isolation::Wasm);
        first.create(&s).await.unwrap();
    }
    let odd = node(
        &net,
        "without",
        &b,
        &std::env::temp_dir().join("sp-no-modules"),
    )
    .await;
    let e = odd
        .check(&spec("w", "wasm:counter.wasm", Isolation::Wasm))
        .await;
    assert!(e.unwrap_err().to_string().contains("counter.wasm"));
    odd.start_balancing("");
    wait_for("an attempt", || first.move_stats().given > 0).await;
    wait_for("the cells to come back", || first.owned_count() == 4).await;
    assert_eq!(count(&first, "w0").await, 0);
    odd.crash().await;
    first.crash().await;
}

/// What a guest sends leaves with its state, if its cell may send it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_guest_sends_only_what_its_cell_may() {
    let _one = SERIAL.lock().await;
    let (net, b) = (Arc::new(Net::default()), Arc::new(MemBucket::new()));
    let b: Arc<dyn ObjectStore> = b;
    let n = node(&net, "s", &b, &modules()).await;
    for c in ["yes", "no"] {
        let s = spec(c, "builtin:counter", Isolation::Thread);
        n.create(&s).await.unwrap();
    }
    let mut s = spec("sender", "builtin:sender", Isolation::Process);
    if cfg!(not(target_os = "linux")) {
        s.isolation = Isolation::Thread;
    }
    s.caps = vec![CapSpec {
        to: "core/yes".into(),
        rights: vec!["send".into()],
    }];
    n.create(&s).await.unwrap();
    let to = |c: &str| [format!("core/{c}\n").as_bytes(), &one()].concat();
    for _ in 0..5 {
        n.call_durable("core", "sender", "send", to("yes"))
            .await
            .unwrap();
        let e = n.call_durable("core", "sender", "send", to("no")).await;
        assert!(e.unwrap_err().to_string().contains("capability"));
    }
    let t = Instant::now();
    while count(&n, "yes").await < 5 {
        assert!(t.elapsed() < LONG, "sends are missing");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(count(&n, "no").await, 0);
    let sent = n.call("core", "sender", "sent", vec![]).await.unwrap();
    assert_eq!(num(&sent), 5);
    n.crash().await;
}

/// Worker processes of this test process.
#[cfg(target_os = "linux")]
fn workers() -> Vec<u32> {
    let me = std::process::id().to_string();
    let mut all = Vec::new();
    for p in std::fs::read_dir("/proc").unwrap().flatten() {
        let read = |f| std::fs::read_to_string(p.path().join(f)).unwrap_or_default();
        let stat = read("stat");
        let parent = stat
            .rsplit(')')
            .next()
            .unwrap_or("")
            .split_whitespace()
            .nth(1);
        if parent == Some(&me) && read("cmdline").contains("__worker") {
            all.extend(p.file_name().to_string_lossy().parse::<u32>());
        }
    }
    all
}

/// A worker that is killed is started again with the last saved state; one
/// that has nothing to do ends; and none is left when the node is gone.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_come_and_go_with_the_work() {
    let _one = SERIAL.lock().await;
    const POOL: usize = 4;
    let (net, b) = (Arc::new(Net::default()), Arc::new(MemBucket::new()));
    let b: Arc<dyn ObjectStore> = b;
    let n = node(&net, "w", &b, &modules()).await;
    for i in 0..6 {
        let mut s = spec(&format!("p{i}"), "builtin:counter", Isolation::Process);
        s.sleep_after_ms = Some(700);
        n.create(&s).await.unwrap();
    }
    for round in 1..=3u64 {
        for i in 0..6 {
            // The call that finds its worker dead may fail; it changed nothing.
            let c = format!("p{i}");
            let t = Instant::now();
            while n.call_durable("core", &c, "add", one()).await.is_err() {
                assert!(t.elapsed() < LONG);
            }
            assert_eq!(count(&n, &c).await, round, "{c}");
        }
        assert!(workers().len() >= 6, "{:?}", workers());
        for w in workers() {
            let _ = std::process::Command::new("kill")
                .args(["-9", &w.to_string()])
                .status();
        }
    }
    for i in 0..6 {
        let c = format!("p{i}");
        while n.call_durable("core", &c, "add", one()).await.is_err() {}
    }
    wait_for("idle workers to end", || workers().len() <= POOL).await;
    assert_eq!(count(&n, "p0").await, 4);
    n.crash().await;
    drop(n);
    wait_for("the last workers to end", || workers().is_empty()).await;
}
