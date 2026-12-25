//! Messages between the cells of a cluster: applied exactly once, whichever
//! machine dies when, and wherever sender and receiver run.
//!
//! The sender numbers its messages (its state is the last number); the
//! ledger keeps every number it applied. A lost message is a hole, a
//! repeated one a double, and one of a turn that was lost with its machine
//! a number beyond the sender's last.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use sieveplate_core::{BoxedCell, Cell, CellError, CellFactory, Envelope, TurnCtx};
use sieveplate_engine::{CapSpec, CellSpec, ClusterNode, Host, HostConfig, Isolation, PeerCarrier};
use sieveplate_store::{FaultyBucket, LeaseConfig, MemBucket, ObjectStore};

fn num(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

/// `go` (payload: how many) sends the next numbers to every target.
struct Numberer(u64);

#[async_trait::async_trait]
impl Cell for Numberer {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        if env.kind == "go" {
            for _ in 0..num(&env.payload) {
                self.0 += 1;
                for (_, c) in ctx.capabilities() {
                    ctx.send(&c.target.to_path(), "put", self.0.to_le_bytes().to_vec())?;
                }
            }
        }
        ctx.set_reply(self.0.to_le_bytes().to_vec());
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(self.0.to_le_bytes().to_vec())
    }
    fn restore(&mut self, d: &[u8]) -> Result<(), CellError> {
        self.0 = num(d);
        Ok(())
    }
}

/// `put` keeps the number (13 is refused) and passes it on to its targets;
/// anything else replies with the list.
#[derive(Default)]
struct Ledger(Vec<u64>);

#[async_trait::async_trait]
impl Cell for Ledger {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        if env.kind != "put" {
            ctx.set_reply(self.snapshot()?);
            return Ok(());
        }
        let n = num(&env.payload);
        if n == 13 {
            return Err(CellError::Other("thirteen".into()));
        }
        self.0.push(n);
        for (_, c) in ctx.capabilities() {
            ctx.send(&c.target.to_path(), "put", n.to_le_bytes().to_vec())?;
        }
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(self.0.iter().flat_map(|n| n.to_le_bytes()).collect())
    }
    fn restore(&mut self, d: &[u8]) -> Result<(), CellError> {
        self.0 = d.chunks(8).map(num).collect();
        Ok(())
    }
}

struct Make<F>(&'static str, F);
impl<F: Fn() -> BoxedCell + Send + Sync> CellFactory for Make<F> {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok((self.1)())
    }
    fn descriptor(&self) -> String {
        self.0.into()
    }
}

fn spec(name: &str, template: &str, to: &[&str], durable: bool) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: template.into(),
        caps: to
            .iter()
            .map(|t| CapSpec {
                to: format!("core/{t}"),
                rights: vec!["send".into()],
            })
            .collect(),
        sleep_after_ms: None,
        persist_on_turn: durable,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn cfg() -> LeaseConfig {
    LeaseConfig {
        ttl: Duration::from_millis(900),
        loss_hold: Duration::from_millis(300),
        safety_margin: Duration::from_millis(90),
    }
}

fn boot(name: &str, b: &Arc<dyn ObjectStore>) -> Arc<ClusterNode> {
    static N: AtomicUsize = AtomicUsize::new(0);
    let root = std::env::temp_dir().join(format!(
        "sp-mail-{name}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&root);
    let host = Host::start(
        HostConfig {
            host: name.into(),
            vats: vec!["core".into()],
            mailbox_capacity: 1024,
            worker_exe: None,
            drain_on_shutdown: false,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        &root,
    )
    .unwrap();
    let numberer = Make("numberer/v1", || Box::new(Numberer(0)) as BoxedCell);
    let ledger = Make("ledger/v1", || Box::<Ledger>::default() as BoxedCell);
    host.registry.register("t:numberer", Arc::new(numberer));
    host.registry.register("t:ledger", Arc::new(ledger));
    let n = Arc::new(ClusterNode::new(Arc::new(host), b.clone(), cfg()));
    n.start_renewal();
    n.start_failover("", Duration::from_millis(50), 16);
    n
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

async fn join(net: &Arc<Net>, name: &str, b: &Arc<dyn ObjectStore>) -> Arc<ClusterNode> {
    let n = boot(name, b);
    net.nodes
        .lock()
        .unwrap()
        .insert(name.into(), Arc::downgrade(&n));
    n.serve_peers(name, net.clone()).await.unwrap();
    n
}

/// Ask whichever node has the cell; `None` while none has.
async fn ask(nodes: &[Arc<ClusterNode>], cell: &str, kind: &str, n: u64) -> Option<Vec<u8>> {
    for node in nodes {
        if node.serves("core", cell) {
            let p = n.to_le_bytes().to_vec();
            return node.call_durable("core", cell, kind, p).await.ok();
        }
    }
    None
}

async fn ask_until(nodes: &[Arc<ClusterNode>], cell: &str, kind: &str) -> Vec<u8> {
    let t = Instant::now();
    loop {
        if let Some(b) = ask(nodes, cell, kind, 0).await {
            return b;
        }
        assert!(t.elapsed() < Duration::from_secs(20), "nobody has {cell}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Every ledger holds each number up to the sender's last once, in order,
/// and nothing else.
async fn check(nodes: &[Arc<ClusterNode>], from: &str, ledgers: &[&str]) -> u64 {
    let last = num(&ask_until(nodes, from, "last").await);
    let want: Vec<u64> = (1..=last).filter(|n| *n != 13).collect();
    for l in ledgers {
        let t = Instant::now();
        let mut got: Vec<u64> = Vec::new();
        while got.len() < want.len() && t.elapsed() < Duration::from_secs(20) {
            tokio::time::sleep(Duration::from_millis(50)).await;
            got = ask_until(nodes, l, "all")
                .await
                .chunks(8)
                .map(num)
                .collect();
        }
        // Let doubles arrive, if there are any.
        tokio::time::sleep(Duration::from_millis(300)).await;
        got = ask_until(nodes, l, "all")
            .await
            .chunks(8)
            .map(num)
            .collect();
        let lost: Vec<&u64> = want.iter().filter(|n| !got.contains(n)).collect();
        assert!(
            lost.is_empty(),
            "{l}: {} of {last} lost: {lost:?}",
            lost.len()
        );
        let odd: Vec<&u64> = got.iter().filter(|n| !want.contains(n)).collect();
        assert!(odd.is_empty(), "{l}: never sent (of {last}): {odd:?}");
        assert_eq!(got.len(), want.len(), "{l}: some applied twice");
        assert!(got == want, "{l}: out of order");
    }
    last
}

/// Send until told to stop; every call that was answered counts.
fn send_all_the_time(
    nodes: Arc<Mutex<Vec<Arc<ClusterNode>>>>,
    from: &'static str,
    stop: Arc<AtomicBool>,
    answered: Arc<AtomicU64>,
) -> tokio::task::JoinHandle<u64> {
    tokio::spawn(async move {
        let mut acked = 0;
        while !stop.load(Ordering::SeqCst) {
            let now = nodes.lock().unwrap().clone();
            match ask(&now, from, "go", 3).await {
                Some(b) => {
                    acked = num(&b);
                    answered.fetch_add(1, Ordering::SeqCst);
                }
                None => tokio::time::sleep(Duration::from_millis(5)).await,
            }
        }
        acked
    })
}

/// Say what it was that never ended, long before the test runner gives up.
async fn in_time<T>(what: &str, f: impl std::future::Future<Output = T>) -> T {
    match tokio::time::timeout(Duration::from_secs(60), f).await {
        Ok(r) => r,
        Err(_) => {
            let me = std::process::id().to_string();
            let _ = std::process::Command::new("sh")
                .arg("-c")
                .arg(format!("sample {me} 1 -mayDie 2>/dev/null || for t in /proc/{me}/task/*; do cat $t/comm $t/wchan; echo; done"))
                .stdout(std::process::Stdio::inherit())
                .status();
            panic!("{what} does not come to an end")
        }
    }
}

/// Wait until `n` more calls were answered, however slow the machine is.
async fn progress(answered: &AtomicU64, n: u64) {
    let (t, from) = (Instant::now(), answered.load(Ordering::SeqCst));
    while answered.load(Ordering::SeqCst) < from + n {
        assert!(t.elapsed() < Duration::from_secs(60), "the sender is stuck");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Sender and receiver on one machine, which dies; the next one takes both
/// over, and dies too.
async fn machines_die_in_turn(durable: bool) {
    // A slow store: there is always something on its way.
    let slow = Arc::new(FaultyBucket::new(Arc::new(MemBucket::new()), 5));
    let b: Arc<dyn ObjectStore> = slow.clone();
    let first = boot("m0", &b);
    first
        .create(&spec("to", "t:ledger", &["further"], durable))
        .await
        .unwrap();
    for (name, template, to) in [
        ("further", "t:ledger", &[][..]),
        ("from", "t:numberer", &["to"][..]),
    ] {
        first
            .create(&spec(name, template, to, durable))
            .await
            .unwrap();
    }
    slow.set_delay(Duration::from_millis(4));
    let nodes = Arc::new(Mutex::new(vec![first]));
    let stop = Arc::new(AtomicBool::new(false));
    let answered = Arc::new(AtomicU64::new(0));
    let sender = send_all_the_time(nodes.clone(), "from", stop.clone(), answered.clone());
    for round in 1..=4u64 {
        progress(&answered, 10).await;
        tokio::time::sleep(Duration::from_millis(500 + 37 * round)).await;
        let next = boot(&format!("m{round}"), &b);
        let dead = nodes.lock().unwrap().remove(0);
        in_time("the crash", dead.crash()).await;
        nodes.lock().unwrap().push(next.clone());
        let t = Instant::now();
        while !["from", "to", "further"]
            .iter()
            .all(|c| next.serves("core", c))
        {
            assert!(t.elapsed() < Duration::from_secs(20), "no takeover");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.store(true, Ordering::SeqCst);
    let acked = in_time("the sender", sender).await.unwrap();
    let now = nodes.lock().unwrap().clone();
    let last = check(&now, "from", &["to", "further"]).await;
    assert!(last >= acked, "acked {acked}, last {last}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dying_machine_loses_no_message() {
    machines_die_in_turn(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dying_machine_loses_no_message_of_durable_cells() {
    machines_die_in_turn(true).await;
}

/// Every cell on a machine of its own; messages cross the network, whose
/// answers sometimes get lost, and one machine after the other dies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn machines_dying_between_sender_and_receiver_lose_no_message() {
    let slow = Arc::new(FaultyBucket::new(Arc::new(MemBucket::new()), 5));
    let b: Arc<dyn ObjectStore> = slow.clone();
    let net = Arc::new(Net::default());
    let mut all = Vec::new();
    for i in 0..3 {
        all.push(join(&net, &format!("n{i}"), &b).await);
    }
    // Made in this order, so that each finds its receivers' machine later.
    let cells = [
        ("from", spec("from", "t:numberer", &["to", "also"], false)),
        ("to", spec("to", "t:ledger", &["further"], true)),
        ("also", spec("also", "t:ledger", &[], false)),
        ("further", spec("further", "t:ledger", &[], false)),
    ];
    for (i, (_, s)) in cells.iter().enumerate() {
        all[i % 3].create(s).await.unwrap();
    }
    slow.set_delay(Duration::from_millis(2));
    net.lossy.store(true, Ordering::SeqCst);
    let nodes = Arc::new(Mutex::new(all));
    let stop = Arc::new(AtomicBool::new(false));
    let answered = Arc::new(AtomicU64::new(0));
    let sender = send_all_the_time(nodes.clone(), "from", stop.clone(), answered.clone());
    for round in 0..6u64 {
        progress(&answered, 10).await;
        tokio::time::sleep(Duration::from_millis(400 + 53 * round)).await;
        let next = join(&net, &format!("n{}", 3 + round), &b).await;
        let dead = nodes.lock().unwrap().remove(0);
        in_time("the crash", dead.crash()).await;
        nodes.lock().unwrap().push(next);
        let t = Instant::now();
        let served = |c: &str| {
            let now = nodes.lock().unwrap().clone();
            now.iter().any(|n| n.serves("core", c))
        };
        while !cells.iter().all(|(c, _)| served(c)) {
            assert!(t.elapsed() < Duration::from_secs(20), "no takeover");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.store(true, Ordering::SeqCst);
    let acked = in_time("the sender", sender).await.unwrap();
    let now = nodes.lock().unwrap().clone();
    let last = check(&now, "from", &["to", "also", "further"]).await;
    assert!(last >= acked, "acked {acked}, last {last}");
    assert!(net.carried.load(Ordering::SeqCst) > 20, "all on one node?");
    // Everything has arrived, and the senders know.
    let t = Instant::now();
    while now.iter().any(|n| n.undelivered() > 0) {
        assert!(t.elapsed() < Duration::from_secs(10), "never settled");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Cells that change hands in good order keep their messages too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn moving_cells_lose_no_message() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let net = Arc::new(Net::default());
    let x = join(&net, "x", &b).await;
    let y = join(&net, "y", &b).await;
    let from = spec("from", "t:numberer", &["to"], false);
    x.create(&from).await.unwrap();
    y.create(&spec("to", "t:ledger", &[], false)).await.unwrap();
    let nodes = vec![x.clone(), y.clone()];
    let stop = Arc::new(AtomicBool::new(false));
    let list = Arc::new(Mutex::new(nodes.clone()));
    let answered = Arc::new(AtomicU64::new(0));
    let sender = send_all_the_time(list, "from", stop.clone(), answered.clone());
    for i in 0..12 {
        progress(&answered, 5).await;
        tokio::time::sleep(Duration::from_millis(40)).await;
        let cell = if i % 3 == 0 { "from" } else { "to" };
        let (a, b) = if x.serves("core", cell) {
            (&x, &y)
        } else {
            (&y, &x)
        };
        sieveplate_engine::handoff(a, b, "core", cell)
            .await
            .unwrap();
    }
    stop.store(true, Ordering::SeqCst);
    in_time("the sender", sender).await.unwrap();
    check(&nodes, "from", &["to"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cells_beside_the_cluster_and_limits() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let net = Arc::new(Net::default());
    let n = join(&net, "n", &b).await;
    let nodes = [n.clone()];
    // A cell of this machine alone, unknown to the store.
    let plain = spec("plain", "t:ledger", &[], false);
    n.host.create_cell(&plain).await.unwrap();
    n.create(&spec("from", "t:numberer", &["plain"], false))
        .await
        .unwrap();
    ask(&nodes, "from", "go", 5).await.unwrap();
    let t = Instant::now();
    let list = || async {
        let to = sieveplate_core::Port::new("n", "core", "plain");
        let r = n
            .host
            .fabric
            .call(to, "all", vec![], Duration::from_secs(5));
        r.await.unwrap().chunks(8).map(num).collect::<Vec<u64>>()
    };
    while list().await != [1, 2, 3, 4, 5] {
        assert!(t.elapsed() < Duration::from_secs(10), "{:?}", list().await);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // More than a cell may keep: the turn fails as a whole.
    assert!(ask(&nodes, "from", "go", 10_001).await.is_none());
    assert_eq!(num(&ask(&nodes, "from", "last", 0).await.unwrap()), 5);
    // Not from a node of this cluster.
    assert!(n.take_mail(b"").await.is_none());
    assert!(n.take_mail(&[7; 200]).await.is_none());
}
