//! A committed cell-to-cell send survives a crash of either side and is
//! applied exactly once: it counts as delivered when the RECEIVER has
//! committed it, not when a mailbox or a socket has taken it.
//!
//! The sender numbers its messages (its state is the next number). The
//! ledger keeps every number it applied, so a lost message is a hole and a
//! repeated one a double; counters keep the sum.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sieveplate_core::{BoxedCell, Cell, CellError, CellFactory, Envelope, Port, TurnCtx};
use sieveplate_engine::{CapSpec, CellSpec, Host, HostConfig, Isolation};
use sieveplate_fabric::LinkConfig;

fn num(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

/// `go` (payload: how many) sends that many numbered messages (1, 2, ...)
/// to `target` as `kind`; replies with the last number sent.
struct Numberer {
    last: u64,
    target: String,
    kind: &'static str,
}

#[async_trait::async_trait]
impl Cell for Numberer {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        if env.kind == "go" {
            for _ in 0..num(&env.payload) {
                self.last += 1;
                ctx.send(&self.target, self.kind, self.last.to_le_bytes().to_vec())?;
            }
        }
        ctx.set_reply(self.last.to_le_bytes().to_vec());
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(self.last.to_le_bytes().to_vec())
    }
    fn restore(&mut self, d: &[u8]) -> Result<(), CellError> {
        self.last = num(d);
        Ok(())
    }
}

/// `put` (or `add`) appends the number after `delay`, `note` the number
/// after it (its sender counts from 0); `all` replies with the list;
/// `fail` numbers in `refuse` make the handler fail.
struct Ledger {
    got: Vec<u64>,
    delay: Duration,
    refuse: Vec<u64>,
}

#[async_trait::async_trait]
impl Cell for Ledger {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        if env.kind != "all" {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            let n = num(&env.payload) + u64::from(env.kind == "note");
            if self.refuse.contains(&n) {
                return Err(CellError::Other(format!("number {n} refused")));
            }
            self.got.push(n);
        } else {
            ctx.set_reply(self.snapshot()?);
        }
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(self.got.iter().flat_map(|n| n.to_le_bytes()).collect())
    }
    fn restore(&mut self, d: &[u8]) -> Result<(), CellError> {
        self.got = d.chunks(8).map(num).collect();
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

/// One host of a test: how it is named, its files, what its cells do.
#[derive(Clone)]
struct Node {
    name: &'static str,
    root: PathBuf,
    /// Where `Numberer` sends, and which verb.
    target: &'static str,
    kind: &'static str,
    delay: Duration,
    refuse: Vec<u64>,
}

impl Node {
    fn new(tag: &str, name: &'static str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "sp-saved-{tag}-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        Self::at(root, name)
    }

    fn at(root: PathBuf, name: &'static str) -> Self {
        Node {
            name,
            root,
            target: "a/two/to",
            kind: "put",
            delay: Duration::ZERO,
            refuse: Vec::new(),
        }
    }

    async fn start(&self) -> Host {
        self.boot().await.0
    }

    /// Start the host and bring its cells back; also returns which.
    async fn boot(&self) -> (Host, Vec<String>) {
        std::fs::create_dir_all(self.root.join("modules")).unwrap();
        let cfg = || HostConfig {
            host: self.name.into(),
            vats: vec!["one".into(), "two".into()],
            mailbox_capacity: 1024,
            worker_exe: Some(PathBuf::from(env!("CARGO_BIN_EXE_sieve"))),
            // Shutdown aborts the vats mid-turn: a crash.
            drain_on_shutdown: false,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        };
        // An aborted vat lets go of the event log a moment later.
        let t0 = Instant::now();
        let host = loop {
            match Host::start(cfg(), &self.root) {
                Ok(h) => break h,
                Err(e) if e.to_string().contains("already open") && t0.elapsed().as_secs() < 10 => {
                    tokio::time::sleep(Duration::from_millis(20)).await
                }
                Err(e) => panic!("{e}"),
            }
        };
        let (target, kind) = (self.target.to_string(), self.kind);
        host.registry.register(
            "t:numberer",
            Arc::new(Make("numberer/v1", move || {
                Box::new(Numberer {
                    last: 0,
                    target: target.clone(),
                    kind,
                }) as BoxedCell
            })),
        );
        let (delay, refuse) = (self.delay, self.refuse.clone());
        host.registry.register(
            "t:ledger",
            Arc::new(Make("ledger/v1", move || {
                Box::new(Ledger {
                    got: Vec::new(),
                    delay,
                    refuse: refuse.clone(),
                }) as BoxedCell
            })),
        );
        let rep = host.recover_cells().await.unwrap();
        assert!(rep.is_clean(), "{rep:?}");
        let present = rep.present().cloned().collect();
        (host, present)
    }
}

fn spec(vat: &str, name: &str, template: &str, caps: &[&str], isolation: Isolation) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: vat.into(),
        template: template.into(),
        caps: caps
            .iter()
            .map(|c| CapSpec {
                to: c.to_string(),
                rights: vec!["send".into()],
            })
            .collect(),
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

async fn ask(h: &Host, vat: &str, cell: &str, kind: &str, n: u64) -> Result<Vec<u8>, CellError> {
    h.fabric
        .call(
            Port::new(h.host.as_str(), vat, cell),
            kind,
            n.to_le_bytes().to_vec(),
            Duration::from_secs(30),
        )
        .await
}

async fn numbers(h: &Host, vat: &str, cell: &str) -> Vec<u64> {
    let b = ask(h, vat, cell, "all", 0).await.unwrap();
    b.chunks(8).map(num).collect()
}

/// Wait until the ledger holds `want` numbers and let any doubles arrive.
async fn settle_numbers(h: &Host, vat: &str, cell: &str, want: u64) -> Vec<u64> {
    let t0 = Instant::now();
    while (numbers(h, vat, cell).await.len() as u64) < want && t0.elapsed().as_secs() < 20 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    numbers(h, vat, cell).await
}

/// `got` holds each of 1..=want once, in any order.
fn check_each_once(got: &[u64], want: u64) {
    let mut got = got.to_vec();
    got.sort_unstable();
    let missing: Vec<u64> = (1..=want)
        .filter(|n| got.binary_search(n).is_err())
        .collect();
    assert!(
        missing.is_empty(),
        "{} of {want} lost: {missing:?}",
        missing.len()
    );
    assert_eq!(got.len() as u64, want, "applied twice: {got:?}");
}

async fn assert_each_once(h: &Host, vat: &str, cell: &str, want: u64) {
    check_each_once(&settle_numbers(h, vat, cell, want).await, want);
}

/// Sends of this host's log that no receiver has settled.
fn unsettled(h: &Host) -> usize {
    sieveplate_engine::compaction::unacked_outboxes(&h.event_log().records().unwrap()).len()
}

async fn wait_settled(h: &Host) {
    let t0 = Instant::now();
    while unsettled(h) > 0 {
        assert!(
            t0.elapsed() < Duration::from_secs(20),
            "{} sends never settled",
            unsettled(h)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The host dies while the receiver's mailbox still holds most of the
/// messages: between two vats and inside one vat.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crash_with_a_full_mailbox_loses_nothing() {
    for (target, vat) in [("a/two/to", "two"), ("a/one/to", "one")] {
        let node = Node {
            target,
            delay: Duration::from_millis(20),
            ..Node::new("mailbox", "a")
        };
        let h = node.start().await;
        h.create_cell(&spec(
            "one",
            "from",
            "t:numberer",
            &[target],
            Isolation::Thread,
        ))
        .await
        .unwrap();
        h.create_cell(&spec(vat, "to", "t:ledger", &[], Isolation::Thread))
            .await
            .unwrap();
        assert_eq!(num(&ask(&h, "one", "from", "go", 40).await.unwrap()), 40);
        tokio::time::sleep(Duration::from_millis(150)).await;
        h.shutdown().await;
        drop(h);

        let node = Node {
            delay: Duration::ZERO,
            ..node
        };
        let h = node.start().await;
        assert_each_once(&h, vat, "to", 40).await;
        // Nothing is left to redeliver, now or after another restart.
        wait_settled(&h).await;
        h.shutdown().await;
        drop(h);
        let h = node.start().await;
        assert_each_once(&h, vat, "to", 40).await;
        h.shutdown().await;
        let _ = std::fs::remove_dir_all(&node.root);
    }
}

/// A message the receiver refuses (its handler fails) or that names no cell
/// is settled too: it is neither retried for ever nor redelivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_messages_are_settled() {
    let node = Node {
        refuse: vec![2],
        ..Node::new("refused", "a")
    };
    let h = node.start().await;
    h.create_cell(&spec(
        "one",
        "from",
        "t:numberer",
        &["a/two/to"],
        Isolation::Thread,
    ))
    .await
    .unwrap();
    // No such cell yet: refused.
    ask(&h, "one", "from", "go", 1).await.unwrap();
    wait_settled(&h).await;
    h.create_cell(&spec("two", "to", "t:ledger", &[], Isolation::Thread))
        .await
        .unwrap();
    ask(&h, "one", "from", "go", 2).await.unwrap();
    wait_settled(&h).await;
    assert_eq!(numbers(&h, "two", "to").await, vec![3]);
    h.shutdown().await;
    drop(h);
    let h = Node {
        refuse: vec![],
        ..node.clone()
    }
    .start()
    .await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(numbers(&h, "two", "to").await, vec![3]);
    h.shutdown().await;
    let _ = std::fs::remove_dir_all(&node.root);
}

/// The receiver's disk fails under its commit: its turn is undone, and the
/// message is delivered again instead of being dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_whose_commit_failed_is_delivered_again() {
    let node = Node {
        delay: Duration::from_millis(50),
        ..Node::new("commit", "a")
    };
    let h = node.start().await;
    h.create_cell(&spec(
        "one",
        "from",
        "t:numberer",
        &["a/two/to"],
        Isolation::Thread,
    ))
    .await
    .unwrap();
    h.create_cell(&spec("two", "to", "t:ledger", &[], Isolation::Thread))
        .await
        .unwrap();
    // The sends are committed; the receiver is still busy with them.
    ask(&h, "one", "from", "go", 3).await.unwrap();
    h.store.inject_sync_faults(u64::MAX);
    tokio::time::sleep(Duration::from_millis(500)).await;
    h.store.inject_sync_faults(0);
    assert_each_once(&h, "two", "to", 3).await;
    wait_settled(&h).await;
    assert!(h.metrics.counter("turn_commit_failed") > 0, "no fault hit");
    h.shutdown().await;
    let _ = std::fs::remove_dir_all(&node.root);
}

// ---------------------------------------------------------------------
// Two machines
// ---------------------------------------------------------------------

fn link(n: &Node) -> LinkConfig {
    LinkConfig::open(&n.root.join("fabric"), n.name).unwrap()
}

/// The receiving host dies with messages in its mailbox: they were on its
/// side of the wire, but not committed there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receiving_machine_crash_loses_nothing() {
    let a = Node {
        target: "b/two/to",
        ..Node::new("remote", "a")
    };
    let b = Node {
        delay: Duration::from_millis(20),
        ..Node::new("remote", "b")
    };
    let (ha, hb) = (a.start().await, b.start().await);
    let net = sieveplate_fabric::serve(hb.fabric.clone(), "127.0.0.1:0", link(&b))
        .await
        .unwrap();
    let addr = net.local_addr.to_string();
    let _dial = sieveplate_fabric::keep_linked(&ha.fabric, "b", &addr, link(&a));
    ha.create_cell(&spec(
        "one",
        "from",
        "t:numberer",
        &["b/two/to"],
        Isolation::Thread,
    ))
    .await
    .unwrap();
    hb.create_cell(&spec("two", "to", "t:ledger", &[], Isolation::Thread))
        .await
        .unwrap();
    let t0 = Instant::now();
    while ha.fabric.peers().is_empty() {
        assert!(t0.elapsed() < Duration::from_secs(10), "no link");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    ask(&ha, "one", "from", "go", 40).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    hb.fabric.crash_links();
    net.shutdown();
    hb.shutdown().await;
    drop(hb);

    let b = Node {
        delay: Duration::ZERO,
        ..b
    };
    let hb = b.start().await;
    let net = sieveplate_fabric::serve(hb.fabric.clone(), &addr, link(&b))
        .await
        .unwrap();
    assert_each_once(&hb, "two", "to", 40).await;
    // The receiver's answers clear the sender's outbox.
    wait_settled(&ha).await;
    ask(&ha, "one", "from", "go", 5).await.unwrap();
    assert_each_once(&hb, "two", "to", 45).await;
    wait_settled(&ha).await;
    net.shutdown();
    ha.shutdown().await;
    hb.shutdown().await;
    for n in [a, b] {
        let _ = std::fs::remove_dir_all(&n.root);
    }
}

/// A host of 1.0 or older gives no receipts and says nothing about them:
/// a send to it is done when the link has taken it, as it was then. It is
/// neither kept for ever nor sent twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_machine_gives_no_receipts() {
    use sieveplate_core::{Promises, VatInput};
    let a = Node {
        target: "b/two/to",
        ..Node::new("older", "a")
    };
    let b = Node::new("older", "b");
    // A bare fabric: links, but no outbox relay behind them.
    let old = sieveplate_fabric::Fabric::new("b", Promises::new());
    let (tx, mut rx) = tokio::sync::mpsc::channel(64);
    old.attach_local_vat("two", tx);
    let net = sieveplate_fabric::serve(old.clone(), "127.0.0.1:0", link(&b))
        .await
        .unwrap();
    let ha = a.start().await;
    ha.create_cell(&spec(
        "one",
        "from",
        "t:numberer",
        &["b/two/to"],
        Isolation::Thread,
    ))
    .await
    .unwrap();
    // Sent before the two have met, then right after, then later.
    ask(&ha, "one", "from", "go", 1).await.unwrap();
    let addr = net.local_addr.to_string();
    let _dial = sieveplate_fabric::keep_linked(&ha.fabric, "b", &addr, link(&a));
    while ha.fabric.peers().is_empty() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    ask(&ha, "one", "from", "go", 1).await.unwrap();
    wait_settled(&ha).await;
    ask(&ha, "one", "from", "go", 1).await.unwrap();
    wait_settled(&ha).await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let mut got = Vec::new();
    while let Ok(VatInput::Env(e)) = rx.try_recv() {
        got.push(num(&e.payload));
    }
    check_each_once(&got, 3);
    ha.shutdown().await;
    net.shutdown();
    for n in [a, b] {
        let _ = std::fs::remove_dir_all(&n.root);
    }
}

/// The wire is cut while messages and receipts are on it, over and over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flapping_link_loses_and_doubles_nothing() {
    let a = Node {
        target: "b/two/to",
        ..Node::new("flap", "a")
    };
    let b = Node {
        delay: Duration::from_millis(1),
        ..Node::new("flap", "b")
    };
    let (ha, hb) = (a.start().await, b.start().await);
    ha.create_cell(&spec(
        "one",
        "from",
        "t:numberer",
        &["b/two/to"],
        Isolation::Thread,
    ))
    .await
    .unwrap();
    hb.create_cell(&spec("two", "to", "t:ledger", &[], Isolation::Thread))
        .await
        .unwrap();
    let net = sieveplate_fabric::serve(hb.fabric.clone(), "127.0.0.1:0", link(&b))
        .await
        .unwrap();
    let addr = net.local_addr.to_string();
    let _dial = sieveplate_fabric::keep_linked(&ha.fabric, "b", &addr, link(&a));
    let mut sent = 0;
    for round in 0..40u64 {
        sent = num(&ask(&ha, "one", "from", "go", 10).await.unwrap());
        tokio::time::sleep(Duration::from_millis(3 + 7 * (round % 5))).await;
        // Cut the sockets of both sides; the dialer comes back by itself.
        if round % 4 == 3 {
            hb.fabric.crash_links();
        }
        if round % 8 == 7 {
            let _ = sieveplate_fabric::serve(hb.fabric.clone(), &addr, link(&b)).await;
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }
    assert_each_once(&hb, "two", "to", sent).await;
    wait_settled(&ha).await;
    ha.shutdown().await;
    hb.shutdown().await;
    for n in [a, b] {
        let _ = std::fs::remove_dir_all(&n.root);
    }
}

// ---------------------------------------------------------------------
// kill -9
// ---------------------------------------------------------------------

const CHILD_ROOT: &str = "SP_SAVED_SENDS_CHILD";
const CHILD_KIND: &str = "SP_SAVED_SENDS_RECEIVER";
const CHILD_SENDER: &str = "SP_SAVED_SENDS_SENDER";

/// The sender under test in the kill -9 runs. Each numbers its messages
/// (its state is how many it has sent).
fn sender(kind: &str) -> CellSpec {
    let (template, isolation) = match kind {
        "thread" => ("t:numberer", Isolation::Thread),
        "process" => ("builtin:sender", Isolation::Process),
        "wasm" => ("wasm:replay-kit.wasm", Isolation::Wasm),
        "replay" => ("wasm:replay-kit.wasm#deterministic", Isolation::Wasm),
        o => panic!("sender '{o}'"),
    };
    spec("one", "from", template, &["a/two/to"], isolation)
}

/// How many messages the sender has sent.
async fn sent_so_far(h: &Host, kind: &str) -> u64 {
    let verb = match kind {
        "thread" => "last",
        "process" => "sent",
        _ => "get",
    };
    num(&ask(h, "one", "from", verb, 0).await.unwrap())
}

/// Have the sender send its next five messages.
async fn send_five(h: &Host, kind: &str, sent: &mut u64) {
    if kind == "thread" {
        ask(h, "one", "from", "go", 5).await.unwrap();
        *sent += 5;
        return;
    }
    for _ in 0..5 {
        let mut p = b"a/two/to".to_vec();
        if kind == "process" {
            p.push(b'\n');
            p.extend((*sent + 1).to_le_bytes());
        }
        let to = Port::new(h.host.as_str(), "one", "from");
        h.fabric
            .call(to, "send", p, Duration::from_secs(30))
            .await
            .unwrap();
        *sent += 1;
    }
}

/// The receiver under test in the kill -9 runs.
fn receiver(kind: &str) -> (CellSpec, &'static str) {
    match kind {
        "thread" => (spec("two", "to", "t:ledger", &[], Isolation::Thread), "put"),
        "process" => (
            spec("two", "to", "builtin:counter", &[], Isolation::Process),
            "add",
        ),
        "wasm" => (
            spec("two", "to", "wasm:counter.wasm", &[], Isolation::Wasm),
            "add",
        ),
        "replay" => (
            spec(
                "two",
                "to",
                "wasm:replay-kit.wasm#deterministic",
                &[],
                Isolation::Wasm,
            ),
            "add",
        ),
        o => panic!("receiver '{o}'"),
    }
}

fn kill_node(root: &Path, kind: &str) -> Node {
    Node {
        kind: receiver(kind).1,
        delay: Duration::from_millis(3),
        ..Node::at(root.to_path_buf(), "a")
    }
}

/// Body of the child process: boot, then send for as long as it lives.
/// Not a test of its own (does nothing unless started by one).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn child_process() {
    let Ok(root) = std::env::var(CHILD_ROOT) else {
        return;
    };
    let kind = std::env::var(CHILD_KIND).unwrap();
    let from = std::env::var(CHILD_SENDER).unwrap();
    let (h, have) = kill_node(Path::new(&root), &kind).boot().await;
    for s in [receiver(&kind).0, sender(&from)] {
        if !have.contains(&format!("{}/{}", s.vat, s.name)) {
            h.create_cell(&s).await.unwrap();
        }
    }
    std::fs::write(Path::new(&root).join("ready"), b"").unwrap();
    // About as fast as the receiver, so that it always has a backlog.
    let pause = if kind == "thread" { 10 } else { 40 };
    let mut sent = sent_so_far(&h, &from).await;
    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(Path::new(&root).join("goes"))
        .unwrap();
    use std::io::Write;
    writeln!(log, "boot at {sent}").unwrap();
    loop {
        let t = Instant::now();
        send_five(&h, &from, &mut sent).await;
        writeln!(log, "{sent} {}", t.elapsed().as_millis()).unwrap();
        tokio::time::sleep(Duration::from_millis(pause)).await;
    }
}

struct Reap(Child);
impl Drop for Reap {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn kill_nine(from: &str, kind: &str) {
    let base = Node::new(&format!("kill-{from}-{kind}"), "a");
    std::fs::create_dir_all(base.root.join("modules")).unwrap();
    for m in ["counter.wasm", "replay-kit.wasm"] {
        std::fs::copy(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../examples/cells")
                .join(m),
            base.root.join("modules").join(m),
        )
        .unwrap();
    }
    for round in 0..5u64 {
        let child = Reap(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "child_process", "--nocapture"])
                .env(CHILD_ROOT, &base.root)
                .env(CHILD_KIND, kind)
                .env(CHILD_SENDER, from)
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let (ready, t0) = (base.root.join("ready"), Instant::now());
        while !ready.exists() {
            assert!(t0.elapsed().as_secs() < 60, "the child never got going");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(400 + 137 * round)).await;
        drop(child); // SIGKILL
        std::fs::remove_file(&ready).unwrap();
    }
    let node = Node {
        delay: Duration::ZERO,
        ..kill_node(&base.root, kind)
    };
    let h = node.start().await;
    let sent = sent_so_far(&h, from).await;
    let mut got = Vec::new();
    let mut sum = 0;
    if kind == "thread" {
        got = settle_numbers(&h, "two", "to", sent).await;
    } else {
        let want = sent * (sent + 1) / 2;
        let t0 = Instant::now();
        while sum < want && t0.elapsed() < Duration::from_secs(60) {
            tokio::time::sleep(Duration::from_millis(100)).await;
            sum = num(&ask(&h, "two", "to", "get", 0).await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(600)).await;
        sum = num(&ask(&h, "two", "to", "get", 0).await.unwrap());
    }
    // A message that was applied before the crash, but not ticked off, comes
    // again. If its cell is not back yet, that takes a few tries, which can
    // be further apart than the pause above.
    let t0 = Instant::now();
    while unsettled(&h) > 0 && t0.elapsed() < Duration::from_secs(20) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let left = unsettled(&h);
    let goes = std::fs::read_to_string(base.root.join("goes")).unwrap_or_default();
    let boots: Vec<&str> = goes.lines().filter(|l| l.starts_with("boot")).collect();
    let mut ms: Vec<u64> = goes
        .lines()
        .filter(|l| !l.starts_with("boot"))
        .filter_map(|l| l.split(' ').nth(1)?.parse().ok())
        .collect();
    ms.sort_unstable();
    eprintln!(
        "DBG {from}-{kind} sent {sent} got {} max {:?} boots {boots:?} last line {:?} goes {} median {:?} slowest {:?}",
        got.len(), got.iter().max(), goes.lines().last(), ms.len(), ms.get(ms.len() / 2), ms.last()
    );
    if (sent <= 20 && kind == "thread") || std::env::var("KEEP").is_ok() {
        eprintln!("GOES {}", goes.replace('\n', ";"));
        eprintln!("KEPT {}", base.root.display());
        std::mem::forget(base.root.clone());
    }
    // Before any assert: a wasm cell's pump would keep a failed test alive.
    h.shutdown().await;
    drop(h);
    // (With what the receiver has: more would mean that the sender's state
    // went back.)
    assert!(
        sent > 20,
        "the children barely ran: {sent} sent, received {} up to {:?}",
        got.len(),
        got.iter().max(),
    );
    if kind == "thread" {
        check_each_once(&got, sent);
    } else {
        assert_eq!(
            sum,
            sent * (sent + 1) / 2,
            "sum of 1..={sent}: less = lost, more = applied twice"
        );
    }
    assert_eq!(left, 0, "sends left unsettled");
    let _ = std::fs::remove_dir_all(&base.root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kill_nine_thread_receiver() {
    kill_nine("thread", "thread").await;
}

#[cfg(target_os = "linux")] // process cells and their sandbox need Linux
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kill_nine_process_receiver() {
    kill_nine("thread", "process").await;
}

#[cfg(feature = "wasm")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kill_nine_wasm_receiver() {
    kill_nine("thread", "wasm").await;
}

#[cfg(feature = "wasm")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kill_nine_replay_receiver() {
    kill_nine("thread", "replay").await;
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kill_nine_process_sender() {
    kill_nine("process", "thread").await;
}

#[cfg(feature = "wasm")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kill_nine_wasm_sender() {
    kill_nine("wasm", "thread").await;
}

#[cfg(feature = "wasm")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kill_nine_replay_sender() {
    kill_nine("replay", "thread").await;
}
