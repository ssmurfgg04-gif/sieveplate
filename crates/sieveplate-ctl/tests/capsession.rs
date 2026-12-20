//! Capability-RPC session checklist over the REAL secure TCP fabric
//! (docs/capability-sessions.md). Each test names the checklist item.

use std::sync::Arc;
use std::time::{Duration, Instant};

use sieveplate_core::{
    Cell, CellError, CellFactory, Envelope, Port, Promises, TransactionParticipant, TurnCtx,
};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use sieveplate_fabric::Fabric;

fn mk_host(name: &str, root: &std::path::Path) -> Host {
    Host::start(
        HostConfig {
            host: name.into(),
            vats: vec!["core".into()],
            mailbox_capacity: 1024,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        root,
    )
    .unwrap()
}

fn link(identity: &str, tag: &str) -> sieveplate_fabric::LinkConfig {
    let dir = std::env::temp_dir().join(format!(
        "sp-capsess-link-{tag}-{identity}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let id = sieveplate_fabric::HostIdentity::load_or_create(&dir, identity).unwrap();
    let peers =
        Arc::new(sieveplate_fabric::KnownPeers::open(dir.join("known_peers.json")).unwrap());
    sieveplate_fabric::LinkConfig::new(id, peers)
}

fn root(tag: &str) -> std::path::PathBuf {
    let r = std::env::temp_dir().join(format!("sp-capsess-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&r);
    r
}

fn counter(name: &str) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: "builtin:counter".into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

async fn get(f: &Fabric, port: Port) -> u64 {
    let b = f
        .call(port, "get", vec![], Duration::from_secs(5))
        .await
        .unwrap();
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

/// Serve `host` and connect `client` (fabric) to it as `alias`.
async fn wire(
    server: &Fabric,
    server_id: &str,
    client: &Fabric,
    client_id: &str,
    tag: &str,
) -> sieveplate_fabric::Network {
    let net = sieveplate_fabric::serve(server.clone(), "127.0.0.1:0", link(server_id, tag))
        .await
        .unwrap();
    sieveplate_fabric::connect_peer(
        client,
        server.host(),
        &net.local_addr.to_string(),
        &link(client_id, tag),
    )
    .await
    .unwrap();
    // Let both hellos land.
    tokio::time::sleep(Duration::from_millis(200)).await;
    net
}

#[tokio::test]
async fn capsession_pipelined_promise_across_hosts() {
    let a = mk_host("node-a", &root("pipe-a"));
    let b = mk_host("node-b", &root("pipe-b"));
    a.create_cell(&counter("sink")).await.unwrap();
    b.create_cell(&counter("src")).await.unwrap();
    let _net = wire(&b.fabric, "node-b", &a.fabric, "node-a", "pipe").await;
    a.fabric
        .call(
            Port::new("node-b", "core", "src"),
            "add",
            7u64.to_le_bytes().to_vec(),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    // get on B; its reply is piped into add on A — registered before the
    // first message leaves (pipelining), resolved across the link.
    let next = a
        .fabric
        .call_pipelined(
            Port::new("node-b", "core", "src"),
            "get",
            vec![],
            Port::new("node-a", "core", "sink"),
            "add",
        )
        .await
        .unwrap();
    let rx = a.fabric.promises().waiter(next);
    tokio::time::timeout(Duration::from_secs(5), rx)
        .await
        .expect("pipelined chain must resolve")
        .unwrap()
        .unwrap();
    assert_eq!(get(&a.fabric, Port::new("node-a", "core", "sink")).await, 7);
}

/// A cell whose handler never finishes in time.
struct Slow;
#[async_trait::async_trait]
impl Cell for Slow {
    async fn handle(&mut self, _e: &Envelope, _c: &mut TurnCtx<'_>) -> Result<(), CellError> {
        tokio::time::sleep(Duration::from_secs(30)).await;
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(vec![])
    }
    fn restore(&mut self, _d: &[u8]) -> Result<(), CellError> {
        Ok(())
    }
}
struct SlowFactory;
impl CellFactory for SlowFactory {
    fn build(&self) -> Result<sieveplate_core::BoxedCell, CellError> {
        Ok(Box::new(Slow))
    }
    fn descriptor(&self) -> String {
        "test:slow".into()
    }
}

#[tokio::test]
async fn capsession_session_loss_fails_waiting_calls_promptly() {
    let a = mk_host("node-a", &root("loss-a"));
    let b = mk_host("node-b", &root("loss-b"));
    b.registry.register("test:slow", Arc::new(SlowFactory));
    let mut spec = counter("slow");
    spec.template = "test:slow".into();
    b.create_cell(&spec).await.unwrap();
    let net = wire(&b.fabric, "node-b", &a.fabric, "node-a", "loss").await;
    let fa = a.fabric.clone();
    let call = tokio::spawn(async move {
        let t = Instant::now();
        let r = fa
            .call(
                Port::new("node-b", "core", "slow"),
                "x",
                vec![],
                Duration::from_secs(60),
            )
            .await;
        (r, t.elapsed())
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    net.shutdown();
    b.fabric.crash_links();
    let (r, took) = tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .expect("waiting call must not hang on a lost session")
        .unwrap();
    let err = r.expect_err("call across a lost session must fail");
    assert!(
        err.to_string().contains("disconnected"),
        "typed loss error, got {err}"
    );
    assert!(took < Duration::from_secs(10), "failed after {took:?}");
}

#[tokio::test]
async fn capsession_forged_reply_for_unknown_promise_rejected() {
    // SA-11 across hosts: a peer cannot resolve a promise that was never
    // sent toward it (exactly-once resolution per session).
    let a = mk_host("node-a", &root("forge-a"));
    let m = Fabric::new("node-m", Promises::new());
    let _net = wire(&a.fabric, "node-a", &m, "node-m", "forge").await;
    let pid = a.fabric.promises().mint();
    let rx = a.fabric.promises().waiter(pid);
    let mut forged = Envelope::new(
        Port::new("node-a", "", ""),
        Envelope::KIND_REPLY,
        b"evil".to_vec(),
    );
    forged.id = pid;
    use sieveplate_core::Route;
    m.deliver(forged).await.unwrap();
    let r = tokio::time::timeout(Duration::from_millis(700), rx).await;
    assert!(r.is_err(), "forged reply must not resolve the promise");
}

#[tokio::test]
async fn capsession_spoofed_sender_host_rejected() {
    // SA-09: a peer may not claim another host as sender.
    let a = mk_host("node-a", &root("spoof-a"));
    a.create_cell(&counter("ctr")).await.unwrap();
    let m = Fabric::new("node-m", Promises::new());
    let _net = wire(&a.fabric, "node-a", &m, "node-m", "spoof").await;
    let mut env = Envelope::new(
        Port::new("node-a", "core", "ctr"),
        "add",
        5u64.to_le_bytes().to_vec(),
    );
    env.from = Some(Port::new("node-b", "core", "x"));
    use sieveplate_core::Route;
    m.deliver(env).await.unwrap();
    // A legit send from node-m itself is admitted.
    let mut ok = Envelope::new(
        Port::new("node-a", "core", "ctr"),
        "add",
        1u64.to_le_bytes().to_vec(),
    );
    ok.from = Some(Port::new("node-m", "core", "x"));
    m.deliver(ok).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(get(&a.fabric, Port::new("node-a", "core", "ctr")).await, 1);
}

#[tokio::test]
async fn capsession_hello_name_bound_to_identity() {
    // SA-07: identity "mallory" announcing fabric name "node-b" is cut.
    let a = mk_host("node-a", &root("hello-a"));
    let m = Fabric::new("node-b", Promises::new());
    let _net = wire(&a.fabric, "node-a", &m, "mallory", "hello").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !a.fabric.peers().iter().any(|p| p == "node-b"),
        "spoofed fabric name must not be attached: {:?}",
        a.fabric.peers()
    );
    // With an explicit alias binding the same name is accepted.
    let a2 = mk_host("node-a2", &root("hello-a2"));
    let m2 = Fabric::new("node-b2", Promises::new());
    let net = sieveplate_fabric::serve(
        a2.fabric.clone(),
        "127.0.0.1:0",
        link("node-a2", "hello2").with_fabric_alias("mallory2", "node-b2"),
    )
    .await
    .unwrap();
    sieveplate_fabric::connect_peer(
        &m2,
        "node-a2",
        &net.local_addr.to_string(),
        &link("mallory2", "hello2"),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        a2.fabric.peers().iter().any(|p| p == "node-b2"),
        "{:?}",
        a2.fabric.peers()
    );
}

#[tokio::test]
async fn capsession_tx_inquire_answered_only_to_participants() {
    // SA-09: the coordinator answers __tx_inquire only to participant hosts.
    let a = mk_host("node-a", &root("inq-a"));
    let txid = {
        let mut c = a.transactions.lock().unwrap();
        let tx = c
            .begin(
                "k",
                vec![TransactionParticipant {
                    port: "node-b/core/x".into(),
                    rollback_hash: "0".repeat(64),
                }],
            )
            .unwrap();
        c.prepare(&tx.id).unwrap();
        c.abort(&tx.id).unwrap();
        tx.id
    };
    let m = Fabric::new("node-m", Promises::new());
    let b = Fabric::new("node-b", Promises::new());
    let _n1 = wire(&a.fabric, "node-a", &m, "node-m", "inq").await;
    let _n2 = wire(&a.fabric, "node-a", &b, "node-b", "inq").await;
    let ask = |f: Fabric| {
        let txid = txid.clone();
        async move {
            f.call(
                Port::new("node-a", "core", "__coord"),
                Envelope::KIND_TX_INQUIRE,
                txid.into_bytes(),
                Duration::from_secs(3),
            )
            .await
        }
    };
    let denied = ask(m.clone()).await;
    assert!(
        denied
            .as_ref()
            .is_err_and(|e| e.to_string().contains("denied")),
        "non-participant must be denied: {denied:?}"
    );
    let ok = ask(b.clone()).await.unwrap();
    assert_eq!(ok, b"aborted");
}

#[tokio::test]
async fn capsession_replica_put_only_from_configured_sources() {
    let b = mk_host("node-b", &root("rep-b"));
    let m = Fabric::new("node-m", Promises::new());
    let _net = wire(&b.fabric, "node-b", &m, "node-m", "rep").await;
    let put = |leader: &str| {
        let mut p = format!("{leader}\nacct\n{}\n", "0".repeat(64)).into_bytes();
        p.extend_from_slice(b"bundle");
        p
    };
    let r = m
        .call(
            Port::new("node-b", "core", "__replica"),
            Envelope::KIND_REPLICA_PUT,
            put("node-m"),
            Duration::from_secs(3),
        )
        .await;
    assert!(r.is_err_and(|e| e.to_string().contains("replication source")));
    // Configured, but claiming another leader: still denied.
    b.allow_replication_from(&["node-m"]);
    let r = m
        .call(
            Port::new("node-b", "core", "__replica"),
            Envelope::KIND_REPLICA_PUT,
            put("node-a"),
            Duration::from_secs(3),
        )
        .await;
    assert!(r.is_err_and(|e| e.to_string().contains("leader")));
}
