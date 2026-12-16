//! Cross-host replication shipping over the real (secure, TCP) fabric:
//! the leader never records an ack it did not receive, a partitioned
//! replica is reported and catches up when the partition heals, and a
//! promoted replica carries the leader's state.

use std::time::Duration;

use sieveplate_core::Port;
use sieveplate_engine::replication::{promote_replica, replicate_cell_remote};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};

fn mk_host(host: &str, root: &std::path::Path) -> Host {
    Host::start(
        HostConfig {
            host: host.into(),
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

fn mk_link(tag: &str) -> sieveplate_fabric::LinkConfig {
    let dir = std::env::temp_dir().join(format!("sp-replr-link-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let identity = sieveplate_fabric::HostIdentity::load_or_create(&dir, tag).unwrap();
    let peers = std::sync::Arc::new(
        sieveplate_fabric::KnownPeers::open(dir.join("known_peers.json")).unwrap(),
    );
    sieveplate_fabric::LinkConfig::new(identity, peers)
}

fn root(tag: &str) -> std::path::PathBuf {
    let r = std::env::temp_dir().join(format!("sp-replr-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&r);
    r
}

#[tokio::test]
async fn remote_replication_acks_partition_heal_and_promote() {
    let leader = mk_host("node-a", &root("a"));
    let b = mk_host("node-b", &root("b"));
    let c = mk_host("node-c", &root("c"));
    // SA-09: replicas accept bundles only from configured sources.
    b.allow_replication_from(&["node-a"]);
    c.allow_replication_from(&["node-a"]);
    leader
        .create_cell(&CellSpec {
            name: "acct".into(),
            vat: "core".into(),
            template: "builtin:counter".into(),
            caps: vec![],
            sleep_after_ms: None,
            persist_on_turn: true,
            max_restarts: 3,
            isolation: Isolation::Thread,
            sandbox: Default::default(),
            audit: Default::default(),
        })
        .await
        .unwrap();
    leader
        .fabric
        .call(
            Port::new("node-a", "core", "acct"),
            "add",
            21u64.to_le_bytes().to_vec(),
            Duration::from_secs(5),
        )
        .await
        .unwrap();

    let net_b = sieveplate_fabric::serve(b.fabric.clone(), "127.0.0.1:0", mk_link("node-b"))
        .await
        .unwrap();
    let link_a = mk_link("node-a");
    sieveplate_fabric::connect_peer(
        &leader.fabric,
        "node-b",
        &net_b.local_addr.to_string(),
        &link_a,
    )
    .await
    .unwrap();

    // node-c is partitioned (no link yet): b acks, c is reported failed,
    // and the ledger holds ONLY b's ack. Quorum 3 (leader+b+c) is unmet.
    let r = replicate_cell_remote(
        &leader,
        "core",
        "acct",
        &["node-b", "node-c"],
        3,
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert_eq!(r.acked, vec!["node-b".to_string()]);
    assert_eq!(r.failed.len(), 1);
    assert_eq!(r.failed[0].0, "node-c");
    assert!(!r.quorum_met, "quorum must not be claimed without c's ack");
    assert_eq!(r.manifest.replicas.len(), 1);

    // Partition heals; retry catches c up (b's re-ship is idempotent).
    let net_c = sieveplate_fabric::serve(c.fabric.clone(), "127.0.0.1:0", mk_link("node-c"))
        .await
        .unwrap();
    sieveplate_fabric::connect_peer(
        &leader.fabric,
        "node-c",
        &net_c.local_addr.to_string(),
        &link_a,
    )
    .await
    .unwrap();
    let r2 = replicate_cell_remote(
        &leader,
        "core",
        "acct",
        &["node-b", "node-c"],
        3,
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert!(r2.failed.is_empty(), "{:?}", r2.failed);
    assert!(r2.quorum_met);

    // The receipt is durable on the replica and promotion yields the state.
    promote_replica(&c, "acct").await.unwrap();
    let bytes = c
        .fabric
        .call(
            Port::new("node-c", "core", "acct"),
            "get",
            vec![],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(u64::from_le_bytes(bytes[..8].try_into().unwrap()), 21);

    net_b.shutdown();
    net_c.shutdown();
    leader.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}
