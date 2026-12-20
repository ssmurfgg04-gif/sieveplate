//! Replication end to end: the leader's snapshot ships to cold replicas
//! (hash-verified on arrival), acks are durable, quorum is evaluated, and
//! a replica can be promoted into a live cell from its stored bundle.

use std::time::Duration;

use sieveplate_core::Port;
use sieveplate_engine::replication::{promote_replica, replicate_cell};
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

fn counter_spec() -> CellSpec {
    CellSpec {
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
    }
}

/// Snapshot ships to two cold replicas; acks + quorum are durable; a
/// re-replicate bumps the generation; promotion materializes the replica
/// as a live cell with the migrated state.
#[tokio::test]
async fn replication_ships_acks_and_promotes() {
    let root_a = std::env::temp_dir().join(format!("sp-repl-a-{}", std::process::id()));
    let root_b = std::env::temp_dir().join(format!("sp-repl-b-{}", std::process::id()));
    let root_c = std::env::temp_dir().join(format!("sp-repl-c-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root_a);
    let _ = std::fs::remove_dir_all(&root_c);
    let _ = std::fs::remove_dir_all(&root_b);

    let leader = mk_host("node-a", &root_a);
    let replica_b = mk_host("node-b", &root_b);
    let replica_c = mk_host("node-c", &root_c);
    leader.create_cell(&counter_spec()).await.unwrap();
    leader
        .fabric
        .call(
            Port::new("node-a", "core", "acct"),
            "add",
            13u64.to_le_bytes().to_vec(),
            Duration::from_secs(5),
        )
        .await
        .unwrap();

    // Ship to b and c; quorum 3 = leader + both replicas.
    let manifest = replicate_cell(&leader, "core", "acct", &[&replica_b, &replica_c], 3)
        .await
        .unwrap();
    assert_eq!(manifest.generation, 1);
    assert_eq!(manifest.replicas.len(), 2, "both replicas must be acked");
    assert!(
        leader.replication.lock().unwrap().quorum("acct").unwrap(),
        "quorum must be met with both acks"
    );

    // The replicas hold a cold bundle, NOT a live cell.
    assert!(
        replica_b
            .fabric
            .call(
                Port::new("node-b", "core", "acct"),
                "get",
                vec![],
                Duration::from_secs(2),
            )
            .await
            .is_err(),
        "a cold replica must not serve traffic"
    );

    // Acks survive a ledger reopen (durable).
    let ledger =
        sieveplate_engine::ReplicationLedger::open(root_a.join("replication.json")).unwrap();
    let m = ledger.get("acct").unwrap();
    assert_eq!(m.replicas.len(), 2);

    // Re-replicate: generation increments.
    let m2 = replicate_cell(&leader, "core", "acct", &[&replica_b], 2)
        .await
        .unwrap();
    assert_eq!(m2.generation, 2);

    // Promote the cold replica on node-b: live cell with the shipped state.
    promote_replica(&replica_b, "acct").await.unwrap();
    let bytes = replica_b
        .fabric
        .call(
            Port::new("node-b", "core", "acct"),
            "get",
            vec![],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(
        u64::from_le_bytes(bytes[..8].try_into().unwrap()),
        13,
        "the promoted replica must carry the leader's state"
    );

    leader.shutdown().await;
    replica_b.shutdown().await;
    replica_c.shutdown().await;
    let _ = std::fs::remove_dir_all(&root_a);
    let _ = std::fs::remove_dir_all(&root_b);
    let _ = std::fs::remove_dir_all(&root_c);
}
