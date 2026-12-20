//! A participant that crashed while prepared, whose coordinator lives on
//! ANOTHER host, resolves the transaction by asking that host.

use std::time::Duration;

use sieveplate_core::{Envelope, Port, TransactionParticipant};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};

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

fn link(tag: &str, dir_tag: &str) -> sieveplate_fabric::LinkConfig {
    let dir = std::env::temp_dir().join(format!(
        "sp-txi-link-{dir_tag}-{tag}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let identity = sieveplate_fabric::HostIdentity::load_or_create(&dir, tag).unwrap();
    let peers = std::sync::Arc::new(
        sieveplate_fabric::KnownPeers::open(dir.join("known_peers.json")).unwrap(),
    );
    sieveplate_fabric::LinkConfig::new(identity, peers)
}

fn root(tag: &str) -> std::path::PathBuf {
    let r = std::env::temp_dir().join(format!("sp-txi-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&r);
    r
}

async fn count(host: &Host) -> u64 {
    let b = host
        .fabric
        .call(
            Port::new("node-a", "core", "buyer"),
            "get",
            vec![],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

#[derive(Clone, Copy)]
enum Decision {
    Commit,
    Abort,
}

/// Returns (A root, B host kept alive, B net handle).
async fn crash_participant_after_prepare(tag: &str, d: Decision) -> (std::path::PathBuf, Host) {
    let ra = root(&format!("{tag}-a"));
    let rb = root(&format!("{tag}-b"));
    let b = mk_host("node-b", &rb);
    {
        let a = mk_host("node-a", &ra);
        a.create_cell(&CellSpec {
            name: "buyer".into(),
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
        let base = a.snapshot_cell("core", "buyer").await.unwrap();
        a.fabric
            .call(
                Port::new("node-a", "core", "buyer"),
                "add",
                3u64.to_le_bytes().to_vec(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        let net_a = sieveplate_fabric::serve(a.fabric.clone(), "127.0.0.1:0", link("node-a", tag))
            .await
            .unwrap();
        sieveplate_fabric::connect_peer(
            &b.fabric,
            "node-a",
            &net_a.local_addr.to_string(),
            &link("node-b", tag),
        )
        .await
        .unwrap();
        // B coordinates: ledger + prepare message over the wire.
        let txid = {
            let mut c = b.transactions.lock().unwrap_or_else(|p| p.into_inner());
            let tx = c
                .begin(
                    "k",
                    vec![TransactionParticipant {
                        port: "node-a/core/buyer".into(),
                        rollback_hash: base.clone(),
                    }],
                )
                .unwrap();
            c.prepare(&tx.id).unwrap();
            tx.id
        };
        b.fabric
            .call(
                Port::new("node-a", "core", "buyer"),
                Envelope::KIND_TX_PREPARE,
                format!("{txid}\n{base}").into_bytes(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        {
            let mut c = b.transactions.lock().unwrap_or_else(|p| p.into_inner());
            match d {
                Decision::Commit => {
                    c.commit(&txid, 1).unwrap();
                }
                Decision::Abort => {
                    c.abort(&txid).unwrap();
                }
            }
        }
        // A dies before it hears the decision.
        net_a.shutdown();
        a.shutdown().await;
    }
    (ra, b)
}

async fn wait_for(host: &Host, want: u64) {
    for _ in 0..60 {
        if host
            .cell_table()
            .map(|t| t.prepared.is_empty())
            .unwrap_or(false)
            && count(host).await == want
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("never reached count {want} with an empty prepared journal");
}

#[tokio::test]
async fn remote_commit_decision_is_learned_by_inquiry() {
    let (ra, b) = crash_participant_after_prepare("c", Decision::Commit).await;
    let net_b = sieveplate_fabric::serve(b.fabric.clone(), "127.0.0.1:0", link("node-b", "c2"))
        .await
        .unwrap();
    let a = mk_host("node-a", &ra);
    sieveplate_fabric::connect_peer(
        &a.fabric,
        "node-b",
        &net_b.local_addr.to_string(),
        &link("node-a", "c2"),
    )
    .await
    .unwrap();
    let rep = a.recover_cells().await.unwrap();
    assert!(rep.is_clean(), "{rep:?}");
    assert_eq!(rep.tx_resolved_by_inquiry.len(), 1, "{rep:?}");
    wait_for(&a, 3).await;
    net_b.shutdown();
}

#[tokio::test]
async fn remote_abort_decision_undoes_the_work() {
    let (ra, b) = crash_participant_after_prepare("a", Decision::Abort).await;
    let net_b = sieveplate_fabric::serve(b.fabric.clone(), "127.0.0.1:0", link("node-b", "a2"))
        .await
        .unwrap();
    let a = mk_host("node-a", &ra);
    sieveplate_fabric::connect_peer(
        &a.fabric,
        "node-b",
        &net_b.local_addr.to_string(),
        &link("node-a", "a2"),
    )
    .await
    .unwrap();
    let rep = a.recover_cells().await.unwrap();
    assert_eq!(rep.tx_resolved_by_inquiry.len(), 1, "{rep:?}");
    wait_for(&a, 0).await;
    net_b.shutdown();
}

#[tokio::test]
async fn unreachable_coordinator_leaves_it_armed_then_resolves_when_it_returns() {
    let (ra, b) = crash_participant_after_prepare("u", Decision::Commit).await;
    // Coordinator not reachable yet.
    let a = mk_host("node-a", &ra);
    let rep = a.recover_cells().await.unwrap();
    assert_eq!(rep.tx_in_doubt.len(), 1, "{rep:?}");
    assert!(!a.cell_table().unwrap().prepared.is_empty(), "stays armed");
    // Coordinator comes back; the background retry resolves it.
    let net_b = sieveplate_fabric::serve(b.fabric.clone(), "127.0.0.1:0", link("node-b", "u2"))
        .await
        .unwrap();
    sieveplate_fabric::connect_peer(
        &a.fabric,
        "node-b",
        &net_b.local_addr.to_string(),
        &link("node-a", "u2"),
    )
    .await
    .unwrap();
    wait_for(&a, 3).await;
    net_b.shutdown();
}
