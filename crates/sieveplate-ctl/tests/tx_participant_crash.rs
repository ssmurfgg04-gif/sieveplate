//! Durable 2PC participant journal: a participant that acked prepare and
//! then died still honours the coordinator's decision after restart.

use std::time::Duration;

use sieveplate_core::{Envelope, Port, TransactionParticipant};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};

fn spec(name: &str) -> CellSpec {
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

fn mk_host(root: &std::path::Path) -> Host {
    Host::start(
        HostConfig {
            host: "node-a".into(),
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

fn port(cell: &str) -> Port {
    Port::new("node-a", "core", cell)
}

async fn add(host: &Host, cell: &str, delta: u64) {
    host.fabric
        .call(
            port(cell),
            "add",
            delta.to_le_bytes().to_vec(),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
}

async fn count(host: &Host, cell: &str) -> u64 {
    let b = host
        .fabric
        .call(port(cell), "get", vec![], Duration::from_secs(5))
        .await
        .unwrap();
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

/// Do the work, take the rollback point, run prepare through the ledger and
/// the participant. Returns the tx id.
async fn prepared_tx(host: &Host, base: String) -> String {
    let tx = {
        let mut c = host.transactions.lock().unwrap_or_else(|p| p.into_inner());
        let tx = c
            .begin(
                "k1",
                vec![TransactionParticipant {
                    port: "node-a/core/buyer".into(),
                    rollback_hash: base.clone(),
                }],
            )
            .unwrap();
        c.prepare(&tx.id).unwrap();
        tx
    };
    host.fabric
        .call(
            port("buyer"),
            Envelope::KIND_TX_PREPARE,
            format!("{}\n{}", tx.id, base).into_bytes(),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    tx.id
}

#[tokio::test]
async fn prepared_participant_is_undone_after_crash_when_coordinator_never_committed() {
    let root = std::env::temp_dir().join(format!("sp-txp-abort-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    {
        let host = mk_host(&root);
        host.create_cell(&spec("buyer")).await.unwrap();
        let base = host.snapshot_cell("core", "buyer").await.unwrap();
        add(&host, "buyer", 3).await;
        let _tx = prepared_tx(&host, base).await;
        // Crash here: prepared, no decision, participant memory gone.
        host.shutdown().await;
    }
    let host = mk_host(&root);
    let rep = host.recover_cells().await.unwrap();
    assert!(rep.is_clean(), "{rep:?}");
    assert_eq!(rep.tx_aborted.len(), 1, "{rep:?}");
    assert_eq!(
        count(&host, "buyer").await,
        0,
        "in-doubt work must be undone to the rollback point"
    );
    // Journal retired: a further restart has nothing in doubt.
    assert!(host.cell_table().unwrap().prepared.is_empty());
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn prepared_participant_keeps_work_when_coordinator_committed() {
    let root = std::env::temp_dir().join(format!("sp-txp-commit-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    {
        let host = mk_host(&root);
        host.create_cell(&spec("buyer")).await.unwrap();
        let base = host.snapshot_cell("core", "buyer").await.unwrap();
        add(&host, "buyer", 3).await;
        let tx = prepared_tx(&host, base).await;
        // Coordinator decided COMMIT, then everything crashed before the
        // participant heard about it.
        host.transactions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .commit(&tx, 1)
            .unwrap();
        host.shutdown().await;
    }
    let host = mk_host(&root);
    let rep = host.recover_cells().await.unwrap();
    assert!(rep.is_clean(), "{rep:?}");
    assert_eq!(rep.tx_committed.len(), 1, "{rep:?}");
    assert_eq!(count(&host, "buyer").await, 3);
    assert!(host.cell_table().unwrap().prepared.is_empty());
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}
