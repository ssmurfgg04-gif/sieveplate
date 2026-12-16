//! Durable two-phase-commit transactions: the coordinator (Host::transact)
//! drives the vat-level participant protocol over the fabric, records the
//! decision in the fsynced ledger, and boot recovery aborts anything left
//! in-doubt.

use std::time::Duration;

use sieveplate_core::{Port, TransactionCoordinator, TransactionParticipant, TransactionPhase};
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

async fn add(host: &Host, cell: &str, delta: u64) {
    host.fabric
        .call(
            Port::new("node-a", "core", cell),
            "add",
            delta.to_le_bytes().to_vec(),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
}

async fn count(host: &Host, cell: &str) -> u64 {
    let bytes = host
        .fabric
        .call(
            Port::new("node-a", "core", cell),
            "get",
            vec![],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    u64::from_le_bytes(bytes[..8].try_into().unwrap())
}

fn participant(cell: &str, rollback_hash: String) -> TransactionParticipant {
    TransactionParticipant {
        port: format!("node-a/core/{cell}"),
        rollback_hash,
    }
}

/// Every participant acks prepare, the coordinator commits: work values
/// survive, the ledger records Committed, and a retried transact with the
/// same idempotency key resolves to the same transaction.
#[tokio::test]
async fn transact_commits_across_participants() {
    let root = std::env::temp_dir().join(format!("sp-tx-commit-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let host = mk_host("node-a", &root);
    host.create_cell(&spec("buyer")).await.unwrap();
    host.create_cell(&spec("seller")).await.unwrap();

    // Baseline snapshots (the undo points) BEFORE the work turns.
    let buyer_base = host.snapshot_cell("core", "buyer").await.unwrap();
    let seller_base = host.snapshot_cell("core", "seller").await.unwrap();

    // Work phase: ordinary committed turns.
    add(&host, "buyer", 3).await;
    add(&host, "seller", 4).await;

    let tx = host
        .transact(
            "swap-1",
            vec![
                participant("buyer", buyer_base.clone()),
                participant("seller", seller_base.clone()),
            ],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(tx.phase, TransactionPhase::Committed);
    assert_eq!(count(&host, "buyer").await, 3);
    assert_eq!(count(&host, "seller").await, 4);
    assert_eq!(
        host.transaction(&tx.id).unwrap().phase,
        TransactionPhase::Committed,
        "the ledger must record the commit durably"
    );

    // Idempotent retry resolves to the same transaction, no second commit.
    let retry = host
        .transact(
            "swap-1",
            vec![participant("buyer", buyer_base.clone())],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(retry.id, tx.id);
    assert_eq!(count(&host, "buyer").await, 3);

    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A participant refusing prepare aborts the transaction: the ledger
/// records Aborted and every prepared participant is restored to its held
/// rollback point — durably (a `tx.abort` event per undone cell).
#[tokio::test]
async fn transact_aborts_and_restores_participants() {
    let root = std::env::temp_dir().join(format!("sp-tx-abort-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let host = mk_host("node-a", &root);
    host.create_cell(&spec("buyer")).await.unwrap();
    host.create_cell(&spec("seller")).await.unwrap();

    let buyer_base = host.snapshot_cell("core", "buyer").await.unwrap();
    let seller_base = host.snapshot_cell("core", "seller").await.unwrap();

    add(&host, "buyer", 3).await;
    add(&host, "seller", 4).await;

    // The ghost cell does not exist: its prepare faults, the coordinator
    // aborts, and the two real participants are undone to baseline.
    let ghost_hash = "0".repeat(64);
    let err = host
        .transact(
            "swap-2",
            vec![
                participant("buyer", buyer_base.clone()),
                participant("seller", seller_base.clone()),
                participant("ghost", ghost_hash.clone()),
            ],
            Duration::from_secs(5),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("aborted"), "got: {err}");

    assert_eq!(
        count(&host, "buyer").await,
        0,
        "buyer must be restored to its baseline snapshot"
    );
    assert_eq!(
        count(&host, "seller").await,
        0,
        "seller must be restored to its baseline snapshot"
    );

    // The undo is durable: a tx.abort event per restored cell, and the
    // ledger (reopened from disk) holds the aborted transaction.
    let recs = host.log.records().unwrap();
    for cell in ["buyer", "seller"] {
        assert!(
            recs.iter()
                .any(|r| r.kind == "tx.abort"
                    && r.attrs.iter().any(|(k, v)| k == "cell" && v == cell)),
            "missing tx.abort audit record for {cell}"
        );
    }
    let mut ledger = TransactionCoordinator::open(root.join("transactions.json")).unwrap();
    assert!(
        ledger.recover().is_empty(),
        "no transaction may stay in-doubt"
    );

    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Coordinator crash recovery: a transaction left Prepared (the crash
/// happened after prepare, before the commit decision) resolves to
/// ABORTED on the next boot, and participants are told to undo.
#[tokio::test]
async fn coordinator_recovery_aborts_in_doubt_transactions() {
    let root = std::env::temp_dir().join(format!("sp-tx-recover-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let tx_id = {
        let host = mk_host("node-a", &root);
        host.create_cell(&spec("buyer")).await.unwrap();
        let buyer_base = host.snapshot_cell("core", "buyer").await.unwrap();
        add(&host, "buyer", 3).await;
        // Simulate the crash: prepared but no commit decision recorded.
        let tx = {
            let mut coord = host.transactions.lock().unwrap_or_else(|p| p.into_inner());
            coord
                .begin("in-flight-1", vec![participant("buyer", buyer_base)])
                .unwrap()
        };
        {
            let mut coord = host.transactions.lock().unwrap_or_else(|p| p.into_inner());
            coord.prepare(&tx.id).unwrap();
        }
        let id = tx.id.clone();
        host.shutdown().await;
        id
    };

    // Restart: boot recovery must abort the in-doubt transaction.
    let host = mk_host("node-a", &root);
    let mut phase = None;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        phase = host.transaction(&tx_id).map(|t| t.phase);
        if phase == Some(TransactionPhase::Aborted) {
            break;
        }
    }
    assert_eq!(
        phase,
        Some(TransactionPhase::Aborted),
        "boot recovery must abort in-doubt transactions"
    );

    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}
