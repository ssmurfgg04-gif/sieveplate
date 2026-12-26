//! A write that failed, or a message that could not be delivered, is
//! reported to whoever is waiting (audit of 26 December 2026): on a whole
//! host, across a restart and across a link. The single steps are tested
//! next to their code (`vat_tests.rs`, `transaction.rs`, `promise.rs`,
//! `router.rs`).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sieveplate_core::{Envelope, Port, TransactionParticipant, TransactionPhase};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use sieveplate_store::failpoint;

/// Longer than anything here takes; a caller that is told nothing waits it
/// out, and the tests check that none does.
const LIMIT: Duration = Duration::from_secs(20);

fn root(tag: &str) -> PathBuf {
    let r = std::env::temp_dir().join(format!("sp-lost-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&r);
    r
}

fn host(name: &str, root: &Path) -> Host {
    let cfg = HostConfig {
        host: name.into(),
        vats: vec!["core".into()],
        mailbox_capacity: 1024,
        worker_exe: None,
        drain_on_shutdown: true,
        max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
    };
    Host::start(cfg, root).unwrap()
}

/// Stop a host for good, so that its folder can be opened again.
async fn stop(h: Host) {
    h.shutdown().await;
}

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

async fn counter(host: &Host, name: &str) {
    host.create_cell(&spec(name)).await.unwrap();
}

/// Call a cell of `on` from `from`.
async fn call(
    from: &Host,
    on: &str,
    cell: &str,
    kind: &str,
    payload: Vec<u8>,
) -> Result<Vec<u8>, String> {
    from.fabric
        .call(Port::new(on, "core", cell), kind, payload, LIMIT)
        .await
        .map_err(|e| e.to_string())
}

async fn add(host: &Host, cell: &str, n: u64) {
    call(host, "a", cell, "add", n.to_le_bytes().to_vec())
        .await
        .unwrap();
}

async fn count(host: &Host, cell: &str) -> u64 {
    let b = call(host, "a", cell, "get", vec![]).await.unwrap();
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

/// `buyer` with 3 added to it inside a prepared transaction.
async fn prepared(host: &Host) -> String {
    counter(host, "buyer").await;
    let base = host.snapshot_cell("core", "buyer").await.unwrap();
    add(host, "buyer", 3).await;
    let tx = {
        let mut c = host.transactions.lock().unwrap();
        let tx = c
            .begin(
                "k",
                vec![TransactionParticipant {
                    port: "a/core/buyer".into(),
                    rollback_hash: base.clone(),
                }],
            )
            .unwrap();
        c.prepare(&tx.id).unwrap().id
    };
    let prepare = format!("{tx}\n{base}").into_bytes();
    call(host, "a", "buyer", Envelope::KIND_TX_PREPARE, prepare)
        .await
        .unwrap();
    tx
}

/// The participant answers "ok" to a commit although it could not note
/// that it is through with it: the coordinator's ledger makes that good.
#[tokio::test]
async fn a_commit_note_lost_by_the_participant_is_settled_by_the_ledger() {
    let dir = root("commit-note");
    let h = host("a", &dir);
    let tx = prepared(&h).await;
    h.transactions.lock().unwrap().commit(&tx, 1).unwrap();
    h.log.for_shard("core").unwrap().inject_write_faults(1);
    let ok = call(&h, "a", "buyer", Envelope::KIND_TX_COMMIT, tx.into_bytes()).await;
    assert_eq!(ok.unwrap(), b"ok");
    stop(h).await;

    let h = host("a", &dir);
    let rep = h.recover_cells().await.unwrap();
    assert_eq!(rep.tx_committed.len(), 1, "{rep:?}");
    assert_eq!(count(&h, "buyer").await, 3, "committed work stays");
    stop(h).await;
}

/// A restart that cannot save its decision to abort does not undo anything
/// yet: the ledger could still be driven to "committed" by a retry. The
/// next restart, with a working disk, aborts and undoes.
#[tokio::test]
async fn work_is_not_undone_before_the_abort_is_on_disk() {
    let dir = root("abort-first");
    let h = host("a", &dir);
    let tx = prepared(&h).await;
    stop(h).await;

    let ledger = format!("ledger:{}", dir.join("transactions.json").display());
    failpoint::arm(&ledger, failpoint::FailAction::Always);
    let h = host("a", &dir);
    let rep = h.recover_cells().await.unwrap();
    assert_eq!(rep.tx_aborted.len(), 0, "{rep:?}");
    assert_eq!(rep.failed.len(), 1, "{rep:?}");
    // Time for the recovery task that runs beside it.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        h.transaction(&tx).unwrap().phase,
        TransactionPhase::Prepared
    );
    assert_eq!(count(&h, "buyer").await, 3);
    stop(h).await;

    failpoint::disarm(&ledger);
    let h = host("a", &dir);
    let rep = h.recover_cells().await.unwrap();
    assert!(rep.is_clean(), "{rep:?}");
    assert_eq!(h.transaction(&tx).unwrap().phase, TransactionPhase::Aborted);
    assert_eq!(count(&h, "buyer").await, 0);
    stop(h).await;
}

/// A participant that refuses says so at once, with its reason.
#[tokio::test]
async fn a_refused_transaction_does_not_wait_out_the_time_limit() {
    let h = host("a", &root("refused"));
    let started = Instant::now();
    let ghost = TransactionParticipant {
        port: "a/core/ghost".into(),
        rollback_hash: "0".repeat(64),
    };
    let e = h.transact("k", vec![ghost], LIMIT).await.unwrap_err();
    assert!(e.to_string().contains("unknown cell 'ghost'"), "{e}");
    assert!(started.elapsed() < LIMIT / 2);
    stop(h).await;
}

/// A cell whose removal cannot be noted in the log is not reported gone.
#[tokio::test]
async fn a_destroy_that_cannot_be_logged_keeps_the_cell() {
    let h = host("a", &root("destroy"));
    counter(&h, "c").await;
    h.log.inject_write_faults(1);
    let _ = h.log.append("test.note", vec![]);
    assert!(h.log.flush().is_err());
    let e = h.destroy_cell("core", "c").await.unwrap_err();
    assert!(e.to_string().contains("store"), "{e}");
    let (vats, _) = h.status().await.unwrap();
    assert!(vats[0].active.contains(&"c".to_string()), "{vats:?}");
    stop(h).await;
}

/// Link two hosts for the test's life.
async fn link(server: &Host, client: &Host, tag: &str) -> sieveplate_fabric::Network {
    let cfg = |id: &str| {
        let dir = root(&format!("link-{tag}-{id}"));
        let me = sieveplate_fabric::HostIdentity::load_or_create(&dir, id).unwrap();
        let peers = sieveplate_fabric::KnownPeers::open(dir.join("known_peers.json")).unwrap();
        sieveplate_fabric::LinkConfig::new(me, Arc::new(peers))
    };
    let net = sieveplate_fabric::serve(
        server.fabric.clone(),
        "127.0.0.1:0",
        cfg(server.fabric.host()),
    )
    .await
    .unwrap();
    sieveplate_fabric::connect_peer(
        &client.fabric,
        server.fabric.host(),
        &net.local_addr.to_string(),
        &cfg(client.fabric.host()),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    net
}

/// Calls that fail on another host fail here, at once and with the reason:
/// a turn that rolls back, a cell and a vat that do not exist. The same for
/// the end of a chain whose last message goes to another host.
#[tokio::test]
async fn failures_come_back_across_a_link() {
    let a = host("a", &root("remote-a"));
    let b = host("b", &root("remote-b"));
    counter(&a, "here").await;
    counter(&b, "there").await;
    let _net = link(&b, &a, "remote").await;
    let started = Instant::now();

    let e = call(&a, "b", "there", "no-such-verb", vec![]).await;
    assert!(e.unwrap_err().contains("no-such-verb"));
    let e = call(&a, "b", "ghost", "get", vec![]).await;
    assert!(e.unwrap_err().contains("ghost"));
    let gone = a
        .fabric
        .call(Port::new("b", "gone", "c"), "get", vec![], LIMIT)
        .await;
    assert!(gone.unwrap_err().to_string().contains("no local vat"));

    for (kind, works) in [("add", true), ("no-such-verb", false)] {
        let next = a
            .fabric
            .call_pipelined(
                Port::new("a", "core", "here"),
                "get",
                vec![],
                Port::new("b", "core", "there"),
                kind,
            )
            .await
            .unwrap();
        let end = sieveplate_fabric::promise_value(a.fabric.promises(), next, LIMIT).await;
        assert_eq!(end.is_ok(), works, "{end:?}");
        assert!(!format!("{end:?}").contains("Timeout"), "{end:?}");
    }
    assert!(started.elapsed() < LIMIT / 2, "somebody waited it out");
    a.shutdown().await;
    b.shutdown().await;
}

/// Creating or destroying one cell is answered once it is on disk: if the
/// disk refuses, the caller hears of it.
#[tokio::test]
async fn one_cell_is_made_or_destroyed_on_disk_before_the_answer() {
    for step in ["create", "destroy", "import", "restore"] {
        let dir = root(&format!("one-{step}"));
        let h = host("a", &dir);
        counter(&h, "kept").await;
        add(&h, "kept", 2).await;
        let export = h.export_cell("core", "kept").await.unwrap();
        let hash = export.cell.snapshot_hash.clone();
        // The host's shard holds what a new cell is, the vat's its end.
        let vat = h.log.for_shard("core").unwrap();
        let log = if step == "destroy" { &vat } else { &h.log };
        log.inject_sync_faults(1);
        let e = match step {
            "create" => h.create_cell(&spec("new")).await,
            "destroy" => h.destroy_cell("core", "kept").await,
            "import" => {
                let mut export = export;
                export.cell.name = "new".into();
                h.import_cell(export).await.map(drop)
            }
            _ => {
                h.restore_cell("core", "new", "builtin:counter", &hash, true)
                    .await
            }
        };
        let e = e.expect_err(step).to_string();
        assert!(e.contains("not saved"), "{step}: {e}");
        assert!(call(&h, "a", "new", "get", vec![]).await.is_err(), "{step}");
        drop(vat);
        stop(h).await;
    }
}

/// Many at once share the wait for the disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cells_made_at_the_same_time_share_a_sync() {
    let dir = root("shared-sync");
    let h = Arc::new(host("a", &dir));
    h.log.set_fsync_round_delay(Duration::from_millis(20));
    let names: Vec<String> = (0..100).map(|i| format!("c{i}")).collect();
    let before = h.log.fsync_stats();
    let mut all = tokio::task::JoinSet::new();
    for n in names.clone() {
        let h = Arc::clone(&h);
        all.spawn(async move {
            h.create_cell(&spec(&n)).await.unwrap();
            h.destroy_cell("core", &n).await.unwrap();
        });
    }
    while let Some(r) = all.join_next().await {
        r.unwrap();
    }
    let rounds = h.log.fsync_stats().rounds - before.rounds;
    assert!((2..100).contains(&rounds), "{rounds} syncs for 200 answers");
    stop(Arc::try_unwrap(h).ok().unwrap()).await;
}

/// A cell destroyed and made anew at the same moment: whichever came last
/// holds after a restart too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn destroying_and_making_a_cell_at_once_leaves_what_the_log_says() {
    let dir = root("again");
    let h = Arc::new(host("a", &dir));
    let names: Vec<String> = (0..300).map(|i| format!("c{i}")).collect();
    let mut all = tokio::task::JoinSet::new();
    for n in names.clone() {
        h.create_cell_deferred(&spec(&n)).await.unwrap();
        let (a, b, m) = (Arc::clone(&h), Arc::clone(&h), n.clone());
        all.spawn(async move { a.create_cell(&spec(&n)).await.unwrap() });
        all.spawn(async move { b.destroy_cell("core", &m).await.unwrap() });
    }
    while let Some(r) = all.join_next().await {
        r.unwrap();
    }
    let mut live = Vec::new();
    for n in &names {
        if call(&h, "a", n, "get", vec![]).await.is_ok() {
            live.push(format!("core/{n}"));
        }
    }
    stop(Arc::try_unwrap(h).ok().unwrap()).await;

    let h = host("a", &dir);
    let mut back: Vec<String> = h
        .recover_cells()
        .await
        .unwrap()
        .present()
        .cloned()
        .collect();
    back.sort();
    live.sort();
    assert_eq!(back, live);
    stop(h).await;
}
