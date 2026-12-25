//! Restart recovery contract: a cell committed before a host stops comes
//! back after `Host::start` + `recover_cells`, with its last committed state,
//! with no application-level manifest. Destroyed cells stay destroyed.
//!
//! History: at the audited commit these tests asserted the opposite (the
//! cell was unreachable after restart); the recovery index fixed that.

use std::time::Duration;

use sieveplate_core::Port;
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};

fn kv_spec(name: &str) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: "builtin:kv".into(),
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
            host: "probe".into(),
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

async fn kv_put(host: &Host, cell: &str, k: &str, v: &str) {
    host.fabric
        .call(
            Port::new("probe", "core", cell),
            "put",
            serde_json::to_vec(&serde_json::json!({"k": k, "v": v})).unwrap(),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
}

async fn kv_get(host: &Host, cell: &str, k: &str) -> Result<String, String> {
    host.fabric
        .call(
            Port::new("probe", "core", cell),
            "get",
            k.as_bytes().to_vec(),
            Duration::from_secs(5),
        )
        .await
        .map(|b| String::from_utf8_lossy(&b).to_string())
        .map_err(|e| e.to_string())
}

fn fresh_root(tag: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!("sp-recover-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    root
}

#[tokio::test]
async fn committed_cell_survives_plain_restart() {
    let root = fresh_root("live");
    {
        let host = mk_host(&root);
        host.create_cell(&kv_spec("acct")).await.unwrap();
        kv_put(&host, "acct", "balance", "100").await;
        host.shutdown().await;
    }
    let host = mk_host(&root);
    let rep = host.recover_cells().await.unwrap();
    assert!(rep.is_clean(), "{rep:?}");
    assert_eq!(rep.recovered, vec!["core/acct".to_string()]);
    assert_eq!(kv_get(&host, "acct", "balance").await.unwrap(), "100");
    // Recovered cell keeps committing, and survives a second restart.
    kv_put(&host, "acct", "balance", "250").await;
    host.shutdown().await;
    drop(host); // release the event-log lock before reopening
    let host = mk_host(&root);
    host.recover_cells().await.unwrap();
    assert_eq!(kv_get(&host, "acct", "balance").await.unwrap(), "250");
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn evicted_and_destroyed_cells_restart_correctly() {
    let root = fresh_root("evict");
    {
        let host = mk_host(&root);
        host.create_cell(&kv_spec("sleeper")).await.unwrap();
        host.create_cell(&kv_spec("doomed")).await.unwrap();
        kv_put(&host, "sleeper", "k", "v1").await;
        kv_put(&host, "doomed", "k", "x").await;
        host.scale_to_zero("core", "sleeper").await.unwrap();
        host.destroy_cell("core", "doomed").await.unwrap();
        host.shutdown().await;
    }
    let host = mk_host(&root);
    let rep = host.recover_cells().await.unwrap();
    assert!(rep.is_clean(), "{rep:?}");
    assert_eq!(rep.recovered, vec!["core/sleeper".to_string()]);
    assert_eq!(kv_get(&host, "sleeper", "k").await.unwrap(), "v1");
    assert!(
        kv_get(&host, "doomed", "k").await.is_err(),
        "destroyed cell must stay dead"
    );
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn checkpoint_then_more_commits_then_restart() {
    let root = fresh_root("ckpt");
    {
        let host = mk_host(&root);
        host.create_cell(&kv_spec("a")).await.unwrap();
        host.create_cell(&kv_spec("b")).await.unwrap();
        kv_put(&host, "a", "k", "a1").await;
        kv_put(&host, "b", "k", "b1").await;
        host.checkpoint_cells().unwrap();
        // After the checkpoint: a moves on, b is destroyed, c is born.
        kv_put(&host, "a", "k", "a2").await;
        host.destroy_cell("core", "b").await.unwrap();
        host.create_cell(&kv_spec("c")).await.unwrap();
        kv_put(&host, "c", "k", "c1").await;
        host.shutdown().await;
    }
    let host = mk_host(&root);
    let rep = host.recover_cells().await.unwrap();
    assert!(rep.is_clean(), "{rep:?}");
    assert_eq!(kv_get(&host, "a", "k").await.unwrap(), "a2");
    assert_eq!(kv_get(&host, "c", "k").await.unwrap(), "c1");
    assert!(kv_get(&host, "b", "k").await.is_err());
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The host makes its cell table while it starts. What was logged between
/// that and the recovery must count too.
#[tokio::test]
async fn recovery_sees_what_was_logged_after_the_start() {
    let root = fresh_root("after-start");
    {
        let host = mk_host(&root);
        for c in ["a", "b"] {
            host.create_cell(&kv_spec(c)).await.unwrap();
            kv_put(&host, c, "k", "old").await;
        }
        host.shutdown().await;
    }
    let host = mk_host(&root);
    host.create_cell(&kv_spec("new")).await.unwrap();
    kv_put(&host, "new", "k", "fresh").await;
    // (Only sleeping cells of the run before are to be registered.)
    let rep = host.recover_cells().await.unwrap();
    assert_eq!(rep.recovered, ["core/a", "core/b"]);
    assert_eq!(rep.failed.len(), 1, "{rep:?}");
    assert_eq!(kv_get(&host, "a", "k").await.unwrap(), "old");
    assert_eq!(kv_get(&host, "new", "k").await.unwrap(), "fresh");
    // A second time from the log itself: the same cells, all there by now.
    let again = host.recover_cells().await.unwrap();
    assert!(again.recovered.is_empty());
    assert_eq!(again.failed.len(), 3, "{again:?}");
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn missing_snapshot_is_reported_not_papered_over() {
    let root = fresh_root("missing");
    {
        let host = mk_host(&root);
        host.create_cell(&kv_spec("acct")).await.unwrap();
        kv_put(&host, "acct", "balance", "100").await;
        host.shutdown().await;
    }
    // Lose every snapshot object.
    std::fs::remove_dir_all(root.join("objects").join("objects")).unwrap();
    let host = mk_host(&root);
    let rep = host.recover_cells().await.unwrap();
    assert!(!rep.is_clean());
    assert_eq!(rep.missing_snapshot, vec!["core/acct".to_string()]);
    assert!(kv_get(&host, "acct", "balance").await.is_err());
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Large states are chunk-deduplicated in the CAS: a revision that changes a
/// few bytes costs about one chunk, not a whole new snapshot, and the cell
/// still comes back intact after a restart.
#[tokio::test]
async fn large_state_is_chunk_deduplicated_and_recovers() {
    let root = fresh_root("dedup");
    let big = "x".repeat(40_000);
    let bytes_before_edit;
    let bytes_after_edit;
    {
        let host = mk_host(&root);
        host.create_cell(&kv_spec("blob")).await.unwrap();
        kv_put(&host, "blob", "big", &big).await;
        kv_put(&host, "blob", "k", "aaaa").await;
        bytes_before_edit = host.store.stats().unwrap().bytes;
        kv_put(&host, "blob", "k", "bbbb").await; // same length, tiny change
        bytes_after_edit = host.store.stats().unwrap().bytes;
        host.shutdown().await;
    }
    let added = bytes_after_edit - bytes_before_edit;
    println!("DEDUP state~40KB edit_added_bytes={added}");
    assert!(
        added < 10_000,
        "a tiny edit to a 40 KB state added {added} bytes; chunk dedup should keep it near one chunk"
    );
    let host = mk_host(&root);
    host.recover_cells().await.unwrap();
    assert_eq!(kv_get(&host, "blob", "big").await.unwrap(), big);
    assert_eq!(kv_get(&host, "blob", "k").await.unwrap(), "bbbb");
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The point of reachability: after `sieve store gc --keep-snapshots 1`
/// (which really deletes old revisions), every cell still recovers with its
/// latest state, including a chunk-deduplicated one and a destroyed-then-
/// gone one.
#[tokio::test]
async fn gc_never_breaks_recovery() {
    let root = fresh_root("gcsafe");
    let big = "y".repeat(30_000);
    {
        let host = mk_host(&root);
        host.create_cell(&kv_spec("blob")).await.unwrap();
        host.create_cell(&kv_spec("small")).await.unwrap();
        host.create_cell(&kv_spec("gone")).await.unwrap();
        for i in 0..5 {
            // Fresh 30 KB value per round: the delta exceeds half the base,
            // so each round checkpoints and old revisions become releasable
            // (an unchanged value would only extend one delta chain, which
            // gc must keep whole).
            kv_put(&host, "blob", "big", &format!("{i}{big}")).await;
            kv_put(&host, "blob", "n", &i.to_string()).await;
            kv_put(&host, "small", "n", &i.to_string()).await;
        }
        kv_put(&host, "gone", "n", "1").await;
        host.destroy_cell("core", "gone").await.unwrap();
        host.checkpoint_cells().unwrap();
        kv_put(&host, "small", "n", "final").await;
        host.shutdown().await;
    }
    let before = count_objects(&root);
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_sieve"))
        .args(["store", "gc", "--keep-snapshots", "1", "--root"])
        .arg(&root)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let after = count_objects(&root);
    println!("GC objects {before} -> {after}");
    assert!(after < before, "gc should have reclaimed old revisions");
    let host = mk_host(&root);
    let rep = host.recover_cells().await.unwrap();
    assert!(rep.is_clean(), "{rep:?}");
    assert_eq!(
        kv_get(&host, "blob", "big").await.unwrap(),
        format!("4{big}")
    );
    assert_eq!(kv_get(&host, "blob", "n").await.unwrap(), "4");
    assert_eq!(kv_get(&host, "small", "n").await.unwrap(), "final");
    assert!(kv_get(&host, "gone", "n").await.is_err());
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

fn count_objects(root: &std::path::Path) -> usize {
    fn walk(p: &std::path::Path) -> usize {
        std::fs::read_dir(p)
            .map(|rd| {
                rd.flatten()
                    .map(|e| {
                        if e.path().is_dir() {
                            walk(&e.path())
                        } else {
                            1
                        }
                    })
                    .sum()
            })
            .unwrap_or(0)
    }
    walk(&root.join("objects").join("objects"))
}
