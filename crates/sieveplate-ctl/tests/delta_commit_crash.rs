//! Durable delta commits: failure between the delta write and `turn.ok`.
//!
//! Own test binary: the failpoint table is process-global.
//!
//! The failpoint `vat.commit.before_turn_ok` fails a group commit AFTER the
//! store flush (delta link + payload are durable) and BEFORE the `turn.ok`
//! append — the "crash between delta write and turn.ok" window. Contract:
//! the turn fails, memory rolls back EXACTLY (undo delta), the next turns
//! chain onto the last COMMITTED head (not the orphan link), and a restart
//! recovers the committed state byte for byte.

use std::collections::BTreeMap;
use std::time::Duration;

use sieveplate_cells::kv::{KvCell, KvState};
use sieveplate_core::{Cell, Port};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use sieveplate_store::failpoint::{self, FailAction};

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

async fn call(host: &Host, verb: &str, payload: Vec<u8>) -> Result<Vec<u8>, String> {
    host.fabric
        .call(
            Port::new("probe", "core", "kv"),
            verb,
            payload,
            Duration::from_secs(10),
        )
        .await
        .map_err(|e| e.to_string())
}

async fn put(host: &Host, k: &str, v: &str) -> Result<(), String> {
    call(
        host,
        "put",
        serde_json::to_vec(&serde_json::json!({"k": k, "v": v})).unwrap(),
    )
    .await
    .map(|_| ())
}

/// Failpoints are process-global: tests in this binary run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn full_bytes(model: &BTreeMap<String, String>) -> Vec<u8> {
    KvCell::new(KvState { map: model.clone() })
        .snapshot()
        .unwrap()
}

#[tokio::test]
async fn failed_commit_after_delta_write_rolls_back_exactly_and_recovers() {
    let _serial = SERIAL.lock().await;
    let root = std::env::temp_dir().join(format!("sp-delta-crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let mut model = BTreeMap::new();
    {
        let host = mk_host(&root);
        host.create_cell(&CellSpec {
            name: "kv".into(),
            vat: "core".into(),
            template: "builtin:kv".into(),
            caps: vec![],
            sleep_after_ms: None,
            persist_on_turn: true,
            max_restarts: 1000,
            isolation: Isolation::Thread,
            sandbox: Default::default(),
            audit: Default::default(),
        })
        .await
        .unwrap();
        for i in 0..20 {
            let (k, v) = (format!("k{i}"), format!("v{i}"));
            put(&host, &k, &v).await.unwrap();
            model.insert(k, v);
        }
        for round in 0..5 {
            // Overwrite an existing key AND add a new one in failed turns.
            failpoint::arm("vat.commit.before_turn_ok", FailAction::Times(1));
            let err = put(&host, "k3", &format!("lost{round}")).await;
            assert!(err.is_err(), "commit must fail at the failpoint");
            failpoint::arm("vat.commit.before_turn_ok", FailAction::Times(1));
            assert!(put(&host, &format!("new{round}"), "lost").await.is_err());
            failpoint::disarm_all();
            // Memory rolled back exactly: whole state equals the model.
            assert_eq!(
                host.export_cell("core", "kv").await.unwrap().bytes,
                full_bytes(&model),
                "memory not rolled back exactly (round {round})"
            );
            // Committed turns continue on the last committed head.
            let (k, v) = (format!("k{}", round + 1), format!("ok{round}"));
            put(&host, &k, &v).await.unwrap();
            model.insert(k, v);
        }
        host.shutdown().await;
    }
    let host = mk_host(&root);
    let rep = host.recover_cells().await.unwrap();
    assert!(rep.is_clean(), "{rep:?}");
    assert_eq!(
        host.export_cell("core", "kv").await.unwrap().bytes,
        full_bytes(&model),
        "recovered state must be the committed one, orphan links ignored"
    );
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// take_delta fails for one turn inside a batch of queued durable puts:
/// that turn commits a full snapshot of current memory (new chain base),
/// every put succeeds, and memory == committed state, live and after restart.
#[tokio::test]
async fn take_delta_failure_mid_batch_falls_back_to_full_snapshot() {
    let _serial = SERIAL.lock().await;
    let root = std::env::temp_dir().join(format!("sp-delta-tdfail-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let mut model = BTreeMap::new();
    {
        let host = mk_host(&root);
        host.create_cell(&CellSpec {
            name: "kv".into(),
            vat: "core".into(),
            template: "builtin:kv".into(),
            caps: vec![],
            sleep_after_ms: None,
            persist_on_turn: true,
            max_restarts: 1000,
            isolation: Isolation::Thread,
            sandbox: Default::default(),
            audit: Default::default(),
        })
        .await
        .unwrap();
        for i in 0..5 {
            put(&host, &format!("seed{i}"), "s").await.unwrap();
            model.insert(format!("seed{i}"), "s".to_string());
        }
        for round in 0..5 {
            // Fail one take_delta in the middle of a burst of queued puts.
            failpoint::arm("kv.take_delta", FailAction::Times(1));
            let futs: Vec<_> = (0..16)
                .map(|i| {
                    let (k, v) = (format!("b{round}-{i}"), format!("v{i}"));
                    model.insert(k.clone(), v.clone());
                    let h = &host;
                    async move { put(h, &k, &v).await }
                })
                .collect();
            for r in futures::future::join_all(futs).await {
                r.expect("every put commits (full-snapshot fallback)");
            }
            failpoint::disarm("kv.take_delta");
            assert_eq!(
                host.export_cell("core", "kv").await.unwrap().bytes,
                full_bytes(&model),
                "memory != model (round {round})"
            );
        }
        assert!(host.metrics.counter("delta_fallback_full") >= 1);
        host.shutdown().await;
    }
    let host = mk_host(&root);
    assert!(host.recover_cells().await.unwrap().is_clean());
    assert_eq!(
        host.export_cell("core", "kv").await.unwrap().bytes,
        full_bytes(&model),
        "committed state != memory after restart"
    );
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}
