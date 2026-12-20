//! Durable delta commits (incremental cell state).
//!
//! A durable `builtin:kv` turn commits a small delta object chained to a
//! full base snapshot instead of re-serializing the whole map. These tests
//! pin the contract: recovery after many delta commits is byte-identical to
//! a full snapshot of the same state, gc keeps every link of a live chain,
//! and a durable put no longer serializes the whole state.

use std::collections::BTreeMap;
use std::time::Duration;

use sieveplate_cells::kv::{KvCell, KvState};
use sieveplate_core::{Cell, Port};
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

async fn call(host: &Host, cell: &str, verb: &str, payload: Vec<u8>) -> Result<Vec<u8>, String> {
    host.fabric
        .call(
            Port::new("probe", "core", cell),
            verb,
            payload,
            Duration::from_secs(10),
        )
        .await
        .map_err(|e| e.to_string())
}

async fn put(host: &Host, cell: &str, k: &str, v: &str) -> Result<(), String> {
    call(
        host,
        cell,
        "put",
        serde_json::to_vec(&serde_json::json!({"k": k, "v": v})).unwrap(),
    )
    .await
    .map(|_| ())
}

async fn del(host: &Host, cell: &str, k: &str) {
    call(host, cell, "del", k.as_bytes().to_vec())
        .await
        .unwrap();
}

async fn get(host: &Host, cell: &str, k: &str) -> String {
    String::from_utf8(
        call(host, cell, "get", k.as_bytes().to_vec())
            .await
            .unwrap(),
    )
    .unwrap()
}

fn fresh_root(tag: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!("sp-delta-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    root
}

/// Full-snapshot bytes of `model` as builtin:kv serializes it.
fn full_bytes(model: &BTreeMap<String, String>) -> Vec<u8> {
    KvCell::new(KvState { map: model.clone() })
        .snapshot()
        .unwrap()
}

fn turn_ok_records(root: &std::path::Path) -> Vec<sieveplate_store::EventRecord> {
    sieveplate_store::gcroots::read_log(root)
        .unwrap()
        .into_iter()
        .filter(|r| r.kind == "turn.ok")
        .collect()
}

fn attr<'a>(r: &'a sieveplate_store::EventRecord, k: &str) -> Option<&'a str> {
    r.attrs
        .iter()
        .find(|(n, _)| n == k)
        .map(|(_, v)| v.as_str())
}

/// ~100 KB of state, then 300 mixed puts/deletes (several checkpoints and
/// many delta links), restart: the recovered state is byte-identical to a
/// full snapshot of the model, and keeps committing deltas afterwards.
#[tokio::test]
async fn restart_after_many_delta_commits_is_byte_identical() {
    let root = fresh_root("restart");
    let mut model = BTreeMap::new();
    {
        let host = mk_host(&root);
        host.create_cell(&kv_spec("kv")).await.unwrap();
        for i in 0..100 {
            let (k, v) = (format!("seed{i:03}"), "s".repeat(1000));
            put(&host, "kv", &k, &v).await.unwrap();
            model.insert(k, v);
        }
        for i in 0..300u32 {
            let k = format!("k{}", i % 37);
            if i % 5 == 4 {
                del(&host, "kv", &k).await;
                model.remove(&k);
            } else {
                let v = format!("v{i}-{}", "x".repeat((i % 50) as usize));
                put(&host, "kv", &k, &v).await.unwrap();
                model.insert(k, v);
            }
            if i % 7 == 0 {
                // Read-only turn: commits no new state object.
                let _ = get(&host, "kv", "seed000").await;
            }
        }
        host.shutdown().await;
    }
    let recs = turn_ok_records(&root);
    let links = recs.iter().filter(|r| attr(r, "dseq").is_some()).count();
    assert!(links > 200, "expected mostly delta commits, got {links}");
    let last = recs
        .iter()
        .rev()
        .find(|r| attr(r, "snap").is_some())
        .unwrap();
    assert!(
        attr(last, "base").is_some() && attr(last, "delta").is_some(),
        "last commit should be a delta link: {:?}",
        last.attrs
    );

    let host = mk_host(&root);
    let rep = host.recover_cells().await.unwrap();
    assert!(rep.is_clean(), "{rep:?}");
    let export = host.export_cell("core", "kv").await.unwrap();
    assert_eq!(export.bytes, full_bytes(&model), "recovered state differs");
    // The recovered cell keeps chaining and survives another restart.
    put(&host, "kv", "after", "restart").await.unwrap();
    model.insert("after".into(), "restart".into());
    host.shutdown().await;
    drop(host);
    let host = mk_host(&root);
    host.recover_cells().await.unwrap();
    assert_eq!(get(&host, "kv", "after").await, "restart");
    assert_eq!(
        host.export_cell("core", "kv").await.unwrap().bytes,
        full_bytes(&model)
    );
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// The mutation check: a durable kv put on a ~1 MB cell must not serialize
/// the whole state (neither for the rollback point nor for the commit).
#[tokio::test]
async fn durable_put_does_not_serialize_whole_state() {
    let root = fresh_root("bytes");
    let host = mk_host(&root);
    host.create_cell(&kv_spec("big")).await.unwrap();
    let v = "z".repeat(10_000);
    for i in 0..100 {
        put(&host, "big", &format!("f{i:03}"), &v).await.unwrap();
    }
    // Settle into a chain (first turns after a checkpoint).
    put(&host, "big", "warm", "1").await.unwrap();
    let before = host.metrics.counter("state_bytes_serialized");
    for i in 0..20 {
        put(&host, "big", "small", &i.to_string()).await.unwrap();
    }
    let serialized = host.metrics.counter("state_bytes_serialized") - before;
    println!("bytes serialized by 20 durable puts on a ~1 MB cell: {serialized}");
    assert!(
        serialized < 1_000_000,
        "20 small durable puts serialized {serialized} bytes of state (whole-state snapshots)"
    );
    assert!(host.metrics.counter("delta_commits") >= 20);
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// gc with `--keep-snapshots 1` must never delete a link of a live chain:
/// every delta and the base stay, and recovery still materializes the
/// latest state.
#[tokio::test]
async fn gc_keeps_every_link_of_a_live_chain() {
    let root = fresh_root("gc");
    let mut model = BTreeMap::new();
    {
        let host = mk_host(&root);
        host.create_cell(&kv_spec("kv")).await.unwrap();
        for i in 0..40 {
            let (k, v) = (format!("k{i}"), format!("v{i}-{}", "y".repeat(200)));
            put(&host, "kv", &k, &v).await.unwrap();
            model.insert(k, v);
        }
        host.shutdown().await;
    }
    let recs = turn_ok_records(&root);
    let last = recs
        .iter()
        .rev()
        .find(|r| attr(r, "snap").is_some())
        .unwrap();
    let dseq: u64 = attr(last, "dseq").expect("live chain").parse().unwrap();
    assert!(dseq >= 2, "want a chain of several links, got dseq {dseq}");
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
    // Every delta payload + head of the chain is still on disk.
    let store = sieveplate_store::ContentStore::open(root.join("objects")).unwrap();
    let chain = sieveplate_store::resolve_snapshot(&store, attr(last, "snap").unwrap())
        .unwrap()
        .expect("chain head kept");
    assert_eq!(chain.deltas.len() as u64, dseq);
    drop(store);
    let host = mk_host(&root);
    let rep = host.recover_cells().await.unwrap();
    assert!(rep.is_clean(), "{rep:?}");
    assert_eq!(
        host.export_cell("core", "kv").await.unwrap().bytes,
        full_bytes(&model)
    );
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// Restore by a `turn.ok` snap that names a delta head, and eviction/wake
/// of a cell resting on a chain.
#[tokio::test]
async fn restore_and_wake_from_a_delta_head() {
    let root = fresh_root("restore");
    let host = mk_host(&root);
    host.create_cell(&kv_spec("kv")).await.unwrap();
    let mut model = BTreeMap::new();
    for i in 0..10 {
        let (k, v) = (format!("k{i}"), format!("v{i}"));
        put(&host, "kv", &k, &v).await.unwrap();
        model.insert(k, v);
    }
    let recs = turn_ok_records(&root);
    let head = attr(recs.last().unwrap(), "snap").unwrap().to_string();
    assert!(attr(recs.last().unwrap(), "dseq").is_some());
    // Evict + wake through the chain.
    host.scale_to_zero("core", "kv").await.unwrap();
    assert_eq!(get(&host, "kv", "k9").await, "v9");
    // Restore a second cell from the delta head.
    host.restore_cell("core", "copy", "builtin:kv", &head, true)
        .await
        .unwrap();
    assert_eq!(
        host.export_cell("core", "copy").await.unwrap().bytes,
        full_bytes(&model)
    );
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}
