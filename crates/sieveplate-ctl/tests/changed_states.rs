//! A turn of a process or WebAssembly cell with a large state writes what it
//! changed, and nothing of that is lost: not when the worker is killed, not
//! when the host stops, and gc keeps what a state is made of.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use sieveplate_core::Port;
use sieveplate_engine::{CellSpec, DataFormat, Host, HostConfig, Isolation};

fn dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("sp-changed-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn start(root: &Path) -> Host {
    Host::start(
        HostConfig {
            host: "h".into(),
            vats: vec!["v".into()],
            mailbox_capacity: 256,
            worker_exe: Some(PathBuf::from(env!("CARGO_BIN_EXE_sieve"))),
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        root,
    )
    .unwrap()
}

fn spec(name: &str, template: &str, isolation: Isolation) -> CellSpec {
    serde_json::from_value(serde_json::json!({
        "name": name, "vat": "v", "template": template,
        "persist_on_turn": true, "isolation": isolation,
    }))
    .unwrap()
}

async fn call(h: &Host, cell: &str, verb: &str, payload: Vec<u8>) -> Vec<u8> {
    let to = Port::new("h", "v", cell);
    h.fabric
        .call(to, verb, payload, Duration::from_secs(60))
        .await
        .unwrap()
}

fn format(root: &Path) -> u32 {
    let b = std::fs::read(root.join("FORMAT")).unwrap();
    serde_json::from_slice::<DataFormat>(&b).unwrap().format
}

fn stored(h: &Host) -> u64 {
    h.store.stats().unwrap().bytes
}

#[tokio::test(flavor = "multi_thread")]
#[cfg_attr(not(target_os = "linux"), ignore = "process cells need Linux")]
async fn a_process_cell_writes_what_changed_and_loses_nothing() {
    let root = dir("proc");
    let mut h = start(&root);
    h.create_cell(&spec("kv", "builtin:kv", Isolation::Process))
        .await
        .unwrap();
    let mut want = BTreeMap::new();
    let mut put = |k: String, v: String| {
        let p = serde_json::to_vec(&serde_json::json!({"k": k, "v": v})).unwrap();
        want.insert(k, v);
        (p, want.clone())
    };
    let (p, _) = put("small".into(), "x".into());
    call(&h, "kv", "put", p).await;
    h.procs.wake(&h.fabric, "v", "kv").await.unwrap();
    // Nothing here that an older build cannot read.
    assert_eq!(format(&root), 2);
    for i in 0..20 {
        let (p, _) = put(format!("fill{i:02}"), "y".repeat(10_000));
        call(&h, "kv", "put", p).await;
    }
    h.procs.wake(&h.fabric, "v", "kv").await.unwrap();

    let before = stored(&h);
    let mut now = BTreeMap::new();
    for i in 0..150 {
        let (p, all) = put(format!("k{}", i % 7), format!("value {i}"));
        call(&h, "kv", "put", p).await;
        now = all;
        match i {
            // The worker is gone (its state was saved whole first) or killed.
            40 | 90 => {
                h.procs.wake(&h.fabric, "v", "kv").await.unwrap();
                let s = h.snapshot_cell("v", "kv").await.unwrap();
                let bytes = h.store.get(&s).unwrap().unwrap();
                let state: serde_json::Value =
                    serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
                // Whoever asks for a snapshot gets the state itself.
                assert!(bytes.len() > 200_000, "{} bytes, {state}", bytes.len());
                h.procs.scale_to_zero("v", "kv").await.unwrap();
            }
            // The whole host stops, and what no state needs is deleted.
            70 | 120 => {
                h.procs.wake(&h.fabric, "v", "kv").await.unwrap();
                h.gc_now(None).unwrap();
                h.gc_now(None).unwrap();
                h.shutdown().await;
                drop(h);
                h = start(&root);
                let r = h.recover_cells().await.unwrap();
                assert_eq!(r.recovered.len(), 1, "{r:?}");
            }
            _ => {}
        }
        if i % 25 == 0 {
            for (k, v) in &now {
                let got = call(&h, "kv", "get", k.clone().into_bytes()).await;
                assert_eq!(String::from_utf8(got).unwrap(), *v, "{k} after {i}");
            }
        }
    }
    for (k, v) in &now {
        let got = call(&h, "kv", "get", k.clone().into_bytes()).await;
        assert_eq!(String::from_utf8(got).unwrap(), *v, "{k}");
    }
    assert_eq!(format(&root), 3);
    // 150 turns on a state of 200 KB were 30 MB.
    let wrote = stored(&h).saturating_sub(before);
    assert!(wrote < 3_000_000, "{wrote} bytes for 150 small changes");
    h.shutdown().await;
}

#[cfg(feature = "wasm")]
#[tokio::test(flavor = "multi_thread")]
async fn a_wasm_cell_writes_what_changed_and_loses_nothing() {
    let root = dir("wasm");
    let mut h = start(&root);
    std::fs::create_dir_all(root.join("modules")).unwrap();
    let kit = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/cells/replay-kit.wasm");
    std::fs::copy(kit, root.join("modules/kit.wasm")).unwrap();
    h.create_cell(&spec("big", "wasm:kit.wasm", Isolation::Wasm))
        .await
        .unwrap();
    let state = |h: &Host| {
        let cell = h.wasms.get("v", "big").unwrap();
        let hash = cell.state_hash.lock().unwrap().clone().unwrap();
        sieveplate_store::read_state(&h.store, &hash)
            .unwrap()
            .unwrap()
    };
    let turn = |h: &Host, i: u32| {
        let mut p = (i * 37 % 1000).to_le_bytes().to_vec();
        p.extend([i as u8; 64]);
        let f = h.fabric.clone();
        async move {
            f.call(
                Port::new("h", "v", "big"),
                "kvput",
                p,
                Duration::from_secs(60),
            )
            .await
            .unwrap()
        }
    };
    turn(&h, 0).await;
    let first = state(&h);
    assert!(first.len() > 500_000, "{}", first.len());
    // The same turns on a cell that is never interrupted.
    let other = dir("wasm-ref");
    let r = start(&other);
    std::fs::create_dir_all(other.join("modules")).unwrap();
    std::fs::copy(
        root.join("modules/kit.wasm"),
        other.join("modules/kit.wasm"),
    )
    .unwrap();
    r.create_cell(&spec("big", "wasm:kit.wasm", Isolation::Wasm))
        .await
        .unwrap();
    turn(&r, 0).await;

    let before = stored(&h);
    for i in 1..90 {
        turn(&h, i).await;
        turn(&r, i).await;
        assert_eq!(state(&h), state(&r), "turn {i}");
        match i {
            // Something else wrote to the file the guest reads.
            20 => std::fs::write(root.join("wasm-state/v/big/state.bin"), b"junk").unwrap(),
            30 => {
                let s = h.snapshot_cell("v", "big").await.unwrap();
                assert_eq!(h.store.get(&s).unwrap().unwrap(), state(&h));
            }
            45 => {
                h.wasms.scale_to_zero("v", "big").unwrap();
            }
            60 => {
                h.gc_now(None).unwrap();
                h.gc_now(None).unwrap();
                h.shutdown().await;
                drop(h);
                h = start(&root);
                let r = h.recover_cells().await.unwrap();
                assert_eq!(r.recovered.len(), 1, "{r:?}");
            }
            _ => {}
        }
    }
    assert_eq!(format(&root), 3);
    let wrote = stored(&h).saturating_sub(before);
    assert!(
        wrote < 8 * first.len() as u64,
        "{wrote} bytes for 89 small changes"
    );
    h.shutdown().await;
    r.shutdown().await;
}
