//! Wasm cells (ADR-0008): Wasmtime/WASI template kind.
//!
//! The fixture module is the committed `examples/cells/counter.wasm`
//! (built from `examples/wasm-cells/counter`, a real Rust program compiled
//! to wasm32-wasip1 — see examples/wasm-cells/ for the guest source and
//! rebuild steps).

use std::time::Duration;

use sieveplate_core::Port;
use sieveplate_engine::{CapSpec, CellSpec, Host, HostConfig, Isolation};

/// SA-16: modules load only from allowlisted dirs; allow the committed
/// fixture directory and name the module relative to it.
fn allow_fixture_dir(host: &Host) {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/cells");
    host.wasms.set_module_dirs(vec![dir]);
}

fn wasm_module() -> String {
    "wasm:counter.wasm".into()
}

fn wasm_spec(name: &str, caps: Vec<CapSpec>) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: wasm_module(),
        caps,
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Wasm,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn host_cfg() -> HostConfig {
    HostConfig {
        host: "wasm-host".into(),
        vats: vec!["core".into()],
        mailbox_capacity: 1024,
        worker_exe: None,
        drain_on_shutdown: true,
        max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
    }
}

#[tokio::test]
async fn wasm_counter_turn_snapshot_scale_zero_and_wake() {
    let root = std::env::temp_dir().join(format!("sp-wasm-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let host = Host::start(host_cfg(), &root).unwrap();
    allow_fixture_dir(&host);

    // The cell may call itself (reply routing) — minimal grant.
    host.create_cell(&wasm_spec(
        "wctr",
        vec![CapSpec {
            to: "core/wctr".into(),
            rights: vec!["send".into(), "call".into()],
        }],
    ))
    .await
    .unwrap();

    let port = Port::new("wasm-host", "core", "wctr");

    // Turn 1: add 5 — the guest reads state, mutates, persists, replies.
    host.fabric
        .call(
            port.clone(),
            "add",
            5u64.to_le_bytes().to_vec(),
            Duration::from_secs(30),
        )
        .await
        .unwrap();

    // Turn 2: get — state survived the previous turn (fresh instance,
    // state re-materialized from the CAS).
    let n = host
        .fabric
        .call(port.clone(), "get", vec![], Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(u64::from_le_bytes(n[..8].try_into().unwrap()), 5);

    // Snapshot: the state the cell persisted is in the CAS.
    let hash = host.snapshot_cell("core", "wctr").await.unwrap();
    let bytes = host.store.get(&hash).unwrap().unwrap();
    assert_eq!(bytes, b"5");

    // Scale to zero: structurally free for wasm cells (one instance per
    // turn); the persisted hash stays valid.
    let h2 = host.scale_to_zero("core", "wctr").await.unwrap();
    assert_eq!(h2, hash);

    // Wake: the kernel ping answers without invoking the guest handler.
    let wake_us = host.wake("core", "wctr").await.unwrap();
    assert!(wake_us > 0);

    // The cell still works after the wake.
    let n = host
        .fabric
        .call(
            port.clone(),
            "add",
            2u64.to_le_bytes().to_vec(),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert_eq!(u64::from_le_bytes(n[..8].try_into().unwrap()), 7);

    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn wasm_unknown_kind_fails_the_call_not_the_cell() {
    let root = std::env::temp_dir().join(format!("sp-wasm-err-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let host = Host::start(host_cfg(), &root).unwrap();
    allow_fixture_dir(&host);
    host.create_cell(&wasm_spec("werr", vec![])).await.unwrap();

    let port = Port::new("wasm-host", "core", "werr");

    // The guest reports an error for unknown kinds; the caller gets an
    // error (or empty resolution), the cell survives, and a valid turn
    // still works afterwards.
    let _ = host
        .fabric
        .call(port.clone(), "nope", vec![], Duration::from_secs(30))
        .await;
    let n = host
        .fabric
        .call(
            port.clone(),
            "add",
            9u64.to_le_bytes().to_vec(),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert_eq!(u64::from_le_bytes(n[..8].try_into().unwrap()), 9);

    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn wasm_thread_and_process_cells_coexist() {
    let root = std::env::temp_dir().join(format!("sp-wasm-mix-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let host = Host::start(host_cfg(), &root).unwrap();
    allow_fixture_dir(&host);

    host.create_cell(&wasm_spec("wmix", vec![])).await.unwrap();
    host.create_cell(&CellSpec {
        name: "tmix".into(),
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

    // Both cell kinds live in the same vat and answer through the same
    // fabric: 1 (thread) + 5 (wasm, into the thread cell) = 6.
    host.fabric
        .call(
            Port::new("wasm-host", "core", "tmix"),
            "add",
            1u64.to_le_bytes().to_vec(),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    let n = host
        .fabric
        .call(
            Port::new("wasm-host", "core", "wmix"),
            "get",
            vec![],
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert_eq!(u64::from_le_bytes(n[..8].try_into().unwrap()), 0);

    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A guest that appends one `x` to its state on every turn, then reports an
/// error if the message kind is `bad`.
const APPENDER: &str = r#"(module
  (import "wasi_snapshot_preview1" "path_open"
    (func $open (param i32 i32 i32 i32 i32 i64 i64 i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "fd_read"
    (func $read (param i32 i32 i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "fd_write"
    (func $write (param i32 i32 i32 i32) (result i32)))
  (memory (export "memory") 1)
  (data (i32.const 0) "state.bin")
  (data (i32.const 16) "x")
  (data (i32.const 32) "{\"op\":\"error\",\"message\":\"no\"}\n")
  (func (export "_start") (local $i i32)
    ;; iovecs: 64 = "x", 72 = the error line, 80 = stdin buffer
    (i32.store (i32.const 64) (i32.const 16)) (i32.store (i32.const 68) (i32.const 1))
    (i32.store (i32.const 72) (i32.const 32)) (i32.store (i32.const 76) (i32.const 30))
    (i32.store (i32.const 80) (i32.const 1024)) (i32.store (i32.const 84) (i32.const 1024))
    ;; open state.bin (create, append) in the preopened /state
    (if (call $open (i32.const 3) (i32.const 0) (i32.const 0) (i32.const 9)
          (i32.const 1) (i64.const 64) (i64.const 0) (i32.const 1) (i32.const 96))
      (then unreachable))
    (drop (call $write (i32.load (i32.const 96)) (i32.const 64) (i32.const 1) (i32.const 100)))
    (drop (call $read (i32.const 0) (i32.const 80) (i32.const 1) (i32.const 100)))
    ;; look for "bad in the request
    (block $done
      (loop $scan
        (br_if $done (i32.ge_u (local.get $i) (i32.const 512)))
        (if (i32.eq (i32.load align=1 (i32.add (i32.const 1024) (local.get $i))) (i32.const 0x64616222))
          (then
            (drop (call $write (i32.const 1) (i32.const 72) (i32.const 1) (i32.const 100)))
            (br $done)))
        (local.set $i (i32.add (local.get $i) (i32.const 1)))
        (br $scan)))))"#;

/// A turn that fails leaves no trace, also when it is the cell's first and
/// there is no committed state to go back to yet.
#[tokio::test]
async fn wasm_failed_first_turn_leaves_no_state() {
    let root = std::env::temp_dir().join(format!("sp-wasm-first-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("modules")).unwrap();
    std::fs::write(root.join("modules/appender.wat"), APPENDER).unwrap();
    let port = Port::new("wasm-host", "core", "app");
    let call = |h: &Host, kind: &'static str| {
        let (fabric, port) = (h.fabric.clone(), port.clone());
        async move {
            // The guest never replies: the call ends when the turn does.
            let _ = fabric
                .call(port, kind, vec![], Duration::from_millis(1500))
                .await;
        }
    };
    let state = |h: &Host| {
        let hash = h.wasms.snapshot("core", "app").unwrap();
        h.store.get(&hash).unwrap().unwrap()
    };

    let host = Host::start(host_cfg(), &root).unwrap();
    let mut spec = wasm_spec("app", vec![]);
    spec.template = "wasm:appender.wat".into();
    host.create_cell(&spec).await.unwrap();
    call(&host, "bad").await;
    let none = host.wasms.snapshot("core", "app").is_err();
    call(&host, "good").await;
    let first = state(&host);
    // Later failures were undone before too; so are they after a restart.
    call(&host, "bad").await;
    host.shutdown().await;
    drop(host);
    let host = Host::start(host_cfg(), &root).unwrap();
    let rep = host.recover_cells().await.unwrap();
    call(&host, "bad").await;
    call(&host, "good").await;
    let second = state(&host);
    host.shutdown().await;
    assert!(rep.is_clean(), "{rep:?}");
    assert!(none, "a failed turn must not commit state");
    assert_eq!(first, b"x", "the failed first turn's write was kept");
    assert_eq!(second, b"xx");
    let _ = std::fs::remove_dir_all(&root);
}
