//! Process and wasm cells come back after a host restart with their last
//! durable state (spec + state pointer are in the event log).

#![cfg_attr(not(target_os = "linux"), allow(unused_imports))]

use std::time::Duration;

use sieveplate_core::{Envelope, Port, Route as _};
use sieveplate_engine::{CapSpec, CellSpec, Host, HostConfig, Isolation};
use sieveplate_jail::SandboxPolicy;

fn mk_host(root: &std::path::Path) -> Host {
    std::fs::create_dir_all(root).unwrap();
    Host::start(
        HostConfig {
            host: "node-a".into(),
            vats: vec!["core".into()],
            mailbox_capacity: 1024,
            worker_exe: Some(std::path::PathBuf::from(env!("CARGO_BIN_EXE_sieve"))),
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        root,
    )
    .unwrap()
}

fn root(tag: &str) -> std::path::PathBuf {
    let r = std::env::temp_dir().join(format!("sp-oov-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&r);
    r
}

async fn get_count(host: &Host, cell: &str) -> u64 {
    let v = host
        .fabric
        .call(
            Port::new("node-a", "core", cell),
            "get",
            vec![],
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    u64::from_le_bytes(v[..8].try_into().unwrap())
}

#[cfg(target_os = "linux")] // process cells and their sandbox need Linux
#[tokio::test(flavor = "multi_thread")]
async fn process_cell_survives_host_restart() {
    let r = root("proc");
    let spec = CellSpec {
        name: "pctr".into(),
        vat: "core".into(),
        template: "builtin:counter".into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Process,
        sandbox: SandboxPolicy::default(),
        audit: Default::default(),
    };
    {
        let host = mk_host(&r);
        host.create_cell(&spec).await.unwrap();
        host.fabric
            .deliver(Envelope::new(
                Port::new("node-a", "core", "pctr"),
                "add",
                7u64.to_le_bytes().to_vec(),
            ))
            .await
            .unwrap();
        assert_eq!(get_count(&host, "pctr").await, 7);
        host.snapshot_cell("core", "pctr").await.unwrap(); // durable pointer
        host.shutdown().await;
    }
    let host = mk_host(&r);
    let rep = host.recover_cells().await.unwrap();
    assert!(rep.is_clean(), "{rep:?}");
    assert_eq!(rep.recovered, vec!["core/pctr".to_string()], "{rep:?}");
    assert_eq!(get_count(&host, "pctr").await, 7);
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&r);
}

#[tokio::test(flavor = "multi_thread")]
async fn wasm_cell_survives_host_restart() {
    let r = root("wasm");
    let module = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/cells/counter.wasm")
        .canonicalize()
        .unwrap();
    // SA-16: modules load from the allowlisted `<root>/modules` dir.
    std::fs::create_dir_all(r.join("modules")).unwrap();
    std::fs::copy(&module, r.join("modules/counter.wasm")).unwrap();
    let spec = CellSpec {
        name: "wctr".into(),
        vat: "core".into(),
        template: "wasm:counter.wasm".into(),
        caps: vec![CapSpec {
            to: "core/wctr".into(),
            rights: vec!["send".into(), "call".into()],
        }],
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Wasm,
        sandbox: Default::default(),
        audit: Default::default(),
    };
    {
        let host = mk_host(&r);
        host.create_cell(&spec).await.unwrap();
        host.fabric
            .call(
                Port::new("node-a", "core", "wctr"),
                "add",
                5u64.to_le_bytes().to_vec(),
                Duration::from_secs(30),
            )
            .await
            .unwrap();
        host.shutdown().await;
    }
    // Simulate the live state file being lost with the old process: the CAS
    // pointer is what recovery must rely on.
    let _ = std::fs::remove_dir_all(r.join("wasm-state"));
    let host = mk_host(&r);
    let rep = host.recover_cells().await.unwrap();
    assert!(rep.is_clean(), "{rep:?}");
    assert_eq!(rep.recovered, vec!["core/wctr".to_string()], "{rep:?}");
    assert_eq!(get_count(&host, "wctr").await, 5);
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&r);
}
