//! Restart recovery probe: does a committed cell come back after the host
//! process restarts, with no application-level manifest?
//!
//! This first version PROBES the behaviour at the audited commit and asserts
//! what actually happens, so a CI run shows the result on a real runner. The
//! fix commit that follows flips these assertions into the recovery contract.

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

#[tokio::test]
async fn probe_committed_cell_after_plain_host_restart() {
    let root = std::env::temp_dir().join(format!("sp-restart-probe-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);

    let objects_before;
    {
        let host = mk_host(&root);
        host.create_cell(&kv_spec("acct")).await.unwrap();
        kv_put(&host, "acct", "balance", "100").await;
        assert_eq!(kv_get(&host, "acct", "balance").await.unwrap(), "100");
        objects_before = host.store.stats().unwrap().objects;
        host.shutdown().await;
    }

    // Plain restart on the same root. Nothing but Host::start.
    let host = mk_host(&root);
    let after = kv_get(&host, "acct", "balance").await;
    let objects_after = host.store.stats().unwrap().objects;
    println!(
        "RESTART-PROBE durable_objects_before={objects_before} durable_objects_after={objects_after} cell_after_restart={after:?}"
    );
    // The committed snapshot is durable...
    assert!(objects_after >= 1, "committed snapshot must be on disk");
    // ...and the audited behaviour is that the cell itself is not reachable.
    assert!(
        after.is_err(),
        "probe expectation at audited commit: the cell is NOT recovered (got {after:?})"
    );
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}
