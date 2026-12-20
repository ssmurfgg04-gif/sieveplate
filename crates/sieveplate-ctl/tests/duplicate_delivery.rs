//! Duplicate delivery of a relayed send is applied once, including across a
//! host restart (the idempotency key rides in `turn.ok`).

use std::time::Duration;

use sieveplate_core::{Envelope, Port, Route as _};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};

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

fn add(key: Option<&str>) -> Envelope {
    let mut e = Envelope::new(
        Port::new("node-a", "core", "ctr"),
        "add",
        5u64.to_le_bytes().to_vec(),
    );
    e.dedup = key.map(str::to_string);
    e
}

async fn get(host: &Host) -> u64 {
    let b = host
        .fabric
        .call(
            Port::new("node-a", "core", "ctr"),
            "get",
            vec![],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

#[tokio::test]
async fn keyed_send_is_applied_once_even_across_restart() {
    let root = std::env::temp_dir().join(format!("sp-dup-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    {
        let host = mk_host(&root);
        host.create_cell(&CellSpec {
            name: "ctr".into(),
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
        host.fabric.deliver(add(Some("k1"))).await.unwrap();
        host.fabric.deliver(add(Some("k1"))).await.unwrap(); // duplicate
        assert_eq!(get(&host).await, 5, "duplicate must not be re-applied");
        // Unkeyed sends are never deduplicated (they have no identity).
        host.fabric.deliver(add(None)).await.unwrap();
        host.fabric.deliver(add(None)).await.unwrap();
        assert_eq!(get(&host).await, 15);
        host.shutdown().await;
    }
    let host = mk_host(&root);
    host.recover_cells().await.unwrap();
    // The relay redelivering after the crash window: still dropped.
    host.fabric.deliver(add(Some("k1"))).await.unwrap();
    assert_eq!(get(&host).await, 15);
    // A new key is a new message.
    host.fabric.deliver(add(Some("k2"))).await.unwrap();
    assert_eq!(get(&host).await, 20);
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}
