//! Cell relocation end to end: export (state + caps + policy, fsynced) →
//! import with hash verification → destroy on the source. The migrated
//! cell keeps its state AND its capability table.

use std::time::Duration;

use sieveplate_core::Port;
use sieveplate_engine::migration::relocate_cell;
use sieveplate_engine::{CapSpec, CellSpec, Host, HostConfig, Isolation};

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

/// The relocated cell is a `builtin:sender` holding a SEND capability for
/// the counter on node-b — proving caps travel with the cell — and a send
/// counter in its state — proving state travels too.
fn sender_spec() -> CellSpec {
    CellSpec {
        name: "worker".into(),
        vat: "core".into(),
        template: "builtin:sender".into(),
        caps: vec![CapSpec {
            to: "node-b/core/counter".into(),
            rights: vec!["send".into()],
        }],
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn counter_spec() -> CellSpec {
    CellSpec {
        name: "counter".into(),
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

#[tokio::test]
async fn relocation_moves_state_caps_and_audit_between_hosts() {
    let root_a = std::env::temp_dir().join(format!("sp-mig-a-{}", std::process::id()));
    let root_b = std::env::temp_dir().join(format!("sp-mig-b-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root_a);
    let _ = std::fs::remove_dir_all(&root_b);

    let host_a = mk_host("node-a", &root_a);
    let host_b = mk_host("node-b", &root_b);
    host_a.create_cell(&sender_spec()).await.unwrap();
    host_b.create_cell(&counter_spec()).await.unwrap();

    // Work phase on the source host: one send committed (state sent = 1).
    // Delivery to node-b/core/counter fails (no link) and is relayed —
    // irrelevant here; the point is the sender's own durable state.
    host_a
        .fabric
        .call(
            Port::new("node-a", "core", "worker"),
            "send",
            {
                let mut p = b"node-b/core/counter".to_vec();
                p.push(b'\n');
                p.extend_from_slice(&5u64.to_le_bytes());
                p
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();

    // Relocate node-a/core/worker → node-b/core/worker.
    let hash = relocate_cell(&host_a, "core", "worker", &host_b, None)
        .await
        .unwrap();

    // The source copy is gone.
    assert!(host_a
        .fabric
        .call(
            Port::new("node-a", "core", "worker"),
            "sent",
            vec![],
            Duration::from_secs(2),
        )
        .await
        .is_err());

    // The target copy carries the migrated state (sent == 1) AND the
    // migrated capability: it can still send to node-b/core/counter.
    let sent = host_b
        .fabric
        .call(
            Port::new("node-b", "core", "worker"),
            "sent",
            vec![],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(u64::from_le_bytes(sent[..8].try_into().unwrap()), 1);

    // Link node-b internally: the migrated sender talks to the local
    // counter through its TRAVELED capability (self-hosted target now).
    // Re-grant nothing — the cap table arrived with the cell.
    host_b
        .fabric
        .call(
            Port::new("node-b", "core", "worker"),
            "send",
            {
                let mut p = b"node-b/core/counter".to_vec();
                p.push(b'\n');
                p.extend_from_slice(&5u64.to_le_bytes());
                p
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();

    // The counter received the migrated cell's send through its traveled
    // capability. (The pre-migration send is pending on the source host's
    // relay and dies with it — this host never linked to node-a, by
    // design: the migration test isolates the cap+state transfer.)
    let mut got = 0u64;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Ok(bytes) = host_b
            .fabric
            .call(
                Port::new("node-b", "core", "counter"),
                "get",
                vec![],
                Duration::from_secs(2),
            )
            .await
        {
            got = u64::from_le_bytes(bytes[..8].try_into().unwrap());
            if got == 5 {
                break;
            }
        }
    }
    assert_eq!(
        got, 5,
        "the migrated cell's send must have landed through its traveled cap"
    );

    // Audit: both hosts recorded the migration, and the hash matches.
    let recs_a = host_a.log.records().unwrap();
    let recs_b = host_b.log.records().unwrap();
    assert!(recs_a
        .iter()
        .any(|r| r.kind == "cell.destroy"
            && r.attrs.iter().any(|(k, v)| k == "cell" && v == "worker")));
    assert!(recs_b
        .iter()
        .any(|r| r.kind == "cell.migrate_in"
            && r.attrs.iter().any(|(k, v)| k == "hash" && *v == hash)));

    host_a.shutdown().await;
    host_b.shutdown().await;
    let _ = std::fs::remove_dir_all(&root_a);
    let _ = std::fs::remove_dir_all(&root_b);
}
