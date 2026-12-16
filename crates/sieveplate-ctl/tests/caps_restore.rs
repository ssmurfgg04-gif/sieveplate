//! Capabilities survive snapshot → destroy → restore, and host restart.
//!
//! History: `Host::restore_cell` injected the restored cell with an EMPTY
//! capability table (and logged an empty one in its spec record), so a
//! cell restored from a snapshot hash lost every grant — and kept losing
//! them across restarts, since recovery replays that spec.

use std::time::Duration;

use sieveplate_core::Port;
use sieveplate_engine::{CapSpec, CellSpec, Host, HostConfig, Isolation};

const H: &str = "capr";

fn spec(name: &str, template: &str, caps: Vec<CapSpec>) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: template.into(),
        caps,
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn mk_host(root: &std::path::Path) -> Host {
    Host::start(HostConfig::named(H), root).unwrap()
}

fn send_payload(target: &str, n: u64) -> Vec<u8> {
    let mut p = format!("{target}\n").into_bytes();
    p.extend_from_slice(&n.to_le_bytes());
    p
}

async fn send_via(host: &Host, target: &str, n: u64) -> Result<(), String> {
    host.fabric
        .call(
            Port::new(H, "core", "fwd"),
            "send",
            send_payload(target, n),
            Duration::from_secs(5),
        )
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

async fn count(host: &Host, cell: &str) -> u64 {
    let b = host
        .fabric
        .call(
            Port::new(H, "core", cell),
            "get",
            vec![],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

async fn wait_count(host: &Host, cell: &str, want: u64) {
    for _ in 0..100 {
        if count(host, cell).await == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(count(host, cell).await, want, "counter {cell}");
}

#[tokio::test]
async fn caps_survive_snapshot_destroy_restore_and_restart() {
    let root = std::env::temp_dir().join(format!("sp-caps-restore-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let caps = vec![
        CapSpec {
            to: format!("{H}/core/c1"),
            rights: vec!["send".into()],
        },
        CapSpec {
            to: format!("{H}/core/c2"),
            rights: vec!["send".into()],
        },
    ];
    let c1 = format!("{H}/core/c1");
    let c2 = format!("{H}/core/c2");
    let c3 = format!("{H}/core/c3");
    {
        let host = mk_host(&root);
        for c in ["c1", "c2", "c3"] {
            host.create_cell(&spec(c, "builtin:counter", vec![]))
                .await
                .unwrap();
        }
        host.create_cell(&spec("fwd", "builtin:sender", caps.clone()))
            .await
            .unwrap();
        send_via(&host, &c1, 1).await.unwrap();
        send_via(&host, &c2, 1).await.unwrap();
        wait_count(&host, "c1", 1).await;
        wait_count(&host, "c2", 1).await;
        // Control: no cap for c3 → denied.
        assert!(send_via(&host, &c3, 1).await.is_err());

        let snap = host.snapshot_cell("core", "fwd").await.unwrap();
        host.destroy_cell("core", "fwd").await.unwrap();
        host.restore_cell("core", "fwd", "builtin:sender", &snap, true)
            .await
            .unwrap();

        // Both grants are back and usable.
        send_via(&host, &c1, 10).await.unwrap();
        send_via(&host, &c2, 10).await.unwrap();
        wait_count(&host, "c1", 11).await;
        wait_count(&host, "c2", 11).await;
        assert!(
            send_via(&host, &c3, 1).await.is_err(),
            "restore must not widen authority"
        );
        host.shutdown().await;
    }
    // Host restart: recover_cells rebuilds the restored cell with its caps.
    {
        let host = mk_host(&root);
        let rep = host.recover_cells().await.unwrap();
        assert!(rep.failed.is_empty(), "{:?}", rep.failed);
        send_via(&host, &c1, 100).await.unwrap();
        send_via(&host, &c2, 100).await.unwrap();
        wait_count(&host, "c1", 111).await;
        wait_count(&host, "c2", 111).await;
        assert!(send_via(&host, &c3, 1).await.is_err());

        // Restore from the hash after the restart (cell table replayed
        // from the log, original cell destroyed again first).
        let snap = host.snapshot_cell("core", "fwd").await.unwrap();
        host.destroy_cell("core", "fwd").await.unwrap();
        host.restore_cell("core", "fwd", "builtin:sender", &snap, true)
            .await
            .unwrap();
        send_via(&host, &c2, 1000).await.unwrap();
        wait_count(&host, "c2", 1111).await;
        host.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}
