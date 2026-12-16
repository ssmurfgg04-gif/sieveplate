//! Durable timers end to end: fire through the fabric, remove only after
//! acceptance, survive restarts (boot re-arm), and respect the
//! idempotency key.

use std::time::Duration;

use sieveplate_core::Port;
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};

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

fn counter_spec() -> CellSpec {
    CellSpec {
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
    }
}

async fn count(host: &Host) -> u64 {
    let bytes = host
        .fabric
        .call(
            Port::new("node-a", "core", "ctr"),
            "get",
            vec![],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    u64::from_le_bytes(bytes[..8].try_into().unwrap())
}

async fn wait_count(host: &Host, want: u64) {
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if count(host).await == want {
            return;
        }
    }
    panic!("counter never reached {want} (last: {})", count(host).await);
}

/// A scheduled timer fires its payload into the target cell, is removed
/// from the durable queue only after the fabric accepts, and re-scheduling
/// the same idempotency key with the same payload is a no-op.
#[tokio::test]
async fn durable_timer_fires_and_is_removed() {
    let root = std::env::temp_dir().join(format!("sp-timer-fire-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let host = mk_host("node-a", &root);
    host.create_cell(&counter_spec()).await.unwrap();

    // One deadline computed once: two schedule calls milliseconds apart
    // must still count as the same intent (the semantic comparison
    // ignores the generated id), and a shared deadline keeps the test
    // free of now_ms() straddling between the calls.
    let deadline = sieveplate_core::now_ms() + 2000;
    let mk = |id: &str| sieveplate_core::DurableTimer {
        id: id.to_string(),
        deadline_ms: deadline,
        target: "node-a/core/ctr".into(),
        kind: "add".into(),
        payload: 7u64.to_le_bytes().to_vec(),
        idempotency_key: "renew-1".into(),
        firing_epoch: 0,
    };
    host.schedule_timer(mk("tm-a")).unwrap();
    host.schedule_timer(mk("tm-b")).unwrap();
    assert_eq!(host.timer_service.pending(), 1);

    wait_count(&host, 7).await;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if host.timer_service.pending() == 0 {
            break;
        }
    }
    assert_eq!(
        host.timer_service.pending(),
        0,
        "fired timers must leave the durable queue"
    );

    // The firing is audited, and the removal is durable (fresh queue read).
    let recs = host.log.records().unwrap();
    assert!(recs
        .iter()
        .any(|r| r.kind == "timer.fired"
            && r.attrs.iter().any(|(k, v)| k == "key" && v == "renew-1")));
    assert!(host.due_timers(0).is_empty());

    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

/// A timer scheduled before a restart fires after it: the durable queue
/// re-arms on boot, and firing still lands exactly once per epoch (the
/// counter sees the delta once — a second refire would make it 14).
#[tokio::test]
async fn timer_survives_restart_and_refires() {
    let root = std::env::temp_dir().join(format!("sp-timer-restart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    {
        let host = mk_host("node-a", &root);
        host.create_cell(&counter_spec()).await.unwrap();
        // Deadline beyond the shutdown, so only the restarted host can
        // fire it. The counter cell itself is NOT recreated on restart —
        // the timer envelope arrives for a cell that exists again only
        // once recreated; schedule against a cell we recreate below.
        host.schedule_timer_after(
            "renew-restart",
            1500,
            "node-a/core/ctr",
            "add",
            7u64.to_le_bytes().to_vec(),
        )
        .unwrap();
        assert_eq!(host.timer_service.pending(), 1);
        host.shutdown().await;
    }

    let host = mk_host("node-a", &root);
    // Boot re-arm: the queue was reloaded from disk.
    assert_eq!(
        host.timer_service.pending(),
        1,
        "the timer must survive the restart"
    );
    host.create_cell(&counter_spec()).await.unwrap();
    wait_count(&host, 7).await;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if host.timer_service.pending() == 0 {
            break;
        }
    }
    assert_eq!(host.timer_service.pending(), 0);
    assert_eq!(
        count(&host).await,
        7,
        "a refire after the first delivery would double the delta"
    );

    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}
