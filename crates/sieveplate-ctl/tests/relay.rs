//! Durable outbox + relay, end to end over the real fabric:
//! - a committed send to an unreachable peer is retried by the relay until
//!   the peer returns (at-least-once delivery),
//! - a host restart recovers committed-but-undelivered sends from the
//!   event log (the relay's boot scan) and completes them.

use std::time::Duration;

use sieveplate_core::Port;
use sieveplate_engine::{CapSpec, CellSpec, Host, HostConfig, Isolation};

fn spec(name: &str, template: &str, caps: Vec<CapSpec>, sleep: Option<u64>) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: template.into(),
        caps,
        sleep_after_ms: sleep,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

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

fn mk_link(tag: &str) -> sieveplate_fabric::LinkConfig {
    // unique per call: the two tests run in parallel and both use node-a/b
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("sp-relay-link-{tag}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let identity = sieveplate_fabric::HostIdentity::load_or_create(&dir, tag).unwrap();
    let peers = std::sync::Arc::new(
        sieveplate_fabric::KnownPeers::open(dir.join("known_peers.json")).unwrap(),
    );
    sieveplate_fabric::LinkConfig::new(identity, peers)
}

/// Payload for `builtin:sender`: target port, newline, body (u64 LE).
fn send_payload(target: &str, delta: u64) -> Vec<u8> {
    let mut p = target.as_bytes().to_vec();
    p.push(b'\n');
    p.extend_from_slice(&delta.to_le_bytes());
    p
}

async fn counter_get(host: &Host, host_name: &str) -> Option<u64> {
    let bytes = host
        .fabric
        .call(
            Port::new(host_name, "core", "counter"),
            "get",
            vec![],
            Duration::from_secs(2),
        )
        .await
        .ok()?;
    Some(u64::from_le_bytes(bytes[..8].try_into().unwrap()))
}

async fn wait_counter(host: &Host, host_name: &str, want: u64) {
    let mut last = None;
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        last = counter_get(host, host_name).await;
        if last == Some(want) {
            return;
        }
    }
    panic!("counter on {host_name} never reached {want} (last observed: {last:?})");
}

/// A committed send to an unreachable peer is handed to the relay and
/// completed once the peer returns — the sender's turn never fails, and
/// the message is not lost.
#[tokio::test]
async fn relay_retries_until_the_peer_returns() {
    let root_a = std::env::temp_dir().join(format!("sp-relay-a-{}", std::process::id()));
    let root_b = std::env::temp_dir().join(format!("sp-relay-b-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root_a);
    let _ = std::fs::remove_dir_all(&root_b);

    let host_a = mk_host("node-a", &root_a);
    host_a
        .create_cell(&spec(
            "outbox",
            "builtin:sender",
            vec![CapSpec {
                to: "node-b/core/counter".into(),
                rights: vec!["send".into()],
            }],
            None,
        ))
        .await
        .unwrap();

    // The peer does not exist yet: the turn still commits (delivery
    // problems are not turn failures), and the send goes to the relay.
    host_a
        .fabric
        .call(
            Port::new("node-a", "core", "outbox"),
            "send",
            send_payload("node-b/core/counter", 5),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        host_a.relay.pending_len(),
        1,
        "the rejected send must be pending in the relay"
    );

    // The peer comes up; the relay's retry loop completes the delivery.
    let host_b = mk_host("node-b", &root_b);
    host_b
        .create_cell(&spec("counter", "builtin:counter", vec![], None))
        .await
        .unwrap();
    let link_b = mk_link("node-b");
    let net_b = sieveplate_fabric::serve(host_b.fabric.clone(), "127.0.0.1:0", link_b)
        .await
        .unwrap();
    let link_a = mk_link("node-a");
    sieveplate_fabric::connect_peer(
        &host_a.fabric,
        "node-b",
        &net_b.local_addr.to_string(),
        &link_a,
    )
    .await
    .unwrap();

    wait_counter(&host_b, "node-b", 5).await;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if host_a.relay.pending_len() == 0 {
            break;
        }
    }
    assert_eq!(
        host_a.relay.pending_len(),
        0,
        "the relay must drain once the peer accepts the envelope"
    );

    net_b.shutdown();
    host_a.shutdown().await;
    host_b.shutdown().await;
    let _ = std::fs::remove_dir_all(&root_a);
    let _ = std::fs::remove_dir_all(&root_b);
}

/// A crash after the commit but before delivery loses nothing: on boot the
/// relay rebuilds the pending set from the `turn.ok` outbox records and
/// delivers once the peer is reachable.
#[tokio::test]
async fn relay_recovers_committed_sends_across_host_restart() {
    let root_a = std::env::temp_dir().join(format!("sp-relay-boot-a-{}", std::process::id()));
    let root_b = std::env::temp_dir().join(format!("sp-relay-boot-b-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root_a);
    let _ = std::fs::remove_dir_all(&root_b);

    // Turn commits while the peer is unreachable: durable outbox, no mark.
    {
        let host_a = mk_host("node-a", &root_a);
        host_a
            .create_cell(&spec(
                "outbox",
                "builtin:sender",
                vec![CapSpec {
                    to: "node-b/core/counter".into(),
                    rights: vec!["send".into()],
                }],
                None,
            ))
            .await
            .unwrap();
        host_a
            .fabric
            .call(
                Port::new("node-a", "core", "outbox"),
                "send",
                send_payload("node-b/core/counter", 5),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(host_a.relay.pending_len(), 1);
        host_a.shutdown().await;
    }

    // Restart: the boot scan re-queues the committed send from the log.
    let host_a = mk_host("node-a", &root_a);
    assert_eq!(
        host_a.relay.pending_len(),
        1,
        "boot recovery must re-queue the committed-but-unmarked send"
    );

    // Peer appears; the recovered delivery completes.
    let host_b = mk_host("node-b", &root_b);
    host_b
        .create_cell(&spec("counter", "builtin:counter", vec![], None))
        .await
        .unwrap();
    let link_b = mk_link("node-b");
    let net_b = sieveplate_fabric::serve(host_b.fabric.clone(), "127.0.0.1:0", link_b)
        .await
        .unwrap();
    let link_a = mk_link("node-a");
    sieveplate_fabric::connect_peer(
        &host_a.fabric,
        "node-b",
        &net_b.local_addr.to_string(),
        &link_a,
    )
    .await
    .unwrap();

    wait_counter(&host_b, "node-b", 5).await;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if host_a.relay.pending_len() == 0 {
            break;
        }
    }
    assert_eq!(host_a.relay.pending_len(), 0);

    net_b.shutdown();
    host_a.shutdown().await;
    host_b.shutdown().await;
    let _ = std::fs::remove_dir_all(&root_a);
    let _ = std::fs::remove_dir_all(&root_b);
}
