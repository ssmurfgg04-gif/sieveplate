//! TCP link latency and throughput regressions (found by the actor
//! comparison in `comparisons/actors`):
//!
//! - links did not set TCP_NODELAY and wrote each frame as two small
//!   writes, so Nagle + delayed ACK stalled every cross-host request/reply
//!   by ~40 ms per direction (~88 ms per call on Linux);
//! - every frame cost two writes + a flush; the writer now seals queued
//!   frames into one write (about 2x one-way throughput between two
//!   processes), which must keep every frame intact and in order.
//!
//! Two real hosts over a real localhost TCP link (sealed SIEVE1 frames).

use std::sync::Arc;
use std::time::{Duration, Instant};

use sieveplate_core::{Envelope, Port, Route};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use sieveplate_fabric::{connect_peer, serve, HostIdentity, KnownPeers, LinkConfig};

fn spec(name: &str, template: &str) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: template.into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: false,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn mk_link(tag: &str) -> LinkConfig {
    let dir = std::env::temp_dir().join(format!("sp-lat-link-{tag}-{}", std::process::id()));
    let identity = HostIdentity::load_or_create(&dir, tag).unwrap();
    let peers = Arc::new(KnownPeers::open(dir.join("known_peers.json")).unwrap());
    LinkConfig::new(identity, peers)
}

async fn boot(tag: &str) -> (Host, sieveplate_fabric::Network) {
    let root = std::env::temp_dir().join(format!("sp-lat-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let host = Host::start(
        HostConfig {
            host: tag.into(),
            vats: vec!["core".into()],
            mailbox_capacity: 4096,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        &root,
    )
    .unwrap();
    host.create_cell(&spec("echo", "builtin:echo"))
        .await
        .unwrap();
    host.create_cell(&spec("counter", "builtin:counter"))
        .await
        .unwrap();
    let net = serve(host.fabric.clone(), "127.0.0.1:0", mk_link(tag))
        .await
        .unwrap();
    (host, net)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_host_calls_are_not_stalled_by_nagle() {
    let (a, _na) = boot("lat-a").await;
    let (_b, nb) = boot("lat-b").await;
    connect_peer(
        &a.fabric,
        "lat-b",
        &nb.local_addr.to_string(),
        &mk_link("lat-a"),
    )
    .await
    .unwrap();
    let echo = Port::new("lat-b", "core", "echo");
    // Warm the link and the reply route.
    for _ in 0..5 {
        a.fabric
            .call(echo.clone(), "echo", b"w".to_vec(), Duration::from_secs(10))
            .await
            .unwrap();
    }
    let n = 200;
    let t = Instant::now();
    for i in 0..n {
        let r = a
            .fabric
            .call(
                echo.clone(),
                "echo",
                format!("{i}").into_bytes(),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
        assert_eq!(r, format!("{i}").into_bytes());
    }
    let per_call = t.elapsed() / n;
    // ~88 ms per call before the fix, well under 1 ms after it. 20 ms
    // leaves a wide margin for slow CI machines.
    assert!(
        per_call < Duration::from_millis(20),
        "cross-host call took {per_call:?} on average"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_way_burst_is_batched() {
    let (a, _na) = boot("burst-a").await;
    let (_b, nb) = boot("burst-b").await;
    connect_peer(
        &a.fabric,
        "burst-b",
        &nb.local_addr.to_string(),
        &mk_link("burst-a"),
    )
    .await
    .unwrap();
    let counter = Port::new("burst-b", "core", "counter");
    a.fabric
        .call(counter.clone(), "get", vec![], Duration::from_secs(10))
        .await
        .unwrap();
    let n = 5_000u64;
    let t = Instant::now();
    for _ in 0..n {
        a.fabric
            .deliver(Envelope::new(counter.clone(), "add", vec![]))
            .await
            .unwrap();
    }
    // Same link, same vat: the read is handled after every increment.
    let v = a
        .fabric
        .call(counter.clone(), "get", vec![], Duration::from_secs(60))
        .await
        .unwrap();
    let el = t.elapsed();
    let got = u64::from_le_bytes(v[..8].try_into().unwrap());
    assert_eq!(
        got, n,
        "every one-way increment arrived, in order before the read"
    );
    // Ordering and completeness are the point. The bound is loose because
    // CI runs tests unoptimized (sealing is slow there); it only catches a
    // writer that stalls per frame (5,000 x 40 ms would be minutes).
    assert!(
        el < Duration::from_secs(60),
        "{n} one-way sends took {el:?}"
    );
}
