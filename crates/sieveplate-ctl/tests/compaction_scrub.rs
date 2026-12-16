//! Safe log compaction and store scrub, end to end:
//! - compaction with a pending (unacked) relay send keeps that send: after
//!   a restart the relay re-queues it and it is delivered;
//! - recover_cells after compaction recovers every cell (from the
//!   checkpoint; their `cell.spec` records were compacted away);
//! - a requested boundary past the latest checkpoint is clamped;
//! - `sieve store scrub` / `Host::scrub_now` detect a flipped byte.

use std::path::Path;
use std::time::Duration;

use sieveplate_core::Port;
use sieveplate_engine::{CapSpec, CellSpec, Host, HostConfig, Isolation};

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

fn mk_host(host: &str, root: &Path) -> Host {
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
    let dir = std::env::temp_dir().join(format!("sp-cmp-link-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let identity = sieveplate_fabric::HostIdentity::load_or_create(&dir, tag).unwrap();
    let peers = std::sync::Arc::new(
        sieveplate_fabric::KnownPeers::open(dir.join("known_peers.json")).unwrap(),
    );
    sieveplate_fabric::LinkConfig::new(identity, peers)
}

fn send_payload(target: &str, delta: u64) -> Vec<u8> {
    let mut p = target.as_bytes().to_vec();
    p.push(b'\n');
    p.extend_from_slice(&delta.to_le_bytes());
    p
}

async fn add(host: &Host, h: &str, cell: &str, d: u64) {
    host.fabric
        .call(
            Port::new(h, "core", cell),
            "add",
            d.to_le_bytes().to_vec(),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
}

async fn get(host: &Host, h: &str, cell: &str) -> Option<u64> {
    let b = host
        .fabric
        .call(
            Port::new(h, "core", cell),
            "get",
            vec![],
            Duration::from_secs(5),
        )
        .await
        .ok()?;
    Some(u64::from_le_bytes(b[..8].try_into().unwrap()))
}

/// Push the log past two 16 MiB segment rotations so there is something
/// to compact.
fn pad_log(host: &Host) {
    let pad = "p".repeat(1 << 20);
    for i in 0..36 {
        host.log
            .append(
                "test.pad",
                vec![("i".into(), i.to_string()), ("pad".into(), pad.clone())],
            )
            .unwrap();
    }
    host.log.flush().unwrap();
}

#[tokio::test]
async fn compaction_keeps_pending_relay_sends_and_cells_recover() {
    let root_a = std::env::temp_dir().join(format!("sp-cmp-a-{}", std::process::id()));
    let root_b = std::env::temp_dir().join(format!("sp-cmp-b-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root_a);
    let _ = std::fs::remove_dir_all(&root_b);

    let send_seq;
    {
        let host_a = mk_host("node-a", &root_a);
        for i in 0..5u64 {
            let name = format!("c{i}");
            host_a
                .create_cell(&spec(&name, "builtin:counter", vec![]))
                .await
                .unwrap();
            add(&host_a, "node-a", &name, 10 + i).await;
        }
        // History the compaction should reclaim (cell.spec records included).
        pad_log(&host_a);
        host_a
            .create_cell(&spec(
                "outbox",
                "builtin:sender",
                vec![CapSpec {
                    to: "node-b/core/counter".into(),
                    rights: vec!["send".into()],
                }],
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
        assert_eq!(host_a.relay.pending_len(), 1, "send must be pending");
        // a later turn so the c0 snapshot pointer post-dates the padding
        add(&host_a, "node-a", "c0", 100).await;

        send_seq = host_a
            .log
            .records()
            .unwrap()
            .iter()
            .find(|r| {
                r.kind == "turn.ok"
                    && r.attrs.iter().any(|(k, _)| k == "outbox")
                    && r.attrs.iter().any(|(k, v)| k == "cell" && v == "outbox")
            })
            .map(|r| r.seq)
            .expect("outbox turn.ok");

        let rep = host_a.compact_log(u64::MAX).unwrap();
        assert!(rep.plan.clamped());
        assert_eq!(rep.plan.keep_from_seq, send_seq, "{rep:?}");
        assert!(
            rep.plan.reason().contains("unacked relay send"),
            "binding reason: {}",
            rep.plan.reason()
        );
        assert!(
            rep.segments_deleted >= 1,
            "padding segments reclaimed: {rep:?}"
        );
        let recs = host_a.log.records().unwrap();
        assert!(recs[0].seq > 1 && recs[0].seq <= send_seq);
        assert!(
            !recs
                .iter()
                .any(|r| r.kind == "cell.spec" && r.attrs.iter().any(|(_, v)| v == "c1")),
            "c1's spec record was compacted away (recovery must use the checkpoint)"
        );
        host_a.log.verify().unwrap();
        host_a.shutdown().await;
    }

    // Restart: the pending send survived compaction, every cell recovers.
    let host_a = mk_host("node-a", &root_a);
    assert_eq!(
        host_a.relay.pending_len(),
        1,
        "compaction must not lose the unacked send"
    );
    let report = host_a.recover_cells().await.unwrap();
    assert!(report.is_clean(), "{report:?}");
    let mut present: Vec<String> = report.present().cloned().collect();
    present.sort();
    assert_eq!(
        present,
        vec![
            "core/c0",
            "core/c1",
            "core/c2",
            "core/c3",
            "core/c4",
            "core/outbox"
        ]
    );
    assert_eq!(get(&host_a, "node-a", "c0").await, Some(110));
    for i in 1..5u64 {
        assert_eq!(get(&host_a, "node-a", &format!("c{i}")).await, Some(10 + i));
    }

    // The peer appears: the preserved send is delivered.
    let host_b = mk_host("node-b", &root_b);
    host_b
        .create_cell(&spec("counter", "builtin:counter", vec![]))
        .await
        .unwrap();
    let net_b = sieveplate_fabric::serve(host_b.fabric.clone(), "127.0.0.1:0", mk_link("node-b"))
        .await
        .unwrap();
    sieveplate_fabric::connect_peer(
        &host_a.fabric,
        "node-b",
        &net_b.local_addr.to_string(),
        &mk_link("node-a"),
    )
    .await
    .unwrap();
    let mut got = None;
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        got = get(&host_b, "node-b", "counter").await;
        if got == Some(5) {
            break;
        }
    }
    assert_eq!(got, Some(5));

    // Once acked, a second compaction is bound only by its checkpoint.
    for _ in 0..50 {
        if host_a.relay.pending_len() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let rep = host_a.compact_log(u64::MAX).unwrap();
    assert!(
        rep.plan.reason().contains("checkpoint"),
        "{}",
        rep.plan.reason()
    );

    net_b.shutdown();
    host_a.shutdown().await;
    host_b.shutdown().await;
    let _ = std::fs::remove_dir_all(&root_a);
    let _ = std::fs::remove_dir_all(&root_b);
}

#[tokio::test]
async fn requested_seq_past_checkpoint_is_clamped() {
    let root = std::env::temp_dir().join(format!("sp-cmp-clamp-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let host = mk_host("node-c", &root);
    host.create_cell(&spec("k", "builtin:counter", vec![]))
        .await
        .unwrap();
    add(&host, "node-c", "k", 7).await;
    pad_log(&host);

    // A boundary below every limit is honoured as is.
    let rep = host.compact_log(3).unwrap();
    assert!(!rep.plan.clamped(), "{rep:?}");
    assert_eq!(rep.plan.keep_from_seq, 3);

    let past = host.log.len().unwrap() + 1000;
    let rep = host.compact_log(past).unwrap();
    assert!(rep.plan.clamped());
    assert_eq!(Some(rep.plan.keep_from_seq), rep.plan.checkpoint_seq);
    assert!(
        rep.plan.reason().contains("cells.checkpoint"),
        "{}",
        rep.plan.reason()
    );
    assert!(rep.segments_deleted >= 1);
    host.shutdown().await;
    drop(host);

    // Recovery from the compacted log works and the state is intact.
    let host = mk_host("node-c", &root);
    let r = host.recover_cells().await.unwrap();
    assert!(r.is_clean() && r.present().count() == 1, "{r:?}");
    assert_eq!(get(&host, "node-c", "k").await, Some(7));
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn auto_compaction_trigger_runs_once_above_threshold() {
    let root = std::env::temp_dir().join(format!("sp-autocompact-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let host = mk_host("node-ac", &root);
    host.create_cell(&spec("k", "builtin:counter", vec![]))
        .await
        .unwrap();
    add(&host, "node-ac", "k", 3).await;
    host.event_log().flush().unwrap();
    assert!(host.event_log().total_bytes() > 0);
    assert!(
        host.maybe_auto_compact_once(0),
        "threshold 0 must trigger a compaction pass"
    );
    host.start_auto_compaction(std::time::Duration::from_millis(50), 0);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    host.stop_auto_compaction();
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn scrub_detects_a_flipped_byte() {
    let root = std::env::temp_dir().join(format!("sp-scrub-e2e-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let snap;
    {
        let host = mk_host("node-s", &root);
        host.create_cell(&spec("k", "builtin:counter", vec![]))
            .await
            .unwrap();
        add(&host, "node-s", "k", 3).await;
        let clean = host.scrub_now(&Default::default()).unwrap();
        assert!(clean.is_clean() && clean.checked > 0, "{clean:?}");
        snap = host.cell_table().unwrap().cells["core/k"]
            .snap
            .clone()
            .unwrap();
        // background scrubber starts and stops cleanly with the host
        host.start_scrubber(sieveplate_engine::ScrubConfig {
            interval_s: 1,
            bytes_per_sec: 1 << 20,
            quarantine: false,
        });
        host.shutdown().await;
    }
    // Flip one byte of the cell's snapshot object (cold bitrot).
    let p = root
        .join("objects/objects")
        .join(&snap[..2])
        .join(&snap[2..]);
    let mut bytes = std::fs::read(&p).unwrap();
    bytes[0] ^= 0x01;
    let mut perm = std::fs::metadata(&p).unwrap().permissions();
    #[allow(clippy::permissions_set_readonly_false)]
    perm.set_readonly(false);
    std::fs::set_permissions(&p, perm).unwrap();
    std::fs::write(&p, &bytes).unwrap();

    let exe = env!("CARGO_BIN_EXE_sieve");
    let out = std::process::Command::new(exe)
        .args(["store", "scrub", "--root", root.to_str().unwrap()])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        !out.status.success(),
        "scrub must exit nonzero on corruption: {stdout}"
    );
    assert!(stdout.contains(&format!("CORRUPT {snap}")), "{stdout}");

    let out = std::process::Command::new(exe)
        .args([
            "store",
            "scrub",
            "--quarantine",
            "--root",
            root.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(root.join("objects/quarantine").join(&snap).exists());
    let _ = std::fs::remove_dir_all(&root);
}
