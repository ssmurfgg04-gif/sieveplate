//! ClusterNode + ObjectTier with a `QuorumStore` (3 fs buckets) as the
//! bucket: one bucket failing does not stop durable acks or takeover; a
//! majority failing stops acks cleanly (errors, never a false ack).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sieveplate_engine::{
    restore_host_from_bucket, CellSpec, ClusterNode, DurabilityTier, Host, HostConfig, Isolation,
    ObjectTier,
};
use sieveplate_store::{FaultMode, FaultyBucket, FsBucket, LeaseConfig, ObjectStore, QuorumStore};

fn tmp(tag: &str) -> std::path::PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!(
        "sp-qcl-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn kv(name: &str) -> CellSpec {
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
        audit: Default::default(),
    }
}

fn host(name: &str, root: &std::path::Path) -> Arc<Host> {
    Arc::new(
        Host::start(
            HostConfig {
                host: name.into(),
                vats: vec!["core".into()],
                mailbox_capacity: 1024,
                worker_exe: None,
                drain_on_shutdown: true,
                max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
            },
            root,
        )
        .unwrap(),
    )
}

fn lease() -> LeaseConfig {
    LeaseConfig {
        ttl: Duration::from_millis(1500),
        loss_hold: Duration::from_millis(200),
        safety_margin: Duration::from_millis(50),
    }
}

/// Three fs buckets; each node gets its own fault wrappers (so a bucket can
/// be down for one node only = partition), all over the same directories.
struct Buckets {
    dirs: Vec<std::path::PathBuf>,
}

impl Buckets {
    fn new(tag: &str) -> Self {
        Self {
            dirs: (0..3).map(|i| tmp(&format!("{tag}-b{i}"))).collect(),
        }
    }
    fn view(&self, seed: u64) -> (Arc<dyn ObjectStore>, Vec<Arc<FaultyBucket>>) {
        let w: Vec<Arc<FaultyBucket>> = self
            .dirs
            .iter()
            .enumerate()
            .map(|(i, d)| {
                Arc::new(FaultyBucket::new(
                    Arc::new(FsBucket::open(d).unwrap()),
                    seed + i as u64,
                ))
            })
            .collect();
        let q = QuorumStore::new(
            w.iter()
                .map(|x| x.clone() as Arc<dyn ObjectStore>)
                .collect(),
        )
        .unwrap();
        (Arc::new(q), w)
    }
}

async fn put(n: &ClusterNode, cell: &str, v: &str) {
    n.call(
        "core",
        cell,
        "put",
        serde_json::to_vec(&serde_json::json!({"k": "k", "v": v})).unwrap(),
    )
    .await
    .unwrap();
}

async fn get(n: &ClusterNode, cell: &str) -> String {
    String::from_utf8_lossy(&n.call("core", cell, "get", b"k".to_vec()).await.unwrap()).to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_bucket_down_durable_acks_and_takeover_continue() {
    let bs = Buckets::new("takeover");
    let (qa, wa) = bs.view(1);
    let (qb, wb) = bs.view(100);
    let a = Arc::new(ClusterNode::new(host("hA", &tmp("ha")), qa, lease()));
    let b = ClusterNode::new(host("hB", &tmp("hb")), qb, lease());
    a.create(&kv("c")).await.unwrap();
    // A renews like a live owner: the ten puts and checkpoints below (with
    // a bucket timing out) can outlast one 1.5 s lease on a slow runner,
    // and the test is about takeover after a crash, not lease expiry
    // while A is alive. The renewal stops when A crashes.
    let _renew_a = a.start_renewal();
    // Bucket 0 dies for everyone mid-run.
    let mut acked = String::new();
    for i in 0..10 {
        if i == 4 {
            wa[0].set_mode(FaultMode::Down);
            wb[0].set_mode(FaultMode::Down);
        }
        let v = format!("v{i}");
        put(&a, "c", &v).await;
        a.checkpoint("core", "c").await.unwrap(); // durable ack
        acked = v;
    }
    // A crashes without releasing. For B, bucket 0 comes back and bucket 2
    // fails instead: still a single (minority) failure.
    wb[0].set_mode(FaultMode::Up);
    wb[2].set_mode(FaultMode::Down);
    a.crash().await;
    let t = std::time::Instant::now();
    loop {
        match b.adopt("core", "c", Some(Duration::from_secs(10))).await {
            Ok(_) => break,
            Err(e) if t.elapsed() < Duration::from_secs(20) => {
                eprintln!("adopt retry: {e}");
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            Err(e) => panic!("takeover failed: {e}"),
        }
    }
    assert_eq!(get(&b, "c").await, acked, "last durable ack survives");
    // The tier on B keeps acking with one bucket down.
    put(&b, "c", "after").await;
    b.checkpoint("core", "c").await.unwrap();
    b.host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn majority_down_never_acks_and_restore_sees_only_acked() {
    let bs = Buckets::new("major");
    let (q, w) = bs.view(7);
    let h = host("hM", &tmp("hm"));
    h.create_cell(&kv("m")).await.unwrap();
    let tier = ObjectTier::new(q.clone(), DurabilityTier::Durable);
    let port = sieveplate_core::Port::new("hM", "core", "m");
    let call = |v: &str| {
        h.fabric.call(
            port.clone(),
            "put",
            serde_json::to_vec(&serde_json::json!({"k":"k","v":v})).unwrap(),
            Duration::from_secs(5),
        )
    };
    call("acked").await.unwrap();
    tier.checkpoint_cell(&h, "core", "m", 1).await.unwrap();
    w[0].set_mode(FaultMode::Down);
    w[2].set_mode(FaultMode::Down);
    call("not-acked").await.unwrap();
    assert!(
        tier.checkpoint_cell(&h, "core", "m", 1).await.is_err(),
        "majority down: durable tier must fail, not ack"
    );
    for x in &w {
        x.set_mode(FaultMode::Up);
    }
    h.shutdown().await;
    // Restore onto an empty host from the quorum bucket: the acked value.
    let (q2, _) = bs.view(9);
    let h2 = host("hM", &tmp("hm2"));
    let ids = restore_host_from_bucket(&h2, q2, None).await.unwrap();
    assert_eq!(ids, vec!["core/m".to_string()]);
    let v = h2
        .fabric
        .call(port.clone(), "get", b"k".to_vec(), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(v, b"acked");
    h2.shutdown().await;
}
