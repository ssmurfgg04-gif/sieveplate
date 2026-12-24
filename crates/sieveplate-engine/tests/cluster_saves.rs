//! Durable calls of a cluster node: saved in batches, acknowledged by the
//! bucket or by a second machine, and never lost once acknowledged.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sieveplate_engine::{
    restore_host_from_bucket, CellSpec, ClusterNode, Host, HostConfig, Isolation, SaveAck,
    SaveOptions,
};
use sieveplate_store::{FaultMode, FaultyBucket, FsBucket, LeaseConfig, MemBucket, ObjectStore};

fn tmp(tag: &str) -> std::path::PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!(
        "sp-saves-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn counter(name: &str) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: "builtin:counter".into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: false,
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
                drain_on_shutdown: false,
                max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
            },
            root,
        )
        .unwrap(),
    )
}

fn cfg() -> LeaseConfig {
    LeaseConfig {
        ttl: Duration::from_millis(900),
        loss_hold: Duration::from_millis(300),
        safety_margin: Duration::from_millis(90),
    }
}

/// A node that takes others' saves and has its own acknowledged by another.
fn second_machine(
    name: &str,
    b: &Arc<dyn ObjectStore>,
    root: &std::path::Path,
    change: impl FnOnce(&mut SaveOptions),
) -> Arc<ClusterNode> {
    let mut o = SaveOptions::default();
    o.ack = SaveAck::SecondMachine;
    o.listen = Some("127.0.0.1:0".into());
    // The tests decide when the bucket gets anything.
    o.upload_every = Duration::from_secs(3600);
    change(&mut o);
    Arc::new(ClusterNode::with_saving(host(name, root), b.clone(), cfg(), o).unwrap())
}

fn run(n: &Arc<ClusterNode>) {
    // Both end with the node (they hold it weakly).
    n.start_renewal();
    n.start_failover("", Duration::from_millis(50), 16);
}

async fn add(n: &ClusterNode, cell: &str) -> Result<(), String> {
    n.call_durable("core", cell, "add", 1u64.to_le_bytes().to_vec())
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

async fn read(n: &ClusterNode, cell: &str) -> Option<u64> {
    let b = n.call("core", cell, "get", vec![]).await.ok()?;
    Some(u64::from_le_bytes(b[..8].try_into().unwrap()))
}

async fn read_anywhere(nodes: &[&Arc<ClusterNode>], cell: &str, limit: Duration) -> Option<u64> {
    let t = Instant::now();
    while t.elapsed() < limit {
        for n in nodes {
            if let Some(v) = read(n, cell).await {
                return Some(v);
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    None
}

/// Wait until `n`'s saves are acknowledged by a second machine.
async fn until_replicated(n: &Arc<ClusterNode>, cell: &str) -> u64 {
    let t = Instant::now();
    let mut done = 0;
    while n.save_stats().second_machine == 0 {
        add(n, cell).await.unwrap();
        done += 1;
        assert!(t.elapsed() < Duration::from_secs(10), "no replica found");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    done
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_that_wait_together_are_saved_together() {
    // A slow bucket: 20 ms per operation.
    let fb = Arc::new(FaultyBucket::new(Arc::new(MemBucket::new()), 5));
    let b: Arc<dyn ObjectStore> = fb.clone();
    let n = Arc::new(ClusterNode::new(host("ba", &tmp("ba")), b.clone(), cfg()));
    run(&n);
    const CELLS: usize = 32;
    for i in 0..CELLS {
        n.create(&counter(&format!("c{i}"))).await.unwrap();
    }
    fb.set_delay(Duration::from_millis(20));
    let t = Instant::now();
    let mut js = tokio::task::JoinSet::new();
    for w in 0..CELLS * 2 {
        let n = n.clone();
        js.spawn(async move {
            // Two callers per cell: turns on one cell share a save too.
            for _ in 0..10 {
                add(&n, &format!("c{}", w % CELLS)).await.unwrap();
            }
        });
    }
    while let Some(r) = js.join_next().await {
        r.unwrap();
    }
    let took = t.elapsed();
    let s = n.save_stats();
    assert_eq!(s.calls, 640);
    assert!(s.batches < 100, "{s:?}");
    // One by one, 640 saves of two 20 ms writes on 32 cells take 800 ms.
    assert!(took < Duration::from_millis(790), "{took:?} for {s:?}");
    fb.set_delay(Duration::ZERO);
    n.crash().await;
    let m = Arc::new(ClusterNode::new(host("bb", &tmp("bb")), b, cfg()));
    run(&m);
    for i in 0..CELLS {
        let v = read_anywhere(&[&m], &format!("c{i}"), Duration::from_secs(20)).await;
        assert_eq!(v, Some(20), "c{i}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_from_the_bucket_sees_saves_still_in_the_log() {
    let b: Arc<dyn ObjectStore> = Arc::new(FsBucket::open(tmp("restore")).unwrap());
    let n = Arc::new(ClusterNode::new(host("ra", &tmp("ra")), b.clone(), cfg()));
    n.create(&counter("r")).await.unwrap();
    for _ in 0..3 {
        add(&n, "r").await.unwrap();
    }
    let h = host("rb", &tmp("rb"));
    restore_host_from_bucket(&h, b, None).await.unwrap();
    let v = h
        .fabric
        .call(
            sieveplate_core::Port::new("rb", "core", "r"),
            "get",
            vec![],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(u64::from_le_bytes(v[..8].try_into().unwrap()), 3);
}

/// Owner dies with saves only its replica has: they are all there afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_nodes_last_saves_come_from_its_replica() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let (a, c, d) = (
        second_machine("ma", &b, &tmp("ma"), |_| {}),
        second_machine("mc", &b, &tmp("mc"), |_| {}),
        second_machine("md", &b, &tmp("md"), |_| {}),
    );
    for i in 0..8 {
        a.create(&counter(&format!("x{i}"))).await.unwrap();
    }
    for n in [&a, &c, &d] {
        run(n);
    }
    let mut want = [0u64; 8];
    want[0] = until_replicated(&a, "x0").await;
    for round in 0..30 {
        for (i, w) in want.iter_mut().enumerate() {
            if (round + i) % 3 != 0 {
                add(&a, &format!("x{i}")).await.unwrap();
                *w += 1;
            }
        }
    }
    let s = a.save_stats();
    assert!(s.second_machine > 100 && s.fallbacks == 0, "{s:?}");
    assert!(
        a.session().has_unsent(),
        "nothing left for the replica to do"
    );
    a.crash().await;
    for (i, w) in want.iter().enumerate() {
        let v = read_anywhere(&[&c, &d], &format!("x{i}"), Duration::from_secs(20)).await;
        assert_eq!(v, Some(*w), "x{i}");
    }
    // Life goes on, with a replica again.
    for n in [&c, &d] {
        if read(n, "x0").await.is_some() {
            add(n, "x0").await.unwrap();
            assert_eq!(read(n, "x0").await, Some(want[0] + 1));
        }
    }
}

/// The replica dies: the bucket takes over, nothing is lost, and nobody has
/// to wait for that replica later.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_replica_is_replaced_by_the_bucket() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let a = second_machine("fa", &b, &tmp("fa"), |_| {});
    let c = second_machine("fc", &b, &tmp("fc"), |_| {});
    a.create(&counter("y")).await.unwrap();
    run(&a);
    run(&c);
    let mut want = until_replicated(&a, "y").await;
    for _ in 0..20 {
        add(&a, "y").await.unwrap();
        want += 1;
    }
    c.crash().await;
    for _ in 0..20 {
        add(&a, "y").await.unwrap();
        want += 1;
    }
    assert!(a.save_stats().fallbacks == 1, "{:?}", a.save_stats());
    a.crash().await;
    let d = second_machine("fd", &b, &tmp("fd"), |_| {});
    run(&d);
    let v = read_anywhere(&[&d], "y", Duration::from_secs(20)).await;
    assert_eq!(v, Some(want));
}

/// Owner and replica die together: the cell is not served from the older
/// state in the bucket; it comes back, complete, with the replica's disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_gone_means_waiting_not_losing() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let disk = tmp("gc");
    let a = second_machine("ga", &b, &tmp("ga"), |_| {});
    let c = second_machine("gc", &b, &disk, |_| {});
    a.create(&counter("z")).await.unwrap();
    run(&a);
    run(&c);
    let mut want = until_replicated(&a, "z").await;
    for _ in 0..20 {
        add(&a, "z").await.unwrap();
        want += 1;
    }
    a.crash().await;
    c.crash().await;
    let d = second_machine("gd", &b, &tmp("gd"), |_| {});
    run(&d);
    let early = read_anywhere(&[&d], "z", Duration::from_secs(4)).await;
    assert_eq!(early, None, "served without the replica's saves");
    drop(c);
    let c = loop {
        // The old host may take a moment to let go of its files.
        let h = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            second_machine("gc", &b, &disk, |_| {})
        }));
        if let Ok(h) = h {
            break h;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    run(&c);
    let v = read_anywhere(&[&c, &d], "z", Duration::from_secs(20)).await;
    assert_eq!(v, Some(want));
}

/// The bucket goes away for less than a TTL while saves are acknowledged by
/// the replica: callers do not notice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn second_machine_acks_do_not_wait_for_the_bucket() {
    let fb = Arc::new(FaultyBucket::new(Arc::new(MemBucket::new()), 9));
    let b: Arc<dyn ObjectStore> = fb.clone();
    let a = second_machine("ha", &b, &tmp("ha"), |o| {
        o.upload_every = Duration::from_millis(50)
    });
    let c = second_machine("hc", &b, &tmp("hc"), |_| {});
    a.create(&counter("w")).await.unwrap();
    run(&a);
    run(&c);
    let mut want = until_replicated(&a, "w").await;
    fb.set_mode(FaultMode::Down);
    let t = Instant::now();
    while t.elapsed() < Duration::from_millis(350) {
        add(&a, "w").await.unwrap();
        want += 1;
    }
    fb.set_mode(FaultMode::Up);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!a.session().has_unsent(), "the bucket caught up");
    assert_eq!(read(&a, "w").await, Some(want));
}
