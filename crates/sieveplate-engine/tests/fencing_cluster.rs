//! Object-storage tier, lease fencing, placement at wake, and handoff-window
//! crash tests (every step of export/upload/release/claim/import/destroy,
//! both as an injected error and as a node crash).
//!
//! Invariants asserted at every step:
//! * zero loss: the last ACKNOWLEDGED (durably checkpointed) value survives;
//! * no double ownership: at most one node serves the cell at any time.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sieveplate_engine::{
    handoff, restore_host_from_bucket, wake_placed, CellSpec, ClusterNode, DurabilityTier, Host,
    HostConfig, Isolation, ObjectTier, PlacementPolicy, Route,
};
use sieveplate_store::failpoint::{self, FailAction};
use sieveplate_store::fencing::FenceError;
use sieveplate_store::{FsBucket, LeaseConfig, ObjectStore};

/// Failpoints are process-global: serialize every test in this binary.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn tmp(tag: &str) -> std::path::PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!(
        "sp-fence-{tag}-{}-{}",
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

/// TTL generous enough that a loaded CI runner finishes create+write+handoff
/// inside one lease (tests do not run a renew loop).
/// Long enough that a node without a renewal loop gets a cell made and saved
/// on a disk that stalls.
fn fast() -> LeaseConfig {
    LeaseConfig {
        ttl: Duration::from_millis(3000),
        loss_hold: Duration::from_millis(300),
        safety_margin: Duration::from_millis(50),
    }
}

fn bucket(tag: &str) -> Arc<dyn ObjectStore> {
    Arc::new(FsBucket::open(tmp(tag)).unwrap())
}

async fn put(n: &ClusterNode, cell: &str, k: &str, v: &str) {
    n.call(
        "core",
        cell,
        "put",
        serde_json::to_vec(&serde_json::json!({"k": k, "v": v})).unwrap(),
    )
    .await
    .unwrap();
}

async fn get(n: &ClusterNode, cell: &str, k: &str) -> Result<String, String> {
    n.call("core", cell, "get", k.as_bytes().to_vec())
        .await
        .map(|b| String::from_utf8_lossy(&b).to_string())
        .map_err(|e| e.to_string())
}

fn servers(nodes: &[&ClusterNode], cell: &str) -> usize {
    nodes.iter().filter(|n| n.serves("core", cell)).count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restore_host_from_bucket_alone_recovers_all_cells() {
    let _g = SERIAL.lock().await;
    let b = bucket("restore");
    let root_a = tmp("restore-a");
    {
        let h = host("hA", &root_a);
        let tier = ObjectTier::new(b.clone(), DurabilityTier::Durable);
        for i in 0..5 {
            let name = format!("c{i}");
            h.create_cell(&kv(&name)).await.unwrap();
            h.fabric
                .call(
                    sieveplate_core::Port::new("hA", "core", &name),
                    "put",
                    serde_json::to_vec(&serde_json::json!({"k":"v","v":format!("val{i}")}))
                        .unwrap(),
                    Duration::from_secs(5),
                )
                .await
                .unwrap();
            tier.checkpoint_cell(&h, "core", &name, 1).await.unwrap();
        }
        assert!(tier.ship_event_log(&root_a, "hA").unwrap() >= 1);
        h.shutdown().await;
    }
    std::fs::remove_dir_all(&root_a).unwrap(); // the host's disk is gone
    let root_b = tmp("restore-b");
    let h = host("hB", &root_b);
    let restored = restore_host_from_bucket(&h, b.clone(), Some(&root_b))
        .await
        .unwrap();
    assert_eq!(restored.len(), 5);
    for i in 0..5 {
        let v = h
            .fabric
            .call(
                sieveplate_core::Port::new("hB", "core", format!("c{i}")),
                "get",
                b"v".to_vec(),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(v, format!("val{i}").into_bytes());
    }
    assert!(root_b.join("bucket-restore/hA/events.jsonl").exists());
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_tier_acks_before_upload_and_flush_drains() {
    let _g = SERIAL.lock().await;
    let b = bucket("async");
    let h = host("hA", &tmp("async-a"));
    h.create_cell(&kv("x")).await.unwrap();
    let tier = ObjectTier::new(b.clone(), DurabilityTier::Async);
    for _ in 0..20 {
        tier.checkpoint_cell(&h, "core", "x", 1).await.unwrap();
    }
    tier.flush();
    assert!(tier.take_errors().is_empty());
    assert!(tier.checkpoints().get("core/x").unwrap().is_some());
    // Stale incarnation in async mode surfaces as a deferred error.
    tier.checkpoints().fence("core/x", 9).unwrap();
    tier.checkpoint_cell(&h, "core", "x", 1).await.unwrap();
    tier.flush();
    let errs = tier.take_errors();
    assert_eq!(errs.len(), 1, "{errs:?}");
    assert!(errs[0].contains("stale incarnation"));
    // Off ships nothing.
    let off = ObjectTier::new(bucket("off"), DurabilityTier::Off);
    off.checkpoint_cell(&h, "core", "x", 1).await.unwrap();
    assert!(off.checkpoints().ids().unwrap().is_empty());
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn takeover_fences_zombie_owner() {
    let _g = SERIAL.lock().await;
    let b = bucket("zombie");
    let a = ClusterNode::new(host("hA", &tmp("z-a")), b.clone(), fast());
    let c = ClusterNode::new(host("hB", &tmp("z-b")), b.clone(), fast());
    a.create(&kv("acct")).await.unwrap();
    put(&a, "acct", "bal", "100").await;
    a.checkpoint("core", "acct").await.unwrap();
    // A stops renewing (paused, not dead). B must wait expiry + hold.
    assert!(c.adopt("core", "acct", None).await.is_err());
    let inc = c
        .adopt("core", "acct", Some(Duration::from_secs(15)))
        .await
        .unwrap();
    assert_eq!(inc, 2);
    assert_eq!(get(&c, "acct", "bal").await.unwrap(), "100");
    // The zombie's own monotonic view already expired: it refuses to serve.
    assert_eq!(a.route("core", "acct"), Route::Redirect("hB".into()));
    assert!(a.checkpoint("core", "acct").await.is_err());
    // Even bypassing the guard, the store rejects its incarnation.
    let r = a.checkpoints().put("core/acct", 1, b"zombie");
    assert!(matches!(r, Err(FenceError::StaleIncarnation { .. })));
    assert_eq!(servers(&[&a, &c], "acct"), 1);
    a.host.shutdown().await;
    c.host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wake_with_caller_policy_moves_cell_and_old_host_redirects() {
    let _g = SERIAL.lock().await;
    let b = bucket("place");
    let lc = LeaseConfig {
        ttl: Duration::from_secs(30),
        ..fast()
    };
    let a = ClusterNode::new(host("hA", &tmp("p-a")), b.clone(), lc);
    let c = ClusterNode::new(host("hB", &tmp("p-b")), b.clone(), lc);
    a.create(&kv("s")).await.unwrap();
    put(&a, "s", "k", "v1").await;
    a.checkpoint("core", "s").await.unwrap();
    a.host.scale_to_zero("core", "s").await.unwrap(); // sleeping on home
                                                      // Home policy: stays on A.
    let at = wake_placed(&[&a, &c], 1, "core", "s", PlacementPolicy::Home)
        .await
        .unwrap();
    assert_eq!(at, 0);
    a.host.scale_to_zero("core", "s").await.unwrap();
    // Caller policy from B: moves to B.
    let at = wake_placed(&[&a, &c], 1, "core", "s", PlacementPolicy::Caller)
        .await
        .unwrap();
    assert_eq!(at, 1);
    assert_eq!(get(&c, "s", "k").await.unwrap(), "v1");
    assert_eq!(a.route("core", "s"), Route::Redirect("hB".into()));
    let e = get(&a, "s", "k").await.unwrap_err();
    assert!(e.contains("redirect:hB"), "{e}");
    assert_eq!(servers(&[&a, &c], "s"), 1);
    assert!(
        !a.host.cells_status().await.iter().any(|x| x.name == "s"),
        "old host destroyed its copy"
    );
    // Least-loaded: give B more live cells; waking from B goes to A.
    for i in 0..3 {
        c.create(&kv(&format!("fill{i}"))).await.unwrap();
    }
    let at = wake_placed(&[&a, &c], 1, "core", "s", PlacementPolicy::LeastLoaded)
        .await
        .unwrap();
    assert_eq!(at, 0);
    assert_eq!(get(&a, "s", "k").await.unwrap(), "v1");
    assert_eq!(servers(&[&a, &c], "s"), 1);
    a.host.shutdown().await;
    c.host.shutdown().await;
}

const STEPS: [&str; 6] = ["export", "upload", "release", "claim", "import", "destroy"];

/// Injected failure at each handoff step: the handoff either completes or
/// rolls back; the acknowledged value survives; never two servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handoff_failure_at_every_step_rolls_back_with_zero_loss() {
    let _g = SERIAL.lock().await;
    for step in STEPS {
        failpoint::disarm_all();
        let b = bucket(&format!("hf-{step}"));
        let a = ClusterNode::new(host("hA", &tmp("hf-a")), b.clone(), fast());
        let c = ClusterNode::new(host("hB", &tmp("hf-b")), b.clone(), fast());
        a.create(&kv("m")).await.unwrap();
        put(&a, "m", "k", "acked").await;
        a.checkpoint("core", "m").await.unwrap();
        failpoint::arm(&format!("handoff.{step}"), FailAction::Times(1));
        let r = handoff(&a, &c, "core", "m").await;
        failpoint::disarm_all();
        assert!(servers(&[&a, &c], "m") <= 1, "{step}: double ownership");
        let (owner, other) = match (&r, step) {
            (Ok(o), "destroy") => {
                assert!(o.stale_copy_left, "{step}");
                // Inert stale copy on A must redirect, then be GC'd.
                assert_eq!(a.route("core", "m"), Route::Redirect("hB".into()));
                assert_eq!(a.gc_stale().await, 1);
                (&c, &a)
            }
            (Err(_), _) => (&a, &c),
            (Ok(_), s) => panic!("{s}: expected failure"),
        };
        assert_eq!(servers(&[&a, &c], "m"), 1, "{step}");
        assert!(owner.serves("core", "m"), "{step}");
        assert_eq!(get(owner, "m", "k").await.unwrap(), "acked", "{step}");
        assert!(get(other, "m", "k").await.is_err(), "{step}");
        // After rollback, a clean handoff still works.
        if r.is_err() {
            handoff(&a, &c, "core", "m").await.unwrap();
            assert_eq!(get(&c, "m", "k").await.unwrap(), "acked", "{step}");
            assert_eq!(servers(&[&a, &c], "m"), 1, "{step}");
        }
        a.host.shutdown().await;
        c.host.shutdown().await;
    }
}

/// A node CRASHES at each handoff step (the failing step's node dies, no
/// cleanup, leases not released). The survivor recovers the cell from the
/// bucket after expiry + confirmed-loss hold: zero acknowledged loss, never
/// two servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handoff_crash_at_every_step_survivor_recovers_with_zero_loss() {
    let _g = SERIAL.lock().await;
    for step in STEPS {
        // Which node dies: source for steps it runs, target for claim/import.
        let target_dies = matches!(step, "claim" | "import");
        failpoint::disarm_all();
        let b = bucket(&format!("hc-{step}"));
        let a = ClusterNode::new(host("hA", &tmp("hc-a")), b.clone(), fast());
        let c = ClusterNode::new(host("hB", &tmp("hc-b")), b.clone(), fast());
        a.create(&kv("m")).await.unwrap();
        put(&a, "m", "k", "acked").await;
        a.checkpoint("core", "m").await.unwrap();
        failpoint::arm(&format!("handoff.{step}"), FailAction::Times(1));
        let r = handoff(&a, &c, "core", "m").await;
        failpoint::disarm_all();
        if step == "destroy" {
            assert!(r.is_ok());
        }
        // Crash the node at fault (after the step's failure point).
        let (dead, live) = if target_dies { (&c, &a) } else { (&a, &c) };
        dead.crash().await;
        assert!(servers(&[&a, &c], "m") <= 1, "{step}: double ownership");
        if !live.serves("core", "m") {
            live.adopt("core", "m", Some(Duration::from_secs(15)))
                .await
                .unwrap_or_else(|e| panic!("{step}: survivor adopt: {e}"));
        }
        assert_eq!(servers(&[&a, &c], "m"), 1, "{step}");
        assert_eq!(
            get(live, "m", "k").await.unwrap(),
            "acked",
            "{step}: acknowledged value lost"
        );
        live.host.shutdown().await;
    }
}

/// How long this machine kept a thread from running that only wanted to wait
/// 10 ms, in all (what a busy machine adds to any wait is not counted).
fn stalled(stop: Arc<std::sync::atomic::AtomicBool>) -> std::thread::JoinHandle<Duration> {
    let step = Duration::from_millis(10);
    std::thread::spawn(move || {
        let mut sum = Duration::ZERO;
        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
            let t = std::time::Instant::now();
            std::thread::sleep(step);
            let late = t.elapsed().saturating_sub(step);
            if late > step {
                sum += late;
            }
        }
        sum
    })
}

/// Serves for 9 s on a bucket that takes 1.4 s to answer every call, or
/// lapses after the time returned.
async fn on_a_slow_bucket(name: &str) -> Option<Duration> {
    let cfg = LeaseConfig {
        ttl: Duration::from_millis(4000),
        loss_hold: Duration::from_millis(100),
        safety_margin: Duration::from_millis(400),
    };
    let fb = Arc::new(sieveplate_store::FaultyBucket::new(
        Arc::new(sieveplate_store::MemBucket::new()),
        7,
    ));
    let b: Arc<dyn ObjectStore> = fb.clone();
    let n = Arc::new(ClusterNode::new(host(name, &tmp(name)), b, cfg));
    n.create(&kv("slow")).await.unwrap();
    let _task = n.start_renewal();
    // Two calls fit into a claim with 0.8 s to spare; two calls and a pause
    // of a third of a TTL do not.
    fb.set_delay(Duration::from_millis(1400));
    let t = std::time::Instant::now();
    let mut lapsed = None;
    while lapsed.is_none() && t.elapsed() < Duration::from_secs(9) {
        if !n.serves("core", "slow") {
            lapsed = Some(t.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    n.host.shutdown().await;
    lapsed
}

/// A bucket that takes a third of a TTL and more to answer every call is slow, not lost:
/// the node never stops serving.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_bucket_does_not_interrupt_ownership() {
    let _g = SERIAL.lock().await;
    for attempt in 0..5 {
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let watch = stalled(stop.clone());
        let lapsed = on_a_slow_bucket(&format!("r-s{attempt}")).await;
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let stall = watch.join().unwrap();
        let Some(after) = lapsed else { return };
        // A machine that stood still for as long as a claim has to spare
        // says nothing about the node: try again.
        assert!(
            stall > Duration::from_millis(400),
            "lapsed after {after:?}; the machine stood still for {stall:?}"
        );
        eprintln!("the machine stood still for {stall:?}: once more");
    }
    panic!("no quiet 9 s on this machine in 5 attempts");
}

/// A node keeps its leases only while something renews them. With the
/// built-in renewal task it serves well past one TTL; without it, it stops
/// serving after the TTL (fencing working as designed).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn renewal_task_keeps_ownership_past_ttl() {
    let _g = SERIAL.lock().await;
    // Observed over 3 TTLs: tight enough to prove the lease would lapse
    // without renewal, loose enough that one slow fsync on a busy CI runner
    // cannot (150 ms and 1 s leases flaked there; Mac disks stall for half a
    // second).
    let short = LeaseConfig {
        ttl: Duration::from_millis(2000),
        loss_hold: Duration::from_millis(100),
        safety_margin: Duration::from_millis(200),
    };
    let b = bucket("renew");
    let kept = Arc::new(ClusterNode::new(host("hR", &tmp("r-a")), b.clone(), short));
    let lapsed = ClusterNode::new(host("hL", &tmp("r-b")), b.clone(), short);
    let _task = kept.start_renewal();
    kept.create(&kv("kept")).await.unwrap();
    lapsed.create(&kv("lapsed")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(6000)).await;
    assert!(
        kept.serves("core", "kept"),
        "renewed lease must still be held"
    );
    put(&kept, "kept", "k", "v").await;
    assert_eq!(get(&kept, "kept", "k").await.unwrap(), "v");
    assert!(
        !lapsed.serves("core", "lapsed"),
        "an unrenewed lease must lapse after its TTL"
    );
    kept.host.shutdown().await;
    lapsed.host.shutdown().await;
}
