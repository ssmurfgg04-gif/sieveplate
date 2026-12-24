//! Automatic failover: survivors adopt a crashed node's cells.
//!
//! Three nodes share one bucket. Every write goes through `call_durable`
//! (reply only after the bucket acked the checkpoint). One node crashes
//! without releasing its leases; the other two run `start_failover` and
//! must take every orphan over exactly once, with every acknowledged write
//! intact, while leaving cells that are still renewed alone.
//!
//! The bucket is in memory and claims last [`CLAIM`]'s two seconds. With a
//! bucket on disk and claims of 0.3-1 s, a loaded Intel Mac runner (an fsync
//! per bucket write) let live nodes miss their renewals, and the tests failed
//! on refusals that are the right answer then. `fencing_cluster` covers the
//! on-disk bucket.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sieveplate_engine::{CellSpec, ClusterNode, Host, HostConfig, Isolation};
use sieveplate_store::fencing::wall_ms;
use sieveplate_store::{LeaseConfig, LeaseManager, MemBucket, ObjectStore};

/// A claim long enough for a node to renew it on a machine that stalls.
const CLAIM: LeaseConfig = LeaseConfig {
    ttl: Duration::from_millis(2000),
    loss_hold: Duration::from_millis(500),
    safety_margin: Duration::from_millis(200),
};

fn tmp(tag: &str) -> std::path::PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!(
        "sp-failover-{tag}-{}-{}",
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

fn node(name: &str, b: &Arc<dyn ObjectStore>, cfg: LeaseConfig) -> Arc<ClusterNode> {
    let h = Arc::new(
        Host::start(
            HostConfig {
                host: name.into(),
                vats: vec!["core".into()],
                mailbox_capacity: 1024,
                worker_exe: None,
                drain_on_shutdown: true,
                max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
            },
            tmp(name),
        )
        .unwrap(),
    );
    Arc::new(ClusterNode::new(h, b.clone(), cfg))
}

async fn put(n: &ClusterNode, cell: &str, k: &str, v: &str) -> Result<(), String> {
    n.call_durable(
        "core",
        cell,
        "put",
        serde_json::to_vec(&serde_json::json!({"k": k, "v": v})).unwrap(),
    )
    .await
    .map(|_| ())
    .map_err(|e| e.to_string())
}

async fn get(n: &ClusterNode, cell: &str, k: &str) -> Result<String, String> {
    n.call("core", cell, "get", k.as_bytes().to_vec())
        .await
        .map(|b| String::from_utf8_lossy(&b).to_string())
        .map_err(|e| e.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn survivors_adopt_a_crashed_nodes_cells() {
    let cfg = CLAIM;
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let a = node("fa", &b, cfg);
    let bn = node("fb", &b, cfg);
    let c = node("fc", &b, cfg);
    // Renew from the start, as `sieve run` does: on a slow, loaded runner
    // (macOS Intel) creating eight cells took longer than ttl - margin, so
    // the first leases lapsed before a renewal started late could keep them.
    let _ra = a.start_renewal();
    let _rb = bn.start_renewal();
    let _rc = c.start_renewal();
    let mine: Vec<String> = (0..6).map(|i| format!("t-a{i}")).collect();
    for cell in &mine {
        a.create(&kv(cell)).await.unwrap();
    }
    bn.create(&kv("t-b0")).await.unwrap();
    c.create(&kv("t-c0")).await.unwrap();
    let _fb = bn.start_failover("core/t-", Duration::from_millis(100), 8);
    let _fc = c.start_failover("core/t-", Duration::from_millis(100), 8);

    for cell in &mine {
        put(&a, cell, "k", &format!("v-{cell}")).await.unwrap();
    }
    put(&bn, "t-b0", "k", "vb").await.unwrap();
    // A non-owner refuses (redirect), and nothing is applied there.
    let refused = put(&c, "t-b0", "k", "nope").await.unwrap_err();
    assert!(refused.contains("redirect"), "{refused}");

    // Survivors must not adopt cells whose owner keeps renewing.
    tokio::time::sleep((cfg.ttl + cfg.loss_hold) * 2).await;
    for cell in &mine {
        assert!(a.serves("core", cell), "{cell} taken from a live owner");
    }
    assert!(bn.serves("core", "t-b0") && !c.serves("core", "t-b0"));

    let crash = Instant::now();
    a.crash().await;
    // The safety property is per lease: no survivor may adopt a cell before
    // that cell's last-written lease expired AND the confirmed-loss hold ran
    // out. Expiry is measured from the holder's last renewal, which can land
    // up to ttl/3 (plus the renewal's own latency) before the crash, so a
    // fixed bound counted from the crash is not the guarantee.
    let observer = LeaseManager::new(b.clone(), "observer", cfg);
    let expires: Vec<u64> = mine
        .iter()
        .map(|cell| {
            observer
                .read(&format!("core/{cell}"))
                .unwrap()
                .expect("lease record")
                .0
                .expires_wall_ms
        })
        .collect();
    let mut adopted_wall: Vec<Option<u64>> = vec![None; mine.len()];
    let deadline = Duration::from_secs(20);
    loop {
        let now = wall_ms();
        let mut all = true;
        for (i, cell) in mine.iter().enumerate() {
            let servers = [bn.as_ref(), c.as_ref()]
                .iter()
                .filter(|n| n.serves("core", cell))
                .count();
            if servers == 1 {
                adopted_wall[i].get_or_insert(now);
            } else {
                all = false;
            }
        }
        if all {
            break;
        }
        assert!(
            crash.elapsed() < deadline,
            "orphans not adopted in {deadline:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let took = crash.elapsed();
    // Never sooner than lease expiry + confirmed-loss hold. Each adoption is
    // seen at most one 20 ms poll late, so this can only under-report a
    // violation, never invent one.
    let hold = cfg.loss_hold.as_millis() as u64;
    for (i, cell) in mine.iter().enumerate() {
        let seen = adopted_wall[i].unwrap();
        assert!(
            seen >= expires[i] + hold,
            "{cell} adopted {} ms before its lease expiry + hold (took {took:?} after the crash)",
            expires[i] + hold - seen
        );
    }
    for cell in &mine {
        let owner = if bn.serves("core", cell) { &bn } else { &c };
        assert_eq!(get(owner, cell, "k").await.unwrap(), format!("v-{cell}"));
        put(owner, cell, "k2", "after").await.unwrap();
        assert_eq!(get(owner, cell, "k2").await.unwrap(), "after");
    }
    // Live cells kept their owners throughout.
    assert!(bn.serves("core", "t-b0") && c.serves("core", "t-c0"));
    assert_eq!(get(&bn, "t-b0", "k").await.unwrap(), "vb");
    eprintln!(
        "failover: {} cells adopted {took:?} after the crash",
        mine.len()
    );
    bn.host.shutdown().await;
    c.host.shutdown().await;
}

/// Orphan scans do not re-read the leases of nodes whose session is live, so
/// a lease released without a claimant while its holder stays alive must
/// still be adopted by the periodic full scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lapsed_lease_of_a_live_node_is_still_adopted() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    // c's short claim only sets how often it scans (every ten TTLs); a, whose
    // claim must hold, gets a long one.
    let cfg = LeaseConfig {
        ttl: Duration::from_millis(500),
        loss_hold: Duration::from_millis(100),
        safety_margin: Duration::from_millis(50),
    };
    let a = node("la", &b, CLAIM);
    let c = node("lc", &b, cfg);
    let _ra = a.start_renewal();
    let _rc = c.start_renewal();
    a.create(&kv("lx")).await.unwrap();
    put(&a, "lx", "k", "v1").await.unwrap();
    // c learns that "lx" is held by a, and that a is alive.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(c.adopt_orphans("core/l", 4).await.is_empty());
    // a gives the lease up but keeps running (and renewing its session).
    let mgr = LeaseManager::new(b.clone(), "la", CLAIM);
    // a's own renewal can rewrite the lease between our read and release
    // (a new etag): read again and retry.
    let mut released = false;
    for _ in 0..50 {
        let held = mgr.read("core/lx").unwrap().unwrap();
        let h = sieveplate_store::Held {
            id: "core/lx".into(),
            incarnation: held.0.incarnation,
            etag: held.1,
            valid_until: tokio::time::Instant::now().into_std() + Duration::from_millis(100),
        };
        if mgr.release(&h).is_ok() {
            released = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(released, "could not release the lease");
    let t = Instant::now();
    let mut adopted = false;
    let full_scan = cfg.ttl * sieveplate_engine::cluster::FULL_SCAN_EVERY_TTLS;
    while t.elapsed() < full_scan * 4 {
        if !c.adopt_orphans("core/l", 4).await.is_empty() {
            adopted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(adopted, "a released lease of a live node was never adopted");
    // Full scans come every 10 TTLs (5 s here), and the two nodes take turns
    // re-reading each lease: c reads this one in every second scan.
    assert!(t.elapsed() < full_scan * 3, "took {:?}", t.elapsed());
    // If the machine stalls past c's short claim, c refuses until its next
    // renewal; that is not what this test is about, so ask again.
    let t = Instant::now();
    let v = loop {
        match get(&c, "lx", "k").await {
            Ok(v) => break v,
            Err(e) => assert!(t.elapsed() < Duration::from_secs(10), "{e}"),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(v, "v1");
}

/// A write that ran but could not be checkpointed is reported as failed;
/// the node must then not keep serving (or later checkpoint) it, or a
/// retry would apply the change twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unacked_write_is_not_kept() {
    use sieveplate_store::{FaultMode, FaultyBucket};
    let fb = Arc::new(FaultyBucket::new(Arc::new(MemBucket::new()), 7));
    let b: Arc<dyn ObjectStore> = fb.clone();
    let a = node("ua", &b, CLAIM);
    let _r = a.start_renewal();
    a.create(&kv("u0")).await.unwrap();
    put(&a, "u0", "k", "v1").await.unwrap();

    fb.set_mode(FaultMode::Down);
    assert!(put(&a, "u0", "k", "v2").await.is_err());
    fb.set_mode(FaultMode::Up);

    // The cell comes back from its last acknowledged checkpoint.
    let _f = a.start_failover("core/u", Duration::from_millis(50), 4);
    let t = Instant::now();
    let v = loop {
        if let Ok(v) = get(&a, "u0", "k").await {
            break v;
        }
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "cell never came back"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(v, "v1", "a write reported as failed was kept");
}

/// Counts the writes to each kind of key.
struct PutCounter {
    inner: Arc<dyn ObjectStore>,
    lease: AtomicUsize,
    session: AtomicUsize,
    other: AtomicUsize,
}

impl ObjectStore for PutCounter {
    fn put(
        &self,
        key: &str,
        bytes: &[u8],
        cond: sieveplate_store::PutCond,
    ) -> Result<String, sieveplate_store::ObjError> {
        let c = match key.split('/').next() {
            Some("lease") => &self.lease,
            Some("session") => &self.session,
            _ => &self.other,
        };
        c.fetch_add(1, Ordering::Relaxed);
        self.inner.put(key, bytes, cond)
    }
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, sieveplate_store::ObjError> {
        self.inner.get(key)
    }
    fn delete(&self, key: &str) -> Result<(), sieveplate_store::ObjError> {
        self.inner.delete(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, sieveplate_store::ObjError> {
        self.inner.list(prefix)
    }
    fn kind(&self) -> &'static str {
        self.inner.kind()
    }
    fn durability_boundary(&self) -> &'static str {
        self.inner.durability_boundary()
    }
}

/// Keeping cells costs one write per renewal, not one per cell; a dead
/// node's cells are shared out between the survivors; and a node that comes
/// back takes its share of the next dead node's cells.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn renewal_cost_is_per_node_and_takeover_is_shared() {
    const CELLS: usize = 24;
    let pc = Arc::new(PutCounter {
        inner: Arc::new(MemBucket::new()),
        lease: AtomicUsize::new(0),
        session: AtomicUsize::new(0),
        other: AtomicUsize::new(0),
    });
    let b: Arc<dyn ObjectStore> = pc.clone();
    let cfg = LeaseConfig {
        ttl: Duration::from_millis(1500),
        loss_hold: Duration::from_millis(500),
        safety_margin: Duration::from_millis(150),
    };
    let nodes: Vec<_> = ["sa", "sb", "sc"]
        .iter()
        .map(|n| node(n, &b, cfg))
        .collect();
    let mut tasks = Vec::new();
    for n in &nodes {
        tasks.push(n.start_renewal());
        tasks.push(n.start_failover("core/s-", Duration::from_millis(100), 16));
    }
    for i in 0..CELLS {
        nodes[0].create(&kv(&format!("s-a{i}"))).await.unwrap();
        nodes[1].create(&kv(&format!("s-b{i}"))).await.unwrap();
    }
    put(&nodes[0], "s-a0", "k", "v").await.unwrap();

    let (l0, s0, o0) = (
        pc.lease.load(Ordering::Relaxed),
        pc.session.load(Ordering::Relaxed),
        pc.other.load(Ordering::Relaxed),
    );
    tokio::time::sleep(Duration::from_secs(4)).await;
    let renewals = pc.session.load(Ordering::Relaxed) - s0;
    assert_eq!(
        pc.lease.load(Ordering::Relaxed),
        l0,
        "a lease was rewritten"
    );
    // The one saved cell went quiet and moved to its ordinary checkpoint
    // (data + record); nothing else is written on an idle cluster.
    let idle = pc.other.load(Ordering::Relaxed) - o0;
    assert!(idle <= 2, "{idle} idle writes");
    // 3 nodes x 4 s / 0.5 s.
    assert!((6..=26).contains(&renewals), "{renewals} renewals in 4 s");

    async fn wait_shared(prefix: &str, n: usize, takers: &[&Arc<ClusterNode>]) -> Vec<usize> {
        let t = Instant::now();
        loop {
            let per: Vec<usize> = takers
                .iter()
                .map(|x| {
                    (0..n)
                        .filter(|i| x.serves("core", &format!("{prefix}{i}")))
                        .count()
                })
                .collect();
            if per.iter().sum::<usize>() == n {
                return per;
            }
            assert!(
                t.elapsed() < Duration::from_secs(20),
                "only {per:?} of {n} back"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    nodes[0].crash().await;
    let per = wait_shared("s-a", CELLS, &[&nodes[1], &nodes[2]]).await;
    assert!(
        per.iter().all(|p| *p >= CELLS / 6),
        "uneven takeover: {per:?}"
    );
    let owner = nodes[1..]
        .iter()
        .find(|n| n.serves("core", "s-a0"))
        .unwrap();
    assert_eq!(get(owner, "s-a0", "k").await.unwrap(), "v");

    // The dead node's name comes back as a fresh process, then sb dies.
    let back = node("sa", &b, cfg);
    tasks.push(back.start_renewal());
    tasks.push(back.start_failover("core/s-", Duration::from_millis(100), 16));
    tokio::time::sleep(cfg.ttl).await;
    nodes[1].crash().await;
    let per = wait_shared("s-b", CELLS, &[&nodes[2], &back]).await;
    assert!(
        per.iter().all(|p| *p >= CELLS / 6),
        "the returned node must take its share: {per:?}"
    );
    for t in tasks {
        t.abort();
    }
}

/// In the middle of an upgrade from 1.0.0 the old nodes hold leases that
/// carry their own expiry. When such a node dies its cells come back after
/// the lease and the hold, not at the next full scan (ten leases later), and
/// so does a cell it made since the last one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_1_0_0_nodes_cells_come_back_without_a_full_scan() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let cfg = LeaseConfig {
        ttl: Duration::from_millis(2000),
        loss_hold: Duration::from_millis(1000),
        safety_margin: Duration::from_millis(200),
    };
    // Cells with a saved state, released by the node that made them.
    let maker = node("mk", &b, cfg);
    for c in ["u-seen", "u-late"] {
        maker.create(&kv(c)).await.unwrap();
        put(&maker, c, "k", c).await.unwrap();
    }
    maker.leave().await;
    b.delete("lease/core/u-late").unwrap(); // not made yet, as far as scans go

    // The 1.0.0 node: timed leases, renewed every third of a TTL.
    let old = LeaseManager::new(b.clone(), "old", cfg);
    let mut held = vec![old.claim("core/u-seen").unwrap()];
    let up = node("up", &b, cfg);
    let _r = up.start_renewal();
    let _f = up.start_failover("core/u-", Duration::from_millis(100), 16);
    for i in 0..6 {
        tokio::time::sleep(cfg.ttl / 3).await;
        for h in &mut held {
            *h = old.renew(h).unwrap();
        }
        if i == 2 {
            // The first full scan is over: only the next one lists this.
            held.push(old.claim("core/u-late").unwrap());
        }
        assert_eq!(up.owned_count(), 0, "took a live node's cell");
    }
    let died = Instant::now();
    while up.owned_count() < 2 {
        assert!(
            died.elapsed() < cfg.ttl * 4,
            "only {} of 2 back after {:?}",
            up.owned_count(),
            died.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(died.elapsed() >= cfg.loss_hold, "taken from a live node");
    for c in ["u-seen", "u-late"] {
        assert_eq!(get(&up, c, "k").await.unwrap(), c);
    }
}
