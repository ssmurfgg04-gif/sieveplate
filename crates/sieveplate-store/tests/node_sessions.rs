//! Node sessions: one renewed record keeps every cell lease of a node, and
//! nobody can take a cell while the node that owns it may still act on it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sieveplate_store::session::{BoundLease, NodeSession, SessionDirectory, SessionPhase};
use sieveplate_store::{
    FaultMode, FaultyBucket, FenceError, LeaseConfig, LeaseManager, MemBucket, ObjError,
    ObjectStore, PutCond,
};

fn cfg(ttl_ms: u64, hold_ms: u64) -> LeaseConfig {
    LeaseConfig {
        ttl: Duration::from_millis(ttl_ms),
        loss_hold: Duration::from_millis(hold_ms),
        safety_margin: Duration::from_millis(ttl_ms / 10),
    }
}

fn node(b: &Arc<dyn ObjectStore>, name: &str, c: LeaseConfig) -> NodeSession {
    let dir = Arc::new(SessionDirectory::new(b.clone(), name, c));
    NodeSession::new(b.clone(), name, c, dir)
}

fn claim_within(n: &NodeSession, id: &str, t: Duration) -> BoundLease {
    n.claim_blocking(id, t).unwrap()
}

#[test]
fn one_renewal_keeps_every_cell_past_the_ttl() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let c = cfg(1000, 50);
    let a = node(&b, "a", c);
    let other = node(&b, "o", c);
    let leases: Vec<_> = (0..20)
        .map(|i| a.claim(&format!("v/c{i}")).unwrap())
        .collect();
    let before: Vec<_> = (0..20)
        .map(|i| b.get(&format!("lease/v/c{i}")).unwrap().unwrap().1)
        .collect();
    let t = Instant::now();
    while t.elapsed() < Duration::from_millis(2500) {
        a.renew().unwrap();
        assert!(matches!(other.claim("v/c0"), Err(FenceError::Held { .. })));
        std::thread::sleep(Duration::from_millis(40));
    }
    for (i, l) in leases.iter().enumerate() {
        assert!(a.is_valid(&l.sid));
        // No lease was rewritten to stay alive.
        let now = b.get(&format!("lease/v/c{i}")).unwrap().unwrap().1;
        assert_eq!(now, before[i]);
    }
    let seen = LeaseManager::new(b.clone(), "observer", c);
    assert_eq!(seen.owner("v/c3").unwrap().as_deref(), Some("a"));
}

#[test]
fn a_lapsed_session_is_ended_once_and_can_never_come_back() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let c = cfg(600, 400);
    let a = node(&b, "a", c);
    // Before a's session begins, or a slow machine makes n look early.
    let t = Instant::now();
    let l = a.claim("v/x").unwrap();
    let l2 = a.claim("v/y").unwrap();
    let n = node(&b, "n", c);
    let got = claim_within(&n, "v/x", Duration::from_secs(5));
    // Not before expiry + hold.
    assert!(
        t.elapsed() >= Duration::from_millis(990),
        "{:?}",
        t.elapsed()
    );
    assert_eq!(got.incarnation, l.incarnation + 1);
    // The second cell needs no hold of its own.
    let t = Instant::now();
    n.claim("v/y").unwrap();
    assert!(t.elapsed() < Duration::from_millis(350));
    // The old holder was only slow: it finds out, and starts over.
    assert!(!a.is_valid(&l.sid) && !a.is_valid(&l2.sid));
    assert!(matches!(a.renew(), Err(FenceError::Lost { .. })));
    let sid = a.renew().unwrap();
    assert_ne!(sid, l.sid);
    assert!(
        !a.is_valid(&l.sid),
        "an old lease must not ride on a new session"
    );
    assert!(matches!(a.claim("v/x"), Err(FenceError::Held { .. })));
}

#[test]
fn a_slow_holder_that_renews_within_the_hold_keeps_its_cells() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let c = cfg(600, 1500);
    let a = node(&b, "a", c);
    let l = a.claim("v/x").unwrap();
    let n = node(&b, "n", c);
    std::thread::sleep(Duration::from_millis(700));
    assert!(
        !a.is_valid(&l.sid),
        "past its own deadline it must not serve"
    );
    assert!(matches!(n.claim("v/x"), Err(FenceError::LossHold { .. })));
    a.renew().unwrap();
    assert!(a.is_valid(&l.sid));
    assert!(matches!(n.claim("v/x"), Err(FenceError::Held { .. })));
    // The hold starts over the next time it lapses.
    std::thread::sleep(Duration::from_millis(800));
    assert!(matches!(n.claim("v/x"), Err(FenceError::LossHold { .. })));
}

/// Without a hold, a claim is over once it has been seen unchanged for a
/// whole TTL: soon if somebody has been watching, and never while its owner
/// may still act on it.
#[test]
fn without_a_hold_a_whole_ttl_without_renewal_ends_a_claim() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let c = cfg(1000, 0);
    let a = node(&b, "a", c);
    let watcher = SessionDirectory::new(b.clone(), "w", c);
    let l = a.claim("v/x").unwrap();
    let key = ("a".to_string(), l.sid.to_string());
    let phase = || {
        let all = watcher.refresh().unwrap();
        let of_a = all.into_iter().find(|(n, _, _)| n == "a");
        of_a.map(|(_, _, p)| p).unwrap()
    };
    let mut sent = Instant::now();
    for _ in 0..8 {
        assert_eq!(phase(), SessionPhase::Live);
        watcher.watch_closely(std::slice::from_ref(&key));
        std::thread::sleep(Duration::from_millis(250));
        sent = Instant::now();
        a.renew().unwrap();
    }
    // Silent from here on. It can be ended at some point, and not before
    // its owner has stopped.
    let over = loop {
        phase();
        if watcher.end("a", &l.sid).is_ok() {
            break sent.elapsed();
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(!a.is_valid(&l.sid), "its owner still acts on it");
    assert!(over >= c.ttl, "{over:?}");
    // (It was read every sixth of a TTL.)
    assert!(over < Duration::from_millis(1600), "{over:?}");
    assert!(matches!(a.renew(), Err(FenceError::Lost { .. })));

    // A node that has only just come has to see that itself.
    let l = a.claim("v/y").unwrap();
    std::thread::sleep(Duration::from_millis(900));
    let n = node(&b, "n", c);
    let t = Instant::now();
    claim_within(&n, "v/y", Duration::from_secs(5));
    assert!(t.elapsed() >= Duration::from_millis(990));
    assert!(!a.is_valid(&l.sid));
}

#[test]
fn a_restarted_node_takes_its_cells_back_at_once_and_leaving_frees_them() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let c = cfg(5_000, 5_000);
    let old = node(&b, "a", c);
    let l = old.claim("v/x").unwrap();
    let again = node(&b, "a", c);
    let l2 = again.claim("v/x").unwrap();
    assert_eq!(l2.incarnation, l.incarnation + 1);
    assert!(matches!(old.renew(), Err(FenceError::Lost { .. })));

    let n = node(&b, "n", c);
    assert!(matches!(n.claim("v/x"), Err(FenceError::Held { .. })));
    again.close().unwrap();
    let t = Instant::now();
    loop {
        // Peers notice by listing sessions, every quarter TTL.
        let phases = n.directory().refresh().unwrap();
        if phases
            .iter()
            .all(|(node, _, p)| node != "a" || *p == SessionPhase::Gone)
        {
            break;
        }
        assert!(t.elapsed() < c.ttl / 2, "leave not noticed");
        std::thread::sleep(Duration::from_millis(20));
    }
    n.claim("v/x").unwrap();
}

#[test]
fn a_renewal_whose_answer_was_lost_is_recognized() {
    let inner: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let fb = Arc::new(FaultyBucket::new(inner, 11));
    let b: Arc<dyn ObjectStore> = fb.clone();
    let a = node(&b, "a", cfg(60_000, 10));
    let l = loop {
        if let Ok(l) = a.claim("v/x") {
            break l;
        }
    };
    // Half of all calls fail, before or after being applied.
    fb.set_fault_permille(500);
    let mut ok = 0;
    for _ in 0..300 {
        match a.renew() {
            Ok(_) => ok += 1,
            Err(FenceError::Lost { .. }) => panic!("took its own write for somebody else's"),
            Err(_) => {}
        }
    }
    assert!(ok > 50);
    assert!(a.is_valid(&l.sid));
}

/// Timed leases (written by builds before sessions, or by `LeaseManager`)
/// are honored, and a claim turns them into bound ones.
#[test]
fn timed_leases_are_honored_and_taken_over() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let c = cfg(200, 100);
    let old = LeaseManager::new(b.clone(), "old", c);
    let held = old.claim("v/x").unwrap();
    let n = node(&b, "n", c);
    assert!(matches!(n.claim("v/x"), Err(FenceError::Held { .. })));
    let got = claim_within(&n, "v/x", Duration::from_secs(5));
    assert_eq!(got.incarnation, held.incarnation + 1);
    assert!(matches!(old.renew(&held), Err(FenceError::Lost { .. })));
    // The other way round: a timed claimer waits for the session.
    assert!(matches!(old.claim("v/x"), Err(FenceError::Held { .. })));
    let back = old.claim_blocking("v/x", Duration::from_secs(5)).unwrap();
    assert_eq!(back.incarnation, got.incarnation + 1);
}

/// Many nodes over a store that fails, loses answers and is slow, with nodes
/// freezing for longer than TTL + hold and nodes cut off from the store. At
/// no instant may two nodes both believe they may serve one cell, and
/// incarnations only grow.
#[test]
fn never_two_owners_under_faults_freezes_and_cuts() {
    never_two_owners(cfg(120, 60));
}

/// The same with no hold, where a claim ends as soon as it has been seen
/// unchanged for a TTL.
#[test]
fn never_two_owners_without_a_hold() {
    never_two_owners(cfg(120, 0));
}

fn never_two_owners(c: LeaseConfig) {
    const NODES: usize = 5;
    const CELLS: usize = 12;
    let shared: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let stop = Arc::new(AtomicBool::new(false));
    let takeovers = Arc::new(AtomicU64::new(0));
    type Table = Arc<Mutex<HashMap<String, BoundLease>>>;
    let mut nodes: Vec<(Arc<NodeSession>, Table)> = Vec::new();
    let mut threads = Vec::new();
    let last_inc: Arc<Mutex<HashMap<String, u64>>> = Default::default();
    for i in 0..NODES {
        let fb = Arc::new(FaultyBucket::new(shared.clone(), 100 + i as u64));
        fb.set_fault_permille(60);
        fb.set_delay(Duration::from_millis(1));
        let b: Arc<dyn ObjectStore> = fb.clone();
        let s = Arc::new(node(&b, &format!("n{i}"), c));
        let table: Table = Default::default();
        nodes.push((s.clone(), table.clone()));
        let (stop, takeovers, last_inc) = (stop.clone(), takeovers.clone(), last_inc.clone());
        threads.push(std::thread::spawn(move || {
            let mut rng = 0x9e37_79b9_7f4a_7c15u64.wrapping_mul(i as u64 + 1);
            let mut roll = |n: u64| {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng % n
            };
            while !stop.load(Ordering::Relaxed) {
                let _ = s.renew();
                let sid = s.sid();
                table
                    .lock()
                    .unwrap()
                    .retain(|_, l| sid.as_deref() == Some(&*l.sid));
                for _ in 0..4 {
                    let id = format!("v/c{}", roll(CELLS as u64));
                    if table.lock().unwrap().contains_key(&id) {
                        if roll(10) == 0 {
                            let l = table.lock().unwrap().remove(&id).unwrap();
                            let _ = s.release(&l);
                        }
                        continue;
                    }
                    if let Ok(l) = s.claim(&id) {
                        let mut li = last_inc.lock().unwrap();
                        let e = li.entry(id.clone()).or_insert(0);
                        assert!(l.incarnation >= *e, "{id}: {} after {}", l.incarnation, *e);
                        *e = l.incarnation;
                        drop(li);
                        takeovers.fetch_add(1, Ordering::Relaxed);
                        table.lock().unwrap().insert(id, l);
                    }
                }
                match roll(40) {
                    // Frozen past TTL + hold, then carries on as if nothing
                    // had happened.
                    0 => std::thread::sleep(Duration::from_millis(260)),
                    1 => {
                        fb.set_mode(FaultMode::Down);
                        std::thread::sleep(Duration::from_millis(150));
                        fb.set_mode(FaultMode::Up);
                    }
                    _ => std::thread::sleep(Duration::from_millis(5)),
                }
            }
        }));
    }
    let t = Instant::now();
    let (mut checks, mut served) = (0u64, 0u64);
    while t.elapsed() < Duration::from_secs(12) {
        for k in 0..CELLS {
            let id = format!("v/c{k}");
            let mine: Vec<usize> = nodes
                .iter()
                .enumerate()
                .filter(|(_, (s, tab))| {
                    tab.lock()
                        .unwrap()
                        .get(&id)
                        .is_some_and(|l| s.is_valid(&l.sid))
                })
                .map(|(i, _)| i)
                .collect();
            assert!(mine.len() <= 1, "{id} served by {mine:?} at once");
            checks += 1;
            served += mine.len() as u64;
        }
        std::thread::yield_now();
    }
    stop.store(true, Ordering::Relaxed);
    for h in threads {
        h.join().unwrap();
    }
    let n = takeovers.load(Ordering::Relaxed);
    eprintln!(
        "{checks} checks, {n} claims, served {:.0}%",
        100.0 * served as f64 / checks as f64
    );
    assert!(n > 50 && served > 0);
}

/// Counts reads of keys under `session/`.
struct SessionReads(Arc<dyn ObjectStore>, AtomicU64);
impl ObjectStore for SessionReads {
    fn put(
        &self,
        k: &str,
        b: &[u8],
        c: sieveplate_store::PutCond,
    ) -> Result<String, sieveplate_store::ObjError> {
        self.0.put(k, b, c)
    }
    fn get(&self, k: &str) -> Result<Option<(Vec<u8>, String)>, sieveplate_store::ObjError> {
        if k.starts_with("session/") {
            self.1.fetch_add(1, Ordering::Relaxed);
        }
        self.0.get(k)
    }
    fn delete(&self, k: &str) -> Result<(), sieveplate_store::ObjError> {
        self.0.delete(k)
    }
    fn list(&self, p: &str) -> Result<Vec<String>, sieveplate_store::ObjError> {
        self.0.list(p)
    }
    fn list_candidates(&self, p: &str) -> Result<(Vec<String>, bool), sieveplate_store::ObjError> {
        self.0.list_candidates(p)
    }
    fn kind(&self) -> &'static str {
        self.0.kind()
    }
    fn durability_boundary(&self) -> &'static str {
        self.0.durability_boundary()
    }
}

/// A quorum never forgets a deleted key. Sessions that ended long ago must
/// not cost every node a read of each, and must not be taken for sessions;
/// a new session and the end of one are still noticed at once.
#[test]
fn ended_sessions_on_a_quorum_cost_nothing() {
    let backends = (0..3).map(|_| Arc::new(MemBucket::new()) as Arc<dyn ObjectStore>);
    let q: Arc<dyn ObjectStore> = Arc::new(
        sieveplate_store::QuorumStore::with_config(
            backends.collect(),
            sieveplate_store::QuorumConfig {
                fast_reads: true,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let c = cfg(1000, 50);
    const PAST: usize = 60;
    for i in 0..PAST {
        let n = node(&q, &format!("p{}", i % 3), c);
        n.claim("v/x").and_then(|l| n.release(&l)).unwrap();
        n.close().unwrap();
    }
    assert_eq!(q.list("session/").unwrap(), Vec::<String>::new());
    assert!(q.list_candidates("session/").unwrap().0.len() >= PAST);

    let counted = Arc::new(SessionReads(q.clone(), AtomicU64::new(0)));
    let dir = SessionDirectory::new(counted.clone(), "o", c);
    let t = Instant::now();
    while t.elapsed() < Duration::from_secs(3) {
        assert_eq!(dir.refresh().unwrap(), vec![]);
        std::thread::sleep(Duration::from_millis(10));
    }
    let reads = counted.1.load(Ordering::Relaxed);
    // At first soon again, then after twice as long each time.
    assert!(reads as usize <= PAST * 6, "{reads} reads");

    let a = node(&q, "a", c);
    let l = a.claim("v/x").unwrap();
    let phase_is = |want: SessionPhase| {
        let t = Instant::now();
        loop {
            let seen = dir.refresh().unwrap();
            if seen == vec![("a".to_string(), l.sid.to_string(), want.clone())] {
                return;
            }
            assert!(t.elapsed() < Duration::from_millis(900), "{seen:?}");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    phase_is(SessionPhase::Live);
    a.release(&l).unwrap();
    a.close().unwrap();
    phase_is(SessionPhase::Gone);
}

/// A claim starts with at least half a session ahead of it, also on a node
/// whose last renewal was a while ago: loading the cell takes time.
#[test]
fn a_claim_late_in_a_session_renews_it_first() {
    let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
    let c = cfg(4000, 50);
    let a = node(&b, "a", c);
    a.claim("v/first").unwrap();
    let before = a.valid_until().unwrap();
    a.claim("v/soon").unwrap();
    assert_eq!(a.valid_until().unwrap(), before, "no renewal needed yet");
    std::thread::sleep(Duration::from_millis(2300));
    let l = a.claim("v/late").unwrap();
    assert!(a.valid_until().unwrap() > before, "renewed before claiming");
    assert!(a.is_valid(&l.sid));
}

/// A bucket that takes its time to say that a new object is there.
struct SlowAnswer(MemBucket);

impl ObjectStore for SlowAnswer {
    fn put(&self, key: &str, bytes: &[u8], cond: PutCond) -> Result<String, ObjError> {
        let new = matches!(cond, PutCond::IfAbsent);
        let r = self.0.put(key, bytes, cond);
        if new {
            std::thread::sleep(Duration::from_millis(200));
        }
        r
    }
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjError> {
        self.0.get(key)
    }
    fn delete(&self, key: &str) -> Result<(), ObjError> {
        self.0.delete(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, ObjError> {
        self.0.list(prefix)
    }
    fn kind(&self) -> &'static str {
        "slow answers"
    }
    fn durability_boundary(&self) -> &'static str {
        "none"
    }
}

/// A node ends what an earlier process of its name left behind. While its own
/// first record is on its way it must not take that for one of those.
#[test]
fn a_session_that_is_being_opened_is_not_a_past_one() {
    let c = cfg(2000, 0);
    let b: Arc<dyn ObjectStore> = Arc::new(SlowAnswer(MemBucket::new()));
    let left = node(&b, "a", c).renew().unwrap();
    let a = Arc::new(node(&b, "a", c));
    let opening = {
        let a = a.clone();
        std::thread::spawn(move || a.renew().unwrap())
    };
    let mut early = 0;
    while !opening.is_finished() {
        for s in b.list("session/a/").unwrap() {
            let sid = s.rsplit('/').next().unwrap();
            let r = a.directory().end("a", sid);
            if *sid == *left {
                r.unwrap();
            } else {
                early += 1;
                assert!(matches!(r, Err(FenceError::Held { .. })), "{r:?}");
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(early > 0, "nobody looked while the record was on its way");
    let sid = opening.join().unwrap();
    assert_eq!(a.renew().unwrap(), sid);
    // Leaving for good is another matter.
    a.close().unwrap();
    assert!(b.list("session/a/").unwrap().is_empty());
}
