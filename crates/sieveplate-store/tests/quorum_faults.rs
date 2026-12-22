//! Fault tests for consensus over shared storage (`QuorumStore` +
//! `QuorumLog`): minority down, majority down, partitioned old leader,
//! crash between majority write and ack, stale backend, and a seeded
//! Rehearsal-style linearizability check of the replicated log.
//!
//! `QUORUM_SEEDS=N` sets the number of seeded runs (default 200; the
//! `objstore-fencing` workflow runs 1,000 in release), `QUORUM_SEED=S`
//! replays one. Every failure prints its seed. Thread interleaving is not
//! controlled, so a replay re-runs the same fault schedule, not the same
//! schedule of threads.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sieveplate_store::quorum::QuorumMutation;
use sieveplate_store::{
    FaultMode, FaultyBucket, LeaseConfig, LeaseManager, LogError, MemBucket, ObjError, ObjectStore,
    PutCond, QuorumConfig, QuorumLog, QuorumStore,
};

/// N shared "buckets", and per-client fault wrappers over them (a client's
/// wrapper being Down = that client is partitioned from that bucket).
struct Cluster {
    shared: Vec<Arc<MemBucket>>,
}

struct Client {
    wraps: Vec<Arc<FaultyBucket>>,
    store: Arc<QuorumStore>,
}

impl Cluster {
    fn new(n: usize) -> Self {
        Self {
            shared: (0..n).map(|_| Arc::new(MemBucket::new())).collect(),
        }
    }
    fn client(&self, seed: u64, m: QuorumMutation) -> Client {
        let wraps: Vec<Arc<FaultyBucket>> = self
            .shared
            .iter()
            .enumerate()
            .map(|(i, b)| Arc::new(FaultyBucket::new(b.clone(), seed * 31 + i as u64 + 1)))
            .collect();
        let cfg = QuorumConfig {
            op_timeout: Duration::from_secs(3),
            ..Default::default()
        };
        let store = Arc::new(
            QuorumStore::with_config(
                wraps
                    .iter()
                    .map(|w| w.clone() as Arc<dyn ObjectStore>)
                    .collect(),
                cfg,
            )
            .unwrap()
            .with_mutation(m),
        );
        Client { wraps, store }
    }
}

impl Client {
    fn down(&self, idx: &[usize]) {
        for (i, w) in self.wraps.iter().enumerate() {
            w.set_mode(if idx.contains(&i) {
                FaultMode::Down
            } else {
                FaultMode::Up
            });
        }
    }
    fn log(&self, holder: &str, cfg: LeaseConfig) -> QuorumLog {
        QuorumLog::new(self.store.clone(), "L", holder, cfg)
    }
}

/// The NEW leader's lease in takeover tests. Only the old leader's lease
/// has to run out for the takeover; the new leader must still hold its
/// lease at its first append, which a 30-100 ms lease did not on a slower
/// disk (review I7: two tests failed 3 of 3 runs on a 4-core VM).
const NEW_LEADER_TTL_MS: u64 = 2000;

/// The OLD leader's lease where it must still lead for its own appends
/// before the takeover. 50-100 ms ran out mid-test on a loaded machine
/// (8 test binaries on 4 cores: NotLeader in 197 of 200 runs); the
/// takeover only waits this long once.
const OLD_LEADER_TTL_MS: u64 = 1000;

fn lease(ttl_ms: u64, hold_ms: u64) -> LeaseConfig {
    LeaseConfig {
        ttl: Duration::from_millis(ttl_ms),
        loss_hold: Duration::from_millis(hold_ms),
        safety_margin: Duration::from_millis(0),
    }
}

#[test]
fn minority_down_writes_reads_and_takeover_continue() {
    for n in [3usize, 5] {
        let c = Cluster::new(n);
        let a = c.client(1, QuorumMutation::None);
        let b = c.client(2, QuorumMutation::None);
        let minority: Vec<usize> = (0..n / 2).collect();
        a.down(&minority);
        b.down(&minority);
        // Plain register ops.
        let e = a.store.put("k", b"v1", PutCond::IfAbsent).unwrap();
        assert_eq!(
            b.store.get("k").unwrap().unwrap(),
            (b"v1".to_vec(), e.clone())
        );
        b.store.put("k", b"v2", PutCond::IfMatch(e)).unwrap();
        // Log: A leads and appends, then "crashes" (stops renewing).
        let la = a.log("a", lease(OLD_LEADER_TTL_MS, 50));
        let mut ldr = la.elect(Duration::from_secs(2)).unwrap();
        let acked: Vec<u64> = (0..10)
            .map(|i| la.append(&mut ldr, format!("a{i}").as_bytes()).unwrap())
            .collect();
        // Takeover by B with the minority still down; a DIFFERENT minority
        // down for B than for A also works.
        b.down(&((n - n / 2)..n).collect::<Vec<_>>());
        let lb = b.log("b", lease(NEW_LEADER_TTL_MS, 50));
        let mut ldr_b = lb.elect(Duration::from_secs(5)).unwrap();
        assert!(ldr_b.ballot > ldr.ballot, "n={n}: takeover bumps ballot");
        let log = lb.entries().unwrap();
        for (i, idx) in acked.iter().enumerate() {
            assert_eq!(log[*idx as usize].1.data, format!("a{i}").into_bytes());
        }
        lb.append(&mut ldr_b, b"b0").unwrap();
        // The old leader (paused, still believes) is fenced.
        ldr.check_lease = false;
        assert!(matches!(
            la.append(&mut ldr, b"zombie"),
            Err(LogError::Deposed { .. })
        ));
    }
}

#[test]
fn majority_down_fails_cleanly_and_never_acks() {
    let c = Cluster::new(3);
    let a = c.client(3, QuorumMutation::None);
    let la = a.log("a", lease(2000, 100));
    let mut ldr = la.elect(Duration::from_secs(2)).unwrap();
    la.append(&mut ldr, b"before").unwrap();
    a.store.put("reg", b"old", PutCond::None).unwrap();
    a.down(&[0, 1]);
    for i in 0..20 {
        assert!(matches!(
            a.store
                .put("reg", format!("new{i}").as_bytes(), PutCond::None),
            Err(ObjError::Io(_))
        ));
        assert!(matches!(a.store.get("reg"), Err(ObjError::Io(_))));
    }
    assert!(matches!(
        la.append(&mut ldr, b"during"),
        Err(LogError::Unavailable(_))
    ));
    assert!(matches!(
        la.append(&mut ldr, b"x"),
        Err(LogError::NotLeader)
    ));
    // Heal: nothing from the outage was decided (prepare never reached a
    // majority, so no backend accepted it).
    a.down(&[]);
    assert_eq!(a.store.get("reg").unwrap().unwrap().0, b"old");
    la.reestablish(&mut ldr).unwrap();
    let datas: Vec<Vec<u8>> = la
        .entries()
        .unwrap()
        .into_iter()
        .map(|(_, e)| e.data)
        .collect();
    assert!(datas.contains(&b"before".to_vec()));
    assert!(!datas.contains(&b"during".to_vec()));
}

#[test]
fn partitioned_old_leader_cannot_commit_after_new_ballot() {
    let c = Cluster::new(3);
    let a = c.client(4, QuorumMutation::None);
    let b = c.client(5, QuorumMutation::None);
    let la = a.log("a", lease(OLD_LEADER_TTL_MS, 20));
    let lb = b.log("b", lease(NEW_LEADER_TTL_MS, 20));
    let mut old = la.elect(Duration::from_secs(2)).unwrap();
    la.append(&mut old, b"a0").unwrap();
    old.check_lease = false; // a paused leader that still believes
                             // A partitioned from everything but backend 0: no quorum, no commit.
    a.down(&[1, 2]);
    assert!(matches!(
        la.append(&mut old, b"a-partitioned"),
        Err(LogError::Unavailable(_))
    ));
    let mut new = lb.elect(Duration::from_secs(5)).unwrap();
    assert!(new.ballot > old.ballot);
    lb.append(&mut new, b"b0").unwrap();
    // Partition heals; the old leader re-runs recovery and tries again —
    // with its OLD ballot.
    a.down(&[]);
    match la.reestablish(&mut old) {
        Err(LogError::Deposed { by_ballot, .. }) => assert_eq!(by_ballot, new.ballot),
        other => panic!("old leader must be deposed, got {other:?}"),
    }
    assert!(matches!(
        la.append(&mut old, b"a1"),
        Err(LogError::NotLeader)
    ));
    lb.append(&mut new, b"b1").unwrap();
    let log = lb.entries().unwrap();
    let b0 = log.iter().position(|(_, e)| e.data == b"b0").unwrap();
    for (_, e) in &log[..b0] {
        assert!(e.ballot <= new.ballot);
    }
    assert!(!log.iter().any(|(_, e)| e.data == b"a-partitioned"));
}

#[test]
fn old_leader_append_after_barrier_is_rejected() {
    // The precise claim: once the new ballot's barrier is committed, an old
    // leader's append (lease ignored) never commits.
    let c = Cluster::new(5);
    let a = c.client(6, QuorumMutation::None);
    let b = c.client(7, QuorumMutation::None);
    let la = a.log("a", lease(30, 10));
    let lb = b.log("b", lease(NEW_LEADER_TTL_MS, 10));
    let mut old = la.elect(Duration::from_secs(2)).unwrap();
    old.check_lease = false;
    for i in 0..5 {
        la.append(&mut old, format!("a{i}").as_bytes()).unwrap();
    }
    let new = lb.elect(Duration::from_secs(5)).unwrap();
    for _ in 0..10 {
        assert!(matches!(
            la.append(&mut old, b"zombie"),
            Err(LogError::Deposed { .. }) | Err(LogError::NotLeader)
        ));
    }
    let log = lb.entries().unwrap();
    assert!(!log.iter().any(|(_, e)| e.data == b"zombie"));
    assert_eq!(log.last().unwrap().1.ballot, new.ballot);
}

#[test]
fn crash_between_majority_write_and_ack() {
    let c = Cluster::new(3);
    let a = c.client(8, QuorumMutation::None);
    let b = c.client(9, QuorumMutation::None);
    let la = a.log("a", lease(OLD_LEADER_TTL_MS, 20));
    let mut ldr = la.elect(Duration::from_secs(2)).unwrap();
    la.append(&mut ldr, b"acked").unwrap();
    a.store.crash_after_accept(1);
    // Decided on a majority, but the leader "crashed" before acking.
    assert!(matches!(
        la.append(&mut ldr, b"unacked"),
        Err(LogError::Unavailable(_))
    ));
    // New leader recovers from a majority: the decided entry is there, in
    // order, before the new barrier; the acked one too.
    let lb = b.log("b", lease(NEW_LEADER_TTL_MS, 20));
    let mut nb = lb.elect(Duration::from_secs(5)).unwrap();
    let log = lb.entries().unwrap();
    let pos = |d: &[u8]| log.iter().position(|(_, e)| e.data == d).unwrap();
    assert!(pos(b"acked") < pos(b"unacked"));
    let barrier = log
        .iter()
        .position(|(_, e)| e.barrier && e.ballot == nb.ballot)
        .unwrap();
    assert!(pos(b"unacked") < barrier);
    lb.append(&mut nb, b"after").unwrap();
    // Same window on a plain register: the write is decided; a later read
    // sees it, and the writer's retry with IfAbsent reports the conflict.
    a.store.crash_after_accept(1);
    assert!(a.store.put("r", b"x", PutCond::IfAbsent).is_err());
    assert_eq!(b.store.get("r").unwrap().unwrap().0, b"x");
}

#[test]
fn stale_backend_never_serves_an_old_value() {
    let c = Cluster::new(3);
    let w = c.client(10, QuorumMutation::None);
    w.store.put("k", b"v1", PutCond::None).unwrap();
    // The put returns once a majority accepted; the third backend's write
    // may still be in flight. Freeze the snapshot only after every backend
    // holds v1, or the frozen etag is older than the real one and backend 2
    // (correctly) rejects the next prepare, leaving no majority.
    wait_everywhere(&c, "k", b"v1");
    // Backend 2 starts serving a frozen snapshot (v1) to everybody; backend
    // 1 misses the next write.
    let r = c.client(11, QuorumMutation::None);
    w.wraps[2].set_mode(FaultMode::StaleReads);
    r.wraps[2].set_mode(FaultMode::StaleReads);
    w.wraps[1].set_mode(FaultMode::Down);
    w.store.put("k", b"v2", PutCond::None).unwrap();
    w.wraps[1].set_mode(FaultMode::Up);
    // Backends: 0 = v2, 1 = v1 (lagging), 2 = v2 but GETs say v1. A naive
    // majority-of-GETs read would answer v1. The quorum read must say v2,
    // every time, and repair backend 1.
    for _ in 0..20 {
        assert_eq!(r.store.get("k").unwrap().unwrap().0, b"v2");
    }
    let raw = c.shared[1].get("k").unwrap().unwrap().0;
    assert!(
        raw.ends_with(b"v2"),
        "read repair should have written v2 to the laggard"
    );
}

/// Wait until every shared backend's record for `key` ends with `val`.
fn wait_everywhere(c: &Cluster, key: &str, val: &[u8]) {
    let t0 = std::time::Instant::now();
    while !c.shared.iter().all(|b| {
        b.get(key)
            .ok()
            .flatten()
            .is_some_and(|(v, _)| v.ends_with(val))
    }) {
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "{key} never reached all backends"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn late_straggler_cannot_cost_a_stale_backend() {
    // The cause of the rare failure of the test above, replayed on demand.
    // A phase returns at a majority and its stragglers finish in the
    // background. A straggler that updated the client's etag cache AFTER a
    // later step put back an etag the backend no longer had. A backend
    // serving stale GETs cannot be re-read past that, so it was lost to
    // this client: with one other backend down, no majority, and the next
    // write failed. Fixed in the store (cache updates only replace the
    // entry they started from), not in this test.
    let c = Cluster::new(3);
    let w = c.client(14, QuorumMutation::None);
    // v1's steps on backend 2 (the stragglers) hold their cache update.
    let gate = w.store.hold_cache_updates(2);
    w.store.put("k", b"v1", PutCond::None).unwrap();
    assert!(
        gate.wait_settled(Duration::from_secs(10)) >= 1,
        "backend 2's accept of v1 should be held"
    );
    w.store.clear_cache_gate(2);
    wait_everywhere(&c, "k", b"v1");
    // Backend 2 now serves a frozen snapshot; backend 1 is down.
    w.wraps[2].set_mode(FaultMode::StaleReads);
    w.wraps[1].set_mode(FaultMode::Down);
    // A later step writes backend 2 (a read's prepare round) and caches
    // the new etag...
    assert_eq!(w.store.get("k").unwrap().unwrap().0, b"v1");
    // ...then the stragglers finish their cache updates.
    gate.release();
    // Backends 0 and 2 are a majority: the write must go through.
    w.store.put("k", b"v2", PutCond::None).unwrap();
    assert_eq!(w.store.get("k").unwrap().unwrap().0, b"v2");
    w.wraps[1].set_mode(FaultMode::Up);
    let r = c.client(15, QuorumMutation::None);
    assert_eq!(r.store.get("k").unwrap().unwrap().0, b"v2");
}

#[test]
fn checkpoint_store_and_leases_over_quorum_with_failing_backend_rotation() {
    // Rotate which backend is down while checkpoints and lease renewals run:
    // every acknowledged checkpoint is readable afterwards.
    let c = Cluster::new(3);
    let a = c.client(12, QuorumMutation::None);
    let ck = sieveplate_store::CheckpointStore::new(a.store.clone());
    let lm = LeaseManager::new(a.store.clone(), "a", lease(5000, 100));
    let mut h = lm.claim("cell").unwrap();
    let mut last = None;
    for i in 0..30u64 {
        a.down(&[(i % 3) as usize]);
        let seq = ck.put("v/c", h.incarnation, &i.to_le_bytes()).unwrap();
        last = Some((seq, i));
        h = lm.renew(&h).unwrap();
    }
    a.down(&[]);
    let fresh = c.client(13, QuorumMutation::None);
    let got = sieveplate_store::CheckpointStore::new(fresh.store.clone())
        .get("v/c")
        .unwrap()
        .unwrap();
    let (seq, i) = last.unwrap();
    assert_eq!((got.1, got.2), (seq, i.to_le_bytes().to_vec()));
}

// ------------------------------------------------------------ rehearsal

/// (index, ballot, payload) of every acknowledged append.
type Acks = Arc<Mutex<Vec<(u64, u64, Vec<u8>)>>>;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

/// One seeded run: 3 would-be leaders (lease ignored once elected, so
/// zombies keep appending), random per-client partitions (minority or
/// majority), random dropped requests / lost replies, tiny leases forcing
/// constant takeovers. Checks: no index acked twice, every ack in the final
/// log with its data, ballots non-decreasing, no payload twice.
fn rehearse(seed: u64, m: QuorumMutation) -> Result<(usize, u64), String> {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let n = if rng.below(2) == 0 { 3 } else { 5 };
    let c = Cluster::new(n);
    let acks: Acks = Arc::new(Mutex::new(Vec::new()));
    let mut hs = Vec::new();
    for actor in 0..3u64 {
        let cl = c.client(seed * 7 + actor, m);
        let fault = rng.below(120) as u32;
        let aseed = rng.next();
        let acks = acks.clone();
        hs.push(std::thread::spawn(move || {
            let mut r = Rng(aseed | 1);
            for w in &cl.wraps {
                w.set_fault_permille(fault);
            }
            let log = cl.log(&format!("n{actor}"), lease(2 + r.below(4), r.below(3)));
            let mut leader = None;
            for op in 0..24u64 {
                // Re-partition this client now and then.
                if r.below(5) == 0 {
                    let k = r.below(n as u64 / 2 + 2) as usize; // sometimes a majority
                    let mut down = Vec::new();
                    while down.len() < k {
                        let i = r.below(n as u64) as usize;
                        if !down.contains(&i) {
                            down.push(i);
                        }
                    }
                    cl.down(&down);
                } else if r.below(4) == 0 {
                    cl.down(&[]);
                }
                if leader.is_none() {
                    match log.elect(Duration::from_millis(30)) {
                        Ok(mut l) => {
                            l.check_lease = false;
                            leader = Some(l);
                        }
                        Err(_) => continue,
                    }
                }
                let l = leader.as_mut().unwrap();
                let data = format!("n{actor}-{op}").into_bytes();
                match log.append(l, &data) {
                    Ok(idx) => acks.lock().unwrap().push((idx, l.ballot, data)),
                    Err(LogError::Unavailable(_)) => {
                        if log.reestablish(l).is_err() {
                            leader = None;
                        }
                    }
                    Err(_) => leader = None,
                }
                if r.below(6) == 0 {
                    std::thread::sleep(Duration::from_micros(r.below(3000)));
                }
            }
        }));
    }
    for h in hs {
        h.join().map_err(|_| "actor panicked".to_string())?;
    }
    let reader = c.client(seed * 7 + 99, QuorumMutation::None);
    let log = QuorumLog::new(reader.store.clone(), "L", "reader", lease(10, 0));
    let entries = log.entries().map_err(|e| format!("final scan: {e}"))?;
    let acks = acks.lock().unwrap();
    let mut by_idx: HashMap<u64, &(u64, u64, Vec<u8>)> = HashMap::new();
    for a in acks.iter() {
        if let Some(prev) = by_idx.insert(a.0, a) {
            return Err(format!(
                "index {} acked twice: {:?} (ballot {}) and {:?} (ballot {})",
                a.0,
                String::from_utf8_lossy(&prev.2),
                prev.1,
                String::from_utf8_lossy(&a.2),
                a.1
            ));
        }
        match entries.get(a.0 as usize) {
            Some((i, e)) if *i == a.0 && e.data == a.2 && e.ballot == a.1 => {}
            other => {
                return Err(format!(
                    "acked index {} ({:?}) lost or changed: final {:?}",
                    a.0,
                    String::from_utf8_lossy(&a.2),
                    other.map(|(_, e)| String::from_utf8_lossy(&e.data).to_string())
                ))
            }
        }
    }
    let mut seen = std::collections::HashSet::new();
    let mut prev_ballot = 0;
    for (i, e) in &entries {
        if e.ballot < prev_ballot {
            return Err(format!(
                "ballot went backwards at index {i}: {} after {prev_ballot}",
                e.ballot
            ));
        }
        prev_ballot = e.ballot;
        if !e.barrier && !seen.insert(e.data.clone()) {
            return Err(format!("payload {:?} committed twice", e.data));
        }
    }
    Ok((acks.len(), prev_ballot))
}

fn seeds() -> Vec<u64> {
    match std::env::var("QUORUM_SEED") {
        Ok(s) => vec![s.parse().expect("QUORUM_SEED must be a u64")],
        Err(_) => {
            let n: u64 = std::env::var("QUORUM_SEEDS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(200);
            (1..=n).collect()
        }
    }
}

#[test]
fn rehearsal_replicated_log_linearizable_under_faults() {
    let t = std::time::Instant::now();
    let mut failures = Vec::new();
    let seeds = seeds();
    let (mut acked, mut ballots) = (0usize, 0u64);
    for &s in &seeds {
        match rehearse(s, QuorumMutation::None) {
            Ok((a, b)) => {
                acked += a;
                ballots += b;
            }
            Err(e) => {
                eprintln!(
                "QUORUM REHEARSAL FAILURE seed={s}: {e}\n  replay: QUORUM_SEED={s} cargo test --release -p sieveplate-store --test quorum_faults rehearsal"
            );
                failures.push(s);
            }
        }
    }
    eprintln!(
        "quorum rehearsal: {} seeds in {:?}, {} failed; {acked} acked appends checked, {ballots} leader ballots",
        seeds.len(),
        t.elapsed(),
        failures.len()
    );
    assert!(failures.is_empty(), "failing seeds: {failures:?}");
}

/// The harness must FAIL on planted consensus bugs.
#[test]
fn rehearsal_catches_planted_consensus_bugs() {
    for m in [QuorumMutation::QuorumOfOne, QuorumMutation::IgnoreAccepted] {
        let caught = (1..=300u64).find(|&s| rehearse(s, m).is_err());
        eprintln!("mutation {m:?}: first failing seed {caught:?}");
        assert!(
            caught.is_some(),
            "planted bug {m:?} not detected in 300 seeds"
        );
    }
}
