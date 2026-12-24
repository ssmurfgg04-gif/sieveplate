//! Liveness under contention and background blob puts.
//!
//! * Proposers racing on one key on slow backends: losing conditional
//!   writes to each other is contention, not a backend failure. Before the
//!   fix, a proposer that lost `acceptor_retries` times in a row on a live
//!   backend counted it as failed, so with one backend down every racer of
//!   an `IfAbsent` could give up and the key got no owner at all (seen on
//!   the Intel Mac runner: 8 racers, 0 winners).
//! * On a backend whose writes are slow and serialized (a disk fsyncing
//!   under its lock, as on the Intel Mac), one round takes 100 ms or more.
//!   The retry pause was capped near 13 ms, so racers kept pre-empting each
//!   other until all of them hit `op_timeout` (livelock, 0 winners). The
//!   pause is now measured in rounds.
//! * A blob put returns at a majority and the other backends' puts finish
//!   in the background. Before the fix, a delete that came meanwhile was
//!   undone on the slow backend when its put landed, and the blob stayed
//!   listed for good (seen as two checkpoint data objects instead of one).
//! * Blob listings took the first majority to answer. That majority could
//!   be a stale-read backend plus the one whose put was still in flight,
//!   and miss a blob a majority held (seen as zero data objects).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

use sieveplate_store::{
    FaultMode, FaultyBucket, FsBucket, MemBucket, ObjError, ObjectStore, PutCond, QuorumConfig,
    QuorumStore,
};

fn tmpdir(tag: &str) -> std::path::PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!(
        "sieve-contention-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

/// Every backend call takes `delay` (a slow disk or network), widening the
/// window between an acceptor read and its conditional write.
fn slow(
    inner: Arc<dyn ObjectStore>,
    seed: u64,
    delay: Duration,
    mode: FaultMode,
) -> Arc<dyn ObjectStore> {
    let f = FaultyBucket::new(inner, seed);
    f.set_delay(delay);
    f.set_mode(mode);
    Arc::new(f)
}

/// Puts take `delay`; every other call is immediate (a backend that is
/// slow to accept writes, such as one fsyncing a large object).
struct SlowPuts {
    inner: Arc<MemBucket>,
    delay: Duration,
}

impl ObjectStore for SlowPuts {
    fn put(&self, key: &str, bytes: &[u8], cond: PutCond) -> Result<String, ObjError> {
        std::thread::sleep(self.delay);
        self.inner.put(key, bytes, cond)
    }
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjError> {
        self.inner.get(key)
    }
    fn delete(&self, key: &str) -> Result<(), ObjError> {
        self.inner.delete(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, ObjError> {
        self.inner.list(prefix)
    }
    fn kind(&self) -> &'static str {
        "slow-puts"
    }
    fn durability_boundary(&self) -> &'static str {
        "memory"
    }
}

/// 3 mem buckets; puts on the third take `delay`.
fn mem3_slow_third(delay: Duration) -> (Vec<Arc<MemBucket>>, QuorumStore) {
    let raw: Vec<Arc<MemBucket>> = (0..3).map(|_| Arc::new(MemBucket::new())).collect();
    let bs: Vec<Arc<dyn ObjectStore>> = raw
        .iter()
        .enumerate()
        .map(|(i, m)| {
            let delay = if i == 2 { delay } else { Duration::ZERO };
            Arc::new(SlowPuts {
                inner: m.clone(),
                delay,
            }) as Arc<dyn ObjectStore>
        })
        .collect();
    (raw, QuorumStore::new(bs).unwrap())
}

/// Writes hold a lock while they wait `delay` (an fsync under the bucket's
/// lock, so racing writes queue up); reads are immediate. `down` fails
/// every call.
struct FsyncUnderLock {
    inner: MemBucket,
    lock: Mutex<()>,
    delay: Duration,
    down: bool,
}

impl FsyncUnderLock {
    fn check(&self) -> Result<(), ObjError> {
        if self.down {
            return Err(ObjError::Io("backend down".into()));
        }
        Ok(())
    }
}

impl ObjectStore for FsyncUnderLock {
    fn put(&self, key: &str, bytes: &[u8], cond: PutCond) -> Result<String, ObjError> {
        self.check()?;
        let _g = self.lock.lock().unwrap();
        std::thread::sleep(self.delay);
        self.inner.put(key, bytes, cond)
    }
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjError> {
        self.check()?;
        self.inner.get(key)
    }
    fn delete(&self, key: &str) -> Result<(), ObjError> {
        self.check()?;
        let _g = self.lock.lock().unwrap();
        std::thread::sleep(self.delay);
        self.inner.delete(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, ObjError> {
        self.check()?;
        self.inner.list(prefix)
    }
    fn kind(&self) -> &'static str {
        "fsync-under-lock"
    }
    fn durability_boundary(&self) -> &'static str {
        "memory"
    }
}

/// Delays on puts and on listings, over any bucket.
struct SlowOps {
    inner: Arc<dyn ObjectStore>,
    put: Duration,
    list: Duration,
}

impl ObjectStore for SlowOps {
    fn put(&self, key: &str, bytes: &[u8], cond: PutCond) -> Result<String, ObjError> {
        std::thread::sleep(self.put);
        self.inner.put(key, bytes, cond)
    }
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjError> {
        self.inner.get(key)
    }
    fn delete(&self, key: &str) -> Result<(), ObjError> {
        self.inner.delete(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, ObjError> {
        std::thread::sleep(self.list);
        self.inner.list(prefix)
    }
    fn kind(&self) -> &'static str {
        "slow-ops"
    }
    fn durability_boundary(&self) -> &'static str {
        "memory"
    }
}

/// Few conditional-write retries per step, so racers exhaust them often.
fn cfg() -> QuorumConfig {
    QuorumConfig {
        acceptor_retries: 1,
        ..QuorumConfig::default()
    }
}

/// 3 fs dirs, one down: both live backends are needed for a majority.
fn fs3_one_down(delay: Duration) -> QuorumStore {
    let bs = (0..3)
        .map(|i| {
            let fs: Arc<dyn ObjectStore> = Arc::new(FsBucket::open(tmpdir("fs3")).unwrap());
            let mode = if i == 1 {
                FaultMode::Down
            } else {
                FaultMode::Up
            };
            slow(fs, i + 1, delay, mode)
        })
        .collect();
    QuorumStore::with_config(bs, cfg()).unwrap()
}

/// 5 mem buckets, one down and one serving stale reads.
fn mem5_down_stale(delay: Duration) -> QuorumStore {
    let bs = (0..5)
        .map(|i| {
            let mode = match i {
                0 => FaultMode::Down,
                3 => FaultMode::StaleReads,
                _ => FaultMode::Up,
            };
            slow(Arc::new(MemBucket::new()), i + 11, delay, mode)
        })
        .collect();
    QuorumStore::with_config(bs, cfg()).unwrap()
}

/// `n` threads race `IfAbsent` on one key; returns (winners, errors that
/// were not a plain lost race).
fn race(q: &Arc<QuorumStore>, key: &str, n: usize) -> (usize, Vec<String>) {
    let bar = Arc::new(Barrier::new(n));
    let hs: Vec<_> = (0..n)
        .map(|i| {
            let (q, bar, key) = (q.clone(), bar.clone(), key.to_string());
            std::thread::spawn(move || {
                bar.wait();
                q.put(&key, &[i as u8], PutCond::IfAbsent)
            })
        })
        .collect();
    let (mut wins, mut odd) = (0, Vec::new());
    for h in hs {
        match h.join().unwrap() {
            Ok(_) => wins += 1,
            Err(ObjError::PreconditionFailed) => {}
            Err(e) => odd.push(e.to_string()),
        }
    }
    (wins, odd)
}

#[test]
fn if_absent_race_on_slow_backends_has_exactly_one_winner() {
    let delay = Duration::from_millis(2);
    for (name, mk) in [
        ("fs3, one down", fs3_one_down as fn(Duration) -> QuorumStore),
        ("mem5, one down, one stale", mem5_down_stale),
    ] {
        let q = Arc::new(mk(delay));
        for round in 0..25 {
            let key = format!("race/{round}");
            let (wins, odd) = race(&q, &key, 8);
            assert_eq!(
                wins, 1,
                "{name}, round {round}: winners; other errors: {odd:?}"
            );
            // The key is owned, and the winner's value is what everyone reads.
            assert!(q.get(&key).unwrap().is_some(), "{name}, round {round}");
        }
    }
}

/// Threads of one process take turns; separate clients (other nodes) cannot.
/// Their rounds do collide, and still exactly one wins.
#[test]
fn if_absent_race_of_separate_clients_has_exactly_one_winner() {
    let mems: Vec<Arc<dyn ObjectStore>> = (0..3).map(|_| Arc::new(MemBucket::new()) as _).collect();
    let clients: Vec<QuorumStore> = (0..5)
        .map(|c| {
            let over = |(i, m): (usize, &Arc<dyn ObjectStore>)| {
                let delay = Duration::from_millis(1 + i as u64);
                slow(m.clone(), (c * 3 + i) as u64 + 1, delay, FaultMode::Up)
            };
            QuorumStore::with_config(mems.iter().enumerate().map(over).collect(), cfg()).unwrap()
        })
        .collect();
    for round in 0..15 {
        let key = format!("race/{round}");
        let bar = Barrier::new(clients.len());
        let got: Vec<Result<String, ObjError>> = std::thread::scope(|s| {
            let (bar, key) = (&bar, &key);
            let hs: Vec<_> = clients
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    s.spawn(move || {
                        bar.wait();
                        c.put(key, &[i as u8], PutCond::IfAbsent)
                    })
                })
                .collect();
            hs.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let wins = got.iter().filter(|r| r.is_ok()).count();
        assert_eq!(wins, 1, "round {round}: {got:?}");
    }
}

#[test]
fn if_absent_race_on_serialized_slow_writes_decides_in_time() {
    // 15 ms per write, queued per backend; one of 3 backends down. With the
    // old fixed retry pause, most rounds hit the 10 s timeout with no winner.
    let q = Arc::new(
        QuorumStore::new(
            (0..3)
                .map(|i| {
                    Arc::new(FsyncUnderLock {
                        inner: MemBucket::new(),
                        lock: Mutex::new(()),
                        delay: Duration::from_millis(15),
                        down: i == 1,
                    }) as Arc<dyn ObjectStore>
                })
                .collect(),
        )
        .unwrap(),
    );
    for round in 0..4 {
        let key = format!("slow/{round}");
        let t = std::time::Instant::now();
        let (wins, odd) = race(&q, &key, 8);
        assert_eq!(
            wins,
            1,
            "round {round} ({:?}): other errors: {odd:?}",
            t.elapsed()
        );
    }
}

#[test]
fn blob_delete_is_not_undone_by_a_late_background_put() {
    // Backend 2 is slow to take puts: put_blob returns once 0 and 1 have
    // it, and the put on 2 lands after the delete below.
    let (raw, q) = mem3_slow_third(Duration::from_millis(150));
    for i in 0..3 {
        let key = format!("ckpt/c/d-{i}");
        q.put_blob(&key, b"data").unwrap();
        q.delete_blob(&key).unwrap();
    }
    // Let the slow backend's puts (and their clean-up) land.
    std::thread::sleep(Duration::from_millis(1500));
    for (i, m) in raw.iter().enumerate() {
        assert_eq!(m.list("").unwrap(), Vec::<String>::new(), "backend {i}");
    }
    assert!(q.list("ckpt/").unwrap().is_empty());
}

#[test]
fn blob_put_after_delete_of_same_key_survives() {
    // Write-once keys may still be put again after a delete (a writer that
    // lost a race and retried): the new put must stay, everywhere.
    let (raw, q) = mem3_slow_third(Duration::from_millis(100));
    q.put_blob("b/k", b"v").unwrap();
    q.delete_blob("b/k").unwrap();
    q.put_blob("b/k", b"v").unwrap();
    std::thread::sleep(Duration::from_millis(1000));
    for (i, m) in raw.iter().enumerate() {
        assert_eq!(
            m.list("").unwrap(),
            vec!["qblob/b/k".to_string()],
            "backend {i}"
        );
    }
    assert_eq!(q.get_blob("b/k").unwrap().as_deref(), Some(&b"v"[..]));
}

#[test]
fn blob_listing_sees_a_majority_blob_past_a_stale_backend() {
    // Backend 0 serves stale reads (its listing is frozen, empty), backend
    // 1 holds the blob but lists slowly, backend 2's put is still in
    // flight. The first two listings to answer (0 and 2) miss the blob.
    let ms = Duration::from_millis;
    let stale = FaultyBucket::new(Arc::new(MemBucket::new()), 1);
    stale.set_mode(FaultMode::StaleReads);
    let q = QuorumStore::new(vec![
        Arc::new(stale) as Arc<dyn ObjectStore>,
        Arc::new(SlowOps {
            inner: Arc::new(MemBucket::new()),
            put: ms(0),
            list: ms(200),
        }),
        Arc::new(SlowOps {
            inner: Arc::new(MemBucket::new()),
            put: ms(1000),
            list: ms(0),
        }),
    ])
    .unwrap();
    q.put_blob("ckpt/c/d-1", b"data").unwrap();
    assert_eq!(q.list("ckpt/").unwrap(), vec!["ckpt/c/d-1".to_string()]);
}

/// Conditional writes to the backends, counted.
struct CountPuts(Arc<dyn ObjectStore>, AtomicUsize);
impl ObjectStore for CountPuts {
    fn put(&self, key: &str, bytes: &[u8], cond: PutCond) -> Result<String, ObjError> {
        self.1.fetch_add(1, Ordering::Relaxed);
        self.0.put(key, bytes, cond)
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
        self.0.kind()
    }
    fn durability_boundary(&self) -> &'static str {
        self.0.durability_boundary()
    }
}

/// A node rewrites its session record without a pause while the others read
/// it. Reads that catch it between two backends must not start a round of
/// their own: that rejects the writer's and holds up both. (Before the fix
/// a third of the reads did, and a takeover on three loaded stores waited
/// up to 10 s for "no decision".)
#[test]
fn readers_of_a_busy_record_do_not_compete_with_its_writer() {
    let mems: Vec<Arc<dyn ObjectStore>> = (0..3).map(|_| Arc::new(MemBucket::new()) as _).collect();
    let cfg = QuorumConfig {
        fast_reads: true,
        ..QuorumConfig::default()
    };
    let over = |delay: [u64; 3]| -> Vec<Arc<dyn ObjectStore>> {
        let ms = |i: usize| Duration::from_millis(delay[i]);
        (0..3)
            .map(|i| slow(mems[i].clone(), i as u64 + 1, ms(i), FaultMode::Up))
            .collect()
    };
    // Its writes reach the backends at different times.
    let w = QuorumStore::with_config(over([1, 3, 6]), cfg).unwrap();
    let counters: Vec<Arc<CountPuts>> = over([1, 1, 1])
        .into_iter()
        .map(|b| Arc::new(CountPuts(b, AtomicUsize::new(0))))
        .collect();
    let r = QuorumStore::with_config(counters.iter().map(|c| c.clone() as _).collect(), cfg);
    let r = r.unwrap();
    let mut etag = w.put("session/a/1", b"0", PutCond::IfAbsent).unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    let reads = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..3 {
            s.spawn(|| {
                let mut last = 0;
                while !stop.load(Ordering::Relaxed) {
                    let (b, _) = r.get("session/a/1").unwrap().unwrap();
                    let v: usize = String::from_utf8(b).unwrap().parse().unwrap();
                    assert!(v >= last, "went back from {last} to {v}");
                    last = v;
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        for i in 1..=150usize {
            let body = i.to_string();
            etag = w
                .put("session/a/1", body.as_bytes(), PutCond::IfMatch(etag))
                .unwrap();
        }
        stop.store(true, Ordering::Relaxed);
    });
    let reads = reads.into_inner();
    let puts: usize = counters.iter().map(|c| c.1.load(Ordering::Relaxed)).sum();
    // A full round is at least three.
    println!("{puts} writes by {reads} reads");
    assert!(puts / 3 <= reads / 20, "{puts} writes by {reads} reads");
}
