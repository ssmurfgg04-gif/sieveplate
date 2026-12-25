//! Saves committed through a node session survive anything the node does
//! afterwards: dying, freezing, being cut off, or being taken for dead.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sieveplate_store::replica_journal::ReplicaJournal;
use sieveplate_store::savelog::{Part, Save};
use sieveplate_store::session::{
    BoundLease, NodeSession, ReplicaChange, SessionDirectory, SessionPhase,
};
use sieveplate_store::{
    CheckpointStore, FaultMode, FaultyBucket, FenceError, LeaseConfig, MemBucket, ObjectStore,
};

type ObjResult<T> = Result<T, sieveplate_store::ObjError>;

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

fn mem() -> Arc<dyn ObjectStore> {
    Arc::new(MemBucket::new())
}

/// A state: the value, padded to `len`. A large one differs in a few places
/// from that of the value before, and now and then everywhere.
fn state(v: u64, len: usize) -> Vec<u8> {
    let len = len.max(8);
    let pad = |i: usize| ((i as u64 * 31 / 7) ^ (v / 9)) as u8;
    let mut b: Vec<u8> = (0..len).map(pad).collect();
    b[..8].copy_from_slice(&v.to_le_bytes());
    if len > 1000 {
        let at = (v as usize * 97) % (len - 20);
        b[at.max(8)..at.max(8) + 12].fill(v as u8);
    }
    b
}

/// The value of a state, which has to be right down to the last byte.
fn value(b: &[u8]) -> u64 {
    let v = u64::from_le_bytes(b[..8].try_into().unwrap());
    assert!(b == state(v, b.len()), "a damaged state at {v}");
    v
}

fn parts(saves: &[Save]) -> Vec<Part> {
    saves.iter().map(Save::part).collect()
}

fn save(n: &NodeSession, l: &BoundLease, v: u64, len: usize) -> Result<(), FenceError> {
    let s = n.number(&l.sid, vec![(l.id.clone(), l.incarnation, state(v, len))])?;
    n.commit(&l.sid, &s, ReplicaChange::Keep)
}

/// Claim as a new owner does: claim, fence, read.
fn take(n: &NodeSession, ck: &CheckpointStore, id: &str) -> Result<(BoundLease, u64), FenceError> {
    let l = n.claim(id)?;
    let v = ck.fence_and_get(id, l.incarnation)?;
    Ok((l, v.map_or(0, |b| value(&b))))
}

fn take_within(n: &NodeSession, ck: &CheckpointStore, id: &str, t: Duration) -> (BoundLease, u64) {
    let end = Instant::now() + t;
    loop {
        match take(n, ck, id) {
            Ok(x) => return x,
            Err(e) if Instant::now() >= end => panic!("{id}: {e}"),
            Err(_) => std::thread::sleep(Duration::from_millis(5)),
        }
    }
}

#[test]
fn a_batch_is_one_write_and_survives_the_node() {
    for len in [16usize, 9_000] {
        let b = mem();
        let c = cfg(600, 50);
        let a = node(&b, "a", c);
        let ids: Vec<String> = (0..20).map(|i| format!("v/c{i}")).collect();
        let leases: Vec<BoundLease> = ids.iter().map(|i| a.claim(i).unwrap()).collect();
        for round in 1..=40u64 {
            let states = leases
                .iter()
                .enumerate()
                // Half the cells are saved every time, the others once.
                .filter(|(i, _)| i % 2 == 0 || round == 1)
                .map(|(_, l)| (l.id.clone(), l.incarnation, state(round, len)))
                .collect();
            let s = a.number(&leases[0].sid, states).unwrap();
            a.commit(&leases[0].sid, &s, ReplicaChange::Keep).unwrap();
        }
        let packs = b.list("pack/").unwrap().len();
        assert_eq!(packs == 0, len == 16, "{packs} packs");
        assert!(packs <= 18, "{packs} packs pile up");
        // Nothing saved for a TTL: a fold empties the log.
        if len > 16 {
            let t = Instant::now();
            while t.elapsed() < c.ttl {
                a.renew().unwrap();
                std::thread::sleep(Duration::from_millis(20));
            }
            a.renew().unwrap();
            assert_eq!(a.fold(), ids.len());
        }
        drop(a);
        let n = node(&b, "n", c);
        let ck = CheckpointStore::new(b.clone());
        for (i, id) in ids.iter().enumerate() {
            let (_, v) = take_within(&n, &ck, id, Duration::from_secs(5));
            assert_eq!(v, if i % 2 == 0 { 40 } else { 1 }, "{id}");
        }
        assert!(b.list("pack/").unwrap().is_empty(), "packs left behind");
    }
}

/// Counts the bytes written, by the first part of the key.
struct Written(Arc<dyn ObjectStore>, Mutex<HashMap<String, usize>>);
impl ObjectStore for Written {
    fn put(&self, k: &str, b: &[u8], c: sieveplate_store::PutCond) -> ObjResult<String> {
        let kind = k.split('/').next().unwrap().to_string();
        *self.1.lock().unwrap().entry(kind).or_default() += b.len();
        self.0.put(k, b, c)
    }
    fn get(&self, k: &str) -> ObjResult<Option<(Vec<u8>, String)>> {
        self.0.get(k)
    }
    fn delete(&self, k: &str) -> ObjResult<()> {
        self.0.delete(k)
    }
    fn list(&self, p: &str) -> ObjResult<Vec<String>> {
        self.0.list(p)
    }
    fn kind(&self) -> &'static str {
        self.0.kind()
    }
    fn durability_boundary(&self) -> &'static str {
        self.0.durability_boundary()
    }
}

/// A large state is written once. After that a save costs what changed, also
/// if the cell rests in between, and nothing piles up in the bucket.
#[test]
fn a_save_of_a_large_state_writes_what_changed() {
    const LEN: usize = 1 << 20;
    // A state of its own: one entry more each time.
    let state = |v: u64| {
        let mut b: Vec<u8> = (0..LEN).map(|i| (i * 31 / 7) as u8).collect();
        b[..8].copy_from_slice(&v.to_le_bytes());
        b.extend((0..v * 100).map(|i| (i / 100) as u8));
        b
    };
    let w = Arc::new(Written(mem(), Mutex::default()));
    let b: Arc<dyn ObjectStore> = w.clone();
    let c = cfg(3000, 50);
    let a = node(&b, "a", c);
    let l = a.claim("v/x").unwrap();
    let mut put = |v: u64| {
        let s = a
            .number(&l.sid, vec![(l.id.clone(), l.incarnation, state(v))])
            .unwrap();
        a.commit(&l.sid, &s, ReplicaChange::Keep).unwrap();
    };
    put(1);
    a.settle(&l).unwrap();
    let total = || w.1.lock().unwrap().values().sum::<usize>();
    let first = total();
    assert!((LEN..3 * LEN).contains(&first), "{first}");
    for v in 2..=200u64 {
        put(v);
        if v % 10 == 0 {
            // A pause: into the ordinary checkpoint.
            a.settle(&l).unwrap();
        }
        if v % 8 == 0 {
            a.fold();
        }
    }
    let ck = CheckpointStore::new(b.clone());
    assert!(ck.get("v/x").unwrap().unwrap().2 == state(200));
    let more = total() - first;
    // (Every 16th checkpoint in a row is a whole one again.)
    assert!(more < 4 * LEN, "{more} bytes for 199 small saves");
    let left = b.list("ckpt/v/x/").unwrap().len();
    assert!(left <= 18, "{left} objects left");
    for v in 201..=205u64 {
        put(v);
    }
    // The node dies: its last saves are patches on that checkpoint.
    drop(a);
    let n = node(&b, "n", c);
    let end = Instant::now() + Duration::from_secs(10);
    let got = loop {
        if let Ok(l) = n.claim("v/x") {
            break ck.fence_and_get("v/x", l.incarnation).unwrap().unwrap();
        }
        assert!(Instant::now() < end);
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(got == state(205));
    // Deleting it leaves nothing but the record that it is gone.
    ck.delete("v/x", 2).unwrap();
    assert_eq!(b.list("ckpt/v/x/").unwrap(), ["ckpt/v/x/meta"]);
}

/// A pack is kept while any save in it is current, so the log can still name
/// an old save of a cell whose newer state is in its ordinary checkpoint
/// already. A takeover must not put the old one back.
#[test]
fn an_old_save_left_in_a_pack_does_not_replace_a_newer_checkpoint() {
    for give_up in [false, true] {
        let b = mem();
        let c = cfg(300, 50);
        let a = node(&b, "a", c);
        let l: Vec<BoundLease> = ["v/x", "v/y", "v/z"].map(|i| a.claim(i).unwrap()).into();
        let both = l[..2]
            .iter()
            .map(|l| (l.id.clone(), l.incarnation, state(1, 50_000)))
            .collect();
        let s = a.number(&l[0].sid, both).unwrap();
        a.commit(&l[0].sid, &s, ReplicaChange::Keep).unwrap();
        if give_up {
            a.final_checkpoint(&l[0], &state(2, 16)).unwrap();
        } else {
            save(&a, &l[0], 2, 16).unwrap();
            a.settle(&l[0]).unwrap();
        }
        save(&a, &l[2], 3, 16).unwrap();
        save(&a, &l[2], 4, 16).unwrap();
        assert_eq!(b.list("pack/").unwrap().len(), 1, "y's save is there");
        drop(a);
        let n = node(&b, "n", c);
        let ck = CheckpointStore::new(b.clone());
        for (l, want) in l.iter().zip([2, 1, 4]) {
            let (_, v) = take_within(&n, &ck, &l.id, Duration::from_secs(5));
            assert_eq!(v, want, "{}", l.id);
        }
    }
}

#[test]
fn an_idle_node_leaves_everything_in_ordinary_checkpoints() {
    let b = mem();
    let a = node(&b, "a", cfg(100, 50));
    let l = a.claim("v/x").unwrap();
    save(&a, &l, 7, 100_000).unwrap();
    for _ in 0..6 {
        std::thread::sleep(Duration::from_millis(20));
        a.renew().unwrap();
    }
    assert_eq!(a.fold(), 1);
    a.renew().unwrap();
    let ck = CheckpointStore::new(b.clone());
    assert_eq!(value(&ck.get("v/x").unwrap().unwrap().2), 7);
    let rec = b.get(&b.list("session/").unwrap()[0]).unwrap().unwrap().0;
    assert!(!rec.contains(&b'\n') && !String::from_utf8_lossy(&rec).contains("packs"));
}

#[test]
fn a_zombie_cannot_commit_and_a_failed_commit_gives_the_session_up() {
    let b = mem();
    let c = cfg(500, 100);
    let a = node(&b, "a", c);
    let l = a.claim("v/x").unwrap();
    save(&a, &l, 1, 16).unwrap();
    let n = node(&b, "n", c);
    let ck = CheckpointStore::new(b.clone());
    let (l2, v) = take_within(&n, &ck, "v/x", Duration::from_secs(5));
    assert_eq!(v, 1);
    assert!(matches!(save(&a, &l, 2, 16), Err(FenceError::Lost { .. })));
    // The released cell carries its last save along.
    n.renew().unwrap();
    save(&n, &l2, 5, 16).unwrap();
    n.settle(&l2).unwrap();
    n.release(&l2).unwrap();
    assert_eq!(take(&a, &ck, "v/x").unwrap().1, 5);

    // Bucket down past the deadline.
    let fb = Arc::new(FaultyBucket::new(b.clone(), 3));
    let fbd: Arc<dyn ObjectStore> = fb.clone();
    let z = node(&fbd, "z", c);
    let l = z.claim("v/z").unwrap();
    save(&z, &l, 1, 16).unwrap();
    fb.set_mode(FaultMode::Down);
    let t = Instant::now();
    assert!(matches!(save(&z, &l, 2, 16), Err(FenceError::Lost { .. })));
    assert!(t.elapsed() < c.ttl * 2, "{:?}", t.elapsed());
    fb.set_mode(FaultMode::Up);
    let (_, v) = take(&z, &CheckpointStore::new(fbd), "v/z").unwrap();
    assert_eq!(v, 1);
}

#[test]
fn only_the_named_replica_can_complete_a_dead_nodes_saves() {
    let b = mem();
    let c = cfg(120, 40);
    let dir = std::env::temp_dir().join(format!("sp-session-replica-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let a = node(&b, "a", c);
    let l = a.claim("v/x").unwrap();
    save(&a, &l, 1, 16).unwrap();
    let j = Arc::new(ReplicaJournal::open(&dir).unwrap());
    j.begin("a", &l.sid).unwrap();
    let set = ReplicaChange::Set {
        node: "r".into(),
        journal: j.id().to_string(),
    };
    a.commit(&l.sid, &[], set).unwrap();
    // On the replica's disk, never in the bucket.
    let s = a
        .number(&l.sid, vec![("v/x".into(), l.incarnation, state(2, 16))])
        .unwrap();
    j.append("a", &l.sid, &parts(&s), 0).unwrap();
    a.replicated(&l.sid, s);
    assert!(a.has_unsent());
    drop(a);

    let ck = CheckpointStore::new(b.clone());
    // Another node must not take the cell over with the older state.
    let other = node(&b, "o", c);
    let t = Instant::now();
    while t.elapsed() < Duration::from_millis(600) {
        assert!(
            take(&other, &ck, "v/x").is_err(),
            "took over without the replica"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // Nor may a node of the right name with another disk.
    let wrong = node(&b, "r", c);
    let empty = dir.with_extension("empty");
    let _ = std::fs::remove_dir_all(&empty);
    wrong
        .directory()
        .set_journal(Arc::new(ReplicaJournal::open(&empty).unwrap()));
    assert!(take(&wrong, &ck, "v/x").is_err());
    // The replica restarts with its disk.
    drop(j);
    let r = node(&b, "r", c);
    r.directory()
        .set_journal(Arc::new(ReplicaJournal::open(&dir).unwrap()));
    assert_eq!(take_within(&r, &ck, "v/x", Duration::from_secs(5)).1, 2);
}

/// Counts reads of session records.
struct SessionReads(Arc<dyn ObjectStore>, AtomicU64);
impl ObjectStore for SessionReads {
    fn put(&self, k: &str, b: &[u8], c: sieveplate_store::PutCond) -> ObjResult<String> {
        self.0.put(k, b, c)
    }
    fn get(&self, k: &str) -> ObjResult<Option<(Vec<u8>, String)>> {
        if k.starts_with("session/") {
            self.1.fetch_add(1, Ordering::Relaxed);
        }
        self.0.get(k)
    }
    fn delete(&self, k: &str) -> ObjResult<()> {
        self.0.delete(k)
    }
    fn list(&self, p: &str) -> ObjResult<Vec<String>> {
        self.0.list(p)
    }
    fn kind(&self) -> &'static str {
        self.0.kind()
    }
    fn durability_boundary(&self) -> &'static str {
        self.0.durability_boundary()
    }
}

/// Cells can wait for a lost replica for hours: the survivors look less and
/// less often, yet notice at once when somebody settles it.
#[test]
fn waiting_for_a_replica_does_not_keep_the_bucket_busy() {
    let b = mem();
    let c = cfg(200, 40);
    let a = node(&b, "a", c);
    let l = a.claim("v/x").unwrap();
    let set = ReplicaChange::Set {
        node: "gone".into(),
        journal: "j".into(),
    };
    a.commit(&l.sid, &[], set).unwrap();
    let sid = l.sid.to_string();
    drop(a);
    let counted = Arc::new(SessionReads(b.clone(), AtomicU64::new(0)));
    let cb: Arc<dyn ObjectStore> = counted.clone();
    let o = SessionDirectory::new(cb, "o", c);
    let pass = || {
        std::thread::sleep(Duration::from_millis(10));
        let phase = o.refresh().unwrap().remove(0).2;
        (phase, o.end("a", &sid))
    };
    let t = Instant::now();
    while t.elapsed() < Duration::from_millis(1000) {
        let _ = pass();
    }
    let before = counted.1.load(Ordering::Relaxed);
    let t = Instant::now();
    while t.elapsed() < Duration::from_millis(1000) {
        let (phase, ended) = pass();
        assert!(matches!(phase, SessionPhase::Fenced { replica: Some(_) }));
        assert!(matches!(ended, Err(FenceError::LossHold { .. })));
    }
    let reads = counted.1.load(Ordering::Relaxed) - before;
    assert!(reads <= 10, "{reads} reads in a second of waiting");
    b.delete(&format!("session/a/{sid}")).unwrap();
    let t = Instant::now();
    while !matches!(pass(), (_, Ok(()))) {
        assert!(t.elapsed() < Duration::from_secs(2), "noticed late");
    }
}

#[test]
fn giving_a_lost_replica_up_is_explicit_and_loud() {
    let b = mem();
    let c = cfg(100, 40);
    let a = node(&b, "a", c);
    let l = a.claim("v/x").unwrap();
    save(&a, &l, 1, 16).unwrap();
    let set = ReplicaChange::Set {
        node: "gone".into(),
        journal: "j".into(),
    };
    let t = Instant::now();
    a.commit(&l.sid, &[], set).unwrap();
    drop(a);
    let o = node(&b, "o", c);
    o.directory()
        .set_replica_lost_after(Some(Duration::from_millis(300)));
    let ck = CheckpointStore::new(b.clone());
    assert_eq!(take_within(&o, &ck, "v/x", Duration::from_secs(5)).1, 1);
    assert!(
        t.elapsed() >= Duration::from_millis(400),
        "{:?}",
        t.elapsed()
    );
    let w = o.directory().take_warnings();
    assert!(w.len() == 1 && w[0].contains("lost"), "{w:?}");
}

/// Counters under a store that fails, loses answers and is slow, with nodes
/// freezing past TTL + hold, cut off, and restarting. Some nodes save to the
/// bucket, some through a replica's journal. Whoever takes a counter over
/// must start from a value at least as new as the last acknowledged one, and
/// never from one that was not written by its last owner's lineage.
#[test]
fn no_acknowledged_save_is_lost_or_applied_twice() {
    const NODES: usize = 5;
    const CELLS: usize = 16;
    let shared = mem();
    let c = cfg(150, 60);
    let stop = Arc::new(AtomicBool::new(false));
    let root = std::env::temp_dir().join(format!("sp-session-model-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let journals: Vec<Arc<ReplicaJournal>> = (0..NODES)
        .map(|i| Arc::new(ReplicaJournal::open(root.join(i.to_string())).unwrap()))
        .collect();
    // Per cell: (highest acknowledged value, highest value ever attempted).
    let truth: Arc<Vec<Mutex<(u64, u64)>>> =
        Arc::new((0..CELLS).map(|_| Mutex::new((0, 0))).collect());
    let counts: Arc<[AtomicU64; 4]> = Default::default();
    let mut threads = Vec::new();
    for i in 0..NODES {
        let (shared, stop, truth, counts, journals) = (
            shared.clone(),
            stop.clone(),
            truth.clone(),
            counts.clone(),
            journals.clone(),
        );
        threads.push(std::thread::spawn(move || {
            let mut rng = 0x9e37_79b9_7f4a_7c15u64.wrapping_mul(i as u64 + 7);
            let mut roll = |n: u64| {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng % n
            };
            let fb = Arc::new(FaultyBucket::new(shared.clone(), 900 + i as u64));
            fb.set_fault_permille(40);
            fb.set_delay(Duration::from_micros(300));
            let b: Arc<dyn ObjectStore> = fb.clone();
            let name = format!("n{i}");
            let peer = (i + 1) % NODES;
            let replicated = i % 2 == 0;
            let start = |b: &Arc<dyn ObjectStore>| {
                let s = node(b, &name, c);
                s.directory().set_journal(journals[i].clone());
                s
            };
            let mut s = start(&b);
            let mut ck = CheckpointStore::new(b.clone());
            let mut mine: HashMap<usize, (BoundLease, u64)> = HashMap::new();
            while !stop.load(Ordering::Relaxed) {
                let _ = s.renew();
                let sid = s.sid();
                mine.retain(|_, (l, _)| sid.as_deref() == Some(&*l.sid));
                for _ in 0..3 {
                    let k = roll(CELLS as u64) as usize;
                    if mine.contains_key(&k) {
                        continue;
                    }
                    if let Ok((l, v)) = take(&s, &ck, &format!("v/c{k}")) {
                        // Only the valid owner may judge or serve.
                        let t = truth[k].lock().unwrap();
                        if s.is_valid(&l.sid) {
                            assert!(v >= t.0, "c{k}: acknowledged {}, took over {v}", t.0);
                            assert!(v <= t.1, "c{k}: {v} was never written ({})", t.1);
                            counts[0].fetch_add(1, Ordering::Relaxed);
                            drop(t);
                            mine.insert(k, (l, v));
                        }
                    }
                }
                for _ in 0..4 {
                    // A batch over some of the owned cells.
                    let mut ks: Vec<usize> = mine.keys().copied().collect();
                    ks.retain(|_| roll(2) == 0);
                    let Some(sid) = s.current() else { break };
                    // A claim above may have opened a new session.
                    ks.retain(|k| mine[k].0.sid == sid);
                    if ks.is_empty() {
                        break;
                    }
                    let big = roll(6) == 0;
                    let states: Vec<_> = ks
                        .iter()
                        .map(|k| {
                            let (l, v) = &mine[k];
                            truth[*k].lock().unwrap().1 += 1;
                            let len = if big { 40_000 } else { 24 };
                            let len = if *k % 4 == 0 { 20_000 } else { len };
                            (l.id.clone(), l.incarnation, state(v + 1, len))
                        })
                        .collect();
                    // `attempted` counts writes; values only grow by one per
                    // write, so it bounds them.
                    let Ok(saves) = s.number(&sid, states) else {
                        break;
                    };
                    let ok = if replicated && s.replica().is_some() {
                        let through = s.sent_through().min(saves[0].version - 1);
                        match journals[peer].append(&name, &sid, &parts(&saves), through) {
                            // The answer from the replica can get lost too.
                            Ok(()) if roll(12) != 0 => {
                                s.replicated(&sid, saves);
                                counts[2].fetch_add(1, Ordering::Relaxed);
                                true
                            }
                            _ => s.commit(&sid, &saves, ReplicaChange::Clear).is_ok(),
                        }
                    } else {
                        let change = if replicated
                            && roll(3) == 0
                            && journals[peer].begin(&name, &sid).is_ok()
                        {
                            ReplicaChange::Set {
                                node: format!("n{peer}"),
                                journal: journals[peer].id().to_string(),
                            }
                        } else {
                            ReplicaChange::Keep
                        };
                        s.commit(&sid, &saves, change).is_ok()
                    };
                    if !ok {
                        // The session is gone, and with it every cell.
                        mine.clear();
                        break;
                    }
                    for k in ks {
                        let e = mine.get_mut(&k).unwrap();
                        e.1 += 1;
                        let mut t = truth[k].lock().unwrap();
                        t.0 = t.0.max(e.1);
                        counts[1].fetch_add(1, Ordering::Relaxed);
                    }
                }
                s.fold();
                if roll(30) == 0 {
                    if let Some(k) = mine.keys().next().copied() {
                        let (l, _) = mine.remove(&k).unwrap();
                        // Never released before its checkpoint is current;
                        // else it stays bound, and is claimed again later.
                        if s.settle(&l).is_ok() {
                            let _ = s.release(&l);
                        }
                    }
                }
                match roll(60) {
                    0 => std::thread::sleep(Duration::from_millis(280)),
                    1 => {
                        fb.set_mode(FaultMode::Down);
                        std::thread::sleep(Duration::from_millis(200));
                        fb.set_mode(FaultMode::Up);
                    }
                    2 => {
                        // Dies without a word and starts again.
                        mine.clear();
                        s = start(&b);
                        ck = CheckpointStore::new(b.clone());
                        counts[3].fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {}
                }
            }
        }));
    }
    std::thread::sleep(Duration::from_secs(20));
    stop.store(true, Ordering::Relaxed);
    let mut failed = false;
    for h in threads {
        failed |= h.join().is_err();
    }
    let n: Vec<u64> = counts.iter().map(|c| c.load(Ordering::Relaxed)).collect();
    eprintln!(
        "{} takeovers, {} acknowledged saves, {} replica batches, {} restarts",
        n[0], n[1], n[2], n[3]
    );
    assert!(!failed, "an invariant broke, see above");
    assert!(
        n[0] > 100 && n[1] > 500 && n[2] > 50,
        "too little happened: {n:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}
