//! Stale-copy characterization for `QuorumStore` (backlog item 32, part).
//!
//! The design contract in `quorum.rs` and `docs/round4-...` is explicit: a
//! backend that rolls back an acknowledged write to an old snapshot is NOT
//! tolerated ("remove it from the set instead"). This test pins what the
//! code actually does in that out-of-contract case, using a real `FsBucket`
//! whose directory is restored to an earlier copy. It does not claim
//! tolerance the design does not have.
//!
//! Findings pinned here (measured, Dec 2026):
//! 1. Rollback of one backend alone, with the other witnesses up, is
//!    masked: the read takes the highest accepted ballot from the intact
//!    majority and read-repairs the rolled backend. No error is raised;
//!    the rollback is silently absorbed.
//! 2. Rollback of a backend that was in the acking majority for a write,
//!    followed by loss of the other witness that held that write, silently
//!    resurrects the pre-write value. The read returns the old value with
//!    no error: there is no detection (no fencing, no error) on this path.
//!    The lagging third backend never saw the acked write, so the
//!    resurfaced majority {rolled-back, never-saw} out-votes history.
//!
//! Both behaviours follow from the acceptor cache being revalidated by
//! ETag on the conditional write (a rolled file fails IfMatch, is re-read,
//! and its regressed ballot is then accepted as current by that backend).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sieveplate_store::{
    FaultMode, FaultyBucket, FsBucket, ObjError, ObjectStore, PutCond, QuorumStore,
};

fn tmp(tag: &str) -> PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!(
        "sp-qrollback-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn copy_tree(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for ent in std::fs::read_dir(src)? {
        let ent = ent?;
        let (from, to) = (ent.path(), dst.join(ent.file_name()));
        if ent.file_type()?.is_dir() {
            copy_tree(&from, &to)?;
        } else {
            std::fs::copy(&from, &to)?;
        }
    }
    Ok(())
}

/// An `FsBucket` plus full-directory snapshot/restore: the stale-copy
/// fault. Between operations no bucket lock is held (`FsBucket` locks per
/// call), so swapping the `o/` tree models a restored snapshot faithfully.
struct RollbackBucket {
    root: PathBuf,
    backup: PathBuf,
    inner: Mutex<FsBucket>,
}

impl RollbackBucket {
    fn open(root: PathBuf, backup: PathBuf) -> Self {
        Self {
            inner: Mutex::new(FsBucket::open(&root).unwrap()),
            root,
            backup,
        }
    }

    /// Snapshot the whole bucket directory (the state a restore returns to).
    fn snapshot(&self) {
        let _ = std::fs::remove_dir_all(&self.backup);
        // Copy only the object tree; the lock file is recreated by open.
        copy_tree(&self.root.join("o"), &self.backup.join("o")).unwrap();
    }

    /// Roll back every acknowledged write since `snapshot()`.
    fn rollback(&self) {
        let o = self.root.join("o");
        let _ = std::fs::remove_dir_all(&o);
        copy_tree(&self.backup.join("o"), &o).unwrap();
    }
}

impl ObjectStore for RollbackBucket {
    fn put(&self, key: &str, bytes: &[u8], cond: PutCond) -> Result<String, ObjError> {
        self.inner.lock().unwrap().put(key, bytes, cond)
    }
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjError> {
        self.inner.lock().unwrap().get(key)
    }
    fn delete(&self, key: &str) -> Result<(), ObjError> {
        self.inner.lock().unwrap().delete(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, ObjError> {
        self.inner.lock().unwrap().list(prefix)
    }
    fn kind(&self) -> &'static str {
        "fs-rollback-test"
    }
    fn durability_boundary(&self) -> &'static str {
        "test bucket over FsBucket"
    }
}

struct Fixture {
    q: Arc<QuorumStore>,
    rolled: Arc<RollbackBucket>,
    others: Vec<Arc<FaultyBucket>>,
    dirs: Vec<PathBuf>,
}

fn fixture(tag: &str) -> Fixture {
    let dirs: Vec<PathBuf> = (0..3).map(|i| tmp(&format!("{tag}{i}"))).collect();
    let rolled = Arc::new(RollbackBucket::open(
        dirs[0].clone(),
        tmp(&format!("{tag}-snap")),
    ));
    let others: Vec<Arc<FaultyBucket>> = dirs[1..]
        .iter()
        .enumerate()
        .map(|(i, d)| {
            Arc::new(FaultyBucket::new(
                Arc::new(FsBucket::open(d).unwrap()),
                41 + i as u64,
            ))
        })
        .collect();
    let mut backends: Vec<Arc<dyn ObjectStore>> = vec![rolled.clone()];
    backends.extend(others.iter().map(|w| w.clone() as Arc<dyn ObjectStore>));
    let q = Arc::new(
        QuorumStore::with_config(
            backends,
            sieveplate_store::QuorumConfig {
                op_timeout: Duration::from_secs(5),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    Fixture {
        q,
        rolled,
        others,
        dirs,
    }
}

/// Let fanout stragglers settle before snapshot/rollback file swaps: a put
/// returns at majority, the third backend may still be finishing its step.
fn settle() {
    std::thread::sleep(Duration::from_millis(300));
}

fn put(q: &QuorumStore, k: &str, v: &str) {
    q.put(k, v.as_bytes(), PutCond::None).unwrap();
}

fn get(q: &QuorumStore, k: &str) -> String {
    match q.get(k).unwrap() {
        Some((b, _)) => String::from_utf8_lossy(&b).into_owned(),
        None => panic!("key {k} unexpectedly absent"),
    }
}

#[test]
fn rollback_alone_is_masked_by_intact_majority() {
    let f = fixture("alone-");
    put(&f.q, "k", "v1");
    settle();
    f.rolled.snapshot();
    put(&f.q, "k", "v2");
    settle();
    f.rolled.rollback();
    // All witnesses up: highest accepted ballot (v2) wins, read repair
    // re-accepts v2 on the rolled backend. No error, no fencing.
    assert_eq!(get(&f.q, "k"), "v2");
}

#[test]
fn rollback_plus_witness_loss_silently_resurrects_acked_write() {
    let f = fixture("witness-");
    put(&f.q, "k", "old");
    settle();
    f.rolled.snapshot();
    // The acking majority for "new" is {rolled, others[1]}; others[0]
    // never sees it.
    f.others[0].set_mode(FaultMode::Down);
    put(&f.q, "k", "new");
    settle();
    f.rolled.rollback();
    // Lose the other witness that held "new".
    f.others[0].set_mode(FaultMode::Up);
    f.others[1].set_mode(FaultMode::Down);
    // FINDING (pinned, not tolerated by design): the acked write "new" is
    // silently lost. The read succeeds and returns the regressed value
    // "old": no detection error and no fencing on this path. A backend
    // restored from an old snapshot must be removed from the quorum set,
    // per the contract in quorum.rs; this test documents why.
    assert_eq!(
        get(&f.q, "k"),
        "old",
        "current behaviour: acked write silently regresses after rollback plus witness loss"
    );
    for d in &f.dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}
