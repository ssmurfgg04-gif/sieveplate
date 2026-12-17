// Narrow multi-process proof: 3 OS processes (2 children + parent) on one
// machine, shared local FS buckets. Proves basic cross-process quorum
// put/get visibility. Does not prove partition, rollback/stale-copy,
// network fault, or physical multi-machine behavior.
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sieveplate_store::{FsBucket, ObjectStore, PutCond, QuorumConfig, QuorumStore};

fn tmp(tag: &str) -> PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!(
        "sp-qmp-{tag}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn qstore(roots: &[PathBuf]) -> QuorumStore {
    let backends: Vec<std::sync::Arc<dyn ObjectStore>> = roots
        .iter()
        .map(|r| {
            std::fs::create_dir_all(r).unwrap();
            std::sync::Arc::new(FsBucket::open(r).unwrap()) as std::sync::Arc<dyn ObjectStore>
        })
        .collect();
    QuorumStore::with_config(
        backends,
        QuorumConfig {
            op_timeout: Duration::from_secs(5),
            ..Default::default()
        },
    )
    .unwrap()
}

fn child_worker() {
    let roots: Vec<PathBuf> = std::env::var("SP_QMP_ROOTS")
        .unwrap()
        .split('|')
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .collect();
    let id: u32 = std::env::var("SP_QMP_ID").unwrap().parse().unwrap();
    let n: u32 = std::env::var("SP_QMP_N").unwrap().parse().unwrap();
    let q = qstore(&roots);
    for i in 0..n {
        let key = format!("p{id}-{i}");
        q.put(&key, key.as_bytes(), PutCond::None).unwrap();
        let (got, _) = q.get(&key).unwrap().unwrap();
        assert_eq!(got, key.as_bytes());
    }
    let _ = q.list("");
}

#[test]
fn multiprocess_quorum_put_get_shared_fs_buckets() {
    if std::env::var("SP_QMP_CHILD").ok().as_deref() == Some("1") {
        child_worker();
        return;
    }

    let base = tmp("roots");
    let roots: Vec<PathBuf> = (0..3).map(|i| base.join(format!("b{i}"))).collect();
    let roots_arg = roots
        .iter()
        .map(|p| p.to_string_lossy().to_string())
        .collect::<Vec<_>>()
        .join("|");
    let exe = std::env::current_exe().unwrap();

    let mut kids = Vec::new();
    for id in 0..2u32 {
        let child = Command::new(&exe)
            .arg("--exact")
            .arg("multiprocess_quorum_put_get_shared_fs_buckets")
            .arg("--nocapture")
            .env("SP_QMP_CHILD", "1")
            .env("SP_QMP_ROOTS", &roots_arg)
            .env("SP_QMP_ID", id.to_string())
            .env("SP_QMP_N", "50")
            .spawn()
            .unwrap();
        kids.push(child);
    }

    // parent also writes concurrently (separate OS process is the point; parent is one too)
    let q = qstore(&roots);
    for i in 0..50u32 {
        let key = format!("parent-{i}");
        q.put(&key, key.as_bytes(), PutCond::None).unwrap();
    }

    for mut k in kids {
        let status = k.wait().unwrap();
        assert!(status.success(), "child process failed: {status}");
    }

    // all keys visible from a fresh reader store
    let q2 = qstore(&roots);
    for id in 0..2u32 {
        for i in 0..50u32 {
            let key = format!("p{id}-{i}");
            let (got, _) = q2
                .get(&key)
                .unwrap()
                .unwrap_or_else(|| panic!("missing {key}"));
            assert_eq!(got, key.as_bytes());
        }
    }
    for i in 0..50u32 {
        let key = format!("parent-{i}");
        let (got, _) = q2.get(&key).unwrap().unwrap();
        assert_eq!(got, key.as_bytes());
    }
    // overwrite from a fresh store (cross-process visibility after write)
    let q3 = qstore(&roots);
    q3.put("p0-0", b"updated", PutCond::None).unwrap();
    let (got, _) = qstore(&roots).get("p0-0").unwrap().unwrap();
    assert_eq!(got, b"updated");
    let _ = std::fs::remove_dir_all(&base);
}
