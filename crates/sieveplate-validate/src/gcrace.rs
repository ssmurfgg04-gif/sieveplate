use crate::blob;
use sieveplate_store::ContentStore;
use std::collections::HashSet;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

/// gc-race <dir>: writers keep putting objects they then "publish" (ack) while GC runs
/// with a reachable set snapshotted before the writers' newest objects existed.
/// Any acked object missing afterwards is a lost durable write.
pub fn run(a: &[String]) -> anyhow::Result<()> {
    let root = std::path::PathBuf::from(&a[0]).join("gcrace");
    let _ = std::fs::remove_dir_all(&root);
    let store = Arc::new(ContentStore::open(&root)?);
    let acked: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let put_errs = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut hs = Vec::new();
    for t in 0..4u64 {
        let (s, ac, st, errs) = (store.clone(), acked.clone(), stop.clone(), put_errs.clone());
        hs.push(std::thread::spawn(move || {
            let mut i = 0u64;
            while !st.load(Ordering::Relaxed) {
                match s.put(&blob(t * 10_000_000 + i, 4096)) {
                    Ok(h) => ac.lock().unwrap().push(h),
                    Err(_) => {
                        errs.fetch_add(1, Ordering::Relaxed);
                    }
                }
                i += 1;
            }
        }));
    }
    let mut gcs = 0;
    let mut reach_violations = 0u64;
    let mut reach: HashSet<String> = HashSet::new();
    let t0 = std::time::Instant::now();
    while t0.elapsed().as_secs() < 5 {
        // reachable = everything acked as of this snapshot (what a manifest would reference)
        reach = acked.lock().unwrap().iter().cloned().collect();
        // Only objects that exist going in count: one already collected by
        // an earlier gc (acked after that gc's snapshot) is legitimately gone.
        let present_before: Vec<String> = reach.iter().filter(|h| store.has(h)).cloned().collect();
        store.gc(&reach)?;
        gcs += 1;
        // The real contract: everything handed to THIS gc call as reachable
        // must still be there when it returns (objects absent from the set
        // are legitimately collectable, including ones acked after the
        // snapshot was taken).
        for h in &present_before {
            if !store.has(h) {
                reach_violations += 1;
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    for h in hs {
        h.join().unwrap();
    }
    let _ = reach;
    // Every acked object was concurrently-written AFTER or DURING some gc's snapshot, but the
    // contract of a writer that has been acked is that it is *either* reachable-by-the-next-manifest
    // or deliberately garbage. To avoid ambiguity we only count objects acked BEFORE the last
    // snapshot was taken: those were in `reach` and must survive. Objects put between snapshot
    // and sweep that are NOT in reach are legitimately collectable by the current API contract
    // ("assumes quiescent writers") — we report both.
    let all = acked.lock().unwrap().clone();
    let (mut present, mut missing_in_reach) = (0, 0);
    for h in &all {
        if store.has(h) {
            present += 1
        } else if reach.contains(h) {
            missing_in_reach += 1
        }
    }
    let missing_total = all.len() - present;
    println!(
        "RESULT {}",
        serde_json::json!({"test":"gc_vs_concurrent_put","gc_runs":gcs,"acked_puts":all.len(),
        "missing_total":missing_total,"missing_even_though_reachable":missing_in_reach,
        "reachable_deleted_by_its_own_gc":reach_violations,
        "put_calls_failed_by_gc":put_errs.load(Ordering::Relaxed)})
    );
    Ok(())
}
