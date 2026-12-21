//! Review C1 regression on a real full disk.
//!
//! Needs a tiny tmpfs, so it only runs when `SIEVE_TMPFS_DIR` names one
//! (CI mounts a 64 KiB tmpfs; locally:
//! `sudo mount -t tmpfs -o size=64k tmpfs /tmp/sieve-tmpfs`).
//! Without it the test returns early.
//!
//! The original bug: with the disk full, every `flush()` returned Ok and
//! a reopen kept only the records written before the disk filled up.

use std::fs;
use std::io::Write;
use std::path::PathBuf;

use sieveplate_store::eventlog::EventLog;

/// Fill the filesystem holding `dir` until a write fails; returns the
/// filler file so the caller can free the space again.
fn fill_disk(dir: &std::path::Path) -> PathBuf {
    let filler = dir.join("filler");
    let mut f = fs::File::create(&filler).unwrap();
    let chunk = vec![0u8; 512];
    while f.write_all(&chunk).and_then(|_| f.sync_all()).is_ok() {}
    // squeeze the last bytes
    while f.write_all(&[0u8]).and_then(|_| f.sync_all()).is_ok() {}
    filler
}

#[test]
fn full_disk_never_acknowledges_lost_records() {
    let Ok(root) = std::env::var("SIEVE_TMPFS_DIR") else {
        eprintln!("SIEVE_TMPFS_DIR not set: skipping the real disk-full test");
        return;
    };
    let dir = PathBuf::from(root).join(format!("df-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("events.jsonl");

    let mut acked: Vec<String> = Vec::new();
    {
        let log = EventLog::open(&path).unwrap();
        for i in 0..3 {
            let k = format!("before.{i}");
            log.append(&k, vec![]).unwrap();
            log.flush().unwrap();
            acked.push(k);
        }
        let filler = fill_disk(&dir);
        let pad = "p".repeat(200);
        for i in 0..20 {
            let k = format!("full.{i}");
            if log.append(&k, vec![("pad".into(), pad.clone())]).is_ok() && log.flush().is_ok() {
                acked.push(k);
            }
        }
        // space comes back: the log must still refuse (its head no longer
        // matches the file) rather than write past a hole
        fs::remove_file(&filler).unwrap();
        for i in 0..5 {
            let k = format!("after.{i}");
            if log.append(&k, vec![]).is_ok() && log.flush().is_ok() {
                acked.push(k);
            }
        }
    }
    let log = EventLog::open(&path).unwrap();
    let kinds: Vec<String> = log.records().unwrap().into_iter().map(|r| r.kind).collect();
    for k in &acked {
        assert!(
            kinds.contains(k),
            "record {k} was acknowledged by flush() but is gone after reopen \
             (acked {}, kept {})",
            acked.len(),
            kinds.len()
        );
    }
    log.verify().unwrap();
    drop(log);
    let _ = fs::remove_dir_all(&dir);
}
