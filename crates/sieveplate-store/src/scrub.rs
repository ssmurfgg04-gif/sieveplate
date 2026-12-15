//! Scrub: find cold bitrot before a read trips over it.
//!
//! `ContentStore::get` verifies an object's hash on read, so corruption is
//! detected — but only when something reads the object. A snapshot nobody
//! wakes, a chunk of an old revision or a checkpoint table can rot for
//! months. A scrub pass re-hashes every object it is given (normally the
//! reachable set from [`crate::gcroots::compute_roots`]), streaming with
//! constant memory and an optional byte-rate limit, and reports — and
//! optionally quarantines — every object whose bytes no longer match its
//! name.
//!
//! Quarantine moves a corrupt object to `<store root>/quarantine/<hash>`
//! (fsyncing both directories) so it can be inspected or replaced from a
//! backup; a later `get` then reports it absent instead of returning an
//! integrity error on every access.

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::{ContentStore, Hash, StoreError};

/// Per-object scrub verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectHealth {
    Ok { bytes: u64 },
    Missing,
    Corrupt { found: Hash, bytes: u64 },
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ScrubReport {
    pub checked: usize,
    pub bytes: u64,
    pub corrupt: Vec<Hash>,
    /// Named by a root but not on disk (reported, not an error by itself).
    pub missing: Vec<Hash>,
    pub quarantined: Vec<Hash>,
    /// Objects that could not be read at all (I/O error).
    pub unreadable: Vec<(Hash, String)>,
    /// True when a stop flag ended the pass early.
    pub interrupted: bool,
}

impl ScrubReport {
    /// Anything an operator must act on.
    pub fn is_clean(&self) -> bool {
        self.corrupt.is_empty() && self.unreadable.is_empty()
    }
}

/// Options for a scrub pass.
#[derive(Debug, Clone, Default)]
pub struct ScrubOptions {
    /// Move corrupt objects to `<root>/quarantine/`.
    pub quarantine: bool,
    /// Throttle to about this many bytes per second (None = unthrottled).
    pub bytes_per_sec: Option<u64>,
}

fn quarantine_dir(store: &ContentStore) -> PathBuf {
    store.root_dir().join("quarantine")
}

impl ContentStore {
    /// Re-hash one object from disk (streaming, constant memory).
    pub fn scrub_object(&self, hash: &str) -> Result<ObjectHealth, StoreError> {
        let path = self.object_file(hash)?;
        let mut f = match fs::File::open(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(ObjectHealth::Missing),
            Err(e) => return Err(e.into()),
        };
        let mut h = Sha256::new();
        let mut buf = vec![0u8; 64 * 1024];
        let mut n_total = 0u64;
        loop {
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            n_total += n as u64;
            h.update(&buf[..n]);
        }
        let found = hex::encode(h.finalize());
        if found == hash {
            Ok(ObjectHealth::Ok { bytes: n_total })
        } else {
            Ok(ObjectHealth::Corrupt {
                found,
                bytes: n_total,
            })
        }
    }

    /// Move a (corrupt) object out of the object tree into
    /// `<root>/quarantine/<hash>`; returns the new path.
    pub fn quarantine(&self, hash: &str) -> Result<PathBuf, StoreError> {
        let src = self.object_file(hash)?;
        let qdir = quarantine_dir(self);
        fs::create_dir_all(&qdir)?;
        let dst = qdir.join(hash);
        fs::rename(&src, &dst)?;
        for d in [qdir.as_path(), src.parent().unwrap_or(Path::new("."))] {
            if let Ok(f) = fs::File::open(d) {
                let _ = f.sync_all();
            }
        }
        Ok(dst)
    }
}

/// Scrub `hashes` (deduplicated by the caller or not; each is checked
/// once). `stop` ends the pass early (background scrubber shutdown).
pub fn scrub<'a>(
    store: &ContentStore,
    hashes: impl IntoIterator<Item = &'a Hash>,
    opts: &ScrubOptions,
    stop: Option<&AtomicBool>,
) -> ScrubReport {
    let mut rep = ScrubReport::default();
    let mut seen = std::collections::HashSet::new();
    let t0 = Instant::now();
    for h in hashes {
        if !seen.insert(h.clone()) {
            continue;
        }
        if stop.is_some_and(|s| s.load(Ordering::Relaxed)) {
            rep.interrupted = true;
            break;
        }
        match store.scrub_object(h) {
            Ok(ObjectHealth::Ok { bytes }) => {
                rep.checked += 1;
                rep.bytes += bytes;
            }
            Ok(ObjectHealth::Missing) => rep.missing.push(h.clone()),
            Ok(ObjectHealth::Corrupt { found, bytes }) => {
                rep.checked += 1;
                rep.bytes += bytes;
                eprintln!("scrub: object {h} content hashes to {found} (bitrot)");
                rep.corrupt.push(h.clone());
                if opts.quarantine {
                    match store.quarantine(h) {
                        Ok(_) => rep.quarantined.push(h.clone()),
                        Err(e) => rep
                            .unreadable
                            .push((h.clone(), format!("quarantine failed: {e}"))),
                    }
                }
            }
            Err(e) => rep.unreadable.push((h.clone(), e.to_string())),
        }
        if let Some(rate) = opts.bytes_per_sec.filter(|r| *r > 0) {
            // Sleep until the pass is back under budget, in short slices so
            // a stop request is honoured promptly.
            let due = Duration::from_secs_f64(rep.bytes as f64 / rate as f64);
            while t0.elapsed() < due {
                if stop.is_some_and(|s| s.load(Ordering::Relaxed)) {
                    break;
                }
                std::thread::sleep((due - t0.elapsed()).min(Duration::from_millis(50)));
            }
        }
    }
    rep
}

/// Full offline/online scrub of the root at `root` (store at
/// `root/objects`, log at `root/events.jsonl`): reachable set from the log,
/// sidecars and closure, plus `extra` roots (e.g. the current cell table).
/// With `all_objects`, every object on disk is scrubbed too, reachable or not.
pub fn scrub_root(
    root: &Path,
    store: &ContentStore,
    extra: &[Hash],
    all_objects: bool,
    opts: &ScrubOptions,
    stop: Option<&AtomicBool>,
) -> Result<ScrubReport, StoreError> {
    let records = crate::gcroots::read_log(root)?;
    let rs = crate::gcroots::compute_roots(root, store, &records, None, extra)?;
    let mut targets: Vec<Hash> = rs.reachable.into_iter().collect();
    if all_objects {
        targets.extend(store.list()?);
    }
    targets.sort();
    targets.dedup();
    // Roots whose closure read failed are scrubbed like the rest and so
    // land in `corrupt`/`unreadable` with a precise verdict.
    Ok(scrub(store, targets.iter(), opts, stop))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flipped_byte_is_detected_and_quarantined() {
        let dir = std::env::temp_dir().join(format!("sp-scrub-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let store = ContentStore::open(dir.join("objects")).unwrap();
        let good = store.put(b"healthy object").unwrap();
        let bad = store.put(b"this object will rot on disk").unwrap();
        // flip one byte of the stored file (cold bitrot)
        let p = store.object_file(&bad).unwrap();
        let mut bytes = fs::read(&p).unwrap();
        bytes[3] ^= 0x20;
        let mut perm = fs::metadata(&p).unwrap().permissions();
        #[allow(clippy::permissions_set_readonly_false)]
        perm.set_readonly(false);
        fs::set_permissions(&p, perm).unwrap();
        fs::write(&p, &bytes).unwrap();

        let targets = vec![good.clone(), bad.clone(), "a".repeat(64)];
        let rep = scrub(&store, targets.iter(), &ScrubOptions::default(), None);
        assert_eq!(rep.corrupt, vec![bad.clone()]);
        assert_eq!(rep.missing.len(), 1);
        assert_eq!(rep.checked, 2);
        assert!(!rep.is_clean());

        let rep = scrub(
            &store,
            targets.iter(),
            &ScrubOptions {
                quarantine: true,
                bytes_per_sec: Some(1 << 30),
            },
            None,
        );
        assert_eq!(rep.quarantined, vec![bad.clone()]);
        assert!(dir.join("objects/quarantine").join(&bad).exists());
        assert_eq!(
            store.get(&bad).unwrap(),
            None,
            "quarantined object is absent"
        );
        assert!(store.get(&good).unwrap().is_some());
        let _ = fs::remove_dir_all(&dir);
    }
}
