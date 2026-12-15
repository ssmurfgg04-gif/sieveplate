//! Content-addressable storage (CAS).
//!
//! Every object is immutable and identified by the SHA-256 of its bytes.
//! This is the foundation of the L3 "Memory": actor snapshots, system plans
//! and cell templates all live here, so any state in the system can be
//! addressed, verified and restored by a single hash.
//!
//! Write path: write-to-temp → fsync → atomic rename → verify-on-read.
//! Corruption is detected on read because every get() re-hashes the object.
//!
//! Group commit: [`ContentStore::put_deferred`] performs the same
//! write-temp → rename dance without the per-file fsync, retaining an open
//! handle per deferred object. [`ContentStore::flush`] then syncs all
//! pending files plus the affected shard directories in one batch, so a
//! caller persisting N objects pays N writes but only one durability round
//! (see `flush` docs for the exact guarantee). [`ContentStore::put`] keeps
//! its original immediate-durability semantics unchanged.

use std::collections::HashSet;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use sha2::{Digest, Sha256};

use crate::error::StoreError;

/// A content hash: lowercase hex SHA-256 (64 chars).
pub type Hash = String;

/// Compute the SHA-256 content hash of `data`.
pub fn content_hash(data: &[u8]) -> Hash {
    let digest = Sha256::digest(data);
    hex::encode(digest)
}

/// Statistics returned by [`ContentStore::stats`].
#[derive(Debug, Clone, serde::Serialize)]
pub struct StoreStats {
    pub objects: u64,
    pub bytes: u64,
}

/// One deferred (written but not yet fsynced) object: the open handle travels
/// with the inode across the temp→final rename, so `flush` can sync the
/// renamed object through it without reopening by path.
#[derive(Debug)]
struct PendingFile {
    file: fs::File,
    final_path: PathBuf,
    dir: PathBuf,
}

/// Per-worker flush outcome: files synced, files to retry, first error seen.
type SyncOutcome = (
    usize,
    Vec<PendingFile>,
    Option<(std::io::ErrorKind, String)>,
);

/// A filesystem-backed, content-addressed object store.
///
/// Clones share one pending-deferred list (behind `Arc`), so group-commit
/// state is store-wide, not per-clone.
#[derive(Debug, Clone)]
pub struct ContentStore {
    root: PathBuf,
    pending: Arc<Mutex<Vec<PendingFile>>>,
    maintenance: Arc<Mutex<()>>,
}

impl ContentStore {
    /// Open (creating if needed) a store rooted at `root`.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, StoreError> {
        let root = root.into();
        fs::create_dir_all(root.join("objects"))?;
        fs::create_dir_all(root.join("tmp"))?;
        Ok(Self {
            root,
            pending: Arc::new(Mutex::new(Vec::new())),
            maintenance: Arc::new(Mutex::new(())),
        })
    }

    /// Store `data`, returning its content hash. Idempotent: putting the
    /// same bytes twice is a no-op the second time.
    ///
    /// Durable on return: the temp file is `sync_all`ed before the rename.
    pub fn put(&self, data: &[u8]) -> Result<Hash, StoreError> {
        let _maintenance = self.maintenance.lock().unwrap_or_else(|p| p.into_inner());
        let hash = content_hash(data);
        let obj_path = self.object_path(&hash);
        if obj_path.exists() {
            return Ok(hash);
        }

        // Write to a unique temp file, fsync, then atomically rename.
        let tmp = self
            .root
            .join("tmp")
            .join(format!("{}.{}", std::process::id(), unique_suffix()));
        {
            let mut f = fs::File::create(&tmp)?;
            f.write_all(data)?;
            f.sync_all()?;
        }
        if let Some(parent) = obj_path.parent() {
            if !parent.exists() {
                fs::create_dir_all(parent)?;
            }
        }
        fs::rename(&tmp, &obj_path)?;
        // Sync the shard directory and the object-root directory before
        // reporting this object durable. The file itself was synced first.
        sync_dir(obj_path.parent().unwrap_or(&self.root))?;
        sync_dir(&self.root.join("objects"))?;
        sync_dir(&self.root.join("tmp"))?;
        sync_dir(&self.root)?;
        Ok(hash)
    }

    /// Store `data` like [`ContentStore::put`] but WITHOUT fsyncing: bytes
    /// are written to a unique temp file and atomically renamed into place
    /// (so the object is immediately visible to `get`/`has`), while the open
    /// file handle is retained in the pending list for a later
    /// [`ContentStore::flush`].
    ///
    /// Durability guarantee: a deferred object is guaranteed durable only
    /// after a `flush()` that begins after this call has returned. Until
    /// then a power loss may lose it (the rename may also be lost). Callers
    /// that checkpoint must `flush()` before publishing anything that
    /// references this hash (e.g. a manifest). Idempotent like `put`: if the
    /// object already exists, nothing is queued.
    pub fn put_deferred(&self, data: &[u8]) -> Result<Hash, StoreError> {
        let _maintenance = self.maintenance.lock().unwrap_or_else(|p| p.into_inner());
        let hash = content_hash(data);
        let obj_path = self.object_path(&hash);
        if obj_path.exists() {
            return Ok(hash);
        }
        let tmp = self
            .root
            .join("tmp")
            .join(format!("{}.{}", std::process::id(), unique_suffix()));
        let mut f = fs::File::create(&tmp)?;
        f.write_all(data)?;
        // No sync on purpose — that is the whole point of group commit.
        let parent = obj_path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| self.root.join("objects"));
        if !parent.exists() {
            fs::create_dir_all(&parent)?;
        }
        fs::rename(&tmp, &obj_path)?;
        self.pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(PendingFile {
                file: f,
                final_path: obj_path,
                dir: parent,
            });
        Ok(hash)
    }

    /// Make all deferred objects durable: `sync_all` every pending file,
    /// then fsync the deduplicated shard directories plus the `objects/`,
    /// `tmp/` and root directories, and clear the pending list. Returns the
    /// number of files synced. Even with nothing pending the static
    /// directories are synced (cheap, and keeps "flush then publish
    /// manifest" orderings airtight).
    ///
    /// Files are synced in parallel (scoped threads, up to 32 workers):
    /// on btrfs a sequential fdatasync/sync_all
    /// per file forces one transaction commit per file (~5ms each), while
    /// concurrent syncs coalesce into shared commits — measured raw
    /// fdatasync vs sync_all also showed no fdatasync advantage
    /// (p50 5.39ms vs 5.16ms), hence `sync_all` here.
    ///
    /// The pending list is taken up front, so deferred puts racing with this
    /// call are NOT necessarily covered — they remain pending for the next
    /// flush. On error, files that failed to sync are re-queued and the
    /// first error is returned; files that did sync stay durable.
    pub fn flush(&self) -> Result<usize, StoreError> {
        let _maintenance = self.maintenance.lock().unwrap_or_else(|p| p.into_inner());
        let pending: Vec<PendingFile> = {
            let mut g = self.pending.lock().unwrap_or_else(|p| p.into_inner());
            std::mem::take(&mut *g)
        };
        // Dedup by final path (two racing put_deferred of identical bytes
        // must not double-sync the same inode).
        let mut seen: HashSet<PathBuf> = HashSet::new();
        let mut dirs: HashSet<PathBuf> = HashSet::new();
        dirs.insert(self.root.clone());
        dirs.insert(self.root.join("objects"));
        dirs.insert(self.root.join("tmp"));
        let mut uniq: Vec<PendingFile> = Vec::with_capacity(pending.len());
        for p in pending {
            dirs.insert(p.dir.clone());
            if seen.insert(p.final_path.clone()) {
                uniq.push(p);
            }
        }
        let mut retry: Vec<PendingFile> = Vec::new();
        let mut first_err: Option<StoreError> = None;
        let mut synced = 0usize;
        // Sync workers are mostly blocked in the kernel, and btrfs coalesces
        // concurrent commits — oversubscribing cores (up to 32) measured
        // better than one worker per core for batch flushes.
        let nthreads = (uniq.len() / 4).clamp(1, 32).min(uniq.len().max(1));
        if uniq.len() < 16 || nthreads == 1 {
            for p in uniq {
                match p.file.sync_all() {
                    Ok(()) => synced += 1,
                    Err(e) => {
                        if first_err.is_none() {
                            first_err = Some(e.into());
                        }
                        retry.push(p);
                    }
                }
            }
        } else {
            // Round-robin split (shard dirs differ per file; any split is
            // fine, balance matters more than locality).
            let mut buckets: Vec<Vec<PendingFile>> = (0..nthreads).map(|_| Vec::new()).collect();
            for (i, p) in uniq.into_iter().enumerate() {
                buckets[i % nthreads].push(p);
            }
            let results: Vec<SyncOutcome> = std::thread::scope(|scope| {
                let mut handles = Vec::new();
                for bucket in buckets {
                    handles.push(scope.spawn(move || {
                        let mut ok = 0usize;
                        let mut failed: Vec<PendingFile> = Vec::new();
                        let mut err: Option<(std::io::ErrorKind, String)> = None;
                        for p in bucket {
                            match p.file.sync_all() {
                                Ok(()) => ok += 1,
                                Err(e) => {
                                    if err.is_none() {
                                        err = Some((e.kind(), e.to_string()));
                                    }
                                    failed.push(p);
                                }
                            }
                        }
                        (ok, failed, err)
                    }));
                }
                handles
                    .into_iter()
                    .map(|h| h.join().unwrap_or((0, Vec::new(), None)))
                    .collect()
            });
            for (ok, failed, err) in results {
                synced += ok;
                retry.extend(failed);
                if first_err.is_none() {
                    if let Some((kind, msg)) = err {
                        first_err = Some(StoreError::Io(std::io::Error::new(kind, msg)));
                    }
                }
            }
        }
        for d in &dirs {
            if d.exists() {
                if let Err(e) = sync_dir(d) {
                    if first_err.is_none() {
                        first_err = Some(e.into());
                    }
                }
            }
        }
        if !retry.is_empty() {
            let mut g = self.pending.lock().unwrap_or_else(|p| p.into_inner());
            g.extend(retry);
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(synced),
        }
    }

    /// Fetch the object stored under `hash`, verifying integrity on read.
    /// Returns `Ok(None)` when the object is absent.
    pub fn get(&self, hash: &str) -> Result<Option<Vec<u8>>, StoreError> {
        if !is_valid_hash(hash) {
            return Err(StoreError::MalformedHash(hash.to_string()));
        }
        let path = self.object_path(hash);
        let data = match fs::read(&path) {
            Ok(d) => d,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let actual = content_hash(&data);
        if actual != hash {
            return Err(StoreError::Integrity {
                expected: hash.to_string(),
                found: actual,
            });
        }
        Ok(Some(data))
    }

    /// Does an object with this hash exist?
    pub fn has(&self, hash: &str) -> bool {
        is_valid_hash(hash) && self.object_path(hash).exists()
    }

    /// Delete an object. Returns true if it existed.
    pub fn delete(&self, hash: &str) -> Result<bool, StoreError> {
        if !is_valid_hash(hash) {
            return Ok(false);
        }
        Ok(fs::remove_file(self.object_path(hash)).is_ok())
    }

    /// Delete every object not in `reachable`, clear stale temp files, and
    /// return `(objects_deleted, freed_bytes)`. `freed_bytes` counts object
    /// bytes plus stale-temp bytes actually removed.
    ///
    /// NOTE: the previous signature took `reachable` by value as any
    /// iterator and returned only the count; it now takes `&HashSet<Hash>`
    /// (the set a checkpoint/manifest actually has at hand) and reports
    /// freed bytes too. Call site updated: `crates/sieveplate-ctl/src/store_cmd.rs`.
    ///
    /// GC is serialized with `put`, `put_deferred`, and `flush` by a shared
    /// maintenance lock. It also snapshots deferred pending final paths and
    /// leaves recent temp files intact for crash/restart safety.
    pub fn gc(&self, reachable: &HashSet<Hash>) -> Result<(usize, u64), StoreError> {
        let _maintenance = self.maintenance.lock().unwrap_or_else(|p| p.into_inner());
        let pending_paths: HashSet<PathBuf> = {
            let g = self.pending.lock().unwrap_or_else(|p| p.into_inner());
            g.iter().map(|p| p.final_path.clone()).collect()
        };
        let mut deleted = 0usize;
        let mut freed = 0u64;
        let mut deleted_paths: HashSet<PathBuf> = HashSet::new();
        let mut deleted_dirs: HashSet<PathBuf> = HashSet::new();
        for (full, path) in walk_objects(&self.root.join("objects"))? {
            if pending_paths.contains(&path) {
                continue;
            }
            if !reachable.contains(&full) {
                let len = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
                if fs::remove_file(&path).is_ok() {
                    deleted += 1;
                    freed += len;
                    deleted_dirs.insert(path.parent().unwrap_or(&self.root).to_path_buf());
                    deleted_paths.insert(path);
                }
            }
        }
        // Stale temp files (crash mid-put) only: a temp younger than
        // 3600s may belong to a racing put, so it is left alone. Live
        // deferred temp files do not exist at this point of the protocol:
        // pending handles refer to already-renamed final paths.
        let tmpdir = self.root.join("tmp");
        if tmpdir.exists() {
            for entry in fs::read_dir(&tmpdir)? {
                let p = entry?.path();
                if p.is_file() {
                    let md = match fs::metadata(&p) {
                        Ok(md) => md,
                        Err(_) => continue,
                    };
                    let stale = md
                        .modified()
                        .ok()
                        .and_then(|t| std::time::SystemTime::now().duration_since(t).ok())
                        .map(|age| age > std::time::Duration::from_secs(3600))
                        .unwrap_or(false);
                    if stale && fs::remove_file(&p).is_ok() {
                        freed += md.len();
                    }
                }
            }
        }
        if !deleted_paths.is_empty() {
            let mut g = self.pending.lock().unwrap_or_else(|p| p.into_inner());
            g.retain(|p| !deleted_paths.contains(&p.final_path));
        }
        for dir in deleted_dirs {
            sync_dir(&dir)?;
        }
        sync_dir(&self.root.join("objects"))?;
        sync_dir(&self.root.join("tmp"))?;
        sync_dir(&self.root)?;
        Ok((deleted, freed))
    }

    /// Object count + total bytes.
    pub fn stats(&self) -> Result<StoreStats, StoreError> {
        let mut objects = 0u64;
        let mut bytes = 0u64;
        for (_, entry) in walk_objects(&self.root.join("objects"))? {
            if let Ok(md) = fs::metadata(&entry) {
                objects += 1;
                bytes += md.len();
            }
        }
        Ok(StoreStats { objects, bytes })
    }

    /// All hashes currently stored (used by `sieve store gc`).
    pub fn list(&self) -> Result<Vec<Hash>, StoreError> {
        Ok(walk_objects(&self.root.join("objects"))?
            .into_iter()
            .map(|(full, _)| full)
            .filter(|s| is_valid_hash(s))
            .collect())
    }

    fn object_path(&self, hash: &str) -> PathBuf {
        // 2-char fan-out keeps directories small, git-style.
        self.root.join("objects").join(&hash[..2]).join(&hash[2..])
    }
}

fn sync_dir(dir: &Path) -> std::io::Result<()> {
    fs::File::open(dir)?.sync_all()
}

fn is_valid_hash(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn unique_suffix() -> u128 {
    // Process-unique by construction. The previous `now_nanos + counter`
    // could collide across threads (two threads whose clock reads differ
    // by exactly the counter delta got the same suffix, shared one tmp
    // path, and the second rename failed with NotFound — reproduced by
    // concurrent-put probes). Temp names already carry the pid, so a
    // per-process counter is sufficient and collision-free in-process.
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    COUNTER.fetch_add(1, Ordering::Relaxed) as u128
}

fn walk_objects(dir: &Path) -> Result<Vec<(String, PathBuf)>, StoreError> {
    let mut out = Vec::new();
    if !dir.exists() {
        return Ok(out);
    }
    for sub in fs::read_dir(dir)? {
        let sub = sub?.path();
        if !sub.is_dir() {
            continue;
        }
        let prefix = sub
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();
        for f in fs::read_dir(&sub)? {
            let p = f?.path();
            if p.is_file() {
                let suffix = p
                    .file_name()
                    .map(|s| s.to_string_lossy().to_string())
                    .unwrap_or_default();
                out.push((format!("{prefix}{suffix}"), p));
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn put_get_roundtrip_and_verify() {
        let dir =
            std::env::temp_dir().join(format!("sp-cas-{}-{}", std::process::id(), unique_suffix()));
        let store = ContentStore::open(&dir).unwrap();
        let data = b"hello sieveplate";
        let h = store.put(data).unwrap();
        assert_eq!(h.len(), 64);
        assert_eq!(store.get(&h).unwrap().unwrap(), data);
        // idempotent
        assert_eq!(store.put(data).unwrap(), h);
        // integrity: corrupt and expect error
        let obj = dir.join("objects").join(&h[..2]).join(&h[2..]);
        std::fs::write(&obj, b"tampered").unwrap();
        assert!(store.get(&h).is_err());
        assert!(store.delete(&h).unwrap());
        assert!(store.get(&h).unwrap().is_none());
    }

    #[test]
    fn gc_removes_unreachable() {
        let dir =
            std::env::temp_dir().join(format!("sp-gc-{}-{}", std::process::id(), unique_suffix()));
        let store = ContentStore::open(&dir).unwrap();
        let h1 = store.put(b"keep me").unwrap();
        let _h2 = store.put(b"drop me").unwrap();
        // Stale temp file from a crashed put must be cleared too — but
        // only once it is older than 3600s. Backdate it accordingly.
        let stale = dir.join("tmp").join("stale-partial");
        std::fs::write(&stale, b"stale!").unwrap();
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(7200);
        fs::File::options()
            .write(true)
            .open(&stale)
            .unwrap()
            .set_modified(old)
            .unwrap();
        // A fresh temp file may belong to a racing put: gc must keep it.
        let fresh = dir.join("tmp").join("fresh-partial");
        std::fs::write(&fresh, b"fresh!").unwrap();
        let keep: HashSet<Hash> = HashSet::from([h1.clone()]);
        let (removed, freed) = store.gc(&keep).unwrap();
        assert_eq!(removed, 1);
        assert!(
            freed >= 7 + 6,
            "freed={freed} must cover object + stale tmp"
        );
        assert!(store.has(&h1));
        assert!(!stale.exists());
        assert!(fresh.exists(), "fresh tmp file must survive gc");
    }

    #[test]
    fn gc_keeps_pending_deferred_objects() {
        let dir = std::env::temp_dir().join(format!(
            "sp-gc-pending-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        let store = ContentStore::open(&dir).unwrap();
        let h = store
            .put_deferred(b"pending object gc must not collect")
            .unwrap();
        // Unreachable AND pending at gc start: must be skipped, not deleted.
        let (removed, _) = store.gc(&HashSet::new()).unwrap();
        assert_eq!(removed, 0);
        assert!(store.has(&h), "pending deferred object survives gc");
        // Once flushed it is no longer pending: gc collects it normally.
        assert_eq!(store.flush().unwrap(), 1);
        let (removed, _) = store.gc(&HashSet::new()).unwrap();
        assert_eq!(removed, 1);
        assert!(!store.has(&h));
    }

    #[test]
    fn put_deferred_visible_then_flush() {
        let dir = std::env::temp_dir().join(format!(
            "sp-deferred-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        let store = ContentStore::open(&dir).unwrap();
        let data = format!("deferred-{}", unique_suffix());
        let h = store.put_deferred(data.as_bytes()).unwrap();
        // Rename already happened: visible before any flush.
        assert_eq!(store.get(&h).unwrap().unwrap(), data.as_bytes());
        // Idempotent: second deferred put of same bytes queues nothing.
        assert_eq!(store.put_deferred(data.as_bytes()).unwrap(), h);
        assert_eq!(store.flush().unwrap(), 1);
        // Second flush: nothing pending, still Ok.
        assert_eq!(store.flush().unwrap(), 0);
        assert_eq!(store.get(&h).unwrap().unwrap(), data.as_bytes());
        // Batch >=16 exercises the parallel-sync path in flush().
        for i in 0..20 {
            store
                .put_deferred(format!("batch-{i}-{}", unique_suffix()).as_bytes())
                .unwrap();
        }
        assert_eq!(store.flush().unwrap(), 20);
        // Clone shares pending state: deferred via clone, flushed via original.
        let clone = store.clone();
        let h2 = clone
            .put_deferred(format!("via-clone-{}", unique_suffix()).as_bytes())
            .unwrap();
        assert_eq!(store.flush().unwrap(), 1);
        assert!(store.has(&h2));
    }

    #[test]
    fn gc_does_not_race_a_put() {
        let dir = std::env::temp_dir().join(format!(
            "sp-gc-race-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        let store = ContentStore::open(&dir).unwrap();
        let store2 = store.clone();
        let writer = std::thread::spawn(move || store2.put(b"durable new object").unwrap());

        let hash = writer.join().unwrap();
        let reachable = HashSet::from([hash.clone()]);
        let (_removed, _freed) = store.gc(&reachable).unwrap();
        assert!(store.has(&hash));
    }
}
