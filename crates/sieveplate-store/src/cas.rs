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
//! Durable writes ([`ContentStore::put`]): the temp file is fsynced before
//! the rename, and the shard directory, `objects/`, `tmp/` and the root are
//! fsynced afterwards, so both the data and the directory entries survive a
//! crash. `put` also never trusts the mere *presence* of an existing file:
//! it opens the object, compares its length **and content hash** against the
//! data, and then either repairs it (hash or length mismatch, unreadable or
//! unstable file → full rewrite via the durable path) or fsyncs the existing
//! file plus its directories before returning. This closes two holes: `put`
//! after an unflushed [`ContentStore::put_deferred`] now makes the object
//! durable instead of silently inheriting the deferred (non-durable) state,
//! and truncated/zero-length/same-length-corrupted objects are repaired
//! instead of reported present.
//!
//! Group commit: [`ContentStore::put_deferred`] performs the same
//! write-temp → rename dance without the per-file fsync, retaining an open
//! handle per deferred object. [`ContentStore::flush`] then syncs all
//! pending files plus the affected shard directories in one batch, so a
//! caller persisting N objects pays N writes but only one durability round
//! (see `flush` docs for the exact guarantee). Flushes are serialized
//! against each other, so a flush that begins after a `put_deferred` has
//! returned always covers that object. An *existing, intact* object found by
//! `put_deferred` is re-queued for the next flush (dedup by inode, so
//! same-process duplicates add no handle): this keeps the guarantee true
//! even when the pre-existing bytes were never fsynced, e.g. an unflushed
//! `put_deferred` from a previous run whose file survived the crash.
//!
//! Maintenance locking: writers (`put`, `put_deferred`, `flush`) take the
//! *shared* guard of an in-process `std::sync::RwLock`; maintenance (`gc`)
//! takes the *exclusive* guard for its whole delete phase. Cost of the
//! guarantee: while GC runs, every writer blocks until the delete phase
//! completes (readers never block — `get`/`has`/`list`/`stats` take no
//! maintenance lock and may observe a concurrent GC removing unreachable
//! objects). This replaces the earlier store-wide `Mutex`, which also
//! serialized writers against each other; with the shared guard concurrent
//! writers proceed in parallel and only GC is exclusive. What is now
//! guaranteed (single process): a GC delete walk never observes an object
//! whose `put`/`put_deferred` has not returned, and it deletes only objects
//! that are neither pending-deferred nor in the caller's `reachable` set.
//! Not guaranteed: cross-process exclusion (multiple processes, or
//! separately `open`ed handles on one root, share no lock — out of scope),
//! and a `put` racing a `put_deferred` of *identical* bytes on another
//! thread may see the deferred inode replaced in the microsecond window
//! after its stability check (the replacement is covered by the next
//! `flush`, which syncs every queued handle).

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

#[cfg(not(feature = "blake3"))]
use sha2::{Digest, Sha256};

use crate::error::StoreError;

/// A content hash: lowercase hex SHA-256 (64 chars).
pub type Hash = String;

/// Compute the content hash of `data`.
#[cfg(not(feature = "blake3"))]
pub fn content_hash(data: &[u8]) -> Hash {
    let digest = Sha256::digest(data);
    hex::encode(digest)
}

/// Compute the BLAKE3 content hash of `data`.
#[cfg(feature = "blake3")]
pub fn content_hash(data: &[u8]) -> Hash {
    blake3::hash(data).to_hex().to_string()
}

/// Statistics snapshot returned by [`ContentStore::stats`]: on-disk totals
/// (`objects`, `bytes`) plus process-lifetime write-path counters.
#[derive(Debug, Clone, serde::Serialize)]
pub struct StoreStats {
    pub objects: u64,
    pub bytes: u64,
    /// `put` calls that wrote a brand-new object (temp + fsync + rename +
    /// directory fsyncs).
    pub puts_new: u64,
    /// `put` calls that found an existing object with a wrong length (or an
    /// unreadable/unstable file) and rewrote it through the durable path.
    pub puts_existing_repaired: u64,
    /// `put` calls that found an existing object of the right length and
    /// content hash and fsynced it plus its directories before returning
    /// (e.g. `put` after an unflushed `put_deferred`, or an idempotent
    /// re-put).
    pub puts_existing_verified: u64,
    /// `put_deferred` calls that found an existing object with a content
    /// hash or length mismatch (or an unreadable file) and replaced it via
    /// the deferred write path.
    pub puts_deferred_existing_repaired: u64,
    /// `put_deferred` calls that found an existing intact object and
    /// re-queued its handle for the next flush (dedup by inode: duplicates
    /// of an object already pending add no handle and are not counted).
    pub puts_deferred_existing_requeued: u64,
    /// `flush` invocations, including no-op flushes.
    pub flush_calls: u64,
    /// `flush` calls answered by a concurrent flush's round (group commit).
    pub flush_coalesced: u64,
    /// Deferred objects whose fsync failed. The failed handle is never
    /// synced again: on Linux a failed writeback marks the pages clean,
    /// so a second fsync can succeed over lost data ("fsyncgate").
    pub flush_fsync_failures: u64,
    /// Objects rewritten from their in-memory bytes into a fresh file
    /// (synced, then renamed over the object) after a failed fsync.
    pub flush_fsync_rewrites: u64,
}

/// Atomic write-path counters shared by all clones of one [`ContentStore`].
#[derive(Debug, Default)]
struct Counters {
    puts_new: AtomicU64,
    puts_existing_repaired: AtomicU64,
    puts_existing_verified: AtomicU64,
    puts_deferred_existing_repaired: AtomicU64,
    puts_deferred_existing_requeued: AtomicU64,
    flush_calls: AtomicU64,
    flush_coalesced: AtomicU64,
    flush_fsync_failures: AtomicU64,
    flush_fsync_rewrites: AtomicU64,
    /// Test knob: fail the next N object fsyncs (see
    /// [`ContentStore::inject_sync_faults`]).
    fault_syncs: AtomicU64,
}

impl Counters {
    fn sync_file(&self, f: &fs::File) -> std::io::Result<()> {
        if crate::failpoint::take_one(&self.fault_syncs) {
            return Err(std::io::Error::other("injected fsync fault"));
        }
        f.sync_all()
    }
}

/// Outcome of inspecting an existing object during [`ContentStore::put`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExistingState {
    /// Nothing linked at the path; caller does a normal durable write.
    Absent,
    /// Present, right length, fsynced while still linked; dirs fsynced.
    Verified,
    /// Missing, unreadable, wrong length, or persistently unstable: rewrite.
    NeedsRepair,
}

/// One deferred (written but not yet fsynced) object: the open handle travels
/// with the inode across the temp→final rename, so `flush` can sync the
/// renamed object through it without reopening by path.
#[derive(Debug)]
struct PendingFile {
    file: fs::File,
    final_path: PathBuf,
    dir: PathBuf,
    /// Original content, kept so a failed fsync can be answered by a
    /// rewrite into a fresh file instead of a retried fsync (review I1).
    data: Arc<Vec<u8>>,
    /// Set after an fsync of `file` failed: that handle must never be
    /// synced again, the object is rewritten instead.
    needs_rewrite: bool,
}

impl PendingFile {
    fn new(file: fs::File, final_path: PathBuf, dir: PathBuf, data: Arc<Vec<u8>>) -> Self {
        PendingFile {
            file,
            final_path,
            dir,
            data,
            needs_rewrite: false,
        }
    }

    /// Make the object durable. A fresh handle is fsynced. After a failed
    /// fsync the handle is never synced again (on Linux the failed
    /// writeback marked the pages clean, so a retry can report lost data
    /// as durable): the object is rewritten from `data` into a new temp
    /// file in `tmp_dir`, that file is fsynced and renamed over the object.
    /// The caller's directory-sync phase covers `tmp_dir` and the object's
    /// directory, so the rename is durable before the flush returns.
    fn make_durable(&mut self, tmp_dir: &Path, counters: &Counters) -> std::io::Result<()> {
        if !self.needs_rewrite {
            match counters.sync_file(&self.file) {
                Ok(()) => return Ok(()),
                Err(e) => {
                    self.needs_rewrite = true;
                    counters
                        .flush_fsync_failures
                        .fetch_add(1, Ordering::Relaxed);
                    eprintln!(
                        "cas: fsync of {} failed ({e}); rewriting it from memory \
                         instead of retrying the fsync",
                        self.final_path.display()
                    );
                }
            }
        }
        let tmp = tmp_dir.join(format!("{}.{}", std::process::id(), unique_suffix()));
        let mut f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
        let res = f
            .write_all(&self.data)
            .and_then(|()| counters.sync_file(&f))
            .and_then(|()| fs::rename(&tmp, &self.final_path));
        if let Err(e) = res {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
        self.file = f;
        self.needs_rewrite = false;
        counters
            .flush_fsync_rewrites
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

/// Most worker threads one flush phase spawns. Sync workers spend their time
/// blocked in the kernel, so this oversubscribes cores on purpose.
const MAX_SYNC_WORKERS: usize = 32;

/// Typical sync latency above which a flush syncs its files (and then its
/// directories) on concurrent threads. Below it, spawning a thread per sync
/// costs about as much as the sync itself (fast NVMe: ~50-100 us per
/// fsync, ~7 syncs per durable turn), and the syncs run serially.
const PARALLEL_SYNC_MIN: Duration = Duration::from_micros(250);

/// Fold one sync's latency into the running average (1/8 weight).
fn note_sync(avg_ns: &AtomicU64, took: Duration) {
    let new = took.as_nanos().min(u64::MAX as u128) as u64;
    let old = avg_ns.load(Ordering::Relaxed);
    let next = if old == 0 {
        new
    } else {
        old - old / 8 + new / 8
    };
    avg_ns.store(next, Ordering::Relaxed);
}

/// Every this many flushes, a flush whose syncs would run concurrently runs
/// them serially instead, to measure the disk again.
const SERIAL_PROBE_EVERY: u64 = 16;

/// Workers for flush number `nth`: one per sync (up to [`MAX_SYNC_WORKERS`])
/// when serial syncs on this disk are slow, else one (serial, inline).
///
/// Only serial syncs are measured: concurrent ones all wait for the same
/// journal commit, so their latency says nothing about one sync, and
/// counting it would keep a fast disk in concurrent mode for good. While
/// concurrent, every [`SERIAL_PROBE_EVERY`]th flush runs serially to keep
/// the average current.
fn sync_workers(avg_ns: &AtomicU64, nth: u64) -> usize {
    let slow = Duration::from_nanos(avg_ns.load(Ordering::Relaxed)) >= PARALLEL_SYNC_MIN;
    if slow && !nth.is_multiple_of(SERIAL_PROBE_EVERY) {
        MAX_SYNC_WORKERS
    } else {
        1
    }
}

/// Files one worker syncs in a large flush on a fast disk, and the flush
/// size from which a fast disk's file syncs are split at all (the rule the
/// store used before syncs adapted to the disk).
const FILES_PER_FAST_WORKER: usize = 4;
const FAST_SPLIT_MIN: usize = 16;

/// Workers for the file phase on a fast disk: large flushes split over a
/// few threads, four files each; smaller ones run serially.
fn fast_disk_file_workers(files: usize) -> usize {
    if files < FAST_SPLIT_MIN {
        1
    } else {
        (files / FILES_PER_FAST_WORKER).clamp(1, MAX_SYNC_WORKERS)
    }
}

/// Split `items` round-robin into at most `max` buckets and run `f` on each
/// bucket on its own scoped thread; a single bucket runs inline.
fn par_buckets<T: Send, R: Send>(
    items: Vec<T>,
    max: usize,
    f: impl Fn(Vec<T>) -> R + Sync,
) -> Vec<R> {
    let n = items.len().min(max).max(1);
    if n == 1 {
        return vec![f(items)];
    }
    let mut buckets: Vec<Vec<T>> = (0..n).map(|_| Vec::new()).collect();
    for (i, it) in items.into_iter().enumerate() {
        buckets[i % n].push(it);
    }
    let f = &f;
    std::thread::scope(|scope| {
        let handles: Vec<_> = buckets
            .into_iter()
            .map(|b| scope.spawn(move || f(b)))
            .collect();
        handles
            .into_iter()
            .map(|h| match h.join() {
                Ok(r) => r,
                Err(p) => std::panic::resume_unwind(p),
            })
            .collect()
    })
}

/// Per-worker flush outcome: files synced, files to retry, first error seen.
type SyncOutcome = (
    usize,
    Vec<PendingFile>,
    Option<(std::io::ErrorKind, String)>,
);

/// Per-worker directory sync outcome: directories that failed, first error.
type DirOutcome = (Vec<PathBuf>, Option<(std::io::ErrorKind, String)>);

/// How many flush sync rounds may overlap. One successor round can sync
/// newly queued objects while the previous round's slow fsyncs are still in
/// flight; further callers wait for the chain so batches still coalesce.
const MAX_INFLIGHT_FLUSH_ROUNDS: usize = 2;

#[derive(Debug)]
struct FlushRound {
    /// Highest ticket whose pending batch this round took.
    cover: u64,
    /// The batch sync finished; `ok` says whether it succeeded.
    synced: bool,
    ok: bool,
}

#[derive(Debug, Default)]
struct FlushState {
    next_ticket: u64,
    /// Highest ticket whose round (and every predecessor) succeeded.
    done: u64,
    /// Tickets at or below this watermark were in flight when a round
    /// failed; they report an error instead of claiming durability.
    fail_through: u64,
    fail_error: Option<(std::io::ErrorKind, String)>,
    /// Leaders started but not yet returned (counting completed ones that
    /// are still waiting for an earlier round to publish `done`).
    active: usize,
    next_round: u64,
    /// Active/synced rounds in creation order. Covers are strictly increasing.
    rounds: BTreeMap<u64, FlushRound>,
    /// Directories whose sync failed, for the next round to sync again.
    retry_dirs: Vec<PathBuf>,
}

impl FlushState {
    /// Publish `done` over the rounds that finished syncing, in order, up to
    /// the first one still syncing. A round that failed, or was in flight
    /// when another did, is passed over: rounds after it took what it could
    /// not sync, and their callers wait for nothing else.
    fn publish(&mut self) {
        while let Some(first) = self.rounds.first_entry() {
            if !first.get().synced && first.get().cover > self.done {
                break;
            }
            let r = first.remove();
            if r.ok && r.cover > self.fail_through {
                self.done = self.done.max(r.cover);
            }
        }
    }
}

fn flush_state_error(st: &FlushState) -> StoreError {
    let (kind, msg) = st.fail_error.clone().unwrap_or((
        std::io::ErrorKind::Other,
        "flush failed in a concurrent round".to_string(),
    ));
    StoreError::Io(std::io::Error::new(kind, msg))
}

/// A filesystem-backed, content-addressed object store.
///
/// Clones share one pending-deferred list, one maintenance lock and one set
/// of write counters (behind `Arc`), so group-commit state, GC exclusion
/// and stats are store-wide, not per-clone.
#[derive(Debug, Clone)]
pub struct ContentStore {
    root: PathBuf,
    pending: Arc<parking_lot::Mutex<Vec<PendingFile>>>,
    /// Inodes currently queued in `pending`, so `put_deferred` can skip
    /// re-queueing a duplicate handle for an object whose original handle is
    /// still pending (flush clears the set when it takes the list).
    pending_inodes: Arc<parking_lot::Mutex<HashSet<u64>>>,
    /// Coordinates flush tickets and group-commit rounds. No lock is held
    /// while a round fsyncs: one successor round may overlap the current
    /// round, and a round only publishes success after its predecessor does,
    /// preserving "a flush that begins after a put_deferred returned covers
    /// that object or fails". The mutex is never held across fsyncs.
    flush_state: Arc<(Mutex<FlushState>, Condvar)>,
    /// Shared for writer phases (`put`, `put_deferred`, `flush`), exclusive
    /// for maintenance (`gc`). See the module docs for the guarantees and
    /// the single-process caveat.
    maintenance: Arc<RwLock<()>>,
    counters: Arc<Counters>,
    /// Running average of one file or directory sync, in ns (0 = none
    /// measured yet); picks serial or concurrent syncs in `flush`.
    sync_avg_ns: Arc<AtomicU64>,
    /// Flushes that synced anything, for the serial probes.
    sync_phases: Arc<AtomicU64>,
}

impl ContentStore {
    /// Open (creating if needed) a store rooted at `root`.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, StoreError> {
        let root = root.into();
        fs::create_dir_all(root.join("objects"))?;
        fs::create_dir_all(root.join("tmp"))?;
        Ok(Self {
            root,
            pending: Arc::new(parking_lot::Mutex::new(Vec::new())),
            pending_inodes: Arc::new(parking_lot::Mutex::new(HashSet::new())),
            flush_state: Arc::new((Mutex::new(FlushState::default()), Condvar::new())),
            maintenance: Arc::new(RwLock::new(())),
            counters: Arc::new(Counters::default()),
            sync_avg_ns: Arc::new(AtomicU64::new(0)),
            sync_phases: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Store `data`, returning its content hash. Idempotent: putting the
    /// same bytes twice is a no-op the second time.
    ///
    /// Durable on return: a new object goes through temp file → `sync_all` →
    /// atomic rename → fsync of the shard directory, `objects/`, `tmp/` and
    /// root. An *existing* object is not trusted on presence alone: it is
    /// opened, its length and content hash are checked against `data`, and
    /// it is either repaired (mismatch / unreadable / unstable inode → full
    /// rewrite) or fsynced together with its directories before `Ok` is
    /// returned. That last step is what makes `put` after an unflushed
    /// `put_deferred` actually durable.
    pub fn put(&self, data: &[u8]) -> Result<Hash, StoreError> {
        let _maintenance = self.maintenance.read().unwrap_or_else(|p| p.into_inner());
        self.put_locked(data)
    }

    /// `put` without taking the maintenance lock; the caller must hold the
    /// shared (read) maintenance guard. Split out so the concurrent-GC test
    /// can hold the shared guard across a put + immediate verify without
    /// recursive locking.
    fn put_locked(&self, data: &[u8]) -> Result<Hash, StoreError> {
        let hash = content_hash(data);
        let obj_path = self.object_path(&hash);
        match self.make_existing_durable(&obj_path, data, &hash)? {
            ExistingState::Verified => {
                self.counters
                    .puts_existing_verified
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(hash);
            }
            ExistingState::NeedsRepair => {
                self.write_object_durable(&obj_path, data)?;
                self.counters
                    .puts_existing_repaired
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(hash);
            }
            ExistingState::Absent => {}
        }
        self.write_object_durable(&obj_path, data)?;
        self.counters.puts_new.fetch_add(1, Ordering::Relaxed);
        Ok(hash)
    }

    /// Inspect an already-linked object file and make it durable before
    /// `put` may report success.
    /// - `Absent`: nothing at `obj_path`; caller does a normal write.
    /// - `Verified`: length and content hash matched, the file was
    ///   `sync_all`ed while still linked at `obj_path`, and the directory
    ///   entries were fsynced.
    /// - `NeedsRepair`: hash or length mismatched, file unreadable, or the
    ///   inode kept being replaced mid-sync (persistent same-content rename
    ///   churn); caller rewrites via the durable path.
    fn make_existing_durable(
        &self,
        obj_path: &Path,
        data: &[u8],
        hash: &str,
    ) -> Result<ExistingState, StoreError> {
        let mut f = match fs::File::open(obj_path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(ExistingState::Absent);
            }
            // Unreadable (permissions, wrong type, ...): attempt repair.
            Err(_) => return Ok(ExistingState::NeedsRepair),
        };
        if f.metadata()?.len() != data.len() as u64 {
            // Truncated / zero-length / otherwise wrong-sized object: the
            // on-disk bytes cannot be `data`. Rewrite instead of silently
            // reporting the corrupt object as present.
            return Ok(ExistingState::NeedsRepair);
        }
        match file_content_matches(&f, hash, data.len() as u64) {
            Ok(true) => {}
            // Same-length garbage: the on-disk bytes are not `data` even
            // though the size matches. Rewrite.
            Ok(false) | Err(_) => return Ok(ExistingState::NeedsRepair),
        }
        // fsync the existing file, then confirm the inode we synced is still
        // the one linked at obj_path: a concurrent put_deferred of identical
        // bytes may have renamed another (not yet synced) inode over the
        // path between our open and our sync — reopen and sync the new
        // inode. Bounded retries; persistent churn falls back to a rewrite.
        for _ in 0..8 {
            let fd_ino = fd_inode(&f);
            f.sync_all()?;
            if path_inode(obj_path) == fd_ino {
                // The rename that linked this object (e.g. from an unflushed
                // put_deferred) may itself not be durable yet: fsync the
                // shard directory, objects/ and root before returning.
                sync_dir(obj_path.parent().unwrap_or(&self.root))?;
                sync_dir(&self.root.join("objects"))?;
                sync_dir(&self.root)?;
                return Ok(ExistingState::Verified);
            }
            f = match fs::File::open(obj_path) {
                Ok(f2) => f2,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(ExistingState::NeedsRepair);
                }
                Err(e) => return Err(e.into()),
            };
            if f.metadata()?.len() != data.len() as u64 {
                return Ok(ExistingState::NeedsRepair);
            }
            match file_content_matches(&f, hash, data.len() as u64) {
                Ok(true) => {}
                Ok(false) | Err(_) => return Ok(ExistingState::NeedsRepair),
            }
        }
        Ok(ExistingState::NeedsRepair)
    }

    /// The full durable write used for new objects and repairs: unique temp
    /// file → `write_all` → `sync_all` → `create_dir_all` for the shard →
    /// atomic rename → fsync of the shard directory, `objects/`, `tmp/` and
    /// root. Both the file data and every directory entry involved are
    /// durable when this returns.
    fn write_object_durable(&self, obj_path: &Path, data: &[u8]) -> Result<(), StoreError> {
        let tmp = self
            .root
            .join("tmp")
            .join(format!("{}.{}", std::process::id(), unique_suffix()));
        {
            let mut f = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp)?;
            f.write_all(data)?;
            // A failed fsync fails the put: the temp file is never renamed
            // and a retry writes a fresh one (no fsync is ever retried).
            self.counters.sync_file(&f)?;
        }
        if let Some(parent) = obj_path.parent() {
            if !parent.exists() {
                fs::create_dir_all(parent)?;
            }
        }
        fs::rename(&tmp, obj_path)?;
        // Sync the shard directory and the object-root directories before
        // reporting this object durable. The file itself was synced first.
        sync_dir(obj_path.parent().unwrap_or(&self.root))?;
        sync_dir(&self.root.join("objects"))?;
        sync_dir(&self.root.join("tmp"))?;
        sync_dir(&self.root)?;
        Ok(())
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
    /// references this hash (e.g. a manifest).
    ///
    /// An existing object is not trusted on presence alone (same contract as
    /// `put`): its content is hashed and compared. If it is intact, its
    /// handle is re-queued for the next flush — dedup by inode, so a
    /// same-process duplicate of an object whose original handle is still
    /// pending adds no second handle. Re-queueing keeps the durability
    /// guarantee above true even when the pre-existing bytes were never
    /// fsynced, e.g. an unflushed `put_deferred` from a previous run whose
    /// file survived the crash: without it, `put_deferred` + `flush` would
    /// report an object durable that no fsync ever covered. Corrupt /
    /// wrong-length / unreadable content is replaced by the deferred write
    /// below.
    ///
    /// Takes the shared maintenance guard like `put`, so a concurrent `gc`
    /// cannot delete the object between its rename and the queue push.
    pub fn put_deferred(&self, data: &[u8]) -> Result<Hash, StoreError> {
        let _maintenance = self.maintenance.read().unwrap_or_else(|p| p.into_inner());
        let hash = content_hash(data);
        let obj_path = self.object_path(&hash);
        let open_rw = || {
            fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&obj_path)
        };
        match open_rw() {
            Ok(f) => match file_content_matches(&f, &hash, data.len() as u64) {
                Ok(true) => {
                    // Skip the requeue when a handle for this inode is
                    // already pending: its flush covers the object. Lock
                    // pending then pending_inodes (same order as flush) so
                    // the check+enqueue is atomic and cannot deadlock.
                    let ino = fd_inode(&f);
                    let parent = obj_path
                        .parent()
                        .map(Path::to_path_buf)
                        .unwrap_or_else(|| self.root.join("objects"));
                    let mut pending = self.pending.lock();
                    let mut inodes = self.pending_inodes.lock();
                    let already_pending = match ino {
                        Some(ino) => inodes.contains(&ino),
                        None => false,
                    };
                    if !already_pending {
                        pending.push(PendingFile::new(
                            f,
                            obj_path,
                            parent,
                            Arc::new(data.to_vec()),
                        ));
                        if let Some(ino) = ino {
                            inodes.insert(ino);
                        }
                        drop(inodes);
                        drop(pending);
                        self.counters
                            .puts_deferred_existing_requeued
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    return Ok(hash);
                }
                Ok(false) | Err(_) => {
                    // Same-length garbage / wrong length / unreadable
                    // content: replace via the deferred write below.
                    self.counters
                        .puts_deferred_existing_repaired
                        .fetch_add(1, Ordering::Relaxed);
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => {
                // Unreadable (permissions, wrong type, ...): replace.
                self.counters
                    .puts_deferred_existing_repaired
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        let tmp = self
            .root
            .join("tmp")
            .join(format!("{}.{}", std::process::id(), unique_suffix()));
        // Read+write: the flush's read-back verification reads through
        // this handle, so a write-only File::create fd will not do.
        let mut f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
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
        let ino = fd_inode(&f);
        {
            let mut pending = self.pending.lock();
            let mut inodes = self.pending_inodes.lock();
            pending.push(PendingFile::new(
                f,
                obj_path,
                parent,
                Arc::new(data.to_vec()),
            ));
            if let Some(ino) = ino {
                inodes.insert(ino);
            }
        }
        Ok(hash)
    }

    /// Make all deferred objects durable: `sync_all` every pending file,
    /// then fsync the deduplicated shard directories plus the `objects/`,
    /// `tmp/` and root directories, and clear the pending list. Returns the
    /// number of file handles synced. Even with nothing pending the static
    /// directories are synced (cheap, and keeps "flush then publish
    /// manifest" orderings airtight).
    ///
    /// Every queued handle is synced, without deduplication by path: two
    /// racing `put_deferred` calls of identical bytes can leave two inodes
    /// at the same final path (the rename loser stays open but unlinked),
    /// and only syncing all of them guarantees that the inode currently
    /// linked — whichever rename won — is among the synced ones. A repeated
    /// `sync_all` of an already-stable inode is cheap.
    ///
    /// Files are synced in parallel (scoped threads, up to 32 workers)
    /// when syncs on this disk are slow (average >= 250 us), serially
    /// otherwise: on btrfs a sequential fdatasync/sync_all
    /// per file forces one transaction commit per file (~5ms each), while
    /// concurrent syncs coalesce into shared commits — measured raw
    /// fdatasync vs sync_all also showed no fdatasync advantage
    /// (p50 5.39ms vs 5.16ms), hence `sync_all` here.
    ///
    /// The pending list is taken when a round starts, so deferred puts that
    /// *race with a running flush* (pushed after its list was taken) are NOT
    /// covered by that round — they remain pending for a later round. Any
    /// flush that begins after a `put_deferred` has returned either has its
    /// ticket covered by the round that took that object, or takes it in its
    /// own round; a successful flush does not return until every ticket it
    /// can depend on has been published as durable. One successor round may
    /// overlap the current round's fsyncs (see `FlushState`); a successor
    /// waits to publish success until all earlier rounds succeed.
    /// On error, files that failed to sync are re-queued and the
    /// first error is returned; files that did sync stay durable.
    pub fn flush(&self) -> Result<usize, StoreError> {
        self.flush_mode(false)
    }

    /// [`ContentStore::flush`] that syncs every file and directory on its
    /// own thread whatever the disk's measured latency: for a group commit
    /// that covers several vats' turns, where the files are many and the
    /// concurrent syncs share journal commits even on a fast disk.
    pub fn flush_spread(&self) -> Result<usize, StoreError> {
        self.flush_mode(true)
    }

    fn flush_mode(&self, spread: bool) -> Result<usize, StoreError> {
        self.counters.flush_calls.fetch_add(1, Ordering::Relaxed);
        let _maintenance = self.maintenance.read().unwrap_or_else(|p| p.into_inner());
        let (round_id, cover, pending, retry_dirs) = {
            let (state_lock, cv) = &*self.flush_state;
            let mut st = state_lock.lock().unwrap_or_else(|p| p.into_inner());
            let ticket = {
                st.next_ticket += 1;
                st.next_ticket
            };
            loop {
                // A completed round (or a successful group) already covers
                // this call: everything put before the ticket is durable.
                if st.done >= ticket {
                    drop(st);
                    self.counters
                        .flush_coalesced
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(0);
                }
                if st.fail_through >= ticket {
                    return Err(flush_state_error(&st));
                }
                // A round already took a batch covering this ticket; wait
                // for it (and its predecessors) to publish success/failure.
                let latest_cover = st
                    .rounds
                    .values()
                    .next_back()
                    .map(|r| r.cover)
                    .unwrap_or(st.done);
                if latest_cover >= ticket || st.active >= MAX_INFLIGHT_FLUSH_ROUNDS {
                    st = cv.wait(st).unwrap_or_else(|p| p.into_inner());
                    continue;
                }
                // Become the leader of a new round. The cover snapshot and
                // taking pending happen under the state lock, so no later
                // round can take an object this round is expected to sync.
                st.active += 1;
                st.next_round += 1;
                let round_id = st.next_round;
                let cover = st.next_ticket;
                st.rounds.insert(
                    round_id,
                    FlushRound {
                        cover,
                        synced: false,
                        ok: false,
                    },
                );
                let pending: Vec<PendingFile> = {
                    let mut g = self.pending.lock();
                    let taken = std::mem::take(&mut *g);
                    // The taken handles left the queue; drop their dedup
                    // markers so a later put_deferred (survivor path) can
                    // re-queue them.
                    self.pending_inodes.lock().clear();
                    taken
                };
                break (round_id, cover, pending, std::mem::take(&mut st.retry_dirs));
            }
        };
        let mut dirs: HashSet<PathBuf> = retry_dirs.into_iter().collect();
        dirs.insert(self.root.clone());
        dirs.insert(self.root.join("objects"));
        dirs.insert(self.root.join("tmp"));
        for p in &pending {
            dirs.insert(p.dir.clone());
        }
        let mut retry: Vec<PendingFile> = Vec::new();
        let mut first_err: Option<StoreError> = None;
        let mut synced = 0usize;
        // Sync workers are mostly blocked in the kernel, and the journal
        // (ext4's jbd2, btrfs's log tree) folds concurrent fsyncs into one
        // commit while serial fsyncs each wait for their own. So on a disk
        // where a sync is slow every pending file is synced concurrently
        // (one worker per file up to 32), then every touched directory is
        // synced concurrently: a durable group commit with a dozen turns
        // used to issue ~30 serial fsyncs, and now costs about two journal
        // commits. Where a sync is fast the thread spawns would cost as
        // much as they save, so the syncs run serially (see
        // `PARALLEL_SYNC_MIN`); the measured serial latency picks the mode.
        let counters = &self.counters;
        let nth = self.sync_phases.fetch_add(1, Ordering::Relaxed);
        let workers = if spread {
            MAX_SYNC_WORKERS
        } else {
            sync_workers(&self.sync_avg_ns, nth)
        };
        // Measure serial syncs only (see `sync_workers`).
        let avg = (workers == 1).then_some(&*self.sync_avg_ns);
        let file_workers = if workers == 1 {
            fast_disk_file_workers(pending.len())
        } else {
            workers
        };
        let tmp_dir = self.root.join("tmp");
        let results: Vec<SyncOutcome> = par_buckets(pending, file_workers, |bucket| {
            let mut ok = 0usize;
            let mut failed: Vec<PendingFile> = Vec::new();
            let mut err: Option<(std::io::ErrorKind, String)> = None;
            for mut p in bucket {
                let t0 = Instant::now();
                let r = p.make_durable(&tmp_dir, counters);
                if let (Some(avg), 1) = (avg, file_workers) {
                    note_sync(avg, t0.elapsed());
                }
                match r {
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
        let dirs: Vec<PathBuf> = dirs.into_iter().filter(|d| d.exists()).collect();
        let dir_errs: Vec<DirOutcome> = par_buckets(dirs, workers, |bucket| {
            let mut failed = Vec::new();
            let mut err = None;
            for d in bucket {
                let t0 = Instant::now();
                let r = sync_dir(&d);
                if let Some(avg) = avg {
                    note_sync(avg, t0.elapsed());
                }
                if let Err(e) = r {
                    if err.is_none() {
                        err = Some((e.kind(), e.to_string()));
                    }
                    failed.push(d);
                }
            }
            (failed, err)
        });
        let mut failed_dirs: Vec<PathBuf> = Vec::new();
        for (failed, err) in dir_errs {
            failed_dirs.extend(failed);
            if let (None, Some((kind, msg))) = (&first_err, err) {
                first_err = Some(StoreError::Io(std::io::Error::new(kind, msg)));
            }
        }
        if !retry.is_empty() {
            let inodes: Vec<u64> = retry.iter().filter_map(|p| fd_inode(&p.file)).collect();
            let mut g = self.pending.lock();
            g.extend(retry);
            self.pending_inodes.lock().extend(inodes);
        }
        let outcome = match first_err {
            Some(e) => Err(e),
            None => Ok(synced),
        };
        self.finish_round(round_id, cover, outcome, failed_dirs)
    }

    /// End of a flush round: record how its sync went, publish what that
    /// settles, and wait until this round itself is settled (an earlier one
    /// may still be syncing).
    fn finish_round(
        &self,
        round_id: u64,
        cover: u64,
        outcome: Result<usize, StoreError>,
        failed_dirs: Vec<PathBuf>,
    ) -> Result<usize, StoreError> {
        let (state_lock, cv) = &*self.flush_state;
        let mut st = state_lock.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(r) = st.rounds.get_mut(&round_id) {
            r.synced = true;
            r.ok = outcome.is_ok();
        }
        // Together with the failure below: a round that starts after it and
        // succeeds has synced these too.
        st.retry_dirs.extend(failed_dirs);
        if let Err(e) = &outcome {
            let cutoff = st.next_ticket;
            if cutoff > st.fail_through || st.fail_error.is_none() {
                let (kind, msg) = match e {
                    StoreError::Io(io) => (io.kind(), io.to_string()),
                    other => (std::io::ErrorKind::Other, other.to_string()),
                };
                st.fail_through = st.fail_through.max(cutoff);
                st.fail_error = Some((kind, msg));
            }
        }
        st.publish();
        cv.notify_all();
        loop {
            if st.done >= cover {
                st.rounds.remove(&round_id);
                st.active = st.active.saturating_sub(1);
                cv.notify_all();
                return outcome;
            }
            if st.fail_through >= cover {
                st.rounds.remove(&round_id);
                st.active = st.active.saturating_sub(1);
                cv.notify_all();
                return match outcome {
                    Err(e) => Err(e),
                    Ok(_) => Err(flush_state_error(&st)),
                };
            }
            st = cv.wait(st).unwrap_or_else(|p| p.into_inner());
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
    /// GC is serialized with `put`, `put_deferred`, and `flush` by the
    /// maintenance lock — and unlike those writers, which share it, `gc`
    /// holds the EXCLUSIVE (`write`) guard for its whole run: the pending
    /// snapshot, the delete walk and the directory fsyncs. While that
    /// guard is held no writer can start or finish, so the walk never sees
    /// a half-written temp file or an object whose `put` has not returned
    /// yet. It also snapshots deferred pending final paths (stable under
    /// the exclusive guard: nothing can queue or drain pending meanwhile)
    /// and leaves recent temp files intact for crash/restart safety.
    ///
    /// Guarantees, single process: an object whose `put`/`put_deferred` has
    /// not returned is never deleted; `gc(reachable)` deletes exactly the
    /// on-disk objects that are neither pending nor in `reachable`. If a
    /// caller omits a hash it already obtained from an earlier `put`,
    /// deleting it is the documented contract, not a race. What still
    /// assumes a single process: separately `open`ed handles and other
    /// processes share no lock (multi-process locking is out of scope);
    /// the stale-temp age rule below is the only crash/restart guard.
    pub fn gc(&self, reachable: &HashSet<Hash>) -> Result<(usize, u64), StoreError> {
        let _maintenance = self.maintenance.write().unwrap_or_else(|p| p.into_inner());
        let pending_paths: HashSet<PathBuf> = {
            let g = self.pending.lock();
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
            let mut g = self.pending.lock();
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

    /// On-disk totals plus a snapshot of the write-path counters. The
    /// counters are shared by all clones of this handle and count this
    /// process's calls since `open`.
    pub fn stats(&self) -> Result<StoreStats, StoreError> {
        let mut objects = 0u64;
        let mut bytes = 0u64;
        for (_, entry) in walk_objects(&self.root.join("objects"))? {
            if let Ok(md) = fs::metadata(&entry) {
                objects += 1;
                bytes += md.len();
            }
        }
        let c = &self.counters;
        Ok(StoreStats {
            objects,
            bytes,
            puts_new: c.puts_new.load(Ordering::Relaxed),
            puts_existing_repaired: c.puts_existing_repaired.load(Ordering::Relaxed),
            puts_existing_verified: c.puts_existing_verified.load(Ordering::Relaxed),
            puts_deferred_existing_repaired: c
                .puts_deferred_existing_repaired
                .load(Ordering::Relaxed),
            puts_deferred_existing_requeued: c
                .puts_deferred_existing_requeued
                .load(Ordering::Relaxed),
            flush_calls: c.flush_calls.load(Ordering::Relaxed),
            flush_coalesced: c.flush_coalesced.load(Ordering::Relaxed),
            flush_fsync_failures: c.flush_fsync_failures.load(Ordering::Relaxed),
            flush_fsync_rewrites: c.flush_fsync_rewrites.load(Ordering::Relaxed),
        })
    }

    /// Test knob: make the next `n` object fsyncs fail with EIO.
    #[doc(hidden)]
    pub fn inject_sync_faults(&self, n: u64) {
        self.counters.fault_syncs.store(n, Ordering::Release);
    }

    /// All hashes currently stored (used by `sieve store gc`).
    pub fn list(&self) -> Result<Vec<Hash>, StoreError> {
        Ok(walk_objects(&self.root.join("objects"))?
            .into_iter()
            .map(|(full, _)| full)
            .filter(|s| is_valid_hash(s))
            .collect())
    }

    /// Directory this store was opened at.
    pub fn root_dir(&self) -> &Path {
        &self.root
    }

    /// On-disk path of object `hash` (validated; the file may not exist).
    pub fn object_file(&self, hash: &str) -> Result<PathBuf, StoreError> {
        if !is_valid_hash(hash) {
            return Err(StoreError::MalformedHash(hash.to_string()));
        }
        Ok(self.object_path(hash))
    }

    fn object_path(&self, hash: &str) -> PathBuf {
        // 2-char fan-out keeps directories small, git-style.
        self.root.join("objects").join(&hash[..2]).join(&hash[2..])
    }
}

/// Stream-hash an open object file and compare against the expected `hash`
/// and length. Constant memory (64 KiB buffer): objects can be large. The
/// file must be freshly opened (read position at 0).
#[cfg(not(feature = "blake3"))]
fn file_content_matches(f: &fs::File, hash: &str, len: u64) -> std::io::Result<bool> {
    if f.metadata()?.len() != len {
        return Ok(false);
    }
    let mut file = f;
    let mut buf = vec![0u8; 64 * 1024];
    let mut hasher = Sha256::new();
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()) == hash)
}

#[cfg(feature = "blake3")]
fn file_content_matches(f: &fs::File, hash: &str, len: u64) -> std::io::Result<bool> {
    if f.metadata()?.len() != len {
        return Ok(false);
    }
    let mut file = f;
    let mut buf = vec![0u8; 64 * 1024];
    let mut hasher = blake3::Hasher::new();
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().to_hex().as_str() == hash)
}

fn sync_dir(dir: &Path) -> std::io::Result<()> {
    fs::File::open(dir)?.sync_all()
}

/// Inode of an open file handle, used to detect a concurrent same-content
/// rename swapping the inode between open and sync. `None` on non-unix
/// (where the stability re-check is skipped and one sync is trusted).
fn fd_inode(f: &fs::File) -> Option<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        f.metadata().ok().map(|m| m.ino())
    }
    #[cfg(not(unix))]
    {
        let _ = f;
        None
    }
}

/// Inode currently linked at `path`.
fn path_inode(path: &Path) -> Option<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        fs::metadata(path).ok().map(|m| m.ino())
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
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
    use std::sync::atomic::AtomicBool;
    use std::sync::Mutex;

    #[test]
    fn sync_mode_follows_serial_latency() {
        let avg = AtomicU64::new(0);
        assert_eq!(sync_workers(&avg, 1), 1, "unmeasured disk starts serial");
        note_sync(&avg, Duration::from_micros(60));
        assert_eq!(sync_workers(&avg, 1), 1, "fast disk stays serial");
        for _ in 0..40 {
            note_sync(&avg, Duration::from_millis(2));
        }
        assert_eq!(
            sync_workers(&avg, 1),
            MAX_SYNC_WORKERS,
            "slow disk goes concurrent"
        );
        assert_eq!(
            sync_workers(&avg, SERIAL_PROBE_EVERY),
            1,
            "with serial probes"
        );
        assert_eq!(fast_disk_file_workers(4), 1);
        assert_eq!(fast_disk_file_workers(16), 4);
        assert_eq!(fast_disk_file_workers(1000), MAX_SYNC_WORKERS);
    }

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
    fn put_repairs_same_length_corruption() {
        let dir = std::env::temp_dir().join(format!(
            "sp-put-hashfix-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        let store = ContentStore::open(&dir).unwrap();
        let data = b"original snapshot payload".to_vec();
        let h = store.put(&data).unwrap();
        let path = store.object_path(&h);
        // Same-length garbage: presence + length checks alone would pass.
        let garbage = b"original snapshXX payload".to_vec();
        assert_eq!(garbage.len(), data.len());
        fs::write(&path, &garbage).unwrap();
        // Verify-on-read flags the corruption.
        assert!(store.get(&h).is_err());
        // put() must not trust length alone: it detects the hash mismatch
        // and repairs through the durable path.
        assert_eq!(store.put(&data).unwrap(), h);
        assert_eq!(fs::read(&path).unwrap(), data);
        assert_eq!(store.get(&h).unwrap().unwrap(), data);
        assert_eq!(store.stats().unwrap().puts_existing_repaired, 1);
    }

    #[test]
    fn put_deferred_repairs_corrupt_existing() {
        let dir = std::env::temp_dir().join(format!(
            "sp-deferred-hashfix-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        let store = ContentStore::open(&dir).unwrap();
        let data = b"deferred repair target".to_vec();
        let h = content_hash(&data);
        let path = store.object_path(&h);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        // Zero-length survivor (e.g. torn external state).
        fs::write(&path, b"").unwrap();
        assert_eq!(store.put_deferred(&data).unwrap(), h);
        assert_eq!(store.get(&h).unwrap().unwrap(), data);
        // Same-length garbage survivor: presence alone must not pass.
        let garbage = b"deferred repair tXXXXX".to_vec();
        assert_eq!(garbage.len(), data.len());
        fs::write(&path, &garbage).unwrap();
        assert_eq!(store.put_deferred(&data).unwrap(), h);
        assert_eq!(store.get(&h).unwrap().unwrap(), data);
        assert_eq!(store.stats().unwrap().puts_deferred_existing_repaired, 2);
    }

    #[test]
    fn put_deferred_requeues_existing_survivor() {
        let dir = std::env::temp_dir().join(format!(
            "sp-deferred-survivor-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        let store = ContentStore::open(&dir).unwrap();
        let data = b"survived an unflushed previous run".to_vec();
        let h = content_hash(&data);
        let path = store.object_path(&h);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        // Simulate a survivor from a crashed previous process: bytes linked
        // at the object path but never fsynced (the pending list died with
        // that process). put_deferred must re-queue the survivor so the
        // caller's flush actually makes it durable (1 = one handle synced).
        fs::write(&path, &data).unwrap();
        assert_eq!(store.put_deferred(&data).unwrap(), h);
        assert_eq!(store.flush().unwrap(), 1);
        // After the flush the queue is empty again; a new duplicate call
        // re-queues the object for its own flush (syncing a durable inode
        // twice is cheap, missing the survivor once is not).
        assert_eq!(store.put_deferred(&data).unwrap(), h);
        assert_eq!(store.flush().unwrap(), 1);
        // Same-process idempotence: duplicates while a handle for the inode
        // is still pending add no second handle.
        store.put_deferred(&data).unwrap();
        store.put_deferred(&data).unwrap();
        assert_eq!(store.pending.lock().len(), 1);
        assert_eq!(store.flush().unwrap(), 1);
        assert_eq!(store.get(&h).unwrap().unwrap(), data);
    }

    #[test]
    fn flush_serialized_under_concurrent_puts() {
        let dir = std::env::temp_dir().join(format!(
            "sp-flush-storm-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        let store = Arc::new(ContentStore::open(&dir).unwrap());
        type WrittenLog = Vec<(Hash, Vec<u8>)>;
        let all: Arc<Mutex<WrittenLog>> = Arc::new(Mutex::new(Vec::new()));
        let mut handles = Vec::new();
        for t in 0..8 {
            let st = Arc::clone(&store);
            let all = Arc::clone(&all);
            handles.push(std::thread::spawn(move || {
                for i in 0..25 {
                    let data = format!("storm-t{t}-i{i}-{}", unique_suffix()).into_bytes();
                    let h = st.put_deferred(&data).unwrap();
                    // The flush that begins after this put_deferred returned
                    // must cover the object — serialized flushes guarantee
                    // the sync completed before this returns.
                    st.flush().unwrap();
                    assert_eq!(st.get(&h).unwrap().unwrap(), data);
                    all.lock().unwrap().push((h, data));
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // Nothing left pending, nothing lost: every object written by every
        // thread is present and correct.
        assert_eq!(store.flush().unwrap(), 0);
        assert_eq!(store.pending.lock().len(), 0);
        for (h, data) in all.lock().unwrap().iter() {
            assert_eq!(store.get(h).unwrap().unwrap(), *data);
        }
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

    #[test]
    fn put_repairs_truncated_and_zero_length_objects() {
        let dir = std::env::temp_dir().join(format!(
            "sp-cas-repair-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        let store = ContentStore::open(&dir).unwrap();
        let data = b"the quick brown fox jumps over the lazy dog";
        let h = store.put(data).unwrap();
        let obj = dir.join("objects").join(&h[..2]).join(&h[2..]);

        // Truncated on disk (simulated crash mid-write): put must rewrite,
        // not silently report the corrupt object as present.
        std::fs::write(&obj, b"short").unwrap();
        let before = store.stats().unwrap();
        assert_eq!(store.put(data).unwrap(), h);
        let after = store.stats().unwrap();
        assert_eq!(
            after.puts_existing_repaired,
            before.puts_existing_repaired + 1
        );
        assert_eq!(after.puts_existing_verified, before.puts_existing_verified);
        assert_eq!(store.get(&h).unwrap().unwrap(), data);

        // Zero-length on disk: same repair path.
        std::fs::write(&obj, b"").unwrap();
        let before = store.stats().unwrap();
        assert_eq!(store.put(data).unwrap(), h);
        let after = store.stats().unwrap();
        assert_eq!(
            after.puts_existing_repaired,
            before.puts_existing_repaired + 1
        );
        assert_eq!(store.get(&h).unwrap().unwrap(), data);

        // Intact object: verified (fsync) path, not repaired, not re-written.
        let before = store.stats().unwrap();
        assert_eq!(store.put(data).unwrap(), h);
        let after = store.stats().unwrap();
        assert_eq!(
            after.puts_existing_verified,
            before.puts_existing_verified + 1
        );
        assert_eq!(after.puts_existing_repaired, before.puts_existing_repaired);
        assert_eq!(after.puts_new, before.puts_new);
        assert_eq!(store.get(&h).unwrap().unwrap(), data);
    }

    #[test]
    fn put_on_unflushed_deferred_takes_verified_sync_path() {
        let dir = std::env::temp_dir().join(format!(
            "sp-deferred-put-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        let store = ContentStore::open(&dir).unwrap();
        let data = format!("deferred-then-put-{}", unique_suffix());
        let h = store.put_deferred(data.as_bytes()).unwrap();
        // Renamed into place (visible) but NOT durable: no fsync happened.
        assert!(store.has(&h));
        let before = store.stats().unwrap();
        assert_eq!(store.put(data.as_bytes()).unwrap(), h);
        let after = store.stats().unwrap();
        // The old bug: put() saw the file, returned Ok, and the object
        // stayed non-durable. Now it must take the verified path — open +
        // sync_all on the existing file + directory fsyncs — which the
        // counters make observable without needing a real crash.
        assert_eq!(
            after.puts_existing_verified,
            before.puts_existing_verified + 1
        );
        assert_eq!(after.puts_existing_repaired, before.puts_existing_repaired);
        assert_eq!(after.puts_new, before.puts_new);
        // The deferred handle is still pending; flush stays Ok and syncing
        // the already-stable inode again is harmless.
        assert_eq!(store.flush().unwrap(), 1);
        assert_eq!(store.get(&h).unwrap().unwrap(), data.as_bytes());
    }

    #[test]
    fn gc_with_concurrent_writer_never_loses_a_returned_put() {
        let dir = std::env::temp_dir().join(format!(
            "sp-gc-writer-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        let store = Arc::new(ContentStore::open(&dir).unwrap());
        // Hashes pre-declared reachable (2 of every 3 objects) and hashes
        // that are never declared. Undeclared objects are sacrificial: any
        // concurrent gc may collect them, and the final quiescent gc WILL.
        let recorded: Arc<Mutex<HashSet<Hash>>> = Arc::new(Mutex::new(HashSet::new()));
        let sacrificial: Arc<Mutex<HashSet<Hash>>> = Arc::new(Mutex::new(HashSet::new()));
        let stop = Arc::new(AtomicBool::new(false));

        let gc_store = store.clone();
        let gc_recorded = recorded.clone();
        let gc_stop = stop.clone();
        let gcer = std::thread::spawn(move || {
            while !gc_stop.load(Ordering::SeqCst) {
                let snap: HashSet<Hash> = gc_recorded.lock().unwrap().clone();
                // Must never error. With the exclusive guard it also can
                // never delete an object whose put has not returned.
                gc_store.gc(&snap).unwrap();
            }
        });

        let writer_store = store.clone();
        let writer_recorded = recorded.clone();
        let writer_sacrificial = sacrificial.clone();
        let writer = std::thread::spawn(move || {
            for i in 0..150u64 {
                let data = format!("gc-race-{i}-{}", unique_suffix());
                let h = content_hash(data.as_bytes());
                if i % 3 != 2 {
                    writer_recorded.lock().unwrap().insert(h.clone());
                } else {
                    writer_sacrificial.lock().unwrap().insert(h.clone());
                }
                // Hold the shared guard across put + immediate verify: the
                // exclusive GC walk can then never land between put
                // returning and the assertion, so the check is deterministic.
                let _shared = writer_store.maintenance.read().unwrap();
                let got = writer_store.put_locked(data.as_bytes()).unwrap();
                assert_eq!(got, h);
                let read_back = writer_store.get(&h).unwrap();
                assert_eq!(
                    read_back.as_deref(),
                    Some(data.as_bytes()),
                    "object lost immediately after put returned (iter {i})"
                );
                drop(_shared);
            }
        });
        writer.join().unwrap();
        stop.store(true, Ordering::SeqCst);
        gcer.join().unwrap();

        // Quiescent end state. A declared object MAY legitimately be
        // missing here: a gc() whose reachable snapshot was taken before
        // the declaration may have collected it after the writer's
        // in-guard verification — that is the documented stale-snapshot
        // contract for gc(reachable), not a race (the exclusive guard
        // already ruled out deleting objects whose put was still in
        // flight, and the in-guard assert above covered exactly that).
        // What must hold deterministically:
        // 1. the final exclusive gc keeps every object still present;
        // 2. it collects every never-declared (sacrificial) object.
        let all: HashSet<Hash> = recorded.lock().unwrap().clone();
        assert_eq!(all.len() + sacrificial.lock().unwrap().len(), 150);
        let present_before: Vec<Hash> = all.iter().filter(|h| store.has(h)).cloned().collect();
        store.gc(&all).unwrap();
        for h in &present_before {
            assert!(store.has(h), "reachable object {h} missing after final gc");
        }
        for h in sacrificial.lock().unwrap().iter() {
            assert!(
                !store.has(h),
                "unreachable object {h} survived the final gc"
            );
        }
    }

    /// Review I1 regression: a failed fsync of a deferred object is never
    /// retried on the same handle. The old flush re-queued the handle and
    /// the next flush's fsync could succeed over pages the kernel had
    /// already dropped. Now the object is rewritten from memory into a
    /// fresh file (synced, renamed over it) and the flush succeeds only
    /// once that new file is durable.
    #[test]
    fn failed_fsync_rewrites_the_object_instead_of_retrying() {
        let dir = std::env::temp_dir().join(format!(
            "sp-fsync-rewrite-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        let store = ContentStore::open(&dir).unwrap();
        let data = b"snapshot bytes that must survive".to_vec();
        let h = store.put_deferred(&data).unwrap();
        let path = store.object_path(&h);
        let before = fd_inode(&fs::File::open(&path).unwrap());
        store.inject_sync_faults(1);
        assert_eq!(store.flush().unwrap(), 1);
        let st = store.stats().unwrap();
        assert_eq!(st.flush_fsync_failures, 1);
        assert_eq!(st.flush_fsync_rewrites, 1);
        let after = fd_inode(&fs::File::open(&path).unwrap());
        assert_ne!(before, after, "the object must be a freshly written file");
        assert_eq!(store.get(&h).unwrap().unwrap(), data);
        let _ = fs::remove_dir_all(&dir);
    }

    /// When the rewrite fails as well, the flush fails and the object
    /// stays queued for a REWRITE (never an fsync of the failed handle);
    /// the next flush makes it durable.
    #[test]
    fn failed_rewrite_fails_the_flush_and_retries_by_rewriting() {
        let dir = std::env::temp_dir().join(format!(
            "sp-fsync-rewrite2-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        let store = ContentStore::open(&dir).unwrap();
        let data = b"more bytes that must survive".to_vec();
        let h = store.put_deferred(&data).unwrap();
        store.inject_sync_faults(2); // the fsync and the rewrite's fsync
        assert!(store.flush().is_err());
        assert_eq!(store.flush().unwrap(), 1);
        let st = store.stats().unwrap();
        assert_eq!(
            st.flush_fsync_failures, 1,
            "the failed handle is not synced again"
        );
        assert_eq!(st.flush_fsync_rewrites, 1);
        assert_eq!(store.get(&h).unwrap().unwrap(), data);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Group commit across vats: a flush answered by another caller's
    /// round is only skipped when that round started after the caller's
    /// ticket; every acked put is on disk (nothing left pending).
    #[test]
    fn ticketed_flushes_never_ack_uncovered_puts() {
        let dir = std::env::temp_dir().join(format!("sp-cas-ticket-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let store = Arc::new(ContentStore::open(&dir).unwrap());
        store.put_deferred(b"first object").unwrap();
        assert_eq!(store.flush().unwrap(), 1);
        // a later put must get its own sync: the earlier completed round
        // does not cover it
        store.put_deferred(b"second object").unwrap();
        assert_eq!(store.flush().unwrap(), 1, "uncovered waiter was acked");
        // 8 "vats" committing concurrently: every flush returns only after
        // its own put is synced, and some are answered by a shared round
        std::thread::scope(|sc| {
            for v in 0..8u8 {
                let st = Arc::clone(&store);
                sc.spawn(move || {
                    for t in 0..20u8 {
                        st.put_deferred(&[v, t, 0xAB]).unwrap();
                        st.flush().unwrap();
                        assert!(st.pending.lock().iter().count() <= 8, "pending bounded");
                    }
                });
            }
        });
        assert!(store.pending.lock().is_empty(), "every put synced");
        let s = store.stats().unwrap();
        assert_eq!(s.flush_calls, 2 + 160);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Round 1 still syncs, round 2 fails, round 3 finishes: when round 1 is
    /// done, round 3 is published at once. (It used to stay unpublished, and
    /// its caller waited until somebody else flushed.)
    #[test]
    fn a_finished_round_behind_a_failed_one_is_published() {
        let dir = std::env::temp_dir().join(format!(
            "sp-flush-overlap-{}-{}",
            std::process::id(),
            unique_suffix()
        ));
        let store = ContentStore::open(&dir).unwrap();
        // Round 1, as `flush_mode` leaves it while its fsyncs run.
        {
            let mut st = store.flush_state.0.lock().unwrap();
            st.next_ticket = 1;
            st.next_round = 1;
            st.active = 1;
            st.rounds.insert(
                1,
                FlushRound {
                    cover: 1,
                    synced: false,
                    ok: false,
                },
            );
        }
        store.put_deferred(b"taken by round 2").unwrap();
        store.inject_sync_faults(2); // the fsync and the rewrite's fsync
        assert!(store.flush().is_err());
        let (tx, rx) = std::sync::mpsc::channel();
        let third = store.clone();
        std::thread::spawn(move || tx.send(third.flush()));
        let t0 = Instant::now();
        while !store
            .flush_state
            .0
            .lock()
            .unwrap()
            .rounds
            .values()
            .any(|r| r.synced)
        {
            assert!(t0.elapsed() < Duration::from_secs(20), "round 3 never ran");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(rx.try_recv().is_err(), "acked before round 1 was done");
        let _ = store.finish_round(1, 1, Ok(0), Vec::new());
        let r = rx
            .recv_timeout(Duration::from_secs(20))
            .expect("round 3 is done, but its caller still waits");
        assert_eq!(r.unwrap(), 1, "round 3 synced what round 2 could not");
        let st = store.flush_state.0.lock().unwrap();
        assert_eq!((st.active, st.rounds.len()), (0, 0));
        drop(st);
        let _ = fs::remove_dir_all(&dir);
    }
}
