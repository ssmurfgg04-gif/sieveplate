//! Hash-chained, append-only event log.
//!
//! The organic data topology requirement: "searching for a file" becomes a
//! temporal query over the event log. Every meaningful system event (cell
//! created, actor woke, turn committed, sense fired) is appended here.
//!
//! Integrity: each record commits to the hash of the previous record
//! (content-addressed via the CAS hash function). `verify()` walks the
//! chain and proves it intact. The chain has no key, so it detects
//! accidental damage and edits by anyone who does not rewrite the rest of
//! the chain; someone who can write the files can rewrite a record AND
//! every later hash, and `verify()` will pass. It is not evidence against
//! an attacker with write access (review N1).
//!
//! Concurrency: a dedicated writer thread owns the file(s), the sequence
//! counter and the chain head. `append()` is fire-and-forget: the SENDER
//! serializes the record's `kind`/`attrs` fragment (parallel across
//! senders), enqueues it on a bounded `sync_channel` (8192) and returns a
//! *provisional* record (see [`EventLog::append`]). The writer drains every
//! queued message (up to 4096, stopping at the first barrier) into ONE
//! `write_all`, building each line in a single pass: splice seq/ts/prev
//! around the fragment, one SHA-256, no re-serialization. The on-disk
//! format and hash definition are byte-identical to the historical
//! `serde_json(EventRecord)` encoding (pinned by golden tests). Real
//! `seq`/`hash`/`prev` become visible after a barrier — `flush()`,
//! `records()`, `verify()` or `len()`. When the queue is full `append()`
//! blocks until the writer drains room (plain backpressure; no forced
//! flush/fdatasync). If a batch write fails, its records are lost
//! (audit-only — the CAS/manifest path is the durability record) and the
//! writer logs one
//! line per failed batch. There is no global mutex on the append path.
//! Durability matches the original design (written to the OS, not fsynced
//! per append); call [`EventLog::flush`] for an fdatasync, and the writer
//! syncs a segment when sealing it at rotation. Directory durability: the
//! segment directory is fsynced (see `fsync_dir`) whenever a segment is
//! created (first open), rotated (new segment + its inode synced) or
//! removed by compaction — before any append into the affected segment can
//! be acknowledged, because an fdatasync of the file alone cannot persist
//! its directory entry.
//!
//! Single opener: `open()` takes an exclusive non-blocking `flock` on the
//! log path and holds the fd for the log's lifetime; a second opener gets
//! [`StoreError::AlreadyOpen`]. Dropping the log releases the lock.
//!
//! Segmentation: at [`SEGMENT_ROTATE_BYTES`] the log rotates to a new
//! segment file (`{path}.seg-N`; segment 0 is `{path}` itself, so small
//! logs keep the exact historical layout). The chain continues across
//! segments: the first record of a new segment is a `log.rotate` record
//! whose `prev` is the last hash of the previous segment. `open()` replays
//! segments in order; the LAST segment gets torn-tail truncation. Damage in
//! a SEALED segment is power-loss-repairable, not fatal: a lying device
//! (real power loss) can drop fdatasynced blocks while the segment's
//! directory entry survives, so `open()` rolls the log back to its last
//! consistent prefix — the damaged segment is truncated at its last valid
//! record and every later segment is discarded (they chain from a lost
//! head). This is standard write-ahead-log recovery: acknowledged records
//! may be lost, never silently corrupted. Deliberate tampering that leaves
//! complete well-formed records (hash or chain mismatch) remains fatal.
//!
//! Segments are always plain JSON lines. (An unwired sealed-segment
//! compression mode was removed, review I6: it was never enabled, yet its
//! recovery branches lived in the most critical code. A segment that
//! starts with [`crate::compress::SEGMENT_MAGIC`] is refused with an error
//! on open and read, never "repaired" as damage.)
//!
//! Compaction: [`EventLog::compact`] deletes whole segments whose records
//! are all before `keep_from_seq` (segment-granular — the active segment is
//! never deleted). Events before the boundary are gone by design, and
//! `verify()` then necessarily starts its chain check at the first retained
//! record, accepting its `prev` as the anchor (that predecessor is gone).

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::cas::content_hash;
use crate::compress::is_compressed_segment;
use crate::datalog::{Fact, Term};
use crate::error::StoreError;

#[cfg(test)]
const GENESIS: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// Rotate to a new segment once the active one reaches this size (16 MiB).
pub const SEGMENT_ROTATE_BYTES: u64 = 16 * 1024 * 1024;

/// Bounded writer-queue depth for fire-and-forget appends.
const APPEND_QUEUE_CAPACITY: usize = 8192;

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

/// One event in the system history.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventRecord {
    pub seq: u64,
    pub ts_ms: u128,
    pub kind: String,
    /// Ordered key/value attributes (kept ordered for deterministic hashing).
    pub attrs: Vec<(String, String)>,
    /// Hash of the previous record (chain).
    pub prev: String,
    /// Hash of this record: sha256(canonical_json(self minus hash)).
    pub hash: String,
}

impl EventRecord {
    fn compute_hash(&self) -> String {
        let mut probe = self.clone();
        probe.hash = String::new();
        content_hash(serde_json::to_string(&probe).unwrap_or_default().as_bytes())
    }
}

mod format;
mod segments;
mod sync;
pub use format::*;
use segments::*;
pub use sync::*;

// ---------------------------------------------------------------------
// Writer-thread plumbing

enum Msg {
    /// Fire-and-forget append. `frag` is the pre-serialized
    /// `"kind":<json>,"attrs":<json>` middle of the record line, built by
    /// the SENDER (in parallel, off the writer thread) with serde_json, so
    /// the writer only splices seq/ts/prev around it and hashes once.
    Append {
        /// Index of the target shard in the writer's shard table.
        shard: usize,
        /// Host-wide sequence, assigned by the SENDER from the log's shared
        /// counter (see [`EventLog::append`]): causal across shards.
        seq: u64,
        frag: Vec<u8>,
        /// Seal the active segment first, emitting `log.rotate` with this
        /// seq (decided and reserved by the sender, so a single-threaded
        /// appender sees contiguous seqs across rotations).
        rotate: Option<u64>,
    },
    Barrier(mpsc::Sender<u64>),
    Compact {
        keep_from_seq: u64,
        reply: mpsc::Sender<Result<u64, StoreError>>,
    },
    /// Register a newly created shard; replies with its index.
    AddShard(Box<Writer>, mpsc::Sender<usize>),
}

// ---------------------------------------------------------------------
// Directory durability
//
// The segment files all live in one directory. Creating a segment
// (rotation) or unlinking one (compaction) changes that directory's
// entries, and an fdatasync of the file itself does NOT persist them:
// after a power loss the rename/unlink/creation can be lost even though
// the file contents were synced. Every such mutation therefore goes
// through `fsync_dir` before anything that depends on it is acknowledged.

/// Every successful `fsync_dir` appends the directory path here. This is
/// an observability/test hook, not a correctness mechanism: dir syncs only
/// happen on segment creation, rotation and compaction, so the mutex push
/// is negligible. Tests assert per-path counts — each test owns its own
/// temp directory, so parallel tests never inflate each other's counts.
static DIR_SYNCS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// Directory holding the segment files of the log at `base`: its parent,
/// or "." when `base` is a bare relative file name.
fn segment_parent_dir(base: &Path) -> PathBuf {
    base.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

/// fsync a directory so its entries (file creation, rename, unlink)
/// survive a power loss.
fn fsync_dir(dir: &Path) -> io::Result<()> {
    let f = fs::File::open(dir)?;
    f.sync_all()?;
    DIR_SYNCS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(dir.to_path_buf());
    Ok(())
}

/// Number of times `fsync_dir` has synced `dir` in this process (tests).
#[cfg(test)]
fn dir_sync_count(dir: &Path) -> usize {
    DIR_SYNCS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .filter(|p| p.as_path() == dir)
        .count()
}

/// Create `dir` (recursively) and, when it did not exist before, make the
/// new directory entries durable: each created level is fsynced through
/// its parent, shallowest first, so the log's directory itself cannot be
/// forgotten by a power loss. No-op when `dir` already exists.
fn create_dir_durable(dir: &Path) -> Result<(), StoreError> {
    if dir.as_os_str().is_empty() || dir.is_dir() {
        return Ok(());
    }
    let mut created: Vec<PathBuf> = Vec::new();
    let mut cur = Some(dir.to_path_buf());
    while let Some(p) = cur {
        if p.is_dir() {
            break;
        }
        created.push(p.clone());
        cur = p.parent().map(Path::to_path_buf);
    }
    fs::create_dir_all(dir)?;
    for d in created.into_iter().rev() {
        fsync_dir(match d.parent().filter(|p| !p.as_os_str().is_empty()) {
            Some(p) => p,
            None => Path::new("."),
        })?;
    }
    Ok(())
}

/// Writer-thread state: owns the active file, seq, head and segment size.
struct Writer {
    base: PathBuf,
    file: fs::File,
    /// Shared with the fsync coordinator: the active segment's fd and the
    /// "written since last sync" flag.
    sync: Arc<ShardSync>,
    seg_idx: u64,
    seg_bytes: u64,
    threshold: u64,
    /// Highest seq written to this shard.
    seq: u64,
    head: [u8; 32],
}

impl Writer {
    /// Write `buf` (everything pushed since the last write) to the active
    /// segment and publish the new written mark. Serialized with
    /// [`ShardSync::poison`]; refuses to write to a failed shard.
    fn write_out(&mut self, buf: &[u8]) -> io::Result<()> {
        let _io = self.sync.io.lock();
        if self.sync.is_failed() {
            return Err(io::Error::other("event log shard already failed"));
        }
        if crate::failpoint::take_one(&self.sync.fault_writes) {
            // Injected fault: model a disk that fills up mid-write (a
            // torn record on disk, then ENOSPC).
            let half = buf.len() / 2;
            self.file.write_all(&buf[..half])?;
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                "injected write fault (disk full)",
            ));
        }
        self.file.write_all(buf)?;
        self.sync.state.lock().written = (self.seg_idx, self.seg_bytes);
        Ok(())
    }

    /// fdatasync the active segment on the writer thread (rotation and
    /// compaction), honouring injected fsync faults.
    fn sync_data_checked(&self) -> io::Result<()> {
        if self.sync.take_sync_fault() {
            return Err(io::Error::other("injected fsync fault"));
        }
        self.file.sync_data()
    }

    /// Append one record line for `frag` (host-wide `seq`) to `buf` and
    /// advance head/segment size (single serialization, single hash).
    fn push_frag(&mut self, seq: u64, frag: &[u8], buf: &mut Vec<u8>) {
        let before = buf.len();
        let hash = build_record(seq, now_ms(), frag, &self.head, buf);
        self.seg_bytes += (buf.len() - before) as u64;
        self.seq = self.seq.max(seq);
        self.head = hash;
    }

    /// Flush `buf`, fdatasync + seal the active segment, open the next one
    /// and emit the `log.rotate` record as its first record (prev = last
    /// hash of the sealed segment, by construction of the chain).
    ///
    /// Rotation durability, completed BEFORE this returns (and therefore
    /// before the batch's write_all and any reply/ack of records written
    /// into the new segment): the sealed segment is fdatasynced, the new
    /// segment file is sync_all'ed (its inode exists) and the containing
    /// directory is fsynced (its entry exists). A later `flush()` only
    /// fdatasyncs the active file, which cannot recreate a lost creation
    /// — so the creation must already be on disk by then. The sealed
    /// segment's compression rename (if any) happens before the new
    /// segment is created.
    fn rotate(&mut self, buf: &mut Vec<u8>, seq: u64) -> Result<(), CapturedErr> {
        if !buf.is_empty() {
            self.write_out(buf).map_err(|e| capture(&e))?;
            buf.clear();
        }
        self.sync_data_checked().map_err(|e| capture(&e))?;
        // The sealed segment is durable up to its last byte.
        self.sync.mark_synced((self.seg_idx, self.seg_bytes));
        self.seg_idx += 1;
        let path = segment_path(&self.base, self.seg_idx);
        self.file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|e| capture(&e))?;
        self.file.sync_all().map_err(|e| capture(&e))?;
        fsync_dir(&segment_parent_dir(&self.base)).map_err(|e| capture(&e))?;
        let dup = self.file.try_clone().map_err(|e| capture(&e))?;
        {
            let _io = self.sync.io.lock();
            let mut st = self.sync.state.lock();
            st.file = Arc::new(dup);
            st.written = (self.seg_idx, 0);
            st.synced = (self.seg_idx, 0);
        }
        self.seg_bytes = 0;
        let prev_seg = self.seg_idx - 1;
        let attrs: Vec<(String, String)> = vec![
            ("segment".into(), self.seg_idx.to_string()),
            ("prev_segment".into(), prev_seg.to_string()),
        ];
        self.push_frag(seq, &record_fragment("log.rotate", &attrs), buf);
        Ok(())
    }

    fn compact(&mut self, keep_from_seq: u64) -> Result<u64, StoreError> {
        // Seal-side anchor durability first: the retained tail's first
        // `prev` points into a segment we are about to delete.
        if let Some(e) = self.sync.failure_error() {
            return Err(e);
        }
        if let Err(e) = self.sync_data_checked() {
            self.sync
                .poison(e.kind(), format!("fdatasync during compaction: {e}"));
            return Err(StoreError::Io(e));
        }
        let w = self.sync.state.lock().written;
        self.sync.mark_synced(w);
        let mut deleted = 0u64;
        for (idx, path) in discover_segments(&self.base) {
            if idx == self.seg_idx {
                continue; // never delete the active segment
            }
            let deletable = match segment_max_seq(&path)? {
                Some(max) => max < keep_from_seq,
                None => true, // empty sealed segment carries no records
            };
            if deletable {
                fs::remove_file(&path)?;
                deleted += 1;
            }
        }
        if deleted > 0 {
            // The unlinks above changed this directory's entries; fsync it
            // so a power loss cannot resurrect compacted segments.
            fsync_dir(&segment_parent_dir(&self.base))?;
        }
        Ok(deleted)
    }
}

type Pending = (u64, Vec<u8>, Option<u64>);

fn classify(msg: Msg, appends: &mut Vec<(usize, Pending)>, actions: &mut Vec<Action>) {
    match msg {
        Msg::Append {
            shard,
            seq,
            frag,
            rotate,
        } => appends.push((shard, (seq, frag, rotate))),
        Msg::AddShard(w, tx) => actions.push(Action::AddShard(w, tx)),
        Msg::Barrier(tx) => actions.push(Action::Barrier(tx)),
        Msg::Compact {
            keep_from_seq,
            reply,
        } => actions.push(Action::Compact {
            keep_from_seq,
            reply,
        }),
    }
}

/// How long the writer waits, after waking for an append on an idle log,
/// for more appends to queue before it writes. While it waits it is not
/// blocked on the channel, so appenders enqueue without a wake-up each
/// (that per-record futex wake was ~9% of the time of a create/destroy
/// heavy workload). Barriers, compaction and new shards unpark it at once
/// (see [`WriterTx`]), so `flush`/`sync` latency does not include it.
/// Appends are fire-and-forget either way: only a flush makes them
/// durable, and a flush is never delayed by this window.
const APPEND_COALESCE: std::time::Duration = std::time::Duration::from_micros(200);

/// The writer's inbox: sends a message and wakes the writer early for
/// anything but an append (see [`APPEND_COALESCE`]).
#[derive(Clone)]
struct WriterTx {
    tx: mpsc::SyncSender<Msg>,
    wake: Arc<std::sync::OnceLock<std::thread::Thread>>,
}

impl WriterTx {
    fn send(&self, msg: Msg) -> Result<(), mpsc::SendError<Msg>> {
        let urgent = !matches!(msg, Msg::Append { .. });
        let r = self.tx.send(msg);
        if urgent {
            if let Some(t) = self.wake.get() {
                t.unpark();
            }
        }
        r
    }
}

/// Upper bound on appends coalesced into one write syscall, so a sustained
/// flood cannot starve barriers/flushes queued behind it indefinitely.
const MAX_BATCH: usize = 4096;

/// ONE writer thread serves every shard of a log (a thread per shard woke
/// N threads per burst and measurably cost non-durable throughput): each
/// drained batch is split by shard, each shard's part keeps its enqueue
/// order and goes out in one `write_all` to that shard's file. `coalesce` is
/// [`APPEND_COALESCE`] except in tests.
fn run_writer(rx: mpsc::Receiver<Msg>, mut ws: Vec<Writer>, coalesce: std::time::Duration) {
    let mut appends: Vec<(usize, Pending)> = Vec::new();
    let mut part: Vec<Pending> = Vec::new();
    let mut actions: Vec<Action> = Vec::new();
    let mut buf: Vec<u8> = Vec::new();
    loop {
        let first = match rx.recv() {
            Ok(m) => m,
            Err(_) => break,
        };
        classify(first, &mut appends, &mut actions);
        // Woken from idle by an append: give the appends behind it time to
        // queue (no wake-up each) before writing. Under load (more already
        // queued) there is no wait.
        if actions.is_empty() {
            match rx.try_recv() {
                Ok(m) => classify(m, &mut appends, &mut actions),
                Err(mpsc::TryRecvError::Empty) => std::thread::park_timeout(coalesce),
                Err(mpsc::TryRecvError::Disconnected) => {}
            }
        }
        // Batch drain: everything already queued goes into ONE write_all.
        // Stop early at the first non-append so a barrier/flush is answered
        // only after exactly the appends enqueued before it are written.
        while appends.len() < MAX_BATCH && actions.is_empty() {
            match rx.try_recv() {
                Ok(m) => classify(m, &mut appends, &mut actions),
                Err(_) => break,
            }
        }
        if !appends.is_empty() {
            // stable: per-shard enqueue order is preserved
            appends.sort_by_key(|(i, _)| *i);
            let mut it = appends.drain(..).peekable();
            while let Some((idx, p)) = it.next() {
                part.push(p);
                while let Some((_, p)) = it.next_if(|(j, _)| *j == idx) {
                    part.push(p);
                }
                if let Some(w) = ws.get_mut(idx) {
                    w.process_batch(&mut part, &mut buf);
                }
                part.clear();
            }
        }
        for a in actions.drain(..) {
            match a {
                Action::AddShard(w, tx) => {
                    ws.push(*w);
                    let _ = tx.send(ws.len() - 1);
                }
                Action::Barrier(tx) => {
                    let _ = tx.send(ws.iter().map(|w| w.seq).max().unwrap_or(0));
                }
                Action::Compact {
                    keep_from_seq,
                    reply,
                } => {
                    let mut r: Result<u64, StoreError> = Ok(0);
                    for w in ws.iter_mut() {
                        match w.compact(keep_from_seq) {
                            Ok(n) => {
                                if let Ok(t) = &mut r {
                                    *t += n;
                                }
                            }
                            Err(e) => {
                                if r.is_ok() {
                                    r = Err(e);
                                }
                            }
                        }
                    }
                    let _ = reply.send(r);
                }
            }
        }
    }
    // Clean shutdown: channel closed and drained — one last fdatasync.
    for w in &ws {
        if !w.sync.is_failed() {
            let _ = w.file.sync_data();
        }
    }
}

impl Writer {
    /// Write a batch of fire-and-forget appends with one `write_all` (plus
    /// one per rotation). On failure the batch's records are lost — they are
    /// audit-only (CAS/manifest writes are the durability records) — and
    /// one line per failed batch is logged.
    fn process_batch(&mut self, frags: &mut Vec<Pending>, buf: &mut Vec<u8>) {
        buf.clear();
        let n = frags.len();
        if self.sync.is_failed() {
            // A failed shard writes nothing more: its head no longer
            // matches the file. Every flush covering it returns the
            // stored error, so none of these records is acknowledged.
            frags.clear();
            return;
        }
        let mut failure: Option<CapturedErr> = None;
        for (seq, frag, rotate) in frags.drain(..) {
            // Rotation was decided by the sender (see `EventLog::append`)
            // from the line length BEFORE the record is built, so each
            // record is built exactly once against the correct `prev`.
            if let Some(rseq) = rotate {
                if let Err(e) = self.rotate(buf, rseq) {
                    failure = Some(e);
                    break;
                }
            }
            self.push_frag(seq, &frag, buf);
        }
        if failure.is_none() && !buf.is_empty() {
            if let Err(e) = self.write_out(buf) {
                failure = Some(capture(&e));
            }
        }
        // Written to the OS: the next coordinator round must fdatasync us.
        self.sync.dirty.store(true, Ordering::Release);
        buf.clear();
        if let Some(cap) = failure {
            frags.clear();
            // C1: never carry on past a failed write. The head and segment
            // size already moved over records that are not (fully) on
            // disk, so the shard is poisoned and cut back to its last
            // durable byte; every later flush on it fails.
            self.sync.poison(
                cap.kind,
                format!("write of a {n}-record batch failed: {}", cap.msg),
            );
        }
    }
}

// ---------------------------------------------------------------------
// Shards
//
// One host-wide log is a SET of independently hash-chained shards that
// share one sequence counter:
//
// - the `_host` shard is the base file `{path}` (+ `.seg-N`) itself. A log
//   written before sharding existed is exactly this shard (its legacy
//   records keep their chain and new host-level records extend it), so an
//   old root opens unchanged;
// - each vat shard lives at `{path}.shards/<name>/<file name of path>`
//   (+ `.seg-N`), with its own chain from GENESIS and its own writer
//   thread.
//
// Every record's `seq` is drawn by the SENDER from one `AtomicU64` before
// the record is enqueued, so seq is unique host-wide and respects causality
// across shards (if A was appended before B by a thread — or before an
// event that caused B — then seq(A) < seq(B)). Within one shard the file
// order (= chain order) may differ from seq order for records appended
// concurrently by different threads; readers verify each shard's chain in
// file order and merge all shards by seq for the global history.

/// Size stand-in for a `log.rotate` fragment in the sender's estimate.
/// (`log.rotate` with a two-digit segment number).
const ROTATE_FRAG_ESTIMATE: usize = 2 + 10 + 2 + (4 + 7 + 4 + 2) + (4 + 12 + 4 + 1);

/// Name of the host-level shard (the base file).
pub const HOST_SHARD: &str = "_host";

fn shards_root(base: &Path) -> PathBuf {
    let mut s = base.as_os_str().to_owned();
    s.push(".shards");
    PathBuf::from(s)
}

fn shard_base(base: &Path, name: &str) -> PathBuf {
    let fname = base
        .file_name()
        .map(|f| f.to_os_string())
        .unwrap_or_else(|| "events.jsonl".into());
    shards_root(base).join(name).join(fname)
}

fn valid_shard_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name != HOST_SHARD
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
}

/// Names of the vat shards present on disk under `base`, sorted.
fn discover_shard_names(base: &Path) -> Vec<String> {
    let Ok(rd) = fs::read_dir(shards_root(base)) else {
        return Vec::new();
    };
    let mut out: Vec<String> = rd
        .flatten()
        .filter(|e| e.file_type().map(|t| t.is_dir()).unwrap_or(false))
        .filter_map(|e| e.file_name().to_str().map(str::to_string))
        .filter(|n| valid_shard_name(n))
        .collect();
    out.sort();
    out
}

/// Every shard's records in its own (chain) order: `_host` first, then the
/// vat shards by name.
fn read_shard_lists(base: &Path) -> Result<Vec<(String, Vec<EventRecord>)>, StoreError> {
    let mut shards = vec![(HOST_SHARD.to_string(), base.to_path_buf())];
    for name in discover_shard_names(base) {
        let b = shard_base(base, &name);
        shards.push((name, b));
    }
    // Every segment by itself, several at once.
    let mut segs = Vec::new();
    for (i, (_, b)) in shards.iter().enumerate() {
        let of_shard = discover_segments(b);
        let n = of_shard.len();
        segs.extend((of_shard.into_iter().enumerate()).map(|(j, (_, p))| (i, j + 1 == n, p)));
    }
    let workers = std::thread::available_parallelism().map_or(1, |n| n.get().min(8));
    let read = crate::parallel(&segs, workers, |(_, is_last, p)| {
        let mut recs = Vec::new();
        visit_segment(p, *is_last, &mut 0, &mut |r| {
            recs.push(r);
            std::ops::ControlFlow::Continue(())
        })
        .map(|_| recs)
    });
    let mut lists: Vec<(String, Vec<EventRecord>)> = shards
        .iter()
        .map(|(n, _)| (n.clone(), Vec::new()))
        .collect();
    for ((i, _, _), recs) in segs.iter().zip(read) {
        match recs {
            Ok(mut r) => lists[*i].1.append(&mut r),
            // In order, for an error that says where.
            Err(e) => return Err(read_one_shard(&shards[*i].1).err().unwrap_or(e)),
        }
    }
    Ok(lists)
}

/// Read every record of every shard, merged into the host-wide order (by
/// `seq`; unique across shards).
fn read_all_records(base: &Path) -> Result<Vec<EventRecord>, StoreError> {
    let mut all: Vec<EventRecord> = read_shard_lists(base)?
        .into_iter()
        .flat_map(|(_, l)| l)
        .collect();
    all.sort_by_key(|r| r.seq);
    Ok(all)
}

/// Verify each shard's chain independently; returns the total count.
fn verify_all(base: &Path) -> Result<u64, StoreError> {
    let mut n = 0;
    for (_, list) in read_shard_lists(base)? {
        n += verify_records(&list)?;
    }
    Ok(n)
}

/// Replay one shard (all its segments) for writing: torn-tail truncation of
/// the last segment, power-loss repair of sealed ones (see module docs).
/// Returns `(active segment idx, active file, max seq, head)`.
/// (next seq, open segment, segment bytes, chain head) of a replayed shard.
type ReplayedShard = (u64, fs::File, u64, Option<[u8; 32]>);

fn replay_shard(path: &Path) -> Result<ReplayedShard, StoreError> {
    let segs = discover_segments(path);
    let mut seq = 0u64;
    let mut head: Option<[u8; 32]> = None;
    if segs.is_empty() {
        let f = OpenOptions::new().create(true).append(true).open(path)?;
        return Ok((0, f, 0, None));
    }
    let n = segs.len();
    // Power-loss repair horizon: when a SEALED segment is structurally
    // damaged (unterminated or unparseable record — fdatasynced blocks
    // a lying device dropped, while its directory entry survived), the
    // log rolls back to its last consistent prefix: truncate the
    // damaged segment at its last valid record, discard every later
    // segment (they chain from a lost head) and restart the active
    // segment there. Acknowledged records may be lost; the chain never
    // lies. Hash/chain mismatches on complete records stay fatal.
    let mut repaired_at: Option<u64> = None;
    for (pos, (idx, segpath)) in segs.iter().enumerate() {
        let raw = fs::read(segpath)?;
        refuse_compressed(segpath, &raw)?;
        let outcome = replay_segment(&raw, &mut seq, &mut head, pos + 1 == n)?;
        match outcome {
            ReplayOutcome::Clean => {}
            ReplayOutcome::Torn(at) => {
                let f = OpenOptions::new().write(true).open(segpath)?;
                f.set_len(at as u64)?;
                f.sync_all()?;
                eprintln!(
                    "eventlog: truncated torn tail at offset {at} in {} (crash mid-append); replayed to seq {seq}",
                    segpath.display()
                );
            }
            ReplayOutcome::SealedDamage(at) => {
                if at > 0 {
                    let f = OpenOptions::new().write(true).open(segpath)?;
                    f.set_len(at as u64)?;
                    f.sync_all()?;
                } else if *idx == 0 {
                    // base file (segment 0) is never unlinked — the
                    // flock fd lives on it; truncate to empty instead
                    let f = OpenOptions::new().write(true).open(segpath)?;
                    f.set_len(0)?;
                    f.sync_all()?;
                } else {
                    fs::remove_file(segpath)?;
                }
                // discard later segments: their first `prev` points
                // into the lost tail/head of segment idx
                for (_, later) in segs.iter().skip(pos + 1) {
                    fs::remove_file(later)?;
                }
                fsync_dir(&segment_parent_dir(path))?;
                eprintln!(
                    "eventlog: power-loss repair: segment {} damaged at offset {at}; \
                     truncated to seq {seq}, discarded {} later segment(s)",
                    segpath.display(),
                    n - pos - 1
                );
                repaired_at = Some(*idx);
                break;
            }
        }
    }
    let last_idx = repaired_at.unwrap_or_else(|| segs.last().unwrap().0);
    let last_path = segment_path(path, last_idx);
    let f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&last_path)?;
    Ok((last_idx, f, seq, head))
}

// ---------------------------------------------------------------------
// EventLog

struct Shard {
    idx: usize,
    /// Sender-side estimate of the active segment's size (exact for a
    /// single appender): drives the rotation decision in `append`.
    est_bytes: AtomicU64,
    threshold: u64,
    tx: WriterTx,
    sync: Arc<ShardSync>,
}

impl Shard {
    fn new(idx: usize, w: &Writer, tx: WriterTx) -> Shard {
        Shard {
            idx,
            est_bytes: AtomicU64::new(w.seg_bytes),
            threshold: w.threshold,
            tx,
            sync: Arc::clone(&w.sync),
        }
    }

    fn send(&self, msg: Msg) -> Result<(), StoreError> {
        self.tx.send(msg).map_err(|_| writer_stopped())
    }

    /// Barrier on the (shared) writer: every append enqueued on ANY shard
    /// before the call is written. Yields the highest seq written.
    fn barrier(&self) -> Result<u64, StoreError> {
        let (tx, rx) = mpsc::channel();
        self.send(Msg::Barrier(tx))?;
        rx.recv().map_err(|_| writer_stopped())
    }
}

fn new_writer(base: PathBuf, threshold: u64) -> Result<Writer, StoreError> {
    let (seg_idx, file, seq, head) = replay_shard(&base)?;
    let seg_bytes = file.metadata()?.len();
    let dup = file.try_clone()?;
    Ok(Writer {
        base,
        file,
        // Replay leaves the active segment fully synced.
        sync: Arc::new(ShardSync::new(Arc::new(dup), (seg_idx, seg_bytes))),
        seg_idx,
        seg_bytes,
        threshold,
        seq,
        head: head.unwrap_or(GENESIS_RAW),
    })
}

struct Inner {
    /// Held for the log's lifetime: the exclusive `flock` on `path`.
    /// `Drop` releases it EXPLICITLY (`flock(LOCK_UN)`) after joining the
    /// writers: a child forked by this process (process-cell workers) holds
    /// a copy of this fd until its `exec`, and closing our copy alone would
    /// leave the lock held by that copy.
    lock_file: fs::File,
    path: PathBuf,
    threshold: u64,
    counter: Arc<AtomicU64>,
    shards: RwLock<HashMap<String, Arc<Shard>>>,
    writer: Mutex<Option<JoinHandle<()>>>,
    coord_tx: Mutex<Option<mpsc::Sender<SyncReq>>>,
    coord_handle: Mutex<Option<JoinHandle<()>>>,
    stats: Arc<CoordStats>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        // Stop the coordinator (no flush can be in flight: every handle is
        // gone), then close each shard's channel so its writer drains
        // queued appends, does its final fdatasync and exits; join so files
        // are settled before the caller proceeds.
        drop(
            self.coord_tx
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take(),
        );
        if let Some(h) = self
            .coord_handle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = h.join();
        }
        // dropping every shard drops every sender: the writer drains,
        // fdatasyncs each shard and exits
        drop(std::mem::take(
            &mut *self.shards.write().unwrap_or_else(|e| e.into_inner()),
        ));
        if let Some(h) = self.writer.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = h.join();
        }
        // Release the flock on the open file description itself, so a
        // forked child that has not exec'd yet cannot keep it alive.
        let _ = self.lock_file.unlock();
    }
}

/// Append-only, hash-chained event log stored as JSON lines, segmented at
/// 16 MiB and sharded per vat. See module docs and the "Shards" section.
///
/// An `EventLog` value is a handle bound to one shard: [`EventLog::open`]
/// returns the `_host` handle; [`EventLog::for_shard`] returns a handle on
/// the same log bound to a vat shard. `append`/`flush` act on the bound
/// shard (a vat `flush` also covers unsynced `_host` records, which may be
/// causally before its own); reads, `verify`, `compact` and `len` always
/// span every shard. A `_host` handle's `flush` syncs every shard.
pub struct EventLog {
    // drop order: the shard Arc before the Inner (so the last handle's
    // Inner::drop can reclaim every shard)
    shard: Arc<Shard>,
    name: String,
    inner: Arc<Inner>,
}

impl EventLog {
    /// Open (or create) the log at `path`. An existing log is verified.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, StoreError> {
        Self::open_with_threshold(path.into(), SEGMENT_ROTATE_BYTES)
    }

    fn open_with_threshold(path: PathBuf, threshold: u64) -> Result<Self, StoreError> {
        Self::open_with(path, threshold, APPEND_COALESCE)
    }

    fn open_with(
        path: PathBuf,
        threshold: u64,
        coalesce: std::time::Duration,
    ) -> Result<Self, StoreError> {
        if let Some(parent) = path.parent() {
            // Make a freshly created log directory durable too: if the
            // power loss forgets the directory, the file entry inside it
            // is gone with it.
            create_dir_durable(parent)?;
        }
        // Single opener, taken BEFORE any replay/truncation so a second
        // opener cannot mutate the log out from under the first. The fd
        // is moved into the returned `EventLog` and held for its lifetime.
        let created = !path.exists();
        let lock_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        // SAFETY: flock on a valid fd owned by `lock_file` (alive for the
        // call); no memory is passed to the kernel.
        let rc = unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            return Err(StoreError::AlreadyOpen(path.display().to_string()));
        }
        // When the lock open above just created the log file, it IS
        // segment 0: make the file and its directory entry durable now,
        // before any append can be acknowledged. A later flush() only
        // fdatasyncs the file, which cannot persist a directory entry the
        // kernel has not yet written back.
        if created {
            lock_file.sync_all()?;
            fsync_dir(&segment_parent_dir(&path))?;
        }
        let counter = Arc::new(AtomicU64::new(0));
        // Replay every shard first, then seed the shared counter with the
        // highest seq seen anywhere, then start the writers.
        let mut shards = vec![(HOST_SHARD.to_string(), path.clone())];
        shards.extend(discover_shard_names(&path).into_iter().map(|n| {
            let base = shard_base(&path, &n);
            (n, base)
        }));
        let workers = std::thread::available_parallelism().map_or(1, |n| n.get().min(8));
        let replayed = crate::parallel(&shards, workers, |(_, base)| {
            new_writer(base.clone(), threshold)
        });
        let mut writers = Vec::new();
        for ((name, _), w) in shards.into_iter().zip(replayed) {
            writers.push((name, w?));
        }
        let max = writers.iter().map(|(_, w)| w.seq).max().unwrap_or(0);
        counter.store(max, Ordering::SeqCst);
        let (tx, rx) = mpsc::sync_channel::<Msg>(APPEND_QUEUE_CAPACITY);
        let wake = Arc::new(std::sync::OnceLock::new());
        let tx = WriterTx {
            tx,
            wake: Arc::clone(&wake),
        };
        let mut map = HashMap::new();
        let mut ws = Vec::new();
        for (idx, (name, w)) in writers.into_iter().enumerate() {
            map.insert(name, Arc::new(Shard::new(idx, &w, tx.clone())));
            ws.push(w);
        }
        drop(tx);
        let writer = std::thread::Builder::new()
            .name("eventlog-writer".to_string())
            .spawn(move || run_writer(rx, ws, coalesce))
            .map_err(StoreError::from)?;
        let _ = wake.set(writer.thread().clone());
        let stats = Arc::new(CoordStats::default());
        let (ctx, crx) = mpsc::channel::<SyncReq>();
        let st = Arc::clone(&stats);
        let coord = std::thread::Builder::new()
            .name("eventlog-fsync".to_string())
            .spawn(move || run_coordinator(crx, st))
            .map_err(StoreError::from)?;
        let host = Arc::clone(map.get(HOST_SHARD).expect("host shard"));
        Ok(Self {
            shard: host,
            name: HOST_SHARD.to_string(),
            inner: Arc::new(Inner {
                lock_file,
                path,
                threshold,
                counter,
                shards: RwLock::new(map),
                writer: Mutex::new(Some(writer)),
                coord_tx: Mutex::new(Some(ctx)),
                coord_handle: Mutex::new(Some(coord)),
                stats,
            }),
        })
    }

    /// A handle on this log bound to shard `name` (a vat name), creating
    /// the shard (durably: directory entries fsynced) if it does not exist.
    /// Names are `[A-Za-z0-9._-]`, not starting with `.`, not `_host`.
    pub fn for_shard(&self, name: &str) -> Result<EventLog, StoreError> {
        if !valid_shard_name(name) {
            return Err(StoreError::Io(io::Error::new(
                ErrorKind::InvalidInput,
                format!("invalid event-log shard name: {name:?}"),
            )));
        }
        if let Some(s) = self
            .inner
            .shards
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(name)
        {
            return Ok(self.bound(name, Arc::clone(s)));
        }
        let mut map = self.inner.shards.write().unwrap_or_else(|e| e.into_inner());
        if let Some(s) = map.get(name) {
            return Ok(self.bound(name, Arc::clone(s)));
        }
        let base = shard_base(&self.inner.path, name);
        let dir = segment_parent_dir(&base);
        create_dir_durable(&dir)?;
        if !base.exists() {
            let f = OpenOptions::new().create(true).append(true).open(&base)?;
            f.sync_all()?;
            fsync_dir(&dir)?;
        }
        let w = new_writer(base, self.inner.threshold)?;
        let host_tx = self.shard.tx.clone();
        let mut proto = Shard::new(usize::MAX, &w, host_tx);
        let (rtx, rrx) = mpsc::channel();
        proto.send(Msg::AddShard(Box::new(w), rtx))?;
        proto.idx = rrx.recv().map_err(|_| writer_stopped())?;
        let s = Arc::new(proto);
        map.insert(name.to_string(), Arc::clone(&s));
        Ok(self.bound(name, s))
    }

    fn bound(&self, name: &str, shard: Arc<Shard>) -> EventLog {
        EventLog {
            shard,
            name: name.to_string(),
            inner: Arc::clone(&self.inner),
        }
    }

    /// The shard this handle appends to (`_host` for the handle `open`
    /// returned).
    pub fn shard_name(&self) -> &str {
        &self.name
    }

    fn all_shards(&self) -> Vec<Arc<Shard>> {
        self.inner
            .shards
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect()
    }

    /// Barrier on every shard: every append enqueued (on any shard) before
    /// this call has been written. Yields the highest seq written.
    fn barrier_all(&self) -> Result<u64, StoreError> {
        self.shard.barrier()
    }

    /// Append an event, fire-and-forget: enqueue it for the bound shard's
    /// writer thread and return immediately with a *provisional* record.
    ///
    /// The record's host-wide `seq` is assigned here, by the caller, from
    /// the log's shared counter, so seq order across shards follows
    /// causality. The provisional record has `seq = 0`, `hash = ""` and
    /// `prev = ""`; its `kind`/`attrs` are cloned from the arguments and
    /// `ts_ms` is set to now. The real `seq`, `hash` and `prev` are NOT
    /// reflected in the returned value — read the committed record back
    /// via `records()` after a barrier (`flush()`/`records()`/`verify()`/
    /// `len()`), all of which wait until every previously enqueued append
    /// has been written.
    ///
    /// Backpressure: each shard's writer queue is bounded (8192). When it
    /// is full the caller blocks in `send` until the writer has drained
    /// room — no forced flush/fdatasync barrier on the hot path.
    pub fn append(
        &self,
        kind: &str,
        attrs: Vec<(String, String)>,
    ) -> Result<EventRecord, StoreError> {
        self.enqueue(kind, &attrs)?;
        Ok(EventRecord {
            seq: 0,
            ts_ms: now_ms(),
            kind: kind.to_string(),
            attrs,
            prev: String::new(),
            hash: String::new(),
        })
    }

    /// [`EventLog::append`] for callers that keep nothing of the record:
    /// borrowed attributes (no `String` per key and value) and no returned
    /// [`EventRecord`]. Same record, same ordering, same errors.
    pub fn append_attrs(&self, kind: &str, attrs: &[(&str, &str)]) -> Result<(), StoreError> {
        self.enqueue(kind, attrs)
    }

    fn enqueue<K: AsRef<str>, V: AsRef<str>>(
        &self,
        kind: &str,
        attrs: &[(K, V)],
    ) -> Result<(), StoreError> {
        if let Some(e) = self.shard.sync.failure_error() {
            return Err(e);
        }
        check_record(kind, attrs)?;
        let frag = record_fragment(kind, attrs);
        let sh = &self.shard;
        let counter = &self.inner.counter;
        let len = record_len(frag.len());
        let mut cur = sh.est_bytes.load(Ordering::Relaxed);
        let rotate = loop {
            let (new, rot) = if cur > 0 && cur + len > sh.threshold {
                let rlen = record_len(ROTATE_FRAG_ESTIMATE);
                (rlen + len, true)
            } else {
                (cur + len, false)
            };
            match sh
                .est_bytes
                .compare_exchange_weak(cur, new, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => break rot,
                Err(c) => cur = c,
            }
        };
        let rotate = rotate.then(|| counter.fetch_add(1, Ordering::SeqCst) + 1);
        let seq = counter.fetch_add(1, Ordering::SeqCst) + 1;
        sh.send(Msg::Append {
            shard: sh.idx,
            seq,
            frag,
            rotate,
        })?;
        Ok(())
    }

    /// Make durable (fdatasync) every record appended through this handle
    /// before the call. Vat handle: its own shard plus any unsynced `_host`
    /// records; `_host` handle: every shard. The sync itself runs in the
    /// host-wide coordinator's next round, shared with concurrent flushes
    /// of other vats (cross-vat group commit).
    ///
    /// Fails (and keeps failing) once any covered shard has had a write
    /// or fsync error: see [`EventLog::failure`].
    pub fn flush(&self) -> Result<(), StoreError> {
        self.shard.barrier()?;
        self.sync_now(self.sync_set())
    }

    /// The stored error of this handle's shard (or, for a vat handle, of
    /// the `_host` shard its flushes cover), once a write or fsync on it
    /// failed. A failed shard never recovers in place: reopen the log.
    pub fn failure(&self) -> Option<StoreError> {
        first_failure(&self.sync_set())
    }

    /// Test knob: make the next `n` writes of this handle's shard fail
    /// half-way with `StorageFull` (a torn record, as on a full disk).
    #[doc(hidden)]
    pub fn inject_write_faults(&self, n: u64) {
        self.shard.sync.fault_writes.store(n, Ordering::Release);
    }

    /// Test knob: make the next `n` fdatasyncs of this handle's shard
    /// fail with EIO.
    #[doc(hidden)]
    pub fn inject_sync_faults(&self, n: u64) {
        self.shard.sync.fault_syncs.store(n, Ordering::Release);
    }

    /// One durable flush covering several handles of the SAME log (e.g.
    /// the `turn.ok` records of several vats' group commits): every
    /// handle's writer is barriered, then the union of their shards is
    /// fdatasynced in one round (concurrently), instead of one round per
    /// handle. Handles of different logs fall back to one flush each.
    pub fn flush_many(logs: &[&EventLog]) -> Result<(), StoreError> {
        let Some(first) = logs.first() else {
            return Ok(());
        };
        if logs.iter().any(|l| !Arc::ptr_eq(&l.inner, &first.inner)) {
            for l in logs {
                l.flush()?;
            }
            return Ok(());
        }
        let mut shards: Vec<Arc<ShardSync>> = Vec::new();
        for l in logs {
            l.shard.barrier()?;
            for s in l.sync_set() {
                if !shards.iter().any(|u| Arc::ptr_eq(u, &s)) {
                    shards.push(s);
                }
            }
        }
        first.sync_now(shards)
    }

    /// Sync `shards` (writers already barriered): inline on the caller when
    /// no round is running, else in the coordinator's next round.
    fn sync_now(&self, shards: Vec<Arc<ShardSync>>) -> Result<(), StoreError> {
        let res = self.sync_now_inner(&shards);
        // A covered shard that failed (now or earlier, on the writer or in
        // a sync) means the records this flush promises may not be on
        // disk: never report success over it.
        match first_failure(&shards) {
            Some(e) => Err(e),
            None => res,
        }
    }

    fn sync_now_inner(&self, shards: &[Arc<ShardSync>]) -> Result<(), StoreError> {
        if let Some(e) = first_failure(shards) {
            return Err(e);
        }
        // Fast path: no round in progress -> fdatasync inline on the
        // caller (no thread hop). The coordinator only coalesces requests
        // that arrive while a round runs.
        if let Some(_round) = self.inner.stats.round.try_lock() {
            let (n, results) = sync_shards(shards);
            let mut res = Ok(());
            for (_, r) in results {
                if let Err(e) = r {
                    // poisoned in `sync_shards`; never retried
                    if res.is_ok() {
                        res = Err(StoreError::Io(e));
                    }
                }
            }
            let st = &self.inner.stats;
            st.rounds.fetch_add(1, Ordering::Relaxed);
            st.requests.fetch_add(1, Ordering::Relaxed);
            st.files_synced.fetch_add(n as u64, Ordering::Relaxed);
            return res;
        }
        let (tx, rx) = mpsc::channel();
        {
            let g = self
                .inner
                .coord_tx
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let ctx = g.as_ref().ok_or_else(writer_stopped)?;
            ctx.send(SyncReq {
                shards: shards.to_vec(),
                reply: tx,
                barrier: None,
            })
            .map_err(|_| writer_stopped())?;
        }
        match rx.recv().map_err(|_| writer_stopped())? {
            Ok(()) => Ok(()),
            Err((k, m)) => Err(StoreError::Io(io::Error::new(k, m))),
        }
    }

    /// Shards a flush through this handle must sync: every shard for the
    /// `_host` handle; a vat handle's own shard, plus `_host` only when it
    /// has unsynced records or a stored failure (a failed shard must keep
    /// failing every flush that covers it).
    fn sync_set(&self) -> Vec<Arc<ShardSync>> {
        if self.name == HOST_SHARD {
            return self
                .all_shards()
                .iter()
                .map(|s| Arc::clone(&s.sync))
                .collect();
        }
        let mut v = vec![Arc::clone(&self.shard.sync)];
        let host = self
            .inner
            .shards
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(HOST_SHARD)
            .map(|h| Arc::clone(&h.sync));
        if let Some(h) = host {
            if h.dirty.load(Ordering::Acquire) || h.is_failed() {
                v.push(h);
            }
        }
        v
    }

    /// Queue a flush of this handle's shard(s) on the fsync coordinator
    /// and return without waiting (for audit-only records: the caller
    /// acknowledges nothing on it). Records appended before the call are
    /// covered: the coordinator barriers the writer before syncing.
    /// A failed sync poisons the shard (see [`EventLog::failure`]) and is
    /// reported on stderr; a shard that already failed returns its error.
    pub fn flush_async(&self) -> Result<(), StoreError> {
        let shards = self.sync_set();
        if let Some(e) = first_failure(&shards) {
            return Err(e);
        }
        let (tx, _rx) = mpsc::channel();
        let g = self
            .inner
            .coord_tx
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let ctx = g.as_ref().ok_or_else(writer_stopped)?;
        ctx.send(SyncReq {
            shards,
            reply: tx,
            barrier: Some(self.shard.tx.clone()),
        })
        .map_err(|_| writer_stopped())
    }

    /// Fsync-coordinator counters (observability and tests).
    pub fn fsync_stats(&self) -> FsyncStats {
        let s = &self.inner.stats;
        FsyncStats {
            rounds: s.rounds.load(Ordering::Relaxed),
            requests: s.requests.load(Ordering::Relaxed),
            files_synced: s.files_synced.load(Ordering::Relaxed),
        }
    }

    /// Test knob: make each coordinator round wait `d` before draining its
    /// requests (simulates a slow device; 0 disables).
    #[doc(hidden)]
    pub fn set_fsync_round_delay(&self, d: std::time::Duration) {
        self.inner
            .stats
            .delay_us
            .store(d.as_micros() as u64, Ordering::Relaxed);
    }

    /// Delete whole sealed segments (of every shard) whose records are all
    /// before `keep_from_seq`; returns the number of segments deleted. No
    /// shard's active segment is ever deleted. Events before the boundary
    /// are gone by design; afterwards `verify()` anchors each shard's chain
    /// check at its first retained record's `prev` (see module docs).
    pub fn compact(&self, keep_from_seq: u64) -> Result<u64, StoreError> {
        let (tx, rx) = mpsc::channel();
        self.shard.send(Msg::Compact {
            keep_from_seq,
            reply: tx,
        })?;
        rx.recv().map_err(|_| writer_stopped())?
    }

    /// Visit every record of every shard with one segment in memory at a
    /// time, instead of loading the whole log (review N3). Order: shard by
    /// shard (`_host` first), each shard in its own append order. That is
    /// NOT host-wide seq order across shards; use it for scans whose result
    /// does not depend on cross-shard order (sets, counts, per-key state
    /// written by one shard). Waits for every append enqueued before the
    /// call, like [`EventLog::records`].
    pub fn for_each_record_unordered(
        &self,
        mut f: impl FnMut(EventRecord),
    ) -> Result<(), StoreError> {
        self.barrier_all()?;
        let base = &self.inner.path;
        let mut visit = |r: EventRecord| {
            f(r);
            std::ops::ControlFlow::Continue(())
        };
        let _ = visit_one_shard(base, &mut visit)?;
        for name in discover_shard_names(base) {
            let _ = visit_one_shard(&shard_base(base, &name), &mut visit)?;
        }
        Ok(())
    }

    /// Every record with `seq >= from_seq`, in host-wide (seq) order. Reads
    /// one segment at a time and keeps only the tail, so memory follows the
    /// size of the tail, not of the whole log (review N3).
    pub fn records_since(&self, from_seq: u64) -> Result<Vec<EventRecord>, StoreError> {
        self.barrier_all()?;
        let base = &self.inner.path;
        let mut out = Vec::new();
        let names = discover_shard_names(base);
        let shards = names.iter().map(|n| shard_base(base, n));
        for shard in std::iter::once(base.clone()).chain(shards) {
            let segs = discover_segments(&shard);
            let n = segs.len();
            let mut last = 0;
            for (i, (_, path)) in segs.iter().enumerate() {
                let _ = visit_segment_from(path, i + 1 == n, &mut last, from_seq, &mut |r| {
                    if r.seq >= from_seq {
                        out.push(r);
                    }
                    std::ops::ControlFlow::Continue(())
                })?;
            }
        }
        out.sort_by_key(|r| r.seq);
        Ok(out)
    }

    /// The newest record of `kind` appended through this handle's shard
    /// (by seq), scanning its segments newest first and stopping at the
    /// first segment that holds one. Used to find the latest checkpoint
    /// without reading the whole log.
    pub fn latest_in_shard(&self, kind: &str) -> Result<Option<EventRecord>, StoreError> {
        self.barrier_all()?;
        let base = if self.name == HOST_SHARD {
            self.inner.path.clone()
        } else {
            shard_base(&self.inner.path, &self.name)
        };
        let segs = discover_segments(&base);
        let n = segs.len();
        for (i, (_, path)) in segs.iter().enumerate().rev() {
            let mut best: Option<EventRecord> = None;
            let mut last = 0u64;
            let _ = visit_segment(path, i + 1 == n, &mut last, &mut |r| {
                if r.kind == kind && best.as_ref().is_none_or(|b| r.seq > b.seq) {
                    best = Some(r);
                }
                std::ops::ControlFlow::Continue(())
            })?;
            if best.is_some() {
                return Ok(best);
            }
        }
        Ok(None)
    }

    /// Read every record of every shard, in host-wide (seq) order.
    pub fn records(&self) -> Result<Vec<EventRecord>, StoreError> {
        self.barrier_all()?;
        read_all_records(&self.inner.path)
    }

    /// Verify every shard's chain. Ok(()) = intact. After compaction each
    /// shard's chain check starts at its first retained record (its `prev`
    /// is accepted as the anchor, since its predecessor was compacted away).
    pub fn verify(&self) -> Result<(), StoreError> {
        self.barrier_all()?;
        verify_all(&self.inner.path).map(|_| ())
    }

    /// Read every record of the log at `path` (all shards, merged by seq)
    /// WITHOUT opening it for writing: no flock, no torn-tail truncation,
    /// no power-loss repair, no file creation. Safe to call while a host
    /// holds the log open (the reader sees a consistent prefix of each
    /// shard; a half-written final line is ignored exactly like an
    /// uncommitted torn tail). This is the entry point for inspection
    /// tooling (`sieve store verify|query`), which must never mutate or
    /// contend with a running host.
    pub fn read_records(path: impl AsRef<Path>) -> Result<Vec<EventRecord>, StoreError> {
        read_all_records(path.as_ref())
    }

    /// Read-only chain verification of every shard of the log at `path`
    /// (see [`EventLog::read_records`]); returns the number of records
    /// verified.
    pub fn verify_path(path: impl AsRef<Path>) -> Result<u64, StoreError> {
        verify_all(path.as_ref())
    }

    /// Read-only: each shard's name and record count for the log at `path`
    /// (`_host` first).
    pub fn shard_counts(path: impl AsRef<Path>) -> Result<Vec<(String, u64)>, StoreError> {
        Ok(read_shard_lists(path.as_ref())?
            .into_iter()
            .map(|(n, l)| (n, l.len() as u64))
            .collect())
    }

    /// Take the log's exclusive lock WITHOUT replaying or repairing it, as a
    /// maintenance barrier. While the returned guard lives no host (and no
    /// other maintenance tool) can open the log, and if a host already holds
    /// it this fails with [`StoreError::AlreadyOpen`]. Offline maintenance
    /// that shares the store with a host (GC, backup) must hold this guard:
    /// the in-process maintenance lock of [`crate::ContentStore`] does not
    /// span processes, the log flock does. A root with no log yet cannot be
    /// held by a host, so it yields an empty guard and is not created. The
    /// lock on the base file covers every shard.
    pub fn lock_exclusive(path: impl AsRef<Path>) -> Result<LogGuard, StoreError> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(LogGuard { _file: None });
        }
        let f = OpenOptions::new().read(true).write(true).open(path)?;
        // SAFETY: flock on a valid fd owned by `f` (alive for the call).
        let rc = unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            return Err(StoreError::AlreadyOpen(path.display().to_string()));
        }
        Ok(LogGuard { _file: Some(f) })
    }

    /// Highest record seq written (host-wide; equals the record count
    /// unless a writer batch failed).
    pub fn len(&self) -> Result<u64, StoreError> {
        self.barrier_all()
    }

    /// Total bytes across all segment files (active plus sealed) of the
    /// host shard and every vat shard. Used by the host auto-compaction
    /// threshold check.
    pub fn total_bytes(&self) -> u64 {
        let base = &self.inner.path;
        let size = |b: &Path| -> u64 {
            discover_segments(b)
                .iter()
                .map(|(_, p)| fs::metadata(p).map(|m| m.len()).unwrap_or(0))
                .sum()
        };
        size(base)
            + discover_shard_names(base)
                .iter()
                .map(|n| size(&shard_base(base, n)))
                .sum::<u64>()
    }

    /// True when the log has no records.
    pub fn is_empty(&self) -> Result<bool, StoreError> {
        Ok(self.len()? == 0)
    }

    /// Project the log into Datalog facts for semantic queries.
    ///
    /// Fact shapes:
    /// - `create(seq, cell, template)`
    /// - `destroy(seq, cell)`
    /// - `turn_ok(seq, cell, msg, us)`
    /// - `turn_fail(seq, cell, msg, reason)`
    /// - `wake(seq, cell, us)`
    /// - `evict(seq, cell)`
    /// - `snapshot(seq, cell, hash)`
    /// - `restore(seq, cell, hash)`
    /// - `sense(seq, source, name)`
    pub fn facts(&self) -> Result<Vec<Fact>, StoreError> {
        Ok(facts_from_records(&self.records()?))
    }
}

/// Project already-read records into Datalog facts (see
/// [`EventLog::facts`] for the fact shapes). Used by read-only tooling that
/// obtained its records via [`EventLog::read_records`].
pub fn facts_from_records(records: &[EventRecord]) -> Vec<Fact> {
    {
        let mut facts = Vec::new();
        for rec in records {
            let get = |k: &str| -> String {
                rec.attrs
                    .iter()
                    .find(|(a, _)| a == k)
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default()
            };
            let seq = Term::Int(rec.seq as i64);
            match rec.kind.as_str() {
                "cell.create" => facts.push(Fact {
                    pred: "create".into(),
                    terms: vec![
                        seq.clone(),
                        Term::Sym(get("cell")),
                        Term::Sym(get("template")),
                    ],
                }),
                "cell.create_batch" => {
                    let packed = get("cells");
                    if !packed.is_empty() {
                        for pair in packed.split(';') {
                            if let Some((cell, template)) = pair.split_once('=') {
                                facts.push(Fact {
                                    pred: "create".into(),
                                    terms: vec![
                                        seq.clone(),
                                        Term::Sym(unescape_turn_batch_value(cell)),
                                        Term::Sym(unescape_turn_batch_value(template)),
                                    ],
                                });
                            }
                        }
                    } else if let Ok(list) =
                        serde_json::from_str::<serde_json::Value>(&get("specs"))
                    {
                        if let Some(items) = list.as_array() {
                            for item in items {
                                let name = item.get("name").and_then(|v| v.as_str()).unwrap_or("");
                                let template =
                                    item.get("template").and_then(|v| v.as_str()).unwrap_or("");
                                if !name.is_empty() {
                                    facts.push(Fact {
                                        pred: "create".into(),
                                        terms: vec![
                                            seq.clone(),
                                            Term::Sym(name.to_string()),
                                            Term::Sym(template.to_string()),
                                        ],
                                    });
                                }
                            }
                        }
                    }
                }
                "cell.destroy" => facts.push(Fact {
                    pred: "destroy".into(),
                    terms: vec![seq.clone(), Term::Sym(get("cell"))],
                }),
                "cell.destroy_batch" => {
                    for name in get("cells").split(';') {
                        if !name.is_empty() {
                            facts.push(Fact {
                                pred: "destroy".into(),
                                terms: vec![
                                    seq.clone(),
                                    Term::Sym(unescape_turn_batch_value(name)),
                                ],
                            });
                        }
                    }
                }
                "turn.ok" => facts.push(Fact {
                    pred: "turn_ok".into(),
                    terms: vec![
                        seq,
                        Term::Sym(get("cell")),
                        Term::Sym(get("msg")),
                        Term::Int(get("us").parse::<i64>().unwrap_or(0)),
                    ],
                }),
                "turn_batch" => {
                    for syn in expand_turn_batch(rec) {
                        let get_syn = |k: &str| -> String {
                            syn.attrs
                                .iter()
                                .find(|(a, _)| a == k)
                                .map(|(_, v)| v.clone())
                                .unwrap_or_default()
                        };
                        facts.push(Fact {
                            pred: "turn_ok".into(),
                            terms: vec![
                                seq.clone(),
                                Term::Sym(get_syn("cell")),
                                Term::Sym(get_syn("msg")),
                                Term::Int(get_syn("us").parse::<i64>().unwrap_or(0)),
                            ],
                        });
                    }
                }
                "turn.fail" => facts.push(Fact {
                    pred: "turn_fail".into(),
                    terms: vec![
                        seq,
                        Term::Sym(get("cell")),
                        Term::Sym(get("msg")),
                        Term::Sym(get("reason")),
                    ],
                }),
                "cell.wake_batch" => {
                    for pair in get("cells").split(';') {
                        if let Some((cell, us)) = pair.split_once('=') {
                            facts.push(Fact {
                                pred: "wake".into(),
                                terms: vec![
                                    seq.clone(),
                                    Term::Sym(unescape_turn_batch_value(cell)),
                                    Term::Int(us.parse::<i64>().unwrap_or(0)),
                                ],
                            });
                        }
                    }
                }
                "cell.wake" => facts.push(Fact {
                    pred: "wake".into(),
                    terms: vec![
                        seq,
                        Term::Sym(get("cell")),
                        Term::Int(get("us").parse::<i64>().unwrap_or(0)),
                    ],
                }),
                "cell.evict_batch" => {
                    for pair in get("cells").split(';') {
                        if let Some((cell, _h)) = pair.split_once('=') {
                            facts.push(Fact {
                                pred: "evict".into(),
                                terms: vec![seq.clone(), Term::Sym(cell.to_string())],
                            });
                        }
                    }
                }
                "cell.evict" => facts.push(Fact {
                    pred: "evict".into(),
                    terms: vec![seq.clone(), Term::Sym(get("cell"))],
                }),
                "cell.snapshot" => facts.push(Fact {
                    pred: "snapshot".into(),
                    terms: vec![seq.clone(), Term::Sym(get("cell")), Term::Sym(get("hash"))],
                }),
                "cell.restore" => facts.push(Fact {
                    pred: "restore".into(),
                    terms: vec![seq.clone(), Term::Sym(get("cell")), Term::Sym(get("hash"))],
                }),
                "sense.fire" => facts.push(Fact {
                    pred: "sense".into(),
                    terms: vec![
                        seq.clone(),
                        Term::Sym(get("source")),
                        Term::Sym(get("name")),
                    ],
                }),
                _ => {}
            }
        }
        facts
    }
}

/// Log kind of one batched audit-only turn record (see
/// [`pack_turn_batch_entries`]). Mirrors `cell.wake_batch` / `cell.evict_batch`.
pub const TURN_BATCH_KIND: &str = "turn_batch";

pub fn escape_turn_batch_value(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    push_escaped_turn_batch_value(&mut out, v);
    out
}

pub fn unescape_turn_batch_value(v: &str) -> String {
    let bytes = v.as_bytes();
    let mut out = String::with_capacity(v.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            match &v[i + 1..i + 3] {
                "25" => {
                    out.push('%');
                    i += 3;
                    continue;
                }
                "2C" => {
                    out.push(',');
                    i += 3;
                    continue;
                }
                "3B" => {
                    out.push(';');
                    i += 3;
                    continue;
                }
                "3D" => {
                    out.push('=');
                    i += 3;
                    continue;
                }
                _ => {}
            }
        }
        // Copy one UTF-8 char through unchanged.
        let ch_len = utf8_len(bytes[i]);
        let end = (i + ch_len).min(bytes.len());
        out.push_str(&v[i..end]);
        i = end.max(i + 1);
    }
    out
}

fn utf8_len(first: u8) -> usize {
    if first < 0x80 {
        1
    } else if first >= 0xF0 {
        4
    } else if first >= 0xE0 {
        3
    } else if first >= 0xC0 {
        2
    } else {
        1
    }
}

/// Pack audit-only `turn.ok` attribute sets into the `turns` attr value of
/// one `turn_batch` record: entries joined by `;`, fields by `,`, each field
/// `key=value` with separator characters in values percent-escaped. Expansion
/// ([`expand_turn_batch`]) reconstructs the original per-turn records.
pub fn pack_turn_batch_entries(entries: &[Vec<(String, String)>]) -> String {
    let mut out = String::new();
    for (i, attrs) in entries.iter().enumerate() {
        push_turn_batch_entry(
            &mut out,
            i == 0,
            attrs.iter().map(|(k, v)| (k.as_str(), v.as_str())),
        );
    }
    out
}

/// Append one entry to a packed `turn_batch` value in place (the same bytes
/// [`pack_turn_batch_entries`] produces), escaping values as it writes: no
/// allocation beyond growing `out`. `first` is true for the first entry of
/// the value (no `;` separator before it). The vat's per-turn audit path
/// packs each entry as its turn ends instead of keeping a `Vec` of owned
/// attribute strings per turn.
pub fn push_turn_batch_entry<'a>(
    out: &mut String,
    first: bool,
    attrs: impl IntoIterator<Item = (&'a str, &'a str)>,
) {
    if !first {
        out.push(';');
    }
    for (i, (k, v)) in attrs.into_iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(k);
        out.push('=');
        push_escaped_turn_batch_value(out, v);
    }
}

/// [`push_turn_batch_entry`] for the `audit: full` entry of one turn
/// (`cell`, `msg`, `us`): the same text, written without the generic
/// attribute loop (this runs once per audited turn).
pub fn push_turn_batch_full(out: &mut String, first: bool, cell: &str, msg: &str, us: &str) {
    out.reserve(cell.len() + msg.len() + us.len() + 16);
    if !first {
        out.push(';');
    }
    out.push_str("cell=");
    push_escaped_turn_batch_value(out, cell);
    out.push_str(",msg=");
    push_escaped_turn_batch_value(out, msg);
    out.push_str(",us=");
    push_escaped_turn_batch_value(out, us);
}

fn push_escaped_turn_batch_value(out: &mut String, v: &str) {
    // Fast path: most values (cell names, kinds, numbers) need no escape.
    if !v.bytes().any(|b| matches!(b, b'%' | b',' | b';' | b'=')) {
        out.push_str(v);
        return;
    }
    for c in v.chars() {
        match c {
            '%' => out.push_str("%25"),
            ',' => out.push_str("%2C"),
            ';' => out.push_str("%3B"),
            '=' => out.push_str("%3D"),
            c => out.push(c),
        }
    }
}

/// Expand one record: a `turn_batch` record becomes one synthetic `turn.ok`
/// record per packed entry (same `seq`/`ts_ms`, empty chain fields, attrs
/// unescaped), mirroring how `cell.wake_batch` expands to `wake` facts. Any
/// other record expands to itself.
pub fn expand_turn_batch(record: &EventRecord) -> Vec<EventRecord> {
    if record.kind != TURN_BATCH_KIND {
        return vec![record.clone()];
    }
    let Some(packed) = record
        .attrs
        .iter()
        .find(|(k, _)| k == "turns")
        .map(|(_, v)| v.as_str())
    else {
        return Vec::new();
    };
    let mut out = Vec::new();
    if packed.is_empty() {
        return out;
    }
    for entry in packed.split(';') {
        if entry.is_empty() {
            continue;
        }
        let mut attrs: Vec<(String, String)> = Vec::new();
        for field in entry.split(',') {
            if let Some((k, v)) = field.split_once('=') {
                attrs.push((k.to_string(), unescape_turn_batch_value(v)));
            }
        }
        if attrs.is_empty() {
            continue;
        }
        out.push(EventRecord {
            seq: record.seq,
            ts_ms: record.ts_ms,
            kind: "turn.ok".into(),
            attrs,
            prev: String::new(),
            hash: String::new(),
        });
    }
    out
}

/// Expand every `turn_batch` record in `records` into synthetic `turn.ok`
/// records (see [`expand_turn_batch`]); all other records pass through
/// unchanged, in order. Readers of audit `turn.ok` records consume this so
/// batched and unbatched histories read identically.
pub fn expand_turn_batches(records: &[EventRecord]) -> Vec<EventRecord> {
    let mut out = Vec::with_capacity(records.len());
    for r in records {
        out.extend(expand_turn_batch(r));
    }
    out
}

#[cfg(test)]
mod tests;
