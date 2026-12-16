//! Hash-chained, append-only event log.
//!
//! The organic data topology requirement: "searching for a file" becomes a
//! temporal query over the event log. Every meaningful system event (cell
//! created, actor woke, turn committed, sense fired) is appended here.
//!
//! Tamper evidence: each record commits to the hash of the previous record
//! (a blockchain-style chain, content-addressed via the CAS hash function).
//! `verify()` walks the chain and proves it intact.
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
//! Compaction: [`EventLog::compact`] deletes whole segments whose records
//! are all before `keep_from_seq` (segment-granular — the active segment is
//! never deleted). Events before the boundary are gone by design, and
//! `verify()` then necessarily starts its chain check at the first retained
//! record, accepting its `prev` as the anchor (that predecessor is gone).

use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::sync::Mutex;
use std::thread::JoinHandle;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::cas::content_hash;
use crate::datalog::{Fact, Term};
use crate::error::StoreError;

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

// ---------------------------------------------------------------------
// Writer-thread plumbing

enum Msg {
    /// Fire-and-forget append. `frag` is the pre-serialized
    /// `"kind":<json>,"attrs":<json>` middle of the record line, built by
    /// the SENDER (in parallel, off the writer thread) with serde_json, so
    /// the writer only splices seq/ts/prev around it and hashes once.
    Append {
        frag: String,
    },
    Barrier(mpsc::Sender<u64>),
    Flush(mpsc::Sender<Result<(), StoreError>>),
    Compact {
        keep_from_seq: u64,
        reply: mpsc::Sender<Result<u64, StoreError>>,
    },
}

/// Serialize the `"kind":..,"attrs":..` fragment exactly as serde_json
/// serializes those two fields inside an [`EventRecord`].
fn record_fragment(kind: &str, attrs: &[(String, String)]) -> String {
    let mut frag = String::with_capacity(32 + kind.len() + attrs.len() * 32);
    frag.push_str("\"kind\":");
    frag.push_str(&serde_json::to_string(kind).unwrap_or_default());
    frag.push_str(",\"attrs\":");
    frag.push_str(&serde_json::to_string(attrs).unwrap_or_default());
    frag
}

/// Build one record line (with trailing newline) in a single pass:
/// byte-identical to `serde_json::to_string(&EventRecord)` with the hash
/// computed over the same record serialized with `hash: ""` (the historical
/// [`EventRecord::compute_hash`] definition). Returns the hash.
fn build_line(seq: u64, ts_ms: u128, frag: &str, prev: &str, out: &mut Vec<u8>) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;
    let mut head = String::with_capacity(64 + frag.len() + prev.len());
    let _ = write!(head, "{{\"seq\":{seq},\"ts_ms\":{ts_ms},{frag},\"prev\":");
    head.push_str(&serde_json::to_string(prev).unwrap_or_default());
    head.push_str(",\"hash\":\"");
    let mut h = Sha256::new();
    h.update(head.as_bytes());
    h.update(b"\"}");
    let hash = hex::encode(h.finalize());
    out.extend_from_slice(head.as_bytes());
    out.extend_from_slice(hash.as_bytes());
    out.extend_from_slice(b"\"}\n");
    hash
}

/// Length in bytes of the line [`build_line`] would produce (hash is 64 hex).
fn line_len(seq: u64, ts_ms: u128, frag: &str, prev: &str) -> u64 {
    // {"seq":N,"ts_ms":T,FRAG,"prev":"P","hash":"H"}\n
    let digits = |mut v: u128| {
        let mut n = 1u64;
        while v >= 10 {
            v /= 10;
            n += 1;
        }
        n
    };
    7 + digits(seq as u128)
        + 9
        + digits(ts_ms)
        + 1
        + frag.len() as u64
        + 9
        + prev.len() as u64
        + 2
        + 8
        + 64
        + 3
}

enum Action {
    Barrier(mpsc::Sender<u64>),
    Flush(mpsc::Sender<Result<(), StoreError>>),
    Compact {
        keep_from_seq: u64,
        reply: mpsc::Sender<Result<u64, StoreError>>,
    },
}

struct CapturedErr {
    kind: ErrorKind,
    msg: String,
}

fn capture(e: &io::Error) -> CapturedErr {
    CapturedErr {
        kind: e.kind(),
        msg: e.to_string(),
    }
}

fn writer_stopped() -> StoreError {
    StoreError::Io(io::Error::new(
        ErrorKind::BrokenPipe,
        "event log writer stopped",
    ))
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
    seg_idx: u64,
    seg_bytes: u64,
    threshold: u64,
    seq: u64,
    head: String,
}

impl Writer {
    /// Append one record line for `frag` to `buf` and advance
    /// seq/head/segment size (single serialization, single hash).
    fn push_frag(&mut self, frag: &str, buf: &mut Vec<u8>) {
        let seq = self.seq + 1;
        let before = buf.len();
        let hash = build_line(seq, now_ms(), frag, &self.head, buf);
        self.seg_bytes += (buf.len() - before) as u64;
        self.seq = seq;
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
    /// — so the creation must already be on disk by then.
    fn rotate(&mut self, buf: &mut Vec<u8>) -> Result<(), CapturedErr> {
        if !buf.is_empty() {
            self.file.write_all(buf).map_err(|e| capture(&e))?;
            buf.clear();
        }
        self.file.sync_data().map_err(|e| capture(&e))?;
        self.seg_idx += 1;
        let path = segment_path(&self.base, self.seg_idx);
        self.file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|e| capture(&e))?;
        self.file.sync_all().map_err(|e| capture(&e))?;
        fsync_dir(&segment_parent_dir(&self.base)).map_err(|e| capture(&e))?;
        self.seg_bytes = 0;
        let prev_seg = self.seg_idx - 1;
        let attrs = vec![
            ("segment".into(), self.seg_idx.to_string()),
            ("prev_segment".into(), prev_seg.to_string()),
        ];
        self.push_frag(&record_fragment("log.rotate", &attrs), buf);
        Ok(())
    }

    fn compact(&mut self, keep_from_seq: u64) -> Result<u64, StoreError> {
        // Seal-side anchor durability first: the retained tail's first
        // `prev` points into a segment we are about to delete.
        self.file.sync_data()?;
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

fn classify(msg: Msg, appends: &mut Vec<String>, actions: &mut Vec<Action>) {
    match msg {
        Msg::Append { frag } => appends.push(frag),
        Msg::Barrier(tx) => actions.push(Action::Barrier(tx)),
        Msg::Flush(tx) => actions.push(Action::Flush(tx)),
        Msg::Compact {
            keep_from_seq,
            reply,
        } => actions.push(Action::Compact {
            keep_from_seq,
            reply,
        }),
    }
}

/// Upper bound on appends coalesced into one write syscall, so a sustained
/// flood cannot starve barriers/flushes queued behind it indefinitely.
const MAX_BATCH: usize = 4096;

fn run_writer(rx: mpsc::Receiver<Msg>, mut w: Writer) {
    let mut appends: Vec<String> = Vec::new();
    let mut actions: Vec<Action> = Vec::new();
    let mut buf: Vec<u8> = Vec::new();
    loop {
        let first = match rx.recv() {
            Ok(m) => m,
            Err(_) => break,
        };
        classify(first, &mut appends, &mut actions);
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
            w.process_batch(&mut appends, &mut buf);
        }
        for a in actions.drain(..) {
            match a {
                Action::Barrier(tx) => {
                    let _ = tx.send(w.seq);
                }
                Action::Flush(tx) => {
                    let r = w.file.sync_data().map_err(StoreError::from);
                    let _ = tx.send(r);
                }
                Action::Compact {
                    keep_from_seq,
                    reply,
                } => {
                    let r = w.compact(keep_from_seq);
                    let _ = reply.send(r);
                }
            }
        }
    }
    // Clean shutdown: channel closed and drained — one last fdatasync.
    let _ = w.file.sync_data();
}

impl Writer {
    /// Write a batch of fire-and-forget appends with one `write_all` (plus
    /// one per rotation). On failure the batch's records are lost — they are
    /// audit-only (CAS/manifest writes are the durability records) — and
    /// one line per failed batch is logged.
    fn process_batch(&mut self, frags: &mut Vec<String>, buf: &mut Vec<u8>) {
        buf.clear();
        let n = frags.len();
        let mut failure: Option<CapturedErr> = None;
        for frag in frags.drain(..) {
            // Rotation check uses the exact line length (computed without
            // serializing or hashing) BEFORE the record is built, so each
            // record is built exactly once against the correct `prev`.
            if self.seg_bytes > 0 {
                let len = line_len(self.seq + 1, now_ms(), &frag, &self.head);
                if self.seg_bytes + len > self.threshold {
                    if let Err(e) = self.rotate(buf) {
                        failure = Some(e);
                        break;
                    }
                }
            }
            self.push_frag(&frag, buf);
        }
        if failure.is_none() && !buf.is_empty() {
            if let Err(e) = self.file.write_all(buf) {
                failure = Some(capture(&e));
            }
        }
        buf.clear();
        if let Some(cap) = failure {
            frags.clear();
            eprintln!(
                "eventlog: writer batch failed ({:?}: {}); \
                 up to {n} fire-and-forget record(s) lost",
                cap.kind, cap.msg
            );
        }
    }
}

// ---------------------------------------------------------------------
// Segment layout helpers

fn segment_path(base: &Path, idx: u64) -> PathBuf {
    if idx == 0 {
        return base.to_path_buf();
    }
    let mut s = base.as_os_str().to_owned();
    s.push(format!(".seg-{idx}"));
    PathBuf::from(s)
}

fn segment_index(base: &Path, candidate: &Path) -> Option<u64> {
    let name = candidate.file_name()?.to_str()?;
    let base_name = base.file_name()?.to_str()?;
    if name == base_name {
        return Some(0);
    }
    let prefix = format!("{base_name}.seg-");
    name.strip_prefix(&prefix)?.parse::<u64>().ok()
}

/// All segment files for `base`, ordered by segment index. Segment 0 is
/// `base` itself. Gaps (from compaction) are fine and simply skipped.
fn discover_segments(base: &Path) -> Vec<(u64, PathBuf)> {
    let parent = base
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let rd = match fs::read_dir(parent) {
        Ok(r) => r,
        Err(e) if e.kind() == ErrorKind::NotFound => return Vec::new(),
        Err(_) => return Vec::new(),
    };
    let mut out: Vec<(u64, PathBuf)> = Vec::new();
    for entry in rd.flatten() {
        let p = entry.path();
        if p.is_file() {
            if let Some(idx) = segment_index(base, &p) {
                out.push((idx, p));
            }
        }
    }
    out.sort();
    out.dedup_by_key(|(idx, _)| *idx);
    out
}

fn segment_max_seq(path: &Path) -> Result<Option<u64>, StoreError> {
    let bytes = fs::read(path)?;
    let mut max: Option<u64> = None;
    for line in bytes.split(|b| *b == b'\n') {
        if line.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }
        let rec: EventRecord = serde_json::from_slice(line)?;
        max = Some(max.map_or(rec.seq, |m| m.max(rec.seq)));
    }
    Ok(max)
}

/// Replay outcome for one segment.
enum ReplayOutcome {
    /// Every byte parsed into a valid, chain-linked record.
    Clean,
    /// Torn tail of the LAST (active) segment: truncate at this offset.
    Torn(usize),
    /// Structural damage (unterminated tail or unparseable record) in a
    /// SEALED segment at this offset — the first byte that is not part of
    /// a valid, chain-linked record. Power-loss repair truncates here and
    /// discards every later segment (their chain anchor is gone).
    SealedDamage(usize),
}

/// Replay one segment's bytes into `(seq, head)`, verifying each record's
/// hash and (once a head exists) its chain link. With `allow_torn` (last
/// segment only) an unterminated or unparseable tail yields
/// [`ReplayOutcome::Torn`]. In a sealed segment the same structural damage
/// yields [`ReplayOutcome::SealedDamage`] (power-loss repair); hash/chain
/// violations on complete, well-formed records are always fatal errors —
/// that is tampering, not crash damage.
fn replay_segment(
    bytes: &[u8],
    seq: &mut u64,
    head: &mut Option<String>,
    allow_torn: bool,
) -> Result<ReplayOutcome, StoreError> {
    let mut pos = 0usize;
    while pos < bytes.len() {
        let Some(rel_end) = bytes[pos..].iter().position(|b| *b == b'\n') else {
            // no newline before EOF: the tail record never completed
            if allow_torn {
                return Ok(ReplayOutcome::Torn(pos));
            }
            return Ok(ReplayOutcome::SealedDamage(pos));
        };
        let line_end = pos + rel_end;
        let next_pos = line_end + 1;
        let line = &bytes[pos..line_end];
        if line.iter().all(|b| b.is_ascii_whitespace()) {
            pos = next_pos;
            continue;
        }
        match serde_json::from_slice::<EventRecord>(line) {
            Ok(rec) => {
                if rec.compute_hash() != rec.hash {
                    return Err(StoreError::Corrupt {
                        seq: rec.seq,
                        why: "record hash mismatch".into(),
                    });
                }
                if let Some(h) = &head {
                    if rec.prev != *h {
                        return Err(StoreError::Corrupt {
                            seq: rec.seq,
                            why: "chain broken".into(),
                        });
                    }
                }
                *head = Some(rec.hash.clone());
                *seq = rec.seq;
                pos = next_pos;
            }
            Err(e) => {
                if allow_torn {
                    if bytes[next_pos..].iter().all(|b| b.is_ascii_whitespace()) {
                        return Ok(ReplayOutcome::Torn(pos));
                    }
                    // garbage AFTER a bad line in the active segment is not
                    // a torn tail: keep the strict (fatal) behavior
                    return Err(e.into());
                }
                // unparseable record in a sealed segment: crash/garbage
                // damage (tampering produces well-formed records, caught by
                // the hash check above) — power-loss repair handles it
                return Ok(ReplayOutcome::SealedDamage(pos));
            }
        }
    }
    Ok(ReplayOutcome::Clean)
}

/// Read every record from disk (segments in order). The last segment may
/// end in a not-yet-complete line (a writer batch in flight past the
/// caller's barrier); that unterminated tail is skipped, never parsed.
fn read_all_records(base: &Path) -> Result<Vec<EventRecord>, StoreError> {
    let segs = discover_segments(base);
    let n = segs.len();
    let mut out: Vec<EventRecord> = Vec::new();
    for (i, (_, path)) in segs.iter().enumerate() {
        let is_last = i + 1 == n;
        let bytes = fs::read(path)?;
        let mut pos = 0usize;
        while pos < bytes.len() {
            let Some(rel_end) = bytes[pos..].iter().position(|b| *b == b'\n') else {
                if is_last {
                    break; // incomplete tail: not yet committed-visible
                }
                return Err(StoreError::Corrupt {
                    seq: out.last().map(|r: &EventRecord| r.seq + 1).unwrap_or(1),
                    why: "unterminated record in sealed segment".into(),
                });
            };
            let line_end = pos + rel_end;
            let next_pos = line_end + 1;
            let line = &bytes[pos..line_end];
            if !line.iter().all(|b| b.is_ascii_whitespace()) {
                match serde_json::from_slice::<EventRecord>(line) {
                    Ok(rec) => out.push(rec),
                    Err(e) => {
                        if is_last && bytes[next_pos..].iter().all(|b| b.is_ascii_whitespace()) {
                            // Torn tail from a crash mid-append that open()
                            // has not truncated yet in this process view:
                            // cannot happen via records() after a barrier on
                            // a live writer, but stay strict otherwise.
                            return Err(e.into());
                        }
                        return Err(e.into());
                    }
                }
            }
            pos = next_pos;
        }
    }
    Ok(out)
}

/// Exclusive maintenance lock on an event log (see
/// [`EventLog::lock_exclusive`]). Released on drop.
#[derive(Debug)]
pub struct LogGuard {
    _file: Option<fs::File>,
}

impl Drop for LogGuard {
    fn drop(&mut self) {
        // Explicit release: see `EventLog::lock_file` (fork safety).
        if let Some(f) = &self._file {
            let _ = f.unlock();
        }
    }
}

/// Verify hashes and the chain over `records` (anchored at the first
/// record's `prev`, as after compaction). Returns the record count.
fn verify_records(records: &[EventRecord]) -> Result<u64, StoreError> {
    let mut head: Option<&str> = None;
    for rec in records {
        if rec.compute_hash() != rec.hash {
            return Err(StoreError::Corrupt {
                seq: rec.seq,
                why: "record hash mismatch".into(),
            });
        }
        if let Some(h) = head {
            if rec.prev != h {
                return Err(StoreError::Corrupt {
                    seq: rec.seq,
                    why: "chain broken".into(),
                });
            }
        }
        head = Some(rec.hash.as_str());
    }
    Ok(records.len() as u64)
}

// ---------------------------------------------------------------------
// EventLog

/// Append-only, hash-chained event log stored as JSON lines, segmented at
/// 16 MiB. See module docs for the writer-thread and compaction design.
pub struct EventLog {
    /// Held for the log's lifetime: the exclusive `flock` on `path`.
    /// `Drop` releases it EXPLICITLY (`flock(LOCK_UN)`) after joining the
    /// writer: a child forked by this process (process-cell workers) holds
    /// a copy of this fd until its `exec`, and closing our copy alone would
    /// leave the lock held by that copy.
    lock_file: fs::File,
    path: PathBuf,
    tx: Option<mpsc::SyncSender<Msg>>,
    handle: Option<JoinHandle<()>>,
}

impl Drop for EventLog {
    fn drop(&mut self) {
        // Closing the channel lets the writer drain queued appends, do its
        // final fdatasync and exit; join so files are settled before the
        // caller proceeds (e.g. tests that rewrite the file right after).
        if let Some(tx) = self.tx.take() {
            drop(tx);
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        // Release the flock on the open file description itself, so a
        // forked child that has not exec'd yet cannot keep it alive.
        let _ = self.lock_file.unlock();
    }
}

impl EventLog {
    /// Open (or create) the log at `path`. An existing log is verified.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, StoreError> {
        Self::open_with_threshold(path.into(), SEGMENT_ROTATE_BYTES)
    }

    fn open_with_threshold(path: PathBuf, threshold: u64) -> Result<Self, StoreError> {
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
        let segs = discover_segments(&path);
        let mut seq = 0u64;
        let mut head: Option<String> = None;
        let (seg_idx, file) = if segs.is_empty() {
            let f = OpenOptions::new().create(true).append(true).open(&path)?;
            (0u64, f)
        } else {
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
                let bytes = fs::read(segpath)?;
                match replay_segment(&bytes, &mut seq, &mut head, pos + 1 == n)? {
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
                        fsync_dir(&segment_parent_dir(&path))?;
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
            let last_path = segment_path(&path, last_idx);
            let f = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&last_path)?;
            (last_idx, f)
        };
        let seg_bytes = file.metadata()?.len();
        let writer = Writer {
            base: path.clone(),
            file,
            seg_idx,
            seg_bytes,
            threshold,
            seq,
            head: head.unwrap_or_else(|| GENESIS.to_string()),
        };
        let (tx, rx) = mpsc::sync_channel::<Msg>(APPEND_QUEUE_CAPACITY);
        let handle = std::thread::Builder::new()
            .name("eventlog-writer".to_string())
            .spawn(move || run_writer(rx, writer))
            .map_err(StoreError::from)?;
        Ok(Self {
            lock_file,
            path,
            tx: Some(tx),
            handle: Some(handle),
        })
    }

    fn send(&self, msg: Msg) -> Result<(), StoreError> {
        let tx = self.tx.as_ref().ok_or_else(writer_stopped)?;
        tx.send(msg).map_err(|_| writer_stopped())
    }

    /// Barrier: every append enqueued before this call has been written by
    /// the writer thread when it returns. Yields the current head seq.
    fn barrier_seq(&self) -> Result<u64, StoreError> {
        let (tx, rx) = mpsc::channel();
        self.send(Msg::Barrier(tx))?;
        rx.recv().map_err(|_| writer_stopped())
    }

    /// Append an event, fire-and-forget: enqueue it for the writer thread
    /// and return immediately with a *provisional* record.
    ///
    /// The provisional record has `seq = 0`, `hash = ""` and `prev = ""`;
    /// its `kind`/`attrs` are cloned from the arguments and `ts_ms` is
    /// set to now. The real `seq`, `hash` and `prev` are assigned
    /// asynchronously by the writer thread and are NOT reflected in the
    /// returned value — read the committed record back via `records()`
    /// after a barrier (`flush()`/`records()`/`verify()`/`len()`), all of
    /// which wait until every previously enqueued append has been written.
    ///
    /// Backpressure: the writer queue is bounded (8192). When it is full
    /// the caller blocks in `send` until the writer has drained room — no
    /// forced flush/fdatasync barrier on the hot path.
    pub fn append(
        &self,
        kind: &str,
        attrs: Vec<(String, String)>,
    ) -> Result<EventRecord, StoreError> {
        let tx = self.tx.as_ref().ok_or_else(writer_stopped)?;
        let frag = record_fragment(kind, &attrs);
        tx.send(Msg::Append { frag })
            .map_err(|_| writer_stopped())?;
        Ok(EventRecord {
            seq: 0,
            ts_ms: now_ms(),
            kind: kind.to_string(),
            attrs,
            prev: String::new(),
            hash: String::new(),
        })
    }

    /// fdatasync the active segment (appends are otherwise only written to
    /// the OS, exactly as in the original mutex implementation).
    pub fn flush(&self) -> Result<(), StoreError> {
        let (tx, rx) = mpsc::channel();
        self.send(Msg::Flush(tx))?;
        rx.recv().map_err(|_| writer_stopped())?
    }

    /// Delete whole sealed segments whose records are all before
    /// `keep_from_seq`; returns the number of segments deleted. The active
    /// segment is never deleted. Events before the boundary are gone by
    /// design; afterwards `verify()` anchors its chain check at the first
    /// retained record's `prev` (see module docs).
    pub fn compact(&self, keep_from_seq: u64) -> Result<u64, StoreError> {
        let (tx, rx) = mpsc::channel();
        self.send(Msg::Compact {
            keep_from_seq,
            reply: tx,
        })?;
        rx.recv().map_err(|_| writer_stopped())?
    }

    /// Read every record in order.
    pub fn records(&self) -> Result<Vec<EventRecord>, StoreError> {
        self.barrier_seq()?;
        read_all_records(&self.path)
    }

    /// Verify the full chain. Ok(()) = intact. After compaction the chain
    /// check starts at the first retained record (its `prev` is accepted as
    /// the anchor, since its predecessor was compacted away).
    pub fn verify(&self) -> Result<(), StoreError> {
        self.barrier_seq()?;
        verify_records(&read_all_records(&self.path)?).map(|_| ())
    }

    /// Read every record of the log at `path` WITHOUT opening it for
    /// writing: no flock, no torn-tail truncation, no power-loss repair, no
    /// file creation. Safe to call while a host holds the log open (the
    /// reader sees a consistent prefix; a half-written final line is ignored
    /// exactly like an uncommitted torn tail). This is the entry point for
    /// inspection tooling (`sieve store verify|query`), which must never
    /// mutate or contend with a running host.
    pub fn read_records(path: impl AsRef<Path>) -> Result<Vec<EventRecord>, StoreError> {
        read_all_records(path.as_ref())
    }

    /// Read-only chain verification of the log at `path` (see
    /// [`EventLog::read_records`]); returns the number of records verified.
    pub fn verify_path(path: impl AsRef<Path>) -> Result<u64, StoreError> {
        verify_records(&read_all_records(path.as_ref())?)
    }

    /// Take the log's exclusive lock WITHOUT replaying or repairing it, as a
    /// maintenance barrier. While the returned guard lives no host (and no
    /// other maintenance tool) can open the log, and if a host already holds
    /// it this fails with [`StoreError::AlreadyOpen`]. Offline maintenance
    /// that shares the store with a host (GC, backup) must hold this guard:
    /// the in-process maintenance lock of [`crate::ContentStore`] does not
    /// span processes, the log flock does. A root with no log yet cannot be
    /// held by a host, so it yields an empty guard and is not created.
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

    /// Number of records.
    pub fn len(&self) -> Result<u64, StoreError> {
        self.barrier_seq()
    }

    /// Total bytes across all segment files (active plus sealed).
    /// Used by the host auto-compaction threshold check.
    pub fn total_bytes(&self) -> u64 {
        discover_segments(&self.path)
            .iter()
            .map(|(_, p)| fs::metadata(p).map(|m| m.len()).unwrap_or(0))
            .sum()
    }

    /// True when the log has no records.
    pub fn is_empty(&self) -> Result<bool, StoreError> {
        Ok(self.len()? == 0)
    }

    /// Project the log into Datalog facts for semantic queries.
    ///
    /// Fact shapes:
    /// - `create(seq, cell, template)`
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
                "turn.ok" => facts.push(Fact {
                    pred: "turn_ok".into(),
                    terms: vec![
                        seq,
                        Term::Sym(get("cell")),
                        Term::Sym(get("msg")),
                        Term::Int(get("us").parse::<i64>().unwrap_or(0)),
                    ],
                }),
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
                                    Term::Sym(cell.to_string()),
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A process-cell worker is forked while the log is open: between
    /// `fork` and `exec` it holds a copy of the lock fd (same open file
    /// description, so the same flock). Dropping the log must release the
    /// lock anyway, or an immediate reopen fails with "already open".
    /// A `dup` of the fd models that copy exactly.
    #[test]
    fn drop_releases_flock_even_if_a_forked_copy_of_the_fd_lives() {
        let dir = std::env::temp_dir().join(format!("sp-forkfd-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("events.jsonl");
        let log = EventLog::open(&path).unwrap();
        log.append("x", vec![]).unwrap();
        let child_copy = log.lock_file.try_clone().unwrap();
        drop(log);
        let reopened = EventLog::open(&path);
        assert!(
            reopened.is_ok(),
            "lock outlived the log via a duplicated fd: {:?}",
            reopened.err()
        );
        drop(child_copy);
        drop(reopened);
        // The maintenance guard follows the same rule.
        let guard = EventLog::lock_exclusive(&path).unwrap();
        let guard_copy = guard._file.as_ref().unwrap().try_clone().unwrap();
        drop(guard);
        assert!(EventLog::lock_exclusive(&path).is_ok());
        drop(guard_copy);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn chain_append_verify_and_tamper_detection() {
        let dir = std::env::temp_dir().join(format!("sp-log-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("events.jsonl");
        {
            let log = EventLog::open(&path).unwrap();
            log.append("cell.create", vec![("cell".into(), "counter".into())])
                .unwrap();
            log.append(
                "turn.ok",
                vec![
                    ("cell".into(), "counter".into()),
                    ("us".into(), "42".into()),
                ],
            )
            .unwrap();
            assert!(log.verify().is_ok());
            // Barrier before the direct file rewrite below: appends are
            // fire-and-forget, so make the queued writes land first.
            log.flush().unwrap();
        }
        // tamper: rewrite a line
        let data = fs::read_to_string(&path)
            .unwrap()
            .replace("counter", "hacked");
        fs::write(&path, data).unwrap();
        let log = EventLog::open(&path);
        assert!(log.is_err() || log.unwrap().verify().is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn facts_projection() {
        let dir = std::env::temp_dir().join(format!("sp-facts-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let log = EventLog::open(dir.join("e.jsonl")).unwrap();
        log.append(
            "cell.wake",
            vec![("cell".into(), "c1".into()), ("us".into(), "900".into())],
        )
        .unwrap();
        let facts = log.facts().unwrap();
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].pred, "wake");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn second_open_same_path_fails_until_first_dropped() {
        let dir = std::env::temp_dir().join(format!("sp-flock-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("e.jsonl");
        let log = EventLog::open(&path).unwrap();
        match EventLog::open(&path) {
            Err(StoreError::AlreadyOpen(opened)) => {
                assert!(
                    opened.contains("e.jsonl"),
                    "AlreadyOpen should name the path, got {opened}"
                );
            }
            Ok(_) => panic!("second open of the same path must fail while first is alive"),
            Err(e) => panic!("expected AlreadyOpen, got {e:?}"),
        }
        // The failed second open must not disturb the live log.
        log.append("cell.create", vec![("cell".into(), "c1".into())])
            .unwrap();
        assert!(log.verify().is_ok());
        drop(log);
        // Lock released on drop: reopening succeeds and replays the chain.
        let log = EventLog::open(&path).unwrap();
        assert_eq!(log.len().unwrap(), 1);
        assert!(log.verify().is_ok());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn open_truncates_torn_tail() {
        let dir = std::env::temp_dir().join(format!("sp-torn-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("e.jsonl");
        {
            let log = EventLog::open(&path).unwrap();
            log.append("cell.create", vec![("cell".into(), "c1".into())])
                .unwrap();
            log.append("cell.create", vec![("cell".into(), "c2".into())])
                .unwrap();
            // Barrier before manipulating the file directly below.
            log.flush().unwrap();
        }
        // Simulate SIGKILL mid-append: chop the last line in half.
        let data = fs::read(&path).unwrap();
        let last_nl = data.len() - 1;
        let prev_nl = data[..last_nl].iter().rposition(|b| *b == b'\n').unwrap();
        let cut = prev_nl + 1 + (last_nl - prev_nl) / 2;
        fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(cut as u64)
            .unwrap();
        // Reopen: torn tail discarded, chain to seq 1 intact, new appends valid.
        let log = EventLog::open(&path).unwrap();
        assert_eq!(log.len().unwrap(), 1);
        assert!(log.verify().is_ok());
        log.append("cell.create", vec![("cell".into(), "c3".into())])
            .unwrap();
        assert!(log.verify().is_ok());
        assert_eq!(log.len().unwrap(), 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rotation_chain_and_compaction() {
        let dir = std::env::temp_dir().join(format!("sp-rotate-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("e.jsonl");
        let last_seq;
        {
            let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
            for i in 0..40 {
                log.append(
                    "cell.create",
                    vec![
                        ("cell".into(), format!("c{i}")),
                        ("pad".into(), "x".repeat(100)),
                    ],
                )
                .unwrap();
            }
            // Barrier: appends are fire-and-forget, so wait for the writer
            // to land (and rotate) them before inspecting segment files.
            log.flush().unwrap();
            let segs = discover_segments(&path);
            assert!(segs.len() >= 3, "expected rotation, got {segs:?}");
            assert!(log.verify().is_ok());
            let recs = log.records().unwrap();
            assert_eq!(recs.len() as u64, log.len().unwrap());
            assert!(
                recs.iter().any(|r| r.kind == "log.rotate"),
                "rotation records must be in the chain"
            );
            last_seq = log.len().unwrap();
            // Keep only the tail (from the last seq): every sealed segment
            // is fully before it and must be deleted; the active one stays.
            let deleted = log.compact(last_seq).unwrap();
            assert!(deleted >= 1, "sealed segments compacted");
            let recs = log.records().unwrap();
            assert!(!recs.is_empty());
            assert!(recs[0].seq > 1, "head anchored within retained tail");
            assert!(log.verify().is_ok(), "verify anchors at retained head");
            log.append("cell.create", vec![("cell".into(), "after".into())])
                .unwrap();
            assert!(log.verify().is_ok());
        }
        // Reopen: remaining segments replay (first prev = compacted-away
        // predecessor) and a torn tail on the last segment still truncates.
        let log = EventLog::open(&path).unwrap();
        assert!(log.verify().is_ok());
        let len_before = log.len().unwrap();
        drop(log);
        let segs = discover_segments(&path);
        let last_path = segs.last().unwrap().1.clone();
        {
            let mut f = OpenOptions::new().append(true).open(&last_path).unwrap();
            f.write_all(b"{\"seq\":9999,\"kind\":\"torn").unwrap();
        }
        let log = EventLog::open(&path).unwrap();
        assert_eq!(log.len().unwrap(), len_before);
        assert!(log.verify().is_ok());
        let _ = fs::remove_dir_all(&dir);
    }

    // -----------------------------------------------------------------
    // Directory durability (segment creation / rotation / compaction)

    #[test]
    fn rotation_durability_dir_synced_before_ack_and_reopen_clean() {
        let dir = std::env::temp_dir().join(format!("sp-rotdur-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("e.jsonl");
        let written: Vec<(u64, String, String)>;
        {
            let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
            // Fresh path: the lock open above created segment 0; open must
            // have made that creation durable (file sync_all + dir fsync).
            assert!(
                dir_sync_count(&dir) >= 1,
                "creating the active segment must fsync its parent directory"
            );
            let before = dir_sync_count(&dir);
            for i in 0..60 {
                log.append(
                    "cell.create",
                    vec![
                        ("cell".into(), format!("c{i}")),
                        ("pad".into(), "x".repeat(120)),
                    ],
                )
                .unwrap();
            }
            log.flush().unwrap();
            let segs = discover_segments(&path);
            assert!(segs.len() >= 3, "expected rotation, got {segs:?}");
            // Exactly one dir fsync per rotation (per-path counting makes
            // this exact even with other tests running in parallel).
            assert_eq!(
                dir_sync_count(&dir) - before,
                segs.len() - 1,
                "every rotation must fsync the segment directory"
            );
            let recs = log.records().unwrap();
            assert!(recs.iter().any(|r| r.kind == "log.rotate"));
            assert!(log.verify().is_ok());
            written = recs
                .iter()
                .map(|r| (r.seq, r.hash.clone(), r.prev.clone()))
                .collect();
        }
        // Fresh EventLog on the same path: all records present, chain OK.
        let log = EventLog::open(&path).unwrap();
        assert_eq!(log.len().unwrap(), written.len() as u64);
        let read_back: Vec<(u64, String, String)> = log
            .records()
            .unwrap()
            .iter()
            .map(|r| (r.seq, r.hash.clone(), r.prev.clone()))
            .collect();
        assert_eq!(read_back, written, "all records must survive reopen");
        assert!(log.verify().is_ok());
        // Reopening an existing log creates and rotates nothing: no dir syncs.
        let before = dir_sync_count(&dir);
        drop(log);
        let log = EventLog::open(&path).unwrap();
        assert!(log.verify().is_ok());
        assert_eq!(
            dir_sync_count(&dir),
            before,
            "reopening an existing log must not dir-sync"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// Simulated power loss: a lying device dropped every block of one
    /// sealed segment while its directory entry survived. `open()` must
    /// roll the log back to its last consistent prefix (records kept are
    /// contiguous from seq 1; the chain verifies) instead of refusing to
    /// open — the standard WAL recovery contract.
    #[test]
    fn power_loss_zeroed_sealed_segment_recovers_to_consistent_prefix() {
        let dir = std::env::temp_dir().join(format!("sp-plzero-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("e.jsonl");
        // total records on disk before the simulated loss (appends plus
        // the log.rotate records each rotation adds)
        let total_before;
        {
            let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
            for i in 0..80 {
                log.append(
                    "cell.create",
                    vec![
                        ("cell".into(), format!("c{i}")),
                        ("pad".into(), "x".repeat(120)),
                    ],
                )
                .unwrap();
            }
            log.flush().unwrap();
            total_before = log.records().unwrap().len();
        }
        // zero out a sealed (non-active) segment: every data block dropped
        let segs = discover_segments(&path);
        let (_, damaged) = &segs[segs.len() - 2];
        fs::write(damaged, vec![0u8; 64 * 1024]).unwrap();
        let log = EventLog::open_with_threshold(path.clone(), 2048)
            .expect("zeroed sealed segment must power-loss-repair, not fail open");
        log.verify().expect("repaired log must verify");
        let recs = log.records().expect("records readable after repair");
        assert!(!recs.is_empty(), "prefix records survive");
        for (w, r) in recs.iter().enumerate() {
            assert_eq!(r.seq, (w + 1) as u64, "records contiguous from seq 1");
        }
        assert!(
            recs.len() < total_before,
            "repair must stop at the damaged segment (kept {}, had {total_before})",
            recs.len()
        );
        // the repaired log accepts and replays new appends
        log.append("post.repair", vec![("ok".into(), "1".into())])
            .unwrap();
        log.flush().unwrap();
        log.verify().unwrap();
    }

    /// Simulated power loss: the last partially-written record of a sealed
    /// segment was dropped mid-line. Same recovery contract as zeroing.
    #[test]
    fn power_loss_torn_sealed_tail_recovers_to_consistent_prefix() {
        let dir = std::env::temp_dir().join(format!("sp-pltorn-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("e.jsonl");
        let total_before;
        {
            let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
            for i in 0..80 {
                log.append(
                    "cell.create",
                    vec![
                        ("cell".into(), format!("c{i}")),
                        ("pad".into(), "x".repeat(120)),
                    ],
                )
                .unwrap();
            }
            log.flush().unwrap();
            total_before = log.records().unwrap().len();
        }
        // cut a sealed segment mid-record (drop its last 64 bytes)
        let segs = discover_segments(&path);
        let (_, damaged) = &segs[segs.len() - 2];
        let mut bytes = fs::read(damaged).unwrap();
        let cut = bytes.len().saturating_sub(64);
        bytes.truncate(cut);
        fs::write(damaged, &bytes).unwrap();
        let log = EventLog::open_with_threshold(path.clone(), 2048)
            .expect("torn sealed tail must power-loss-repair, not fail open");
        log.verify().expect("repaired log must verify");
        let recs = log.records().unwrap();
        for (w, r) in recs.iter().enumerate() {
            assert_eq!(r.seq, (w + 1) as u64);
        }
        assert!(recs.len() < total_before);
    }

    /// Deliberate tampering (a complete, well-formed record with a wrong
    /// hash) must remain FATAL: power-loss repair never papers over a
    /// valid-looking record that fails verification.
    #[test]
    fn tampered_complete_record_in_sealed_segment_stays_fatal() {
        let dir = std::env::temp_dir().join(format!("sp-pltamper-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("e.jsonl");
        {
            let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
            for i in 0..80 {
                log.append(
                    "cell.create",
                    vec![
                        ("cell".into(), format!("c{i}")),
                        ("pad".into(), "x".repeat(120)),
                    ],
                )
                .unwrap();
            }
            log.flush().unwrap();
        }
        let segs = discover_segments(&path);
        let (_, damaged) = &segs[segs.len() - 2];
        let mut bytes = fs::read(damaged).unwrap();
        // rewrite the head hex of the FIRST record's hash field: still
        // well-formed JSON, but the hash no longer matches
        let mark = b"\"hash\":\"";
        let hp = bytes
            .windows(mark.len())
            .position(|w| w == mark)
            .expect("hash field present");
        let start = hp + mark.len();
        // Flip the digit to a DIFFERENT hex digit. (Forcing it to '0' made
        // this test a no-op ~1 run in 256, whenever the timestamp-dependent
        // hash already started with "00".)
        bytes[start] = if bytes[start] == b'0' { b'1' } else { b'0' };
        fs::write(damaged, &bytes).unwrap();
        assert!(
            EventLog::open_with_threshold(path.clone(), 2048).is_err(),
            "hash-mismatched complete record must stay fatal"
        );
    }

    #[test]
    fn compaction_unlinks_dir_fsynced_and_fresh_reopen_clean() {
        let dir = std::env::temp_dir().join(format!("sp-compdur-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("e.jsonl");
        let sealed_paths: Vec<PathBuf>;
        let kept: Vec<(u64, String)>;
        {
            let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
            for i in 0..40 {
                log.append(
                    "cell.create",
                    vec![
                        ("cell".into(), format!("c{i}")),
                        ("pad".into(), "x".repeat(120)),
                    ],
                )
                .unwrap();
            }
            log.flush().unwrap();
            let total = log.len().unwrap();
            let segs = discover_segments(&path);
            assert!(segs.len() >= 3, "need multiple segments, got {segs:?}");
            let active_idx = segs.last().unwrap().0;
            sealed_paths = segs
                .into_iter()
                .filter(|(idx, _)| *idx != active_idx)
                .map(|(_, p)| p)
                .collect();
            assert!(!sealed_paths.is_empty(), "expected sealed segments");
            let before = dir_sync_count(&dir);
            // keep_from_seq = last seq: every sealed segment is entirely
            // before it and must be deleted.
            let deleted = log.compact(total).unwrap();
            assert_eq!(deleted as usize, sealed_paths.len());
            assert!(
                dir_sync_count(&dir) > before,
                "compaction must fsync the segment directory after unlinks"
            );
            for p in &sealed_paths {
                assert!(!p.exists(), "compacted segment {p:?} must be gone");
            }
            let recs = log.records().unwrap();
            assert!(!recs.is_empty());
            assert!(recs[0].seq > 1, "head anchored within retained tail");
            assert!(log.verify().is_ok());
            kept = recs.iter().map(|r| (r.seq, r.hash.clone())).collect();
        }
        // Fresh EventLog on the same path: verify passes and records()
        // returns exactly the kept records — no resurrected segments.
        let log = EventLog::open(&path).unwrap();
        assert!(log.verify().is_ok());
        let read_back: Vec<(u64, String)> = log
            .records()
            .unwrap()
            .iter()
            .map(|r| (r.seq, r.hash.clone()))
            .collect();
        assert_eq!(read_back, kept, "only the kept records must survive");
        for p in &sealed_paths {
            if *p == path {
                // Segment 0 is the base path, which doubles as the flock
                // file: `open` re-creates it as an EMPTY file when it was
                // compacted away. That carries no records and resurrects
                // nothing (replay anchors at the first retained record).
                let len = fs::metadata(p).map(|m| m.len()).unwrap_or(u64::MAX);
                assert_eq!(len, 0, "re-created base path must be empty");
            } else {
                assert!(!p.exists(), "compacted segment {p:?} must stay deleted");
            }
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn fsync_dir_helper_effect_and_counting() {
        let dir = std::env::temp_dir().join(format!("sp-dirsync-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let before = dir_sync_count(&dir);
        fsync_dir(&dir).unwrap();
        assert_eq!(dir_sync_count(&dir), before + 1);
        // Effect: a file created inside stays after the dir is synced and
        // the handle dropped.
        let file = dir.join("entry.jsonl");
        fs::write(&file, b"x").unwrap();
        fsync_dir(&dir).unwrap();
        assert_eq!(dir_sync_count(&dir), before + 2);
        assert!(file.exists());
        // Missing directory: error, not panic.
        assert!(fsync_dir(&dir.join("missing")).is_err());
        // create_dir_durable: fresh nested dirs are created and their
        // entries fsynced (one fsync of `dir` for entry "a", one of "a"
        // for entry "b"); an existing dir is a no-op.
        let nested = dir.join("a").join("b");
        create_dir_durable(&nested).unwrap();
        assert!(nested.is_dir());
        assert_eq!(dir_sync_count(&dir), before + 3);
        create_dir_durable(&nested).unwrap();
        assert_eq!(dir_sync_count(&dir), before + 3, "no-op must not dir-sync");
        let _ = fs::remove_dir_all(&dir);
    }

    // ---- read-only access + maintenance barrier ------------------------

    #[test]
    fn read_only_reader_works_while_a_host_holds_the_log_open() {
        let dir = std::env::temp_dir().join(format!("sp-ro-open-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("events.jsonl");
        let log = EventLog::open(&path).unwrap();
        for i in 0..5 {
            log.append("turn.ok", vec![("cell".into(), format!("c{i}"))])
                .unwrap();
        }
        log.flush().unwrap();
        // The live log still holds the flock; the read-only paths must not care.
        assert!(matches!(
            EventLog::open(&path),
            Err(StoreError::AlreadyOpen(_))
        ));
        let recs = EventLog::read_records(&path).unwrap();
        assert_eq!(recs.len(), 5);
        assert_eq!(EventLog::verify_path(&path).unwrap(), 5);
        assert_eq!(facts_from_records(&recs).len(), 5);
        // ...and the live log is undisturbed.
        log.append("turn.ok", vec![("cell".into(), "c5".into())])
            .unwrap();
        assert_eq!(log.len().unwrap(), 6);
        drop(log);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_only_reader_never_repairs_a_torn_tail() {
        let dir = std::env::temp_dir().join(format!("sp-ro-torn-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("events.jsonl");
        {
            let log = EventLog::open(&path).unwrap();
            log.append("cell.create", vec![("cell".into(), "a".into())])
                .unwrap();
            log.flush().unwrap();
        }
        let before = fs::read(&path).unwrap();
        let mut torn = before.clone();
        torn.extend_from_slice(b"{\"seq\":2,\"ts_ms\":0,\"kind\":\"tu"); // no newline
        fs::write(&path, &torn).unwrap();
        assert_eq!(EventLog::verify_path(&path).unwrap(), 1);
        assert_eq!(
            fs::read(&path).unwrap(),
            torn,
            "read-only verification must not truncate or rewrite the log"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_only_verify_detects_tampering() {
        let dir = std::env::temp_dir().join(format!("sp-ro-tamper-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("events.jsonl");
        {
            let log = EventLog::open(&path).unwrap();
            log.append("cell.create", vec![("cell".into(), "honest".into())])
                .unwrap();
            log.append("turn.ok", vec![("cell".into(), "honest".into())])
                .unwrap();
            log.flush().unwrap();
        }
        let data = fs::read_to_string(&path)
            .unwrap()
            .replace("honest", "forged");
        fs::write(&path, data).unwrap();
        assert!(EventLog::verify_path(&path).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn lock_exclusive_excludes_hosts_and_other_maintenance() {
        let dir = std::env::temp_dir().join(format!("sp-lockx-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("events.jsonl");

        // No log yet: nothing can hold it, the guard is empty and creates nothing.
        fs::create_dir_all(&dir).unwrap();
        let g = EventLog::lock_exclusive(&path).unwrap();
        assert!(!path.exists());
        drop(g);

        // A running host (open log) blocks maintenance.
        let log = EventLog::open(&path).unwrap();
        assert!(matches!(
            EventLog::lock_exclusive(&path),
            Err(StoreError::AlreadyOpen(_))
        ));
        drop(log);

        // With the host gone, maintenance gets the barrier, and while it
        // holds it no host can start and no second maintenance tool can run.
        let g = EventLog::lock_exclusive(&path).unwrap();
        assert!(matches!(
            EventLog::open(&path),
            Err(StoreError::AlreadyOpen(_))
        ));
        assert!(matches!(
            EventLog::lock_exclusive(&path),
            Err(StoreError::AlreadyOpen(_))
        ));
        drop(g);
        assert!(EventLog::open(&path).is_ok());
        let _ = fs::remove_dir_all(&dir);
    }

    // ---- single-pass builder == historical format ----------------------

    /// The pre-optimization record construction (serde of the whole
    /// record, hash over the record with `hash: ""`), kept verbatim as the
    /// reference the single-pass builder must match byte for byte.
    fn legacy_line(
        seq: u64,
        ts_ms: u128,
        kind: &str,
        attrs: Vec<(String, String)>,
        prev: &str,
    ) -> (String, String) {
        let mut rec = EventRecord {
            seq,
            ts_ms,
            kind: kind.to_string(),
            attrs,
            prev: prev.to_string(),
            hash: String::new(),
        };
        rec.hash = rec.compute_hash();
        (serde_json::to_string(&rec).unwrap() + "\n", rec.hash)
    }

    #[test]
    fn single_pass_builder_is_byte_identical_to_legacy_format() {
        let cases: Vec<(&str, Vec<(String, String)>)> = vec![
            ("cell.create", vec![("cell".into(), "counter".into())]),
            ("turn.ok", vec![]),
            (
                "we\"ird\\kind\n",
                vec![
                    ("ünï\u{1F600}".into(), "tab\tquote\"nl\nctl\u{1}".into()),
                    ("".into(), "".into()),
                ],
            ),
        ];
        let mut prev = GENESIS.to_string();
        for (i, (kind, attrs)) in cases.into_iter().enumerate() {
            let seq = i as u64 + 1;
            let ts = 1_700_000_000_000u128 + i as u128;
            let (want, want_hash) = legacy_line(seq, ts, kind, attrs.clone(), &prev);
            let mut got = Vec::new();
            let hash = build_line(seq, ts, &record_fragment(kind, &attrs), &prev, &mut got);
            assert_eq!(String::from_utf8(got).unwrap(), want);
            assert_eq!(hash, want_hash);
            assert_eq!(
                line_len(seq, ts, &record_fragment(kind, &attrs), &prev),
                want.len() as u64
            );
            prev = hash;
        }
        // Golden hash pins the on-disk format against accidental change.
        let mut out = Vec::new();
        let h = build_line(
            1,
            1_700_000_000_000,
            &record_fragment("cell.create", &[("cell".into(), "counter".into())]),
            GENESIS,
            &mut out,
        );
        assert_eq!(
            h,
            legacy_line(
                1,
                1_700_000_000_000,
                "cell.create",
                vec![("cell".into(), "counter".into())],
                GENESIS
            )
            .1
        );
        assert_eq!(h, GOLDEN_HASH);
    }

    const GOLDEN_HASH: &str = "9ddd208b843f1552da485fc01b6077c812346b956256a5003a23b6ddb9d89a33";

    /// A log written by the OLD code path (legacy whole-record serde) opens,
    /// verifies, and accepts new single-pass appends that chain onto it.
    #[test]
    fn legacy_written_log_verifies_and_extends() {
        let dir = std::env::temp_dir().join(format!("sp-legacy-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("e.jsonl");
        let mut prev = GENESIS.to_string();
        let mut data = String::new();
        for i in 1..=50u64 {
            let (line, h) = legacy_line(
                i,
                1_600_000_000_000 + i as u128,
                "turn.ok",
                vec![
                    ("cell".into(), format!("c{i}")),
                    ("note".into(), "é\"\\".into()),
                ],
                &prev,
            );
            data.push_str(&line);
            prev = h;
        }
        fs::write(&path, &data).unwrap();
        assert_eq!(EventLog::verify_path(&path).unwrap(), 50);
        let log = EventLog::open(&path).unwrap();
        assert_eq!(log.len().unwrap(), 50);
        for i in 0..10 {
            log.append("cell.wake", vec![("cell".into(), format!("n{i}"))])
                .unwrap();
        }
        log.verify().unwrap();
        let recs = log.records().unwrap();
        assert_eq!(recs.len(), 60);
        assert_eq!(recs[50].prev, prev, "new record chains onto legacy head");
        drop(log);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_senders_full_queue_no_loss() {
        let dir = std::env::temp_dir().join(format!("sp-conc-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let log = std::sync::Arc::new(
            EventLog::open_with_threshold(dir.join("e.jsonl"), 64 * 1024).unwrap(),
        );
        let mut hs = Vec::new();
        for t in 0..4 {
            let log = log.clone();
            hs.push(std::thread::spawn(move || {
                for i in 0..5000 {
                    log.append(
                        "x",
                        vec![("t".into(), t.to_string()), ("i".into(), i.to_string())],
                    )
                    .unwrap();
                }
            }));
        }
        for h in hs {
            h.join().unwrap();
        }
        log.verify().unwrap();
        let recs = log.records().unwrap();
        assert_eq!(recs.iter().filter(|r| r.kind == "x").count(), 20_000);
        for (w, r) in recs.iter().enumerate() {
            assert_eq!(r.seq, w as u64 + 1);
        }
        let _ = fs::remove_dir_all(&dir);
    }
}
