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
//! Sealed-segment compression: the active segment stays plain and
//! appendable. The code can replace a sealed segment with a durable
//! temp file plus rename into a zstd-compressed form behind
//! [`crate::compress::SEGMENT_MAGIC`], but this is currently not wired
//! into event log configuration (default off). Readers still detect the
//! magic per segment, so compressed sealed segments and legacy plain
//! segments read transparently in any mix. A sealed segment that no
//! longer compresses smaller stays plain. Damage to a compressed sealed
//! segment is segment-granular: it cannot be decoded partly, so
//! power-loss repair rolls back to the start of that segment (plain
//! segments still repair to their last valid record). Segment 0 is never
//! compressed because it is the flock anchor. The rotation threshold is
//! measured on the plain active segment; sealed segments count at their
//! on-disk (compressed) size in accounting such as [`EventLog::total_bytes`].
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
use crate::compress::{compress_segment, decompress_segment, is_compressed_segment};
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
// Record encoding
//
// Records written by this version are binary (format 2):
//
//   0xB1 | len: u32 LE | seq: u64 LE | ts_ms: u64 LE | frag | prev: [u8; 32]
//        | hash: [u8; 32] | b'\n'
//
// `len` counts `seq..=prev`; `frag` is `kind_len: u16 | kind | n: u16 |
// (k_len: u32 | k | v_len: u32 | v)*` (UTF-8). `hash = SHA-256(0xB1 | len |
// seq..=prev)`: one hash over the bytes as written, no JSON, no hex. The
// trailing newline keeps records visually separated and gives the framing
// a terminator to check.
//
// Format 1 (every log written before) is one JSON object per line, hashed
// over its JSON with `hash: ""`. Both formats can follow each other in
// one segment (an old log keeps growing in format 2): readers tell them
// apart by the first byte (0xB1 never starts a JSON line) and a record of
// either format may chain onto one of the other (hashes are compared as
// bytes; the API exposes them as hex, as before). The first byte also
// separates the two hash preimages ('{' vs 0xB1).

const BIN_MARK: u8 = 0xB1;
/// Bytes of a format-2 record around its frag: mark, len, seq, ts, prev,
/// hash, newline.
const BIN_OVERHEAD: u64 = 1 + 4 + 8 + 8 + 32 + 32 + 1;
const GENESIS_RAW: [u8; 32] = [0u8; 32];

/// Encode the `kind` + `attrs` part of a format-2 record (sender side).
fn record_fragment(kind: &str, attrs: &[(String, String)]) -> Vec<u8> {
    let mut n = 2 + kind.len() + 2;
    for (k, v) in attrs {
        n += 8 + k.len() + v.len();
    }
    let mut f = Vec::with_capacity(n);
    let kb = &kind.as_bytes()[..kind.len().min(u16::MAX as usize)];
    f.extend_from_slice(&(kb.len() as u16).to_le_bytes());
    f.extend_from_slice(kb);
    let na = attrs.len().min(u16::MAX as usize);
    f.extend_from_slice(&(na as u16).to_le_bytes());
    for (k, v) in &attrs[..na] {
        f.extend_from_slice(&(k.len() as u32).to_le_bytes());
        f.extend_from_slice(k.as_bytes());
        f.extend_from_slice(&(v.len() as u32).to_le_bytes());
        f.extend_from_slice(v.as_bytes());
    }
    f
}

/// Append one format-2 record to `out`; returns its hash.
fn build_record(
    seq: u64,
    ts_ms: u128,
    frag: &[u8],
    prev: &[u8; 32],
    out: &mut Vec<u8>,
) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let start = out.len();
    let len = (8 + 8 + frag.len() + 32) as u32;
    out.push(BIN_MARK);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&(ts_ms.min(u64::MAX as u128) as u64).to_le_bytes());
    out.extend_from_slice(frag);
    out.extend_from_slice(prev);
    let hash: [u8; 32] = Sha256::digest(&out[start..]).into();
    out.extend_from_slice(&hash);
    out.push(b'\n');
    hash
}

/// Length in bytes of the record [`build_record`] produces for `frag`.
fn record_len(frag_len: usize) -> u64 {
    BIN_OVERHEAD + frag_len as u64
}

fn hex32(s: &str) -> Option<[u8; 32]> {
    let v = hex::decode(s).ok()?;
    v.try_into().ok()
}

/// One framed record found in a segment.
enum Frame<'a> {
    /// Format 1: one JSON line (without its newline).
    Json(&'a [u8]),
    /// Format 2: the whole record without its newline.
    Bin(&'a [u8]),
    /// Blank line (whitespace only).
    Blank,
}

/// Next frame at `pos`: `Ok(Some((frame, next_pos)))`; `Ok(None)` = the
/// record is not complete before EOF (unterminated tail); `Err(())` = a
/// format-2 header whose terminator is missing (structural damage).
#[allow(clippy::result_unit_err)]
fn next_frame(bytes: &[u8], pos: usize) -> Result<Option<(Frame<'_>, usize)>, ()> {
    if bytes[pos] == BIN_MARK {
        if bytes.len() - pos < 5 {
            return Ok(None);
        }
        let len = u32::from_le_bytes(bytes[pos + 1..pos + 5].try_into().unwrap()) as usize;
        if len < 8 + 8 + 4 + 32 {
            return Err(());
        }
        let end = pos + 5 + len + 32; // exclusive, the newline's offset
        if end >= bytes.len() {
            return Ok(None);
        }
        if bytes[end] != b'\n' {
            return Err(());
        }
        return Ok(Some((Frame::Bin(&bytes[pos..end]), end + 1)));
    }
    let Some(rel_end) = bytes[pos..].iter().position(|b| *b == b'\n') else {
        return Ok(None);
    };
    let line = &bytes[pos..pos + rel_end];
    let next = pos + rel_end + 1;
    if line.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(Some((Frame::Blank, next)));
    }
    Ok(Some((Frame::Json(line), next)))
}

/// Decode a format-2 record. `None` = structurally invalid.
fn decode_bin(rec: &[u8]) -> Option<(EventRecord, [u8; 32], [u8; 32])> {
    let len = u32::from_le_bytes(rec.get(1..5)?.try_into().ok()?) as usize;
    let body = rec.get(5..5 + len)?;
    let stored: [u8; 32] = rec.get(5 + len..5 + len + 32)?.try_into().ok()?;
    let seq = u64::from_le_bytes(body.get(0..8)?.try_into().ok()?);
    let ts = u64::from_le_bytes(body.get(8..16)?.try_into().ok()?);
    let prev: [u8; 32] = body.get(len - 32..len)?.try_into().ok()?;
    let mut f = body.get(16..len - 32)?;
    let mut take = |n: usize| -> Option<&[u8]> {
        let (a, b) = (f.get(..n)?, f.get(n..)?);
        f = b;
        Some(a)
    };
    let kl = u16::from_le_bytes(take(2)?.try_into().ok()?) as usize;
    let kind = std::str::from_utf8(take(kl)?).ok()?.to_string();
    let na = u16::from_le_bytes(take(2)?.try_into().ok()?) as usize;
    let mut attrs = Vec::with_capacity(na);
    for _ in 0..na {
        let l = u32::from_le_bytes(take(4)?.try_into().ok()?) as usize;
        let k = std::str::from_utf8(take(l)?).ok()?.to_string();
        let l = u32::from_le_bytes(take(4)?.try_into().ok()?) as usize;
        let v = std::str::from_utf8(take(l)?).ok()?.to_string();
        attrs.push((k, v));
    }
    if !f.is_empty() {
        return None;
    }
    Some((
        EventRecord {
            seq,
            ts_ms: ts as u128,
            kind,
            attrs,
            prev: hex::encode(prev),
            hash: hex::encode(stored),
        },
        prev,
        stored,
    ))
}

/// Hash of a format-2 record as written (`rec` without its newline).
fn bin_hash(rec: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(&rec[..rec.len() - 32]).into()
}

/// A decoded record of either format with its hash check result.
struct Parsed {
    rec: EventRecord,
    prev: [u8; 32],
    hash: [u8; 32],
    hash_ok: bool,
}

/// Parse a frame; `None` = unparseable (crash damage, not tampering).
fn parse_frame(fr: &Frame<'_>) -> Option<Parsed> {
    match fr {
        Frame::Blank => None,
        Frame::Bin(b) => {
            let (rec, prev, hash) = decode_bin(b)?;
            Some(Parsed {
                hash_ok: bin_hash(b) == hash,
                rec,
                prev,
                hash,
            })
        }
        Frame::Json(l) => {
            let rec: EventRecord = serde_json::from_slice(l).ok()?;
            let hash_ok = rec.compute_hash() == rec.hash;
            let prev = hex32(&rec.prev).unwrap_or([0xFF; 32]);
            let hash = hex32(&rec.hash).unwrap_or([0xFE; 32]);
            Some(Parsed {
                rec,
                prev,
                hash,
                hash_ok,
            })
        }
    }
}

/// Recompute a record's hash under its own format and compare (used on
/// records already decoded, where the format is not kept): format 2 is
/// re-encoded from the fields (canonical), format 1 re-serialized.
fn record_hash_ok(rec: &EventRecord) -> bool {
    if let (Some(prev), Some(h)) = (hex32(&rec.prev), hex32(&rec.hash)) {
        let mut buf = Vec::with_capacity(128);
        let got = build_record(
            rec.seq,
            rec.ts_ms,
            &record_fragment(&rec.kind, &rec.attrs),
            &prev,
            &mut buf,
        );
        if got == h {
            return true;
        }
    }
    rec.compute_hash() == rec.hash
}

enum Action {
    AddShard(Box<Writer>, mpsc::Sender<usize>),
    Barrier(mpsc::Sender<u64>),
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
    /// Shared with the fsync coordinator: the active segment's fd and the
    /// "written since last sync" flag.
    sync: Arc<ShardSync>,
    seg_idx: u64,
    seg_bytes: u64,
    threshold: u64,
    /// Seal segments with compression (see module docs).
    compress_sealed: bool,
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
        if self
            .sync
            .fault_writes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .is_ok()
        {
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
    /// segment is created, so this same directory fsync also makes the
    /// rename durable before rotation returns.
    fn rotate(&mut self, buf: &mut Vec<u8>, seq: u64) -> Result<(), CapturedErr> {
        if !buf.is_empty() {
            self.write_out(buf).map_err(|e| capture(&e))?;
            buf.clear();
        }
        self.sync_data_checked().map_err(|e| capture(&e))?;
        // The sealed segment is durable up to its last byte.
        self.sync.mark_synced((self.seg_idx, self.seg_bytes));
        // Best-effort seal compression: a failure leaves the plain
        // segment sealed and rotation continues (never lose records
        // to an optimization). No directory fsync here: the rename is
        // covered by the rotation fsync after the new segment opens.
        if self.compress_sealed {
            if let Err(e) = self.compress_sealed_segment() {
                eprintln!(
                    "eventlog: sealing segment {} uncompressed ({:?}: {}); \
                     rotation continues with the plain segment",
                    self.seg_idx, e.kind, e.msg
                );
            }
        }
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
        let attrs = vec![
            ("segment".into(), self.seg_idx.to_string()),
            ("prev_segment".into(), prev_seg.to_string()),
        ];
        self.push_frag(seq, &record_fragment("log.rotate", &attrs), buf);
        Ok(())
    }

    /// Replace the just-sealed (already fdatasynced) segment file with
    /// its compressed form, via a synced temp file renamed over it.
    /// Segments that would not shrink, empty segments and segments
    /// already compressed are left untouched. The rename is made
    /// durable by the caller's rotation directory fsync, completing
    /// before any record in the new segment is acknowledged.
    fn compress_sealed_segment(&self) -> Result<(), CapturedErr> {
        let path = segment_path(&self.base, self.seg_idx);
        let plain = fs::read(&path).map_err(|e| capture(&e))?;
        if plain.is_empty() || is_compressed_segment(&plain) {
            return Ok(());
        }
        let compressed = compress_segment(&plain);
        if compressed.len() >= plain.len() {
            return Ok(());
        }
        // Segment 0 is the flock anchor for the host log; renaming a temp
        // file over it would move the lock to a stale inode. Never compress it.
        if self.seg_idx == 0 {
            return Ok(());
        }
        let mut tmp_os = path.as_os_str().to_owned();
        tmp_os.push(".zst-tmp");
        let tmp = PathBuf::from(tmp_os);
        let mut tmp_file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)
            .map_err(|e| capture(&e))?;
        tmp_file.write_all(&compressed).map_err(|e| capture(&e))?;
        tmp_file.sync_all().map_err(|e| capture(&e))?;
        fs::rename(&tmp, &path).map_err(|e| capture(&e))?;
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

/// Upper bound on appends coalesced into one write syscall, so a sustained
/// flood cannot starve barriers/flushes queued behind it indefinitely.
const MAX_BATCH: usize = 4096;

/// ONE writer thread serves every shard of a log (a thread per shard woke
/// N threads per burst and measurably cost non-durable throughput): each
/// drained batch is split by shard, each shard's part keeps its enqueue
/// order and goes out in one `write_all` to that shard's file.
fn run_writer(rx: mpsc::Receiver<Msg>, mut ws: Vec<Writer>) {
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

/// Plain bytes of one segment file: transparently decompressing a
/// compressed sealed segment, returning legacy plain bytes as-is. An
/// error means the segment claims compression but does not decode.
fn segment_plain_bytes(path: &Path) -> Result<Vec<u8>, StoreError> {
    let raw = fs::read(path)?;
    match decompress_segment(&raw)? {
        Some(plain) => Ok(plain),
        None => Ok(raw),
    }
}

fn segment_max_seq(path: &Path) -> Result<Option<u64>, StoreError> {
    let bytes = segment_plain_bytes(path)?;
    let mut max: Option<u64> = None;
    let mut pos = 0usize;
    while pos < bytes.len() {
        let (fr, next) = match next_frame(&bytes, pos) {
            Ok(Some(x)) => x,
            Ok(None) | Err(()) => break, // incomplete tail: no complete record
        };
        if !matches!(fr, Frame::Blank) {
            let p = parse_frame(&fr).ok_or_else(|| StoreError::Corrupt {
                seq: max.map(|m| m + 1).unwrap_or(1),
                why: "unparseable record".into(),
            })?;
            max = Some(max.map_or(p.rec.seq, |m| m.max(p.rec.seq)));
        }
        pos = next;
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
    /// SEALED segment, or an unparseable record with more bytes after it in
    /// the active one, at this offset — the first byte that is not part of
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
    head: &mut Option<[u8; 32]>,
    allow_torn: bool,
) -> Result<ReplayOutcome, StoreError> {
    let mut pos = 0usize;
    while pos < bytes.len() {
        let damaged = |pos: usize, why: &str| {
            // An unparseable record with more bytes after it: blocks a
            // lying device dropped (zeros or stale reused blocks) while
            // later blocks and the file size survived. Same in the active
            // segment as in a sealed one (seen in the dm-flakey CI run:
            // the active segment read as garbage from byte 0). Tampering
            // produces well-formed records, caught by the hash check;
            // power-loss repair rolls back to the consistent prefix.
            eprintln!("eventlog: unparseable record at offset {pos} ({why}): power-loss repair");
            ReplayOutcome::SealedDamage(pos)
        };
        let (fr, next_pos) = match next_frame(bytes, pos) {
            Ok(Some(x)) => x,
            // no complete record before EOF: the tail never completed
            Ok(None) if allow_torn => return Ok(ReplayOutcome::Torn(pos)),
            Ok(None) => return Ok(ReplayOutcome::SealedDamage(pos)),
            Err(()) => {
                if allow_torn && bytes[pos..].iter().all(|b| *b != b'\n') {
                    return Ok(ReplayOutcome::Torn(pos));
                }
                return Ok(damaged(pos, "bad record framing"));
            }
        };
        if matches!(fr, Frame::Blank) {
            pos = next_pos;
            continue;
        }
        match parse_frame(&fr) {
            Some(p) => {
                if !p.hash_ok {
                    return Err(StoreError::Corrupt {
                        seq: p.rec.seq,
                        why: "record hash mismatch".into(),
                    });
                }
                if let Some(h) = &head {
                    if p.prev != *h {
                        return Err(StoreError::Corrupt {
                            seq: p.rec.seq,
                            why: "chain broken".into(),
                        });
                    }
                }
                *head = Some(p.hash);
                // seqs are host-wide and sender-assigned: monotone per
                // shard is not guaranteed, the chain order is the file order
                *seq = (*seq).max(p.rec.seq);
                pos = next_pos;
            }
            None => {
                if allow_torn && bytes[next_pos..].iter().all(|b| b.is_ascii_whitespace()) {
                    return Ok(ReplayOutcome::Torn(pos));
                }
                return Ok(damaged(pos, "unparseable"));
            }
        }
    }
    Ok(ReplayOutcome::Clean)
}

/// Read every record from disk (segments in order). The last segment may
/// end in a not-yet-complete line (a writer batch in flight past the
/// caller's barrier); that unterminated tail is skipped, never parsed.
fn read_one_shard(base: &Path) -> Result<Vec<EventRecord>, StoreError> {
    let segs = discover_segments(base);
    let n = segs.len();
    let mut out: Vec<EventRecord> = Vec::new();
    for (i, (_, path)) in segs.iter().enumerate() {
        let is_last = i + 1 == n;
        let bytes = segment_plain_bytes(path)?;
        let mut pos = 0usize;
        while pos < bytes.len() {
            let corrupt = |out: &Vec<EventRecord>, why: &str| StoreError::Corrupt {
                seq: out.last().map(|r: &EventRecord| r.seq + 1).unwrap_or(1),
                why: why.into(),
            };
            let (fr, next_pos) = match next_frame(&bytes, pos) {
                Ok(Some(x)) => x,
                Ok(None) if is_last => break, // incomplete tail: not yet committed-visible
                Ok(None) => return Err(corrupt(&out, "unterminated record in sealed segment")),
                Err(()) => return Err(corrupt(&out, "bad record framing")),
            };
            match fr {
                Frame::Blank => {}
                Frame::Json(l) => out.push(serde_json::from_slice::<EventRecord>(l)?),
                Frame::Bin(b) => match decode_bin(b) {
                    Some((rec, _, _)) => out.push(rec),
                    None => return Err(corrupt(&out, "unparseable record")),
                },
            }
            pos = next_pos;
        }
    }
    Ok(out)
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
    let mut lists = vec![(HOST_SHARD.to_string(), read_one_shard(base)?)];
    for name in discover_shard_names(base) {
        let recs = read_one_shard(&shard_base(base, &name))?;
        lists.push((name, recs));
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

/// Rewrite `path` as exactly `prefix` (plain bytes), synced. Used when
/// power-loss repair truncates a compressed segment: the repaired
/// prefix becomes a plain segment again, so it stays appendable.
fn rewrite_plain_prefix(path: &Path, prefix: &[u8]) -> Result<(), StoreError> {
    let mut f = OpenOptions::new().write(true).open(path)?;
    f.write_all(prefix)?;
    f.set_len(prefix.len() as u64)?;
    f.sync_all()?;
    Ok(())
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
        // A compressed segment decodes whole or not at all: an
        // undecodable one is sealed damage at offset 0 (rollback to
        // the consistent prefix before it), never a partial decode.
        let (bytes, decoded_compressed, outcome) = match decompress_segment(&raw) {
            Ok(Some(plain)) => {
                let o = replay_segment(&plain, &mut seq, &mut head, pos + 1 == n)?;
                (plain, true, o)
            }
            Ok(None) => {
                let o = replay_segment(&raw, &mut seq, &mut head, pos + 1 == n)?;
                (raw, false, o)
            }
            Err(e) => {
                eprintln!(
                    "eventlog: compressed segment {} does not decode ({e}): power-loss repair",
                    segpath.display()
                );
                (Vec::new(), true, ReplayOutcome::SealedDamage(0))
            }
        };
        match outcome {
            ReplayOutcome::Clean => {}
            ReplayOutcome::Torn(at) => {
                if decoded_compressed {
                    rewrite_plain_prefix(segpath, &bytes[..at])?;
                } else {
                    let f = OpenOptions::new().write(true).open(segpath)?;
                    f.set_len(at as u64)?;
                    f.sync_all()?;
                }
                eprintln!(
                    "eventlog: truncated torn tail at offset {at} in {} (crash mid-append); replayed to seq {seq}",
                    segpath.display()
                );
            }
            ReplayOutcome::SealedDamage(at) => {
                if at > 0 {
                    if decoded_compressed {
                        rewrite_plain_prefix(segpath, &bytes[..at])?;
                    } else {
                        let f = OpenOptions::new().write(true).open(segpath)?;
                        f.set_len(at as u64)?;
                        f.sync_all()?;
                    }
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
// Host-wide fsync coordinator (cross-shard group commit)
//
// `flush()` no longer fdatasyncs on the writer thread. It waits until its
// shard's writer has written everything enqueued before the call (a
// barrier) and then submits a sync request to ONE coordinator thread per
// log. The coordinator takes the first request, drains every other request
// already queued (from any vat), and runs ONE round: each distinct shard
// that was written since its last sync is fdatasynced — in parallel when
// there are several — and then every waiter of the round is answered.
// Requests arriving while a round runs form the next round, so N vats
// committing concurrently share rounds instead of queueing N separate
// fsyncs behind one writer.

pub(crate) struct ShardSync {
    /// Active segment fd (a dup of the writer's) plus the written/synced
    /// high-water marks; the fd is replaced on rotation (the sealed
    /// segment was already fdatasynced by the rotation itself).
    state: parking_lot::Mutex<SyncState>,
    /// Set by the writer after each write, cleared by the coordinator just
    /// before it syncs (rounds are sequential, so a cleared flag means a
    /// completed sync covers everything written before the clear).
    dirty: AtomicBool,
    /// Serializes every write to the shard's active file with poisoning
    /// (which truncates that file): a write can never land after the
    /// truncation of a failed shard.
    io: parking_lot::Mutex<()>,
    /// Fast-path flag for `failure` (checked on every append/flush).
    failed: AtomicBool,
    /// The first write or fsync error of this shard. Once set it is never
    /// cleared: every later append/flush on the shard returns it, and the
    /// log must be reopened (which replays and repairs the files). After a
    /// failed write the writer's chain head and segment size no longer
    /// match the file, and after a failed fsync Linux may have dropped the
    /// dirty pages and marked them clean, so a retried fsync could report
    /// lost data as durable ("fsyncgate"). Neither is recoverable in place.
    failure: parking_lot::Mutex<Option<(ErrorKind, String)>>,
    /// Test knobs (see [`EventLog::inject_write_faults`] and
    /// [`EventLog::inject_sync_faults`]): fail the next N writes / fsyncs.
    fault_writes: AtomicU64,
    fault_syncs: AtomicU64,
}

/// A position in a shard: `(segment index, byte length of that segment)`.
type Mark = (u64, u64);

struct SyncState {
    file: Arc<fs::File>,
    /// Bytes handed to the OS (published by the writer after each write).
    written: Mark,
    /// Bytes known durable: covered by a successful fdatasync. Never
    /// moves backwards; a failed shard is truncated back to it.
    synced: Mark,
}

impl ShardSync {
    fn new(file: Arc<fs::File>, at: Mark) -> ShardSync {
        ShardSync {
            state: parking_lot::Mutex::new(SyncState {
                file,
                written: at,
                synced: at,
            }),
            dirty: AtomicBool::new(false),
            io: parking_lot::Mutex::new(()),
            failed: AtomicBool::new(false),
            failure: parking_lot::Mutex::new(None),
            fault_writes: AtomicU64::new(0),
            fault_syncs: AtomicU64::new(0),
        }
    }

    fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    /// The stored failure as a fresh error (never cleared once set).
    fn failure_error(&self) -> Option<StoreError> {
        if !self.is_failed() {
            return None;
        }
        let f = self.failure.lock();
        let (kind, msg) = f.as_ref()?;
        Some(StoreError::Io(io::Error::new(
            *kind,
            format!(
                "event log shard failed earlier and accepts no more writes \
                 (reopen the log to recover): {msg}"
            ),
        )))
    }

    /// Advance the synced mark to `m` (never backwards).
    fn mark_synced(&self, m: Mark) {
        let mut st = self.state.lock();
        if m > st.synced {
            st.synced = m;
        }
    }

    /// Consume one injected fsync fault, if any are armed.
    fn take_sync_fault(&self) -> bool {
        self.fault_syncs
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .is_ok()
    }

    /// Mark the shard failed (first error wins) and cut its active
    /// segment back to the last durable byte, so nothing that was never
    /// acknowledged (a torn record, records of a failed turn whose fsync
    /// failed but whose pages the page cache still serves) survives into
    /// the next open. Caller must NOT hold `io` or `state`.
    fn poison(&self, kind: ErrorKind, msg: String) {
        let _io = self.io.lock();
        {
            let mut f = self.failure.lock();
            if f.is_none() {
                *f = Some((kind, msg.clone()));
            }
        }
        self.failed.store(true, Ordering::Release);
        let st = self.state.lock();
        // `synced` and `written` are always in the same (active) segment:
        // rotation moves both to the new segment once the sealed one is
        // fdatasynced.
        let target = if st.synced.0 == st.written.0 {
            st.synced.1
        } else {
            0
        };
        match st.file.set_len(target) {
            Ok(()) => {
                let _ = st.file.sync_all();
            }
            Err(e) => eprintln!(
                "eventlog: could not truncate failed shard to its last durable \
                 offset {target}: {e} (recovery will repair the tail on reopen)"
            ),
        }
        eprintln!(
            "eventlog: shard failed ({kind:?}: {msg}); truncated segment {} to its \
             last durable offset {target}; further appends and flushes return this error",
            st.written.0
        );
    }
}

struct SyncReq {
    shards: Vec<Arc<ShardSync>>,
    reply: mpsc::Sender<Result<(), (ErrorKind, String)>>,
    /// `flush_async`: the coordinator must barrier the writer first (the
    /// caller did not wait for its appends to be written).
    barrier: Option<mpsc::SyncSender<Msg>>,
}

#[derive(Default)]
struct CoordStats {
    rounds: AtomicU64,
    requests: AtomicU64,
    files_synced: AtomicU64,
    /// Test knob: pause before draining each round (simulates a slow
    /// device so batching is deterministic in tests).
    delay_us: AtomicU64,
    /// Held for the duration of every round (coordinator or inline).
    round: parking_lot::Mutex<()>,
}

/// Counters of the host-wide fsync coordinator (see [`EventLog::fsync_stats`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FsyncStats {
    /// Coordinator rounds run.
    pub rounds: u64,
    /// `flush()` requests answered.
    pub requests: u64,
    /// fdatasync calls issued (one per dirty shard per round).
    pub files_synced: u64,
}

/// fdatasync every dirty shard of `uniq` (clearing its dirty flag first),
/// concurrently when more than one is dirty: concurrent syncs of different
/// files share one journal commit. Returns how many were synced and the
/// per-shard (index into `uniq`) results. The caller holds the round lock.
fn sync_shards(uniq: &[Arc<ShardSync>]) -> (usize, Vec<(usize, io::Result<()>)>) {
    // Capture each dirty shard's fd and written mark together AFTER
    // clearing its dirty flag: everything up to the mark was handed to
    // the OS before the mark was published, so a successful fdatasync of
    // that fd covers it.
    let todo: Vec<(usize, Arc<fs::File>, Mark)> = uniq
        .iter()
        .enumerate()
        .filter(|(_, s)| !s.is_failed() && s.dirty.swap(false, Ordering::AcqRel))
        .map(|(i, s)| {
            let st = s.state.lock();
            (i, Arc::clone(&st.file), st.written)
        })
        .collect();
    let one = |i: usize, f: &fs::File| -> io::Result<()> {
        if uniq[i].take_sync_fault() {
            return Err(io::Error::other("injected fsync fault"));
        }
        f.sync_data()
    };
    let results: Vec<(usize, io::Result<()>)> = if todo.len() <= 1 {
        todo.iter().map(|(i, f, _)| (*i, one(*i, f))).collect()
    } else {
        std::thread::scope(|sc| {
            let hs: Vec<_> = todo
                .iter()
                .map(|(i, f, _)| (*i, sc.spawn(move || one(*i, f))))
                .collect();
            hs.into_iter()
                .map(|(i, h)| {
                    (
                        i,
                        h.join()
                            .unwrap_or_else(|_| Err(io::Error::other("fdatasync thread panicked"))),
                    )
                })
                .collect()
        })
    };
    // Successful syncs advance the durable mark; a failed fdatasync is
    // never retried (I1, "fsyncgate"): the shard is poisoned and cut
    // back to what the last successful sync covered.
    for (i, r) in &results {
        let (_, _, mark) = todo.iter().find(|(j, _, _)| j == i).expect("synced shard");
        match r {
            Ok(()) => uniq[*i].mark_synced(*mark),
            Err(e) => uniq[*i].poison(e.kind(), format!("fdatasync failed: {e}")),
        }
    }
    (todo.len(), results)
}

/// The first stored failure among `shards`, if any.
fn first_failure(shards: &[Arc<ShardSync>]) -> Option<StoreError> {
    shards.iter().find_map(|s| s.failure_error())
}

fn run_coordinator(rx: mpsc::Receiver<SyncReq>, stats: Arc<CoordStats>) {
    while let Ok(first) = rx.recv() {
        let _round = stats.round.lock();
        let d = stats.delay_us.load(Ordering::Relaxed);
        if d > 0 {
            std::thread::sleep(std::time::Duration::from_micros(d));
        }
        let mut reqs = vec![first];
        while let Ok(r) = rx.try_recv() {
            reqs.push(r);
        }
        // async requests: one writer barrier covers all of them
        if let Some(wtx) = reqs.iter().find_map(|r| r.barrier.clone()) {
            let (btx, brx) = mpsc::channel();
            if wtx.send(Msg::Barrier(btx)).is_ok() {
                let _ = brx.recv();
            }
        }
        let mut uniq: Vec<Arc<ShardSync>> = Vec::new();
        for r in &reqs {
            for s in &r.shards {
                if !uniq.iter().any(|u| Arc::ptr_eq(u, s)) {
                    uniq.push(Arc::clone(s));
                }
            }
        }
        let (todo, results) = sync_shards(&uniq);
        let mut failed: Vec<(usize, (ErrorKind, String))> = Vec::new();
        for (i, r) in results {
            if let Err(e) = r {
                eprintln!("eventlog: fdatasync failed in coordinator round: {e}");
                // Poisoned in `sync_shards`; NOT retried (I1).
                failed.push((i, (e.kind(), e.to_string())));
            }
        }
        // A shard that failed before or during this round (a failed write
        // on the writer thread, an earlier failed sync) fails every
        // request that covers it.
        for (i, s) in uniq.iter().enumerate() {
            if !failed.iter().any(|(j, _)| *j == i) {
                if let Some(StoreError::Io(e)) = s.failure_error() {
                    failed.push((i, (e.kind(), e.to_string())));
                }
            }
        }
        stats.rounds.fetch_add(1, Ordering::Relaxed);
        stats
            .requests
            .fetch_add(reqs.len() as u64, Ordering::Relaxed);
        stats.files_synced.fetch_add(todo as u64, Ordering::Relaxed);
        for r in reqs {
            let err = r.shards.iter().find_map(|s| {
                let i = uniq.iter().position(|u| Arc::ptr_eq(u, s))?;
                failed.iter().find(|(j, _)| *j == i).map(|(_, e)| e.clone())
            });
            let _ = r.reply.send(match err {
                Some(e) => Err(e),
                None => Ok(()),
            });
        }
    }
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
        if !record_hash_ok(rec) {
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

struct Shard {
    idx: usize,
    /// Sender-side estimate of the active segment's size (exact for a
    /// single appender): drives the rotation decision in `append`.
    est_bytes: AtomicU64,
    threshold: u64,
    tx: mpsc::SyncSender<Msg>,
    sync: Arc<ShardSync>,
}

impl Shard {
    fn new(idx: usize, w: &Writer, tx: mpsc::SyncSender<Msg>) -> Shard {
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
        compress_sealed: false,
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
        let mut writers = vec![(HOST_SHARD.to_string(), new_writer(path.clone(), threshold)?)];
        for name in discover_shard_names(&path) {
            let w = new_writer(shard_base(&path, &name), threshold)?;
            writers.push((name, w));
        }
        let max = writers.iter().map(|(_, w)| w.seq).max().unwrap_or(0);
        counter.store(max, Ordering::SeqCst);
        let (tx, rx) = mpsc::sync_channel::<Msg>(APPEND_QUEUE_CAPACITY);
        let mut map = HashMap::new();
        let mut ws = Vec::new();
        for (idx, (name, w)) in writers.into_iter().enumerate() {
            map.insert(name, Arc::new(Shard::new(idx, &w, tx.clone())));
            ws.push(w);
        }
        drop(tx);
        let writer = std::thread::Builder::new()
            .name("eventlog-writer".to_string())
            .spawn(move || run_writer(rx, ws))
            .map_err(StoreError::from)?;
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
        if let Some(e) = self.shard.sync.failure_error() {
            return Err(e);
        }
        let frag = record_fragment(kind, &attrs);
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
        Ok(EventRecord {
            seq: 0,
            ts_ms: now_ms(),
            kind: kind.to_string(),
            attrs,
            prev: String::new(),
            hash: String::new(),
        })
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
    /// `_host` handle; own shard + `_host` for a vat handle.
    fn sync_set(&self) -> Vec<Arc<ShardSync>> {
        if self.name == HOST_SHARD {
            return self
                .all_shards()
                .iter()
                .map(|s| Arc::clone(&s.sync))
                .collect();
        }
        let host = self
            .inner
            .shards
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(HOST_SHARD)
            .map(|h| Arc::clone(&h.sync));
        let mut v = vec![Arc::clone(&self.shard.sync)];
        v.extend(host);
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
    for c in v.chars() {
        match c {
            '%' => out.push_str("%25"),
            ',' => out.push_str("%2C"),
            ';' => out.push_str("%3B"),
            '=' => out.push_str("%3D"),
            c => out.push(c),
        }
    }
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
    entries
        .iter()
        .map(|attrs| {
            attrs
                .iter()
                .map(|(k, v)| format!("{k}={}", escape_turn_batch_value(v)))
                .collect::<Vec<_>>()
                .join(",")
        })
        .collect::<Vec<_>>()
        .join(";")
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
        let child_copy = log.inner.lock_file.try_clone().unwrap();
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
        // same-length rewrite: well-formed records, wrong hashes
        let data = replace_bytes(fs::read(&path).unwrap(), b"counter", b"hacker1");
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
    fn facts_expand_create_and_destroy_batches() {
        let dir = std::env::temp_dir().join(format!("sp-facts-batch-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let log = EventLog::open(dir.join("e.jsonl")).unwrap();
        log.append(
            "cell.create_batch",
            vec![
                ("vat".into(), "core".into()),
                ("n".into(), "2".into()),
                ("cells".into(), "a=builtin:kv;b=builtin:kv".into()),
            ],
        )
        .unwrap();
        log.append(
            "cell.destroy_batch",
            vec![
                ("vat".into(), "core".into()),
                ("n".into(), "1".into()),
                ("cells".into(), "a".into()),
            ],
        )
        .unwrap();
        let facts = log.facts().unwrap();
        let creates: Vec<&Fact> = facts.iter().filter(|f| f.pred == "create").collect();
        let destroys: Vec<&Fact> = facts.iter().filter(|f| f.pred == "destroy").collect();
        assert_eq!(creates.len(), 2);
        assert_eq!(destroys.len(), 1);
        assert_eq!(
            destroys[0].terms,
            vec![destroys[0].terms[0].clone(), Term::Sym("a".into())]
        );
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

    /// Simulated power loss in the ACTIVE segment: a dropped block reads as
    /// zeros while later blocks survive (dm-flakey CI). Open must roll back
    /// to the consistent prefix, not fail with a parse error.
    #[test]
    fn power_loss_dropped_block_in_active_segment_recovers_to_prefix() {
        let dir = std::env::temp_dir().join(format!("sp-plactive-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("e.jsonl");
        {
            let log = EventLog::open(&path).unwrap();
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
        }
        let mut bytes = fs::read(&path).unwrap();
        // zero a block-sized hole in the middle (later records survive)
        let mid = bytes.len() / 2;
        for b in &mut bytes[mid..mid + 1024] {
            *b = 0;
        }
        fs::write(&path, &bytes).unwrap();
        let log =
            EventLog::open(&path).expect("dropped block must power-loss-repair, not fail open");
        log.verify().expect("repaired log must verify");
        let recs = log.records().unwrap();
        assert!(
            !recs.is_empty() && recs.len() < 40,
            "prefix kept: {}",
            recs.len()
        );
        for (w, r) in recs.iter().enumerate() {
            assert_eq!(r.seq, (w + 1) as u64, "records contiguous from seq 1");
        }
        log.append("post.repair", vec![]).unwrap();
        log.flush().unwrap();
        log.verify().unwrap();
        drop(log);
        // garbage from byte 0 (the CI case): repairs to an empty log
        fs::write(
            &path,
            [vec![0u8; 4096], bytes[mid + 1024..].to_vec()].concat(),
        )
        .unwrap();
        let log = EventLog::open(&path).expect("zeroed head must repair");
        assert!(log.records().unwrap().is_empty());
        let _ = fs::remove_dir_all(&dir);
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
        // flip one bit of the FIRST record's stored hash: still a
        // well-formed record, but the hash no longer matches
        assert_eq!(bytes[0], BIN_MARK, "format-2 record");
        let len = u32::from_le_bytes(bytes[1..5].try_into().unwrap()) as usize;
        bytes[5 + len] ^= 1;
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
        let data = replace_bytes(fs::read(&path).unwrap(), b"honest", b"forged");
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

    /// Replace every occurrence of `from` by the same-length `to`.
    fn replace_bytes(mut b: Vec<u8>, from: &[u8], to: &[u8]) -> Vec<u8> {
        assert_eq!(from.len(), to.len());
        let mut i = 0;
        let mut n = 0;
        while i + from.len() <= b.len() {
            if &b[i..i + from.len()] == from {
                b[i..i + from.len()].copy_from_slice(to);
                i += from.len();
                n += 1;
            } else {
                i += 1;
            }
        }
        assert!(n > 0, "pattern not found");
        b
    }

    #[test]
    fn binary_record_roundtrips_and_is_pinned() {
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
        let mut prev = GENESIS_RAW;
        for (i, (kind, attrs)) in cases.into_iter().enumerate() {
            let seq = i as u64 + 1;
            let ts = 1_700_000_000_000u128 + i as u128;
            let frag = record_fragment(kind, &attrs);
            let mut got = Vec::new();
            let hash = build_record(seq, ts, &frag, &prev, &mut got);
            assert_eq!(record_len(frag.len()), got.len() as u64);
            let (fr, next) = next_frame(&got, 0).unwrap().unwrap();
            assert_eq!(next, got.len());
            let p = parse_frame(&fr).unwrap();
            assert!(p.hash_ok);
            assert_eq!(p.hash, hash);
            assert_eq!(p.prev, prev);
            assert_eq!(
                (p.rec.seq, p.rec.ts_ms, p.rec.kind.as_str(), &p.rec.attrs),
                (seq, ts, kind, &attrs)
            );
            assert!(record_hash_ok(&p.rec));
            let mut tampered = p.rec.clone();
            tampered.attrs.push(("x".into(), "y".into()));
            assert!(!record_hash_ok(&tampered));
            prev = hash;
        }
        // Golden hash pins the on-disk format against accidental change.
        let mut out = Vec::new();
        let h = build_record(
            1,
            1_700_000_000_000,
            &record_fragment("cell.create", &[("cell".into(), "counter".into())]),
            &GENESIS_RAW,
            &mut out,
        );
        assert_eq!(hex::encode(h), GOLDEN_HASH);
    }

    const GOLDEN_HASH: &str = "8f5f50e7561f6e0afb75f2904d718f9c42009051344c10d0345484542c2fb9a1";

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

    // -----------------------------------------------------------------
    // Sharding

    fn tdir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("sp-shard-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        d
    }

    #[test]
    fn vat_shards_have_own_chains_and_merge_by_seq() {
        let dir = tdir("chains");
        let path = dir.join("events.jsonl");
        {
            let log = EventLog::open(&path).unwrap();
            let a = log.for_shard("va").unwrap();
            let b = log.for_shard("vb").unwrap();
            for i in 0..30 {
                log.append("host.tick", vec![("i".into(), i.to_string())])
                    .unwrap();
                a.append("turn.ok", vec![("i".into(), i.to_string())])
                    .unwrap();
                b.append("turn.ok", vec![("i".into(), i.to_string())])
                    .unwrap();
            }
            a.flush().unwrap();
            log.verify().unwrap();
            assert_eq!(log.len().unwrap(), 90);
        }
        // each shard is its own file with its own chain from GENESIS
        let a_file = shard_base(&path, "va");
        let a_recs = read_one_shard(&a_file).unwrap();
        assert_eq!(a_recs.len(), 30);
        assert_eq!(a_recs[0].prev, GENESIS);
        assert_eq!(read_one_shard(&path).unwrap().len(), 30);
        // merged view: unique seqs 1..=90, in the order they were appended
        let all = EventLog::read_records(&path).unwrap();
        let seqs: Vec<u64> = all.iter().map(|r| r.seq).collect();
        assert_eq!(seqs, (1..=90).collect::<Vec<_>>());
        for (k, r) in all.iter().enumerate() {
            let want = ["host.tick", "turn.ok", "turn.ok"][k % 3];
            assert_eq!(r.kind, want, "causal (append) order preserved at {k}");
        }
        assert_eq!(EventLog::verify_path(&path).unwrap(), 90);
        assert_eq!(
            EventLog::shard_counts(&path).unwrap(),
            vec![("_host".into(), 30), ("va".into(), 30), ("vb".into(), 30)]
        );
        // restart: every shard replays, seq continues host-wide
        {
            let log = EventLog::open(&path).unwrap();
            let b = log.for_shard("vb").unwrap();
            b.append("turn.ok", vec![("i".into(), "after".into())])
                .unwrap();
            b.flush().unwrap();
            let recs = log.records().unwrap();
            assert_eq!(recs.len(), 91);
            assert_eq!(recs.last().unwrap().seq, 91);
            log.verify().unwrap();
        }
        // tamper with a vat shard: detected by both verify paths
        let raw = fs::read(&a_file).unwrap();
        let attr = |v: &[u8]| [&[1u8, 0, 0, 0, b'i', 1, 0, 0, 0][..], v].concat();
        fs::write(&a_file, replace_bytes(raw, &attr(b"7"), &attr(b"8"))).unwrap();
        assert!(matches!(
            EventLog::verify_path(&path),
            Err(StoreError::Corrupt { .. })
        ));
        assert!(
            EventLog::open(&path).is_err(),
            "tampered shard is fatal on open"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn invalid_shard_names_are_refused() {
        let dir = tdir("names");
        let log = EventLog::open(dir.join("events.jsonl")).unwrap();
        for bad in ["", "_host", "..", ".x", "a/b", "a b"] {
            assert!(log.for_shard(bad).is_err(), "{bad:?}");
        }
        assert_eq!(log.for_shard("v-0_1.x").unwrap().shard_name(), "v-0_1.x");
        drop(log);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A log written by main 3d49057 (single file, no shards) opens
    /// unchanged as the `_host` shard; new vat appends go to shards and the
    /// legacy bytes are never rewritten.
    #[test]
    fn legacy_single_file_log_migrates_in_place() {
        let dir = tdir("legacy");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("events.jsonl");
        let legacy = include_bytes!("../tests/fixtures/main-3d49057-events.jsonl");
        fs::write(&path, legacy).unwrap();
        assert_eq!(EventLog::verify_path(&path).unwrap(), 22);
        {
            let log = EventLog::open(&path).unwrap();
            assert_eq!(log.len().unwrap(), 22);
            let v = log.for_shard("v0").unwrap();
            v.append("turn.ok", vec![("cell".into(), "c9".into())])
                .unwrap();
            log.append("host.start", vec![]).unwrap();
            log.flush().unwrap();
            let recs = log.records().unwrap();
            assert_eq!(recs.len(), 24);
            assert_eq!(
                &recs[..22].iter().map(|r| r.seq).collect::<Vec<_>>()[..],
                &(1..=22).collect::<Vec<_>>()[..]
            );
            assert_eq!(recs[22].kind, "turn.ok");
            assert_eq!(recs[23].kind, "host.start");
            log.verify().unwrap();
        }
        let now = fs::read(&path).unwrap();
        assert_eq!(&now[..legacy.len()], &legacy[..], "legacy bytes untouched");
        assert_eq!(read_one_shard(&shard_base(&path, "v0")).unwrap().len(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Cross-vat group commit: concurrent flushes from many vat shards are
    /// answered by shared coordinator rounds, not one fsync round each.
    #[test]
    fn concurrent_vat_flushes_share_fsync_rounds() {
        let dir = tdir("group");
        let log = EventLog::open(dir.join("events.jsonl")).unwrap();
        // a slow "device": each round waits 3 ms before draining requests
        log.set_fsync_round_delay(std::time::Duration::from_millis(3));
        const VATS: usize = 8;
        const TURNS: usize = 25;
        let handles: Vec<EventLog> = (0..VATS)
            .map(|v| log.for_shard(&format!("v{v}")).unwrap())
            .collect();
        std::thread::scope(|sc| {
            for h in &handles {
                sc.spawn(move || {
                    for t in 0..TURNS {
                        h.append("turn.ok", vec![("t".into(), t.to_string())])
                            .unwrap();
                        h.flush().unwrap();
                    }
                });
            }
        });
        let st = log.fsync_stats();
        assert_eq!(st.requests, (VATS * TURNS) as u64);
        assert!(
            st.rounds * 2 <= st.requests,
            "rounds must be shared across vats: {st:?}"
        );
        assert!(st.files_synced >= st.rounds, "{st:?}");
        log.verify().unwrap();
        assert_eq!(log.records().unwrap().len(), VATS * TURNS);
        drop(handles);
        drop(log);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A vat flush makes that vat's shard durable without syncing other
    /// vats' shards, and skips clean shards entirely.
    #[test]
    fn vat_flush_syncs_only_dirty_own_and_host_shards() {
        let dir = tdir("dirty");
        let log = EventLog::open(dir.join("events.jsonl")).unwrap();
        let a = log.for_shard("va").unwrap();
        let b = log.for_shard("vb").unwrap();
        b.append("x", vec![]).unwrap();
        b.flush().unwrap(); // syncs vb (host clean)
        let s0 = log.fsync_stats();
        a.append("x", vec![]).unwrap();
        b.append("y", vec![]).unwrap(); // dirties vb, not flushed by `a`
        a.flush().unwrap();
        let s1 = log.fsync_stats();
        assert_eq!(s1.files_synced - s0.files_synced, 1, "only va synced");
        a.flush().unwrap();
        assert_eq!(
            log.fsync_stats().files_synced,
            s1.files_synced,
            "clean: no fsync"
        );
        log.flush().unwrap(); // host handle: every dirty shard (vb)
        assert_eq!(log.fsync_stats().files_synced, s1.files_synced + 1);
        drop((a, b, log));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_spans_shards() {
        let dir = tdir("compact");
        let path = dir.join("events.jsonl");
        let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
        let v = log.for_shard("v0").unwrap();
        for i in 0..60 {
            v.append(
                "turn.ok",
                vec![("pad".into(), format!("{i}{}", "x".repeat(100)))],
            )
            .unwrap();
        }
        v.flush().unwrap();
        let before = discover_segments(&shard_base(&path, "v0")).len();
        assert!(before > 2);
        let deleted = log.compact(40).unwrap();
        assert!(deleted >= 1);
        assert!(discover_segments(&shard_base(&path, "v0")).len() < before);
        log.verify().unwrap();
        assert!(log.records().unwrap().iter().all(|r| r.seq >= 20));
        drop((v, log));
        let _ = fs::remove_dir_all(&dir);
    }

    // -----------------------------------------------------------------
    // Write/fsync failures (review C1, I1, I3)

    fn kinds(path: &Path) -> Vec<String> {
        read_all_records(path)
            .unwrap()
            .into_iter()
            .map(|r| r.kind)
            .collect()
    }

    /// C1 regression: the original bug let every flush after a failed
    /// write return Ok (25 of 25 here) while reopen kept only the records
    /// before the failure. Now the first flush after the failure errors,
    /// every later append/flush errors too, and every record whose flush
    /// returned Ok survives a reopen with an intact chain.
    #[test]
    fn write_failure_fails_flush_and_never_loses_acked_records() {
        let dir = tdir("c1-write");
        let path = dir.join("events.jsonl");
        let mut acked: Vec<String> = Vec::new();
        let mut first_err: Option<usize> = None;
        {
            let log = EventLog::open(&path).unwrap();
            for i in 0..25usize {
                if i == 3 {
                    // the disk fills up half-way through the next write
                    log.inject_write_faults(1);
                }
                let kind = format!("rec.{i}");
                let ok = log.append(&kind, vec![]).is_ok() && log.flush().is_ok();
                if ok {
                    acked.push(kind);
                } else if first_err.is_none() {
                    first_err = Some(i);
                }
            }
            assert_eq!(first_err, Some(3), "the failed write must fail its flush");
            assert_eq!(acked.len(), 3, "nothing is acknowledged after the failure");
            assert!(log.failure().is_some());
            assert!(log.flush_async().is_err());
        }
        // Reopen: the torn tail is gone, every acked record is there and
        // the chain verifies.
        let log = EventLog::open(&path).unwrap();
        assert_eq!(kinds(&path), acked);
        log.verify().unwrap();
        // The reopened log is healthy and appendable again.
        log.append("after.reopen", vec![]).unwrap();
        log.flush().unwrap();
        drop(log);
        let mut want = acked.clone();
        want.push("after.reopen".into());
        assert_eq!(kinds(&path), want);
        let _ = fs::remove_dir_all(&dir);
    }

    /// I1 + I3 regression: a failed fdatasync is never retried. The old
    /// code kept the shard dirty and a second flush returned Ok over
    /// pages the kernel may have dropped. Now the failure sticks, and the
    /// records the failed flush covered (e.g. a `turn.ok` whose turn was
    /// reported failed) are cut, so they cannot come back on reopen.
    #[test]
    fn failed_fsync_is_sticky_and_its_records_do_not_come_back() {
        let dir = tdir("i1-fsync");
        let path = dir.join("events.jsonl");
        {
            let log = EventLog::open(&path).unwrap();
            let vat = log.for_shard("v1").unwrap();
            vat.append("turn.ok", vec![("n".into(), "1".into())])
                .unwrap();
            vat.flush().unwrap();
            vat.append("turn.ok", vec![("n".into(), "2".into())])
                .unwrap();
            vat.inject_sync_faults(1);
            assert!(vat.flush().is_err(), "the failed fsync fails its flush");
            // the retry that used to report success
            assert!(
                vat.flush().is_err(),
                "a failed fsync must never be retried into Ok"
            );
            assert!(vat.append("turn.ok", vec![]).is_err());
            // other shards keep working (the host shard did not fail)
            log.append("host.tick", vec![]).unwrap();
        }
        let log = EventLog::open(&path).unwrap();
        let turns: Vec<String> = log
            .records()
            .unwrap()
            .into_iter()
            .filter(|r| r.kind == "turn.ok")
            .map(|r| r.attrs[0].1.clone())
            .collect();
        assert_eq!(turns, vec!["1".to_string()], "the failed turn came back");
        log.verify().unwrap();
        drop(log);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A failed `_host` shard fails every vat flush too: a vat flush
    /// promises the host records that may be causally before its own.
    #[test]
    fn host_shard_failure_fails_vat_flushes() {
        let dir = tdir("c1-host");
        let path = dir.join("events.jsonl");
        let log = EventLog::open(&path).unwrap();
        let vat = log.for_shard("v1").unwrap();
        log.inject_write_faults(1);
        log.append("host.event", vec![]).unwrap();
        vat.append("turn.ok", vec![]).unwrap();
        assert!(vat.flush().is_err());
        assert!(log.flush().is_err());
        drop((vat, log));
        let log = EventLog::open(&path).unwrap();
        log.verify().unwrap();
        drop(log);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A write failure during segment rotation (the sealed segment's last
    /// write) fails the shard the same way, and reopen keeps every
    /// acknowledged record across the segment boundary.
    #[test]
    fn write_failure_during_rotation_keeps_acked_records() {
        let dir = tdir("c1-rotate");
        let path = dir.join("events.jsonl");
        let mut acked = Vec::new();
        {
            let log = EventLog::open_with_threshold(path.clone(), 600).unwrap();
            for i in 0..12usize {
                let kind = format!("rec.{i}");
                log.append(&kind, vec![("pad".into(), "x".repeat(60))])
                    .unwrap();
                log.flush().unwrap();
                acked.push(kind);
            }
            // queue several records so the next batch rotates, then fail it
            log.inject_write_faults(1);
            for i in 12..20usize {
                let _ = log.append(&format!("rec.{i}"), vec![("pad".into(), "x".repeat(60))]);
            }
            assert!(log.flush().is_err());
        }
        let log = EventLog::open_with_threshold(path.clone(), 600).unwrap();
        let got = kinds(&path);
        for k in &acked {
            assert!(got.contains(k), "acked record {k} lost");
        }
        log.verify().unwrap();
        drop(log);
        let _ = fs::remove_dir_all(&dir);
    }
}
