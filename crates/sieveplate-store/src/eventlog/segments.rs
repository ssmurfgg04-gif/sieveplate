//! Event log segment files: discovery, reading, replay and power-loss repair (split out of `eventlog.rs`, review N6).

use super::*;

// ---------------------------------------------------------------------
// Segment layout helpers

pub(super) fn segment_path(base: &Path, idx: u64) -> PathBuf {
    if idx == 0 {
        return base.to_path_buf();
    }
    let mut s = base.as_os_str().to_owned();
    s.push(format!(".seg-{idx}"));
    PathBuf::from(s)
}

pub(super) fn segment_index(base: &Path, candidate: &Path) -> Option<u64> {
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
pub(super) fn discover_segments(base: &Path) -> Vec<(u64, PathBuf)> {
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

/// Bytes of one segment file. A segment in the removed compressed format
/// is refused (never parsed as plain records, never "repaired").
pub(super) fn segment_plain_bytes(path: &Path) -> Result<Vec<u8>, StoreError> {
    let raw = fs::read(path)?;
    refuse_compressed(path, &raw)?;
    Ok(raw)
}

pub(super) fn refuse_compressed(path: &Path, raw: &[u8]) -> Result<(), StoreError> {
    if is_compressed_segment(raw) {
        return Err(StoreError::Io(io::Error::new(
            ErrorKind::Unsupported,
            format!(
                "{} is a compressed event-log segment; compressed segments are no \
                 longer supported (this build reads plain segments only)",
                path.display()
            ),
        )));
    }
    Ok(())
}

pub(super) fn segment_max_seq(path: &Path) -> Result<Option<u64>, StoreError> {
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
pub(super) enum ReplayOutcome {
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
pub(super) fn replay_segment(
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
pub(super) fn read_one_shard(base: &Path) -> Result<Vec<EventRecord>, StoreError> {
    let mut out: Vec<EventRecord> = Vec::new();
    let _ = visit_one_shard(base, &mut |r| {
        out.push(r);
        std::ops::ControlFlow::Continue(())
    })?;
    Ok(out)
}

/// Stream one shard's records in file order, holding one segment in
/// memory at a time (review N3). `f` returning `Break` stops early.
/// Returns `Break` when it was stopped.
pub(super) fn visit_one_shard(
    base: &Path,
    f: &mut dyn FnMut(EventRecord) -> std::ops::ControlFlow<()>,
) -> Result<std::ops::ControlFlow<()>, StoreError> {
    let segs = discover_segments(base);
    let n = segs.len();
    let mut last_seq = 0u64;
    for (i, (_, path)) in segs.iter().enumerate() {
        let is_last = i + 1 == n;
        if visit_segment(path, is_last, &mut last_seq, f)?.is_break() {
            return Ok(std::ops::ControlFlow::Break(()));
        }
    }
    Ok(std::ops::ControlFlow::Continue(()))
}

pub(super) fn visit_segment(
    path: &Path,
    is_last: bool,
    last_seq: &mut u64,
    f: &mut dyn FnMut(EventRecord) -> std::ops::ControlFlow<()>,
) -> Result<std::ops::ControlFlow<()>, StoreError> {
    visit_segment_from(path, is_last, last_seq, 0, f)
}

/// [`visit_segment`] for whoever wants only records from `from_seq` on:
/// earlier ones may be left out, which spares decoding them.
pub(super) fn visit_segment_from(
    path: &Path,
    is_last: bool,
    last_seq: &mut u64,
    from_seq: u64,
    f: &mut dyn FnMut(EventRecord) -> std::ops::ControlFlow<()>,
) -> Result<std::ops::ControlFlow<()>, StoreError> {
    let bytes = segment_plain_bytes(path)?;
    let mut pos = 0usize;
    while pos < bytes.len() {
        let corrupt = |last: u64, why: &str| StoreError::Corrupt {
            seq: last + 1,
            why: why.into(),
        };
        let (fr, next_pos) = match next_frame(&bytes, pos) {
            Ok(Some(x)) => x,
            Ok(None) if is_last => break, // incomplete tail: not yet committed-visible
            Ok(None) => return Err(corrupt(*last_seq, "unterminated record in sealed segment")),
            Err(()) => return Err(corrupt(*last_seq, "bad record framing")),
        };
        let rec = match fr {
            Frame::Blank => None,
            Frame::Json(l) => Some(serde_json::from_slice::<EventRecord>(l)?),
            Frame::Bin(b) if bin_seq(b).is_some_and(|s| s < from_seq) => None,
            Frame::Bin(b) => match decode_bin(b) {
                Some((rec, _, _)) => Some(rec),
                None => return Err(corrupt(*last_seq, "unparseable record")),
            },
        };
        if let Some(rec) = rec {
            *last_seq = rec.seq;
            if f(rec).is_break() {
                return Ok(std::ops::ControlFlow::Break(()));
            }
        }
        pos = next_pos;
    }
    Ok(std::ops::ControlFlow::Continue(()))
}
