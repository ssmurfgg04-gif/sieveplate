//! Event log record encoding and decoding (format 1 JSON lines, format 2 binary) and record hashing (split out of `eventlog.rs`, review N6).

use super::*;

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

pub(super) const BIN_MARK: u8 = 0xB1;
/// Bytes of a format-2 record around its frag: mark, len, seq, ts, prev,
/// hash, newline.
pub(super) const BIN_OVERHEAD: u64 = 1 + 4 + 8 + 8 + 32 + 32 + 1;
pub(super) const GENESIS_RAW: [u8; 32] = [0u8; 32];

/// Encode the `kind` + `attrs` part of a format-2 record (sender side).
/// Largest record fragment (`kind` + attributes, encoded) `append` takes.
pub const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;

/// Reject a record the format cannot hold whole (review N2). The old code
/// cut a `kind` over 65,535 bytes at a byte boundary (inside a UTF-8
/// character the record then failed to decode, and the next open dropped
/// it and everything after it as crash damage) and silently dropped
/// attributes past 65,535.
pub(super) fn check_record<K: AsRef<str>, V: AsRef<str>>(
    kind: &str,
    attrs: &[(K, V)],
) -> Result<(), StoreError> {
    let invalid = |why: String| {
        Err(StoreError::Io(io::Error::new(
            ErrorKind::InvalidInput,
            format!("event-log record rejected: {why}"),
        )))
    };
    if kind.len() > u16::MAX as usize {
        return invalid(format!("kind is {} bytes (max {})", kind.len(), u16::MAX));
    }
    if attrs.len() > u16::MAX as usize {
        return invalid(format!("{} attributes (max {})", attrs.len(), u16::MAX));
    }
    let total = 4
        + kind.len()
        + attrs
            .iter()
            .map(|(k, v)| 8 + k.as_ref().len() + v.as_ref().len())
            .sum::<usize>();
    if total > MAX_RECORD_BYTES {
        return invalid(format!("{total} bytes (max {MAX_RECORD_BYTES})"));
    }
    Ok(())
}

/// Encode `kind`/`attrs` (callers check [`check_record`] first; the
/// clamps below only keep internal records well-formed).
pub(super) fn record_fragment<K: AsRef<str>, V: AsRef<str>>(
    kind: &str,
    attrs: &[(K, V)],
) -> Vec<u8> {
    let mut n = 2 + kind.len() + 2;
    for (k, v) in attrs {
        n += 8 + k.as_ref().len() + v.as_ref().len();
    }
    let mut f = Vec::with_capacity(n);
    let kb = &kind.as_bytes()[..kind.len().min(u16::MAX as usize)];
    f.extend_from_slice(&(kb.len() as u16).to_le_bytes());
    f.extend_from_slice(kb);
    let na = attrs.len().min(u16::MAX as usize);
    f.extend_from_slice(&(na as u16).to_le_bytes());
    for (k, v) in &attrs[..na] {
        let (k, v) = (k.as_ref(), v.as_ref());
        f.extend_from_slice(&(k.len() as u32).to_le_bytes());
        f.extend_from_slice(k.as_bytes());
        f.extend_from_slice(&(v.len() as u32).to_le_bytes());
        f.extend_from_slice(v.as_bytes());
    }
    f
}

/// Append one format-2 record to `out`; returns its hash.
pub(super) fn build_record(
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
pub(super) fn record_len(frag_len: usize) -> u64 {
    BIN_OVERHEAD + frag_len as u64
}

pub(super) fn hex32(s: &str) -> Option<[u8; 32]> {
    let v = hex::decode(s).ok()?;
    v.try_into().ok()
}

/// One framed record found in a segment.
pub(super) enum Frame<'a> {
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
pub(super) fn next_frame(bytes: &[u8], pos: usize) -> Result<Option<(Frame<'_>, usize)>, ()> {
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

/// `hex::encode`, without going character by character: a start of the host
/// does it twice for every record of the log.
fn to_hex(h: &[u8; 32]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = [0u8; 64];
    for (i, b) in h.iter().enumerate() {
        out[2 * i] = DIGITS[usize::from(b >> 4)];
        out[2 * i + 1] = DIGITS[usize::from(b & 15)];
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The sequence number alone.
pub(super) fn bin_seq(rec: &[u8]) -> Option<u64> {
    Some(u64::from_le_bytes(rec.get(5..13)?.try_into().ok()?))
}

/// Decode a format-2 record. `None` = structurally invalid.
pub(super) fn decode_bin(rec: &[u8]) -> Option<(EventRecord, [u8; 32], [u8; 32])> {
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
            prev: to_hex(&prev),
            hash: to_hex(&stored),
        },
        prev,
        stored,
    ))
}

/// Hash of a format-2 record as written (`rec` without its newline).
pub(super) fn bin_hash(rec: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(&rec[..rec.len() - 32]).into()
}

/// A decoded record of either format with its hash check result.
pub(super) struct Parsed {
    pub(super) rec: EventRecord,
    pub(super) prev: [u8; 32],
    pub(super) hash: [u8; 32],
    pub(super) hash_ok: bool,
}

/// Parse a frame; `None` = unparseable (crash damage, not tampering).
pub(super) fn parse_frame(fr: &Frame<'_>) -> Option<Parsed> {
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
pub(super) fn record_hash_ok(rec: &EventRecord) -> bool {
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

pub(super) enum Action {
    AddShard(Box<Writer>, mpsc::Sender<usize>),
    Barrier(mpsc::Sender<u64>),
    Compact {
        keep_from_seq: u64,
        reply: mpsc::Sender<Result<u64, StoreError>>,
    },
}

pub(super) struct CapturedErr {
    pub(super) kind: ErrorKind,
    pub(super) msg: String,
}

pub(super) fn capture(e: &io::Error) -> CapturedErr {
    CapturedErr {
        kind: e.kind(),
        msg: e.to_string(),
    }
}

pub(super) fn writer_stopped() -> StoreError {
    StoreError::Io(io::Error::new(
        ErrorKind::BrokenPipe,
        "event log writer stopped",
    ))
}
