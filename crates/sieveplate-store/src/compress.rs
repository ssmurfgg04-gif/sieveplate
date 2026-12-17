//! zstd-based compression framing for CAS objects (storage economics).
//!
//! A framed object is self-describing and cheap to validate before any
//! zstd work happens:
//!
//! ```text
//! bytes 0..8    magic  b"ZSP1\0\0\0\0"
//! bytes 8..12   u32 LE original (uncompressed) length
//! bytes 12..    one zstd frame
//! ```
//!
//! [`compress`] never stores data it cannot recover: the original length is
//! pinned in the header and [`decompress`] refuses output whose length does
//! not match the header (too little from a truncated/corrupt frame, too much
//! from a doctored one).
//!
//! This module is a standalone primitive: the engine can adopt it for
//! snapshots and event records independently of the chunk-dedup layer in
//! [`crate::chunkdedup`].

use std::io::{Read, Write};

use crate::error::StoreError;

/// Default zstd compression level — zstd's own fast default, level 3.
pub const DEFAULT_LEVEL: i32 = 3;

/// Magic bytes identifying a framed compressed object.
pub const MAGIC: [u8; 8] = *b"ZSP1\0\0\0\0";

/// Length of the frame header: 8 magic bytes + 4 length bytes.
pub const FRAME_HEADER_LEN: usize = MAGIC.len() + 4;

/// Compress `data` at zstd `level`, producing a framed object.
///
/// Panics only if `data` exceeds `u32::MAX` bytes (the header length field
/// is u32) or if the zstd encoder fails to allocate; neither can happen for
/// snapshot-sized inputs in practice.
pub fn compress(data: &[u8], level: i32) -> Vec<u8> {
    assert!(
        data.len() <= u32::MAX as usize,
        "compress: object larger than u32::MAX cannot be framed"
    );
    let mut out = Vec::with_capacity(FRAME_HEADER_LEN + (data.len() / 2).max(64));
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&(data.len() as u32).to_le_bytes());
    // Encoder writes the zstd frame straight into `out`.
    let mut encoder = zstd::stream::Encoder::new(&mut out, level)
        .unwrap_or_else(|e| panic!("compress: zstd encoder setup failed: {e}"));
    encoder
        .write_all(data)
        .unwrap_or_else(|e| panic!("compress: zstd encode failed: {e}"));
    encoder
        .finish()
        .unwrap_or_else(|e| panic!("compress: zstd frame finish failed: {e}"));
    out
}

/// Decompress a framed object, verifying magic, header length and the
/// round-trip integrity of the frame itself.
pub fn decompress(framed: &[u8]) -> Result<Vec<u8>, StoreError> {
    fn bad(why: impl Into<String>) -> StoreError {
        StoreError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            why.into(),
        ))
    }
    if framed.len() < FRAME_HEADER_LEN {
        return Err(bad(format!(
            "compress: framed object is {} bytes, shorter than the {}-byte header",
            framed.len(),
            FRAME_HEADER_LEN
        )));
    }
    if framed[..MAGIC.len()] != MAGIC {
        return Err(bad("compress: bad magic, not a ZSP1 framed object"));
    }
    let expected_len = u32::from_le_bytes([framed[8], framed[9], framed[10], framed[11]]) as usize;

    // Decode through a window of expected_len + 1 bytes: a truncated frame
    // errors (unexpected EOF), a frame that decompresses longer than the
    // header claims yields expected_len + 1 bytes here — both rejected below.
    let mut out = Vec::with_capacity(expected_len.min(64 << 20));
    let decoder = zstd::stream::Decoder::new(&framed[FRAME_HEADER_LEN..])?;
    let mut limited = decoder.take(expected_len as u64 + 1);
    limited.read_to_end(&mut out)?;
    if out.len() != expected_len {
        return Err(bad(format!(
            "compress: decompressed length {} does not match header length {}",
            out.len(),
            expected_len
        )));
    }
    Ok(out)
}

/// Magic bytes identifying a compressed sealed event-log segment.
///
/// A compressed segment is `SEGMENT_MAGIC` followed by one ordinary
/// [`compress`] frame (`ZSP1` header + zstd frame) holding the segment's
/// whole plain JSONL bytes. The distinct outer magic lets segment readers
/// tell compressed sealed segments from legacy plain ones at a glance
/// (plain segments start with `{`), without confusing them with CAS
/// objects, which carry only the `ZSP1` framing.
pub const SEGMENT_MAGIC: [u8; 8] = *b"ZSPSEG1\0";

/// True when `bytes` start with [`SEGMENT_MAGIC`], i.e. the segment was
/// sealed under compression (see [`compress_segment`]).
pub fn is_compressed_segment(bytes: &[u8]) -> bool {
    bytes.len() >= SEGMENT_MAGIC.len() && bytes[..SEGMENT_MAGIC.len()] == SEGMENT_MAGIC
}

/// Compress a whole event-log segment's plain bytes for sealing.
///
/// The framed form self-describes its original length (via the inner
/// [`compress`] header), so a truncated or doctored segment is rejected
/// by [`decompress_segment`] instead of decoding to wrong bytes.
pub fn compress_segment(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(SEGMENT_MAGIC.len() + data.len() / 2 + 64);
    out.extend_from_slice(&SEGMENT_MAGIC);
    out.extend_from_slice(&compress(data, DEFAULT_LEVEL));
    out
}

/// Reverse [`compress_segment`]: `Ok(Some(plain))` for a compressed
/// segment, `Ok(None)` for legacy plain bytes (no magic), and an error
/// for bytes that carry the magic but do not decode (truncated, corrupt
/// or doctored). Callers that treat corruption as power-loss damage map
/// that error to a repair outcome; callers on strict read paths
/// propagate it.
pub fn decompress_segment(bytes: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
    if !is_compressed_segment(bytes) {
        return Ok(None);
    }
    decompress(&bytes[SEGMENT_MAGIC.len()..]).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn random_bytes(len: usize) -> Vec<u8> {
        let mut buf = vec![0u8; len];
        getrandom::fill(&mut buf).expect("os entropy");
        buf
    }

    #[test]
    fn round_trip_across_levels() {
        let data = random_bytes(8192);
        for level in [1, DEFAULT_LEVEL, 9, 19] {
            let framed = compress(&data, level);
            let back = decompress(&framed).expect("round trip");
            assert_eq!(back, data, "level {level} did not round-trip");
        }
    }

    #[test]
    fn segment_framing_round_trips_and_detects_plain() {
        let plain = b"{\"seq\":1,\"kind\":\"cell.create\"}\n{\"seq\":2}\n".repeat(16);
        let framed = compress_segment(&plain);
        assert!(is_compressed_segment(&framed), "magic must be present");
        assert!(
            !is_compressed_segment(&plain),
            "plain JSONL is not compressed"
        );
        assert!(
            !is_compressed_segment(&framed[..4]),
            "short prefix is not a segment"
        );
        assert_eq!(
            decompress_segment(&framed).expect("segment round trip"),
            Some(plain.clone())
        );
        assert_eq!(
            decompress_segment(&plain).expect("plain passes through"),
            None,
            "legacy plain segments decode as None (use bytes as-is)"
        );
    }

    #[test]
    fn segment_framing_rejects_truncated_compressed_segment() {
        let plain = b"{\"seq\":1,\"pad\":\"xxxxxx\"}\n".repeat(64);
        let framed = compress_segment(&plain);
        let cut = framed.len() - 3;
        assert!(
            decompress_segment(&framed[..cut]).is_err(),
            "truncated compressed segment must be rejected, not partly decoded"
        );
    }

    #[test]
    fn empty_input_round_trip() {
        let framed = compress(b"", DEFAULT_LEVEL);
        assert!(framed.len() > FRAME_HEADER_LEN, "empty frame still framed");
        assert_eq!(decompress(&framed).expect("empty round trip"), b"");
    }

    #[test]
    fn corrupt_magic_rejected() {
        let data = b"some snapshot state bytes".repeat(8);
        let mut framed = compress(&data, DEFAULT_LEVEL);
        framed[0] = b'X';
        let err = decompress(&framed).expect_err("bad magic must be rejected");
        assert!(err.to_string().contains("magic"), "got: {err}");
    }

    #[test]
    fn truncated_frame_rejected() {
        let data = b"repeat me ".repeat(400); // compressible so the frame is short
        let framed = compress(&data, DEFAULT_LEVEL);
        assert!(framed.len() > FRAME_HEADER_LEN + 3);

        for cut in [FRAME_HEADER_LEN, framed.len() - 3, framed.len() / 2] {
            let err = decompress(&framed[..cut]).expect_err("truncated frame must be rejected");
            let _ = err;
        }
    }

    #[test]
    fn doctored_length_header_rejected() {
        let data = b"payload payload payload".repeat(64);
        let mut framed = compress(&data, DEFAULT_LEVEL);
        // Claim the object is 1 byte longer than it really is.
        let claimed = u32::from_le_bytes([framed[8], framed[9], framed[10], framed[11]]) + 1;
        framed[8..12].copy_from_slice(&claimed.to_le_bytes());
        let err = decompress(&framed).expect_err("length mismatch must be rejected");
        assert!(err.to_string().contains("length"), "got: {err}");
    }

    #[test]
    fn incompressible_data_overhead_under_1pct() {
        let data = random_bytes(4096);
        let framed = compress(&data, DEFAULT_LEVEL);
        let raw = framed.len();
        eprintln!(
            "incompressible 4KiB: framed {raw} bytes (overhead {:.3}%)",
            (raw as f64 / 4096.0 - 1.0) * 100.0
        );
        assert!(
            (raw as f64) < 4096.0 * 1.01,
            "framing overhead {raw} bytes exceeds 1% of 4096"
        );
        assert_eq!(decompress(&framed).unwrap(), data);
    }

    #[test]
    fn compressible_data_ratio_over_5x() {
        // A repeating JSON-like template: what structured cell state looks like.
        let template = br#"{"cell":"hearth-01","tick":123456,"signals":[1,2,3],"kind":"snapshot"}"#;
        let mut data = Vec::with_capacity(4096);
        while data.len() < 4096 {
            let take = (4096 - data.len()).min(template.len());
            data.extend_from_slice(&template[..take]);
        }
        assert_eq!(data.len(), 4096);
        let framed = compress(&data, DEFAULT_LEVEL);
        let ratio = 4096.0 / framed.len() as f64;
        eprintln!(
            "compressible 4KiB: framed {} bytes, ratio {ratio:.1}x",
            framed.len()
        );
        assert!(ratio > 5.0, "expected > 5x ratio, got {ratio:.2}x");
        assert_eq!(decompress(&framed).unwrap(), data);
    }
}
