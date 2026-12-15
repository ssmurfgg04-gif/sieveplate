//! Chunk-level deduplication for incremental snapshots (storage economics).
//!
//! A full snapshot of a 4 KiB cell state costs 4 KiB of new bytes even when
//! 100 bytes changed. With chunking, a snapshot is a [`ChunkManifest`] of
//! content hashes over fixed-size chunks: only chunks whose hash is not yet
//! in the CAS are written, so the per-revision cost becomes proportional to
//! how much the state actually changed.
//!
//! Standalone primitives — the engine can adopt them independently:
//!
//! - [`chunk_hashes`] hashes fixed-size chunks with the store's content hash.
//! - [`put_chunks`] writes only unseen chunks and returns the manifest plus
//!   `(new_chunks, reused_chunks)` dedup counters.
//! - [`materialize`] rebuilds the state, verifying every chunk hash.
//! - [`put_manifest`] / [`get_manifest`] persist the manifest itself as a
//!   small JSON object in the same CAS.

use std::ops::Range;

use crate::cas::{content_hash, ContentStore, Hash};
use crate::error::StoreError;

/// Default snapshot chunk size (bytes). 1 KiB keeps a 100-byte edit inside a
/// single chunk for typical cell states while bounding manifest size.
pub const DEFAULT_CHUNK_SIZE: usize = 1024;

/// Content-hash manifest of a chunked state.
///
/// Serialize with serde_json and store as a small CAS object via
/// [`put_manifest`]; a snapshot pointer is then a single hash.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ChunkManifest {
    /// Chunk size used when the manifest was built (last chunk may be short).
    pub chunk_size: usize,
    /// Total byte length of the materialized state.
    pub total_len: u64,
    /// Content hashes (sha256 hex) of every chunk, in order.
    pub chunk_hashes: Vec<String>,
}

/// Hash every `chunk_size` chunk of `data`, returning `(hash, byte range)`
/// pairs in order. The final chunk may be shorter than `chunk_size`.
///
/// Panics on `chunk_size == 0` (a caller bug, not a runtime condition).
pub fn chunk_hashes(data: &[u8], chunk_size: usize) -> Vec<(Hash, Range<usize>)> {
    assert!(chunk_size > 0, "chunk_size must be nonzero");
    let mut out = Vec::with_capacity(data.len().div_ceil(chunk_size));
    for (i, chunk) in data.chunks(chunk_size).enumerate() {
        let start = i * chunk_size;
        out.push((content_hash(chunk), start..start + chunk.len()));
    }
    out
}

/// Store `data` chunk-by-chunk with deduplication.
///
/// For each chunk: if the store already holds an object with the chunk's
/// content hash, it is reused (dedup hit) and nothing is written; otherwise
/// the chunk bytes are `put` as a fresh object. Returns the manifest plus
/// `(new_chunks, reused_chunks)` so callers can meter storage economics.
///
/// Idempotent: calling it twice on the same data stores nothing the second
/// time and reports all chunks as reused.
pub fn put_chunks(
    store: &ContentStore,
    data: &[u8],
    chunk_size: usize,
) -> Result<(ChunkManifest, u32, u32), StoreError> {
    if chunk_size == 0 {
        return Err(StoreError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "put_chunks: chunk_size must be nonzero",
        )));
    }
    let refs = chunk_hashes(data, chunk_size);
    let mut new_chunks = 0u32;
    let mut reused_chunks = 0u32;
    for (hash, range) in &refs {
        if store.has(hash) {
            reused_chunks += 1;
        } else {
            let stored = store.put(&data[range.clone()])?;
            debug_assert_eq!(stored, *hash, "CAS put must land on the content hash");
            new_chunks += 1;
        }
    }
    let manifest = ChunkManifest {
        chunk_size,
        total_len: data.len() as u64,
        chunk_hashes: refs.into_iter().map(|(hash, _)| hash).collect(),
    };
    Ok((manifest, new_chunks, reused_chunks))
}

/// Rebuild the state from its manifest, verifying every chunk against its
/// content hash before use.
///
/// Errors if any chunk object is missing from the store, fails its hash
/// check, or if the concatenated length does not match `total_len`.
pub fn materialize(store: &ContentStore, manifest: &ChunkManifest) -> Result<Vec<u8>, StoreError> {
    let mut out = Vec::with_capacity(manifest.total_len.min(usize::MAX as u64) as usize);
    for hash in &manifest.chunk_hashes {
        let chunk = store
            .get(hash)?
            .ok_or_else(|| StoreError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("materialize: chunk {hash} missing from store"),
            )))?;
        let found = content_hash(&chunk);
        if found != *hash {
            return Err(StoreError::Integrity {
                expected: hash.clone(),
                found,
            });
        }
        out.extend_from_slice(&chunk);
    }
    if out.len() as u64 != manifest.total_len {
        return Err(StoreError::Integrity {
            expected: format!("total_len {}", manifest.total_len),
            found: format!("materialized {}", out.len()),
        });
    }
    Ok(out)
}

/// Store a manifest as a small JSON object in the CAS; returns its hash.
pub fn put_manifest(store: &ContentStore, manifest: &ChunkManifest) -> Result<Hash, StoreError> {
    let json = serde_json::to_vec(manifest)?;
    store.put(&json)
}

/// Fetch a manifest previously stored with [`put_manifest`].
pub fn get_manifest(store: &ContentStore, hash: &str) -> Result<ChunkManifest, StoreError> {
    let bytes = store.get(hash)?.ok_or_else(|| {
        StoreError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("get_manifest: manifest {hash} missing from store"),
        ))
    })?;
    Ok(serde_json::from_slice(&bytes)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    /// Fresh temp store root; the test owns the path so it can tamper with
    /// object files directly in the tamper test.
    fn test_store() -> (ContentStore, PathBuf) {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "sp-chunkdedup-{}-{seq}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        let store = ContentStore::open(&root).expect("open test store");
        (store, root)
    }

    /// On-disk object path (git-style 2-char fan-out under `objects/`).
    fn object_path(root: &std::path::Path, hash: &str) -> PathBuf {
        root.join("objects").join(&hash[..2]).join(&hash[2..])
    }

    #[test]
    fn small_edit_dedups_most_chunks() {
        let (store, _root) = test_store();
        let mut state = vec![0u8; 4096];
        getrandom::fill(&mut state).unwrap();

        let (m1, new, reused) = put_chunks(&store, &state, DEFAULT_CHUNK_SIZE).unwrap();
        assert_eq!((new, reused), (4, 0), "fresh store: all 4 chunks new");

        // Modify a 100-byte region strictly inside chunk 2 (2048..3072).
        let mut patch = [0u8; 100];
        getrandom::fill(&mut patch).unwrap();
        state[2048..2148].copy_from_slice(&patch);

        let (m2, new, reused) = put_chunks(&store, &state, DEFAULT_CHUNK_SIZE).unwrap();
        assert!(new <= 2, "expected 1 new chunk, got {new}");
        assert!(reused >= 2, "expected 3 reused chunks, got {reused}");
        assert_ne!(m1.chunk_hashes, m2.chunk_hashes);
        assert_eq!(m2.total_len, 4096);
    }

    #[test]
    fn materialize_round_trips_byte_identical() {
        let (store, _root) = test_store();
        let mut state = vec![0u8; 4096];
        getrandom::fill(&mut state).unwrap();
        let v1 = state.clone();

        let (m1, _, _) = put_chunks(&store, &state, DEFAULT_CHUNK_SIZE).unwrap();
        assert_eq!(materialize(&store, &m1).unwrap(), v1);

        // Edit, re-chunk: the new revision materializes to the new bytes and
        // the old revision still materializes to the old bytes (chunks are
        // immutable content-addressed objects).
        let mut patch = [0u8; 100];
        getrandom::fill(&mut patch).unwrap();
        state[100..200].copy_from_slice(&patch);
        let (m2, _, _) = put_chunks(&store, &state, DEFAULT_CHUNK_SIZE).unwrap();
        assert_ne!(m1.chunk_hashes, m2.chunk_hashes);
        assert_eq!(materialize(&store, &m2).unwrap(), state);
        assert_eq!(materialize(&store, &m1).unwrap(), v1);
    }

    #[test]
    fn tampered_chunk_detected() {
        let (store, root) = test_store();
        let mut state = vec![0u8; 4096];
        getrandom::fill(&mut state).unwrap();
        let (manifest, _, _) = put_chunks(&store, &state, DEFAULT_CHUNK_SIZE).unwrap();

        // Flip a byte inside the on-disk object for chunk 1.
        let hash = &manifest.chunk_hashes[1];
        let path = object_path(&root, hash);
        let mut bytes = fs::read(&path).expect("chunk object file exists");
        let before = bytes[7];
        bytes[7] = before.wrapping_add(1);
        fs::write(&path, &bytes).expect("tamper chunk object");

        let err = materialize(&store, &manifest)
            .expect_err("tampered chunk must fail integrity verification");
        assert!(
            err.to_string().contains("integrity"),
            "expected integrity violation, got: {err}"
        );
    }

    #[test]
    fn manifest_json_round_trip() {
        let (store, _root) = test_store();
        let mut state = vec![0u8; 4096];
        getrandom::fill(&mut state).unwrap();
        let (manifest, _, _) = put_chunks(&store, &state, DEFAULT_CHUNK_SIZE).unwrap();

        let json = serde_json::to_vec(&manifest).unwrap();
        let parsed: ChunkManifest = serde_json::from_slice(&json).unwrap();
        assert_eq!(parsed, manifest);
        assert_eq!(parsed.chunk_size, DEFAULT_CHUNK_SIZE);
        assert_eq!(parsed.total_len, 4096);
        assert_eq!(parsed.chunk_hashes.len(), 4);

        // And through the CAS itself.
        let mhash = put_manifest(&store, &manifest).unwrap();
        let fetched = get_manifest(&store, &mhash).unwrap();
        assert_eq!(fetched, manifest);
    }

    #[test]
    fn empty_state_and_zero_chunk_size() {
        let (store, _root) = test_store();

        let (manifest, new, reused) = put_chunks(&store, b"", DEFAULT_CHUNK_SIZE).unwrap();
        assert_eq!((new, reused), (0, 0));
        assert_eq!(manifest.chunk_hashes.len(), 0);
        assert_eq!(materialize(&store, &manifest).unwrap(), b"");

        let err = put_chunks(&store, b"x", 0).expect_err("zero chunk size is invalid");
        assert!(err.to_string().contains("chunk_size"), "got: {err}");
    }
}
