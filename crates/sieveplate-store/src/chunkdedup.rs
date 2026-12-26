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
    // Cap the preallocation: total_len comes from a stored manifest, so a
    // hostile or corrupt manifest can claim u64::MAX and a naive capacity
    // would panic (capacity overflow) instead of returning an error. The
    // exact-length check after the loop still rejects a wrong total_len;
    // growth beyond the cap just reallocates for honest large manifests.
    let cap = manifest.total_len.min(64 << 20) as usize;
    let mut out = Vec::with_capacity(cap);
    for hash in &manifest.chunk_hashes {
        let chunk = store.get(hash)?.ok_or_else(|| {
            StoreError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("materialize: chunk {hash} missing from store"),
            ))
        })?;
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

// ---------------------------------------------------------------------
// Snapshot layer: what the engine uses for cell state.
// ---------------------------------------------------------------------

/// States at or above this size are candidates for chunked storage;
/// smaller ones stay one plain object. Chunking is still skipped when
/// it cannot pay for its manifest (see `worth_chunking`), so this is a
/// floor, not a guarantee: at exactly one chunk the manifest is pure
/// overhead, since a single-chunk state is rewritten whole either way.
pub const SNAPSHOT_CHUNK_THRESHOLD: usize = DEFAULT_CHUNK_SIZE;

/// Whether storing `len` bytes chunked can beat storing them whole.
///
/// A chunked revision with a small edit costs one changed chunk plus a
/// JSON manifest (roughly `128 + 70 * n_chunks` bytes: fixed fields plus
/// a 64-char hash per chunk). Chunking therefore only wins when the
/// state is larger than the worst-case edit it can save, one full chunk,
/// plus that manifest: `len > chunk_size + manifest_estimate`. At the
/// old 4 KiB cliff a 2 KiB state with a 100-byte edit was stored whole
/// (2 KiB new bytes); with this rule it is chunked (1 KiB changed chunk
/// plus manifest), while states up to roughly 1.3 KiB stay plain because
/// a manifest would cost more than the dedup could ever save on them.
/// The delta-chain budget in the vat (`DELTA_MIN_BUDGET`) is separate:
/// delta links carry only redo bytes and have no manifest, so its floor
/// does not need to move with this threshold.
fn worth_chunking(len: usize) -> bool {
    if len < SNAPSHOT_CHUNK_THRESHOLD {
        return false;
    }
    let n_chunks = len.div_ceil(DEFAULT_CHUNK_SIZE);
    len > DEFAULT_CHUNK_SIZE + (128 + 70 * n_chunks)
}

const SNAPSHOT_MAGIC: &str = "sieveplate-chunked-snapshot-v1";

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotManifest {
    magic: String,
    #[serde(flatten)]
    manifest: ChunkManifest,
}

fn parse_snapshot_manifest(bytes: &[u8]) -> Option<ChunkManifest> {
    // Cheap pre-check so ordinary states are not JSON-parsed.
    if bytes.first() != Some(&b'{') || bytes.len() > (1 << 24) {
        return None;
    }
    let m: SnapshotManifest = serde_json::from_slice(bytes).ok()?;
    (m.magic == SNAPSHOT_MAGIC).then_some(m.manifest)
}

/// Store cell state, chunk-deduplicated when large. Returns the snapshot
/// hash: the hash of the state itself for small states, the hash of the
/// manifest object for chunked ones. Deferred like `put_deferred`: the
/// caller's `flush()` makes the manifest AND every chunk durable together.
///
/// Every chunk goes through `put_deferred` even when it "already exists":
/// that call re-verifies the on-disk bytes (a torn object from an earlier
/// crash is rewritten), so dedup saves space but never trusts unverified
/// files.
pub fn put_snapshot_deferred(store: &ContentStore, state: &[u8]) -> Result<Hash, StoreError> {
    // A small state that happens to look like a manifest would be misread
    // on the way back; chunk it so it is stored as bytes inside chunks.
    let looks_like_manifest = parse_snapshot_manifest(state).is_some()
        || crate::deltachain::parse_delta_head(state).is_some()
        || crate::patchchain::is_link(state);
    if !worth_chunking(state.len()) && !looks_like_manifest {
        return store.put_deferred(state);
    }
    let refs = chunk_hashes(state, DEFAULT_CHUNK_SIZE);
    for (hash, range) in &refs {
        let stored = store.put_deferred(&state[range.clone()])?;
        debug_assert_eq!(stored, *hash);
    }
    let m = SnapshotManifest {
        magic: SNAPSHOT_MAGIC.into(),
        manifest: ChunkManifest {
            chunk_size: DEFAULT_CHUNK_SIZE,
            total_len: state.len() as u64,
            chunk_hashes: refs.into_iter().map(|(h, _)| h).collect(),
        },
    };
    store.put_deferred(&serde_json::to_vec(&m)?)
}

/// [`put_snapshot_deferred`] with an explicit base snapshot.
///
/// Chunked path (states worth chunking, see `worth_chunking`): chunks the
/// store already holds (verified by content hash name) are referenced
/// from the new manifest without rewriting, so storing a mostly
/// unchanged successor snapshot only writes the changed chunks plus
/// the manifest. This is the delta path used by vat eviction when a
/// live entry knows its last snapshot hash: unchanged regions cost
/// zero new bytes, changed regions cost their chunks. Small states
/// keep the plain whole-object path (a manifest would cost more than
/// it saves). The manifest format is identical, so restore, closure
/// and GC treat the result exactly like a normal chunked snapshot.
/// (States too small to chunk profitably keep the plain path below.)
pub fn put_snapshot_deferred_with_base(
    store: &ContentStore,
    state: &[u8],
    base: Option<&str>,
) -> Result<Hash, StoreError> {
    let Some(_base) = base else {
        return put_snapshot_deferred(store, state);
    };
    let looks_like_manifest = parse_snapshot_manifest(state).is_some()
        || crate::deltachain::parse_delta_head(state).is_some()
        || crate::patchchain::is_link(state);
    if !worth_chunking(state.len()) && !looks_like_manifest {
        return store.put_deferred(state);
    }
    let refs = chunk_hashes(state, DEFAULT_CHUNK_SIZE);
    for (hash, range) in &refs {
        if !store.has(hash) {
            let stored = store.put_deferred(&state[range.clone()])?;
            debug_assert_eq!(stored, *hash);
        }
    }
    let m = SnapshotManifest {
        magic: SNAPSHOT_MAGIC.into(),
        manifest: ChunkManifest {
            chunk_size: DEFAULT_CHUNK_SIZE,
            total_len: state.len() as u64,
            chunk_hashes: refs.into_iter().map(|(h, _)| h).collect(),
        },
    };
    store.put_deferred(&serde_json::to_vec(&m)?)
}

/// A chunked state this process has stored or read back, remembered so that
/// the next one only touches what changed.
///
/// [`put_snapshot_deferred`] knows nothing about the state before: it opens,
/// reads and syncs every chunk again, a thousand files for a 1 MiB state of
/// which one byte changed. Whoever still has the state before can do better:
/// a chunk with the same bytes in the same place is the object that state
/// already rests on. What is written is the same, manifest format included.
#[derive(Debug, Clone)]
pub struct StoredChunks {
    hash: Hash,
    len: usize,
    /// Checksum of the state, to tell a caller's mistake from the state.
    sum: u64,
    /// Content hash of every chunk, in order.
    chunks: Vec<[u8; 32]>,
}

fn checksum(state: &[u8]) -> u64 {
    use std::hash::BuildHasher;
    foldhash::quality::FixedState::with_seed(0x5e1e).hash_one(state)
}

impl StoredChunks {
    /// [`put_snapshot_deferred`], remembering the chunks. `None`: a state
    /// that is stored in one piece.
    pub fn put(store: &ContentStore, state: &[u8]) -> Result<(Hash, Option<Self>), StoreError> {
        if !worth_chunking(state.len()) {
            return Ok((put_snapshot_deferred(store, state)?, None));
        }
        Self::store(store, state, |_| None)
    }

    /// The chunks of `state`, which was read from the snapshot `hash`.
    /// `None`: it is not stored in chunks, or not as these bytes.
    pub fn find(store: &ContentStore, hash: &str, state: &[u8]) -> Option<Self> {
        if !worth_chunking(state.len()) {
            return None;
        }
        let m = parse_snapshot_manifest(&store.get(hash).ok()??)?;
        let refs = chunk_hashes(state, DEFAULT_CHUNK_SIZE);
        let same = m.chunk_size == DEFAULT_CHUNK_SIZE
            && m.total_len == state.len() as u64
            && refs.iter().map(|(h, _)| h).eq(&m.chunk_hashes);
        let chunks = refs.iter().map(|(h, _)| raw(h)).collect::<Option<_>>()?;
        same.then(|| Self {
            hash: hash.into(),
            len: state.len(),
            sum: checksum(state),
            chunks,
        })
    }

    /// The snapshot hash.
    pub fn hash(&self) -> &Hash {
        &self.hash
    }

    /// Is this the state that is stored here?
    pub fn holds(&self, state: &[u8]) -> bool {
        self.len == state.len() && self.sum == checksum(state)
    }

    /// Store `new`, which `old`, the state stored here, was changed to.
    /// Deferred: durable with the caller's `flush()`, like the state before
    /// it if that has not been flushed yet.
    pub fn put_next(
        &self,
        store: &ContentStore,
        old: &[u8],
        new: &[u8],
    ) -> Result<(Hash, Option<Self>), StoreError> {
        if !self.holds(old) || !worth_chunking(new.len()) {
            return Self::put(store, new);
        }
        if old == new {
            return Ok((self.hash.clone(), Some(self.clone())));
        }
        let mut before = old.chunks(DEFAULT_CHUNK_SIZE).zip(&self.chunks);
        Self::store(store, new, |chunk| {
            before.next().filter(|(c, _)| *c == chunk).map(|(_, h)| *h)
        })
    }

    /// Store `state`; `known` is asked for each chunk in turn, and gives the
    /// hash of one that is stored already.
    fn store(
        store: &ContentStore,
        state: &[u8],
        mut known: impl FnMut(&[u8]) -> Option<[u8; 32]>,
    ) -> Result<(Hash, Option<Self>), StoreError> {
        let mut chunks = Vec::with_capacity(state.len().div_ceil(DEFAULT_CHUNK_SIZE));
        for chunk in state.chunks(DEFAULT_CHUNK_SIZE) {
            chunks.push(match known(chunk) {
                Some(hash) => hash,
                None => {
                    let hash = store.put_deferred(chunk)?;
                    raw(&hash).ok_or_else(|| {
                        StoreError::Io(std::io::Error::other(format!("bad hash {hash}")))
                    })?
                }
            });
        }
        let m = SnapshotManifest {
            magic: SNAPSHOT_MAGIC.into(),
            manifest: ChunkManifest {
                chunk_size: DEFAULT_CHUNK_SIZE,
                total_len: state.len() as u64,
                chunk_hashes: chunks.iter().map(hex::encode).collect(),
            },
        };
        let hash = store.put_deferred(&serde_json::to_vec(&m)?)?;
        let stored = Self {
            hash: hash.clone(),
            len: state.len(),
            sum: checksum(state),
            chunks,
        };
        Ok((hash, Some(stored)))
    }
}

/// A content hash as bytes.
fn raw(hash: &str) -> Option<[u8; 32]> {
    let mut out = [0u8; 32];
    hex::decode_to_slice(hash, &mut out).ok()?;
    Some(out)
}

/// The hash [`put_snapshot`] would return for `state`, without storing it.
pub fn snapshot_hash(state: &[u8]) -> Result<Hash, StoreError> {
    let looks_like_manifest = parse_snapshot_manifest(state).is_some()
        || crate::deltachain::parse_delta_head(state).is_some()
        || crate::patchchain::is_link(state);
    if !worth_chunking(state.len()) && !looks_like_manifest {
        return Ok(crate::content_hash(state));
    }
    let m = SnapshotManifest {
        magic: SNAPSHOT_MAGIC.into(),
        manifest: ChunkManifest {
            chunk_size: DEFAULT_CHUNK_SIZE,
            total_len: state.len() as u64,
            chunk_hashes: chunk_hashes(state, DEFAULT_CHUNK_SIZE)
                .into_iter()
                .map(|(h, _)| h)
                .collect(),
        },
    };
    Ok(crate::content_hash(&serde_json::to_vec(&m)?))
}

/// [`put_snapshot_deferred`] + flush: durable on return.
pub fn put_snapshot(store: &ContentStore, state: &[u8]) -> Result<Hash, StoreError> {
    let h = put_snapshot_deferred(store, state)?;
    store.flush()?;
    Ok(h)
}

/// Read cell state by snapshot hash (plain or chunked). `Ok(None)` if the
/// snapshot object is absent; a missing chunk or any hash mismatch is an
/// error, never a silent truncation.
pub fn get_snapshot(store: &ContentStore, hash: &str) -> Result<Option<Vec<u8>>, StoreError> {
    let Some(bytes) = store.get(hash)? else {
        return Ok(None);
    };
    if crate::patchchain::is_link(&bytes) {
        return crate::patchchain::read_state(store, hash);
    }
    if crate::deltachain::parse_delta_head(&bytes).is_some() {
        return Err(StoreError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "snapshot {hash} is a delta chain head: materialize it through the cell \
                 (deltachain::resolve_snapshot + Cell::apply_delta)"
            ),
        )));
    }
    get_snapshot_plain(store, hash, bytes).map(Some)
}

/// Plain/chunked snapshot bytes from an already-read object.
pub(crate) fn get_snapshot_plain(
    store: &ContentStore,
    _hash: &str,
    bytes: Vec<u8>,
) -> Result<Vec<u8>, StoreError> {
    match parse_snapshot_manifest(&bytes) {
        Some(m) => materialize(store, &m),
        None => Ok(bytes),
    }
}

/// Hashes (manifest + chunks) a snapshot depends on; for reachability.
pub fn snapshot_closure(store: &ContentStore, hash: &str) -> Result<Vec<Hash>, StoreError> {
    let mut out = vec![hash.to_string()];
    if let Some(bytes) = store.get(hash)? {
        if let Some(m) = parse_snapshot_manifest(&bytes) {
            out.extend(m.chunk_hashes);
        }
    }
    Ok(out)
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
        let root = std::env::temp_dir().join(format!("sp-chunkdedup-{}-{seq}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let store = ContentStore::open(&root).expect("open test store");
        (store, root)
    }

    /// On-disk object path (git-style 2-char fan-out under `objects/`).
    fn object_path(root: &std::path::Path, hash: &str) -> PathBuf {
        root.join("objects").join(&hash[..2]).join(&hash[2..])
    }

    #[test]
    fn snapshot_hash_matches_what_storing_returns() {
        let (store, _root) = test_store();
        let mut big = vec![0u8; 200 * 1024];
        getrandom::fill(&mut big).unwrap();
        // A state that looks like a manifest is stored chunked.
        let h = put_snapshot(&store, &big).unwrap();
        let tricky = store.get(&h).unwrap().unwrap();
        for s in [&b""[..], b"small", &big, &tricky] {
            assert_eq!(snapshot_hash(s).unwrap(), put_snapshot(&store, s).unwrap());
        }
    }

    #[test]
    fn snapshot_round_trips_and_dedups_large_states() {
        let (store, _root) = test_store();
        let mut state = vec![0u8; 64 * 1024];
        getrandom::fill(&mut state).unwrap();
        let h1 = put_snapshot(&store, &state).unwrap();
        let before = store.stats().unwrap().bytes;
        assert_eq!(get_snapshot(&store, &h1).unwrap().unwrap(), state);
        // Edit 100 bytes: the new revision adds ~1 chunk + a manifest, not 64 KiB.
        state[5000..5100].fill(7);
        let h2 = put_snapshot(&store, &state).unwrap();
        assert_ne!(h1, h2);
        let added = store.stats().unwrap().bytes - before;
        assert!(
            added < 8 * 1024,
            "incremental cost {added} B should be ~1 chunk + manifest"
        );
        assert_eq!(get_snapshot(&store, &h2).unwrap().unwrap(), state);
        // Old revision still readable.
        assert_eq!(get_snapshot(&store, &h1).unwrap().unwrap().len(), 64 * 1024);
    }

    #[test]
    fn with_base_skips_existing_chunks_and_round_trips() {
        let (store, _root) = test_store();
        let mut state = vec![0u8; 64 * 1024];
        getrandom::fill(&mut state).unwrap();
        let h1 = put_snapshot(&store, &state).unwrap();
        let before = store.stats().unwrap().bytes;
        state[5000..5100].fill(7);
        let h2 = put_snapshot_deferred_with_base(&store, &state, Some(&h1)).unwrap();
        store.flush().unwrap();
        assert_ne!(h1, h2);
        let added = store.stats().unwrap().bytes - before;
        assert!(
            added < 8 * 1024,
            "delta cost {added} B should be ~1 chunk + manifest"
        );
        assert_eq!(get_snapshot(&store, &h2).unwrap().unwrap(), state);
        // No base behaves like the plain deferred path.
        let hs = put_snapshot_deferred_with_base(&store, b"tiny", None).unwrap();
        store.flush().unwrap();
        assert_eq!(hs, content_hash(b"tiny"));
    }

    #[test]
    fn two_kib_state_with_small_edit_dedups_instead_of_storing_whole() {
        let (store, _root) = test_store();
        let mut state: Vec<u8> = (0..2048).map(|i| (i % 251) as u8).collect();
        let original = state.clone();
        let h1 = put_snapshot(&store, &state).unwrap();
        assert_ne!(
            h1,
            content_hash(&state),
            "a 2 KiB state must be chunked (manifest hash), not stored whole"
        );
        assert_eq!(get_snapshot(&store, &h1).unwrap().unwrap(), original);

        // Small edit strictly inside chunk 0: chunk 1 is reused via the base.
        state[100..200].fill(7);
        let before = store.stats().unwrap().bytes;
        let h2 = put_snapshot_deferred_with_base(&store, &state, Some(&h1)).unwrap();
        store.flush().unwrap();
        let added = store.stats().unwrap().bytes - before;
        eprintln!(
            "2 KiB state, 100-byte edit: incremental cost {added} B \
             (whole rewrite would be 2048 B; manifest included)"
        );
        assert_ne!(h1, h2);
        assert!(
            added < 2048,
            "incremental cost {added} B must beat storing the 2 KiB state whole"
        );
        assert_eq!(get_snapshot(&store, &h2).unwrap().unwrap(), state);
        assert_eq!(
            get_snapshot(&store, &h1).unwrap().unwrap(),
            original,
            "previous revision must still round-trip"
        );
    }

    #[test]
    fn tiny_and_single_chunk_states_stay_plain_and_round_trip() {
        let (store, _root) = test_store();
        // Empty, tiny, exactly one chunk, and a two-chunk state too small
        // for chunking to beat its manifest all stay plain whole objects.
        let cases: Vec<Vec<u8>> = vec![
            Vec::new(),
            b"tiny".to_vec(),
            (0..DEFAULT_CHUNK_SIZE).map(|i| (i % 251) as u8).collect(),
            (0..1200).map(|i| (i % 251) as u8).collect(),
        ];
        for state in &cases {
            let h = put_snapshot(&store, state).unwrap();
            assert_eq!(
                h,
                content_hash(state),
                "{}-byte state must stay a plain object",
                state.len()
            );
            assert_eq!(get_snapshot(&store, &h).unwrap().unwrap(), *state);
        }
        // Just under 2 KiB is already worth chunking: manifest hash, and
        // the bytes still round-trip exactly.
        let state: Vec<u8> = (0..2047).map(|i| (i % 251) as u8).collect();
        let h = put_snapshot(&store, &state).unwrap();
        assert_ne!(h, content_hash(&state), "2047-byte state must be chunked");
        assert_eq!(get_snapshot(&store, &h).unwrap().unwrap(), state);
    }

    #[test]
    fn small_states_stay_plain_objects() {
        let (store, _root) = test_store();
        let h = put_snapshot(&store, b"tiny").unwrap();
        assert_eq!(h, content_hash(b"tiny"));
        assert_eq!(get_snapshot(&store, &h).unwrap().unwrap(), b"tiny");
        assert_eq!(get_snapshot(&store, &"0".repeat(64)).unwrap(), None);
    }

    #[test]
    fn state_that_looks_like_a_manifest_is_not_misread() {
        let (store, _root) = test_store();
        let (inner, _, _) = put_chunks(&store, &vec![9u8; 5000], 1024).unwrap();
        let evil = serde_json::to_vec(&SnapshotManifest {
            magic: SNAPSHOT_MAGIC.into(),
            manifest: inner,
        })
        .unwrap();
        let h = put_snapshot(&store, &evil).unwrap();
        assert_eq!(get_snapshot(&store, &h).unwrap().unwrap(), evil);
    }

    #[test]
    fn missing_or_corrupt_chunk_is_an_error_not_truncation() {
        let (store, root) = test_store();
        let mut state = vec![0u8; 8192];
        getrandom::fill(&mut state).unwrap();
        let h = put_snapshot(&store, &state).unwrap();
        let first = content_hash(&state[..1024]);
        fs::remove_file(object_path(&root, &first)).ok();
        // object_path layout varies; fall back to deleting through the store
        store.delete(&first).unwrap();
        assert!(get_snapshot(&store, &h).is_err());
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

    fn noise(len: usize, seed: u64) -> Vec<u8> {
        let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let next = |_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 32) as u8
        };
        (0..len).map(next).collect()
    }

    /// Building on the state before gives the very snapshot that storing the
    /// state as a whole gives, whatever changed, and writes only that.
    #[test]
    fn the_next_state_is_stored_as_ever_but_only_what_changed_is_written() {
        let dir = std::env::temp_dir().join(format!("sp-next-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = ContentStore::open(dir.join("a")).unwrap();
        let whole = ContentStore::open(dir.join("b")).unwrap();
        let mut state = noise(100_000, 1);
        let (_, at) = StoredChunks::put(&store, &state).unwrap();
        let mut at = at.unwrap();
        store.flush().unwrap();
        type Change = fn(&mut Vec<u8>);
        let changes: [(Change, usize); 10] = [
            (|s| s[50_000] ^= 1, 2),
            (|_| {}, 0),
            (|s| s[1023..1025].fill(7), 3),
            (|s| s.push(9), 2),
            (|s| s.truncate(99_999), 2),
            (|s| s.truncate(97 * 1024), 1),
            (|s| s.truncate(97 * 1024 - 700), 2),
            (|s| s.extend(noise(3000, 5)), 5),
            (|s| s[2048..4096].copy_from_slice(&noise(2048, 6)), 3),
            (|s| *s = noise(2_000, 7), 3),
        ];
        for (i, (change, written)) in changes.into_iter().enumerate() {
            let old = state.clone();
            change(&mut state);
            let before = store.stats().unwrap();
            let (h, next) = at.put_next(&store, &old, &state).unwrap();
            store.flush().unwrap();
            let after = store.stats().unwrap();
            assert_eq!(after.objects - before.objects, written as u64, "change {i}");
            assert_eq!(h, put_snapshot(&whole, &state).unwrap(), "change {i}");
            assert_eq!(get_snapshot(&store, &h).unwrap().unwrap(), state);
            // Found again after a restart, but not for another state.
            let found = StoredChunks::find(&store, &h, &state).unwrap();
            assert!(found.holds(&state) && found.hash() == &h);
            assert!(StoredChunks::find(&store, &h, &noise(state.len(), 8)).is_none());
            at = next.unwrap();
        }
        // Built on a state that is not the one stored: everything is written.
        let (h, _) = at.put_next(&store, &noise(2_000, 9), &state).unwrap();
        assert_eq!(&h, at.hash());
        let (h, none) = at.put_next(&store, &state, b"small").unwrap();
        assert!(none.is_none());
        assert_eq!(get_snapshot(&store, &h).unwrap().unwrap(), b"small");
    }
}
