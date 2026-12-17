//! Fuzz target: snapshot / chunk-manifest parsing.
//!
//! Exercises, in order:
//! 1. `ChunkManifest` JSON parsing (the exact parser `get_manifest`
//!     uses on CAS bytes), then `materialize` of the parsed manifest
//!     against an empty store. That path must fail cleanly on a hostile
//!     `total_len` or chunk list (missing chunk), never panic on
//!     capacity arithmetic: see the capped preallocation in
//!     `chunkdedup::materialize`.
//! 2. `chunk_hashes` with the manifest's chunk size. Zero is a
//!     documented caller-bug panic in that API, so the target skips it
//!     (guard: 1..=16 MiB chunk sizes only).
//! 3. The private snapshot-manifest parser, reached through the public
//!     `get_snapshot` (which also tries the delta-head parser): small
//!     `{`-prefixed inputs are stored in a throwaway CAS and read back
//!     as a snapshot. Bounded to 1 MiB inputs to cap per-iteration IO.

#![no_main]

use libfuzzer_sys::fuzz_target;
use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};

use sieveplate_store::chunkdedup::{get_snapshot, materialize};
use sieveplate_store::{chunk_hashes, ChunkManifest, ContentStore};

thread_local! {
    static EMPTY_STORE: RefCell<Option<(std::path::PathBuf, ContentStore)>> =
        const { RefCell::new(None) };
}

fn with_empty_store<R>(f: impl FnOnce(&ContentStore) -> R) -> R {
    EMPTY_STORE.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.is_none() {
            let dir = std::env::temp_dir()
                .join(format!("sieve-fuzz-manifest-empty-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let store = ContentStore::open(dir.clone()).expect("open empty fuzz store");
            *slot = Some((dir, store));
        }
        let (_dir, store) = slot.as_ref().expect("empty fuzz store initialized");
        f(store)
    })
}

static SNAPSHOT_COUNTER: AtomicU64 = AtomicU64::new(0);

fn snapshot_roundtrip(data: &[u8]) {
    let n = SNAPSHOT_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "sieve-fuzz-manifest-snap-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    if let Ok(store) = ContentStore::open(dir.clone()) {
        if let Ok(hash) = store.put(data) {
            let _ = get_snapshot(&store, &hash);
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

fuzz_target!(|data: &[u8]| {
    if let Ok(manifest) = serde_json::from_slice::<ChunkManifest>(data) {
        with_empty_store(|store| {
            let _ = materialize(store, &manifest);
        });
        if manifest.chunk_size >= 1 && manifest.chunk_size <= (1 << 24) {
            let _ = chunk_hashes(data, manifest.chunk_size);
        }
    }

    if data.first() == Some(&b'{') && data.len() <= (1 << 20) {
        snapshot_roundtrip(data);
    }
});
