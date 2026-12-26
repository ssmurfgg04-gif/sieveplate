//! **sieveplate-store** — Layer 3 of the Sieveplate stack: the
//! Content-Addressable Semantic Store ("the Memory").
//!
//! Three cooperating pieces:
//! 1. [`cas::ContentStore`] — immutable objects addressed by SHA-256.
//!    Actor snapshots, cell templates and declarative system plans all live here.
//! 2. [`eventlog::EventLog`] — append-only, hash-chained system history
//!    (tamper-evident; verified on open).
//! 3. [`datalog`] — embedded Datalog engine for semantic/temporal queries
//!    over the projected event log.

pub mod backup;
pub mod bucket_spec;
pub mod bytepatch;
pub mod cas;
pub mod chunkdedup;
pub mod compress;
pub mod datalog;
pub mod deltachain;
pub mod encrypted;
pub mod error;
pub mod eventlog;
pub mod failpoint;
pub mod fencing;
pub mod gcroots;
pub mod objstore;
pub mod patchchain;
pub mod quorum;
pub mod replica_journal;
pub mod replog;
pub mod savelog;
pub mod scrub;
pub mod session;
#[doc(hidden)]
pub mod tls;

pub use bucket_spec::open_bucket_spec;
pub use cas::{content_hash, ContentStore, Hash, StoreStats};
pub use chunkdedup::{
    chunk_hashes, get_manifest, get_snapshot, materialize, put_chunks, put_manifest, put_snapshot,
    put_snapshot_deferred, put_snapshot_deferred_with_base, snapshot_closure, snapshot_hash,
    ChunkManifest, StoredChunks, DEFAULT_CHUNK_SIZE, SNAPSHOT_CHUNK_THRESHOLD,
};
pub use compress::{compress, decompress, DEFAULT_LEVEL};
pub use datalog::{parse_program, query as datalog_query, Fact, Rule, Term};
pub use deltachain::{
    is_delta_snapshot, put_delta_deferred, resolve_snapshot, DeltaHead, SnapshotChain,
};
pub use encrypted::{AtRestKey, EncryptedEnvelope, ENCRYPTED_OBJECT_VERSION};
pub use error::StoreError;
pub use eventlog::{
    escape_turn_batch_value, expand_turn_batch, expand_turn_batches, facts_from_records,
    pack_turn_batch_entries, push_turn_batch_entry, push_turn_batch_full,
    unescape_turn_batch_value, EventLog, EventRecord, FsyncStats, LogGuard, HOST_SHARD,
    SEGMENT_ROTATE_BYTES, TURN_BATCH_KIND,
};
pub use fencing::{CheckpointStore, FenceError, Held, LeaseConfig, LeaseManager};
pub use objstore::{FsBucket, MemBucket, ObjError, ObjectStore, PutCond, S3Bucket, S3Config};
pub use patchchain::{read_state, StoredState};
pub use quorum::{FaultMode, FaultyBucket, QuorumConfig, QuorumStore};
pub use replog::{LogEntry, LogError, LogLeader, QuorumLog};

/// Run `f` over `items` on up to `workers` threads; results in order.
pub(crate) fn parallel<T: Sync, R: Send>(
    items: &[T],
    workers: usize,
    f: impl Fn(&T) -> R + Sync,
) -> Vec<R> {
    let workers = workers.min(items.len());
    if workers <= 1 {
        return items.iter().map(f).collect();
    }
    let mut done: Vec<(usize, R)> = std::thread::scope(|sc| {
        let hs: Vec<_> = (0..workers)
            .map(|w| {
                let f = &f;
                sc.spawn(move || {
                    items
                        .iter()
                        .enumerate()
                        .skip(w)
                        .step_by(workers)
                        .map(|(i, x)| (i, f(x)))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        hs.into_iter()
            .flat_map(|h| h.join().expect("worker"))
            .collect()
    });
    done.sort_by_key(|(i, _)| *i);
    done.into_iter().map(|(_, r)| r).collect()
}
