//! Delta snapshot chains: incremental durable cell state.
//!
//! A full snapshot of a large cell costs serialization + hashing of the
//! whole state on every durable turn. A cell that can describe "what
//! changed since the last commit" instead commits a small **delta object**
//! chained to a full **base** snapshot:
//!
//! ```text
//! base (full snapshot, plain or chunked) <- head#1 <- head#2 <- ... <- head#n
//! ```
//!
//! Each head is a small JSON object in the CAS naming its `base`, its `prev`
//! (the previous head, or the base for `dseq = 1`), its `dseq` and the hash
//! of its `delta` payload (opaque cell bytes, stored as its own object). The
//! head hash is what a `turn.ok` record's `snap` attribute points at, so
//! every existing "latest snapshot of this cell" reader (recovery, wake,
//! checkpoints, gc roots) keeps working on one hash. Because every link is a
//! 64-hex string inside the head object, the gc / scrub closure walk keeps
//! the whole live chain reachable without knowing this format.
//!
//! Materializing a chain = restore the base, then apply every delta in
//! order; that needs the cell's own `apply_delta`, so this layer only
//! resolves and hash-verifies the chain ([`resolve_snapshot`]); the engine
//! applies it. [`crate::get_snapshot`] refuses a delta head (it cannot
//! return plain state bytes for it) instead of silently returning garbage.

use crate::cas::{content_hash, ContentStore, Hash};
use crate::chunkdedup::get_snapshot_plain;
use crate::error::StoreError;

const DELTA_MAGIC: &str = "sieveplate-delta-snapshot-v1";

/// Upper bound on chain length accepted when resolving (defence against a
/// corrupt or hostile cycle; the engine checkpoints long before this).
pub const MAX_CHAIN_LEN: u64 = 4096;

/// A delta head object as stored in the CAS.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeltaHead {
    magic: String,
    /// Full snapshot this chain is rooted at.
    pub base: Hash,
    /// Previous head (or `base` when `dseq == 1`).
    pub prev: Hash,
    /// Position in the chain, 1-based.
    pub dseq: u64,
    /// Hash of the delta payload object.
    pub delta: Hash,
    /// Byte length of the delta payload.
    pub delta_len: u64,
    /// Sum of delta payload bytes from `dseq = 1` up to and including this.
    pub chain_bytes: u64,
}

/// Parse `bytes` as a delta head, if it is one.
pub fn parse_delta_head(bytes: &[u8]) -> Option<DeltaHead> {
    if bytes.first() != Some(&b'{') || bytes.len() > 4096 {
        return None;
    }
    let h: DeltaHead = serde_json::from_slice(bytes).ok()?;
    (h.magic == DELTA_MAGIC).then_some(h)
}

/// A resolved, hash-verified snapshot: base state bytes + deltas in apply
/// order. A plain (non-chain) snapshot resolves with `deltas` empty and
/// `head == base`.
#[derive(Debug, Clone)]
pub struct SnapshotChain {
    pub head: Hash,
    pub base: Hash,
    pub base_bytes: Vec<u8>,
    pub deltas: Vec<Vec<u8>>,
    /// `dseq` of the head (0 for a plain snapshot).
    pub dseq: u64,
    /// Accumulated delta payload bytes on the chain.
    pub chain_bytes: u64,
}

impl SnapshotChain {
    pub fn is_delta(&self) -> bool {
        !self.deltas.is_empty()
    }
}

fn corrupt(hash: &str, why: String) -> StoreError {
    StoreError::Integrity {
        expected: format!("delta chain at {hash}"),
        found: why,
    }
}

/// The state an already read object holds or, as a link of a
/// [`crate::patchchain`], leads to.
fn whole_state(store: &ContentStore, hash: &str, object: Vec<u8>) -> Result<Vec<u8>, StoreError> {
    if crate::patchchain::is_link(&object) {
        return crate::patchchain::read_state(store, hash)?
            .ok_or_else(|| corrupt(hash, "it is gone".into()));
    }
    get_snapshot_plain(store, hash, object)
}

/// Stage one delta link (deferred, like `put_snapshot_deferred`: the
/// caller's `flush()` makes the payload AND the head durable together).
/// Returns `(head_hash, delta_payload_hash)`.
pub fn put_delta_deferred(
    store: &ContentStore,
    base: &str,
    prev: &str,
    dseq: u64,
    prev_chain_bytes: u64,
    delta: &[u8],
) -> Result<(Hash, Hash), StoreError> {
    let dh = store.put_deferred(delta)?;
    let head = DeltaHead {
        magic: DELTA_MAGIC.into(),
        base: base.to_string(),
        prev: prev.to_string(),
        dseq,
        delta: dh.clone(),
        delta_len: delta.len() as u64,
        chain_bytes: prev_chain_bytes + delta.len() as u64,
    };
    let hh = store.put_deferred(&serde_json::to_vec(&head)?)?;
    Ok((hh, dh))
}

/// Resolve the snapshot named by `hash`: a plain/chunked snapshot or a
/// delta chain. `Ok(None)` if the named object is absent; any missing link,
/// hash mismatch or inconsistent link (`base`, `dseq`, `chain_bytes`) is an
/// error, never a silently shorter state.
pub fn resolve_snapshot(
    store: &ContentStore,
    hash: &str,
) -> Result<Option<SnapshotChain>, StoreError> {
    let Some(first) = store.get(hash)? else {
        return Ok(None);
    };
    let Some(head) = parse_delta_head(&first) else {
        let base_bytes = whole_state(store, hash, first)?;
        return Ok(Some(SnapshotChain {
            head: hash.to_string(),
            base: hash.to_string(),
            base_bytes,
            deltas: Vec::new(),
            dseq: 0,
            chain_bytes: 0,
        }));
    };
    if head.dseq == 0 || head.dseq > MAX_CHAIN_LEN {
        return Err(corrupt(hash, format!("dseq {} out of range", head.dseq)));
    }
    let (base, top_dseq, top_bytes) = (head.base.clone(), head.dseq, head.chain_bytes);
    let mut rev: Vec<Vec<u8>> = Vec::with_capacity(head.dseq as usize);
    let mut cur = head;
    let mut cur_hash = hash.to_string();
    loop {
        if cur.base != base {
            return Err(corrupt(&cur_hash, "link names a different base".into()));
        }
        let payload = store
            .get(&cur.delta)?
            .ok_or_else(|| corrupt(&cur_hash, format!("delta payload {} missing", cur.delta)))?;
        if content_hash(&payload) != cur.delta || payload.len() as u64 != cur.delta_len {
            return Err(corrupt(&cur_hash, "delta payload mismatch".into()));
        }
        let before = cur
            .chain_bytes
            .checked_sub(cur.delta_len)
            .ok_or_else(|| corrupt(&cur_hash, "chain_bytes smaller than delta".into()))?;
        rev.push(payload);
        if cur.dseq == 1 {
            if cur.prev != base || before != 0 {
                return Err(corrupt(
                    &cur_hash,
                    "first link does not sit on the base".into(),
                ));
            }
            break;
        }
        let prev_bytes = store
            .get(&cur.prev)?
            .ok_or_else(|| corrupt(&cur_hash, format!("previous link {} missing", cur.prev)))?;
        let prev = parse_delta_head(&prev_bytes)
            .ok_or_else(|| corrupt(&cur_hash, "previous link is not a delta head".into()))?;
        if prev.dseq + 1 != cur.dseq || prev.chain_bytes != before {
            return Err(corrupt(
                &cur_hash,
                "link sequence/bytes discontinuity".into(),
            ));
        }
        cur_hash = cur.prev.clone();
        cur = prev;
    }
    let base_obj = store
        .get(&base)?
        .ok_or_else(|| corrupt(hash, format!("base snapshot {base} missing")))?;
    if parse_delta_head(&base_obj).is_some() {
        return Err(corrupt(hash, "base is itself a delta head".into()));
    }
    let base_bytes = whole_state(store, &base, base_obj)?;
    rev.reverse();
    Ok(Some(SnapshotChain {
        head: hash.to_string(),
        base,
        base_bytes,
        deltas: rev,
        dseq: top_dseq,
        chain_bytes: top_bytes,
    }))
}

/// True if `hash` names a delta head (cheap: one object read).
pub fn is_delta_snapshot(store: &ContentStore, hash: &str) -> Result<bool, StoreError> {
    Ok(store
        .get(hash)?
        .is_some_and(|b| parse_delta_head(&b).is_some()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> ContentStore {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!("sp-dchain-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        ContentStore::open(&root).unwrap()
    }

    #[test]
    fn chain_resolves_in_order_and_detects_breaks() {
        let s = store();
        let base = crate::put_snapshot(&s, &vec![7u8; 10_000]).unwrap();
        let (h1, _) = put_delta_deferred(&s, &base, &base, 1, 0, b"one").unwrap();
        let (h2, d2) = put_delta_deferred(&s, &base, &h1, 2, 3, b"two!").unwrap();
        s.flush().unwrap();
        let c = resolve_snapshot(&s, &h2).unwrap().unwrap();
        assert_eq!(c.base, base);
        assert_eq!(c.base_bytes, vec![7u8; 10_000]);
        assert_eq!(c.deltas, vec![b"one".to_vec(), b"two!".to_vec()]);
        assert_eq!((c.dseq, c.chain_bytes), (2, 7));
        assert!(is_delta_snapshot(&s, &h2).unwrap());
        assert!(!is_delta_snapshot(&s, &base).unwrap());
        // get_snapshot refuses a delta head instead of returning its JSON.
        assert!(crate::get_snapshot(&s, &h2).is_err());
        // Plain snapshots resolve with no deltas.
        let p = resolve_snapshot(&s, &base).unwrap().unwrap();
        assert!(!p.is_delta());
        // A missing middle payload is an error, not a shorter state.
        let path = s.root_dir().join("objects").join(&d2[..2]).join(&d2[2..]);
        std::fs::remove_file(path).unwrap();
        assert!(resolve_snapshot(&s, &h2).is_err());
        // Wrong sequence number on a link is rejected.
        let (bad, _) = put_delta_deferred(&s, &base, &h1, 5, 3, b"x").unwrap();
        s.flush().unwrap();
        assert!(resolve_snapshot(&s, &bad).is_err());
    }
}
