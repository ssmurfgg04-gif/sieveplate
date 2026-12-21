//! Optimistic MVCC and persistent structural-sharing map for speculative turns.
//!
//! - [`PersistentMap<K, V>`]: O(1) `snapshot()` via `Arc`-shared HAMT nodes.
//! - [`MvccStore<K, V>`]: Versioned optimistic concurrency control with
//!   [`SpeculativeTurn`] read/write tracking and atomic [`MvccStore::commit`].

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use parking_lot::RwLock;

const BITS_PER_LEVEL: u32 = 5;
const LEVEL_MASK: u64 = (1 << BITS_PER_LEVEL) - 1;
const MAX_DEPTH: u32 = 13; // 13 * 5 = 65 bits >= 64-bit hash

fn hash_key<K: Hash>(key: &K) -> u64 {
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    hasher.finish()
}

#[derive(Debug, Clone)]
enum Node<K, V> {
    Empty,
    Leaf {
        hash: u64,
        entries: Vec<(K, V)>,
    },
    Branch {
        bitmap: u32,
        children: Vec<Arc<Node<K, V>>>,
    },
}

impl<K: Eq + Hash + Clone, V: Clone> Node<K, V> {
    fn get(&self, hash: u64, key: &K, depth: u32) -> Option<&V> {
        match self {
            Node::Empty => None,
            Node::Leaf { hash: h, entries } => {
                if *h != hash {
                    return None;
                }
                entries.iter().find(|(k, _)| k == key).map(|(_, v)| v)
            }
            Node::Branch { bitmap, children } => {
                let idx = ((hash >> (depth * BITS_PER_LEVEL)) & LEVEL_MASK) as u32;
                let bit = 1u32 << idx;
                if bitmap & bit == 0 {
                    return None;
                }
                let pos = (bitmap & (bit - 1)).count_ones() as usize;
                children[pos].get(hash, key, depth + 1)
            }
        }
    }

    fn insert(node: &Arc<Self>, hash: u64, key: K, value: V, depth: u32) -> (Arc<Self>, Option<V>) {
        match node.as_ref() {
            Node::Empty => (
                Arc::new(Node::Leaf {
                    hash,
                    entries: vec![(key, value)],
                }),
                None,
            ),
            Node::Leaf { hash: h, entries } => {
                if *h == hash {
                    let mut new_entries = entries.clone();
                    if let Some(pos) = new_entries.iter().position(|(k, _)| k == &key) {
                        let old = std::mem::replace(&mut new_entries[pos].1, value);
                        return (
                            Arc::new(Node::Leaf {
                                hash: *h,
                                entries: new_entries,
                            }),
                            Some(old),
                        );
                    }
                    new_entries.push((key, value));
                    return (
                        Arc::new(Node::Leaf {
                            hash: *h,
                            entries: new_entries,
                        }),
                        None,
                    );
                }

                // Split leaf into a branch and re-insert both.
                if depth >= MAX_DEPTH {
                    // Fallback: should not happen with 64-bit hashes, but safe.
                    let mut new_entries = entries.clone();
                    new_entries.push((key, value));
                    return (
                        Arc::new(Node::Leaf {
                            hash: *h,
                            entries: new_entries,
                        }),
                        None,
                    );
                }

                let existing_idx = ((*h >> (depth * BITS_PER_LEVEL)) & LEVEL_MASK) as u32;
                let branch = Arc::new(Node::Branch {
                    bitmap: 1u32 << existing_idx,
                    children: vec![Arc::clone(node)],
                });
                Self::insert(&branch, hash, key, value, depth)
            }
            Node::Branch { bitmap, children } => {
                let idx = ((hash >> (depth * BITS_PER_LEVEL)) & LEVEL_MASK) as u32;
                let bit = 1u32 << idx;
                let pos = (bitmap & (bit - 1)).count_ones() as usize;

                if bitmap & bit == 0 {
                    let new_leaf = Arc::new(Node::Leaf {
                        hash,
                        entries: vec![(key, value)],
                    });
                    let mut new_children = children.clone();
                    new_children.insert(pos, new_leaf);
                    (
                        Arc::new(Node::Branch {
                            bitmap: bitmap | bit,
                            children: new_children,
                        }),
                        None,
                    )
                } else {
                    let (new_child, old) =
                        Self::insert(&children[pos], hash, key, value, depth + 1);
                    let mut new_children = children.clone();
                    new_children[pos] = new_child;
                    (
                        Arc::new(Node::Branch {
                            bitmap: *bitmap,
                            children: new_children,
                        }),
                        old,
                    )
                }
            }
        }
    }

    fn remove(node: &Arc<Self>, hash: u64, key: &K, depth: u32) -> (Arc<Self>, Option<V>) {
        match node.as_ref() {
            Node::Empty => (Arc::clone(node), None),
            Node::Leaf { hash: h, entries } => {
                if *h != hash {
                    return (Arc::clone(node), None);
                }
                if let Some(pos) = entries.iter().position(|(k, _)| k == key) {
                    let mut new_entries = entries.clone();
                    let (_, old) = new_entries.swap_remove(pos);
                    if new_entries.is_empty() {
                        (Arc::new(Node::Empty), Some(old))
                    } else {
                        (
                            Arc::new(Node::Leaf {
                                hash: *h,
                                entries: new_entries,
                            }),
                            Some(old),
                        )
                    }
                } else {
                    (Arc::clone(node), None)
                }
            }
            Node::Branch { bitmap, children } => {
                let idx = ((hash >> (depth * BITS_PER_LEVEL)) & LEVEL_MASK) as u32;
                let bit = 1u32 << idx;
                if bitmap & bit == 0 {
                    return (Arc::clone(node), None);
                }
                let pos = (bitmap & (bit - 1)).count_ones() as usize;
                let (new_child, old) = Self::remove(&children[pos], hash, key, depth + 1);
                if old.is_none() {
                    return (Arc::clone(node), None);
                }
                if matches!(new_child.as_ref(), Node::Empty) {
                    let new_bitmap = bitmap & !bit;
                    if new_bitmap == 0 {
                        return (Arc::new(Node::Empty), old);
                    }
                    let mut new_children = children.clone();
                    new_children.remove(pos);
                    if new_children.len() == 1
                        && matches!(new_children[0].as_ref(), Node::Leaf { .. })
                    {
                        return (new_children.into_iter().next().unwrap(), old);
                    }
                    (
                        Arc::new(Node::Branch {
                            bitmap: new_bitmap,
                            children: new_children,
                        }),
                        old,
                    )
                } else {
                    let mut new_children = children.clone();
                    new_children[pos] = new_child;
                    (
                        Arc::new(Node::Branch {
                            bitmap: *bitmap,
                            children: new_children,
                        }),
                        old,
                    )
                }
            }
        }
    }
}

/// A persistent, structurally-shared map with O(1) [`PersistentMap::snapshot`].
#[derive(Debug, Clone)]
pub struct PersistentMap<K, V> {
    root: Arc<Node<K, V>>,
    len: usize,
}

impl<K: Eq + Hash + Clone, V: Clone> Default for PersistentMap<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + Hash + Clone, V: Clone> PersistentMap<K, V> {
    /// Creates an empty `PersistentMap`.
    pub fn new() -> Self {
        Self {
            root: Arc::new(Node::Empty),
            len: 0,
        }
    }

    /// Returns an O(1) structural-sharing snapshot of this map.
    pub fn snapshot(&self) -> Self {
        Self {
            root: Arc::clone(&self.root),
            len: self.len,
        }
    }

    /// Returns the number of entries in the map.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns `true` if the map contains no entries.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Looks up `key` in the map.
    pub fn get(&self, key: &K) -> Option<&V> {
        let hash = hash_key(key);
        self.root.get(hash, key, 0)
    }

    /// Inserts `key` with `value`, returning the previous value if any.
    ///
    /// Existing snapshots are unaffected (path-copying with `Arc`).
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        let hash = hash_key(&key);
        let (new_root, old) = Node::insert(&self.root, hash, key, value, 0);
        self.root = new_root;
        if old.is_none() {
            self.len += 1;
        }
        old
    }

    /// Removes `key` from the map, returning its previous value if any.
    ///
    /// Existing snapshots are unaffected (path-copying with `Arc`).
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let hash = hash_key(key);
        let (new_root, old) = Node::remove(&self.root, hash, key, 0);
        self.root = new_root;
        if old.is_some() {
            self.len -= 1;
        }
        old
    }
}

/// Error returned when an optimistic [`SpeculativeTurn`] fails validation at commit time.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("MVCC conflict: expected version {expected_version}, actual version {actual_version}")]
pub struct ConflictError {
    pub expected_version: u64,
    pub actual_version: u64,
}

/// A speculative turn started from an [`MvccStore`] snapshot.
///
/// Tracks all keys read (`read_set`) and written (`write_set`) so that
/// [`MvccStore::commit`] can validate optimistic isolation.
#[derive(Debug, Clone)]
pub struct SpeculativeTurn<K, V> {
    base_version: u64,
    snapshot: PersistentMap<K, (V, u64)>,
    read_set: HashMap<K, u64>,
    write_set: HashMap<K, Option<V>>,
}

impl<K: Eq + Hash + Clone, V: Clone> SpeculativeTurn<K, V> {
    /// Returns the store version at the time this turn began.
    pub fn base_version(&self) -> u64 {
        self.base_version
    }

    /// Reads `key`, returning buffered writes first or falling back to the turn's snapshot.
    ///
    /// Records the observed version in `read_set` (0 if absent) on first read.
    pub fn read(&mut self, key: &K) -> Option<V> {
        if let Some(buffered) = self.write_set.get(key) {
            return buffered.clone();
        }
        match self.snapshot.get(key) {
            Some((val, ver)) => {
                self.read_set.entry(key.clone()).or_insert(*ver);
                Some(val.clone())
            }
            None => {
                self.read_set.entry(key.clone()).or_insert(0);
                None
            }
        }
    }

    /// Buffers a write of `value` for `key` in this turn's `write_set`.
    pub fn write(&mut self, key: K, value: V) {
        self.write_set.insert(key, Some(value));
    }

    /// Buffers a removal of `key` in this turn's `write_set`.
    pub fn remove(&mut self, key: K) {
        self.write_set.insert(key, None);
    }

    /// Returns the tracked read-set (`key -> observed_version`).
    pub fn read_set(&self) -> &HashMap<K, u64> {
        &self.read_set
    }

    /// Returns the tracked write-set (`key -> Some(value) | None`).
    pub fn write_set(&self) -> &HashMap<K, Option<V>> {
        &self.write_set
    }
}

#[derive(Debug)]
struct MvccInner<K, V> {
    current_version: u64,
    data: PersistentMap<K, (V, u64)>,
}

/// Optimistic MVCC store backed by [`PersistentMap`].
#[derive(Debug)]
pub struct MvccStore<K, V> {
    inner: RwLock<MvccInner<K, V>>,
}

impl<K: Eq + Hash + Clone, V: Clone> Default for MvccStore<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + Hash + Clone, V: Clone> MvccStore<K, V> {
    /// Creates an empty `MvccStore` at version `0`.
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(MvccInner {
                current_version: 0,
                data: PersistentMap::new(),
            }),
        }
    }

    /// Returns the current committed version.
    pub fn version(&self) -> u64 {
        self.inner.read().current_version
    }

    /// Reads the latest committed value for `key`.
    pub fn get(&self, key: &K) -> Option<V> {
        self.inner.read().data.get(key).map(|(v, _)| v.clone())
    }

    /// Begins a new [`SpeculativeTurn`] with an O(1) snapshot of the current committed state.
    pub fn begin(&self) -> SpeculativeTurn<K, V> {
        let guard = self.inner.read();
        SpeculativeTurn {
            base_version: guard.current_version,
            snapshot: guard.data.snapshot(),
            read_set: HashMap::new(),
            write_set: HashMap::new(),
        }
    }

    /// Validates `turn.read_set` against current committed versions and atomically commits
    /// `turn.write_set` if no conflict is detected.
    ///
    /// Returns the new committed version on success, or [`ConflictError`] on conflict
    /// (leaving the store unchanged for retry/rollback).
    pub fn commit(&self, turn: SpeculativeTurn<K, V>) -> Result<u64, ConflictError> {
        if turn.write_set.is_empty() {
            let guard = self.inner.read();
            for (key, expected_ver) in &turn.read_set {
                let actual_ver = guard.data.get(key).map(|(_, v)| *v).unwrap_or(0);
                if actual_ver != *expected_ver {
                    return Err(ConflictError {
                        expected_version: *expected_ver,
                        actual_version: actual_ver,
                    });
                }
            }
            return Ok(guard.current_version);
        }

        let mut guard = self.inner.write();

        for (key, expected_ver) in &turn.read_set {
            let actual_ver = guard.data.get(key).map(|(_, v)| *v).unwrap_or(0);
            if actual_ver != *expected_ver {
                return Err(ConflictError {
                    expected_version: *expected_ver,
                    actual_version: actual_ver,
                });
            }
        }

        let new_version = guard.current_version + 1;
        for (key, maybe_val) in turn.write_set {
            match maybe_val {
                Some(val) => {
                    guard.data.insert(key, (val, new_version));
                }
                None => {
                    guard.data.remove(&key);
                }
            }
        }
        guard.current_version = new_version;
        Ok(new_version)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persistent_map_o1_snapshot_isolation() {
        let mut map = PersistentMap::new();
        map.insert("a".to_string(), 1);
        map.insert("b".to_string(), 2);

        let snap1 = map.snapshot();
        assert_eq!(snap1.len(), 2);
        assert_eq!(snap1.get(&"a".to_string()), Some(&1));

        // Mutate original after snapshot.
        map.insert("a".to_string(), 10);
        map.insert("c".to_string(), 3);
        map.remove(&"b".to_string());

        // Snapshot remains isolated.
        assert_eq!(snap1.len(), 2);
        assert_eq!(snap1.get(&"a".to_string()), Some(&1));
        assert_eq!(snap1.get(&"b".to_string()), Some(&2));
        assert_eq!(snap1.get(&"c".to_string()), None);

        // Live map has updated state.
        assert_eq!(map.len(), 2);
        assert_eq!(map.get(&"a".to_string()), Some(&10));
        assert_eq!(map.get(&"b".to_string()), None);
        assert_eq!(map.get(&"c".to_string()), Some(&3));
    }

    #[test]
    fn mvcc_disjoint_parallel_turns_commit() {
        let store = MvccStore::new();

        // Seed initial state.
        let mut init = store.begin();
        init.write("k1".to_string(), 100);
        init.write("k2".to_string(), 200);
        assert_eq!(store.commit(init).unwrap(), 1);

        // Start two concurrent turns from version 1.
        let mut t1 = store.begin();
        let mut t2 = store.begin();
        assert_eq!(t1.base_version(), 1);
        assert_eq!(t2.base_version(), 1);

        // Disjoint reads & writes.
        let v1 = t1.read(&"k1".to_string()).unwrap();
        t1.write("k1".to_string(), v1 + 1);

        let v2 = t2.read(&"k2".to_string()).unwrap();
        t2.write("k2".to_string(), v2 + 2);

        // Both commit cleanly.
        assert_eq!(store.commit(t1).unwrap(), 2);
        assert_eq!(store.commit(t2).unwrap(), 3);

        assert_eq!(store.get(&"k1".to_string()), Some(101));
        assert_eq!(store.get(&"k2".to_string()), Some(202));
        assert_eq!(store.version(), 3);
    }

    #[test]
    fn mvcc_read_write_conflict_detection_and_rollback() {
        let store = MvccStore::new();

        let mut init = store.begin();
        init.write("balance".to_string(), 50);
        assert_eq!(store.commit(init).unwrap(), 1);

        // Two concurrent turns both read "balance".
        let mut t1 = store.begin();
        let mut t2 = store.begin();

        let b1 = t1.read(&"balance".to_string()).unwrap();
        let b2 = t2.read(&"balance".to_string()).unwrap();

        t1.write("balance".to_string(), b1 + 25);
        t2.write("balance".to_string(), b2 + 100);

        // t1 commits first -> version 2.
        assert_eq!(store.commit(t1).unwrap(), 2);

        // t2's read_set has version 1, but current is 2 -> ConflictError + rollback.
        let err = store.commit(t2).unwrap_err();
        assert_eq!(
            err,
            ConflictError {
                expected_version: 1,
                actual_version: 2,
            }
        );

        // Store state is unchanged (t2 rolled back).
        assert_eq!(store.version(), 2);
        assert_eq!(store.get(&"balance".to_string()), Some(75));

        // Retry t2 from fresh begin() succeeds.
        let mut t2_retry = store.begin();
        let b2_fresh = t2_retry.read(&"balance".to_string()).unwrap();
        t2_retry.write("balance".to_string(), b2_fresh + 100);
        assert_eq!(store.commit(t2_retry).unwrap(), 3);
        assert_eq!(store.get(&"balance".to_string()), Some(175));
    }
}
