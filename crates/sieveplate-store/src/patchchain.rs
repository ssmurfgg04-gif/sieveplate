//! States of cells whose bytes mean nothing to us (process and WebAssembly
//! cells), stored as what changed.
//!
//! [`crate::deltachain`] needs a cell that says what it changed and can
//! apply it again. These cells only hand over their whole state, so what
//! changed is found by comparing the bytes ([`crate::bytepatch`]):
//!
//! ```text
//! a whole state <- link 1 <- link 2 <- ... <- link n
//! ```
//!
//! A link is one object: a line of JSON naming the whole state (`base`) and
//! the link before it (`prev`), then the patch. Its hash is what a
//! `cell.pstate` record's `snap` points at. The names are in plain hex, so
//! gc and scrub find the whole chain without knowing this format.
//!
//! Reading applies the patches in order. Each patch has the length and a
//! checksum of the state it leads to, so a wrong or missing link is an
//! error, never another state.

use crate::bytepatch;
use crate::cas::{ContentStore, Hash};
use crate::error::StoreError;

/// What every link starts with. No whole state is stored that does.
const MARK: &[u8] = br#"{"patched-state":1,"#;
/// Links behind one whole state: a read follows them all.
const MAX_LINKS: u64 = 64;
/// Smaller states are written whole: that is one small object either way.
pub const PATCH_FROM: usize = 4096;

#[derive(serde::Serialize, serde::Deserialize)]
struct Head {
    #[serde(rename = "patched-state")]
    v: u32,
    base: Hash,
    prev: Hash,
    links: u64,
    /// Bytes of all patches up to and including this one.
    bytes: u64,
}

fn parse(object: &[u8]) -> Option<(Head, &[u8])> {
    if !object.starts_with(MARK) {
        return None;
    }
    let end = object.iter().take(1024).position(|b| *b == b'\n')?;
    let head: Head = serde_json::from_slice(&object[..end]).ok()?;
    (head.v == 1).then_some((head, &object[end + 1..]))
}

/// Is this object a link (and not a state as it is)?
pub(crate) fn is_link(object: &[u8]) -> bool {
    parse(object).is_some()
}

/// A stored state and where on its chain it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredState {
    hash: Hash,
    base: Hash,
    links: u64,
    bytes: u64,
}

impl StoredState {
    /// What `hash` names; `Ok(None)` = not in the store.
    pub fn find(store: &ContentStore, hash: &str) -> Result<Option<Self>, StoreError> {
        Ok(store.get(hash)?.map(|b| match parse(&b) {
            Some((h, _)) => Self {
                hash: hash.into(),
                base: h.base,
                links: h.links,
                bytes: h.bytes,
            },
            None => Self::at_whole(hash.into()),
        }))
    }

    fn at_whole(hash: Hash) -> Self {
        Self {
            base: hash.clone(),
            hash,
            links: 0,
            bytes: 0,
        }
    }

    pub fn hash(&self) -> &Hash {
        &self.hash
    }

    /// The object named by [`StoredState::hash`] is the state itself.
    pub fn is_whole(&self) -> bool {
        self.links == 0
    }

    /// Store a state whole. Durable with the caller's `flush()`.
    pub fn put_whole(store: &ContentStore, state: &[u8]) -> Result<Self, StoreError> {
        if state.starts_with(MARK) {
            // It would be taken for a link, and a cell must not get to name
            // the objects of another. As a patch it is only bytes.
            let base = Self::at_whole(store.put_deferred(b"")?);
            let patch = bytepatch::diff(b"", state, usize::MAX)
                .ok_or_else(|| StoreError::Io(std::io::Error::other("state too large")))?;
            return base.link(store, &patch);
        }
        Ok(Self::at_whole(store.put_deferred(state)?))
    }

    /// Store the state that `patch` makes of this one. `Ok(None)`: better
    /// written whole. Durable with the caller's `flush()`.
    pub fn put_change(
        &self,
        store: &ContentStore,
        patch: &[u8],
    ) -> Result<Option<Self>, StoreError> {
        let len = bytepatch::new_len(patch).unwrap_or(0) as u64;
        let bytes = self.bytes + patch.len() as u64;
        if self.links >= MAX_LINKS || patch.len() as u64 > len / 2 || bytes > len {
            return Ok(None);
        }
        self.link(store, patch).map(Some)
    }

    fn link(&self, store: &ContentStore, patch: &[u8]) -> Result<Self, StoreError> {
        let head = Head {
            v: 1,
            base: self.base.clone(),
            prev: self.hash.clone(),
            links: self.links + 1,
            bytes: self.bytes + patch.len() as u64,
        };
        let mut object = serde_json::to_vec(&head)?;
        debug_assert!(object.starts_with(MARK));
        object.push(b'\n');
        object.extend_from_slice(patch);
        Ok(Self {
            hash: store.put_deferred(&object)?,
            base: head.base,
            links: head.links,
            bytes: head.bytes,
        })
    }
}

/// The state that `hash` names, stored either way. `Ok(None)` = not in the
/// store; a missing or wrong link is an error.
pub fn read_state(store: &ContentStore, hash: &str) -> Result<Option<Vec<u8>>, StoreError> {
    let bad = |why: &str| StoreError::Integrity {
        expected: format!("the changes up to {hash}"),
        found: why.into(),
    };
    let Some(object) = store.get(hash)? else {
        return Ok(None);
    };
    let Some((head, patch)) = parse(&object) else {
        return Ok(Some(object));
    };
    if head.links == 0 || head.links > MAX_LINKS {
        return Err(bad("a link with a wrong number"));
    }
    let mut patches = vec![patch.to_vec()];
    let (base, mut links, mut prev) = (head.base, head.links, head.prev);
    while links > 1 {
        let object = store.get(&prev)?.ok_or_else(|| bad("a missing link"))?;
        let (h, patch) = parse(&object).ok_or_else(|| bad("a state where a link was"))?;
        if h.base != base || h.links != links - 1 {
            return Err(bad("a link of another chain"));
        }
        patches.push(patch.to_vec());
        (links, prev) = (h.links, h.prev);
    }
    if prev != base {
        return Err(bad("a first link that is not on the whole state"));
    }
    let mut state = store
        .get(&base)?
        .ok_or_else(|| bad("a missing whole state"))?;
    for p in patches.iter().rev() {
        state = bytepatch::apply(&state, p)?;
    }
    Ok(Some(state))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(tag: &str) -> ContentStore {
        let root = std::env::temp_dir().join(format!("sp-pchain-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        ContentStore::open(&root).unwrap()
    }

    fn change(s: &ContentStore, at: &StoredState, old: &[u8], new: &[u8]) -> Option<StoredState> {
        let p = bytepatch::diff(old, new, new.len() / 2)?;
        at.put_change(s, &p).unwrap()
    }

    #[test]
    fn every_state_of_a_chain_reads_back_and_the_chain_ends() {
        let s = store("chain");
        let mut state: Vec<u8> = (0..50_000u32).map(|i| (i * 7 % 251) as u8).collect();
        let mut at = StoredState::put_whole(&s, &state).unwrap();
        assert!(at.is_whole());
        let mut seen = vec![(at.clone(), state.clone())];
        let mut wholes = 1;
        for i in 0..200usize {
            let old = state.clone();
            state[i * 97 % 50_000] ^= 0x55;
            state.extend_from_slice(&[i as u8; 9]);
            at = match change(&s, &at, &old, &state) {
                Some(next) => next,
                None => {
                    wholes += 1;
                    StoredState::put_whole(&s, &state).unwrap()
                }
            };
            seen.push((at.clone(), state.clone()));
        }
        s.flush().unwrap();
        assert_eq!(wholes, 1 + 200 / (MAX_LINKS as usize + 1));
        for (at, state) in &seen {
            assert_eq!(read_state(&s, at.hash()).unwrap().as_ref(), Some(state));
            assert_eq!(StoredState::find(&s, at.hash()).unwrap().as_ref(), Some(at));
            // Whoever reads snapshots of any kind gets the state too.
            let any = crate::get_snapshot(&s, at.hash()).unwrap();
            assert_eq!(any.as_ref(), Some(state));
            let any = crate::resolve_snapshot(&s, at.hash()).unwrap().unwrap();
            assert!(!any.is_delta() && any.base_bytes == *state);
        }
        // Much more was stored whole before: 201 states of 50 KB.
        assert!(s.stats().unwrap().bytes < 1_000_000);
    }

    #[test]
    fn a_broken_chain_is_an_error() {
        let s = store("broken");
        let a = vec![1u8; 9_000];
        let mut b = a.clone();
        b[77] = 2;
        let mut c = b.clone();
        c[78] = 3;
        let at = StoredState::put_whole(&s, &a).unwrap();
        let one = change(&s, &at, &a, &b).unwrap();
        let two = change(&s, &one, &b, &c).unwrap();
        // A patch of another state than the one it is put on.
        let wrong = change(&s, &at, &b, &c).unwrap();
        s.flush().unwrap();
        assert!(read_state(&s, wrong.hash()).is_err());
        assert_eq!(read_state(&s, two.hash()).unwrap(), Some(c));
        s.delete(one.hash()).unwrap();
        assert!(read_state(&s, two.hash()).is_err());
        assert_eq!(read_state(&s, one.hash()).unwrap(), None);
    }

    #[test]
    fn a_state_that_looks_like_a_link_is_only_a_state() {
        let s = store("looks");
        let secret = StoredState::put_whole(&s, &[9u8; 5_000]).unwrap();
        let link = change(&s, &secret, &[9u8; 5_000], &[9u8; 5_001]).unwrap();
        let evil = s.get(link.hash()).unwrap().unwrap();
        let at = StoredState::put_whole(&s, &evil).unwrap();
        s.flush().unwrap();
        assert_ne!(at.hash(), link.hash());
        assert_eq!(read_state(&s, at.hash()).unwrap(), Some(evil));
    }
}
