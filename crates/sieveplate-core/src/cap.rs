//! Capability tables — the L2 authority model, userspace edition.
//!
//! Mapping to seL4: a [`Cap`] is an unforgeable authority token naming a
//! target port plus a rights mask; a [`CapTable`] is the CNode. Cells never
//! address other cells directly — they hold *capability slots* (CPtr-like
//! indices). Authorities flow only by explicit mint/attenuate/copy, and
//! revocation removes the slot immediately.
//!
//! On the seL4 port (see `platforms/sel4/README.md`) this table is backed by
//! real kernel capabilities inside a Microkit protection domain; the
//! semantics here are intentionally identical so the port is mechanical.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::port::Port;
use crate::CellError;

/// Rights bits. `SEND` covers one-way async sends; `CALL` covers
/// request/reply; `PERSIST` allows a cell to commit snapshots; `SPAWN`
/// allows creating child cells; `CONTROL` allows lifecycle operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rights(pub u8);

impl Rights {
    pub const SEND: u8 = 1 << 0;
    pub const CALL: u8 = 1 << 1;
    pub const PERSIST: u8 = 1 << 2;
    pub const SPAWN: u8 = 1 << 3;
    pub const CONTROL: u8 = 1 << 4;

    pub const fn all() -> Self {
        Rights(0b0001_1111)
    }
    pub const fn ro() -> Self {
        Rights(0)
    }

    pub fn has(&self, bit: u8) -> bool {
        self.0 & bit != 0
    }

    /// Rights named in config strings (`send`, `call`, ...).
    pub fn parse(names: &[String]) -> Result<Self, CellError> {
        let mut r = 0u8;
        // Case-insensitive match without lowercasing into a new string.
        const NAMES: [(&str, u8); 5] = [
            ("send", Rights::SEND),
            ("call", Rights::CALL),
            ("persist", Rights::PERSIST),
            ("spawn", Rights::SPAWN),
            ("control", Rights::CONTROL),
        ];
        for n in names {
            match NAMES.iter().find(|(k, _)| k.eq_ignore_ascii_case(n)) {
                Some((_, bit)) => r |= *bit,
                None => {
                    return Err(CellError::Other(format!(
                        "unknown right '{}' (send|call|persist|spawn|control)",
                        n.to_ascii_lowercase()
                    )))
                }
            }
        }
        Ok(Rights(r))
    }

    pub fn names(&self) -> Vec<&'static str> {
        let mut v = Vec::new();
        if self.has(Rights::SEND) {
            v.push("send");
        }
        if self.has(Rights::CALL) {
            v.push("call");
        }
        if self.has(Rights::PERSIST) {
            v.push("persist");
        }
        if self.has(Rights::SPAWN) {
            v.push("spawn");
        }
        if self.has(Rights::CONTROL) {
            v.push("control");
        }
        v
    }
}

/// An unforgeable authority: target port + rights mask.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cap {
    pub target: Port,
    pub rights: Rights,
}

/// Per-cell capability table (the CNode analogue).
///
/// Lookups by target ([`Self::grants`], run on every send) scan the slots
/// while the table is small and use a target index once it holds
/// [`CapTable::INDEX_MIN`] slots or more, so a cell holding caps to many
/// peers (a dispatcher, a router) pays one hash lookup per send instead
/// of a scan of every slot. The index is derived state: it is not
/// serialized (the wire form is exactly `{ slots }`, as before) and is
/// rebuilt on deserialization.
#[derive(Debug, Clone)]
pub struct CapTable {
    repr: Repr,
}

type TargetIndex = HashMap<Port, u8, foldhash::fast::RandomState>;

/// Small tables are a bare slot vector; from `INDEX_MIN` slots the vector
/// moves into one boxed allocation next to its index. The enum is the
/// size of a `Vec` (niche in its capacity), so cells without an index pay
/// nothing for it.
#[derive(Debug, Clone)]
enum Repr {
    Small(Vec<Option<Cap>>),
    Large(Box<Large>),
}

#[derive(Debug, Clone)]
struct Large {
    slots: Vec<Option<Cap>>,
    /// Union of the rights of every live slot naming each target.
    index: TargetIndex,
}

impl Default for CapTable {
    fn default() -> Self {
        CapTable {
            repr: Repr::Small(Vec::new()),
        }
    }
}

/// Wire form of [`CapTable`] (unchanged bytes for bincode and JSON).
#[derive(Serialize, Deserialize)]
#[serde(rename = "CapTable")]
struct CapTableWire<S> {
    slots: S,
}

impl Serialize for CapTable {
    fn serialize<Se: serde::Serializer>(&self, s: Se) -> Result<Se::Ok, Se::Error> {
        CapTableWire {
            slots: self.slots(),
        }
        .serialize(s)
    }
}

impl<'de> Deserialize<'de> for CapTable {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let w = CapTableWire::<Vec<Option<Cap>>>::deserialize(d)?;
        Ok(CapTable::from_slots(w.slots))
    }
}

fn build_index(slots: &[Option<Cap>]) -> TargetIndex {
    let mut m = TargetIndex::with_capacity_and_hasher(slots.len(), Default::default());
    for c in slots.iter().flatten() {
        *m.entry(c.target.clone()).or_insert(0) |= c.rights.0;
    }
    m.retain(|_, r| *r != 0);
    m
}

impl CapTable {
    /// Slot count from which [`Self::grants`] uses the target index
    /// (below it a scan of a few slots is cheaper than hashing a port).
    pub const INDEX_MIN: usize = 16;

    pub fn from_caps(caps: Vec<Cap>) -> Self {
        Self::from_slots(caps.into_iter().map(Some).collect())
    }

    fn from_slots(slots: Vec<Option<Cap>>) -> Self {
        let mut t = CapTable {
            repr: Repr::Small(slots),
        };
        t.maybe_index();
        t
    }

    fn slots(&self) -> &Vec<Option<Cap>> {
        match &self.repr {
            Repr::Small(v) => v,
            Repr::Large(l) => &l.slots,
        }
    }

    fn slots_mut(&mut self) -> &mut Vec<Option<Cap>> {
        match &mut self.repr {
            Repr::Small(v) => v,
            Repr::Large(l) => &mut l.slots,
        }
    }

    /// Switch to the indexed form once the table reaches `INDEX_MIN`.
    fn maybe_index(&mut self) {
        if let Repr::Small(v) = &mut self.repr {
            if v.len() >= Self::INDEX_MIN {
                let slots = std::mem::take(v);
                let index = build_index(&slots);
                self.repr = Repr::Large(Box::new(Large { slots, index }));
            }
        }
    }

    /// Recompute one target's union after a slot naming it changed.
    fn reindex_target(&mut self, target: &Port) {
        let Repr::Large(l) = &mut self.repr else {
            return;
        };
        let union = l
            .slots
            .iter()
            .flatten()
            .filter(|c| &c.target == target)
            .fold(0u8, |a, c| a | c.rights.0);
        if union == 0 {
            l.index.remove(target);
        } else if let Some(r) = l.index.get_mut(target) {
            *r = union;
        } else {
            l.index.insert(target.clone(), union);
        }
    }

    /// Point capabilities elsewhere: `to` says where, for each target that
    /// changes. Slots keep their index and rights.
    pub fn retarget(&mut self, to: impl Fn(&Port) -> Option<Port>) {
        let mut slots = std::mem::take(self.slots_mut());
        for c in slots.iter_mut().flatten() {
            if let Some(p) = to(&c.target) {
                c.target = p;
            }
        }
        *self = Self::from_slots(slots);
    }

    /// Insert a capability into the next free slot; returns the slot index
    /// (the CPtr the cell uses to refer to it).
    pub fn insert(&mut self, cap: Cap) -> u32 {
        if let Repr::Large(l) = &mut self.repr {
            if cap.rights.0 != 0 {
                *l.index.entry(cap.target.clone()).or_insert(0) |= cap.rights.0;
            }
        }
        let slots = self.slots_mut();
        if let Some((i, _)) = slots.iter().enumerate().find(|(_, s)| s.is_none()) {
            slots[i] = Some(cap);
            return i as u32;
        }
        slots.push(Some(cap));
        let idx = (slots.len() - 1) as u32;
        self.maybe_index();
        idx
    }

    pub fn get(&self, idx: u32) -> Option<&Cap> {
        self.slots().get(idx as usize).and_then(|s| s.as_ref())
    }

    /// Attenuation: derive a narrower capability from slot `idx`.
    /// New rights must be a subset of the parent's (least privilege).
    pub fn attenuate(&mut self, idx: u32, rights: Rights) -> Result<u32, CellError> {
        let parent = self
            .get(idx)
            .ok_or_else(|| CellError::NotFound(format!("cap slot {idx}")))?;
        if parent.rights.0 & rights.0 != rights.0 {
            return Err(CellError::NoCap {
                needed: "attenuation (subset of parent)".into(),
                target: parent.target.to_path(),
            });
        }
        let child = Cap {
            target: parent.target.clone(),
            rights,
        };
        Ok(self.insert(child))
    }

    /// Narrow a slot's rights in place to `rights ∩ current` (slot index
    /// unchanged — used when re-validating imported tables, SA-10).
    pub fn restrict(&mut self, idx: u32, rights: Rights) -> bool {
        let target = match self
            .slots_mut()
            .get_mut(idx as usize)
            .and_then(|s| s.as_mut())
        {
            Some(cap) => {
                cap.rights = Rights(cap.rights.0 & rights.0);
                cap.target.clone()
            }
            None => return false,
        };
        self.reindex_target(&target);
        true
    }

    /// Revocation: remove the slot. Immediate and propagates by construction
    /// (any later resolution of this slot fails).
    pub fn revoke(&mut self, idx: u32) -> bool {
        let Some(slot) = self.slots_mut().get_mut(idx as usize) else {
            return false;
        };
        match slot.take() {
            Some(cap) => {
                self.reindex_target(&cap.target);
                true
            }
            None => false,
        }
    }

    /// Does this table grant `bit` on `target`?
    pub fn grants(&self, target: &Port, bit: u8) -> bool {
        match &self.repr {
            Repr::Large(l) => l.index.get(target).is_some_and(|r| r & bit != 0),
            Repr::Small(v) => v
                .iter()
                .flatten()
                .any(|c| &c.target == target && c.rights.has(bit)),
        }
    }

    /// Snapshot of all live caps (for status/audit output).
    pub fn list(&self) -> Vec<(u32, Cap)> {
        self.slots()
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.as_ref().map(|c| (i as u32, c.clone())))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn port(name: &str) -> Port {
        Port::new("h", "v", name)
    }

    #[test]
    fn attenuate_is_subset_only() {
        let mut t = CapTable::from_caps(vec![Cap {
            target: port("counter"),
            rights: Rights(Rights::SEND | Rights::CALL),
        }]);
        // narrower: ok
        let child = t.attenuate(0, Rights(Rights::SEND)).unwrap();
        assert!(t.get(child).unwrap().rights.has(Rights::SEND));
        // broader: denied
        assert!(t.attenuate(0, Rights(Rights::CONTROL)).is_err());
    }

    #[test]
    fn revoke_is_immediate() {
        let mut t = CapTable::from_caps(vec![Cap {
            target: port("counter"),
            rights: Rights::all(),
        }]);
        assert!(t.grants(&port("counter"), Rights::SEND));
        assert!(t.revoke(0));
        assert!(!t.grants(&port("counter"), Rights::SEND));
        assert!(!t.revoke(0));
    }
    /// The index answers exactly as a scan of the slots would, through
    /// inserts, attenuation, restriction and revocation, on both sides of
    /// `INDEX_MIN`, and after a serialize/deserialize round trip.
    #[test]
    fn index_matches_scan() {
        fn scan(t: &CapTable, target: &Port, bit: u8) -> bool {
            t.slots()
                .iter()
                .flatten()
                .any(|c| &c.target == target && c.rights.has(bit))
        }
        let targets: Vec<Port> = (0..40).map(|i| port(&format!("p{i}"))).collect();
        let bits = [
            Rights::SEND,
            Rights::CALL,
            Rights::PERSIST,
            Rights::SPAWN,
            Rights::CONTROL,
        ];
        let mut t = CapTable::default();
        // xorshift: deterministic op sequence
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for step in 0..1500 {
            let r = next();
            let target = targets[(r % 40) as usize].clone();
            let len = t.slots().len().max(1) as u64;
            match (r >> 8) % 6 {
                0 | 1 => {
                    t.insert(Cap {
                        target,
                        rights: Rights((r >> 16) as u8 & 0b1_1111),
                    });
                }
                2 => {
                    t.revoke(((r >> 16) % (len + 4)) as u32);
                }
                3 => {
                    t.restrict(((r >> 16) % (len + 4)) as u32, Rights((r >> 24) as u8));
                }
                4 => {
                    let _ = t.attenuate(((r >> 16) % (len + 4)) as u32, Rights((r >> 24) as u8));
                }
                _ => {
                    let bytes = bincode::serialize(&t).unwrap();
                    t = bincode::deserialize(&bytes).unwrap();
                }
            }
            for p in &targets {
                for b in bits {
                    assert_eq!(t.grants(p, b), scan(&t, p, b), "step {step} {p:?} bit {b}");
                }
            }
        }
        assert!(
            matches!(t.repr, Repr::Large(_)),
            "the sequence should cross INDEX_MIN"
        );
        assert_eq!(
            std::mem::size_of::<CapTable>(),
            std::mem::size_of::<Vec<Option<Cap>>>()
        );
    }

    /// The index is not part of the wire form: bytes are what the plain
    /// `{ slots }` struct produced before it existed.
    #[test]
    fn wire_form_unchanged() {
        #[derive(Serialize)]
        struct Old {
            slots: Vec<Option<Cap>>,
        }
        for n in [0usize, 3, CapTable::INDEX_MIN + 5] {
            let caps: Vec<Cap> = (0..n)
                .map(|i| Cap {
                    target: port(&format!("c{i}")),
                    rights: Rights::all(),
                })
                .collect();
            let mut t = CapTable::from_caps(caps.clone());
            t.revoke(0);
            let mut slots: Vec<Option<Cap>> = caps.into_iter().map(Some).collect();
            if let Some(s) = slots.get_mut(0) {
                *s = None;
            }
            let old = Old { slots };
            assert_eq!(
                bincode::serialize(&t).unwrap(),
                bincode::serialize(&old).unwrap()
            );
            assert_eq!(
                serde_json::to_string(&t).unwrap(),
                serde_json::to_string(&old).unwrap()
            );
            let back: CapTable = serde_json::from_str(&serde_json::to_string(&t).unwrap()).unwrap();
            assert_eq!(back.list().len(), n.saturating_sub(1));
        }
    }
    /// Regression guard for the fan-out finding: a cell holding caps to
    /// many peers checks a send with one lookup, not a scan of every slot
    /// (50,000 checks on a 50,000-slot table were ~1.25e9 port compares
    /// with the scan; with the index they take milliseconds).
    #[test]
    fn grants_is_not_a_scan_on_large_tables() {
        let n = 50_000;
        let t = CapTable::from_caps(
            (0..n)
                .map(|i| Cap {
                    target: port(&format!("w{i}")),
                    rights: Rights(Rights::SEND),
                })
                .collect(),
        );
        assert!(matches!(t.repr, Repr::Large(_)));
        let probes: Vec<Port> = (0..n).map(|i| port(&format!("w{i}"))).collect();
        let t0 = std::time::Instant::now();
        assert!(probes.iter().all(|p| t.grants(p, Rights::SEND)));
        assert!(!t.grants(&port("nobody"), Rights::SEND));
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(5),
            "{n} grants took {:?}",
            t0.elapsed()
        );
    }
}
