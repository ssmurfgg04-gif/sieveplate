//! What changed between two byte strings, as a patch.
//!
//! Most turns change a few bytes of a cell's state: one value, one more
//! entry of a history, a counter. The parts that save cells see the state as
//! opaque bytes, so they compare the bytes: [`diff`] finds the pieces of the
//! old state that are still in the new one, wherever they moved to, and a
//! patch says where to copy them from and what goes in between.
//!
//! A patch carries a checksum of the state it leads to, so applying it to
//! anything but the state it was made from is an error and never a wrong
//! state. (That is a guard against mistakes. What protects patches on a disk
//! or in a bucket from damage are the hashes of the objects they are in.)

use crate::error::StoreError;

/// Shortest piece worth copying instead of writing it out.
const MIN_COPY: usize = 16;
/// Blocks by which the old state is indexed when nothing simpler helps.
const BLOCK: usize = 32;
/// Look this far ahead for the same bytes at the same distance.
const NEAR: usize = 256;

fn word(b: &[u8], at: usize) -> u64 {
    let mut w = [0u8; 8];
    w.copy_from_slice(&b[at..at + 8]);
    u64::from_le_bytes(w)
}

const K: [u64; 4] = [
    0x9e37_79b9_7f4a_7c15,
    0xc2b2_ae3d_27d4_eb4f,
    0x1656_67b1_9e37_79f9,
    0xff51_afd7_ed55_8ccd,
];

fn mix(a: u64, b: u64) -> u64 {
    let m = u128::from(a) * u128::from(b);
    (m as u64) ^ ((m >> 64) as u64)
}

/// A fast 64-bit checksum.
pub fn checksum(b: &[u8]) -> u64 {
    let mut h = K;
    let (blocks, rest) = b.as_chunks::<64>();
    for c in blocks {
        for (i, h) in h.iter_mut().enumerate() {
            *h = mix(word(c, i * 16) ^ *h, word(c, i * 16 + 8) ^ K[i]).wrapping_add(K[0]);
        }
    }
    let mut last = [0u8; 64];
    last[..rest.len()].copy_from_slice(rest);
    let mut out = b.len() as u64;
    for (i, h) in h.iter().enumerate() {
        out = mix(out ^ h, word(&last, i * 16) ^ K[1]);
        out = mix(out ^ word(&last, i * 16 + 8), K[2]);
    }
    out
}

/// How many bytes `a` and `b` have in common at the start.
fn common_prefix(a: &[u8], b: &[u8]) -> usize {
    let n = a.len().min(b.len());
    let mut i = 0;
    // Long equal stretches at the speed of memcmp.
    while i + 256 <= n && a[i..i + 256] == b[i..i + 256] {
        i += 256;
    }
    while i + 8 <= n {
        let x = word(a, i) ^ word(b, i);
        if x != 0 {
            return i + (x.trailing_zeros() / 8) as usize;
        }
        i += 8;
    }
    while i < n && a[i] == b[i] {
        i += 1;
    }
    i
}

fn common_suffix(a: &[u8], b: &[u8]) -> usize {
    let n = a.len().min(b.len());
    let (a, b) = (&a[a.len() - n..], &b[b.len() - n..]);
    let mut i = n;
    while i >= 256 && a[i - 256..i] == b[i - 256..i] {
        i -= 256;
    }
    while i >= 8 {
        let x = word(a, i - 8) ^ word(b, i - 8);
        if x != 0 {
            return n - i + (x.leading_zeros() / 8) as usize;
        }
        i -= 8;
    }
    while i > 0 && a[i - 1] == b[i - 1] {
        i -= 1;
    }
    n - i
}

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn take_varint(p: &mut &[u8]) -> Option<u64> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        let (b, rest) = p.split_first()?;
        *p = rest;
        v |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Some(v);
        }
    }
    None
}

/// Where the blocks of the old state are.
struct Index {
    /// Position + 1 of a block, by its hash; 0 = none.
    slots: Vec<u32>,
    shift: u32,
}

impl Index {
    fn hash(b: &[u8], at: usize) -> u64 {
        mix(
            word(b, at) ^ word(b, at + 16).rotate_left(23) ^ K[0],
            word(b, at + 8) ^ word(b, at + 24).rotate_left(41) ^ K[1],
        )
    }

    fn new(old: &[u8]) -> Self {
        let n = (old.len() / BLOCK).max(1);
        let bits = (2 * n).next_power_of_two().trailing_zeros().max(4);
        let mut slots = vec![0u32; 1 << bits];
        for at in (0..old.len().saturating_sub(BLOCK - 1)).step_by(BLOCK) {
            let s = &mut slots[(Self::hash(old, at) >> (64 - bits)) as usize];
            // The first of several equal blocks: runs then match in full.
            if *s == 0 {
                *s = at as u32 + 1;
            }
        }
        Self {
            slots,
            shift: 64 - bits,
        }
    }

    fn find(&self, old: &[u8], b: &[u8], at: usize) -> Option<usize> {
        let s = self.slots[(Self::hash(b, at) >> self.shift) as usize];
        let i = (s as usize).checked_sub(1)?;
        (old[i..i + BLOCK] == b[at..at + BLOCK]).then_some(i)
    }
}

/// The patch under construction: copies and literal pieces, in turn.
struct Out {
    b: Vec<u8>,
    /// Literal bytes so far.
    lit: usize,
}

impl Out {
    fn op(&mut self, lit: &[u8], from: usize, len: usize) {
        put_varint(&mut self.b, lit.len() as u64);
        self.b.extend_from_slice(lit);
        put_varint(&mut self.b, from as u64);
        put_varint(&mut self.b, len as u64);
        self.lit += lit.len();
    }
}

/// The patch that leads from `old` to `new`, unless it would take more than
/// `limit` bytes. Finds out early that two states have little in common, and
/// takes well under a millisecond per megabyte when they have a lot.
pub fn diff(old: &[u8], new: &[u8], limit: usize) -> Option<Vec<u8>> {
    if old.len() >= u32::MAX as usize {
        return None;
    }
    let mut out = Out {
        b: Vec::new(),
        lit: 0,
    };
    out.b.extend_from_slice(&(new.len() as u64).to_le_bytes());
    out.b.extend_from_slice(&checksum(new).to_le_bytes());

    let head = common_prefix(old, new);
    let tail = common_suffix(&old[head..], &new[head..]);
    if head > 0 {
        out.op(&[], 0, head);
    }
    let (oend, nend) = (old.len() - tail, new.len() - tail);
    // `j`: all before it is in the patch or in `new[lit..j]`.
    let (mut i, mut j, mut lit) = (head, head, head);
    let mut index: Option<Index> = None;
    while j < nend {
        if out.b.len() + (j - lit) > limit {
            return None;
        }
        // Overwritten in place: the old state goes on a little further on.
        let mut found = None;
        if i < oend {
            let room = (oend - i).min(nend - j).min(NEAR);
            let mut k = 1;
            while k < room {
                if old[i + k] == new[j + k] {
                    let n = common_prefix(&old[i + k..oend], &new[j + k..nend]);
                    if n >= MIN_COPY {
                        found = Some((i + k, j + k, n));
                        break;
                    }
                    k += n;
                }
                k += 1;
            }
        }
        // Anything else: look the next bytes up.
        if found.is_none() && nend - j >= BLOCK {
            let index = index.get_or_insert_with(|| Index::new(old));
            let mut at = j;
            while at + BLOCK <= nend {
                if out.b.len() + (at - lit) > limit {
                    return None;
                }
                if let Some(o) = index.find(old, new, at) {
                    let back = common_suffix(&old[..o], &new[lit..at]);
                    let n = common_prefix(&old[o..], &new[at..nend]);
                    found = Some((o - back, at - back, n + back));
                    break;
                }
                at += 1;
            }
        }
        let Some((o, at, n)) = found else { break };
        out.op(&new[lit..at], o, n);
        (i, j, lit) = (o + n, at + n, at + n);
    }
    out.op(&new[lit..nend], old.len() - tail, tail);
    (out.b.len() <= limit).then_some(out.b)
}

/// Length of the state a patch leads to.
pub fn new_len(patch: &[u8]) -> Option<usize> {
    let len = patch.first_chunk::<8>()?;
    usize::try_from(u64::from_le_bytes(*len)).ok()
}

fn bad(why: &str) -> StoreError {
    StoreError::Integrity {
        expected: "a patch for this state".into(),
        found: why.into(),
    }
}

/// The state that `patch` leads to from `old`.
pub fn apply(old: &[u8], patch: &[u8]) -> Result<Vec<u8>, StoreError> {
    let (len, rest) = patch
        .split_first_chunk::<8>()
        .ok_or_else(|| bad("too short"))?;
    let (sum, mut p) = rest
        .split_first_chunk::<8>()
        .ok_or_else(|| bad("too short"))?;
    let len = u64::from_le_bytes(*len) as usize;
    let mut new = Vec::with_capacity(len.min(old.len() + patch.len()));
    while !p.is_empty() {
        let mut op = || {
            let n = usize::try_from(take_varint(&mut p)?).ok()?;
            let (lit, rest) = p.split_at_checked(n)?;
            p = rest;
            let from = usize::try_from(take_varint(&mut p)?).ok()?;
            let n = usize::try_from(take_varint(&mut p)?).ok()?;
            Some((lit, old.get(from..from.checked_add(n)?)?))
        };
        let (lit, copy) = op().ok_or_else(|| bad("a piece that is not there"))?;
        if new.len() + lit.len() + copy.len() > len {
            return Err(bad("longer than it says"));
        }
        new.extend_from_slice(lit);
        new.extend_from_slice(copy);
    }
    if new.len() != len || checksum(&new) != u64::from_le_bytes(*sum) {
        return Err(bad("it leads to another state"));
    }
    Ok(new)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rng(seed: u64) -> impl FnMut(usize) -> usize {
        let mut s = seed.wrapping_mul(K[0]) | 1;
        move |n| {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            (s % n.max(1) as u64) as usize
        }
    }

    #[test]
    fn whatever_was_edited_comes_back() {
        for seed in 1..=3000u64 {
            let mut roll = rng(seed);
            let len = [0, 1, 7, 40, 300, 5_000, 70_000][roll(7)];
            // Few distinct bytes: many false matches.
            let kinds = [2, 5, 256][roll(3)];
            let mut old: Vec<u8> = (0..len).map(|_| roll(kinds) as u8).collect();
            if roll(4) == 0 {
                old.iter_mut().for_each(|b| *b = 0);
            }
            let mut new = old.clone();
            for _ in 0..roll(6) {
                let at = roll(new.len() + 1);
                let n = roll(80);
                match roll(4) {
                    0 => {
                        let ins: Vec<u8> = (0..n).map(|_| roll(kinds) as u8).collect();
                        new.splice(at..at, ins);
                    }
                    1 => {
                        new.drain(at..(at + n).min(new.len()));
                    }
                    2 => {
                        for b in new.iter_mut().skip(at).take(n) {
                            *b = roll(256) as u8;
                        }
                    }
                    // A piece moves to the front.
                    _ => {
                        let piece: Vec<u8> = new.drain(at..).collect();
                        new.splice(0..0, piece);
                    }
                }
            }
            let p = diff(&old, &new, usize::MAX).unwrap();
            assert_eq!(apply(&old, &p).unwrap(), new, "seed {seed}");
            assert!(p.len() <= new.len() + 64, "seed {seed}: {}", p.len());
            if old != new {
                assert!(apply(&new, &p).is_err() || apply(&new, &p).unwrap() == new);
            }
            for cut in [0, 5, 15, p.len() / 2] {
                if let Ok(v) = apply(&old, &p[..cut.min(p.len() - 1)]) {
                    assert_eq!(v, new);
                }
            }
            if let Some(small) = diff(&old, &new, 100) {
                assert!(small.len() <= 100 && small == p, "seed {seed}");
            }
        }
    }

    #[test]
    fn small_changes_make_small_patches() {
        let mut roll = rng(9);
        let old: Vec<u8> = (0..1 << 20).map(|_| roll(256) as u8).collect();
        let size = |new: &[u8]| {
            let p = diff(&old, new, 10_000).expect("a small patch");
            assert_eq!(apply(&old, &p).unwrap(), new);
            p.len()
        };
        assert!(size(&old) < 32);
        // One value overwritten, and a counter at the start.
        let mut new = old.clone();
        new[0] ^= 1;
        new[500_000..500_100].fill(7);
        assert!(size(&new) < 200);
        // Appended to, with the length at the start.
        let mut new = old.clone();
        new[..8].copy_from_slice(&[9; 8]);
        new.extend([5; 100]);
        assert!(size(&new) < 200);
        // Two entries inserted, one removed, and the length at the start.
        let mut new = old.clone();
        new.splice(900_000..900_000, [1; 50]);
        new.splice(300_000..300_000, [2; 50]);
        new.drain(100_000..100_300);
        new[..8].copy_from_slice(&[9; 8]);
        assert!(size(&new) < 300);
        // Nothing in common.
        let other: Vec<u8> = (0..1 << 20).map(|_| roll(256) as u8).collect();
        assert!(diff(&old, &other, 1 << 19).is_none());
    }
}
