//! Global id minting (envelope ids and promise ids share one space so a
//! `__reply` envelope's `id` can double as the promise it resolves).

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};

/// Process-wide counter. Starts at 0 meaning "not seeded yet": the first
/// draw seeds it from the clock and the process id, so two processes (two
/// hosts) almost never mint the same ids. Ids are still only guaranteed
/// unique within one process; the fabric keys everything it tracks across
/// hosts by (host, id).
static COUNTER: AtomicU64 = AtomicU64::new(0);

fn seed() -> u64 {
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut x = t ^ (u64::from(std::process::id()) << 32) ^ 0x9E37_79B9_7F4A_7C15;
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    // Leave 2^62 ids of headroom before wrapping; never 0.
    (x >> 2) | 1
}

/// Reserve `n` ids from the shared counter (seeding it on first use).
fn take(n: u64) -> u64 {
    let cur = COUNTER.load(Ordering::Relaxed);
    if cur == 0 {
        let _ = COUNTER.compare_exchange(0, seed(), Ordering::Relaxed, Ordering::Relaxed);
    }
    COUNTER.fetch_add(n, Ordering::Relaxed)
}

/// Ids a thread reserves from the shared counter at a time.
const BLOCK: u64 = 1024;

thread_local! {
    /// This thread's reserved range: next id, end (exclusive).
    static RANGE: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
}

/// Next unique id.
///
/// Unique across the process, never 0. Each thread takes ids from a block
/// it reserved from the shared counter, so sends on different vat threads
/// no longer contend on one atomic per message; ids are therefore unique
/// but not globally increasing (nothing orders by id).
pub fn next_id() -> u64 {
    RANGE
        .try_with(|r| {
            let (next, end) = r.get();
            if next < end {
                r.set((next + 1, end));
                next
            } else {
                let start = take(BLOCK);
                r.set((start + 1, start + BLOCK));
                start
            }
        })
        // Thread-local storage already torn down (thread exit): take one
        // id straight from the shared counter.
        .unwrap_or_else(|_| take(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn ids_are_unique_across_threads() {
        let threads: Vec<_> = (0..8)
            .map(|_| std::thread::spawn(|| (0..5000).map(|_| next_id()).collect::<Vec<_>>()))
            .collect();
        let mut all = HashSet::new();
        for t in threads {
            for id in t.join().unwrap() {
                assert_ne!(id, 0);
                assert!(all.insert(id), "duplicate id {id}");
            }
        }
        assert_eq!(all.len(), 40_000);
    }
}
