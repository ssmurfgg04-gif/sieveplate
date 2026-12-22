//! Global id minting (envelope ids and promise ids share one space so a
//! `__reply` envelope's `id` can double as the promise it resolves).

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(1);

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
                let start = COUNTER.fetch_add(BLOCK, Ordering::Relaxed);
                r.set((start + 1, start + BLOCK));
                start
            }
        })
        // Thread-local storage already torn down (thread exit): take one
        // id straight from the shared counter.
        .unwrap_or_else(|_| COUNTER.fetch_add(1, Ordering::Relaxed))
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
