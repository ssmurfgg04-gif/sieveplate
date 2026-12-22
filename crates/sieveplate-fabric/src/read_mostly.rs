//! A read-mostly lock: one copy of the value per shard, each behind its
//! own `RwLock` on its own cache lines. Readers lock only the shard of
//! their thread, so concurrent readers on different threads never write
//! the same cache line (a plain `RwLock` read is an atomic
//! read-modify-write on one shared word, which every vat thread did on
//! every delivery). Writers update every shard, in order, so writes are
//! slower; use it only for tables that change rarely (the local vat
//! mailboxes).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{RwLock, RwLockReadGuard};

const SHARDS: usize = 8;

#[repr(align(128))]
struct Shard<T>(RwLock<T>);

pub(crate) struct ReadMostly<T: Clone> {
    shards: Box<[Shard<T>]>,
}

fn thread_shard() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static IDX: usize = NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS;
    }
    IDX.try_with(|i| *i).unwrap_or(0)
}

impl<T: Clone> ReadMostly<T> {
    pub(crate) fn new(v: T) -> Self {
        ReadMostly {
            shards: (0..SHARDS).map(|_| Shard(RwLock::new(v.clone()))).collect(),
        }
    }

    /// Read this thread's copy.
    pub(crate) fn read(&self) -> RwLockReadGuard<'_, T> {
        self.shards[thread_shard()]
            .0
            .read()
            .unwrap_or_else(|p| p.into_inner())
    }

    /// Apply `f` to every copy. All shard write locks are held together
    /// (taken in index order), so no reader sees a mix of old and new
    /// copies across a single write.
    pub(crate) fn update(&self, mut f: impl FnMut(&mut T)) {
        let mut guards: Vec<_> = self
            .shards
            .iter()
            .map(|s| s.0.write().unwrap_or_else(|p| p.into_inner()))
            .collect();
        for g in guards.iter_mut() {
            f(g);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[test]
    fn every_thread_sees_updates() {
        let m = Arc::new(ReadMostly::new(HashMap::<String, u32>::new()));
        m.update(|t| {
            t.insert("a".into(), 1);
        });
        let threads: Vec<_> = (0..(SHARDS * 2))
            .map(|_| {
                let m = m.clone();
                std::thread::spawn(move || m.read().get("a").copied())
            })
            .collect();
        for t in threads {
            assert_eq!(t.join().unwrap(), Some(1));
        }
        m.update(|t| {
            t.remove("a");
        });
        let m2 = m.clone();
        assert_eq!(
            std::thread::spawn(move || m2.read().len()).join().unwrap(),
            0
        );
    }
}
