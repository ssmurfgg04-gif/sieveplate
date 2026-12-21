//! Lock-free cache-line-aligned SPSC ring buffer for zero-copy local cross-vat messaging.

use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicUsize, Ordering};

#[repr(align(64))]
struct CachePadded<T>(T);

/// Lock-free single-producer single-consumer (SPSC) ring buffer.
pub struct SpscRing<T> {
    head: CachePadded<AtomicUsize>,
    tail: CachePadded<AtomicUsize>,
    buf: Box<[UnsafeCell<MaybeUninit<T>>]>,
    cap: usize,
}

// SAFETY: SpscRing enforces single-producer/single-consumer access through atomics;
// moving it across threads is sound when T is Send.
unsafe impl<T: Send> Send for SpscRing<T> {}
// SAFETY: shared references only perform atomic index operations and disjoint slot
// access (producer owns tail slot, consumer owns head slot), so Sync is sound when T: Send.
unsafe impl<T: Send> Sync for SpscRing<T> {}

impl<T> SpscRing<T> {
    /// Create a new `SpscRing` that can hold up to `capacity` elements.
    ///
    /// # Panics
    /// Panics if `capacity == 0`.
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "SpscRing capacity must be > 0");
        let slots = capacity + 1;
        let mut vec = Vec::with_capacity(slots);
        for _ in 0..slots {
            vec.push(UnsafeCell::new(MaybeUninit::uninit()));
        }
        Self {
            head: CachePadded(AtomicUsize::new(0)),
            tail: CachePadded(AtomicUsize::new(0)),
            buf: vec.into_boxed_slice(),
            cap: capacity,
        }
    }

    /// Maximum number of elements the ring can hold.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.cap
    }

    /// Current number of elements in the ring.
    #[inline]
    pub fn len(&self) -> usize {
        let head = self.head.0.load(Ordering::Acquire);
        let tail = self.tail.0.load(Ordering::Acquire);
        let slots = self.buf.len();
        if tail >= head {
            tail - head
        } else {
            slots - head + tail
        }
    }

    /// Returns `true` if the ring contains no elements.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Attempt to push `value` into the ring without blocking.
    ///
    /// Returns `Err(value)` if the ring is full.
    pub fn try_push(&self, value: T) -> Result<(), T> {
        let tail = self.tail.0.load(Ordering::Relaxed);
        let next = (tail + 1) % self.buf.len();
        let head = self.head.0.load(Ordering::Acquire);
        if next == head {
            return Err(value);
        }
        // SAFETY: `tail` is a producer-owned slot and not equal to `head` (ring not full),
        // so no consumer reads it concurrently. MaybeUninit<T> is valid to write.
        unsafe {
            (*self.buf[tail].get()).write(value);
        }
        self.tail.0.store(next, Ordering::Release);
        Ok(())
    }

    /// Attempt to pop the oldest element from the ring without blocking.
    pub fn try_pop(&self) -> Option<T> {
        let head = self.head.0.load(Ordering::Relaxed);
        let tail = self.tail.0.load(Ordering::Acquire);
        if head == tail {
            return None;
        }
        // SAFETY: `head != tail` means producer initialized this slot before releasing tail.
        // Consumer owns this slot now and reads it exactly once before advancing head.
        let val = unsafe { (*self.buf[head].get()).assume_init_read() };
        let next = (head + 1) % self.buf.len();
        self.head.0.store(next, Ordering::Release);
        Some(val)
    }
}

impl<T> Drop for SpscRing<T> {
    fn drop(&mut self) {
        while self.try_pop().is_some() {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn push_pop_and_wraparound() {
        let ring = SpscRing::new(3);
        assert_eq!(ring.capacity(), 3);
        assert_eq!(ring.len(), 0);
        assert!(ring.try_pop().is_none());

        assert!(ring.try_push(10).is_ok());
        assert!(ring.try_push(20).is_ok());
        assert!(ring.try_push(30).is_ok());
        assert_eq!(ring.len(), 3);
        assert_eq!(ring.try_push(40), Err(40));

        assert_eq!(ring.try_pop(), Some(10));
        assert_eq!(ring.len(), 2);
        assert!(ring.try_push(40).is_ok());
        assert_eq!(ring.len(), 3);

        assert_eq!(ring.try_pop(), Some(20));
        assert_eq!(ring.try_pop(), Some(30));
        assert_eq!(ring.try_pop(), Some(40));
        assert_eq!(ring.try_pop(), None);
        assert_eq!(ring.len(), 0);
    }

    #[test]
    fn cross_thread_spsc() {
        let ring = Arc::new(SpscRing::new(64));
        let prod = Arc::clone(&ring);
        let count = 10_000usize;

        let handle = thread::spawn(move || {
            for i in 0..count {
                let mut v = i;
                while let Err(ret) = prod.try_push(v) {
                    v = ret;
                    thread::yield_now();
                }
            }
        });

        let mut received = 0usize;
        while received < count {
            if let Some(v) = ring.try_pop() {
                assert_eq!(v, received);
                received += 1;
            } else {
                thread::yield_now();
            }
        }
        handle.join().unwrap();
    }
}
