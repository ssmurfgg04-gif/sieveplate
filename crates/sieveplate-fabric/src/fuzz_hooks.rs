//! Entry points for the fuzz targets in `fuzz/` (review I9): the parsers
//! that read untrusted bytes from the network. Not part of the public API.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

/// Drive a future whose I/O is an in-memory `&[u8]` to completion. Reads
/// from a slice never return `Pending`, so no runtime is needed.
fn run<F: Future>(f: F) -> F::Output {
    let mut f = pin!(f);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
            return v;
        }
    }
}

/// SIEVE1 handshake frame decoder (`len | bincode HsFrame`).
pub fn handshake_frame(data: &[u8]) {
    let mut r = data;
    let _ = run(crate::secure::read_hs_for_fuzz(&mut r));
}

/// Sealed link frame reader: length check, peer budget, allocation.
pub fn sealed_frame(data: &[u8]) {
    let limits = crate::net::FrameLimits {
        max_frame: 64 * 1024,
        max_violations: 4,
        budget: Arc::new(crate::net::PeerBudget::new(256 * 1024)),
    };
    let mut r = data;
    while !r.is_empty() {
        if run(crate::net::read_sealed(&mut r, &limits, "fuzz-peer")).is_err() {
            break;
        }
    }
}

/// Bus batch splitter (`u32-be len | frame`*).
pub fn bus_batch(data: &[u8]) {
    let _ = crate::bus::split_frames_for_fuzz(data);
}

#[cfg(test)]
mod tests {
    //! The fuzz entry points must survive simple hostile inputs in plain
    //! `cargo test` too (the fuzz job runs weekly).
    #[test]
    fn hooks_return_on_hostile_input() {
        let inputs: [&[u8]; 6] = [
            b"",
            b"\x00\x00\x00",
            b"\xff\xff\xff\xff",
            b"\x00\x00\x00\x04abcd",
            b"\x00\x00\x00\x02hi\x00\x00\x00\x09short",
            &[0x7f; 300],
        ];
        for d in inputs {
            super::handshake_frame(d);
            super::sealed_frame(d);
            super::bus_batch(d);
        }
    }
}
