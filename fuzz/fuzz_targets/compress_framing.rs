//! Fuzz target: CAS compressed-object framing (`compress.rs`).
//!
//! Two shapes per input:
//! 1. the raw bytes as a framed object (bad magic / short header paths);
//! 2. a biased variant with a valid ZSP1 magic forced and the first
//!    four input bytes reinterpreted as the original-length header, so
//!    mutations reach the zstd decoder and the length-mismatch checks
//!    instead of dying at the magic comparison every time.
//!
//! Sane outputs are round-tripped through compress/decompress and
//! asserted equal (small outputs only, to bound per-iteration cost).
//! Everything else must return Ok or Err, never panic.

#![no_main]

use libfuzzer_sys::fuzz_target;
use sieveplate_store::compress::{FRAME_HEADER_LEN, MAGIC};

fuzz_target!(|data: &[u8]| {
    let _ = sieveplate_store::decompress(data);

    if data.len() >= 4 {
        let mut framed = Vec::with_capacity(data.len() + MAGIC.len());
        framed.extend_from_slice(&MAGIC);
        framed.extend_from_slice(&data[..4]);
        framed.extend_from_slice(&data[4..]);
        debug_assert_eq!(framed.len(), data.len() + MAGIC.len());
        let _ = FRAME_HEADER_LEN;
        if let Ok(out) = sieveplate_store::decompress(&framed) {
            if out.len() <= (1 << 20) {
                let reframed = sieveplate_store::compress(&out, sieveplate_store::DEFAULT_LEVEL);
                let back = sieveplate_store::decompress(&reframed)
                    .expect("compress output must decompress");
                assert_eq!(back, out, "compress/decompress round trip mismatch");
            }
        }
    }
});
