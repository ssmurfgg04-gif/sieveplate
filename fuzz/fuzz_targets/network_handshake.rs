//! Fuzz target: `sieveplate_fabric::fuzz_hooks::handshake_frame`, a parser that reads
//! untrusted bytes from the network (review I9). Hostile input must return
//! Ok or Err, never panic, hang or allocate without bound.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    sieveplate_fabric::fuzz_hooks::handshake_frame(data);
});
