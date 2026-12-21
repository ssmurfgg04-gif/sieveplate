//! Fuzz target: the Modbus/TCP read-holding-registers response parser
//! (`sieveplate_senses::modbus`), which reads bytes from a field device
//! over the network (review I9). Must return Ok or Err, never panic.

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.len() < 3 {
        return;
    }
    let tid = u16::from_be_bytes([data[0], data[1]]);
    let unit = data[2];
    let _ = sieveplate_senses::modbus::parse_read_holding_response(&data[3..], tid, unit);
});
