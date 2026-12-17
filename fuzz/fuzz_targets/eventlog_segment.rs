//! Fuzz target: event-log segment parsing.
//!
//! Exercises the read-only segment reader (`EventLog::read_records` and
//! `EventLog::verify_path`, the same entry points `sieve store verify`
//! uses) plus direct `EventRecord` serde parsing. Input bytes are
//! written as segment 0 (`events.log`), then again split across segment
//! 0 and segment 1 (`events.log.seg-1`) so segment discovery and
//! cross-segment chain walking are covered too. Every result is
//! ignored: hostile input must return Ok or Err, never panic.

#![no_main]

use libfuzzer_sys::fuzz_target;
use std::io::Write;
use std::path::PathBuf;
use std::sync::OnceLock;

use sieveplate_store::{EventLog, EventRecord};

fn scratch_dir() -> &'static PathBuf {
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("sieve-fuzz-eventlog-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create fuzz scratch dir");
        dir
    })
}

fn write_file(path: &std::path::Path, bytes: &[u8]) {
    let mut f = std::fs::File::create(path).expect("create fuzz segment file");
    f.write_all(bytes).expect("write fuzz segment file");
}

fuzz_target!(|data: &[u8]| {
    // Direct record-line parse (what the segment reader does per line).
    let _ = serde_json::from_slice::<EventRecord>(data);

    let dir = scratch_dir();
    let base = dir.join("events.log");
    let seg1 = dir.join("events.log.seg-1");
    let _ = std::fs::remove_file(&seg1);

    // Segment 0 only.
    write_file(&base, data);
    let _ = EventLog::read_records(&base);
    let _ = EventLog::verify_path(&base);

    // Split across two segments: segment discovery must pick up .seg-1.
    if data.len() > 2 {
        let mid = data.len() / 2;
        write_file(&base, &data[..mid]);
        write_file(&seg1, &data[mid..]);
        let _ = EventLog::read_records(&base);
        let _ = EventLog::verify_path(&base);
    }
});
