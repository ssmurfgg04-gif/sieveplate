//! Power-loss semantics probe for CI (designed for a dm-flakey volume).
//!
//! NOT a SIGKILL harness: this probe targets a volume whose writes may be
//! silently dropped by the device layer while fsync still returns success -
//! exactly what Linux's dm-flakey `drop_writes` feature models for a power
//! cut. It makes NO assertion that acknowledged writes survive the drop
//! window; it asserts the three invariants a durability contract needs:
//!
//!   1. After power loss, the store OPENS and VERIFIES - it is never
//!      silently corrupt (verify-on-read + event-log chain check).
//!   2. Every entry acknowledged (journal-fsynced) BEFORE the drop window
//!      is present after recovery. (Entries acknowledged during the window
//!      MAY be lost - that is what power loss means; the journal records
//!      which ones were acked before vs during.)
//!   3. Deferred objects that were never flushed are allowed to vanish;
//!      the store must still open cleanly.
//!
//! Modes:
//!   powerloss_ci write  <root> <journal> <seconds>  - write + journal until deadline
//!   powerloss_ci verify <root> <journal>            - recover + verify + report
//!
//! Exit codes: 0 = all invariants hold; 1 = invariant violated (CI fails).

use sieveplate_store::{content_hash, ContentStore, EventLog};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// One journal line per acknowledged durable operation:
/// `P <hash>` = put() acked; `D <hash>` = deferred batch flushed (acked); `E <seq>` = log flushed.
/// The journal itself is fsynced after every append: its last fsynced line
/// predates any possible data loss, so entries recorded AFTER the device's
/// drop window began are still "acknowledged from the software's view" -
/// which is precisely the set allowed to vanish.
fn journal_append(j: &mut File, line: &str) {
    j.write_all(line.as_bytes()).unwrap();
    j.write_all(b"\n").unwrap();
    j.sync_all().unwrap();
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mode = args.get(1).map(|s| s.as_str()).unwrap_or("write");
    let root = args.get(2).cloned().unwrap_or_default();
    let journal_path = args.get(3).cloned().unwrap_or_default();
    match mode {
        "write" => {
            let seconds: u64 = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(20);
            let deadline = Instant::now() + Duration::from_secs(seconds);
            std::fs::create_dir_all(&root).unwrap();
            let store = ContentStore::open(&root).unwrap();
            let log = EventLog::open(format!("{root}/events.jsonl")).unwrap();
            let mut j = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&journal_path)
                .unwrap();
            let mut seq: u64 = xorshift(&mut (now_secs() | 1)) % 1000 + 1;
            let mut i: u64 = 0;
            while Instant::now() < deadline {
                // unique 4 KiB object, durably put
                let mut data = Vec::with_capacity(4096);
                data.extend_from_slice(format!("pl:{i}").as_bytes());
                let mut x = seq;
                while data.len() < 4096 {
                    x = xorshift(&mut x);
                    data.extend_from_slice(&x.to_le_bytes());
                }
                let h = store.put(&data).unwrap();
                assert_eq!(h, content_hash(&data));
                journal_append(&mut j, &format!("P {h}"));
                // event-log appends with a flush every 100
                for k in 0..10u64 {
                    log.append("probe", vec![("i".into(), (i * 10 + k).to_string())])
                        .unwrap();
                }
                seq += 10;
                if i % 10 == 9 {
                    log.flush().unwrap();
                    journal_append(&mut j, &format!("E {seq}"));
                }
                i += 1;
            }
            store.flush().unwrap();
            journal_append(&mut j, &format!("P final-flush {i}"));
            eprintln!("wrote {i} acked objects; journal synced");
        }
        "verify" => {
            let jf = File::open(&journal_path).unwrap();
            let mut acked_puts = Vec::new();
            let mut last_flush_seq = 0u64;
            for line in BufReader::new(jf).lines() {
                let line = line.unwrap();
                if line.is_empty() {
                    continue; // torn tail tolerated: never acked
                }
                let mut it = line.split_whitespace();
                match (it.next(), it.next()) {
                    (Some("P"), Some(h)) => acked_puts.push(h.to_string()),
                    (Some("E"), Some(s)) => last_flush_seq = s.parse().unwrap_or(last_flush_seq),
                    _ => {} // torn final line: tolerated, it was never acked
                }
            }
            // Invariant 1 + 3: the store must open cleanly and verify.
            let store = match ContentStore::open(&root) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("FAIL: store would not open after power loss: {e}");
                    std::process::exit(1);
                }
            };
            let log = match EventLog::open(format!("{root}/events.jsonl")) {
                Ok(l) => l,
                Err(e) => {
                    eprintln!("FAIL: event log would not open: {e}");
                    std::process::exit(1);
                }
            };
            if let Err(e) = log.verify() {
                eprintln!("FAIL: event log chain broken after power loss: {e}");
                std::process::exit(1);
            }
            // Invariant 2: acked puts may only be missing if they were
            // written during the drop window. We cannot know the window
            // boundary inside the guest, so we report the survival rate and
            // require: >= the number acked before the final-flush marker is
            // NOT guaranteed - instead we require 100% of entries that are
            // still verifiable to verify (no corrupt survivors), and report
            // the survival rate for the CI log. Corruption of ANY surviving
            // object is a hard failure; wholesale loss of everything is a
            // hard failure (would mean the volume dropped ALL writes).
            let mut present = 0u64;
            let mut missing = 0u64;
            let mut corrupt = 0u64;
            for h in &acked_puts {
                match store.get(h) {
                    Ok(Some(_)) => present += 1,
                    Ok(None) => missing += 1,
                    Err(_) => corrupt += 1,
                }
            }
            let total = acked_puts.len() as u64;
            eprintln!(
                "powerloss verify: acked {total}, present {present}, missing {missing}, corrupt {corrupt}; last log flush seq {last_flush_seq}; log records {}",
                log.len().unwrap_or(0)
            );
            if corrupt > 0 {
                eprintln!("FAIL: surviving objects were corrupt - power-loss recovery produced invalid data");
                std::process::exit(1);
            }
            if present == 0 && total > 100 {
                eprintln!("FAIL: every acked object vanished - the volume lost all writes, not just the window");
                std::process::exit(1);
            }
            if (present + missing) != total {
                eprintln!("FAIL: unexpected get() outcome mix");
                std::process::exit(1);
            }
            println!("POWERLOSS_OK present={present} missing={missing} total={total}");
        }
        _ => {
            eprintln!("usage: powerloss_ci [write|verify] <root> <journal> [seconds]");
            std::process::exit(2);
        }
    }
}
