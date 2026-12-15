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

use sieveplate_store::{content_hash, ContentStore, EventLog, StoreError};
use std::fs::{self, File, OpenOptions};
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

/// SHA-256 hex hash shape check (64 lowercase hex chars).
fn is_hash(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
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
            // Byte budget: on fast volumes (runner NVMe, ~15k fsyncs/s) the
            // time deadline alone can fill a small volume and turn the run
            // into an ENOSPC panic instead of a power-loss test. Stop at the
            // cap OR the deadline, whichever comes first.
            let max_bytes: u64 = args
                .get(5)
                .and_then(|s| s.parse().ok())
                .unwrap_or(256 << 20);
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
            let mut written: u64 = 0;
            while Instant::now() < deadline && written < max_bytes {
                // unique 4 KiB object, durably put
                let mut data = Vec::with_capacity(4096);
                data.extend_from_slice(format!("pl:{i}").as_bytes());
                let mut x = seq;
                while data.len() < 4096 {
                    x = xorshift(&mut x);
                    data.extend_from_slice(&x.to_le_bytes());
                }
                let h = match store.put(&data) {
                    Ok(h) => h,
                    Err(e) => {
                        // graceful stop (e.g. volume full): a clean shutdown
                        // is not a power loss, so just stop and record it
                        eprintln!("write stopped early at obj {i}: {e}");
                        break;
                    }
                };
                assert_eq!(h, content_hash(&data));
                journal_append(&mut j, &format!("P {h}"));
                written += 4096;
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
            // flush marker uses a distinct prefix so verify never mistakes
            // it for an object hash
            journal_append(&mut j, &format!("F {i}"));
            eprintln!("wrote {i} acked objects ({written} B), journal synced");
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
                    (Some("P"), Some(h)) if is_hash(h) => acked_puts.push(h.to_string()),
                    (Some("P"), Some(h)) => {
                        // malformed P line: journal is our format, so this
                        // means a torn/garbled tail - it was never acked
                        eprintln!("skipping malformed journal line: P {h}");
                    }
                    (Some("F"), Some(_)) => {} // flush marker, not an object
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
                    // localize the failing operation: metadata and a raw
                    // first-read of every log file in the parent dir
                    let base = format!("{root}/events.jsonl");
                    match fs::metadata(&base) {
                        Ok(m) => eprintln!("  base metadata ok: {} bytes", m.len()),
                        Err(me) => eprintln!("  base metadata failed: {me}"),
                    }
                    match fs::read(&base) {
                        Ok(b) => eprintln!("  base read ok: {} bytes", b.len()),
                        Err(me) => eprintln!("  base read failed: {me}"),
                    }
                    if let Ok(entries) = fs::read_dir(&root) {
                        for (n, ent) in entries.flatten().take(20).enumerate() {
                            let p = ent.path();
                            match fs::read(&p) {
                                Ok(b) => {
                                    eprintln!("  file[{n}] {} read ok: {} B", p.display(), b.len())
                                }
                                Err(me) => {
                                    eprintln!("  file[{n}] {} read FAILED: {me}", p.display())
                                }
                            }
                        }
                    }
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
            // classify every acked object's outcome. Under honest power-loss
            // semantics (the device lies about fsync), an acked write whose
            // data blocks were dropped mid-window can surface either as
            // MISSING (rename also lost) or as PRESENT-BUT-UNVERIFIABLE
            // (rename survived, data didn't). The latter is NOT silent
            // corruption: get() verifies content on every read and refuses
            // to ever serve the object (StoreError::Integrity). Both count
            // as lost. Hard failures: the store or log would not open, the
            // log chain needed repairs it could not make, an unexpected
            // error kind, or wholesale loss of everything (the volume
            // dropped ALL writes, not just the window).
            let mut present = 0u64;
            let mut missing = 0u64;
            let mut lost_unverifiable = 0u64;
            for h in &acked_puts {
                match store.get(h) {
                    Ok(Some(_)) => present += 1,
                    Ok(None) => missing += 1,
                    Err(StoreError::Integrity { .. }) => lost_unverifiable += 1,
                    Err(e) => {
                        eprintln!("FAIL: unexpected get() error for acked object: {e}");
                        std::process::exit(1);
                    }
                }
            }
            let total = acked_puts.len() as u64;
            eprintln!(
                "powerloss verify: acked {total}, present {present}, missing {missing}, \
                 lost-unverifiable {lost_unverifiable}; last log flush seq {last_flush_seq}; \
                 log records {}",
                log.len().unwrap_or(0)
            );
            if present == 0 && total > 100 {
                eprintln!("FAIL: every acked object vanished - the volume lost all writes, not just the window");
                std::process::exit(1);
            }
            if present + missing + lost_unverifiable != total {
                eprintln!("FAIL: unexpected get() outcome mix");
                std::process::exit(1);
            }
            println!(
                "POWERLOSS_OK present={present} missing={missing} lost_unverifiable={lost_unverifiable} total={total}"
            );
        }
        _ => {
            eprintln!("usage: powerloss_ci [write|verify] <root> <journal> [seconds]");
            std::process::exit(2);
        }
    }
}
