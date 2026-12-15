//! SIGKILL-based crash-consistency harness for sieveplate-store.
//!
//! ## What this proves — and what it does not
//!
//! SIGKILL kills the process immediately, but the kernel page cache keeps
//! every write that reached the OS: SIGKILL therefore APPROXIMATES a crash
//! at an arbitrary point but does NOT equal power loss. A machine crash or
//! power cut can additionally lose data that was only written to the page
//! cache (that is what the fsync paths tested by the unit tests are for).
//! This harness proves process-level crash consistency at an arbitrary
//! kill point:
//!
//! 1. every `put()` acknowledged before the kill (journaled + fsynced) is
//!    present afterwards via `get()` and hash-verifies on read;
//! 2. every deferred batch whose `flush()` was acknowledged is fully
//!    present;
//! 3. `EventLog::verify()` passes on reopen (torn tails recovered by the
//!    open-time truncation) and every acknowledged event-log append is
//!    readable;
//! 4. leftover files in the CAS `tmp/` staging directory can only come
//!    from the kill window (an interrupted write-temp→rename) — they are
//!    reported, not failed on.
//!
//! ## Design
//!
//! Parent (default mode): runs N iterations (default 8, or argv[1]). Each
//! iteration spawns a CHILD process of the SAME binary
//! (`crash_harness --child <store-root> <log-path> <journal-path>`),
//! sleeps a random 0.3–2.0 s, SIGKILLs the child, then reopens the store
//! and the event log IN THE PARENT and verifies them against the child's
//! journal. The journal is the ground truth of what the child acknowledged:
//! the child appends one line (JSON) after EACH acknowledged durable
//! operation, using O_APPEND-style open + `write_all` + `sync_all`.
//!
//! Child loop, per iteration `i`:
//! - `put()` of a unique 4 KiB object → journal `Put { hash }`;
//! - one `put_deferred()` per loop, flushed as a batch of 10 → journal
//!   `DeferredBatch { hashes }` after `flush()` returns Ok;
//! - four event-log appends per loop, `flush()` every 200 appends →
//!   journal `Events { through_seq }` after the flush returns Ok (four
//!   appends per loop so the 200-append checkpoint is reached inside a
//!   2 s kill window).
//!
//! Run: `cargo run -p sieveplate-store --release --example crash_harness [iterations]`

use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use sieveplate_store::{content_hash, ContentStore, EventLog};

const OBJ_BYTES: usize = 4096;
const DEFERRED_BATCH: usize = 10;
const APPENDS_PER_LOOP: u64 = 4;
const EVENTS_PER_FLUSH: u64 = 200;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() >= 5 && args[1] == "--child" {
        return child(&args[2], &args[3], &args[4]);
    }
    let iterations: usize = args
        .get(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(8);
    parent(iterations, args.get(2).map(|s| s.as_str()))
}

// ---------------------------------------------------------------------
// Journal: ground truth of acknowledged operations

#[derive(Serialize, Deserialize)]
enum JournalEntry {
    /// A `put()` returned Ok: the object is durable now.
    Put { hash: String },
    /// A `flush()` over this deferred batch returned Ok: every hash is durable.
    DeferredBatch { hashes: Vec<String> },
    /// An event-log `flush()` returned Ok: every seq `1..=through_seq` is durable.
    Events { through_seq: u64 },
}

struct Journal {
    file: fs::File,
}

impl Journal {
    /// O_APPEND-style open: appends are atomic up to the pipe-buf limit,
    /// and we fsync after every record so the journal never claims more
    /// than was actually acknowledged.
    fn open(path: &Path) -> std::io::Result<Self> {
        Ok(Self {
            file: OpenOptions::new().create(true).append(true).open(path)?,
        })
    }

    fn write_entry(&mut self, entry: &JournalEntry) -> std::io::Result<()> {
        let mut line = serde_json::to_vec(entry)?;
        line.push(b'\n');
        self.file.write_all(&line)?;
        self.file.sync_all()
    }
}

/// Read the journal back. A torn FINAL line (kill mid-`write_all`) is
/// skipped: an unparseable trailing entry can only be an acknowledgement we
/// then do NOT check, which loosens nothing. A parse error anywhere else is
/// fatal (the journal is append-only, so it must never happen).
fn read_journal(path: &Path) -> Result<(Vec<JournalEntry>, usize), String> {
    let data = match fs::read(path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), 0)),
        Err(e) => return Err(format!("read journal: {e}")),
    };
    let text = String::from_utf8(data).map_err(|e| format!("journal not utf-8: {e}"))?;
    let mut entries = Vec::new();
    let mut torn = 0usize;
    let lines: Vec<&str> = text.lines().collect();
    for (n, line) in lines.iter().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<JournalEntry>(line) {
            Ok(e) => entries.push(e),
            Err(e) => {
                let is_last = n + 1 == lines.len();
                if is_last {
                    torn += 1; // kill window tore the final entry
                } else {
                    return Err(format!("journal line {} unparseable mid-file: {e}", n + 1));
                }
            }
        }
    }
    Ok((entries, torn))
}

// ---------------------------------------------------------------------
// Child mode

fn payload(loop_i: u64, slot: u64) -> Vec<u8> {
    let mut data = vec![0u8; OBJ_BYTES];
    let tag = format!(
        "crash-harness/pid{}:loop{loop_i}:slot{slot}:{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    data[..tag.len()].copy_from_slice(tag.as_bytes());
    data
}

/// Runs until SIGKILLed. Every operation that returns Ok is journaled and
/// the journal entry is fsynced BEFORE the next operation starts, so the
/// journal is a strict subset of what the store/log have acknowledged.
fn child(root: &str, log_path: &str, journal_path: &str) -> Result<(), Box<dyn std::error::Error>> {
    let store = ContentStore::open(root)?;
    let log = EventLog::open(log_path)?;
    let mut journal = Journal::open(Path::new(journal_path))?;

    let mut deferred: Vec<String> = Vec::new();
    let mut events_since_flush: u64 = 0;
    let mut i: u64 = 0;
    loop {
        // 1) durable put of a unique 4 KiB object
        let hash = store.put(&payload(i, 0))?;
        journal.write_entry(&JournalEntry::Put {
            hash: hash.clone(),
        })?;

        // 2) deferred batch of 10, group-committed by one flush()
        let dhash = store.put_deferred(&payload(i, 1))?;
        deferred.push(dhash);
        if deferred.len() >= DEFERRED_BATCH {
            store.flush()?;
            let hashes = std::mem::take(&mut deferred);
            journal.write_entry(&JournalEntry::DeferredBatch { hashes })?;
        }

        // 3) event-log appends; flush + journal the durable seq every 200
        for slot in 0..APPENDS_PER_LOOP {
            log.append(
                "harness.tick",
                vec![
                    ("loop".into(), i.to_string()),
                    ("slot".into(), slot.to_string()),
                    ("hash".into(), hash.clone()),
                ],
            )?;
        }
        events_since_flush += APPENDS_PER_LOOP;
        if events_since_flush >= EVENTS_PER_FLUSH {
            log.flush()?;
            let through_seq = log.len()?;
            journal.write_entry(&JournalEntry::Events { through_seq })?;
            events_since_flush = 0;
        }
        i += 1;
    }
}

// ---------------------------------------------------------------------
// Parent mode

struct Rng(u64);

impl Rng {
    fn new() -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.subsec_nanos() as u64 ^ d.as_secs())
            .unwrap_or(0x9E37_79B9_7F4A_7C15);
        Rng(nanos ^ ((std::process::id() as u64) << 32) | 1)
    }

    /// xorshift64*
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Kill delay in ms: 0.3–2.0 s inclusive, uniform.
    fn kill_delay_ms(&mut self) -> u64 {
        300 + self.next_u64() % 1701
    }
}

struct IterReport {
    puts: usize,
    batches: usize,
    deferred_objects: usize,
    event_flushes: usize,
    max_acked_seq: u64,
    records: usize,
    torn_journal_tail: usize,
    tmp_leftovers: Vec<PathBuf>,
}

fn count_tmp_leftovers(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let tmp = root.join("tmp");
    if let Ok(rd) = fs::read_dir(&tmp) {
        for entry in rd.flatten() {
            if entry.path().is_file() {
                out.push(entry.path());
            }
        }
    }
    out
}

/// Reopen store + log in the parent and verify everything the journal says
/// was acknowledged.
fn verify_iteration(
    root: &Path,
    log_path: &Path,
    journal_path: &Path,
) -> Result<IterReport, String> {
    let (entries, torn_journal_tail) = read_journal(journal_path)?;

    let store = ContentStore::open(root).map_err(|e| format!("store open: {e}"))?;
    let log = EventLog::open(log_path).map_err(|e| format!("log open: {e}"))?;
    log.verify().map_err(|e| format!("EventLog::verify: {e}"))?;

    let mut puts = 0usize;
    let mut batches = 0usize;
    let mut deferred_objects = 0usize;
    let mut event_flushes = 0usize;
    let mut max_acked_seq = 0u64;
    for entry in &entries {
        match entry {
            JournalEntry::Put { hash } => {
                puts += 1;
                let data = store
                    .get(hash)
                    .map_err(|e| format!("get(put-acked {hash}): {e}"))?
                    .ok_or_else(|| format!("put-acked object {hash} is MISSING"))?;
                // get() re-hashes on read (Integrity error on mismatch);
                // assert the identity explicitly as well.
                if content_hash(&data) != *hash {
                    return Err(format!("put-acked object {hash} hash-verifies FAILED"));
                }
            }
            JournalEntry::DeferredBatch { hashes } => {
                batches += 1;
                deferred_objects += hashes.len();
                for h in hashes {
                    store
                        .get(h)
                        .map_err(|e| format!("get(flush-acked {h}): {e}"))?
                        .ok_or_else(|| format!("flush-acked deferred object {h} is MISSING"))?;
                }
            }
            JournalEntry::Events { through_seq } => {
                event_flushes += 1;
                max_acked_seq = max_acked_seq.max(*through_seq);
            }
        }
    }

    // Every acknowledged append record must be readable, in order.
    let records = log.records().map_err(|e| format!("records(): {e}"))?;
    let have: HashSet<u64> = records.iter().map(|r| r.seq).collect();
    for s in 1..=max_acked_seq {
        if !have.contains(&s) {
            return Err(format!("acknowledged event seq {s} is MISSING"));
        }
    }

    Ok(IterReport {
        puts,
        batches,
        deferred_objects,
        event_flushes,
        max_acked_seq,
        records: records.len(),
        torn_journal_tail,
        tmp_leftovers: count_tmp_leftovers(root),
    })
}

fn parent(iterations: usize, base_override: Option<&str>) -> Result<(), Box<dyn std::error::Error>> {
    let exe = std::env::current_exe()?;
    let base = match base_override {
        Some(b) => b.into(),
        None => std::env::temp_dir().join(format!("crash-harness-{}", std::process::id())),
    };
    let _ = fs::remove_dir_all(&base);
    fs::create_dir_all(&base)?;
    println!(
        "crash_harness: {iterations} iterations, kill delay 0.3-2.0 s, \
         NOTE: SIGKILL approximates but does not equal power loss"
    );

    let mut rng = Rng::new();
    let mut failures = 0usize;
    for it in 0..iterations {
        let dir = base.join(format!("iter-{it}"));
        fs::create_dir_all(&dir)?;
        let store_root = dir.join("store");
        let log_path = dir.join("events.jsonl");
        let journal_path = dir.join("journal.jsonl");

        let mut child = Command::new(&exe)
            .arg("--child")
            .arg(&store_root)
            .arg(&log_path)
            .arg(&journal_path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        let pid = child.id();
        let delay = Duration::from_millis(rng.kill_delay_ms());
        std::thread::sleep(delay);
        let killed_ok = child.kill().is_ok(); // SIGKILL
        let status = child.wait()?;

        match verify_iteration(&store_root, &log_path, &journal_path) {
            Ok(r) => {
                let exit_note = if killed_ok && status.signal() == Some(9 /* SIGKILL */) {
                    "killed".to_string()
                } else {
                    format!("UNEXPECTED EXIT {status:?} (child died on its own)")
                };
                println!(
                    "iter {it}: pid {pid} {exit_note} after {}ms | \
                     journal: {} puts, {} deferred batches ({} objects), \
                     {} event flushes (acked seq <= {}) | \
                     log: {} records, verify ok | \
                     torn journal tail: {} | tmp leftovers: {} | PASS",
                    delay.as_millis(),
                    r.puts,
                    r.batches,
                    r.deferred_objects,
                    r.event_flushes,
                    r.max_acked_seq,
                    r.records,
                    r.torn_journal_tail,
                    r.tmp_leftovers.len(),
                );
                if r.torn_journal_tail > 0 || !r.tmp_leftovers.is_empty() {
                    println!(
                        "           kill-window artifacts: {:?}",
                        r.tmp_leftovers
                    );
                }
            }
            Err(why) => {
                failures += 1;
                println!(
                    "iter {it}: pid {pid} after {}ms | FAIL: {why}",
                    delay.as_millis()
                );
            }
        }
    }

    let passed = iterations - failures;
    println!("==== crash_harness summary: {iterations} iterations, {passed} passed, {failures} failed ====");
    if failures == 0 {
        let _ = fs::remove_dir_all(&base);
    } else {
        println!("iteration data kept for inspection at {}", base.display());
    }
    if failures > 0 {
        std::process::exit(1);
    }
    Ok(())
}
