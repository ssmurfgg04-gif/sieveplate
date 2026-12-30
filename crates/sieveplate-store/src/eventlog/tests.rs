//! Event log tests (split out of `eventlog.rs`, review N6).

use super::*;

/// A process-cell worker is forked while the log is open: between
/// `fork` and `exec` it holds a copy of the lock fd (same open file
/// description, so the same flock). Dropping the log must release the
/// lock anyway, or an immediate reopen fails with "already open".
/// A `dup` of the fd models that copy exactly.
#[test]
fn drop_releases_flock_even_if_a_forked_copy_of_the_fd_lives() {
    let dir = std::env::temp_dir().join(format!("sp-forkfd-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("events.jsonl");
    let log = EventLog::open(&path).unwrap();
    log.append("x", vec![]).unwrap();
    let child_copy = log.inner.lock_file.try_clone().unwrap();
    drop(log);
    let reopened = EventLog::open(&path);
    assert!(
        reopened.is_ok(),
        "lock outlived the log via a duplicated fd: {:?}",
        reopened.err()
    );
    drop(child_copy);
    drop(reopened);
    // The maintenance guard follows the same rule.
    let guard = EventLog::lock_exclusive(&path).unwrap();
    let guard_copy = guard._file.as_ref().unwrap().try_clone().unwrap();
    drop(guard);
    assert!(EventLog::lock_exclusive(&path).is_ok());
    drop(guard_copy);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn chain_append_verify_and_tamper_detection() {
    let dir = std::env::temp_dir().join(format!("sp-log-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("events.jsonl");
    {
        let log = EventLog::open(&path).unwrap();
        log.append("cell.create", vec![("cell".into(), "counter".into())])
            .unwrap();
        log.append(
            "turn.ok",
            vec![
                ("cell".into(), "counter".into()),
                ("us".into(), "42".into()),
            ],
        )
        .unwrap();
        assert!(log.verify().is_ok());
        // Barrier before the direct file rewrite below: appends are
        // fire-and-forget, so make the queued writes land first.
        log.flush().unwrap();
    }
    // tamper: rewrite a line
    // same-length rewrite: well-formed records, wrong hashes
    let data = replace_bytes(fs::read(&path).unwrap(), b"counter", b"hacker1");
    fs::write(&path, data).unwrap();
    let log = EventLog::open(&path);
    assert!(log.is_err() || log.unwrap().verify().is_err());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn facts_projection() {
    let dir = std::env::temp_dir().join(format!("sp-facts-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let log = EventLog::open(dir.join("e.jsonl")).unwrap();
    log.append(
        "cell.wake",
        vec![("cell".into(), "c1".into()), ("us".into(), "900".into())],
    )
    .unwrap();
    let facts = log.facts().unwrap();
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].pred, "wake");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn facts_expand_create_and_destroy_batches() {
    let dir = std::env::temp_dir().join(format!("sp-facts-batch-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let log = EventLog::open(dir.join("e.jsonl")).unwrap();
    log.append(
        "cell.create_batch",
        vec![
            ("vat".into(), "core".into()),
            ("n".into(), "2".into()),
            ("cells".into(), "a=builtin:kv;b=builtin:kv".into()),
        ],
    )
    .unwrap();
    log.append(
        "cell.destroy_batch",
        vec![
            ("vat".into(), "core".into()),
            ("n".into(), "1".into()),
            ("cells".into(), "a".into()),
        ],
    )
    .unwrap();
    let facts = log.facts().unwrap();
    let creates: Vec<&Fact> = facts.iter().filter(|f| f.pred == "create").collect();
    let destroys: Vec<&Fact> = facts.iter().filter(|f| f.pred == "destroy").collect();
    assert_eq!(creates.len(), 2);
    assert_eq!(destroys.len(), 1);
    assert_eq!(
        destroys[0].terms,
        vec![destroys[0].terms[0].clone(), Term::Sym("a".into())]
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn second_open_same_path_fails_until_first_dropped() {
    let dir = std::env::temp_dir().join(format!("sp-flock-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("e.jsonl");
    let log = EventLog::open(&path).unwrap();
    match EventLog::open(&path) {
        Err(StoreError::AlreadyOpen(opened)) => {
            assert!(
                opened.contains("e.jsonl"),
                "AlreadyOpen should name the path, got {opened}"
            );
        }
        Ok(_) => panic!("second open of the same path must fail while first is alive"),
        Err(e) => panic!("expected AlreadyOpen, got {e:?}"),
    }
    // The failed second open must not disturb the live log.
    log.append("cell.create", vec![("cell".into(), "c1".into())])
        .unwrap();
    assert!(log.verify().is_ok());
    drop(log);
    // Lock released on drop: reopening succeeds and replays the chain.
    let log = EventLog::open(&path).unwrap();
    assert_eq!(log.len().unwrap(), 1);
    assert!(log.verify().is_ok());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn open_truncates_torn_tail() {
    let dir = std::env::temp_dir().join(format!("sp-torn-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("e.jsonl");
    {
        let log = EventLog::open(&path).unwrap();
        log.append("cell.create", vec![("cell".into(), "c1".into())])
            .unwrap();
        log.append("cell.create", vec![("cell".into(), "c2".into())])
            .unwrap();
        // Barrier before manipulating the file directly below.
        log.flush().unwrap();
    }
    // Simulate SIGKILL mid-append: chop the last line in half.
    let data = fs::read(&path).unwrap();
    let last_nl = data.len() - 1;
    let prev_nl = data[..last_nl].iter().rposition(|b| *b == b'\n').unwrap();
    let cut = prev_nl + 1 + (last_nl - prev_nl) / 2;
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(cut as u64)
        .unwrap();
    // Reopen: torn tail discarded, chain to seq 1 intact, new appends valid.
    let log = EventLog::open(&path).unwrap();
    assert_eq!(log.len().unwrap(), 1);
    assert!(log.verify().is_ok());
    log.append("cell.create", vec![("cell".into(), "c3".into())])
        .unwrap();
    assert!(log.verify().is_ok());
    assert_eq!(log.len().unwrap(), 2);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rotation_chain_and_compaction() {
    let dir = std::env::temp_dir().join(format!("sp-rotate-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("e.jsonl");
    let last_seq;
    {
        let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
        for i in 0..40 {
            log.append(
                "cell.create",
                vec![
                    ("cell".into(), format!("c{i}")),
                    ("pad".into(), "x".repeat(100)),
                ],
            )
            .unwrap();
        }
        // Barrier: appends are fire-and-forget, so wait for the writer
        // to land (and rotate) them before inspecting segment files.
        log.flush().unwrap();
        let segs = discover_segments(&path);
        assert!(segs.len() >= 3, "expected rotation, got {segs:?}");
        assert!(log.verify().is_ok());
        let recs = log.records().unwrap();
        assert_eq!(recs.len() as u64, log.len().unwrap());
        assert!(
            recs.iter().any(|r| r.kind == "log.rotate"),
            "rotation records must be in the chain"
        );
        last_seq = log.len().unwrap();
        // Keep only the tail (from the last seq): every sealed segment
        // is fully before it and must be deleted; the active one stays.
        let deleted = log.compact(last_seq).unwrap();
        assert!(deleted >= 1, "sealed segments compacted");
        let recs = log.records().unwrap();
        assert!(!recs.is_empty());
        assert!(recs[0].seq > 1, "head anchored within retained tail");
        assert!(log.verify().is_ok(), "verify anchors at retained head");
        log.append("cell.create", vec![("cell".into(), "after".into())])
            .unwrap();
        assert!(log.verify().is_ok());
    }
    // Reopen: remaining segments replay (first prev = compacted-away
    // predecessor) and a torn tail on the last segment still truncates.
    let log = EventLog::open(&path).unwrap();
    assert!(log.verify().is_ok());
    let len_before = log.len().unwrap();
    drop(log);
    let segs = discover_segments(&path);
    let last_path = segs.last().unwrap().1.clone();
    {
        let mut f = OpenOptions::new().append(true).open(&last_path).unwrap();
        f.write_all(b"{\"seq\":9999,\"kind\":\"torn").unwrap();
    }
    let log = EventLog::open(&path).unwrap();
    assert_eq!(log.len().unwrap(), len_before);
    assert!(log.verify().is_ok());
    let _ = fs::remove_dir_all(&dir);
}

// -----------------------------------------------------------------
// Directory durability (segment creation / rotation / compaction)

#[test]
fn rotation_durability_dir_synced_before_ack_and_reopen_clean() {
    let dir = std::env::temp_dir().join(format!("sp-rotdur-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("e.jsonl");
    let written: Vec<(u64, String, String)>;
    {
        let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
        // Fresh path: the lock open above created segment 0; open must
        // have made that creation durable (file sync_all + dir fsync).
        assert!(
            dir_sync_count(&dir) >= 1,
            "creating the active segment must fsync its parent directory"
        );
        let before = dir_sync_count(&dir);
        for i in 0..60 {
            log.append(
                "cell.create",
                vec![
                    ("cell".into(), format!("c{i}")),
                    ("pad".into(), "x".repeat(120)),
                ],
            )
            .unwrap();
        }
        log.flush().unwrap();
        let segs = discover_segments(&path);
        assert!(segs.len() >= 3, "expected rotation, got {segs:?}");
        // Exactly one dir fsync per rotation (per-path counting makes
        // this exact even with other tests running in parallel).
        assert_eq!(
            dir_sync_count(&dir) - before,
            segs.len() - 1,
            "every rotation must fsync the segment directory"
        );
        let recs = log.records().unwrap();
        assert!(recs.iter().any(|r| r.kind == "log.rotate"));
        assert!(log.verify().is_ok());
        written = recs
            .iter()
            .map(|r| (r.seq, r.hash.clone(), r.prev.clone()))
            .collect();
    }
    // Fresh EventLog on the same path: all records present, chain OK.
    let log = EventLog::open(&path).unwrap();
    assert_eq!(log.len().unwrap(), written.len() as u64);
    let read_back: Vec<(u64, String, String)> = log
        .records()
        .unwrap()
        .iter()
        .map(|r| (r.seq, r.hash.clone(), r.prev.clone()))
        .collect();
    assert_eq!(read_back, written, "all records must survive reopen");
    assert!(log.verify().is_ok());
    // Reopening an existing log creates and rotates nothing: no dir syncs.
    let before = dir_sync_count(&dir);
    drop(log);
    let log = EventLog::open(&path).unwrap();
    assert!(log.verify().is_ok());
    assert_eq!(
        dir_sync_count(&dir),
        before,
        "reopening an existing log must not dir-sync"
    );
    let _ = fs::remove_dir_all(&dir);
}

/// Simulated power loss: a lying device dropped every block of one
/// sealed segment while its directory entry survived. `open()` must
/// roll the log back to its last consistent prefix (records kept are
/// contiguous from seq 1; the chain verifies) instead of refusing to
/// open — the standard WAL recovery contract.
#[test]
fn power_loss_zeroed_sealed_segment_recovers_to_consistent_prefix() {
    let dir = std::env::temp_dir().join(format!("sp-plzero-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("e.jsonl");
    // total records on disk before the simulated loss (appends plus
    // the log.rotate records each rotation adds)
    let total_before;
    {
        let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
        for i in 0..80 {
            log.append(
                "cell.create",
                vec![
                    ("cell".into(), format!("c{i}")),
                    ("pad".into(), "x".repeat(120)),
                ],
            )
            .unwrap();
        }
        log.flush().unwrap();
        total_before = log.records().unwrap().len();
    }
    // zero out a sealed (non-active) segment: every data block dropped
    let segs = discover_segments(&path);
    let (_, damaged) = &segs[segs.len() - 2];
    fs::write(damaged, vec![0u8; 64 * 1024]).unwrap();
    let log = EventLog::open_with_threshold(path.clone(), 2048)
        .expect("zeroed sealed segment must power-loss-repair, not fail open");
    log.verify().expect("repaired log must verify");
    let recs = log.records().expect("records readable after repair");
    assert!(!recs.is_empty(), "prefix records survive");
    for (w, r) in recs.iter().enumerate() {
        assert_eq!(r.seq, (w + 1) as u64, "records contiguous from seq 1");
    }
    assert!(
        recs.len() < total_before,
        "repair must stop at the damaged segment (kept {}, had {total_before})",
        recs.len()
    );
    // the repaired log accepts and replays new appends
    log.append("post.repair", vec![("ok".into(), "1".into())])
        .unwrap();
    log.flush().unwrap();
    log.verify().unwrap();
}

/// Simulated power loss in the ACTIVE segment: a dropped block reads as
/// zeros while later blocks survive (dm-flakey CI). Open must roll back
/// to the consistent prefix, not fail with a parse error.
#[test]
fn power_loss_dropped_block_in_active_segment_recovers_to_prefix() {
    let dir = std::env::temp_dir().join(format!("sp-plactive-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("e.jsonl");
    {
        let log = EventLog::open(&path).unwrap();
        for i in 0..40 {
            log.append(
                "cell.create",
                vec![
                    ("cell".into(), format!("c{i}")),
                    ("pad".into(), "x".repeat(120)),
                ],
            )
            .unwrap();
        }
        log.flush().unwrap();
    }
    let mut bytes = fs::read(&path).unwrap();
    // zero a block-sized hole in the middle (later records survive)
    let mid = bytes.len() / 2;
    for b in &mut bytes[mid..mid + 1024] {
        *b = 0;
    }
    fs::write(&path, &bytes).unwrap();
    let log = EventLog::open(&path).expect("dropped block must power-loss-repair, not fail open");
    log.verify().expect("repaired log must verify");
    let recs = log.records().unwrap();
    assert!(
        !recs.is_empty() && recs.len() < 40,
        "prefix kept: {}",
        recs.len()
    );
    for (w, r) in recs.iter().enumerate() {
        assert_eq!(r.seq, (w + 1) as u64, "records contiguous from seq 1");
    }
    log.append("post.repair", vec![]).unwrap();
    log.flush().unwrap();
    log.verify().unwrap();
    drop(log);
    // garbage from byte 0 (the CI case): repairs to an empty log
    fs::write(
        &path,
        [vec![0u8; 4096], bytes[mid + 1024..].to_vec()].concat(),
    )
    .unwrap();
    let log = EventLog::open(&path).expect("zeroed head must repair");
    assert!(log.records().unwrap().is_empty());
    let _ = fs::remove_dir_all(&dir);
}

/// Simulated power loss: the last partially-written record of a sealed
/// segment was dropped mid-line. Same recovery contract as zeroing.
#[test]
fn power_loss_torn_sealed_tail_recovers_to_consistent_prefix() {
    let dir = std::env::temp_dir().join(format!("sp-pltorn-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("e.jsonl");
    let total_before;
    {
        let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
        for i in 0..80 {
            log.append(
                "cell.create",
                vec![
                    ("cell".into(), format!("c{i}")),
                    ("pad".into(), "x".repeat(120)),
                ],
            )
            .unwrap();
        }
        log.flush().unwrap();
        total_before = log.records().unwrap().len();
    }
    // cut a sealed segment mid-record (drop its last 64 bytes)
    let segs = discover_segments(&path);
    let (_, damaged) = &segs[segs.len() - 2];
    let mut bytes = fs::read(damaged).unwrap();
    let cut = bytes.len().saturating_sub(64);
    bytes.truncate(cut);
    fs::write(damaged, &bytes).unwrap();
    let log = EventLog::open_with_threshold(path.clone(), 2048)
        .expect("torn sealed tail must power-loss-repair, not fail open");
    log.verify().expect("repaired log must verify");
    let recs = log.records().unwrap();
    for (w, r) in recs.iter().enumerate() {
        assert_eq!(r.seq, (w + 1) as u64);
    }
    assert!(recs.len() < total_before);
}

/// Deliberate tampering (a complete, well-formed record with a wrong
/// hash) must remain FATAL: power-loss repair never papers over a
/// valid-looking record that fails verification.
#[test]
fn tampered_complete_record_in_sealed_segment_stays_fatal() {
    let dir = std::env::temp_dir().join(format!("sp-pltamper-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("e.jsonl");
    {
        let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
        for i in 0..80 {
            log.append(
                "cell.create",
                vec![
                    ("cell".into(), format!("c{i}")),
                    ("pad".into(), "x".repeat(120)),
                ],
            )
            .unwrap();
        }
        log.flush().unwrap();
    }
    let segs = discover_segments(&path);
    let (_, damaged) = &segs[segs.len() - 2];
    let mut bytes = fs::read(damaged).unwrap();
    // rewrite the head hex of the FIRST record's hash field: still
    // well-formed JSON, but the hash no longer matches
    // flip one bit of the FIRST record's stored hash: still a
    // well-formed record, but the hash no longer matches
    assert_eq!(bytes[0], BIN_MARK, "format-2 record");
    let len = u32::from_le_bytes(bytes[1..5].try_into().unwrap()) as usize;
    bytes[5 + len] ^= 1;
    fs::write(damaged, &bytes).unwrap();
    assert!(
        EventLog::open_with_threshold(path.clone(), 2048).is_err(),
        "hash-mismatched complete record must stay fatal"
    );
}

#[test]
fn compaction_unlinks_dir_fsynced_and_fresh_reopen_clean() {
    let dir = std::env::temp_dir().join(format!("sp-compdur-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("e.jsonl");
    let sealed_paths: Vec<PathBuf>;
    let kept: Vec<(u64, String)>;
    {
        let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
        for i in 0..40 {
            log.append(
                "cell.create",
                vec![
                    ("cell".into(), format!("c{i}")),
                    ("pad".into(), "x".repeat(120)),
                ],
            )
            .unwrap();
        }
        log.flush().unwrap();
        let total = log.len().unwrap();
        let segs = discover_segments(&path);
        assert!(segs.len() >= 3, "need multiple segments, got {segs:?}");
        let active_idx = segs.last().unwrap().0;
        sealed_paths = segs
            .into_iter()
            .filter(|(idx, _)| *idx != active_idx)
            .map(|(_, p)| p)
            .collect();
        assert!(!sealed_paths.is_empty(), "expected sealed segments");
        let before = dir_sync_count(&dir);
        // keep_from_seq = last seq: every sealed segment is entirely
        // before it and must be deleted.
        let deleted = log.compact(total).unwrap();
        assert_eq!(deleted as usize, sealed_paths.len());
        assert!(
            dir_sync_count(&dir) > before,
            "compaction must fsync the segment directory after unlinks"
        );
        for p in &sealed_paths {
            assert!(!p.exists(), "compacted segment {p:?} must be gone");
        }
        let recs = log.records().unwrap();
        assert!(!recs.is_empty());
        assert!(recs[0].seq > 1, "head anchored within retained tail");
        assert!(log.verify().is_ok());
        kept = recs.iter().map(|r| (r.seq, r.hash.clone())).collect();
    }
    // Fresh EventLog on the same path: verify passes and records()
    // returns exactly the kept records — no resurrected segments.
    let log = EventLog::open(&path).unwrap();
    assert!(log.verify().is_ok());
    let read_back: Vec<(u64, String)> = log
        .records()
        .unwrap()
        .iter()
        .map(|r| (r.seq, r.hash.clone()))
        .collect();
    assert_eq!(read_back, kept, "only the kept records must survive");
    for p in &sealed_paths {
        if *p == path {
            // Segment 0 is the base path, which doubles as the flock
            // file: `open` re-creates it as an EMPTY file when it was
            // compacted away. That carries no records and resurrects
            // nothing (replay anchors at the first retained record).
            let len = fs::metadata(p).map(|m| m.len()).unwrap_or(u64::MAX);
            assert_eq!(len, 0, "re-created base path must be empty");
        } else {
            assert!(!p.exists(), "compacted segment {p:?} must stay deleted");
        }
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn fsync_dir_helper_effect_and_counting() {
    let dir = std::env::temp_dir().join(format!("sp-dirsync-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let before = dir_sync_count(&dir);
    fsync_dir(&dir).unwrap();
    assert_eq!(dir_sync_count(&dir), before + 1);
    // Effect: a file created inside stays after the dir is synced and
    // the handle dropped.
    let file = dir.join("entry.jsonl");
    fs::write(&file, b"x").unwrap();
    fsync_dir(&dir).unwrap();
    assert_eq!(dir_sync_count(&dir), before + 2);
    assert!(file.exists());
    // Missing directory: error, not panic.
    assert!(fsync_dir(&dir.join("missing")).is_err());
    // create_dir_durable: fresh nested dirs are created and their
    // entries fsynced (one fsync of `dir` for entry "a", one of "a"
    // for entry "b"); an existing dir is a no-op.
    let nested = dir.join("a").join("b");
    create_dir_durable(&nested).unwrap();
    assert!(nested.is_dir());
    assert_eq!(dir_sync_count(&dir), before + 3);
    create_dir_durable(&nested).unwrap();
    assert_eq!(dir_sync_count(&dir), before + 3, "no-op must not dir-sync");
    let _ = fs::remove_dir_all(&dir);
}

// ---- read-only access + maintenance barrier ------------------------

#[test]
fn read_only_reader_works_while_a_host_holds_the_log_open() {
    let dir = std::env::temp_dir().join(format!("sp-ro-open-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("events.jsonl");
    let log = EventLog::open(&path).unwrap();
    for i in 0..5 {
        log.append("turn.ok", vec![("cell".into(), format!("c{i}"))])
            .unwrap();
    }
    log.flush().unwrap();
    // The live log still holds the flock; the read-only paths must not care.
    assert!(matches!(
        EventLog::open(&path),
        Err(StoreError::AlreadyOpen(_))
    ));
    let recs = EventLog::read_records(&path).unwrap();
    assert_eq!(recs.len(), 5);
    assert_eq!(EventLog::verify_path(&path).unwrap(), 5);
    assert_eq!(facts_from_records(&recs).len(), 5);
    // ...and the live log is undisturbed.
    log.append("turn.ok", vec![("cell".into(), "c5".into())])
        .unwrap();
    assert_eq!(log.len().unwrap(), 6);
    drop(log);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn read_only_reader_never_repairs_a_torn_tail() {
    let dir = std::env::temp_dir().join(format!("sp-ro-torn-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("events.jsonl");
    {
        let log = EventLog::open(&path).unwrap();
        log.append("cell.create", vec![("cell".into(), "a".into())])
            .unwrap();
        log.flush().unwrap();
    }
    let before = fs::read(&path).unwrap();
    let mut torn = before.clone();
    torn.extend_from_slice(b"{\"seq\":2,\"ts_ms\":0,\"kind\":\"tu"); // no newline
    fs::write(&path, &torn).unwrap();
    assert_eq!(EventLog::verify_path(&path).unwrap(), 1);
    assert_eq!(
        fs::read(&path).unwrap(),
        torn,
        "read-only verification must not truncate or rewrite the log"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn read_only_verify_detects_tampering() {
    let dir = std::env::temp_dir().join(format!("sp-ro-tamper-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("events.jsonl");
    {
        let log = EventLog::open(&path).unwrap();
        log.append("cell.create", vec![("cell".into(), "honest".into())])
            .unwrap();
        log.append("turn.ok", vec![("cell".into(), "honest".into())])
            .unwrap();
        log.flush().unwrap();
    }
    let data = replace_bytes(fs::read(&path).unwrap(), b"honest", b"forged");
    fs::write(&path, data).unwrap();
    assert!(EventLog::verify_path(&path).is_err());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn lock_exclusive_excludes_hosts_and_other_maintenance() {
    let dir = std::env::temp_dir().join(format!("sp-lockx-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("events.jsonl");

    // No log yet: nothing can hold it, the guard is empty and creates nothing.
    fs::create_dir_all(&dir).unwrap();
    let g = EventLog::lock_exclusive(&path).unwrap();
    assert!(!path.exists());
    drop(g);

    // A running host (open log) blocks maintenance.
    let log = EventLog::open(&path).unwrap();
    assert!(matches!(
        EventLog::lock_exclusive(&path),
        Err(StoreError::AlreadyOpen(_))
    ));
    drop(log);

    // With the host gone, maintenance gets the barrier, and while it
    // holds it no host can start and no second maintenance tool can run.
    let g = EventLog::lock_exclusive(&path).unwrap();
    assert!(matches!(
        EventLog::open(&path),
        Err(StoreError::AlreadyOpen(_))
    ));
    assert!(matches!(
        EventLog::lock_exclusive(&path),
        Err(StoreError::AlreadyOpen(_))
    ));
    drop(g);
    assert!(EventLog::open(&path).is_ok());
    let _ = fs::remove_dir_all(&dir);
}

// ---- single-pass builder == historical format ----------------------

/// The pre-optimization record construction (serde of the whole
/// record, hash over the record with `hash: ""`), kept verbatim as the
/// reference the single-pass builder must match byte for byte.
fn legacy_line(
    seq: u64,
    ts_ms: u128,
    kind: &str,
    attrs: Vec<(String, String)>,
    prev: &str,
) -> (String, String) {
    let mut rec = EventRecord {
        seq,
        ts_ms,
        kind: kind.to_string(),
        attrs,
        prev: prev.to_string(),
        hash: String::new(),
    };
    rec.hash = rec.compute_hash();
    (serde_json::to_string(&rec).unwrap() + "\n", rec.hash)
}

/// Replace every occurrence of `from` by the same-length `to`.
fn replace_bytes(mut b: Vec<u8>, from: &[u8], to: &[u8]) -> Vec<u8> {
    assert_eq!(from.len(), to.len());
    let mut i = 0;
    let mut n = 0;
    while i + from.len() <= b.len() {
        if &b[i..i + from.len()] == from {
            b[i..i + from.len()].copy_from_slice(to);
            i += from.len();
            n += 1;
        } else {
            i += 1;
        }
    }
    assert!(n > 0, "pattern not found");
    b
}

#[test]
fn binary_record_roundtrips_and_is_pinned() {
    let cases: Vec<(&str, Vec<(String, String)>)> = vec![
        ("cell.create", vec![("cell".into(), "counter".into())]),
        ("turn.ok", vec![]),
        (
            "we\"ird\\kind\n",
            vec![
                ("ünï\u{1F600}".into(), "tab\tquote\"nl\nctl\u{1}".into()),
                ("".into(), "".into()),
            ],
        ),
    ];
    let mut prev = GENESIS_RAW;
    for (i, (kind, attrs)) in cases.into_iter().enumerate() {
        let seq = i as u64 + 1;
        let ts = 1_700_000_000_000u128 + i as u128;
        let frag = record_fragment(kind, &attrs);
        let mut got = Vec::new();
        let hash = build_record(seq, ts, &frag, &prev, &mut got);
        assert_eq!(record_len(frag.len()), got.len() as u64);
        let (fr, next) = next_frame(&got, 0).unwrap().unwrap();
        assert_eq!(next, got.len());
        let p = parse_frame(&fr).unwrap();
        assert!(p.hash_ok);
        assert_eq!(p.hash, hash);
        assert_eq!(p.prev, prev);
        assert_eq!(
            (p.rec.seq, p.rec.ts_ms, p.rec.kind.as_str(), &p.rec.attrs),
            (seq, ts, kind, &attrs)
        );
        assert!(record_hash_ok(&p.rec));
        let mut tampered = p.rec.clone();
        tampered.attrs.push(("x".into(), "y".into()));
        assert!(!record_hash_ok(&tampered));
        prev = hash;
    }
    // Golden hash pins the on-disk format against accidental change.
    let mut out = Vec::new();
    let h = build_record(
        1,
        1_700_000_000_000,
        &record_fragment(
            "cell.create",
            &[("cell".to_string(), "counter".to_string())],
        ),
        &GENESIS_RAW,
        &mut out,
    );
    assert_eq!(hex::encode(h), GOLDEN_HASH);
}

const GOLDEN_HASH: &str = "8f5f50e7561f6e0afb75f2904d718f9c42009051344c10d0345484542c2fb9a1";

/// A log written by the OLD code path (legacy whole-record serde) opens,
/// verifies, and accepts new single-pass appends that chain onto it.
#[test]
fn legacy_written_log_verifies_and_extends() {
    let dir = std::env::temp_dir().join(format!("sp-legacy-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("e.jsonl");
    let mut prev = GENESIS.to_string();
    let mut data = String::new();
    for i in 1..=50u64 {
        let (line, h) = legacy_line(
            i,
            1_600_000_000_000 + i as u128,
            "turn.ok",
            vec![
                ("cell".into(), format!("c{i}")),
                ("note".into(), "é\"\\".into()),
            ],
            &prev,
        );
        data.push_str(&line);
        prev = h;
    }
    fs::write(&path, &data).unwrap();
    assert_eq!(EventLog::verify_path(&path).unwrap(), 50);
    let log = EventLog::open(&path).unwrap();
    assert_eq!(log.len().unwrap(), 50);
    for i in 0..10 {
        log.append("cell.wake", vec![("cell".into(), format!("n{i}"))])
            .unwrap();
    }
    log.verify().unwrap();
    let recs = log.records().unwrap();
    assert_eq!(recs.len(), 60);
    assert_eq!(recs[50].prev, prev, "new record chains onto legacy head");
    drop(log);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn concurrent_senders_full_queue_no_loss() {
    let dir = std::env::temp_dir().join(format!("sp-conc-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let log =
        std::sync::Arc::new(EventLog::open_with_threshold(dir.join("e.jsonl"), 64 * 1024).unwrap());
    let mut hs = Vec::new();
    for t in 0..4 {
        let log = log.clone();
        hs.push(std::thread::spawn(move || {
            for i in 0..5000 {
                log.append(
                    "x",
                    vec![("t".into(), t.to_string()), ("i".into(), i.to_string())],
                )
                .unwrap();
            }
        }));
    }
    for h in hs {
        h.join().unwrap();
    }
    log.verify().unwrap();
    let recs = log.records().unwrap();
    assert_eq!(recs.iter().filter(|r| r.kind == "x").count(), 20_000);
    for (w, r) in recs.iter().enumerate() {
        assert_eq!(r.seq, w as u64 + 1);
    }
    let _ = fs::remove_dir_all(&dir);
}

// -----------------------------------------------------------------
// Sharding

fn tdir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("sp-shard-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    d
}

#[test]
fn vat_shards_have_own_chains_and_merge_by_seq() {
    let dir = tdir("chains");
    let path = dir.join("events.jsonl");
    {
        let log = EventLog::open(&path).unwrap();
        let a = log.for_shard("va").unwrap();
        let b = log.for_shard("vb").unwrap();
        for i in 0..30 {
            log.append("host.tick", vec![("i".into(), i.to_string())])
                .unwrap();
            a.append("turn.ok", vec![("i".into(), i.to_string())])
                .unwrap();
            b.append("turn.ok", vec![("i".into(), i.to_string())])
                .unwrap();
        }
        a.flush().unwrap();
        log.verify().unwrap();
        assert_eq!(log.len().unwrap(), 90);
    }
    // each shard is its own file with its own chain from GENESIS
    let a_file = shard_base(&path, "va");
    let a_recs = read_one_shard(&a_file).unwrap();
    assert_eq!(a_recs.len(), 30);
    assert_eq!(a_recs[0].prev, GENESIS);
    assert_eq!(read_one_shard(&path).unwrap().len(), 30);
    // merged view: unique seqs 1..=90, in the order they were appended
    let all = EventLog::read_records(&path).unwrap();
    let seqs: Vec<u64> = all.iter().map(|r| r.seq).collect();
    assert_eq!(seqs, (1..=90).collect::<Vec<_>>());
    for (k, r) in all.iter().enumerate() {
        let want = ["host.tick", "turn.ok", "turn.ok"][k % 3];
        assert_eq!(r.kind, want, "causal (append) order preserved at {k}");
    }
    assert_eq!(EventLog::verify_path(&path).unwrap(), 90);
    assert_eq!(
        EventLog::shard_counts(&path).unwrap(),
        vec![("_host".into(), 30), ("va".into(), 30), ("vb".into(), 30)]
    );
    // restart: every shard replays, seq continues host-wide
    {
        let log = EventLog::open(&path).unwrap();
        let b = log.for_shard("vb").unwrap();
        b.append("turn.ok", vec![("i".into(), "after".into())])
            .unwrap();
        b.flush().unwrap();
        let recs = log.records().unwrap();
        assert_eq!(recs.len(), 91);
        assert_eq!(recs.last().unwrap().seq, 91);
        log.verify().unwrap();
    }
    // tamper with a vat shard: detected by both verify paths
    let raw = fs::read(&a_file).unwrap();
    let attr = |v: &[u8]| [&[1u8, 0, 0, 0, b'i', 1, 0, 0, 0][..], v].concat();
    fs::write(&a_file, replace_bytes(raw, &attr(b"7"), &attr(b"8"))).unwrap();
    assert!(matches!(
        EventLog::verify_path(&path),
        Err(StoreError::Corrupt { .. })
    ));
    assert!(
        EventLog::open(&path).is_err(),
        "tampered shard is fatal on open"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn invalid_shard_names_are_refused() {
    let dir = tdir("names");
    let log = EventLog::open(dir.join("events.jsonl")).unwrap();
    for bad in ["", "_host", "..", ".x", "a/b", "a b"] {
        assert!(log.for_shard(bad).is_err(), "{bad:?}");
    }
    assert_eq!(log.for_shard("v-0_1.x").unwrap().shard_name(), "v-0_1.x");
    drop(log);
    let _ = fs::remove_dir_all(&dir);
}

/// A log written by main 3d49057 (single file, no shards) opens
/// unchanged as the `_host` shard; new vat appends go to shards and the
/// legacy bytes are never rewritten.
#[test]
fn legacy_single_file_log_migrates_in_place() {
    let dir = tdir("legacy");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("events.jsonl");
    let legacy = include_bytes!("../../tests/fixtures/main-3d49057-events.jsonl");
    fs::write(&path, legacy).unwrap();
    assert_eq!(EventLog::verify_path(&path).unwrap(), 22);
    {
        let log = EventLog::open(&path).unwrap();
        assert_eq!(log.len().unwrap(), 22);
        let v = log.for_shard("v0").unwrap();
        v.append("turn.ok", vec![("cell".into(), "c9".into())])
            .unwrap();
        log.append("host.start", vec![]).unwrap();
        log.flush().unwrap();
        let recs = log.records().unwrap();
        assert_eq!(recs.len(), 24);
        assert_eq!(
            &recs[..22].iter().map(|r| r.seq).collect::<Vec<_>>()[..],
            &(1..=22).collect::<Vec<_>>()[..]
        );
        assert_eq!(recs[22].kind, "turn.ok");
        assert_eq!(recs[23].kind, "host.start");
        log.verify().unwrap();
    }
    let now = fs::read(&path).unwrap();
    assert_eq!(&now[..legacy.len()], &legacy[..], "legacy bytes untouched");
    assert_eq!(read_one_shard(&shard_base(&path, "v0")).unwrap().len(), 1);
    let _ = fs::remove_dir_all(&dir);
}

/// Cross-vat group commit: flushes from many vat shards that arrive while
/// a round runs are answered by shared coordinator rounds, not one fsync
/// round each. (The test holds the round itself: left alone, a thread that
/// finds no round running syncs on its own, and how often that happens
/// depends on the machine.)
#[test]
fn concurrent_vat_flushes_share_fsync_rounds() {
    let dir = tdir("group");
    let log = EventLog::open(dir.join("events.jsonl")).unwrap();
    // each coordinator round waits 30 ms before draining its requests
    log.set_fsync_round_delay(std::time::Duration::from_millis(30));
    const VATS: usize = 8;
    const TURNS: usize = 25;
    let handles: Vec<EventLog> = (0..VATS)
        .map(|v| log.for_shard(&format!("v{v}")).unwrap())
        .collect();
    let ready = std::sync::Barrier::new(VATS + 1);
    std::thread::scope(|sc| {
        for h in &handles {
            let ready = &ready;
            sc.spawn(move || {
                for t in 0..TURNS {
                    h.append("turn.ok", vec![("t".into(), t.to_string())])
                        .unwrap();
                    ready.wait(); // everyone is back from the last turn
                    ready.wait(); // the round is taken
                    h.flush().unwrap();
                }
            });
        }
        for _ in 0..TURNS {
            ready.wait();
            let round = log.inner.stats.round.lock();
            ready.wait();
            std::thread::sleep(std::time::Duration::from_millis(5));
            drop(round);
        }
    });
    let st = log.fsync_stats();
    assert_eq!(st.requests, (VATS * TURNS) as u64);
    assert!(
        st.rounds * 2 <= st.requests,
        "rounds must be shared across vats: {st:?}"
    );
    assert!(st.files_synced >= st.rounds, "{st:?}");
    log.verify().unwrap();
    assert_eq!(log.records().unwrap().len(), VATS * TURNS);
    drop(handles);
    drop(log);
    let _ = fs::remove_dir_all(&dir);
}

/// A vat flush makes that vat's shard durable without syncing other
/// vats' shards, and skips clean shards entirely.
#[test]
fn vat_flush_syncs_only_dirty_own_and_host_shards() {
    let dir = tdir("dirty");
    let log = EventLog::open(dir.join("events.jsonl")).unwrap();
    let a = log.for_shard("va").unwrap();
    let b = log.for_shard("vb").unwrap();
    b.append("x", vec![]).unwrap();
    b.flush().unwrap(); // syncs vb (host clean)
    let s0 = log.fsync_stats();
    a.append("x", vec![]).unwrap();
    b.append("y", vec![]).unwrap(); // dirties vb, not flushed by `a`
    a.flush().unwrap();
    let s1 = log.fsync_stats();
    assert_eq!(s1.files_synced - s0.files_synced, 1, "only va synced");
    a.flush().unwrap();
    assert_eq!(
        log.fsync_stats().files_synced,
        s1.files_synced,
        "clean: no fsync"
    );
    log.flush().unwrap(); // host handle: every dirty shard (vb)
    assert_eq!(log.fsync_stats().files_synced, s1.files_synced + 1);
    drop((a, b, log));
    let _ = fs::remove_dir_all(&dir);
}

/// A round is syncing the `_host` shard (its dirty flag is cleared) when a
/// vat flushes, and that sync fails: the vat's flush fails too.
#[test]
fn vat_flush_reports_a_host_sync_that_fails_meanwhile() {
    let dir = tdir("host-fails");
    let log = EventLog::open(dir.join("events.jsonl")).unwrap();
    let a = log.for_shard("va").unwrap();
    log.append("host.rec", vec![]).unwrap();
    a.append("x", vec![]).unwrap();
    let host = Arc::clone(&log.shard.sync);
    let round = log.inner.stats.round.lock();
    log.shard.barrier().unwrap();
    assert!(host.dirty.swap(false, Ordering::AcqRel));
    let flush = std::thread::spawn(move || a.flush().is_err());
    std::thread::sleep(std::time::Duration::from_millis(100));
    host.poison(ErrorKind::Other, "fdatasync failed".into());
    drop(round);
    assert!(
        flush.join().unwrap(),
        "reported durable over a failed host shard"
    );
    drop(log);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn compaction_spans_shards() {
    let dir = tdir("compact");
    let path = dir.join("events.jsonl");
    let log = EventLog::open_with_threshold(path.clone(), 2048).unwrap();
    let v = log.for_shard("v0").unwrap();
    for i in 0..60 {
        v.append(
            "turn.ok",
            vec![("pad".into(), format!("{i}{}", "x".repeat(100)))],
        )
        .unwrap();
    }
    v.flush().unwrap();
    let before = discover_segments(&shard_base(&path, "v0")).len();
    assert!(before > 2);
    let deleted = log.compact(40).unwrap();
    assert!(deleted >= 1);
    assert!(discover_segments(&shard_base(&path, "v0")).len() < before);
    log.verify().unwrap();
    assert!(log.records().unwrap().iter().all(|r| r.seq >= 20));
    drop((v, log));
    let _ = fs::remove_dir_all(&dir);
}

// -----------------------------------------------------------------
// Write/fsync failures (review C1, I1, I3)

fn kinds(path: &Path) -> Vec<String> {
    read_all_records(path)
        .unwrap()
        .into_iter()
        .map(|r| r.kind)
        .collect()
}

/// C1 regression: the original bug let every flush after a failed
/// write return Ok (25 of 25 here) while reopen kept only the records
/// before the failure. Now the first flush after the failure errors,
/// every later append/flush errors too, and every record whose flush
/// returned Ok survives a reopen with an intact chain.
#[test]
fn write_failure_fails_flush_and_never_loses_acked_records() {
    let dir = tdir("c1-write");
    let path = dir.join("events.jsonl");
    let mut acked: Vec<String> = Vec::new();
    let mut first_err: Option<usize> = None;
    {
        let log = EventLog::open(&path).unwrap();
        for i in 0..25usize {
            if i == 3 {
                // the disk fills up half-way through the next write
                log.inject_write_faults(1);
            }
            let kind = format!("rec.{i}");
            let ok = log.append(&kind, vec![]).is_ok() && log.flush().is_ok();
            if ok {
                acked.push(kind);
            } else if first_err.is_none() {
                first_err = Some(i);
            }
        }
        assert_eq!(first_err, Some(3), "the failed write must fail its flush");
        assert_eq!(acked.len(), 3, "nothing is acknowledged after the failure");
        assert!(log.failure().is_some());
        assert!(log.flush_async().is_err());
    }
    // Reopen: the torn tail is gone, every acked record is there and
    // the chain verifies.
    let log = EventLog::open(&path).unwrap();
    assert_eq!(kinds(&path), acked);
    log.verify().unwrap();
    // The reopened log is healthy and appendable again.
    log.append("after.reopen", vec![]).unwrap();
    log.flush().unwrap();
    drop(log);
    let mut want = acked.clone();
    want.push("after.reopen".into());
    assert_eq!(kinds(&path), want);
    let _ = fs::remove_dir_all(&dir);
}

/// I1 + I3 regression: a failed fdatasync is never retried. The old
/// code kept the shard dirty and a second flush returned Ok over
/// pages the kernel may have dropped. Now the failure sticks, and the
/// records the failed flush covered (e.g. a `turn.ok` whose turn was
/// reported failed) are cut, so they cannot come back on reopen.
#[test]
fn failed_fsync_is_sticky_and_its_records_do_not_come_back() {
    let dir = tdir("i1-fsync");
    let path = dir.join("events.jsonl");
    {
        let log = EventLog::open(&path).unwrap();
        let vat = log.for_shard("v1").unwrap();
        vat.append("turn.ok", vec![("n".into(), "1".into())])
            .unwrap();
        vat.flush().unwrap();
        vat.append("turn.ok", vec![("n".into(), "2".into())])
            .unwrap();
        vat.inject_sync_faults(1);
        assert!(vat.flush().is_err(), "the failed fsync fails its flush");
        // the retry that used to report success
        assert!(
            vat.flush().is_err(),
            "a failed fsync must never be retried into Ok"
        );
        assert!(vat.append("turn.ok", vec![]).is_err());
        // other shards keep working (the host shard did not fail)
        log.append("host.tick", vec![]).unwrap();
    }
    let log = EventLog::open(&path).unwrap();
    let turns: Vec<String> = log
        .records()
        .unwrap()
        .into_iter()
        .filter(|r| r.kind == "turn.ok")
        .map(|r| r.attrs[0].1.clone())
        .collect();
    assert_eq!(turns, vec!["1".to_string()], "the failed turn came back");
    log.verify().unwrap();
    drop(log);
    let _ = fs::remove_dir_all(&dir);
}

/// A failed `_host` shard fails every vat flush too: a vat flush
/// promises the host records that may be causally before its own.
#[test]
fn host_shard_failure_fails_vat_flushes() {
    let dir = tdir("c1-host");
    let path = dir.join("events.jsonl");
    let log = EventLog::open(&path).unwrap();
    let vat = log.for_shard("v1").unwrap();
    log.inject_write_faults(1);
    log.append("host.event", vec![]).unwrap();
    vat.append("turn.ok", vec![]).unwrap();
    assert!(vat.flush().is_err());
    assert!(log.flush().is_err());
    drop((vat, log));
    let log = EventLog::open(&path).unwrap();
    log.verify().unwrap();
    drop(log);
    let _ = fs::remove_dir_all(&dir);
}

/// A write failure during segment rotation (the sealed segment's last
/// write) fails the shard the same way, and reopen keeps every
/// acknowledged record across the segment boundary.
#[test]
fn write_failure_during_rotation_keeps_acked_records() {
    let dir = tdir("c1-rotate");
    let path = dir.join("events.jsonl");
    let mut acked = Vec::new();
    {
        let log = EventLog::open_with_threshold(path.clone(), 600).unwrap();
        for i in 0..12usize {
            let kind = format!("rec.{i}");
            log.append(&kind, vec![("pad".into(), "x".repeat(60))])
                .unwrap();
            log.flush().unwrap();
            acked.push(kind);
        }
        // queue several records so the next batch rotates, then fail it
        log.inject_write_faults(1);
        for i in 12..20usize {
            let _ = log.append(&format!("rec.{i}"), vec![("pad".into(), "x".repeat(60))]);
        }
        assert!(log.flush().is_err());
    }
    let log = EventLog::open_with_threshold(path.clone(), 600).unwrap();
    let got = kinds(&path);
    for k in &acked {
        assert!(got.contains(k), "acked record {k} lost");
    }
    log.verify().unwrap();
    drop(log);
    let _ = fs::remove_dir_all(&dir);
}

/// Review I6: a segment in the removed compressed format is refused on
/// open (never parsed as damage and truncated away).
#[test]
fn compressed_segment_is_refused_not_repaired() {
    let dir = tdir("i6-compressed");
    let path = dir.join("events.jsonl");
    {
        let log = EventLog::open_with_threshold(path.clone(), 300).unwrap();
        for i in 0..20 {
            log.append("x", vec![("i".into(), i.to_string())]).unwrap();
        }
        log.flush().unwrap();
    }
    let seg1 = segment_path(&path, 1);
    assert!(seg1.exists());
    let mut fake = crate::compress::SEGMENT_MAGIC.to_vec();
    fake.extend_from_slice(b"whatever");
    let before = fs::read(&seg1).unwrap();
    fs::write(&seg1, &fake).unwrap();
    let err = EventLog::open(&path).err().expect("must refuse");
    assert!(err.to_string().contains("compressed"), "{err}");
    // nothing was truncated or deleted
    assert_eq!(fs::read(&seg1).unwrap(), fake);
    fs::write(&seg1, &before).unwrap();
    EventLog::open(&path).unwrap().verify().unwrap();
    let _ = fs::remove_dir_all(&dir);
}

/// Review N2: records the format cannot hold whole are rejected by
/// `append` (the log stays healthy), instead of being cut at a byte
/// boundary and then lost, with everything after them, on reopen.
#[test]
fn oversized_records_are_rejected_not_truncated() {
    let dir = tdir("n2-oversized");
    let path = dir.join("events.jsonl");
    {
        let log = EventLog::open(&path).unwrap();
        log.append("before", vec![]).unwrap();
        // 3-byte characters: a byte cut at 65,535 would land mid-char
        let huge_kind = "\u{20AC}".repeat(30_000);
        assert!(log.append(&huge_kind, vec![]).is_err());
        let many: Vec<(String, String)> = (0..70_000)
            .map(|i| (i.to_string(), String::new()))
            .collect();
        assert!(log.append("many", many).is_err());
        let big = vec![("v".to_string(), "x".repeat(MAX_RECORD_BYTES))];
        assert!(log.append("big", big).is_err());
        log.append("after", vec![]).unwrap();
        log.flush().unwrap();
        assert!(log.failure().is_none());
    }
    let log = EventLog::open(&path).unwrap();
    assert_eq!(
        kinds(&path),
        vec!["before".to_string(), "after".to_string()]
    );
    log.verify().unwrap();
    drop(log);
    let _ = fs::remove_dir_all(&dir);
}

/// Review N3: the streaming readers agree with `records()`.
#[test]
fn streaming_readers_match_records() {
    let dir = tdir("n3-stream");
    let path = dir.join("events.jsonl");
    let log = EventLog::open_with_threshold(path.clone(), 400).unwrap();
    let v = log.for_shard("v1").unwrap();
    for i in 0..40 {
        log.append("host", vec![("i".into(), i.to_string())])
            .unwrap();
        v.append("vat", vec![("i".into(), i.to_string())]).unwrap();
        if i % 10 == 0 {
            log.append("ckpt", vec![("i".into(), i.to_string())])
                .unwrap();
        }
    }
    let all = log.records().unwrap();
    let mut seen = Vec::new();
    log.for_each_record_unordered(|r| seen.push(r.seq)).unwrap();
    seen.sort();
    assert_eq!(seen, all.iter().map(|r| r.seq).collect::<Vec<_>>());
    let ck = log.latest_in_shard("ckpt").unwrap().unwrap();
    assert_eq!(ck.attrs[0].1, "30");
    let tail = log.records_since(ck.seq).unwrap();
    let want: Vec<u64> = all.iter().map(|r| r.seq).filter(|s| *s >= ck.seq).collect();
    assert_eq!(tail.iter().map(|r| r.seq).collect::<Vec<_>>(), want);
    assert!(log.latest_in_shard("nope").unwrap().is_none());
    drop((v, log));
    let _ = fs::remove_dir_all(&dir);
}

/// The in-place packer writes exactly the bytes of the old
/// format-and-join packing (entries `;`, fields `,`, `key=value`, values
/// percent-escaped), so packed records stay readable by every reader.
#[test]
fn push_turn_batch_entry_matches_packed_format() {
    let entries: Vec<Vec<(String, String)>> = vec![
        vec![
            ("cell".into(), "ring-0".into()),
            ("msg".into(), "tok".into()),
            ("us".into(), "12".into()),
        ],
        vec![
            ("cell".into(), "a,b;c=d%e".into()),
            ("msg".into(), "x".into()),
        ],
    ];
    let expected = "cell=ring-0,msg=tok,us=12;cell=a%2Cb%3Bc%3Dd%25e,msg=x";
    assert_eq!(super::pack_turn_batch_entries(&entries), expected);
    let mut out = String::new();
    for (i, e) in entries.iter().enumerate() {
        super::push_turn_batch_entry(
            &mut out,
            i == 0,
            e.iter().map(|(k, v)| (k.as_str(), v.as_str())),
        );
    }
    assert_eq!(out, expected);
    assert_eq!(
        super::escape_turn_batch_value("a,b;c=d%e"),
        "a%2Cb%3Bc%3Dd%25e"
    );
}

/// The append coalescing window never delays a barrier (the step every
/// flush and sync waits on): the barrier unparks the writer. The window is
/// stretched from 200 us to a minute here, so a barrier that waited it out
/// cannot be mistaken for a slow machine: comparing against the real window
/// failed at random on GitHub's Intel macOS runner, where one write takes
/// about as long as the window.
#[test]
fn barrier_is_not_delayed_by_append_coalescing() {
    let window = std::time::Duration::from_secs(60);
    let dir = std::env::temp_dir().join(format!("sp-coalesce-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let log = EventLog::open_with(dir.join("events.jsonl"), SEGMENT_ROTATE_BYTES, window).unwrap();
    let rounds = 20u32;
    for i in 0..rounds {
        log.append("x", vec![("i".into(), i.to_string())]).unwrap();
        // Every other round, let the writer wake up for the append and
        // start its wait first; in the rest the barrier races it.
        if i % 2 == 0 {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let t = std::time::Instant::now();
        log.shard.barrier().unwrap();
        let took = t.elapsed();
        assert!(
            took < window / 2,
            "round {i}: the barrier took {took:?}, so it waited for the window"
        );
    }
    // and every append is written by then
    assert_eq!(log.records().unwrap().len(), rounds as usize);
    drop(log);
    let _ = fs::remove_dir_all(&dir);
}

/// Appends with no flush still reach the file within the window (they are
/// fire-and-forget, but not held indefinitely).
#[test]
fn unflushed_appends_are_written_after_the_window() {
    let dir = std::env::temp_dir().join(format!("sp-coalesce2-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let path = dir.join("events.jsonl");
    let log = EventLog::open(&path).unwrap();
    let count = || {
        fs::read(&path)
            .map(|b| b.iter().filter(|c| **c == b'\n').count())
            .unwrap_or(0)
    };
    log.shard.barrier().unwrap();
    let base = count();
    for i in 0..50 {
        log.append("y", vec![("i".into(), i.to_string())]).unwrap();
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let lines = count() - base;
        if lines >= 50 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "only {lines} of 50 written"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    drop(log);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn turn_batch_full_entry_matches_generic_entry() {
    for (first, cell, msg, us) in [
        (true, "r1", "tok", "12"),
        (false, "a,b", "k=v;x", "0"),
        (false, "50%", "", "18446744073709551615"),
    ] {
        let mut a = String::from("x");
        let mut b = String::from("x");
        crate::eventlog::push_turn_batch_entry(
            &mut a,
            first,
            [("cell", cell), ("msg", msg), ("us", us)],
        );
        crate::eventlog::push_turn_batch_full(&mut b, first, cell, msg, us);
        assert_eq!(a, b);
    }
}
