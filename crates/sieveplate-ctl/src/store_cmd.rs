//! `sieve store` — direct operations on the L3 content store.

use anyhow::{anyhow, Result};

use sieveplate_store::{
    backup as store_backup, datalog_query, facts_from_records, parse_program, ContentStore,
    EventLog,
};

use std::path::Path;

fn store(root: &str) -> Result<ContentStore> {
    Ok(ContentStore::open(format!("{root}/objects"))?)
}

pub fn put(text: &str, root: &str) -> Result<()> {
    let s = store(root)?;
    let h = s.put(text.as_bytes())?;
    println!("{h}");
    Ok(())
}

pub fn get(hash: &str, root: &str) -> Result<()> {
    let s = store(root)?;
    match s.get(hash)? {
        Some(bytes) => {
            println!("{}", String::from_utf8_lossy(&bytes));
            Ok(())
        }
        None => Err(anyhow!("object {hash} not found")),
    }
}

pub fn stats(root: &str) -> Result<()> {
    let s = store(root)?;
    let st = s.stats()?;
    println!("objects: {}", st.objects);
    println!("bytes:   {}", st.bytes);
    Ok(())
}

pub fn gc(root: &str, dry_run: bool, keep_snapshots: Option<usize>, force: bool) -> Result<()> {
    // Maintenance barrier (see backup): holding the event-log flock makes
    // "no host is running" a checked fact. The log is what makes the
    // reachability set trustworthy, so it is verified before use.
    let log_path = format!("{root}/events.jsonl");
    let _barrier = EventLog::lock_exclusive(&log_path).map_err(|e| {
        anyhow!("refusing to run gc: {e} (a host has this root open; stop it first)")
    })?;
    let s = store(root)?;
    let have_log = Path::new(&log_path).exists();
    if have_log {
        EventLog::verify_path(&log_path)
            .map_err(|e| anyhow!("refusing to gc: event log does not verify: {e}"))?;
    } else if !force {
        return Err(anyhow!(
            "refusing to gc: no event log at {log_path}, so nothing says which objects are live (use --force to delete everything not named by sidecar files)"
        ));
    }
    let records = sieveplate_store::gcroots::read_log(Path::new(root))?;
    let table = sieveplate_engine::recovery::table_from_records(&records, &s)
        .map_err(|e| anyhow!("cannot replay cell table: {e}"))?;
    let mut current: Vec<String> = table
        .cells
        .values()
        .filter_map(|e| e.snap.clone())
        .collect();
    current.extend(table.prepared.values().cloned());
    let rs = sieveplate_store::gcroots::compute_roots(
        Path::new(root),
        &s,
        &records,
        keep_snapshots,
        &current,
    )?;
    if !rs.unreadable_roots.is_empty() {
        return Err(anyhow!(
            "refusing to gc: {} root object(s) unreadable/corrupt (first: {}); run `sieve store verify` / restore from backup",
            rs.unreadable_roots.len(),
            rs.unreadable_roots[0]
        ));
    }
    let all = s.list()?;
    let doomed: Vec<&String> = all.iter().filter(|h| !rs.reachable.contains(*h)).collect();
    let mut doomed_bytes = 0u64;
    for h in &doomed {
        if let Ok(Some(b)) = s.get(h) {
            doomed_bytes += b.len() as u64;
        }
    }
    println!(
        "gc plan: {} objects on disk, {} reachable (log {}, sidecars {}, closure {}), {} snapshot revision(s) released by --keep-snapshots; {} collectable ({} bytes)",
        all.len(),
        all.len() - doomed.len(),
        rs.from_log,
        rs.from_sidecars,
        rs.from_closure,
        rs.snapshots_released,
        doomed.len(),
        doomed_bytes
    );
    if dry_run {
        println!("dry run: nothing deleted");
        return Ok(());
    }
    let (removed, freed) = s.gc(&rs.reachable)?;
    println!("gc: {removed} objects removed, {freed} bytes freed (incl. stale temp files)");
    Ok(())
}

pub fn compact(root: &str, keep_from: Option<u64>) -> Result<()> {
    let log_path = format!("{root}/events.jsonl");
    if !Path::new(&log_path).exists() {
        return Err(anyhow!("no event log at {log_path}"));
    }
    // Opening the log takes its exclusive flock: refused while a host runs
    // (a live host compacts through Host::compact_log instead).
    let log = EventLog::open(&log_path).map_err(|e| {
        anyhow!("refusing to compact: {e} (a host has this root open; stop it first)")
    })?;
    let s = store(root)?;
    let r =
        sieveplate_engine::compaction::compact_safely(&log, &s, keep_from.unwrap_or(u64::MAX), &[])
            .map_err(|e| anyhow!("compaction failed: {e}"))?;
    println!(
        "compact: requested {}, keep_from_seq {} ({}); checkpoint seq {:?}; {} segment(s) deleted; records {} -> {}",
        keep_from.map_or("max".to_string(), |k| k.to_string()),
        r.plan.keep_from_seq,
        r.plan.reason(),
        r.plan.checkpoint_seq,
        r.segments_deleted,
        r.records_before,
        r.records_after
    );
    for (seq, why) in &r.plan.clamps {
        println!("  limit {seq}: {why}");
    }
    Ok(())
}

pub fn scrub(root: &str, quarantine: bool, all: bool, rate: u64) -> Result<()> {
    // Read-only unless quarantining: moving objects needs the host stopped.
    let log_path = format!("{root}/events.jsonl");
    let _barrier = if quarantine {
        Some(EventLog::lock_exclusive(&log_path).map_err(|e| {
            anyhow!("refusing to quarantine: {e} (a host has this root open; stop it first)")
        })?)
    } else {
        None
    };
    if !Path::new(root).is_dir() {
        return Err(anyhow!("root {root} does not exist"));
    }
    let s = store(root)?;
    let records = sieveplate_store::gcroots::read_log(Path::new(root))?;
    let mut extra: Vec<String> = Vec::new();
    if let Ok(t) = sieveplate_engine::recovery::table_from_records(&records, &s) {
        extra.extend(t.cells.values().filter_map(|e| e.snap.clone()));
        extra.extend(t.prepared.values().cloned());
    }
    let opts = sieveplate_store::scrub::ScrubOptions {
        quarantine,
        bytes_per_sec: (rate > 0).then_some(rate),
    };
    let r = sieveplate_store::scrub::scrub_root(Path::new(root), &s, &extra, all, &opts, None)?;
    println!(
        "scrub: {} objects re-hashed ({} bytes); {} corrupt, {} unreadable, {} referenced-but-missing, {} quarantined",
        r.checked,
        r.bytes,
        r.corrupt.len(),
        r.unreadable.len(),
        r.missing.len(),
        r.quarantined.len()
    );
    for h in &r.corrupt {
        println!("  CORRUPT {h}");
    }
    for (h, e) in &r.unreadable {
        println!("  UNREADABLE {h}: {e}");
    }
    if !r.is_clean() {
        return Err(anyhow!(
            "scrub found {} corrupt / {} unreadable object(s); restore them from a backup",
            r.corrupt.len(),
            r.unreadable.len()
        ));
    }
    Ok(())
}

/// `sieve store log`: the event log as JSON lines (read-only, no lock).
pub fn log_dump(root: &str, kind: Option<&str>, last: Option<usize>) -> Result<()> {
    let path = format!("{root}/events.jsonl");
    if !Path::new(&path).exists() {
        return Err(anyhow!("no event log at {path}"));
    }
    let mut recs = EventLog::read_records(&path)?;
    if let Some(k) = kind {
        recs.retain(|r| r.kind == k);
    }
    let skip = last.map_or(0, |n| recs.len().saturating_sub(n));
    let mut out = std::io::BufWriter::new(std::io::stdout().lock());
    for r in recs.iter().skip(skip) {
        use std::io::Write as _;
        writeln!(out, "{}", serde_json::to_string(r)?)?;
    }
    Ok(())
}

pub fn verify(root: &str) -> Result<()> {
    // Read-only: never takes the log lock, never repairs, never creates —
    // so it is safe beside a running host and cannot alter what it inspects.
    let path = format!("{root}/events.jsonl");
    if !Path::new(&path).exists() {
        // A real root that has not logged anything yet (e.g. after only
        // `apply`) is vacuously intact; a wrong root path is an error.
        if !Path::new(root).is_dir() {
            return Err(anyhow!("root {root} does not exist"));
        }
        println!("✓ no event log yet (0 records); nothing to verify");
        return Ok(());
    }
    let n = EventLog::verify_path(&path)?;
    println!("✓ event log intact ({n} records, hash-chained)");
    let shards = EventLog::shard_counts(&path)?;
    if shards.len() > 1 {
        let parts: Vec<String> = shards.iter().map(|(s, c)| format!("{s}={c}")).collect();
        println!("  shards (each chain verified): {}", parts.join(" "));
    }
    Ok(())
}

pub fn query(goal: &str, rules: &[String], root: &str) -> Result<()> {
    // Read-only (see `verify`).
    let path = format!("{root}/events.jsonl");
    if !Path::new(&path).exists() && !Path::new(root).is_dir() {
        return Err(anyhow!("root {root} does not exist"));
    }
    let records = if Path::new(&path).exists() {
        EventLog::read_records(&path)?
    } else {
        Vec::new()
    };
    let facts = facts_from_records(&records);
    let mut rule_src = String::new();
    for r in rules {
        rule_src.push_str(r.trim());
        if !rule_src.ends_with('.') {
            rule_src.push('.');
        }
        rule_src.push(' ');
    }
    let parsed = parse_program(&rule_src).map_err(|e| anyhow!("rules: {e}"))?;
    let sols = datalog_query(&facts, &parsed.rules, goal).map_err(|e| anyhow!("query: {e}"))?;
    // Header: goal variables in order.
    let goal_parsed = parse_program(goal).ok().and_then(|p| p.goal);
    if let Some((_, terms)) = goal_parsed {
        let vars: Vec<&String> = terms
            .iter()
            .filter_map(|t| match t {
                sieveplate_store::Term::Var(v) => Some(v),
                _ => None,
            })
            .collect();
        if !vars.is_empty() {
            let names: Vec<String> = vars.iter().map(|v| v.to_string()).collect();
            println!("{}", names.join(" | "));
            println!("{}", vec!["-"; names.len() * 4].join(""));
        }
    }
    for row in &sols {
        let cells: Vec<String> = row.iter().map(|t| t.to_string()).collect();
        println!("{}", cells.join(" | "));
    }
    println!("\n({} solutions over {} facts)", sols.len(), facts.len());
    Ok(())
}

/// Create a verified, durable backup of a runtime root. Refuses a root a
/// running host has open; see `sieveplate_store::backup` for the guarantees.
pub fn backup(root: &str, destination: &str) -> Result<()> {
    let r = store_backup::create_backup(Path::new(root), Path::new(destination))?;
    println!(
        "backup complete and verified: {} objects ({} B), {} files ({} B), {} log records -> {destination}",
        r.objects, r.object_bytes, r.files, r.file_bytes, r.event_records
    );
    Ok(())
}

/// Check a backup end to end without restoring it.
pub fn backup_verify(backup: &str) -> Result<()> {
    let r = store_backup::verify_backup(Path::new(backup))?;
    println!(
        "backup verified: {} objects ({} B), {} files ({} B), {} log records",
        r.objects, r.object_bytes, r.files, r.file_bytes, r.event_records
    );
    Ok(())
}

/// Restore a backup into a new, absent runtime root, after verifying it.
/// The destination appears only when complete.
pub fn restore(backup: &str, destination: &str) -> Result<()> {
    let r = store_backup::restore_backup(Path::new(backup), Path::new(destination))?;
    println!(
        "restore complete and verified: {} objects ({} B), {} files ({} B), {} log records -> {destination}",
        r.objects, r.object_bytes, r.files, r.file_bytes, r.event_records
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn backup_restore_round_trip() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let base = std::env::temp_dir().join(format!("sp-backup-{unique}"));
        let root = base.join("runtime");
        let backup_dir = base.join("backup");
        let restored = base.join("restored");
        fs::create_dir_all(root.join("objects")).unwrap();
        fs::write(root.join("manifest.json"), b"{\"ok\":true}").unwrap();

        backup(root.to_str().unwrap(), backup_dir.to_str().unwrap()).unwrap();
        restore(backup_dir.to_str().unwrap(), restored.to_str().unwrap()).unwrap();
        assert_eq!(
            fs::read(restored.join("manifest.json")).unwrap(),
            b"{\"ok\":true}"
        );
    }

    fn tmp_root(tag: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("sp-cli-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        d
    }

    /// While a host (an open EventLog) holds the root: inspection works and
    /// does not disturb it; GC and backup are refused rather than racing it.
    #[test]
    fn maintenance_is_refused_beside_a_live_host_but_inspection_is_not() {
        let root = tmp_root("live");
        let r = root.to_str().unwrap();
        let log = EventLog::open(root.join("events.jsonl")).unwrap();
        for i in 0..3 {
            log.append("turn.ok", vec![("cell".into(), format!("c{i}"))])
                .unwrap();
        }
        log.flush().unwrap();

        verify(r).expect("verify is read-only and must work beside a host");
        query("turn_ok(S, C, M, U)?", &[], r).expect("query is read-only too");
        assert!(
            gc(r, false, None, true).is_err(),
            "gc must refuse while a host holds the log"
        );
        let bk = root.with_extension("bk");
        assert!(backup(r, bk.to_str().unwrap()).is_err());
        assert!(!bk.exists());
        // the host is undisturbed
        log.append("turn.ok", vec![("cell".into(), "c3".into())])
            .unwrap();
        assert_eq!(log.len().unwrap(), 4);

        drop(log);
        gc(r, false, None, true).expect("gc runs once no host holds the root");
        backup(r, bk.to_str().unwrap()).expect("backup runs once no host holds the root");
        backup_verify(bk.to_str().unwrap()).unwrap();
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&bk);
    }

    /// GC deletes exactly the unreachable objects: log-named hashes, sidecar
    /// hashes and everything reachable through embedded hashes (chunk
    /// manifests) survive; orphans go; --keep-snapshots releases old revisions
    /// but never the current one; dry-run deletes nothing.
    #[test]
    fn gc_deletes_only_unreachable_objects() {
        let root = tmp_root("gcroots");
        let r = root.to_str().unwrap();
        let st = ContentStore::open(root.join("objects")).unwrap();
        let orphan = st.put(b"orphan").unwrap();
        let logged = st.put(b"logged").unwrap();
        let sidecar = st.put(b"sidecar").unwrap();
        let big: Vec<u8> = (0..20_000u32).map(|i| (i * 31 % 251) as u8).collect();
        let chunked = sieveplate_store::put_snapshot(&st, &big).unwrap();
        let old_snap = st.put(b"rev1").unwrap();
        let mid_snap = st.put(b"rev2").unwrap();
        let new_snap = st.put(b"rev3").unwrap();
        {
            let log = EventLog::open(root.join("events.jsonl")).unwrap();
            log.append("custom", vec![("ref".into(), logged.clone())])
                .unwrap();
            log.append("custom", vec![("ref".into(), chunked.clone())])
                .unwrap();
            for h in [&old_snap, &mid_snap, &new_snap] {
                log.append(
                    "turn.ok",
                    vec![
                        ("vat".into(), "core".into()),
                        ("cell".into(), "a".into()),
                        ("snap".into(), h.clone()),
                    ],
                )
                .unwrap();
            }
            log.flush().unwrap();
        }
        fs::write(
            root.join("replication.json"),
            format!("{{\"s\":\"{sidecar}\"}}"),
        )
        .unwrap();
        let r_ = r;

        // dry run changes nothing
        gc(r_, true, None, false).unwrap();
        assert!(st.has(&orphan));
        // default: only the orphan goes (all revisions are named by the log)
        gc(r_, false, None, false).unwrap();
        assert!(!st.has(&orphan));
        for h in [&logged, &sidecar, &chunked, &old_snap, &mid_snap, &new_snap] {
            assert!(st.has(h), "{h} must survive");
        }
        // every chunk of the chunked snapshot survived too (closure)
        assert_eq!(
            sieveplate_store::get_snapshot(&st, &chunked)
                .unwrap()
                .unwrap(),
            big
        );
        // keep only the newest revision of the cell
        gc(r_, false, Some(1), false).unwrap();
        assert!(!st.has(&old_snap) && !st.has(&mid_snap));
        assert!(st.has(&new_snap));
        assert!(st.has(&logged) && st.has(&sidecar) && st.has(&chunked));
        // no log + no --force refuses
        let bare = tmp_root("gcbare");
        assert!(gc(bare.to_str().unwrap(), false, None, false).is_err());
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&bare);
    }

    #[test]
    fn verify_reports_missing_log_and_does_not_create_one() {
        let root = tmp_root("nolog");
        let r = root.to_str().unwrap();
        // Existing root, no log yet: vacuously fine, and nothing is created.
        fs::create_dir_all(&root).unwrap();
        assert!(verify(r).is_ok());
        assert!(query("turn_ok(S, C, M, U)?", &[], r).is_ok());
        assert!(!root.join("events.jsonl").exists());
        // A root that does not exist is a mistake, not an empty log.
        let bad = root.join("typo");
        let b = bad.to_str().unwrap();
        assert!(verify(b).is_err());
        assert!(query("turn_ok(S, C, M, U)?", &[], b).is_err());
        let _ = fs::remove_dir_all(&root);
    }
}
