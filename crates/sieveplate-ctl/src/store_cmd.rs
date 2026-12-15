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

pub fn gc(root: &str) -> Result<()> {
    // Maintenance barrier. The store's in-process GC lock cannot see another
    // process, so a GC beside a running host could delete an object the host
    // just wrote (this command's own listing races any concurrent put). A
    // running host holds the event-log flock for its whole life, so holding
    // that lock here makes "no host is running" a checked fact, not a hope.
    let _barrier = EventLog::lock_exclusive(format!("{root}/events.jsonl")).map_err(|e| {
        anyhow!("refusing to run gc: {e} (a host has this root open; stop it first)")
    })?;
    let s = store(root)?;
    // Keep everything reachable from the event log + plans is out of scope
    // for the raw store command; users should know what they keep.
    let all: std::collections::HashSet<String> = s.list()?.into_iter().collect();
    let (removed, freed) = s.gc(&all)?;
    println!(
        "gc: {removed} objects removed, {freed} bytes of stale temp files freed; all {} objects retained (this command computes no reachability roots)",
        all.len()
    );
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
        assert!(gc(r).is_err(), "gc must refuse while a host holds the log");
        let bk = root.with_extension("bk");
        assert!(backup(r, bk.to_str().unwrap()).is_err());
        assert!(!bk.exists());
        // the host is undisturbed
        log.append("turn.ok", vec![("cell".into(), "c3".into())])
            .unwrap();
        assert_eq!(log.len().unwrap(), 4);

        drop(log);
        gc(r).expect("gc runs once no host holds the root");
        backup(r, bk.to_str().unwrap()).expect("backup runs once no host holds the root");
        backup_verify(bk.to_str().unwrap()).unwrap();
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&bk);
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
