//! `sieve store` — direct operations on the L3 content store.

use anyhow::{anyhow, Result};

use sieveplate_store::{datalog_query, parse_program, ContentStore, EventLog};

use std::fs;
use std::path::{Path, PathBuf};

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
    let s = store(root)?;
    // Keep everything reachable from the event log + plans is out of scope
    // for the raw store command; users should know what they keep.
    let all: std::collections::HashSet<String> = s.list()?.into_iter().collect();
    let (removed, _freed) = s.gc(&all)?;
    println!("gc removed {removed} unreachable objects (all listed as reachable)");
    Ok(())
}

pub fn verify(root: &str) -> Result<()> {
    let log = EventLog::open(format!("{root}/events.jsonl"))?;
    log.verify()?;
    println!("✓ event log intact ({} records, hash-chained)", log.len()?);
    Ok(())
}

pub fn query(goal: &str, rules: &[String], root: &str) -> Result<()> {
    let log = EventLog::open(format!("{root}/events.jsonl"))?;
    let facts = log.facts()?;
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

fn copy_tree(src: &Path, dst: &Path) -> Result<u64> {
    if !src.exists() {
        return Ok(0);
    }
    if src.is_file() {
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(src, dst)?;
        return Ok(fs::metadata(dst)?.len());
    }
    fs::create_dir_all(dst)?;
    let mut bytes = 0u64;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        bytes += copy_tree(&entry.path(), &dst.join(entry.file_name()))?;
    }
    fs::File::open(dst)?.sync_all()?;
    Ok(bytes)
}

/// Create a consistent backup of the runtime root.
/// The caller must stop writers before invoking this backup boundary.
pub fn backup(root: &str, destination: &str) -> Result<()> {
    let src = Path::new(root);
    let dst = PathBuf::from(destination);
    if dst.exists() {
        return Err(anyhow!(
            "backup destination already exists: {}",
            dst.display()
        ));
    }
    fs::create_dir_all(&dst)?;
    let bytes = copy_tree(src, &dst)?;
    fs::write(
        dst.join("BACKUP-MANIFEST.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "format": "sieveplate-backup-v1",
            "source_root": src.canonicalize()?.display().to_string(),
            "bytes": bytes,
        }))?,
    )?;
    fs::File::open(&dst)?.sync_all()?;
    println!("backup complete: {} bytes -> {}", bytes, dst.display());
    Ok(())
}

/// Restore a runtime root only after verifying the backup manifest.
pub fn restore(backup: &str, destination: &str) -> Result<()> {
    let src = Path::new(backup);
    let dst = PathBuf::from(destination);
    let manifest = src.join("BACKUP-MANIFEST.json");
    if !manifest.is_file() {
        return Err(anyhow!("invalid backup: missing BACKUP-MANIFEST.json"));
    }
    let value: serde_json::Value = serde_json::from_slice(&fs::read(&manifest)?)?;
    if value["format"] != "sieveplate-backup-v1" {
        return Err(anyhow!("invalid backup format"));
    }
    if dst.exists() {
        return Err(anyhow!(
            "restore destination already exists: {}",
            dst.display()
        ));
    }
    fs::create_dir_all(&dst)?;
    let mut bytes = 0u64;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let name = entry.file_name();
        if name == "BACKUP-MANIFEST.json" {
            continue;
        }
        bytes += copy_tree(&entry.path(), &dst.join(name))?;
    }
    fs::File::open(&dst)?.sync_all()?;
    println!("restore complete: {} bytes -> {}", bytes, dst.display());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
