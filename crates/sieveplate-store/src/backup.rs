//! Verified backup and restore of a runtime root.
//!
//! A runtime root holds the content store (`objects/objects/<2 hex>/<62 hex>`,
//! each file named by the SHA-256 of its bytes), the hash-chained event log
//! (`events.jsonl` + `.seg-N` segments) and assorted small state files
//! (ledgers, manifests, identity material).
//!
//! What this module guarantees, and how:
//!
//! * **No torn backups.** [`create_backup`] takes the event log's exclusive
//!   flock ([`EventLog::lock_exclusive`]) for the whole copy. A running host
//!   holds that lock for its lifetime, so backing up a live root is refused
//!   instead of silently producing an inconsistent copy.
//! * **No silent corruption in either direction.** Every object is re-hashed
//!   against its content-addressed name while it is copied (a corrupt source
//!   object fails the backup), the event-log chain is verified, and every
//!   other file gets a SHA-256 recorded in the manifest.
//! * **Durable.** Every copied file is fsynced, then its directory, then the
//!   manifest is written last.
//! * **Restore verifies before it trusts.** [`restore_backup`] re-checks
//!   everything ([`verify_backup`]) and builds the new root in a staging
//!   directory that is renamed into place only when complete, so a failed
//!   restore leaves nothing at the destination.
//!
//! Stale CAS temp files (`objects/tmp/*`) are deliberately not backed up.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::StoreError;
use crate::eventlog::EventLog;

/// Manifest file name inside a backup directory.
pub const MANIFEST_NAME: &str = "BACKUP-MANIFEST.json";
const FORMAT_V2: &str = "sieveplate-backup-v2";
const FORMAT_V1: &str = "sieveplate-backup-v1";
/// Relative directory holding the CAS object shards.
const OBJECT_PREFIX: &str = "objects/objects";
/// Relative directory of CAS temp files (never backed up).
const TMP_PREFIX: &str = "objects/tmp";

/// One non-object file recorded in the manifest.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileEntry {
    pub path: String,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct Manifest {
    format: String,
    source_root: String,
    created_unix: u64,
    objects: u64,
    object_bytes: u64,
    event_records: u64,
    #[serde(default)]
    files: Vec<FileEntry>,
}

/// What a backup / verification / restore covered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupReport {
    pub objects: u64,
    pub object_bytes: u64,
    /// Non-object files (event log segments, ledgers, manifests, ...).
    pub files: u64,
    pub file_bytes: u64,
    pub event_records: u64,
}

fn io_err(msg: impl Into<String>) -> StoreError {
    StoreError::Io(std::io::Error::other(msg.into()))
}

fn fsync_dir(dir: &Path) -> std::io::Result<()> {
    File::open(dir)?.sync_all()
}

/// All regular files under `root`, as (relative path with `/` separators,
/// absolute path). Symlinks are refused: following one could copy data from
/// outside the root, or loop.
fn walk(root: &Path) -> Result<Vec<(String, PathBuf)>, StoreError> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            let md = fs::symlink_metadata(&path)?;
            if md.file_type().is_symlink() {
                return Err(io_err(format!(
                    "refusing to follow symlink inside the runtime root: {}",
                    path.display()
                )));
            }
            if md.is_dir() {
                stack.push(path);
            } else if md.is_file() {
                let rel = path
                    .strip_prefix(root)
                    .map_err(|e| io_err(e.to_string()))?
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/");
                out.push((rel, path));
            }
        }
    }
    out.sort();
    Ok(out)
}

/// Copy `src` to `dst` (parents created), hashing as it goes, then fsync the
/// copy. Returns (bytes, sha256 hex).
fn copy_hashed(src: &Path, dst: &Path) -> Result<(u64, String), StoreError> {
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut r = File::open(src)?;
    // Create owner-only; the source's mode is applied after the copy, so
    // secret files (identity.json, 0600) are never briefly world-readable.
    let mut w = {
        use std::os::unix::fs::OpenOptionsExt;
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(dst)?
    };
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = r.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
        w.write_all(&buf[..n])?;
        total += n as u64;
    }
    w.sync_all()?;
    // keep the source's mode bits (identity material is 0600, etc.)
    // (setuid/setgid/sticky bits are stripped: a restored runtime root
    // never needs them.)
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(src)?.permissions().mode() & 0o777;
        fs::set_permissions(dst, fs::Permissions::from_mode(mode))?;
    }
    Ok((total, hex::encode(h.finalize())))
}

fn hash_file(path: &Path) -> Result<(u64, String), StoreError> {
    let mut r = File::open(path)?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = r.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
        total += n as u64;
    }
    Ok((total, hex::encode(h.finalize())))
}

/// `Some(hash)` when `rel` is a CAS object file (`objects/objects/ab/cdef...`).
fn object_hash_of(rel: &str) -> Option<String> {
    let rest = rel.strip_prefix(OBJECT_PREFIX)?.strip_prefix('/')?;
    let (shard, name) = rest.split_once('/')?;
    if shard.len() == 2 && name.len() == 62 && !name.contains('/') {
        let h = format!("{shard}{name}");
        if h.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Some(h);
        }
    }
    None
}

fn is_tmp(rel: &str) -> bool {
    rel == TMP_PREFIX || rel.starts_with(&format!("{TMP_PREFIX}/"))
}

/// Verify every file of the tree `root` and return the report. For a v2
/// backup `manifest` supplies the expected hashes of non-object files; for a
/// live-tree check pass `None`. Objects are always checked against their names
/// and the event log against its chain.
fn verify_tree(root: &Path, manifest: Option<&Manifest>) -> Result<BackupReport, StoreError> {
    let mut objects = 0u64;
    let mut object_bytes = 0u64;
    let mut files = 0u64;
    let mut file_bytes = 0u64;
    let mut seen_files: Vec<String> = Vec::new();
    for (rel, abs) in walk(root)? {
        if rel == MANIFEST_NAME || is_tmp(&rel) {
            continue;
        }
        if let Some(expect) = object_hash_of(&rel) {
            let (n, got) = hash_file(&abs)?;
            if got != expect {
                return Err(StoreError::Integrity {
                    expected: expect,
                    found: got,
                });
            }
            objects += 1;
            object_bytes += n;
        } else {
            let (n, got) = hash_file(&abs)?;
            if let Some(m) = manifest {
                let entry = m
                    .files
                    .iter()
                    .find(|f| f.path == rel)
                    .ok_or_else(|| io_err(format!("file not in backup manifest: {rel}")))?;
                if entry.sha256 != got || entry.bytes != n {
                    return Err(io_err(format!(
                        "backup file {rel} does not match its manifest hash"
                    )));
                }
            }
            files += 1;
            file_bytes += n;
            seen_files.push(rel);
        }
    }
    if let Some(m) = manifest {
        for f in &m.files {
            if !seen_files.contains(&f.path) {
                return Err(io_err(format!(
                    "file listed in manifest is missing: {}",
                    f.path
                )));
            }
        }
    }
    let log = root.join("events.jsonl");
    let event_records = if log.exists() {
        EventLog::verify_path(&log)?
    } else {
        0
    };
    Ok(BackupReport {
        objects,
        object_bytes,
        files,
        file_bytes,
        event_records,
    })
}

/// Create a verified, durable backup of the runtime root `root` at `dest`
/// (which must not exist). Refuses a root whose event log is held by a running
/// host. See the module docs for the guarantees.
pub fn create_backup(root: &Path, dest: &Path) -> Result<BackupReport, StoreError> {
    if dest.exists() {
        return Err(io_err(format!(
            "backup destination already exists: {}",
            dest.display()
        )));
    }
    if !root.is_dir() {
        return Err(io_err(format!("not a runtime root: {}", root.display())));
    }
    // Maintenance barrier: no host may write while we copy.
    let _barrier = EventLog::lock_exclusive(root.join("events.jsonl"))?;

    let parent = dest.parent().filter(|p| !p.as_os_str().is_empty());
    let staging = {
        let mut s = dest.as_os_str().to_owned();
        s.push(".partial");
        PathBuf::from(s)
    };
    if staging.exists() {
        return Err(io_err(format!(
            "stale staging directory, remove it first: {}",
            staging.display()
        )));
    }
    let result = (|| -> Result<BackupReport, StoreError> {
        fs::create_dir_all(&staging)?;
        let mut objects = 0u64;
        let mut object_bytes = 0u64;
        let mut entries: Vec<FileEntry> = Vec::new();
        for (rel, abs) in walk(root)? {
            if is_tmp(&rel) {
                continue;
            }
            let (n, got) = copy_hashed(&abs, &staging.join(&rel))?;
            if let Some(expect) = object_hash_of(&rel) {
                if got != expect {
                    return Err(StoreError::Integrity {
                        expected: expect,
                        found: got,
                    });
                }
                objects += 1;
                object_bytes += n;
            } else {
                entries.push(FileEntry {
                    path: rel,
                    bytes: n,
                    sha256: got,
                });
            }
        }
        let log = staging.join("events.jsonl");
        let event_records = if log.exists() {
            EventLog::verify_path(&log)?
        } else {
            0
        };
        let manifest = Manifest {
            format: FORMAT_V2.into(),
            source_root: root
                .canonicalize()
                .map(|p| p.display().to_string())
                .unwrap_or_default(),
            created_unix: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
            objects,
            object_bytes,
            event_records,
            files: entries.clone(),
        };
        // fsync every directory we created, deepest first, then the manifest.
        let mut dirs: Vec<PathBuf> = walk_dirs(&staging)?;
        dirs.sort_by_key(|d| std::cmp::Reverse(d.components().count()));
        for d in dirs {
            fsync_dir(&d)?;
        }
        let mpath = staging.join(MANIFEST_NAME);
        let mut mf = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&mpath)?;
        mf.write_all(&serde_json::to_vec_pretty(&manifest)?)?;
        mf.sync_all()?;
        fsync_dir(&staging)?;
        // Re-verify what actually landed on disk, then publish atomically.
        verify_tree(&staging, Some(&manifest))?;
        fs::rename(&staging, dest)?;
        if let Some(p) = parent {
            fsync_dir(p)?;
        }
        Ok(BackupReport {
            objects,
            object_bytes,
            files: entries.len() as u64,
            file_bytes: entries.iter().map(|e| e.bytes).sum(),
            event_records,
        })
    })();
    if result.is_err() {
        let _ = fs::remove_dir_all(&staging);
    }
    result
}

fn walk_dirs(root: &Path) -> Result<Vec<PathBuf>, StoreError> {
    let mut out = vec![root.to_path_buf()];
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                out.push(entry.path());
                stack.push(entry.path());
            }
        }
    }
    Ok(out)
}

fn read_manifest(backup: &Path) -> Result<Manifest, StoreError> {
    let path = backup.join(MANIFEST_NAME);
    if !path.is_file() {
        return Err(io_err("invalid backup: missing BACKUP-MANIFEST.json"));
    }
    let m: Manifest = serde_json::from_slice(&fs::read(path)?)?;
    if m.format != FORMAT_V2 && m.format != FORMAT_V1 {
        return Err(io_err(format!("invalid backup format: {}", m.format)));
    }
    Ok(m)
}

/// Check a backup directory end to end without restoring it: manifest
/// present and known, every non-object file matches its recorded SHA-256,
/// every object matches its content-addressed name, and the event-log chain
/// verifies. (A v1 backup carries no per-file hashes; its objects and chain
/// are still verified.)
pub fn verify_backup(backup: &Path) -> Result<BackupReport, StoreError> {
    let m = read_manifest(backup)?;
    let expect = (m.format == FORMAT_V2).then_some(&m);
    verify_tree(backup, expect)
}

/// Restore `backup` into the new directory `dest`: verify first, build in a
/// staging directory, fsync, then rename into place. A failed restore leaves
/// nothing at `dest`.
pub fn restore_backup(backup: &Path, dest: &Path) -> Result<BackupReport, StoreError> {
    if dest.exists() {
        return Err(io_err(format!(
            "restore destination already exists: {}",
            dest.display()
        )));
    }
    let report = verify_backup(backup)?;
    let parent = dest.parent().filter(|p| !p.as_os_str().is_empty());
    let staging = {
        let mut s = dest.as_os_str().to_owned();
        s.push(".partial");
        PathBuf::from(s)
    };
    if staging.exists() {
        return Err(io_err(format!(
            "stale staging directory, remove it first: {}",
            staging.display()
        )));
    }
    let result = (|| -> Result<(), StoreError> {
        fs::create_dir_all(&staging)?;
        for (rel, abs) in walk(backup)? {
            if rel == MANIFEST_NAME {
                continue;
            }
            copy_hashed(&abs, &staging.join(&rel))?;
        }
        // the live layout always has these two directories
        fs::create_dir_all(staging.join(OBJECT_PREFIX))?;
        fs::create_dir_all(staging.join(TMP_PREFIX))?;
        let mut dirs = walk_dirs(&staging)?;
        dirs.sort_by_key(|d| std::cmp::Reverse(d.components().count()));
        for d in dirs {
            fsync_dir(&d)?;
        }
        // what we built must verify exactly like the backup did
        let again = verify_tree(&staging, None)?;
        if again.objects != report.objects || again.event_records != report.event_records {
            return Err(io_err("restored tree does not match the verified backup"));
        }
        fs::rename(&staging, dest)?;
        if let Some(p) = parent {
            fsync_dir(p)?;
        }
        Ok(())
    })();
    if let Err(e) = result {
        let _ = fs::remove_dir_all(&staging);
        return Err(e);
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas::ContentStore;

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("sp-bk-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        d
    }

    /// Build a small runtime root: 20 objects, a 30-record log, a ledger file.
    fn make_root(base: &Path) -> PathBuf {
        let root = base.join("runtime");
        let store = ContentStore::open(root.join("objects")).unwrap();
        for i in 0..20u32 {
            store.put(format!("object-{i}").as_bytes()).unwrap();
        }
        {
            let log = EventLog::open(root.join("events.jsonl")).unwrap();
            for i in 0..30 {
                log.append("turn.ok", vec![("cell".into(), format!("c{i}"))])
                    .unwrap();
            }
            log.flush().unwrap();
        }
        fs::write(root.join("ledger.json"), b"{\"owner\":\"a\"}").unwrap();
        // a stale temp file that must NOT be backed up
        fs::write(root.join("objects/tmp/stale.1"), b"half a write").unwrap();
        root
    }

    #[test]
    fn round_trip_is_verified_and_complete() {
        let base = tmp("rt");
        let root = make_root(&base);
        let bk = base.join("bk");
        let r1 = create_backup(&root, &bk).unwrap();
        assert_eq!(r1.objects, 20);
        assert_eq!(r1.event_records, 30);
        assert!(
            !bk.join("objects/tmp/stale.1").exists(),
            "temp files are not backed up"
        );
        assert_eq!(verify_backup(&bk).unwrap(), r1);

        let restored = base.join("restored");
        let r2 = restore_backup(&bk, &restored).unwrap();
        assert_eq!(r2, r1);
        assert_eq!(
            fs::read(restored.join("ledger.json")).unwrap(),
            b"{\"owner\":\"a\"}"
        );
        // the restored root is a working root
        let store = ContentStore::open(restored.join("objects")).unwrap();
        assert_eq!(store.list().unwrap().len(), 20);
        let log = EventLog::open(restored.join("events.jsonl")).unwrap();
        assert_eq!(log.len().unwrap(), 30);
        log.verify().unwrap();
        assert!(!PathBuf::from(format!("{}.partial", restored.display())).exists());
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn backup_of_a_live_root_is_refused() {
        let base = tmp("live");
        let root = make_root(&base);
        let live = EventLog::open(root.join("events.jsonl")).unwrap(); // a "host"
        let bk = base.join("bk");
        let err = create_backup(&root, &bk).unwrap_err();
        assert!(matches!(err, StoreError::AlreadyOpen(_)), "{err:?}");
        assert!(!bk.exists());
        drop(live);
        create_backup(&root, &bk).unwrap();
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn corrupt_source_object_fails_the_backup_and_leaves_nothing() {
        let base = tmp("srccorrupt");
        let root = make_root(&base);
        let victim = walk(&root.join("objects/objects"))
            .unwrap()
            .into_iter()
            .next()
            .unwrap()
            .1;
        let mut b = fs::read(&victim).unwrap();
        b[0] ^= 0xff;
        fs::write(&victim, b).unwrap();
        let bk = base.join("bk");
        assert!(matches!(
            create_backup(&root, &bk).unwrap_err(),
            StoreError::Integrity { .. }
        ));
        assert!(!bk.exists());
        assert!(!PathBuf::from(format!("{}.partial", bk.display())).exists());
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn restore_rejects_a_bit_flipped_object() {
        let base = tmp("objflip");
        let root = make_root(&base);
        let bk = base.join("bk");
        create_backup(&root, &bk).unwrap();
        let victim = walk(&bk.join("objects/objects"))
            .unwrap()
            .into_iter()
            .next()
            .unwrap()
            .1;
        let mut b = fs::read(&victim).unwrap();
        *b.last_mut().unwrap() ^= 1;
        fs::write(&victim, b).unwrap();
        assert!(verify_backup(&bk).is_err());
        let dest = base.join("restored");
        assert!(restore_backup(&bk, &dest).is_err());
        assert!(!dest.exists(), "failed restore must leave nothing behind");
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn restore_rejects_modified_ledger_and_tampered_log_and_missing_file() {
        let base = tmp("filetamper");
        let root = make_root(&base);
        let bk = base.join("bk");
        create_backup(&root, &bk).unwrap();

        // ledger changed after backup
        fs::write(bk.join("ledger.json"), b"{\"owner\":\"mallory\"}").unwrap();
        assert!(verify_backup(&bk).is_err());
        fs::write(bk.join("ledger.json"), b"{\"owner\":\"a\"}").unwrap();
        verify_backup(&bk).unwrap();

        // event log rewritten (same file hash would differ AND chain breaks)
        let log = fs::read(bk.join("events.jsonl")).unwrap();
        let pos = log.windows(2).position(|w| w == b"c3").expect("c3 in log");
        let mut forged = log.clone();
        forged[pos + 1] = b'X';
        fs::write(bk.join("events.jsonl"), forged).unwrap();
        assert!(verify_backup(&bk).is_err());
        fs::write(bk.join("events.jsonl"), log).unwrap();
        verify_backup(&bk).unwrap();

        // listed file removed
        fs::remove_file(bk.join("ledger.json")).unwrap();
        assert!(verify_backup(&bk).is_err());
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn existing_destinations_and_missing_manifest_are_refused() {
        let base = tmp("dest");
        let root = make_root(&base);
        let bk = base.join("bk");
        create_backup(&root, &bk).unwrap();
        assert!(create_backup(&root, &bk).is_err());
        let dest = base.join("d");
        fs::create_dir_all(&dest).unwrap();
        assert!(restore_backup(&bk, &dest).is_err());
        fs::remove_file(bk.join(MANIFEST_NAME)).unwrap();
        assert!(verify_backup(&bk).is_err());
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn symlinks_in_the_root_are_refused() {
        let base = tmp("symlink");
        let root = make_root(&base);
        std::os::unix::fs::symlink("/etc/passwd", root.join("leak")).unwrap();
        let bk = base.join("bk");
        assert!(create_backup(&root, &bk).is_err());
        assert!(!bk.exists());
        let _ = fs::remove_dir_all(&base);
    }
}
