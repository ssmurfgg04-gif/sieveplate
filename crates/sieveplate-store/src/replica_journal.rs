//! A replica's journal: another node's saves on this node's disk.
//!
//! In second-machine mode a save is acknowledged once the *replica*, another
//! node of the cluster, has it on disk; the bucket gets it a moment later in
//! a batch. If the owner dies in that moment, the replica's journal is the
//! only copy, so the journal answers for itself:
//!
//! * it carries a random **id**, created with the directory. The owner puts
//!   that id into its session record, and only a journal with the same id
//!   may speak for the session. A replica that lost its disk cannot
//!   mistake "I have nothing" for "there was nothing";
//! * a record counts only if its checksum is right; a torn last record was
//!   never acknowledged;
//! * once **sealed** for a session it takes no more of its saves, so what is
//!   read back at takeover is final.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::savelog::{decode_saves, encode_saves, newest, Save};

/// A new segment is started once the current one holds this much.
const SEGMENT_BYTES: u64 = 4 * 1024 * 1024;

/// Journal errors.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum JournalError {
    #[error("replica journal: {0}")]
    Io(#[from] std::io::Error),
    /// The session is being taken over: no more saves for it.
    #[error("replica journal is sealed for this session")]
    Sealed,
    #[error("replica journal has no such session")]
    Unknown,
}

struct Segment {
    path: PathBuf,
    file: fs::File,
    len: u64,
    max_version: u64,
}

struct Stream {
    segments: Vec<Segment>,
    next: u64,
}

/// `(node, sid)`.
type SessionId = (String, String);

/// Journals of the sessions this node is the replica of
/// (`<dir>/<node>/<sid>/<segment>`).
pub struct ReplicaJournal {
    dir: PathBuf,
    id: String,
    streams: Mutex<HashMap<SessionId, Arc<Mutex<Stream>>>>,
    sealed: Mutex<HashSet<SessionId>>,
}

fn sync_dir(p: &Path) -> std::io::Result<()> {
    fs::File::open(p)?.sync_all()
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl ReplicaJournal {
    /// Open (or create) the journal directory. An existing one keeps its id.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, JournalError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let idp = dir.join("ID");
        let id = match fs::read_to_string(&idp) {
            Ok(s) if s.trim().len() == 32 => s.trim().to_string(),
            _ => {
                let mut r = [0u8; 16];
                getrandom::fill(&mut r).map_err(|e| std::io::Error::other(e.to_string()))?;
                let id = hex::encode(r);
                let tmp = dir.join("ID.tmp");
                let mut f = fs::File::create(&tmp)?;
                f.write_all(id.as_bytes())?;
                f.sync_all()?;
                fs::rename(&tmp, &idp)?;
                sync_dir(&dir)?;
                id
            }
        };
        Ok(Self {
            dir,
            id,
            streams: Mutex::new(HashMap::new()),
            sealed: Mutex::new(HashSet::new()),
        })
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    fn stream_dir(&self, node: &str, sid: &str) -> PathBuf {
        self.dir.join(node).join(sid)
    }

    /// Start (or continue) keeping saves for a session. Its directory is
    /// durable on return, so from now on this journal can vouch for it.
    pub fn begin(&self, node: &str, sid: &str) -> Result<(), JournalError> {
        let key = (node.to_string(), sid.to_string());
        let mut streams = lock(&self.streams);
        if lock(&self.sealed).contains(&key) {
            return Err(JournalError::Sealed);
        }
        if streams.contains_key(&key) {
            return Ok(());
        }
        let d = self.stream_dir(node, sid);
        fs::create_dir_all(&d)?;
        sync_dir(&d)?;
        sync_dir(d.parent().expect("node dir"))?;
        sync_dir(&self.dir)?;
        // Continue behind whatever a previous process left there.
        let next = segment_files(&d)?.last().map_or(0, |(n, _)| n + 1);
        streams.insert(
            key,
            Arc::new(Mutex::new(Stream {
                segments: Vec::new(),
                next,
            })),
        );
        Ok(())
    }

    /// Append saves; they are on disk when this returns. Segments whose
    /// saves are all at or below `sent_through` (the bucket has them) are
    /// removed.
    pub fn append(
        &self,
        node: &str,
        sid: &str,
        saves: &[Save],
        sent_through: u64,
    ) -> Result<(), JournalError> {
        let key = (node.to_string(), sid.to_string());
        let stream = lock(&self.streams)
            .get(&key)
            .cloned()
            .ok_or(JournalError::Unknown)?;
        let mut st = lock(&stream);
        // Checked under the stream's lock, which `seal_and_read` also takes:
        // an append is either in what the takeover reads, or refused.
        if lock(&self.sealed).contains(&key) {
            return Err(JournalError::Sealed);
        }
        let body = encode_saves(saves.iter());
        let max_version = saves.iter().map(|s| s.version).max().unwrap_or(0);
        if st.segments.last().is_none_or(|s| s.len >= SEGMENT_BYTES) {
            let d = self.stream_dir(node, sid);
            let path = d.join(format!("{:010}", st.next));
            st.next += 1;
            let file = fs::OpenOptions::new()
                .create_new(true)
                .append(true)
                .open(&path)?;
            sync_dir(&d)?;
            st.segments.push(Segment {
                path,
                file,
                len: 0,
                max_version: 0,
            });
        }
        let seg = st.segments.last_mut().expect("just pushed");
        let mut rec = Vec::with_capacity(body.len() + 4);
        rec.extend_from_slice(&(body.len() as u32).to_le_bytes());
        rec.extend_from_slice(&body);
        let wrote = seg.file.write_all(&rec).and_then(|()| seg.file.sync_data());
        if let Err(e) = wrote {
            // Unknown bytes at the end now: never append behind them.
            seg.len = SEGMENT_BYTES;
            return Err(e.into());
        }
        seg.len += rec.len() as u64;
        seg.max_version = seg.max_version.max(max_version);
        while st.segments.len() > 1 && st.segments[0].max_version <= sent_through {
            let old = st.segments.remove(0);
            let _ = fs::remove_file(&old.path);
        }
        Ok(())
    }

    /// Takeover: refuse any further save of this session, then return the
    /// newest save of every cell in the journal. `Unknown` if this journal
    /// never kept anything for it.
    pub fn seal_and_read(&self, node: &str, sid: &str) -> Result<Vec<Save>, JournalError> {
        let key = (node.to_string(), sid.to_string());
        let stream = {
            let streams = lock(&self.streams);
            lock(&self.sealed).insert(key.clone());
            streams.get(&key).cloned()
        };
        // Wait out an append that passed the check before the seal.
        let _g = stream.as_ref().map(|s| lock(s));
        let d = self.stream_dir(node, sid);
        let files = match segment_files(&d) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(JournalError::Unknown)
            }
            Err(e) => return Err(e.into()),
        };
        let mut all = Vec::new();
        for (_, path) in files {
            let mut b = Vec::new();
            fs::File::open(&path)?.read_to_end(&mut b)?;
            let mut p = &b[..];
            while p.len() >= 4 {
                let n = u32::from_le_bytes(p[..4].try_into().unwrap()) as usize;
                let Some(body) = p.get(4..4 + n) else { break };
                // A torn record is the last thing in its segment, and was
                // never acknowledged.
                let Ok(v) = decode_saves(body) else { break };
                all.extend(v);
                p = &p[4 + n..];
            }
        }
        Ok(newest(all).into_values().collect())
    }

    /// The session is over and its saves are in the bucket.
    pub fn discard(&self, node: &str, sid: &str) {
        let key = (node.to_string(), sid.to_string());
        lock(&self.sealed).insert(key.clone());
        lock(&self.streams).remove(&key);
        let _ = fs::remove_dir_all(self.stream_dir(node, sid));
    }

    /// Sessions with a journal on this disk.
    pub fn sessions(&self) -> Vec<SessionId> {
        let mut out = Vec::new();
        for n in fs::read_dir(&self.dir).into_iter().flatten().flatten() {
            if !n.path().is_dir() {
                continue;
            }
            for s in fs::read_dir(n.path()).into_iter().flatten().flatten() {
                out.push((
                    n.file_name().to_string_lossy().into_owned(),
                    s.file_name().to_string_lossy().into_owned(),
                ));
            }
        }
        out
    }
}

fn segment_files(d: &Path) -> std::io::Result<Vec<(u64, PathBuf)>> {
    let mut v: Vec<(u64, PathBuf)> = fs::read_dir(d)?
        .flatten()
        .filter_map(|e| Some((e.file_name().to_str()?.parse().ok()?, e.path())))
        .collect();
    v.sort();
    Ok(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("sp-replica-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        d
    }

    fn save(id: &str, version: u64, len: usize) -> Save {
        Save {
            id: id.into(),
            incarnation: 1,
            version,
            bytes: vec![version as u8; len].into(),
        }
    }

    #[test]
    fn survives_reopen_ignores_a_torn_tail_and_seals() {
        let d = tmp("reopen");
        let j = ReplicaJournal::open(&d).unwrap();
        let id = j.id().to_string();
        assert!(matches!(
            j.append("a", "s", &[save("x", 1, 9)], 0),
            Err(JournalError::Unknown)
        ));
        j.begin("a", "s").unwrap();
        j.append("a", "s", &[save("x", 1, 9), save("y", 2, 9)], 0)
            .unwrap();
        j.append("a", "s", &[save("x", 3, 9)], 0).unwrap();
        drop(j);
        // Half a record at the end, as after a power cut.
        let seg = segment_files(&d.join("a").join("s")).unwrap()[0].1.clone();
        let mut f = fs::OpenOptions::new().append(true).open(&seg).unwrap();
        f.write_all(&[200, 0, 0, 0, 1, 2, 3]).unwrap();
        drop(f);

        let j = ReplicaJournal::open(&d).unwrap();
        assert_eq!(j.id(), id, "the id belongs to the disk");
        j.begin("a", "s").unwrap();
        j.append("a", "s", &[save("z", 4, 9)], 0).unwrap();
        let mut got = j.seal_and_read("a", "s").unwrap();
        got.sort_by(|a, b| a.id.cmp(&b.id));
        let v: Vec<_> = got.iter().map(|s| (s.id.as_str(), s.version)).collect();
        assert_eq!(v, [("x", 3), ("y", 2), ("z", 4)]);
        assert!(matches!(
            j.append("a", "s", &[save("x", 5, 9)], 0),
            Err(JournalError::Sealed)
        ));
        assert!(matches!(j.begin("a", "s"), Err(JournalError::Sealed)));
        assert!(matches!(
            j.seal_and_read("a", "other"),
            Err(JournalError::Unknown)
        ));
        assert_eq!(j.sessions(), [("a".to_string(), "s".to_string())]);
        j.discard("a", "s");
        assert!(j.sessions().is_empty());
    }

    #[test]
    fn what_the_bucket_has_is_dropped() {
        let d = tmp("trim");
        let j = ReplicaJournal::open(&d).unwrap();
        j.begin("a", "s").unwrap();
        for v in 1..=40u64 {
            j.append("a", "s", &[save("x", v, 1 << 20)], v.saturating_sub(1))
                .unwrap();
        }
        let files = segment_files(&d.join("a").join("s")).unwrap();
        assert!(files.len() <= 2, "{} segments kept", files.len());
        assert_eq!(j.seal_and_read("a", "s").unwrap()[0].version, 40);
    }
}
