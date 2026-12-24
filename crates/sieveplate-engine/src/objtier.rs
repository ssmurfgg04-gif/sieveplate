//! Object-storage durability tier: ship cell checkpoints and event-log
//! segments to a bucket ([`sieveplate_store::ObjectStore`]), and restore a
//! host from the bucket alone.
//!
//! Modes ([`DurabilityTier`]):
//! * `Off`     — nothing leaves the host; durability is the local store's.
//! * `Async`   — the call returns once the checkpoint is queued (ack BEFORE
//!   upload). A crash loses queued uploads; upload errors (including
//!   `StaleIncarnation`) surface later via [`ObjectTier::take_errors`].
//! * `Durable` — the call returns after the bucket confirmed the write
//!   (ack AFTER upload); errors are returned to the caller.

use std::path::Path;
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread::JoinHandle;

use sieveplate_core::CellError;
use sieveplate_store::{CheckpointStore, FenceError, ObjectStore, PutCond};

use crate::host::{CellExport, Host};

/// Where acknowledgement sits relative to the bucket upload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DurabilityTier {
    Off,
    Async,
    Durable,
}

impl std::str::FromStr for DurabilityTier {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "off" => Ok(Self::Off),
            "async" => Ok(Self::Async),
            "durable" => Ok(Self::Durable),
            o => Err(format!("unknown durability tier {o:?} (off|async|durable)")),
        }
    }
}

/// Bucket id of a cell.
pub fn cell_id(vat: &str, name: &str) -> String {
    format!("{vat}/{name}")
}

pub fn encode_export(e: &CellExport) -> Result<Vec<u8>, CellError> {
    bincode::serialize(e).map_err(|e| CellError::Store(format!("export encode: {e}")))
}

pub fn decode_export(b: &[u8]) -> Result<CellExport, CellError> {
    bincode::deserialize(b).map_err(|e| CellError::Store(format!("export decode: {e}")))
}

pub fn fence_err(e: FenceError) -> CellError {
    CellError::Store(format!("objtier: {e}"))
}

struct Job {
    id: String,
    incarnation: u64,
    bytes: Vec<u8>,
}

/// The tier: a checkpoint store plus (in async mode) one upload thread.
pub struct ObjectTier {
    mode: DurabilityTier,
    ckpts: Arc<CheckpointStore>,
    tx: Mutex<Option<mpsc::Sender<Job>>>,
    pending: Arc<(Mutex<u64>, Condvar)>,
    errors: Arc<Mutex<Vec<String>>>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl ObjectTier {
    pub fn new(bucket: Arc<dyn ObjectStore>, mode: DurabilityTier) -> Self {
        let ckpts = Arc::new(CheckpointStore::new(bucket));
        let pending = Arc::new((Mutex::new(0u64), Condvar::new()));
        let errors = Arc::new(Mutex::new(Vec::new()));
        let (tx, worker) = if mode == DurabilityTier::Async {
            let (tx, rx) = mpsc::channel::<Job>();
            let (c, p, e) = (ckpts.clone(), pending.clone(), errors.clone());
            let h = std::thread::Builder::new()
                .name("objtier-upload".into())
                .spawn(move || {
                    while let Ok(j) = rx.recv() {
                        if let Err(err) = c.put(&j.id, j.incarnation, &j.bytes) {
                            e.lock().unwrap().push(format!("{}: {err}", j.id));
                        }
                        let (m, cv) = &*p;
                        *m.lock().unwrap() -= 1;
                        cv.notify_all();
                    }
                })
                .expect("spawn objtier thread");
            (Some(tx), Some(h))
        } else {
            (None, None)
        };
        Self {
            mode,
            ckpts,
            tx: Mutex::new(tx),
            pending,
            errors,
            worker: Mutex::new(worker),
        }
    }

    pub fn mode(&self) -> DurabilityTier {
        self.mode
    }

    pub fn checkpoints(&self) -> &Arc<CheckpointStore> {
        &self.ckpts
    }

    /// Ship already-encoded checkpoint bytes under `incarnation`.
    pub fn submit(&self, id: &str, incarnation: u64, bytes: Vec<u8>) -> Result<(), CellError> {
        match self.mode {
            DurabilityTier::Off => Ok(()),
            DurabilityTier::Durable => self
                .ckpts
                .put(id, incarnation, &bytes)
                .map(|_| ())
                .map_err(fence_err),
            DurabilityTier::Async => {
                *self.pending.0.lock().unwrap() += 1;
                let tx = self.tx.lock().unwrap();
                let sent = tx.as_ref().map(|t| {
                    t.send(Job {
                        id: id.to_string(),
                        incarnation,
                        bytes,
                    })
                });
                if !matches!(sent, Some(Ok(()))) {
                    *self.pending.0.lock().unwrap() -= 1;
                    return Err(CellError::Store("objtier upload thread gone".into()));
                }
                Ok(())
            }
        }
    }

    /// Export a cell and ship it under `incarnation`.
    pub async fn checkpoint_cell(
        &self,
        host: &Host,
        vat: &str,
        name: &str,
        incarnation: u64,
    ) -> Result<(), CellError> {
        if self.mode == DurabilityTier::Off {
            return Ok(());
        }
        let e = host.export_cell(vat, name).await?;
        self.submit(&cell_id(vat, name), incarnation, encode_export(&e)?)
    }

    /// Block until every queued async upload finished.
    pub fn flush(&self) {
        let (m, cv) = &*self.pending;
        let mut g = m.lock().unwrap();
        while *g > 0 {
            g = cv.wait(g).unwrap();
        }
    }

    /// Errors from async uploads since the last call.
    pub fn take_errors(&self) -> Vec<String> {
        std::mem::take(&mut *self.errors.lock().unwrap())
    }

    /// Upload event-log segment files (`events.jsonl`, `events.jsonl.seg-N`,
    /// and every vat shard's under `events.jsonl.shards/<vat>/`) from a host root under `segments/<host_id>/`. Unchanged segments
    /// (same ETag) are skipped. Returns the number uploaded.
    pub fn ship_event_log(&self, root: &Path, host_id: &str) -> Result<usize, CellError> {
        let bucket = self.ckpts.bucket();
        let mut n = 0;
        let is_seg = |f: &str| f == "events.jsonl" || f.starts_with("events.jsonl.seg-");
        // (relative key path, file): the `_host` shard at the top level,
        // then each vat shard under `events.jsonl.shards/<vat>/`.
        let mut files: Vec<(String, std::path::PathBuf)> = Vec::new();
        let rd = std::fs::read_dir(root).map_err(|e| CellError::Store(e.to_string()))?;
        for ent in rd.flatten() {
            let fname = ent.file_name().to_string_lossy().to_string();
            if is_seg(&fname) {
                files.push((fname, ent.path()));
            }
        }
        if let Ok(rd) = std::fs::read_dir(root.join("events.jsonl.shards")) {
            for vat in rd.flatten() {
                let vname = vat.file_name().to_string_lossy().to_string();
                let Ok(inner) = std::fs::read_dir(vat.path()) else {
                    continue;
                };
                for ent in inner.flatten() {
                    let fname = ent.file_name().to_string_lossy().to_string();
                    if is_seg(&fname) {
                        files.push((format!("events.jsonl.shards/{vname}/{fname}"), ent.path()));
                    }
                }
            }
        }
        for (fname, path) in files {
            let bytes = std::fs::read(&path).map_err(|e| CellError::Store(e.to_string()))?;
            let key = format!("segments/{host_id}/{fname}");
            let have = bucket
                .get(&key)
                .map_err(|e| CellError::Store(e.to_string()))?;
            if have.map(|(b, _)| b == bytes).unwrap_or(false) {
                continue;
            }
            bucket
                .put(&key, &bytes, PutCond::None)
                .map_err(|e| CellError::Store(e.to_string()))?;
            n += 1;
        }
        Ok(n)
    }
}

impl Drop for ObjectTier {
    fn drop(&mut self) {
        self.tx.lock().unwrap().take();
        if let Some(h) = self.worker.lock().unwrap().take() {
            let _ = h.join();
        }
    }
}

/// Rebuild every checkpointed cell from the bucket alone onto `host`
/// (typically started on an empty root), and copy archived event-log
/// segments into `<root>/bucket-restore/<host_id>/` for audit (they are
/// NOT replayed: the live log of the new host starts fresh). Returns the
/// restored cell ids.
pub async fn restore_host_from_bucket(
    host: &Host,
    bucket: Arc<dyn ObjectStore>,
    root: Option<&Path>,
) -> Result<Vec<String>, CellError> {
    let ckpts = CheckpointStore::new(bucket.clone());
    // Saves a node had acknowledged but not yet folded into the ordinary
    // checkpoints.
    let logged: std::collections::HashMap<String, sieveplate_store::savelog::Save> =
        sieveplate_store::session::logged_saves(bucket.as_ref())
            .map_err(fence_err)?
            .into_iter()
            .map(|s| (s.id.clone(), s))
            .collect();
    let mut out = Vec::new();
    for id in ckpts.ids().map_err(fence_err)? {
        let Some((inc, _, bytes)) = ckpts.get(&id).map_err(fence_err)? else {
            continue;
        };
        let bytes = match logged.get(&id) {
            Some(s) if s.incarnation >= inc => {
                let meta = ckpts.meta(&id).map_err(fence_err)?;
                let newer = meta.is_some_and(|(m, _)| {
                    CheckpointStore::holds_save(&m, s.incarnation, s.version + 1)
                });
                if newer {
                    bytes
                } else {
                    s.bytes.to_vec()
                }
            }
            _ => bytes,
        };
        let export = decode_export(&bytes)?;
        host.import_cell(export).await?;
        out.push(id);
    }
    if let Some(root) = root {
        for k in bucket
            .list("segments/")
            .map_err(|e| CellError::Store(e.to_string()))?
        {
            if let Some((b, _)) = bucket
                .get(&k)
                .map_err(|e| CellError::Store(e.to_string()))?
            {
                let p = root
                    .join("bucket-restore")
                    .join(k.trim_start_matches("segments/"));
                if let Some(d) = p.parent() {
                    std::fs::create_dir_all(d).map_err(|e| CellError::Store(e.to_string()))?;
                }
                std::fs::write(&p, b).map_err(|e| CellError::Store(e.to_string()))?;
            }
        }
    }
    Ok(out)
}
