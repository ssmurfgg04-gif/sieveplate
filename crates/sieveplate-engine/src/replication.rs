//! Durable cell ownership and replica acknowledgements.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use sieveplate_core::CellError;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicaManifest {
    pub cell: String,
    pub owner: String,
    pub generation: u64,
    pub snapshot_hash: String,
    pub replicas: HashMap<String, String>,
    pub quorum: usize,
    pub epoch: u64,
}

pub struct ReplicationLedger {
    path: PathBuf,
    manifests: HashMap<String, ReplicaManifest>,
}

impl ReplicationLedger {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, CellError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let manifests = if path.exists() {
            let text = fs::read_to_string(&path)?;
            serde_json::from_str::<Vec<ReplicaManifest>>(&text)
                .map_err(|e| CellError::Store(format!("replication ledger decode failed: {e}")))?
                .into_iter()
                .map(|manifest| (manifest.cell.clone(), manifest))
                .collect()
        } else {
            HashMap::new()
        };
        Ok(Self { path, manifests })
    }

    pub fn set_owner(
        &mut self,
        cell: impl Into<String>,
        owner: impl Into<String>,
        snapshot_hash: impl Into<String>,
    ) -> Result<ReplicaManifest, CellError> {
        let cell = cell.into();
        let owner = owner.into();
        let snapshot_hash = snapshot_hash.into();
        if snapshot_hash.len() != 64 {
            return Err(CellError::Store("invalid snapshot hash".into()));
        }
        let generation = self
            .manifests
            .get(&cell)
            .map(|manifest| manifest.generation + 1)
            .unwrap_or(1);
        let epoch = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let manifest = ReplicaManifest {
            cell: cell.clone(),
            owner,
            generation,
            snapshot_hash,
            replicas: HashMap::new(),
            quorum: 1,
            epoch,
        };
        self.manifests.insert(cell, manifest.clone());
        self.persist()?;
        Ok(manifest)
    }

    pub fn ack_replica(
        &mut self,
        cell: &str,
        host: impl Into<String>,
        snapshot_hash: impl Into<String>,
    ) -> Result<ReplicaManifest, CellError> {
        let manifest = self
            .manifests
            .get_mut(cell)
            .ok_or_else(|| CellError::NotFound(format!("replication owner for {cell}")))?;
        let snapshot_hash = snapshot_hash.into();
        if snapshot_hash != manifest.snapshot_hash {
            return Err(CellError::Store(format!(
                "replica hash mismatch for {cell}"
            )));
        }
        manifest.replicas.insert(host.into(), snapshot_hash);
        let snapshot = manifest.clone();
        self.persist()?;
        Ok(snapshot)
    }

    pub fn quorum(&self, cell: &str) -> Result<bool, CellError> {
        let manifest = self
            .manifests
            .get(cell)
            .ok_or_else(|| CellError::NotFound(format!("replication owner for {cell}")))?;
        let distinct: HashSet<&String> = manifest.replicas.keys().collect();
        Ok(distinct.len() + 1 >= manifest.quorum)
    }

    pub fn set_quorum(&mut self, cell: &str, quorum: usize) -> Result<ReplicaManifest, CellError> {
        if quorum == 0 {
            return Err(CellError::Other("replication quorum cannot be zero".into()));
        }
        let manifest = self
            .manifests
            .get_mut(cell)
            .ok_or_else(|| CellError::NotFound(format!("replication owner for {cell}")))?;
        manifest.quorum = quorum;
        let snapshot = manifest.clone();
        self.persist()?;
        Ok(snapshot)
    }

    pub fn get(&self, cell: &str) -> Option<ReplicaManifest> {
        self.manifests.get(cell).cloned()
    }

    fn persist(&self) -> Result<(), CellError> {
        let mut values: Vec<&ReplicaManifest> = self.manifests.values().collect();
        values.sort_by(|a, b| a.cell.cmp(&b.cell));
        let data = serde_json::to_vec_pretty(&values)
            .map_err(|e| CellError::Store(format!("replication ledger encode failed: {e}")))?;
        let tmp = self.path.with_extension("json.tmp");
        fs::write(&tmp, &data)?;
        fs::File::open(&tmp)?.sync_all()?;
        fs::rename(&tmp, &self.path)?;
        if let Some(parent) = self.path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::File::open(parent)?.sync_all()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ownership_generation_and_quorum_are_durable() {
        let path = std::env::temp_dir().join(format!(
            "sp-replication-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut ledger = ReplicationLedger::open(&path).unwrap();
        let hash = "c".repeat(64);
        ledger.set_owner("counter", "host-a", &hash).unwrap();
        ledger.set_quorum("counter", 3).unwrap();
        assert!(!ledger.quorum("counter").unwrap());
        ledger.ack_replica("counter", "host-b", &hash).unwrap();
        ledger.ack_replica("counter", "host-c", &hash).unwrap();
        assert!(ledger.quorum("counter").unwrap());
        assert_eq!(
            ReplicationLedger::open(&path)
                .unwrap()
                .get("counter")
                .unwrap()
                .generation,
            1
        );
    }
}
