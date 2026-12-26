//! Coordinated transactions spanning multiple cells.
//!
//! This module provides durable two-phase prepare/commit/abort semantics.
//! It deliberately separates transaction coordination from cell state mutation:
//! participants must publish immutable rollback snapshots and remain able to
//! apply prepare, commit and abort decisions from the coordinator journal.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::error::CellError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransactionPhase {
    Preparing,
    Prepared,
    Committed,
    Aborted,
}

/// A coordinator's answer to a participant asking how a transaction ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxVerdict {
    Committed,
    Aborted,
    /// Still deciding (Preparing/Prepared): ask again later.
    Pending,
    /// No record. Under presumed abort the participant may undo.
    Unknown,
}

impl TxVerdict {
    pub fn as_str(self) -> &'static str {
        match self {
            TxVerdict::Committed => "committed",
            TxVerdict::Aborted => "aborted",
            TxVerdict::Pending => "pending",
            TxVerdict::Unknown => "unknown",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "committed" => TxVerdict::Committed,
            "aborted" => TxVerdict::Aborted,
            "pending" => TxVerdict::Pending,
            "unknown" => TxVerdict::Unknown,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransactionParticipant {
    pub port: String,
    pub rollback_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transaction {
    pub id: String,
    pub idempotency_key: String,
    pub participants: Vec<TransactionParticipant>,
    pub phase: TransactionPhase,
    pub prepare_epoch: u64,
    pub commit_epoch: Option<u64>,
}

pub struct TransactionCoordinator {
    ledger: PathBuf,
    transactions: HashMap<String, Transaction>,
}

impl TransactionCoordinator {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, CellError> {
        let ledger = path.as_ref().to_path_buf();
        if let Some(parent) = ledger.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let transactions = if ledger.exists() {
            let text = fs::read_to_string(&ledger)?;
            serde_json::from_str::<Vec<Transaction>>(&text)
                .map_err(|e| CellError::Store(format!("transaction ledger decode failed: {e}")))?
                .into_iter()
                .map(|tx| (tx.id.clone(), tx))
                .collect()
        } else {
            HashMap::new()
        };
        Ok(Self {
            ledger,
            transactions,
        })
    }

    pub fn begin(
        &mut self,
        idempotency_key: impl Into<String>,
        participants: Vec<TransactionParticipant>,
    ) -> Result<Transaction, CellError> {
        let idempotency_key = idempotency_key.into();
        if let Some(existing) = self
            .transactions
            .values()
            .find(|tx| tx.idempotency_key == idempotency_key)
        {
            return Ok(existing.clone());
        }
        if participants.is_empty() {
            return Err(CellError::Other(
                "transaction requires at least one participant".into(),
            ));
        }
        for participant in &participants {
            if participant.rollback_hash.len() != 64 {
                return Err(CellError::Store(format!(
                    "invalid rollback hash for {}",
                    participant.port
                )));
            }
        }
        let id = format!(
            "tx-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        );
        let tx = Transaction {
            id: id.clone(),
            idempotency_key,
            participants,
            phase: TransactionPhase::Preparing,
            prepare_epoch: 1,
            commit_epoch: None,
        };
        self.save(tx)
    }

    pub fn prepare(&mut self, id: &str) -> Result<Transaction, CellError> {
        let mut tx = self.require(id)?;
        match tx.phase {
            TransactionPhase::Preparing => tx.phase = TransactionPhase::Prepared,
            TransactionPhase::Prepared | TransactionPhase::Committed => return Ok(tx),
            TransactionPhase::Aborted => {
                return Err(CellError::Other(format!("transaction {id} was aborted")))
            }
        }
        self.save(tx)
    }

    pub fn commit(&mut self, id: &str, epoch: u64) -> Result<Transaction, CellError> {
        let mut tx = self.require(id)?;
        match tx.phase {
            TransactionPhase::Prepared => {}
            TransactionPhase::Committed => return Ok(tx),
            TransactionPhase::Preparing => {
                return Err(CellError::Other(format!(
                    "transaction {id} has not completed prepare"
                )))
            }
            TransactionPhase::Aborted => {
                return Err(CellError::Other(format!("transaction {id} was aborted")))
            }
        }
        tx.phase = TransactionPhase::Committed;
        tx.commit_epoch = Some(epoch);
        self.save(tx)
    }

    pub fn abort(&mut self, id: &str) -> Result<Transaction, CellError> {
        let mut tx = self.require(id)?;
        match tx.phase {
            TransactionPhase::Aborted => return Ok(tx),
            TransactionPhase::Committed => {
                return Err(CellError::Other(format!(
                    "transaction {id} is already committed"
                )))
            }
            TransactionPhase::Preparing | TransactionPhase::Prepared => {}
        }
        tx.phase = TransactionPhase::Aborted;
        self.save(tx)
    }

    pub fn get(&self, id: &str) -> Option<Transaction> {
        self.transactions.get(id).cloned()
    }

    pub fn recover(&mut self) -> Vec<Transaction> {
        self.transactions
            .values()
            .filter(|tx| {
                matches!(
                    tx.phase,
                    TransactionPhase::Preparing | TransactionPhase::Prepared
                )
            })
            .cloned()
            .collect()
    }

    fn require(&self, id: &str) -> Result<Transaction, CellError> {
        self.get(id)
            .ok_or_else(|| CellError::NotFound(format!("transaction {id}")))
    }

    /// Make `tx` the recorded state of its transaction: on disk first, and
    /// in memory only if that worked, so nothing is ever answered from a
    /// decision that a restart would not find.
    ///
    /// After an error the disk may hold either state (the last step, the
    /// directory's fsync, can fail with the new file in place). That is
    /// safe: nobody has been told of the change, and the next successful
    /// save, of a retry or of any other transaction, settles it.
    fn save(&mut self, tx: Transaction) -> Result<Transaction, CellError> {
        let before = self.transactions.insert(tx.id.clone(), tx.clone());
        if let Err(e) = self.persist() {
            match before {
                Some(old) => self.transactions.insert(old.id.clone(), old),
                None => self.transactions.remove(&tx.id),
            };
            return Err(e);
        }
        Ok(tx)
    }

    fn persist(&self) -> Result<(), CellError> {
        let mut values: Vec<&Transaction> = self.transactions.values().collect();
        values.sort_by(|a, b| a.id.cmp(&b.id));
        let data = serde_json::to_vec_pretty(&values)
            .map_err(|e| CellError::Store(format!("transaction ledger encode failed: {e}")))?;
        let tmp = self.ledger.with_extension("json.tmp");
        fs::write(&tmp, &data)?;
        fs::File::open(&tmp)?.sync_all()?;
        fs::rename(&tmp, &self.ledger)?;
        if let Some(parent) = self.ledger.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::File::open(parent)?.sync_all()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transaction_prepare_commit_and_idempotency() {
        let dir = std::env::temp_dir().join(format!(
            "sp-tx-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let mut coordinator = TransactionCoordinator::open(dir.join("transactions.json")).unwrap();
        let hash = "a".repeat(64);
        let tx = coordinator
            .begin(
                "purchase-1",
                vec![
                    TransactionParticipant {
                        port: "host/core/buyer".into(),
                        rollback_hash: hash.clone(),
                    },
                    TransactionParticipant {
                        port: "host/core/seller".into(),
                        rollback_hash: hash,
                    },
                ],
            )
            .unwrap();
        assert_eq!(
            coordinator.prepare(&tx.id).unwrap().phase,
            TransactionPhase::Prepared
        );
        assert_eq!(
            coordinator.commit(&tx.id, 7).unwrap().phase,
            TransactionPhase::Committed
        );
        assert_eq!(coordinator.begin("purchase-1", vec![]).unwrap().id, tx.id);
    }

    #[test]
    fn abort_is_recoverable_and_commit_of_abort_fails() {
        let path = std::env::temp_dir().join(format!(
            "sp-tx-abort-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut coordinator = TransactionCoordinator::open(path).unwrap();
        let tx = coordinator
            .begin(
                "abort-1",
                vec![TransactionParticipant {
                    port: "host/core/cell".into(),
                    rollback_hash: "b".repeat(64),
                }],
            )
            .unwrap();
        coordinator.abort(&tx.id).unwrap();
        assert!(coordinator.commit(&tx.id, 1).is_err());
    }

    /// A coordinator on a fresh ledger with one prepared transaction.
    fn prepared(name: &str) -> (PathBuf, TransactionCoordinator, String) {
        let dir = std::env::temp_dir().join(format!(
            "sp-tx-{name}-{}-{}",
            std::process::id(),
            crate::ids::next_id()
        ));
        let path = dir.join("transactions.json");
        let mut c = TransactionCoordinator::open(&path).unwrap();
        let tx = c.begin("k", vec![participant()]).unwrap();
        c.prepare(&tx.id).unwrap();
        (path, c, tx.id)
    }

    fn participant() -> TransactionParticipant {
        TransactionParticipant {
            port: "h/core/cell".into(),
            rollback_hash: "a".repeat(64),
        }
    }

    /// Make every write of the ledger fail until [`heal`].
    fn break_disk(path: &Path) {
        fs::create_dir(path.with_extension("json.tmp")).unwrap();
    }

    fn heal(path: &Path) {
        fs::remove_dir(path.with_extension("json.tmp")).unwrap();
    }

    /// A commit that is not on disk is no commit, however often it is asked.
    #[test]
    fn a_commit_that_cannot_be_saved_is_not_acknowledged_by_a_retry() {
        let (path, mut c, id) = prepared("commit");
        break_disk(&path);
        assert!(c.commit(&id, 1).is_err());
        assert!(c.commit(&id, 1).is_err(), "acknowledged without a save");
        assert_eq!(c.get(&id).unwrap().phase, TransactionPhase::Prepared);
        heal(&path);
        assert_eq!(c.commit(&id, 1).unwrap().phase, TransactionPhase::Committed);
        let again = TransactionCoordinator::open(&path).unwrap();
        assert_eq!(again.get(&id).unwrap().phase, TransactionPhase::Committed);
    }

    /// The same for the other three transitions.
    #[test]
    fn begin_prepare_and_abort_change_nothing_when_they_cannot_be_saved() {
        let (path, mut c, id) = prepared("others");
        let second = c.begin("k2", vec![participant()]).unwrap();
        break_disk(&path);
        assert!(c.begin("k3", vec![participant()]).is_err());
        assert!(c.begin("k3", vec![participant()]).is_err());
        assert!(c.prepare(&second.id).is_err());
        assert_eq!(
            c.get(&second.id).unwrap().phase,
            TransactionPhase::Preparing
        );
        assert!(c.abort(&id).is_err());
        assert_eq!(c.get(&id).unwrap().phase, TransactionPhase::Prepared);
        heal(&path);
        assert_eq!(c.abort(&id).unwrap().phase, TransactionPhase::Aborted);
        let again = TransactionCoordinator::open(&path).unwrap();
        assert_eq!(again.get(&id).unwrap().phase, TransactionPhase::Aborted);
    }
}
