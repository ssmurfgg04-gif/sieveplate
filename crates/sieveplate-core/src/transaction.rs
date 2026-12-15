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
        self.transactions.insert(id, tx.clone());
        self.persist()?;
        Ok(tx)
    }

    pub fn prepare(&mut self, id: &str) -> Result<Transaction, CellError> {
        let tx = self.get_mut(id)?;
        match tx.phase {
            TransactionPhase::Preparing => tx.phase = TransactionPhase::Prepared,
            TransactionPhase::Prepared | TransactionPhase::Committed => {}
            TransactionPhase::Aborted => {
                return Err(CellError::Other(format!("transaction {id} was aborted")))
            }
        }
        let snapshot = tx.clone();
        self.persist()?;
        Ok(snapshot)
    }

    pub fn commit(&mut self, id: &str, epoch: u64) -> Result<Transaction, CellError> {
        let tx = self.get_mut(id)?;
        match tx.phase {
            TransactionPhase::Prepared => {}
            TransactionPhase::Committed => return Ok(tx.clone()),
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
        let snapshot = tx.clone();
        self.persist()?;
        Ok(snapshot)
    }

    pub fn abort(&mut self, id: &str) -> Result<Transaction, CellError> {
        let tx = self.get_mut(id)?;
        if tx.phase == TransactionPhase::Committed {
            return Err(CellError::Other(format!(
                "transaction {id} is already committed"
            )));
        }
        tx.phase = TransactionPhase::Aborted;
        let snapshot = tx.clone();
        self.persist()?;
        Ok(snapshot)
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

    fn get_mut(&mut self, id: &str) -> Result<&mut Transaction, CellError> {
        self.transactions
            .get_mut(id)
            .ok_or_else(|| CellError::NotFound(format!("transaction {id}")))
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
}
