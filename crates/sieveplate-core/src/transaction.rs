//! Coordinated transactions spanning multiple cells.
//!
//! This module provides durable two-phase prepare/commit/abort semantics.
//! It deliberately separates transaction coordination from cell state mutation:
//! participants must publish immutable rollback snapshots and remain able to
//! apply prepare, commit and abort decisions from the coordinator journal.
//!
//! The ledger is one JSON array of transactions. A change adds the
//! transaction again, in its new state, at the end of the array, so a save
//! costs the same whatever the ledger holds; the last entry of a transaction
//! counts. Versions up to 1.0.0, which wrote the whole array each time, read
//! it the same way. Entries that no longer count are dropped when a ledger
//! with many of them is opened.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::io::{Seek, SeekFrom, Write};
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
    /// Transaction by idempotency key.
    by_key: HashMap<String, String>,
    /// Where the next entry goes. `None`: write the whole ledger instead
    /// (there is none yet, or the last save failed and may have left
    /// anything after the entries that count).
    tail: Option<Tail>,
}

/// The open ledger, and where the array's closing [`END`] starts.
struct Tail {
    file: fs::File,
    end: u64,
}

/// How a ledger ends.
const END: &[u8] = b"\n]";
/// Entries that no longer count, before a ledger is rewritten on opening
/// (if they are also more than those that do).
const STALE_ENTRIES: usize = 1024;

/// The entries of a ledger in order, and how many bytes of `text` they
/// take. A save that was cut off leaves the last line unfinished: that one
/// was never acknowledged and is left out. Anything else unreadable is an
/// error.
fn read_entries(text: &[u8]) -> Result<(Vec<Transaction>, usize), String> {
    let mut at = text.iter().position(|b| !b.is_ascii_whitespace());
    at = at.filter(|&i| text[i] == b'[').map(|i| i + 1);
    let Some(mut at) = at else {
        return Err("not a list of transactions".into());
    };
    let mut entries = Vec::new();
    loop {
        // Between entries: white space and one comma. `]` ends the list.
        let next = text[at..]
            .iter()
            .position(|b| !b.is_ascii_whitespace() && (*b != b',' || entries.is_empty()));
        let Some(next) = next.map(|n| at + n).filter(|&n| text[n] != b']') else {
            return Ok((entries, at));
        };
        let mut read = serde_json::Deserializer::from_slice(&text[next..]).into_iter();
        match read.next() {
            Some(Ok(tx)) => {
                entries.push(tx);
                at = next + read.byte_offset();
            }
            // Entries are saved one at a time, each on a line of its own, so
            // only the last line can be an unfinished one.
            Some(Err(e)) if several_lines(&text[next..]) => {
                return Err(format!("entry {}: {e}", entries.len() + 1));
            }
            Some(Err(_)) | None => return Ok((entries, at)),
        }
    }
}

/// Is there more than one line before the ledger's end?
fn several_lines(text: &[u8]) -> bool {
    let text = text.trim_ascii_end();
    let text = text.strip_suffix(END).unwrap_or(text);
    text.trim_ascii_end().contains(&b'\n')
}

impl TransactionCoordinator {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, CellError> {
        let ledger = path.as_ref().to_path_buf();
        if let Some(parent) = ledger.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let mut coordinator = Self {
            ledger,
            transactions: HashMap::new(),
            by_key: HashMap::new(),
            tail: None,
        };
        if coordinator.ledger.exists() {
            let text = fs::read(&coordinator.ledger)?;
            let (entries, len) = read_entries(&text)
                .map_err(|e| CellError::Store(format!("transaction ledger decode failed: {e}")))?;
            let stale = entries.len();
            for tx in entries {
                coordinator.remember(tx);
            }
            let stale = stale - coordinator.transactions.len();
            let tidy = stale < STALE_ENTRIES.max(coordinator.transactions.len());
            // Go on behind the last entry, if the file ends as we end it.
            if tidy && len > 1 && text[len..] == *END {
                let file = fs::OpenOptions::new().write(true).open(&coordinator.ledger);
                coordinator.tail = file.ok().map(|file| Tail {
                    file,
                    end: len as u64,
                });
            }
        }
        Ok(coordinator)
    }

    fn remember(&mut self, tx: Transaction) -> Option<Transaction> {
        self.by_key
            .insert(tx.idempotency_key.clone(), tx.id.clone());
        self.transactions.insert(tx.id.clone(), tx)
    }

    pub fn begin(
        &mut self,
        idempotency_key: impl Into<String>,
        participants: Vec<TransactionParticipant>,
    ) -> Result<Transaction, CellError> {
        let idempotency_key = idempotency_key.into();
        if let Some(existing) = self
            .by_key
            .get(&idempotency_key)
            .and_then(|id| self.get(id))
        {
            return Ok(existing);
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
        let mut stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        // (Some clocks only count in microseconds.)
        while self.transactions.contains_key(&format!("tx-{stamp}")) {
            stamp += 1;
        }
        let tx = Transaction {
            id: format!("tx-{stamp}"),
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

    /// Every participant has answered that it is prepared: commit, in one
    /// save. The same as [`Self::prepare`] and [`Self::commit`]; a crash
    /// between those two aborts, as one before this does.
    pub fn commit_prepared(&mut self, id: &str, epoch: u64) -> Result<Transaction, CellError> {
        let mut tx = self.require(id)?;
        if tx.phase != TransactionPhase::Preparing {
            return self.commit(id, epoch);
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
    /// After an error the disk may hold either state (a failed fsync does
    /// not say). That is safe: nobody has been told of the change, and the
    /// next save, of a retry or of any other transaction, writes the whole
    /// ledger into a new file and settles it.
    fn save(&mut self, tx: Transaction) -> Result<Transaction, CellError> {
        // Not to be trusted any more unless this save works.
        let tail = self.tail.take();
        self.tail = Some(match tail {
            Some(tail) => self.append(tail, &tx)?,
            None => self.rewrite(&tx)?,
        });
        self.remember(tx.clone());
        Ok(tx)
    }

    fn append(&self, mut tail: Tail, tx: &Transaction) -> Result<Tail, CellError> {
        self.check_disk()?;
        let mut entry = b",\n".to_vec();
        encode(&mut entry, tx)?;
        let end = tail.end + entry.len() as u64;
        entry.extend_from_slice(END);
        tail.file.seek(SeekFrom::Start(tail.end))?;
        tail.file.write_all(&entry)?;
        tail.file.sync_data()?;
        tail.end = end;
        Ok(tail)
    }

    /// Write a new ledger: every transaction once, in its latest state, and
    /// `tx` as the last.
    fn rewrite(&self, tx: &Transaction) -> Result<Tail, CellError> {
        self.check_disk()?;
        let mut others: Vec<&Transaction> = self.transactions.values().collect();
        others.retain(|t| t.id != tx.id);
        others.sort_by(|a, b| a.id.cmp(&b.id));
        let mut data = b"[".to_vec();
        for tx in others {
            data.push(b'\n');
            encode(&mut data, tx)?;
            data.push(b',');
        }
        data.push(b'\n');
        encode(&mut data, tx)?;
        let end = data.len() as u64;
        data.extend_from_slice(END);
        let tmp = self.ledger.with_extension("json.tmp");
        let mut file = fs::File::create(&tmp)?;
        file.write_all(&data)?;
        file.sync_all()?;
        fs::rename(&tmp, &self.ledger)?;
        if let Some(parent) = self.ledger.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::File::open(parent)?.sync_all()?;
        }
        Ok(Tail { file, end })
    }

    /// Fault injection for tests: failpoint `ledger:<path of the ledger>`.
    fn check_disk(&self) -> Result<(), CellError> {
        sieveplate_store::failpoint::check(&format!("ledger:{}", self.ledger.display()))
            .map_err(CellError::Store)
    }
}

fn encode(out: &mut Vec<u8>, tx: &Transaction) -> Result<(), CellError> {
    serde_json::to_writer(out, tx)
        .map_err(|e| CellError::Store(format!("transaction ledger encode failed: {e}")))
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
        use sieveplate_store::failpoint;
        let name = format!("ledger:{}", path.display());
        failpoint::arm(&name, failpoint::FailAction::Always);
    }

    fn heal(path: &Path) {
        sieveplate_store::failpoint::disarm(&format!("ledger:{}", path.display()));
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

    /// What versions up to 1.0.0 make of a ledger.
    fn read_by_1_0_0(path: &Path) -> HashMap<String, Transaction> {
        let text = fs::read_to_string(path).unwrap();
        serde_json::from_str::<Vec<Transaction>>(&text)
            .unwrap()
            .into_iter()
            .map(|tx| (tx.id.clone(), tx))
            .collect()
    }

    /// Every phase is there after a restart, for this version and the last,
    /// however the ledger was written.
    #[test]
    fn a_ledger_reads_the_same_in_both_versions() {
        let (path, mut c, first) = prepared("both");
        for round in 0..3 {
            for i in 0..5 {
                let key = format!("k-{round}-{i}");
                let tx = c.begin(key.clone(), vec![participant()]).unwrap();
                match i {
                    0 => {}
                    1 => drop(c.prepare(&tx.id).unwrap()),
                    2 => drop(c.abort(&tx.id).unwrap()),
                    3 => drop(c.commit_prepared(&tx.id, 3).unwrap()),
                    _ => {
                        c.prepare(&tx.id).unwrap();
                        c.commit(&tx.id, 4).unwrap();
                    }
                }
                assert_eq!(c.begin(key, vec![]).unwrap().id, tx.id);
            }
            let old = read_by_1_0_0(&path);
            assert_eq!(old.len(), c.transactions.len());
            if round == 1 {
                // As the last version writes it.
                let mut all: Vec<_> = old.values().collect();
                all.sort_by(|a, b| a.id.cmp(&b.id));
                fs::write(&path, serde_json::to_vec_pretty(&all).unwrap()).unwrap();
            }
            let again = TransactionCoordinator::open(&path).unwrap();
            for (id, tx) in &c.transactions {
                assert_eq!(old[id].phase, tx.phase);
                assert_eq!(again.get(id).unwrap().phase, tx.phase);
                assert_eq!(again.get(id).unwrap().commit_epoch, tx.commit_epoch);
            }
            c = again;
        }
        assert_eq!(c.get(&first).unwrap().phase, TransactionPhase::Prepared);
    }

    /// Wherever a crash cuts the last save off, everything before it is
    /// there and the ledger goes on; damage before the last entry is an
    /// error, never a shorter ledger.
    #[test]
    fn a_save_that_was_cut_off_loses_only_itself() {
        let (path, mut c, id) = prepared("cut");
        let before = fs::read(&path).unwrap();
        c.commit(&id, 9).unwrap();
        let after = fs::read(&path).unwrap();
        assert!(after.starts_with(&before[..before.len() - END.len()]));
        for cut in before.len() - END.len()..after.len() {
            // Cut off, or the rest of it never written (zeros).
            let mut zeros = after[..cut].to_vec();
            zeros.resize(after.len(), 0);
            for text in [&after[..cut], &zeros] {
                fs::write(&path, text).unwrap();
                let mut c = TransactionCoordinator::open(&path).unwrap();
                let phase = c.get(&id).unwrap().phase;
                if cut < after.len() - END.len() {
                    assert_eq!(phase, TransactionPhase::Prepared, "cut at {cut}");
                } else {
                    assert_eq!(phase, TransactionPhase::Committed, "cut at {cut}");
                }
                let tx = c.begin("next", vec![participant()]).unwrap();
                let now = read_by_1_0_0(&path);
                assert_eq!((now[&id].phase, now.len()), (phase, 2));
                assert!(now.contains_key(&tx.id));
            }
        }
        // (Also in a ledger as 1.0.0 writes it.)
        let all: Vec<_> = read_by_1_0_0(&path).into_values().collect();
        for whole in [after, serde_json::to_vec_pretty(&all).unwrap()] {
            let mut damaged = whole.clone();
            damaged[20] = 0;
            fs::write(&path, &damaged).unwrap();
            assert!(TransactionCoordinator::open(&path).is_err());
        }
        for not_a_ledger in [&b""[..], b"{}", b"xyz"] {
            fs::write(&path, not_a_ledger).unwrap();
            assert!(TransactionCoordinator::open(&path).is_err());
        }
        fs::write(&path, b"[]").unwrap();
        let mut c = TransactionCoordinator::open(&path).unwrap();
        c.begin("k", vec![participant()]).unwrap();
        assert_eq!(read_by_1_0_0(&path).len(), 1);
    }

    /// A save writes one entry, not the ledger; entries that no longer count
    /// go when the ledger is opened and next written.
    #[test]
    fn a_save_costs_one_entry() {
        let (path, mut c, _) = prepared("cost");
        let len = || fs::metadata(&path).unwrap().len();
        let (mut last, mut most) = (len(), 0);
        for i in 0..1500 {
            let tx = c.begin(format!("n{i}"), vec![participant()]).unwrap();
            most = most.max(len() - last);
            c.commit_prepared(&tx.id, 1).unwrap();
            last = len();
        }
        assert!(most < 400, "{most} bytes for one save");
        let mut c = TransactionCoordinator::open(&path).unwrap();
        c.begin("one more", vec![participant()]).unwrap();
        assert!(len() < last * 2 / 3, "{} of {last} bytes left", len());
        assert_eq!(read_by_1_0_0(&path).len(), 1502);
    }
}
