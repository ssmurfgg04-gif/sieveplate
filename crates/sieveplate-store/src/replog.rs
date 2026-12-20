//! Leader election + replicated log over a consensus bucket
//! ([`crate::quorum::QuorumStore`]).
//!
//! * **Ballots** are lease incarnations ([`LeaseManager`]): each new holder
//!   of `lease/log-<name>` gets a strictly higher number, decided through
//!   the bucket's per-key consensus, so two leaders never share a ballot.
//! * **Entries** live at `log/<name>/e/<index>`, one consensus register per
//!   index, written with `IfAbsent`. An index can therefore be decided
//!   exactly once, by exactly one leader: *no two leaders ever commit the
//!   same index, and no divergent entry can exist to survive.* An entry is
//!   committed when its `put` returned (a majority of backends accepted it).
//! * **Recovery before append.** A new leader scans from its tail hint to
//!   the first absent index (linearizable reads: each index is answered by
//!   a majority) and commits a *barrier* entry carrying its ballot there.
//!   Every earlier index is filled, and a leader writes strictly
//!   sequentially (index i+1 only after it committed i), so once the
//!   barrier is committed no lower-ballot leader can commit anything: its
//!   next index is already taken and its `IfAbsent` fails (`Deposed`).
//!   Ballots along the log are therefore non-decreasing.
//! * **Leases are for liveness only** (one active appender at a time).
//!   Safety does not use clocks: a paused or partitioned old leader that
//!   still believes in its lease is fenced by the barrier, not by time.
//! * A write whose outcome is unknown (`Unavailable`) poisons the leader
//!   handle; [`QuorumLog::reestablish`] re-scans (finding the entry if it
//!   was decided) before further appends.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::fencing::{FenceError, Held, LeaseConfig, LeaseManager};
use crate::objstore::{ObjError, ObjectStore, PutCond};

const MAGIC: &[u8; 4] = b"QLE1";

/// One committed log entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    /// Ballot (lease incarnation) of the leader that wrote it.
    pub ballot: u64,
    pub leader: String,
    /// A leader's recovery barrier (no payload).
    pub barrier: bool,
    pub data: Vec<u8>,
}

impl LogEntry {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(16 + self.leader.len() + self.data.len());
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&self.ballot.to_le_bytes());
        out.push(self.barrier as u8);
        out.extend_from_slice(&(self.leader.len() as u16).to_le_bytes());
        out.extend_from_slice(self.leader.as_bytes());
        out.extend_from_slice(&self.data);
        out
    }

    pub fn decode(b: &[u8]) -> Result<Self, LogError> {
        let bad = || LogError::Corrupt;
        if b.len() < 15 || &b[..4] != MAGIC {
            return Err(bad());
        }
        let ballot = u64::from_le_bytes(b[4..12].try_into().unwrap());
        let barrier = b[12] != 0;
        let n = u16::from_le_bytes(b[13..15].try_into().unwrap()) as usize;
        if b.len() < 15 + n {
            return Err(bad());
        }
        let leader = String::from_utf8(b[15..15 + n].to_vec()).map_err(|_| bad())?;
        Ok(Self {
            ballot,
            leader,
            barrier,
            data: b[15 + n..].to_vec(),
        })
    }
}

/// Log errors.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LogError {
    #[error("not the leader (lease not valid, or handle poisoned by an unknown outcome)")]
    NotLeader,
    #[error("deposed: index {index} was committed by ballot {by_ballot}")]
    Deposed { index: u64, by_ballot: u64 },
    #[error("bucket unavailable (write NOT acknowledged; outcome may be unknown): {0}")]
    Unavailable(String),
    #[error("corrupt log entry")]
    Corrupt,
    #[error("lease: {0}")]
    Lease(String),
}

impl From<FenceError> for LogError {
    fn from(e: FenceError) -> Self {
        match e {
            FenceError::Obj(o) => LogError::Unavailable(o.to_string()),
            o => LogError::Lease(o.to_string()),
        }
    }
}

/// A leader's handle.
#[derive(Debug, Clone)]
pub struct LogLeader {
    pub ballot: u64,
    next: u64,
    held: Held,
    poisoned: bool,
    /// When false, `append` skips the lease-validity check (used by fault
    /// tests to model a paused leader that wrongly believes it still
    /// leads; safety must not depend on the lease).
    pub check_lease: bool,
}

impl LogLeader {
    /// Next index this leader will write.
    pub fn next_index(&self) -> u64 {
        self.next
    }
    pub fn held(&self) -> &Held {
        &self.held
    }
}

/// A named replicated log.
pub struct QuorumLog {
    store: Arc<dyn ObjectStore>,
    name: String,
    leases: LeaseManager,
    /// Every index below this is known committed (local hint only).
    tail_hint: AtomicU64,
}

impl QuorumLog {
    pub fn new(store: Arc<dyn ObjectStore>, name: &str, holder: &str, cfg: LeaseConfig) -> Self {
        Self {
            leases: LeaseManager::new(store.clone(), holder, cfg),
            store,
            name: name.to_string(),
            tail_hint: AtomicU64::new(0),
        }
    }

    pub fn leases(&self) -> &LeaseManager {
        &self.leases
    }

    fn lease_id(&self) -> String {
        format!("log-{}", self.name)
    }

    fn key(&self, idx: u64) -> String {
        format!("log/{}/e/{idx:020}", self.name)
    }

    /// Linearizable read of one index.
    pub fn read(&self, idx: u64) -> Result<Option<LogEntry>, LogError> {
        match self
            .store
            .get(&self.key(idx))
            .map_err(|e| LogError::Unavailable(e.to_string()))?
        {
            None => Ok(None),
            Some((b, _)) => LogEntry::decode(&b).map(Some),
        }
    }

    /// Committed entries from `from` up to the first absent index.
    pub fn scan(&self, from: u64) -> Result<Vec<(u64, LogEntry)>, LogError> {
        let mut out = Vec::new();
        let mut i = from;
        while let Some(e) = self.read(i)? {
            out.push((i, e));
            i += 1;
        }
        self.tail_hint.fetch_max(i, Ordering::SeqCst);
        Ok(out)
    }

    /// Every committed entry.
    pub fn entries(&self) -> Result<Vec<(u64, LogEntry)>, LogError> {
        self.scan(0)
    }

    /// Become leader: claim the lease (blocking up to `timeout`), recover
    /// the log from a majority and commit a barrier at the first free index.
    pub fn elect(&self, timeout: Duration) -> Result<LogLeader, LogError> {
        let held = self.leases.claim_blocking(&self.lease_id(), timeout)?;
        let mut l = LogLeader {
            ballot: held.incarnation,
            next: 0,
            held,
            poisoned: true,
            check_lease: true,
        };
        self.reestablish(&mut l)?;
        Ok(l)
    }

    /// Recover (scan to the first absent index) and commit a barrier there.
    pub fn reestablish(&self, l: &mut LogLeader) -> Result<(), LogError> {
        // A fresh leader's ballot exceeds every ballot in the log (lease
        // incarnations only grow), so it may start at the tail hint. A
        // leader re-establishing after an unknown outcome scans from its own
        // next index and steps down on any higher ballot.
        let mut i = if l.next == 0 {
            self.tail_hint.load(Ordering::SeqCst)
        } else {
            l.next
        };
        loop {
            while let Some(e) = self.read(i)? {
                if e.ballot > l.ballot {
                    l.poisoned = true;
                    return Err(LogError::Deposed {
                        index: i,
                        by_ballot: e.ballot,
                    });
                }
                i += 1;
            }
            let barrier = LogEntry {
                ballot: l.ballot,
                leader: self.leases.holder().to_string(),
                barrier: true,
                data: Vec::new(),
            };
            match self
                .store
                .put(&self.key(i), &barrier.encode(), PutCond::IfAbsent)
            {
                Ok(_) => {
                    l.next = i + 1;
                    l.poisoned = false;
                    self.tail_hint.fetch_max(i + 1, Ordering::SeqCst);
                    return Ok(());
                }
                Err(ObjError::PreconditionFailed) => {
                    // Someone (an old leader finishing, or a rival) took it.
                    if let Some(e) = self.read(i)? {
                        if e.ballot > l.ballot {
                            return Err(LogError::Deposed {
                                index: i,
                                by_ballot: e.ballot,
                            });
                        }
                    }
                    i += 1;
                }
                Err(e) => return Err(LogError::Unavailable(e.to_string())),
            }
        }
    }

    /// Append one entry; returns its committed index. Ack = this returned
    /// `Ok` (a majority of backends hold it).
    pub fn append(&self, l: &mut LogLeader, data: &[u8]) -> Result<u64, LogError> {
        if l.poisoned || (l.check_lease && !l.held.is_valid()) {
            return Err(LogError::NotLeader);
        }
        let idx = l.next;
        let e = LogEntry {
            ballot: l.ballot,
            leader: self.leases.holder().to_string(),
            barrier: false,
            data: data.to_vec(),
        };
        match self
            .store
            .put(&self.key(idx), &e.encode(), PutCond::IfAbsent)
        {
            Ok(_) => {
                l.next = idx + 1;
                self.tail_hint.fetch_max(idx + 1, Ordering::SeqCst);
                Ok(idx)
            }
            Err(ObjError::PreconditionFailed) => {
                l.poisoned = true;
                let by_ballot = self.read(idx).ok().flatten().map(|e| e.ballot).unwrap_or(0);
                Err(LogError::Deposed {
                    index: idx,
                    by_ballot,
                })
            }
            Err(e) => {
                l.poisoned = true;
                Err(LogError::Unavailable(e.to_string()))
            }
        }
    }

    /// Renew the leader's lease.
    pub fn renew(&self, l: &mut LogLeader) -> Result<(), LogError> {
        l.held = self.leases.renew(&l.held)?;
        Ok(())
    }

    /// Step down voluntarily (the next leader skips the loss hold).
    pub fn resign(&self, l: LogLeader) -> Result<(), LogError> {
        self.leases.release(&l.held)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entry_roundtrip() {
        let e = LogEntry {
            ballot: 42,
            leader: "node-a".into(),
            barrier: false,
            data: b"hello".to_vec(),
        };
        assert_eq!(LogEntry::decode(&e.encode()).unwrap(), e);
        assert!(LogEntry::decode(b"QLE1").is_err());
    }
}
