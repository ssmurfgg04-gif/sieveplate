//! Event log per-shard sync state, write/fsync failure poisoning and the host-wide fsync coordinator (split out of `eventlog.rs`, review N6).

use super::*;

// ---------------------------------------------------------------------
// Host-wide fsync coordinator (cross-shard group commit)
//
// `flush()` no longer fdatasyncs on the writer thread. It waits until its
// shard's writer has written everything enqueued before the call (a
// barrier) and then submits a sync request to ONE coordinator thread per
// log. The coordinator takes the first request, drains every other request
// already queued (from any vat), and runs ONE round: each distinct shard
// that was written since its last sync is fdatasynced — in parallel when
// there are several — and then every waiter of the round is answered.
// Requests arriving while a round runs form the next round, so N vats
// committing concurrently share rounds instead of queueing N separate
// fsyncs behind one writer.

pub(crate) struct ShardSync {
    /// Active segment fd (a dup of the writer's) plus the written/synced
    /// high-water marks; the fd is replaced on rotation (the sealed
    /// segment was already fdatasynced by the rotation itself).
    pub(super) state: parking_lot::Mutex<SyncState>,
    /// Set by the writer after each write, cleared by the coordinator just
    /// before it syncs (rounds are sequential, so a cleared flag means a
    /// completed sync covers everything written before the clear).
    pub(super) dirty: AtomicBool,
    /// Serializes every write to the shard's active file with poisoning
    /// (which truncates that file): a write can never land after the
    /// truncation of a failed shard.
    pub(super) io: parking_lot::Mutex<()>,
    /// Fast-path flag for `failure` (checked on every append/flush).
    pub(super) failed: AtomicBool,
    /// The first write or fsync error of this shard. Once set it is never
    /// cleared: every later append/flush on the shard returns it, and the
    /// log must be reopened (which replays and repairs the files). After a
    /// failed write the writer's chain head and segment size no longer
    /// match the file, and after a failed fsync Linux may have dropped the
    /// dirty pages and marked them clean, so a retried fsync could report
    /// lost data as durable ("fsyncgate"). Neither is recoverable in place.
    pub(super) failure: parking_lot::Mutex<Option<(ErrorKind, String)>>,
    /// Test knobs (see [`EventLog::inject_write_faults`] and
    /// [`EventLog::inject_sync_faults`]): fail the next N writes / fsyncs.
    pub(super) fault_writes: AtomicU64,
    pub(super) fault_syncs: AtomicU64,
}

/// A position in a shard: `(segment index, byte length of that segment)`.
pub(super) type Mark = (u64, u64);

pub(super) struct SyncState {
    pub(super) file: Arc<fs::File>,
    /// Bytes handed to the OS (published by the writer after each write).
    pub(super) written: Mark,
    /// Bytes known durable: covered by a successful fdatasync. Never
    /// moves backwards; a failed shard is truncated back to it.
    pub(super) synced: Mark,
}

impl ShardSync {
    pub(super) fn new(file: Arc<fs::File>, at: Mark) -> ShardSync {
        ShardSync {
            state: parking_lot::Mutex::new(SyncState {
                file,
                written: at,
                synced: at,
            }),
            dirty: AtomicBool::new(false),
            io: parking_lot::Mutex::new(()),
            failed: AtomicBool::new(false),
            failure: parking_lot::Mutex::new(None),
            fault_writes: AtomicU64::new(0),
            fault_syncs: AtomicU64::new(0),
        }
    }

    pub(super) fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    /// The stored failure as a fresh error (never cleared once set).
    pub(super) fn failure_error(&self) -> Option<StoreError> {
        if !self.is_failed() {
            return None;
        }
        let f = self.failure.lock();
        let (kind, msg) = f.as_ref()?;
        Some(StoreError::Io(io::Error::new(
            *kind,
            format!(
                "event log shard failed earlier and accepts no more writes \
                 (reopen the log to recover): {msg}"
            ),
        )))
    }

    /// Advance the synced mark to `m` (never backwards).
    pub(super) fn mark_synced(&self, m: Mark) {
        let mut st = self.state.lock();
        if m > st.synced {
            st.synced = m;
        }
    }

    /// Consume one injected fsync fault, if any are armed.
    pub(super) fn take_sync_fault(&self) -> bool {
        crate::failpoint::take_one(&self.fault_syncs)
    }

    /// Mark the shard failed (first error wins) and cut its active
    /// segment back to the last durable byte, so nothing that was never
    /// acknowledged (a torn record, records of a failed turn whose fsync
    /// failed but whose pages the page cache still serves) survives into
    /// the next open. Caller must NOT hold `io` or `state`.
    pub(super) fn poison(&self, kind: ErrorKind, msg: String) {
        let _io = self.io.lock();
        {
            let mut f = self.failure.lock();
            if f.is_none() {
                *f = Some((kind, msg.clone()));
            }
        }
        self.failed.store(true, Ordering::Release);
        let st = self.state.lock();
        // `synced` and `written` are always in the same (active) segment:
        // rotation moves both to the new segment once the sealed one is
        // fdatasynced.
        let target = if st.synced.0 == st.written.0 {
            st.synced.1
        } else {
            0
        };
        match st.file.set_len(target) {
            Ok(()) => {
                let _ = st.file.sync_all();
            }
            Err(e) => eprintln!(
                "eventlog: could not truncate failed shard to its last durable \
                 offset {target}: {e} (recovery will repair the tail on reopen)"
            ),
        }
        eprintln!(
            "eventlog: shard failed ({kind:?}: {msg}); truncated segment {} to its \
             last durable offset {target}; further appends and flushes return this error",
            st.written.0
        );
    }
}

pub(super) struct SyncReq {
    pub(super) shards: Vec<Arc<ShardSync>>,
    pub(super) reply: mpsc::Sender<Result<(), (ErrorKind, String)>>,
    /// `flush_async`: the coordinator must barrier the writer first (the
    /// caller did not wait for its appends to be written).
    pub(super) barrier: Option<mpsc::SyncSender<Msg>>,
}

#[derive(Default)]
pub(super) struct CoordStats {
    pub(super) rounds: AtomicU64,
    pub(super) requests: AtomicU64,
    pub(super) files_synced: AtomicU64,
    /// Test knob: pause before draining each round (simulates a slow
    /// device so batching is deterministic in tests).
    pub(super) delay_us: AtomicU64,
    /// Held for the duration of every round (coordinator or inline).
    pub(super) round: parking_lot::Mutex<()>,
}

/// Counters of the host-wide fsync coordinator (see [`EventLog::fsync_stats`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FsyncStats {
    /// Coordinator rounds run.
    pub rounds: u64,
    /// `flush()` requests answered.
    pub requests: u64,
    /// fdatasync calls issued (one per dirty shard per round).
    pub files_synced: u64,
}

/// fdatasync every dirty shard of `uniq` (clearing its dirty flag first),
/// concurrently when more than one is dirty: concurrent syncs of different
/// files share one journal commit. Returns how many were synced and the
/// per-shard (index into `uniq`) results. The caller holds the round lock.
pub(super) fn sync_shards(uniq: &[Arc<ShardSync>]) -> (usize, Vec<(usize, io::Result<()>)>) {
    // Capture each dirty shard's fd and written mark together AFTER
    // clearing its dirty flag: everything up to the mark was handed to
    // the OS before the mark was published, so a successful fdatasync of
    // that fd covers it.
    let todo: Vec<(usize, Arc<fs::File>, Mark)> = uniq
        .iter()
        .enumerate()
        .filter(|(_, s)| !s.is_failed() && s.dirty.swap(false, Ordering::AcqRel))
        .map(|(i, s)| {
            let st = s.state.lock();
            (i, Arc::clone(&st.file), st.written)
        })
        .collect();
    let one = |i: usize, f: &fs::File| -> io::Result<()> {
        if uniq[i].take_sync_fault() {
            return Err(io::Error::other("injected fsync fault"));
        }
        f.sync_data()
    };
    let results: Vec<(usize, io::Result<()>)> = if todo.len() <= 1 {
        todo.iter().map(|(i, f, _)| (*i, one(*i, f))).collect()
    } else {
        std::thread::scope(|sc| {
            let hs: Vec<_> = todo
                .iter()
                .map(|(i, f, _)| (*i, sc.spawn(move || one(*i, f))))
                .collect();
            hs.into_iter()
                .map(|(i, h)| {
                    (
                        i,
                        h.join()
                            .unwrap_or_else(|_| Err(io::Error::other("fdatasync thread panicked"))),
                    )
                })
                .collect()
        })
    };
    // Successful syncs advance the durable mark; a failed fdatasync is
    // never retried (I1, "fsyncgate"): the shard is poisoned and cut
    // back to what the last successful sync covered.
    for (i, r) in &results {
        let (_, _, mark) = todo.iter().find(|(j, _, _)| j == i).expect("synced shard");
        match r {
            Ok(()) => uniq[*i].mark_synced(*mark),
            Err(e) => uniq[*i].poison(e.kind(), format!("fdatasync failed: {e}")),
        }
    }
    (todo.len(), results)
}

/// The first stored failure among `shards`, if any.
pub(super) fn first_failure(shards: &[Arc<ShardSync>]) -> Option<StoreError> {
    shards.iter().find_map(|s| s.failure_error())
}

pub(super) fn run_coordinator(rx: mpsc::Receiver<SyncReq>, stats: Arc<CoordStats>) {
    while let Ok(first) = rx.recv() {
        let _round = stats.round.lock();
        let d = stats.delay_us.load(Ordering::Relaxed);
        if d > 0 {
            std::thread::sleep(std::time::Duration::from_micros(d));
        }
        let mut reqs = vec![first];
        while let Ok(r) = rx.try_recv() {
            reqs.push(r);
        }
        // async requests: one writer barrier covers all of them
        if let Some(wtx) = reqs.iter().find_map(|r| r.barrier.clone()) {
            let (btx, brx) = mpsc::channel();
            if wtx.send(Msg::Barrier(btx)).is_ok() {
                let _ = brx.recv();
            }
        }
        let mut uniq: Vec<Arc<ShardSync>> = Vec::new();
        for r in &reqs {
            for s in &r.shards {
                if !uniq.iter().any(|u| Arc::ptr_eq(u, s)) {
                    uniq.push(Arc::clone(s));
                }
            }
        }
        let (todo, results) = sync_shards(&uniq);
        let mut failed: Vec<(usize, (ErrorKind, String))> = Vec::new();
        for (i, r) in results {
            if let Err(e) = r {
                eprintln!("eventlog: fdatasync failed in coordinator round: {e}");
                // Poisoned in `sync_shards`; NOT retried (I1).
                failed.push((i, (e.kind(), e.to_string())));
            }
        }
        // A shard that failed before or during this round (a failed write
        // on the writer thread, an earlier failed sync) fails every
        // request that covers it.
        for (i, s) in uniq.iter().enumerate() {
            if !failed.iter().any(|(j, _)| *j == i) {
                if let Some(StoreError::Io(e)) = s.failure_error() {
                    failed.push((i, (e.kind(), e.to_string())));
                }
            }
        }
        stats.rounds.fetch_add(1, Ordering::Relaxed);
        stats
            .requests
            .fetch_add(reqs.len() as u64, Ordering::Relaxed);
        stats.files_synced.fetch_add(todo as u64, Ordering::Relaxed);
        for r in reqs {
            let err = r.shards.iter().find_map(|s| {
                let i = uniq.iter().position(|u| Arc::ptr_eq(u, s))?;
                failed.iter().find(|(j, _)| *j == i).map(|(_, e)| e.clone())
            });
            let _ = r.reply.send(match err {
                Some(e) => Err(e),
                None => Ok(()),
            });
        }
    }
}

/// Exclusive maintenance lock on an event log (see
/// [`EventLog::lock_exclusive`]). Released on drop.
#[derive(Debug)]
pub struct LogGuard {
    pub(super) _file: Option<fs::File>,
}

impl Drop for LogGuard {
    fn drop(&mut self) {
        // Explicit release: see `EventLog::lock_file` (fork safety).
        if let Some(f) = &self._file {
            let _ = f.unlock();
        }
    }
}

/// Verify hashes and the chain over `records` (anchored at the first
/// record's `prev`, as after compaction). Returns the record count.
pub(super) fn verify_records(records: &[EventRecord]) -> Result<u64, StoreError> {
    let mut head: Option<&str> = None;
    for rec in records {
        if !record_hash_ok(rec) {
            return Err(StoreError::Corrupt {
                seq: rec.seq,
                why: "record hash mismatch".into(),
            });
        }
        if let Some(h) = head {
            if rec.prev != h {
                return Err(StoreError::Corrupt {
                    seq: rec.seq,
                    why: "chain broken".into(),
                });
            }
        }
        head = Some(rec.hash.as_str());
    }
    Ok(records.len() as u64)
}
