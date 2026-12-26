//! Making turns durable, many at a time.
//!
//! Every durable call hands its cell to the node's one [`Saver`] after the
//! turn ran, and waits. Whoever finds nobody saving starts the next batch
//! for everybody: the current state of every waiting cell is exported and
//! saved together. While a batch is on its way the next one collects, so
//! batches grow with the load and an idle node adds no delay.
//!
//! Where a batch has to arrive before its callers get their answers is
//! [`SaveAck`]: in the bucket, or on a second machine's disk (with the
//! bucket following a moment later).

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sieveplate_core::{CellError, Post};
use sieveplate_store::savelog::{Part, Save};
use sieveplate_store::session::{BoundLease, NodeSession, ReplicaChange};
use sieveplate_store::FenceError;
use tokio::sync::oneshot;

use crate::host::Host;
use crate::mail::{Ahead, Mail};
use crate::objtier::{cell_id, fence_err};
use crate::replica_net::ReplicaLink;

/// When a durable call is acknowledged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum SaveAck {
    /// Once the bucket confirmed the save. It survives the loss of every
    /// node.
    #[default]
    Bucket,
    /// Once a second node has the save on its disk; the bucket gets it
    /// [`SaveOptions::upload_every`] later. It survives the loss of either
    /// machine. If both are gone before the upload, the cells wait for one
    /// of them to return (see [`SaveOptions::replica_lost_after`]). With no
    /// second node to be had, saves are acknowledged by the bucket.
    SecondMachine,
}

/// How a [`crate::ClusterNode`] saves.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SaveOptions {
    pub ack: SaveAck,
    /// Take other nodes' saves on this address (`ip:port`). Needed on every
    /// node of a cluster that uses [`SaveAck::SecondMachine`].
    pub listen: Option<String>,
    /// The address other nodes reach that listener at (default: `listen`).
    pub advertise: Option<String>,
    /// Where other nodes' saves are kept (default: `replica/` in the host's
    /// data directory). It must survive a restart of this node.
    pub journal_dir: Option<PathBuf>,
    /// Second-machine mode: how often saves go on to the bucket.
    pub upload_every: Duration,
    /// Second-machine mode: a replica that takes longer than this is given
    /// up, and the bucket acknowledges instead.
    pub replica_timeout: Duration,
    /// When a node and its replica are both gone: take the cells over from
    /// the bucket alone after this long, losing what only those two had.
    /// `None`: never; the cells stay unavailable until one of them is back.
    pub replica_lost_after: Option<Duration>,
}

impl Default for SaveOptions {
    fn default() -> Self {
        Self {
            ack: SaveAck::Bucket,
            listen: None,
            advertise: None,
            journal_dir: None,
            upload_every: Duration::from_millis(200),
            replica_timeout: Duration::from_secs(1),
            replica_lost_after: None,
        }
    }
}

impl SaveOptions {
    /// From the environment, as `sieve run` reads it for each node:
    ///
    /// | Variable | Meaning |
    /// |---|---|
    /// | `SIEVE_SAVE_ACK` | `bucket` (default) or `second-machine` |
    /// | `SIEVE_REPLICA_LISTEN` | [`SaveOptions::listen`] |
    /// | `SIEVE_REPLICA_ADDR` | [`SaveOptions::advertise`] |
    /// | `SIEVE_REPLICA_DIR` | [`SaveOptions::journal_dir`] |
    /// | `SIEVE_UPLOAD_EVERY_MS` | [`SaveOptions::upload_every`] |
    /// | `SIEVE_REPLICA_TIMEOUT_MS` | [`SaveOptions::replica_timeout`] |
    /// | `SIEVE_REPLICA_LOST_AFTER_MS` | [`SaveOptions::replica_lost_after`] |
    ///
    /// A value that makes no sense is an error, not a silent default.
    pub fn from_env() -> Result<Self, CellError> {
        Self::from_vars(|k| std::env::var(k).ok())
    }

    fn from_vars(get: impl Fn(&str) -> Option<String>) -> Result<Self, CellError> {
        let var = |k: &str| {
            get(k)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let ms = |k: &str| match var(k) {
            None => Ok(None),
            Some(v) => v
                .parse::<u64>()
                .map(|n| Some(Duration::from_millis(n)))
                .map_err(|_| CellError::Other(format!("{k}: {v:?} is not a number of ms"))),
        };
        let d = Self::default();
        let o = Self {
            ack: match var("SIEVE_SAVE_ACK").as_deref() {
                None | Some("bucket") => SaveAck::Bucket,
                Some("second-machine") => SaveAck::SecondMachine,
                Some(v) => {
                    return Err(CellError::Other(format!(
                        "SIEVE_SAVE_ACK: {v:?} (bucket or second-machine)"
                    )))
                }
            },
            listen: var("SIEVE_REPLICA_LISTEN"),
            advertise: var("SIEVE_REPLICA_ADDR"),
            journal_dir: var("SIEVE_REPLICA_DIR").map(PathBuf::from),
            upload_every: ms("SIEVE_UPLOAD_EVERY_MS")?.unwrap_or(d.upload_every),
            replica_timeout: ms("SIEVE_REPLICA_TIMEOUT_MS")?.unwrap_or(d.replica_timeout),
            replica_lost_after: ms("SIEVE_REPLICA_LOST_AFTER_MS")?,
        };
        if o.ack == SaveAck::SecondMachine && o.listen.is_none() {
            return Err(CellError::Other(
                "SIEVE_SAVE_ACK=second-machine needs SIEVE_REPLICA_LISTEN on every node".into(),
            ));
        }
        let everywhere = |a: &str| a.starts_with("0.0.0.0:") || a.starts_with("[::]:");
        if o.advertise.is_none() && o.listen.as_deref().is_some_and(everywhere) {
            return Err(CellError::Other(
                "SIEVE_REPLICA_LISTEN listens on every address: set SIEVE_REPLICA_ADDR to the \
                 one other nodes reach"
                    .into(),
            ));
        }
        Ok(o)
    }
}

/// Counters of a node's saving, since start.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SaveStats {
    /// Durable calls acknowledged.
    pub calls: u64,
    /// Batches they were saved in.
    pub batches: u64,
    /// Of those, batches a second machine acknowledged.
    pub second_machine: u64,
    /// Times a replica was given up and the bucket stepped in.
    pub fallbacks: u64,
}

#[derive(Debug, Clone)]
pub(crate) enum SaveError {
    /// Only this cell could not be saved.
    Cell(String),
    /// The node's session is over, and with it every cell it owned.
    Session(String),
}

impl From<SaveError> for CellError {
    fn from(e: SaveError) -> Self {
        match e {
            SaveError::Cell(m) | SaveError::Session(m) => CellError::Store(m),
        }
    }
}

struct Waiter {
    vat: String,
    name: String,
    incarnation: u64,
    done: oneshot::Sender<Result<Arc<Post>, SaveError>>,
}

/// A cell's state as it goes into a batch.
struct Exported {
    incarnation: u64,
    bytes: Vec<u8>,
    post: Arc<Post>,
}

#[derive(Default)]
struct Batch {
    cells: BTreeMap<String, Exported>,
    waiters: Vec<(Waiter, String)>,
}

/// How long a batch may wait for the turns of cells that its cells have
/// sent something to: half as long as a save takes, within these limits.
const AHEAD_MIN: Duration = Duration::from_millis(2);
const AHEAD_MAX: Duration = Duration::from_millis(10);

/// Wait this long before looking for a replica again after losing one.
const REPLICA_RETRY: Duration = Duration::from_secs(1);

#[derive(Default)]
struct Link {
    /// In use: the bucket record names it.
    open: Option<ReplicaLink>,
    /// Dialed in the background, to be named by the next batch.
    ready: Option<ReplicaLink>,
    dialing: bool,
    not_before: Option<Instant>,
}

pub(crate) struct Saver {
    host: Arc<Host>,
    session: Arc<NodeSession>,
    owned: Arc<Mutex<HashMap<String, BoundLease>>>,
    mail: Arc<Mail>,
    opts: SaveOptions,
    waiting: Mutex<Vec<Waiter>>,
    /// Held by the batch under way.
    turn: Arc<tokio::sync::Mutex<()>>,
    link: Mutex<Link>,
    calls: AtomicU64,
    batches: AtomicU64,
    second_machine: AtomicU64,
    fallbacks: AtomicU64,
    /// About how long the last saves took.
    save_us: AtomicU64,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, FenceError> + Send + 'static,
) -> Result<T, FenceError> {
    tokio::task::spawn_blocking(f)
        .await
        .unwrap_or_else(|e| Err(FenceError::Codec(format!("save task: {e}"))))
}

impl Saver {
    pub fn new(
        host: Arc<Host>,
        session: Arc<NodeSession>,
        owned: Arc<Mutex<HashMap<String, BoundLease>>>,
        mail: Arc<Mail>,
        opts: SaveOptions,
    ) -> Self {
        Self {
            host,
            session,
            owned,
            mail,
            opts,
            waiting: Mutex::new(Vec::new()),
            turn: Arc::new(tokio::sync::Mutex::new(())),
            link: Mutex::new(Link::default()),
            calls: AtomicU64::new(0),
            batches: AtomicU64::new(0),
            second_machine: AtomicU64::new(0),
            fallbacks: AtomicU64::new(0),
            save_us: AtomicU64::new(0),
        }
    }

    pub fn stats(&self) -> SaveStats {
        SaveStats {
            calls: self.calls.load(Ordering::Relaxed),
            batches: self.batches.load(Ordering::Relaxed),
            second_machine: self.second_machine.load(Ordering::Relaxed),
            fallbacks: self.fallbacks.load(Ordering::Relaxed),
        }
    }

    /// Save the current state of a cell this node owns under `incarnation`
    /// (which includes every turn that finished before this call). Returns
    /// the cell's post as saved.
    pub async fn save(
        self: &Arc<Self>,
        vat: &str,
        name: &str,
        incarnation: u64,
    ) -> Result<Arc<Post>, SaveError> {
        let (done, mut answer) = oneshot::channel();
        lock(&self.waiting).push(Waiter {
            vat: vat.to_string(),
            name: name.to_string(),
            incarnation,
            done,
        });
        let gone = || SaveError::Cell("save task ended without an answer".into());
        tokio::select! {
            biased;
            r = &mut answer => return r.unwrap_or_else(|_| Err(gone())),
            turn = self.turn.clone().lock_owned() => {
                match answer.try_recv() {
                    Ok(r) => return r,
                    Err(oneshot::error::TryRecvError::Closed) => return Err(gone()),
                    Err(oneshot::error::TryRecvError::Empty) => {}
                }
                // Its own task: this caller may be cancelled, the batch
                // carries other callers' saves too.
                let me = self.clone();
                tokio::spawn(async move {
                    me.batch().await;
                    drop(turn);
                });
            }
        }
        answer.await.unwrap_or_else(|_| Err(gone()))
    }

    async fn batch(self: &Arc<Self>) {
        let waiting = std::mem::take(&mut *lock(&self.waiting));
        if waiting.is_empty() {
            return;
        }
        // One export per cell, however many calls wait for it.
        let mut cells: BTreeMap<String, BTreeMap<String, Vec<Waiter>>> = BTreeMap::new();
        for w in waiting {
            cells
                .entry(w.vat.clone())
                .or_default()
                .entry(w.name.clone())
                .or_default()
                .push(w);
        }
        let Some(sid) = self.session.sid() else {
            for w in cells
                .into_values()
                .flat_map(BTreeMap::into_values)
                .flatten()
            {
                let m = format!("lost ownership of {}/{} before it was saved", w.vat, w.name);
                let _ = w.done.send(Err(SaveError::Session(m)));
            }
            return;
        };
        let mut b = Batch::default();
        self.export(&sid, cells, &mut b).await;
        // Cells here that these have sent something to: with their turns in
        // the same save, a chain of cells takes one save and not one each.
        let ahead = self.run_ahead(&sid, &mut b).await;
        if b.cells.is_empty() {
            return;
        }
        let states = b
            .cells
            .iter_mut()
            .map(|(id, c)| (id.clone(), c.incarnation, std::mem::take(&mut c.bytes)))
            .collect();
        let t0 = Instant::now();
        let r = match self.session.number(&sid, states) {
            Ok(saves) => self.store(&sid, saves).await,
            Err(e) => Err(e),
        };
        let us = u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX);
        let before = self.save_us.load(Ordering::Relaxed);
        self.save_us
            .store(before / 4 * 3 + us / 4, Ordering::Relaxed);
        let n = self.batches.fetch_add(1, Ordering::Relaxed);
        if r.is_ok() {
            // What the cells have sent up to this save may leave, if its
            // receiver is not in this save itself.
            for (id, c) in &b.cells {
                self.mail.saved(id, &c.post, ahead.settled(id));
            }
            self.calls
                .fetch_add(b.waiters.len() as u64, Ordering::Relaxed);
        }
        let r = r.map_err(|e| SaveError::Session(fence_err(e).to_string()));
        for (w, id) in b.waiters {
            let _ = w.done.send(match (&r, b.cells.get(&id)) {
                (Ok(()), Some(c)) => Ok(c.post.clone()),
                (Ok(()), None) => Err(SaveError::Cell(format!("{id} was not saved"))),
                (Err(e), _) => Err(e.clone()),
            });
        }
        if n.is_multiple_of(8) {
            let session = self.session.clone();
            tokio::task::spawn_blocking(move || session.fold());
        }
    }

    /// Add the current state of these cells to a batch, in place of what it
    /// has of them.
    async fn export(
        &self,
        sid: &Arc<str>,
        cells: BTreeMap<String, BTreeMap<String, Vec<Waiter>>>,
        batch: &mut Batch,
    ) {
        for (vat, by_name) in cells {
            let names: Vec<String> = by_name.keys().cloned().collect();
            let leases: Vec<Option<BoundLease>> = {
                let owned = lock(&self.owned);
                names
                    .iter()
                    .map(|n| owned.get(&cell_id(&vat, n)).cloned())
                    .collect()
            };
            for n in &names {
                self.mail.exporting(&cell_id(&vat, n));
            }
            let exports = self.host.export_saved(&vat, names.clone(), false).await;
            let mut exports: Vec<Option<_>> = match exports {
                Ok(v) => v.into_iter().map(Some).collect(),
                Err(e) => {
                    let m = e.to_string();
                    for w in by_name.into_values().flatten() {
                        let _ = w.done.send(Err(SaveError::Cell(m.clone())));
                    }
                    continue;
                }
            };
            for (i, (name, ws)) in by_name.into_iter().enumerate() {
                let id = cell_id(&vat, &name);
                // The copy just exported is the one that is owned now: it
                // was the owner's before and after the export.
                let lease = leases[i].clone().filter(|l| {
                    l.sid == *sid
                        && lock(&self.owned)
                            .get(&id)
                            .is_some_and(|n| n.incarnation == l.incarnation && n.sid == l.sid)
                });
                let Some(lease) = lease else {
                    for w in ws {
                        let m = format!("lost ownership of {id} before it was saved");
                        let _ = w.done.send(Err(SaveError::Session(m)));
                    }
                    continue;
                };
                let bytes = exports
                    .get_mut(i)
                    .and_then(Option::take)
                    .unwrap_or_else(|| Err(CellError::NotFound(id.clone())));
                let asked_by_nobody = ws.is_empty();
                match bytes {
                    Ok((b, post)) => {
                        // A turn that ran on an earlier copy of the cell is
                        // not in this one.
                        let (now, before): (Vec<_>, Vec<_>) = ws
                            .into_iter()
                            .partition(|w| w.incarnation == lease.incarnation);
                        for w in before {
                            let m = format!("{id} changed hands before it was saved");
                            let _ = w.done.send(Err(SaveError::Session(m)));
                        }
                        if !now.is_empty() || asked_by_nobody {
                            batch
                                .waiters
                                .extend(now.into_iter().map(|w| (w, id.clone())));
                            let cell = Exported {
                                incarnation: lease.incarnation,
                                bytes: b,
                                post: Arc::new(post),
                            };
                            batch.cells.insert(id, cell);
                        }
                    }
                    Err(e) => {
                        let m = e.to_string();
                        for w in ws {
                            let _ = w.done.send(Err(SaveError::Cell(m.clone())));
                        }
                    }
                }
            }
        }
    }

    /// Run the turns of cells here that a cell of this batch has sent
    /// something to, and take those cells into the batch, and so on.
    ///
    /// A batch is saved as a whole or not at all (then this node gives up
    /// all of its cells), so a cell that has applied a message is never
    /// saved without the cell that sent it. No other save of a cell can come
    /// in between: there is one batch at a time, and the cells cannot be
    /// given to anybody else while `Ahead` is held. Cells that take long are
    /// left alone; their messages go the usual way, after the save.
    async fn run_ahead(&self, sid: &Arc<str>, b: &mut Batch) -> Ahead {
        let mut ahead = Ahead::default();
        let save_takes = Duration::from_micros(self.save_us.load(Ordering::Relaxed));
        let deadline = Instant::now() + (save_takes / 2).clamp(AHEAD_MIN, AHEAD_MAX);
        let mut fresh: Vec<String> = b.cells.keys().cloned().collect();
        while !fresh.is_empty() {
            let sent = fresh
                .iter()
                .filter_map(|id| Some((id.as_str(), b.cells.get(id)?.post.clone())));
            let done = self.mail.pass_on(&mut ahead, sent, deadline).await;
            let mut cells: BTreeMap<String, BTreeMap<String, Vec<Waiter>>> = BTreeMap::new();
            for (vat, name) in &done {
                let of_vat = cells.entry(vat.clone()).or_default();
                of_vat.insert(name.clone(), Vec::new());
            }
            self.export(sid, cells, b).await;
            fresh = done.into_iter().map(|(v, n)| cell_id(&v, &n)).collect();
        }
        // What counts is what the receivers' states here say.
        self.mail
            .passed(&mut ahead, |id| Some(b.cells.get(id)?.post.clone()));
        ahead
    }

    /// Get one batch to where it counts as saved.
    async fn store(self: &Arc<Self>, sid: &Arc<str>, saves: Vec<Save>) -> Result<(), FenceError> {
        if self.opts.ack == SaveAck::Bucket {
            let (session, sid) = (self.session.clone(), sid.clone());
            return blocking(move || session.commit(&sid, &saves, ReplicaChange::Keep)).await;
        }
        let open = lock(&self.link).open.take().filter(|l| l.sid == *sid);
        if let Some(mut link) = open {
            // Everything up to here the bucket has; this batch it does not.
            let first = saves.iter().map(|s| s.version).min().unwrap_or(1);
            let through = self.session.sent_through().min(first - 1);
            let parts: Vec<Part> = saves.iter().map(Save::part).collect();
            match link.store(&parts, through, self.opts.replica_timeout).await {
                Ok(()) => {
                    self.session.replicated(sid, saves);
                    lock(&self.link).open = Some(link);
                    self.second_machine.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                Err(e) => {
                    tracing::warn!(replica = %link.node, error = %e, "cluster: replica given up; saving to the bucket");
                    self.fallbacks.fetch_add(1, Ordering::Relaxed);
                    lock(&self.link).not_before = Some(Instant::now() + REPLICA_RETRY);
                }
            }
            // From this commit on the bucket has everything, and the old
            // replica no longer counts.
            let (session, sid) = (self.session.clone(), sid.clone());
            return blocking(move || session.commit(&sid, &saves, ReplicaChange::Clear)).await;
        }
        // No replica: this batch goes to the bucket, and names a new replica
        // if one has been found meanwhile.
        let ready = lock(&self.link).ready.take().filter(|l| l.sid == *sid);
        let change = match &ready {
            Some(l) => ReplicaChange::Set {
                node: l.node.clone(),
                journal: l.journal.clone(),
            },
            None => {
                self.find_replica(sid);
                ReplicaChange::Clear
            }
        };
        let (session, s) = (self.session.clone(), sid.clone());
        blocking(move || session.commit(&s, &saves, change)).await?;
        lock(&self.link).open = ready;
        Ok(())
    }

    /// Dial the next node after this one (in name order) that takes saves,
    /// in the background.
    fn find_replica(self: &Arc<Self>, sid: &Arc<str>) {
        {
            let mut l = lock(&self.link);
            if l.dialing || l.not_before.is_some_and(|t| Instant::now() < t) {
                return;
            }
            l.dialing = true;
        }
        let (me, sid) = (self.clone(), sid.clone());
        tokio::spawn(async move {
            let mut peers = me.session.directory().replica_peers();
            let my_name = me.host.host.clone();
            let after = peers.partition_point(|p| p.node <= my_name);
            peers.rotate_left(after);
            let mut found = None;
            for p in &peers {
                match ReplicaLink::open(p, &my_name, &sid).await {
                    Ok(l) => {
                        found = Some(l);
                        break;
                    }
                    Err(e) => {
                        tracing::debug!(peer = %p.node, error = %e, "cluster: no replica there")
                    }
                }
            }
            let mut l = lock(&me.link);
            l.dialing = false;
            if found.is_none() {
                l.not_before = Some(Instant::now() + REPLICA_RETRY);
            }
            l.ready = found;
        });
    }

    /// Second-machine mode: take what only the replica has to the bucket.
    pub async fn upload(&self) {
        if !self.session.has_unsent() {
            return;
        }
        let Some(sid) = self.session.sid() else {
            return;
        };
        let session = self.session.clone();
        if let Err(e) = blocking(move || session.commit(&sid, &[], ReplicaChange::Keep)).await {
            tracing::warn!(error = %e, "cluster: upload failed; session given up");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_from_the_environment() {
        let with = |v: &[(&str, &str)]| {
            let v: HashMap<String, String> = v
                .iter()
                .map(|(k, x)| (k.to_string(), x.to_string()))
                .collect();
            SaveOptions::from_vars(move |k| v.get(k).cloned())
        };
        let d = with(&[]).unwrap();
        assert_eq!((d.ack, d.listen), (SaveAck::Bucket, None));
        assert_eq!(d.replica_lost_after, None);
        let o = with(&[
            ("SIEVE_SAVE_ACK", "second-machine"),
            ("SIEVE_REPLICA_LISTEN", "10.0.0.5:7791"),
            ("SIEVE_REPLICA_LOST_AFTER_MS", "60000"),
        ])
        .unwrap();
        assert_eq!(o.ack, SaveAck::SecondMachine);
        assert_eq!(o.replica_lost_after, Some(Duration::from_secs(60)));
        for bad in [
            &[("SIEVE_SAVE_ACK", "peer")][..],
            &[("SIEVE_SAVE_ACK", "second-machine")],
            &[("SIEVE_REPLICA_LISTEN", "0.0.0.0:7791")],
            &[("SIEVE_UPLOAD_EVERY_MS", "soon")],
        ] {
            assert!(with(bad).is_err(), "{bad:?}");
        }
    }
}
