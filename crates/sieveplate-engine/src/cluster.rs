//! Lease-fenced cell ownership across hosts, handoff, and placement at wake.
//!
//! A [`ClusterNode`] wraps one [`Host`] plus a bucket. The node keeps one
//! claim alive in the bucket, its **session** ([`sieveplate_store::session`]),
//! and every cell lease it takes is bound to that session: renewing costs one
//! write per interval, however many cells it owns. A node serves a cell only
//! while it holds the cell's lease, its session is valid (monotonic view) and
//! it is not in the middle of handing the cell off; every other node answers
//! [`Route::Redirect`] to the lease holder.
//!
//! When a node dies its session lapses; after the confirmed-loss hold one
//! survivor ends it (a conditional write the old node cannot undo), and the
//! survivors share its cells out by rendezvous hashing: each cell has one
//! preferred next owner, the others step in only if that one does not.
//! Durable state for ownership
//! changes travels through the bucket's incarnation-fenced checkpoint
//! store, never host-to-host directly, so a crash at any step leaves either
//! the old owner or the bucket holding the latest acknowledged state.
//!
//! Handoff steps (each has a failpoint `handoff.<step>`):
//! `export → upload → release → claim → import → destroy`.
//! Failures before `release` roll back (source keeps serving). A failed
//! `claim` makes the source re-claim. A failed `import` makes the target
//! release and the source re-claim. A failed `destroy` leaves an inert copy
//! on the source (it no longer holds the lease, so it redirects); it is
//! removed by [`ClusterNode::gc_stale`].

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sieveplate_core::{CapTable, CellError, Port, Post};
use sieveplate_store::failpoint;
use sieveplate_store::session::{
    lease_state, BoundLease, LeaseState, NodeSession, SessionDirectory, SessionPhase,
};
use sieveplate_store::{
    CheckpointStore, FenceError, LeaseConfig, LeaseManager, ObjectStore, PutCond,
};

use crate::balance::Moves;
use crate::guest::Guests;
use crate::host::{CellSpec, Host};
use crate::mail::{cluster_hosts, Mail, PeerCarrier, Trailer};
use crate::objtier::{cell_id, decode_export, fence_err};
use crate::saver::{SaveError, SaveOptions, SaveStats, Saver};

/// Where a request for a cell should go, from one node's point of view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    /// This node holds the lease and serves.
    Local,
    /// Another node holds the lease.
    Redirect(String),
    /// Nobody holds a live lease (sleeping/unowned, or mid-takeover).
    Unowned,
}

/// Load report a node publishes into the bucket (`load/<node>`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoadReport {
    pub node: String,
    pub live_cells: usize,
    pub owned_cells: usize,
    pub at_ms: u64,
}

/// One host participating in lease-fenced ownership.
pub struct ClusterNode {
    pub id: String,
    pub host: Arc<Host>,
    bucket: Arc<dyn ObjectStore>,
    /// This node's claim: every owned cell's lease is bound to it.
    pub(crate) session: Arc<NodeSession>,
    /// Reads any lease, bound or timed.
    leases: Arc<LeaseManager>,
    ckpts: Arc<CheckpointStore>,
    owned: Arc<Mutex<HashMap<String, BoundLease>>>,
    saver: Arc<Saver>,
    pub(crate) mail: Arc<Mail>,
    handing_off: Mutex<HashSet<String>>,
    stale: Mutex<HashSet<(String, String)>>,
    dead: std::sync::atomic::AtomicBool,
    /// Per cell: shared by durable calls from before the turn until it is
    /// saved, exclusive for taking the cell on or giving it up. So nothing
    /// is acknowledged for a cell that is already on its way elsewhere.
    cell_locks: Mutex<HashMap<String, Arc<tokio::sync::RwLock<()>>>>,
    /// Renewal cadence for [`ClusterNode::start_renewal`] (ttl / 3).
    renew_every: Duration,
    pub(crate) ttl: Duration,
    scan: Mutex<ScanState>,
    pub(crate) moves: Moves,
    guests: Arc<Guests>,
    arrivals: Mutex<Option<tokio::sync::mpsc::UnboundedSender<Arrival>>>,
    idle: Mutex<Option<IdleRule>>,
    /// Background tasks that end with this node.
    tasks: Mutex<Vec<tokio::task::AbortHandle>>,
}

impl Drop for ClusterNode {
    fn drop(&mut self) {
        self.stop_tasks();
    }
}

/// What the orphan scan remembers between passes.
#[derive(Default)]
struct ScanState {
    scope: String,
    /// Lease state last read, per lease id.
    leases: HashMap<String, LeaseState>,
    /// Ended sessions that a complete listing found no lease bound to.
    cleared: HashSet<(String, String)>,
    /// When a cell was first seen free (the stagger counts from here).
    free_since: HashMap<String, Instant>,
    /// Not tried again before then (its adoption failed).
    retry_at: HashMap<String, Instant>,
    /// Cells this node claimed or gave up and nobody serves: it looks after
    /// them itself, since no other node can know.
    loose: HashSet<String>,
    last_full: Option<Instant>,
    /// Since when scans or takeovers have been failing, and the last warning.
    trouble_since: Option<Instant>,
    warned: Option<Instant>,
    /// Full scans so far: decides which cells this node re-reads.
    round: u64,
    /// Ended sessions after which this node has re-read its share of the
    /// leases: some may have moved to that session unnoticed.
    reread: HashSet<(String, String)>,
    /// The last scan found every node alive and no cell without an owner.
    calm: bool,
    /// A node has gone silent: look again after this long.
    look_again: Option<Duration>,
}

/// How long [`ClusterNode::call`] waits for a turn.
const CALL_LIMIT: Duration = Duration::from_secs(5);

/// See [`ClusterNode::set_idle_policy`].
pub type IdleRule = Arc<dyn Fn(&str, &str) -> Option<u64> + Send + Sync>;

/// A cell that a node has started to serve ([`ClusterNode::arrivals`]).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Arrival {
    pub vat: String,
    pub cell: String,
    /// Of the lease it is served under.
    pub incarnation: u64,
}

/// See [`ClusterNode::hold`].
pub struct CellHold {
    node: Arc<ClusterNode>,
    id: String,
}

impl Drop for CellHold {
    fn drop(&mut self) {
        self.node.moves.let_go(&self.id);
    }
}

/// Answers questions of other nodes ([`ClusterNode::ask`]).
#[async_trait::async_trait]
pub trait PeerService: Send + Sync {
    async fn answer(&self, question: &[u8]) -> Vec<u8>;
}

/// Node liveness record of builds before node sessions. Nothing writes it any
/// more: see [`sieveplate_store::session::SessionRecord`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AliveRecord {
    pub node: String,
    pub expires_wall_ms: u64,
}

/// At least this many TTLs apart, a scan lists every lease and re-reads a
/// share of the foreign ones (each node a different share), so a lease that
/// was released without a claimant is still adopted.
pub const FULL_SCAN_EVERY_TTLS: u32 = 10;

/// Most lease or checkpoint writes [`ClusterNode::leave`] runs at once.
pub const RENEW_PARALLEL: usize = 16;
/// Most lease reads one orphan scan runs at once.
const SCAN_READERS: usize = 32;
/// Back-off before an orphan whose adoption failed is tried again.
const ORPHAN_RETRY: Duration = Duration::from_secs(5);

pub(crate) fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Position of `me` in the order in which the live nodes should take `cell`
/// (rendezvous hashing: 0 = preferred). Every node computes the same order,
/// a dead node's cells spread evenly, and a membership change moves only
/// the cells it has to.
pub(crate) fn takeover_rank(nodes: &[String], me: &str, cell: &str) -> usize {
    let score = |n: &str| sieveplate_store::content_hash(format!("{n}\n{cell}").as_bytes());
    let mine = score(me);
    nodes.iter().filter(|n| *n != me && score(n) > mine).count()
}

fn fp(name: &str) -> Result<(), CellError> {
    failpoint::check(name).map_err(CellError::Other)
}

impl ClusterNode {
    pub fn new(host: Arc<Host>, bucket: Arc<dyn ObjectStore>, cfg: LeaseConfig) -> Self {
        Self::build(host, bucket, cfg, SaveOptions::default())
    }

    /// A node that saves as `opts` says. Must be called on a tokio runtime
    /// if `opts` has a `listen` address or asks for second-machine
    /// acknowledgement.
    pub fn with_saving(
        host: Arc<Host>,
        bucket: Arc<dyn ObjectStore>,
        cfg: LeaseConfig,
        opts: SaveOptions,
    ) -> Result<Self, CellError> {
        let me = Self::build(host, bucket, cfg, opts.clone());
        me.session
            .directory()
            .set_replica_lost_after(opts.replica_lost_after);
        if let Some(addr) = &opts.listen {
            let dir = opts
                .journal_dir
                .clone()
                .unwrap_or_else(|| me.host.runtime_root().join("replica"));
            let journal = Arc::new(
                sieveplate_store::replica_journal::ReplicaJournal::open(dir)
                    .map_err(|e| CellError::Store(e.to_string()))?,
            );
            let l = std::net::TcpListener::bind(addr)
                .map_err(|e| CellError::Other(format!("replica listener {addr}: {e}")))?;
            l.set_nonblocking(true)?;
            let bound = l.local_addr()?.to_string();
            let l = tokio::net::TcpListener::from_std(l)?;
            let addr = opts.advertise.clone().unwrap_or(bound);
            let key = me.session.advertise_replica(&addr);
            me.session.directory().set_journal(journal.clone());
            let listener = sieveplate_store::session::ReplicaListener { addr, key };
            let t = tokio::spawn(crate::replica_net::serve(l, listener, journal));
            lock(&me.tasks).push(t.abort_handle());
        }
        if opts.ack == crate::saver::SaveAck::SecondMachine {
            let saver = Arc::downgrade(&me.saver);
            let every = opts.upload_every.max(Duration::from_millis(1));
            let t = tokio::spawn(async move {
                loop {
                    tokio::time::sleep(every).await;
                    let Some(s) = saver.upgrade() else { break };
                    s.upload().await;
                }
            });
            lock(&me.tasks).push(t.abort_handle());
        }
        Ok(me)
    }

    fn build(
        host: Arc<Host>,
        bucket: Arc<dyn ObjectStore>,
        cfg: LeaseConfig,
        opts: SaveOptions,
    ) -> Self {
        let id = host.host.clone();
        let renew_every = (cfg.ttl / 3).max(Duration::from_millis(5));
        let dir = Arc::new(SessionDirectory::new(bucket.clone(), &id, cfg));
        let session = Arc::new(NodeSession::new(bucket.clone(), &id, cfg, dir.clone()));
        let owned = Arc::new(Mutex::new(HashMap::new()));
        let leases = Arc::new(LeaseManager::with_sessions(bucket.clone(), &id, cfg, dir));
        let mail = Mail::new(host.clone(), bucket.clone(), leases.clone());
        let guests = Guests::install(&host);
        Self {
            renew_every,
            ttl: cfg.ttl,
            saver: Arc::new(Saver::new(
                host.clone(),
                session.clone(),
                owned.clone(),
                mail.clone(),
                opts,
            )),
            mail,
            session,
            leases,
            ckpts: Arc::new(CheckpointStore::with_background_deletes(bucket.clone())),
            id,
            host,
            bucket,
            owned,
            handing_off: Mutex::new(HashSet::new()),
            stale: Mutex::new(HashSet::new()),
            dead: std::sync::atomic::AtomicBool::new(false),
            cell_locks: Mutex::new(HashMap::new()),
            scan: Mutex::new(ScanState::default()),
            moves: Moves::default(),
            guests,
            arrivals: Mutex::new(None),
            idle: Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
        }
    }

    fn stop_tasks(&self) {
        for t in lock(&self.tasks).drain(..) {
            t.abort();
        }
    }

    /// How this node's durable calls were saved, since start.
    pub fn save_stats(&self) -> SaveStats {
        self.saver.stats()
    }

    /// Cells this node owns right now.
    pub fn owned_count(&self) -> usize {
        lock(&self.owned).len()
    }

    /// Reads any cell's lease. This node's own claims go through its
    /// [`ClusterNode::session`].
    pub fn leases(&self) -> &LeaseManager {
        &self.leases
    }

    /// From now on, every cell that this node starts to serve from a saved
    /// state: after its owner died, left or gave it away. For whatever is
    /// kept beside a cell in memory and has to be built up again. (A second
    /// call replaces the first receiver.)
    pub fn arrivals(&self) -> tokio::sync::mpsc::UnboundedReceiver<Arrival> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        *lock(&self.arrivals) = Some(tx);
        rx
    }

    /// Keep a cell from being given to a node that has fewer
    /// ([`ClusterNode::start_balancing`]) for as long as the result lives:
    /// something is going on outside that should not be done twice. `None`
    /// if this node does not serve the cell. It does not keep the cell here
    /// if the node dies, leaves, or loses its session.
    pub async fn hold(self: &Arc<Self>, vat: &str, name: &str) -> Option<CellHold> {
        let id = cell_id(vat, name);
        // (A move that is under way has this lock.)
        let _shared = self.cell_lock(&id).read_owned().await;
        self.incarnation(vat, name)?;
        self.moves.hold(&id);
        Some(CellHold {
            node: self.clone(),
            id,
        })
    }

    /// How long a cell (`vat`, `name`) that comes here from another node may
    /// be idle before it is put to sleep, in ms. That is not saved with it.
    pub fn set_idle_policy(&self, idle: IdleRule) {
        *lock(&self.idle) = Some(idle);
    }

    /// Ask another node of the cluster something, over the same sealed way
    /// as messages between cells. What becomes of it is up to the
    /// [`PeerService`] there. `Ok(None)`: that node has given no address.
    pub async fn ask(&self, node: &str, question: &[u8]) -> Result<Option<Vec<u8>>, String> {
        self.mail.exchange(node, crate::mail::ASK, question).await
    }

    /// Answer what other nodes [`ClusterNode::ask`].
    pub fn answer_with(&self, service: Arc<dyn PeerService>) {
        self.mail.answer_with(service);
    }

    /// This node's session: the one claim behind all of its cells.
    pub fn session(&self) -> &NodeSession {
        &self.session
    }

    pub fn checkpoints(&self) -> &CheckpointStore {
        &self.ckpts
    }

    /// Take messages for this node's cells from other nodes, which reach it
    /// at `url`, and give them theirs, over `carrier`. Until then a message
    /// to a cell on another node waits (it is saved with its sender), unless
    /// a fabric link leads there. Whatever arrives at `url` goes to
    /// [`ClusterNode::take_mail`].
    pub async fn serve_peers(
        &self,
        url: &str,
        carrier: Arc<dyn PeerCarrier>,
    ) -> Result<(), CellError> {
        self.mail.serve_peers(url, carrier).await
    }

    /// Messages another node brings; the result is the answer for it.
    /// `None`: they are not from a node of this cluster.
    pub async fn take_mail(self: &Arc<Self>, body: &[u8]) -> Option<Vec<u8>> {
        if self.is_dead() {
            return None;
        }
        self.mail.take_sealed(self, body).await
    }

    /// Saved messages of this node's cells that their receivers have not
    /// saved yet.
    pub fn undelivered(&self) -> usize {
        self.mail.pending()
    }

    fn start_mail(self: &Arc<Self>) {
        if let Some(t) = self.mail.start(self) {
            lock(&self.tasks).push(t);
        }
    }

    pub(crate) fn cell_lock(&self, id: &str) -> Arc<tokio::sync::RwLock<()>> {
        lock(&self.cell_locks)
            .entry(id.to_string())
            .or_default()
            .clone()
    }

    pub(crate) fn is_dead(&self) -> bool {
        self.dead.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Simulate a crash: stop serving and renewing WITHOUT releasing
    /// leases (other nodes must wait out expiry + confirmed-loss hold).
    pub async fn crash(&self) {
        self.dead.store(true, std::sync::atomic::Ordering::SeqCst);
        self.stop_tasks();
        self.owned.lock().unwrap().clear();
        self.host.shutdown().await;
    }

    /// Graceful leave: write a last checkpoint of every owned cell, release
    /// its lease and stop serving, so other nodes can claim the cells at
    /// once instead of waiting out the lease and the loss hold. Returns how
    /// many leases were released. A cell whose last checkpoint fails keeps
    /// its lease until the node's session is closed a moment later, and
    /// its next owner starts from its last acknowledged state.
    pub async fn leave(&self) -> usize {
        self.moves.close();
        let held: Vec<BoundLease> = lock(&self.owned).values().cloned().collect();
        let sem = Arc::new(tokio::sync::Semaphore::new(RENEW_PARALLEL));
        let mut js = tokio::task::JoinSet::new();
        for l in held {
            let Some((vat, name)) = l.id.split_once('/') else {
                continue;
            };
            // Calls in flight finish and are saved first; new ones find the
            // cell gone.
            let g = self.cell_lock(&l.id).write_owned().await;
            if !self.session.is_valid(&l.sid) {
                continue;
            }
            let Ok((bytes, _)) = self.export_bytes(vat, name).await else {
                continue;
            };
            lock(&self.owned).remove(&l.id);
            self.mail.forget(&l.id);
            let (session, sem) = (self.session.clone(), sem.clone());
            js.spawn(async move {
                let _g = g;
                let _p = sem.acquire_owned().await.ok()?;
                tokio::task::spawn_blocking(move || {
                    session.final_checkpoint(&l, &bytes).ok()?;
                    session.release(&l).ok()?;
                    Some(l.id)
                })
                .await
                .ok()?
            });
        }
        let mut released = 0;
        while let Some(r) = js.join_next().await {
            if let Ok(Some(_)) = r {
                released += 1;
            }
        }
        self.dead.store(true, std::sync::atomic::Ordering::SeqCst);
        self.stop_tasks();
        // The session goes last: peers notice within a quarter TTL and take
        // the cells, a cell whose last checkpoint failed included (the
        // bucket still holds its last acknowledged state).
        let session = self.session.clone();
        let _ = tokio::task::spawn_blocking(move || session.close()).await;
        released
    }

    /// The current lease incarnation, if this node validly owns the cell.
    pub fn incarnation(&self, vat: &str, name: &str) -> Option<u64> {
        if self.is_dead() {
            return None;
        }
        self.owned
            .lock()
            .unwrap()
            .get(&cell_id(vat, name))
            .filter(|l| self.session.is_valid(&l.sid))
            .map(|l| l.incarnation)
    }

    /// Has this node still got the cell under this lease? Unlike
    /// [`ClusterNode::incarnation`], this stays true while the node may not
    /// serve it because it is late with renewing its session: that can end
    /// with the session renewed and everything as before. Once false, it is
    /// false for good.
    pub fn has_lease(&self, vat: &str, name: &str, incarnation: u64) -> bool {
        !self.is_dead()
            && lock(&self.owned)
                .get(&cell_id(vat, name))
                .is_some_and(|l| l.incarnation == incarnation)
    }

    /// Routing decision for a cell.
    pub fn route(&self, vat: &str, name: &str) -> Route {
        if self.is_dead() {
            return Route::Unowned;
        }
        let id = cell_id(vat, name);
        // (One that is on its way here is waited for by the call itself.)
        if self.serves(vat, name) || self.moves.is_incoming(&id) {
            return Route::Local;
        }
        if let Some(to) = self.given_to(&id) {
            return Route::Redirect(to);
        }
        Self::route_away(&self.leases, &self.id, &id)
    }

    /// Whom this node has just given a cell to. Until that one has claimed
    /// it, the lease names nobody.
    fn given_to(&self, id: &str) -> Option<String> {
        self.moves
            .given_to(id, self.ttl.min(Duration::from_secs(2)))
    }

    /// Where a cell this node does not serve is (reads the lease).
    fn route_away(leases: &LeaseManager, me: &str, id: &str) -> Route {
        match leases.owner_or_next(id) {
            Ok(Some(h)) if h != me => Route::Redirect(h),
            _ => Route::Unowned,
        }
    }

    /// Like [`ClusterNode::route`], but waits for a cell that is on its way
    /// here, and reads the lease off the async workers: a node cut off from the bucket would otherwise block all of
    /// them on requests for cells it no longer has.
    pub async fn find(&self, vat: &str, name: &str) -> Route {
        if self.is_dead() {
            return Route::Unowned;
        }
        if self.serves(vat, name) {
            return Route::Local;
        }
        let id = cell_id(vat, name);
        self.await_arrival(&id).await;
        if self.serves(vat, name) {
            return Route::Local;
        }
        if let Some(to) = self.given_to(&id) {
            return Route::Redirect(to);
        }
        let (leases, me) = (self.leases.clone(), self.id.clone());
        tokio::task::spawn_blocking(move || Self::route_away(&leases, &me, &id))
            .await
            .unwrap_or(Route::Unowned)
    }

    /// True iff this node would serve the cell now.
    pub fn serves(&self, vat: &str, name: &str) -> bool {
        !lock(&self.handing_off).contains(&cell_id(vat, name))
            && self.incarnation(vat, name).is_some()
    }

    /// Call a cell through the ownership check: refuses with a redirect
    /// error unless this node serves it.
    pub async fn call(
        &self,
        vat: &str,
        name: &str,
        kind: &str,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>, CellError> {
        self.call_within(vat, name, kind, payload, CALL_LIMIT).await
    }

    async fn call_within(
        &self,
        vat: &str,
        name: &str,
        kind: &str,
        payload: Vec<u8>,
        limit: Duration,
    ) -> Result<Vec<u8>, CellError> {
        match self.find(vat, name).await {
            Route::Local => {
                self.host
                    .fabric
                    .call(Port::new(&self.host.host, vat, name), kind, payload, limit)
                    .await
            }
            Route::Redirect(h) => Err(CellError::Other(format!("redirect:{h}"))),
            Route::Unowned => Err(CellError::Other("unowned".into())),
        }
    }

    /// Durable call: run the turn, then save the cell, and return the reply
    /// only after the save was acknowledged ([`crate::SaveAck`]: by the
    /// bucket unless configured otherwise). A reply therefore means the
    /// write survives the loss of this node: every later owner starts from a
    /// state that includes it.
    ///
    /// Calls that arrive together are saved together ([`crate::saver`]).
    /// Errors that start with `redirect:` or equal `unowned` were refused
    /// before the turn ran (nothing applied); any other error leaves the
    /// outcome unknown to the caller.
    pub async fn call_durable(
        &self,
        vat: &str,
        name: &str,
        kind: &str,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>, CellError> {
        self.call_durable_within(vat, name, kind, payload, CALL_LIMIT)
            .await
            .map(|(reply, _)| reply)
    }

    /// [`ClusterNode::call_durable`] for turns that take longer: `limit` is
    /// how long to wait for the turn, without the save. Also returns the
    /// lease incarnation of the copy that ran it.
    pub async fn call_durable_within(
        &self,
        vat: &str,
        name: &str,
        kind: &str,
        payload: Vec<u8>,
        limit: Duration,
    ) -> Result<(Vec<u8>, u64), CellError> {
        let id = cell_id(vat, name);
        let shared = self.cell_lock(&id).read_owned().await;
        // Whose copy the turn is about to change: a save of any other copy
        // would not contain it.
        let owner = self.incarnation(vat, name);
        let reply = self.call_within(vat, name, kind, payload, limit).await?;
        let Some(inc) = owner else {
            return Err(CellError::Other(format!(
                "lost ownership of {id} before ack"
            )));
        };
        self.save_turn(shared, vat, name, &id, inc).await?;
        Ok((reply, inc))
    }

    /// Save a cell after a turn it ran under `shared` as copy `inc`. Returns
    /// its post as saved.
    pub(crate) async fn save_turn(
        &self,
        shared: tokio::sync::OwnedRwLockReadGuard<()>,
        vat: &str,
        name: &str,
        id: &str,
        inc: u64,
    ) -> Result<Arc<Post>, CellError> {
        match self.saver.save(vat, name, inc).await {
            Ok(post) => Ok(post),
            Err(e) => {
                drop(shared);
                if let SaveError::Cell(_) = e {
                    // The turn ran but was not made durable, so the caller
                    // gets an error. Keeping the cell would serve (and later
                    // save) a change the caller was told failed, and a retry
                    // would apply it twice. Give the cell up instead: its
                    // next owner (possibly this node again) starts from the
                    // last acknowledged state. (With the whole session gone
                    // that happens to all of its cells anyway.)
                    self.abandon(vat, name, id, inc).await;
                }
                Err(e.into())
            }
        }
    }

    /// Save a cell that changed without anybody waiting for it.
    pub(crate) async fn save_quietly(&self, id: &str) {
        let Some((vat, name)) = id.split_once('/') else {
            return;
        };
        let shared = self.cell_lock(id).read_owned().await;
        if let Some(inc) = self.incarnation(vat, name) {
            let _ = self.save_turn(shared, vat, name, id, inc).await;
        }
    }

    /// A cell's current state, ready to be stored.
    pub(crate) async fn export_bytes(
        &self,
        vat: &str,
        name: &str,
    ) -> Result<(Vec<u8>, Post), CellError> {
        self.host
            .export_saved(vat, vec![name.to_string()], true)
            .await?
            .pop()
            .unwrap_or_else(|| Err(CellError::NotFound(name.to_string())))
    }

    /// Stop owning and serving a cell whose in-memory state may be ahead of
    /// its last acknowledged save: drop the local copy and release the lease
    /// (best effort). This node's next scans take it up again from that
    /// save; if the store stays unreachable the session lapses and another
    /// node does.
    async fn abandon(&self, vat: &str, name: &str, id: &str, inc: u64) {
        let _g = self.cell_lock(id).write_owned().await;
        let lease = {
            let mut owned = lock(&self.owned);
            match owned.get(id) {
                Some(l) if l.incarnation == inc => owned.remove(id),
                // Somebody dealt with it already.
                _ => return,
            }
        };
        self.mail.forget(id);
        if self.host.destroy_cell_deferred(vat, name).await.is_err() {
            lock(&self.stale).insert((vat.to_string(), name.to_string()));
        }
        if let Some(l) = lease {
            let session = self.session.clone();
            let _ = tokio::task::spawn_blocking(move || {
                // Not released unless its last save is where the next owner
                // looks for it; it then stays bound to this session.
                session.settle(&l)?;
                session.release(&l)
            })
            .await;
        }
        lock(&self.scan).loose.insert(id.to_string());
        tracing::warn!(cell = %id, "cluster: write not made durable; cell given up for re-adoption from its last save");
    }

    /// Claim a cell, then raise its checkpoint high-water mark before any
    /// state is read (claim-time guard). Returns the checkpoint, if any.
    /// Blocking bucket I/O.
    fn claim_and_fence(
        session: &NodeSession,
        ckpts: &CheckpointStore,
        id: &str,
        timeout: Option<Duration>,
    ) -> Result<(BoundLease, Option<Vec<u8>>), FenceError> {
        let l = match timeout {
            Some(t) => session.claim_blocking(id, t),
            None => session.claim(id),
        }?;
        let bytes = ckpts.fence_and_get(id, l.incarnation)?;
        Ok((l, bytes))
    }

    /// [`ClusterNode::claim_and_fence`] off the async workers.
    async fn claim_async(
        &self,
        id: &str,
        timeout: Option<Duration>,
    ) -> Result<(BoundLease, Option<Vec<u8>>), FenceError> {
        let (session, ckpts, id) = (self.session.clone(), self.ckpts.clone(), id.to_string());
        tokio::task::spawn_blocking(move || Self::claim_and_fence(&session, &ckpts, &id, timeout))
            .await
            .unwrap_or_else(|e| Err(FenceError::Codec(format!("claim task: {e}"))))
    }

    async fn release_async(&self, l: BoundLease) {
        let session = self.session.clone();
        let _ = tokio::task::spawn_blocking(move || session.release(&l)).await;
    }

    /// Can this node run this cell? For a process or WebAssembly cell it
    /// finds out by starting its template once (not the cell).
    pub async fn check(&self, spec: &CellSpec) -> Result<(), CellError> {
        let spec = crate::guest::in_a_vat(spec)?;
        self.guests.check(&spec.template).await?;
        self.host.registry.build(&spec.template).map(|_| ())
    }

    /// Create a new cell owned by this node and checkpoint it durably.
    ///
    /// A process or WebAssembly cell runs under the same sandbox as on a
    /// single machine, and is saved, moved and taken over like any other.
    /// Every node needs what it runs: the template, or the module's file.
    pub async fn create(&self, spec: &CellSpec) -> Result<(), CellError> {
        let spec = &crate::guest::in_a_vat(spec)?;
        self.guests.check(&spec.template).await?;
        let id = cell_id(&spec.vat, &spec.name);
        let _g = self.cell_lock(&id).write_owned().await;
        let (lease, _) = self.claim_async(&id, None).await.map_err(fence_err)?;
        self.create_locked(spec, id, lease).await
    }

    /// Have this node serve a cell that nobody has: from its last save if
    /// there is one, or as a new cell. Which of the two is decided under the
    /// cell's lease, so of several nodes that try this at once one gets it,
    /// and no saved state is ever replaced by a new cell. Tries once; an
    /// error means that somebody else has it, or that the store did not
    /// answer. Returns the lease incarnation, and whether the cell is new.
    pub async fn adopt_or_create(&self, spec: &CellSpec) -> Result<(u64, bool), CellError> {
        let spec = &crate::guest::in_a_vat(spec)?;
        self.guests.check(&spec.template).await?;
        let id = cell_id(&spec.vat, &spec.name);
        let _g = self.cell_lock(&id).write_owned().await;
        if let Some(inc) = self.incarnation(&spec.vat, &spec.name) {
            return Ok((inc, false));
        }
        let (lease, saved) = self.claim_async(&id, None).await.map_err(fence_err)?;
        if saved.is_some() {
            return Ok((self.finish_adopt(lease, saved).await?, false));
        }
        let (inc, back) = (lease.incarnation, lease.clone());
        if let Err(e) = self.create_locked(spec, id.clone(), lease).await {
            // Nobody has heard of it yet.
            self.stop_owning(&id);
            self.drop_copy(&spec.vat, &spec.name).await;
            self.release_async(back).await;
            return Err(e);
        }
        Ok((inc, true))
    }

    async fn create_locked(
        &self,
        spec: &CellSpec,
        id: String,
        lease: BoundLease,
    ) -> Result<(), CellError> {
        self.host
            .vat_handle(&spec.vat)?
            .set_post(&spec.name, Post::new(lease.incarnation));
        lock(&self.owned).insert(id, lease);
        // (Nothing here waits for this node's log: the shared store decides
        // which cells exist and where.)
        self.host.create_cell_deferred(spec).await?;
        // Its first state goes straight to its ordinary checkpoint: that a
        // cell exists is always visible there.
        let inc = self
            .incarnation(&spec.vat, &spec.name)
            .ok_or_else(|| CellError::Other(format!("lost ownership of {}", spec.name)))?;
        let (bytes, _) = self.export_bytes(&spec.vat, &spec.name).await?;
        let (ckpts, id) = (self.ckpts.clone(), cell_id(&spec.vat, &spec.name));
        tokio::task::spawn_blocking(move || ckpts.put(&id, inc, &bytes))
            .await
            .map_err(|e| CellError::Other(format!("checkpoint task: {e}")))?
            .map_err(fence_err)?;
        Ok(())
    }

    /// Save the cell now and bring its ordinary checkpoint up to that save.
    /// Returns the checkpoint's sequence number. Fails if this node does not
    /// own the cell.
    pub async fn checkpoint(&self, vat: &str, name: &str) -> Result<u64, CellError> {
        let id = cell_id(vat, name);
        let _g = self.cell_lock(&id).read_owned().await;
        let lease = lock(&self.owned)
            .get(&id)
            .cloned()
            .filter(|l| !self.is_dead() && self.session.is_valid(&l.sid))
            .ok_or_else(|| CellError::Other(format!("not owner of {vat}/{name}")))?;
        self.saver.save(vat, name, lease.incarnation).await?;
        let (session, ckpts) = (self.session.clone(), self.ckpts.clone());
        tokio::task::spawn_blocking(move || {
            session.settle(&lease)?;
            Ok(ckpts.meta(&lease.id)?.map_or(0, |(m, _)| m.seq))
        })
        .await
        .map_err(|e| CellError::Other(format!("checkpoint task: {e}")))?
        .map_err(fence_err)
    }

    /// Take ownership from the bucket: claim lease (respecting hold),
    /// fence, import the latest checkpoint. `timeout=None` tries once.
    pub async fn adopt(
        &self,
        vat: &str,
        name: &str,
        timeout: Option<Duration>,
    ) -> Result<u64, CellError> {
        let id = cell_id(vat, name);
        let _g = self.cell_lock(&id).write_owned().await;
        if let Some(inc) = self.incarnation(vat, name) {
            return Ok(inc);
        }
        let (lease, bytes) = self.claim_async(&id, timeout).await.map_err(fence_err)?;
        self.finish_adopt(lease, bytes).await
    }

    /// Second half of [`ClusterNode::adopt`]: the lease is claimed and the
    /// HWM fenced; import the checkpoint and start serving.
    async fn finish_adopt(
        &self,
        lease: BoundLease,
        bytes: Option<Vec<u8>>,
    ) -> Result<u64, CellError> {
        let inc = lease.incarnation;
        let res = match bytes {
            Some(b) => self.import_bytes(&b, inc).await,
            None => Err(CellError::Store(format!("no checkpoint for {}", lease.id))),
        };
        match res {
            // The import can outlast a short session. That is safe (the cell
            // is served only while the session is valid), but success here
            // means "serving", so check.
            Ok(post) if self.session.is_valid(&lease.sid) => {
                lock(&self.scan).loose.remove(&lease.id);
                let id = lease.id.clone();
                lock(&self.owned).insert(id.clone(), lease);
                self.moves.arrived(&id);
                self.mail.saved(&id, &post, |_| 0);
                if let (Some(tx), Some((vat, name))) = (&*lock(&self.arrivals), id.split_once('/'))
                {
                    let _ = tx.send(Arrival {
                        vat: vat.to_string(),
                        cell: name.to_string(),
                        incarnation: inc,
                    });
                }
                Ok(inc)
            }
            r => {
                if r.is_ok() {
                    if let Some((vat, name)) = lease.id.split_once('/') {
                        let _ = self.host.destroy_cell_deferred(vat, name).await;
                    }
                }
                let id = lease.id.clone();
                self.release_async(lease).await;
                Err(r
                    .err()
                    .unwrap_or_else(|| CellError::Other(format!("lost ownership of {id}"))))
            }
        }
    }

    async fn import_from_bucket(&self, id: &str, inc: u64) -> Result<Post, CellError> {
        let (ckpts, i) = (self.ckpts.clone(), id.to_string());
        let (_, _, bytes) = tokio::task::spawn_blocking(move || ckpts.get(&i))
            .await
            .map_err(|e| CellError::Other(format!("checkpoint task: {e}")))?
            .map_err(fence_err)?
            .ok_or_else(|| CellError::Store(format!("no checkpoint for {id}")))?;
        self.import_bytes(&bytes, inc).await
    }

    /// Bring a saved cell to life here, as copy `inc`. Returns its post:
    /// the messages in it are saved, and to be delivered once this node
    /// serves the cell.
    async fn import_bytes(&self, bytes: &[u8], inc: u64) -> Result<Post, CellError> {
        let mut export = decode_export(bytes)?;
        // (Left out in the save log, which has checksums of its own.)
        export.hash_state()?;
        let (saver, post) = match Trailer::read(bytes) {
            Some(t) => (Some(t.host), t.post),
            None => (None, Post::default()),
        };
        // One that has not been used is as good as new; none at all may
        // follow one that a node of an older version has dropped.
        let post = if post.is_unused() {
            Post::new(inc)
        } else {
            post
        };
        self.guests.check(&export.cell.template).await?;
        export.cell.caps = self.localize_caps(&export.cell.caps, saver).await?;
        let (vat, name) = (export.vat.clone(), export.cell.name.clone());
        // A leftover local copy (e.g. failed destroy earlier) is replaced.
        if self
            .host
            .cells_status()
            .await
            .iter()
            .any(|c| c.vat == vat && c.name == name)
        {
            self.host.destroy_cell_deferred(&vat, &name).await?;
        }
        self.host.vat_handle(&vat)?.set_post(&name, post.clone());
        let idle = lock(&self.idle).clone().and_then(|f| f(&vat, &name));
        self.stale.lock().unwrap().remove(&(vat, name));
        self.host.import_with(export, idle).await?;
        Ok(post)
    }

    /// A cell addresses the cells of the cluster as cells of the node it
    /// runs on. Its capabilities still name the node it comes from.
    async fn localize_caps(
        &self,
        caps: &[u8],
        saver: Option<String>,
    ) -> Result<Vec<u8>, CellError> {
        let bad = |e: bincode::Error| CellError::Store(format!("saved caps: {e}"));
        let mut table: CapTable = bincode::deserialize(caps).map_err(bad)?;
        let hosts: HashSet<String> = table
            .list()
            .iter()
            .map(|(_, c)| c.target.host.to_string())
            .filter(|h| *h != self.id && !h.is_empty())
            .collect();
        if hosts.is_empty() {
            return Ok(caps.to_vec());
        }
        let bucket = self.bucket.clone();
        let nodes = tokio::task::spawn_blocking(move || {
            cluster_hosts(bucket.as_ref(), hosts, saver.as_deref())
        })
        .await
        .map_err(|e| CellError::Other(e.to_string()))?;
        table.retarget(|p| {
            nodes
                .contains(p.host.as_str())
                .then(|| Port::new(&self.id, p.vat.as_str(), p.cell.as_str()))
        });
        bincode::serialize(&table).map_err(bad)
    }

    /// Re-claim a cell whose live copy is still here (handoff rollback
    /// after this node released). State is NOT re-imported: the local
    /// copy equals the uploaded checkpoint.
    async fn reclaim_local(&self, id: &str) -> Result<(), CellError> {
        let (lease, _) = self
            .claim_async(id, Some(Duration::from_secs(30)))
            .await
            .map_err(fence_err)?;
        lock(&self.owned).insert(id.to_string(), lease);
        // Its messages are this node's to deliver again.
        self.mail.save_within(id.to_string(), Duration::ZERO);
        Ok(())
    }

    /// Renew this node's session in the background, every ttl/3, until the
    /// node crashes or is dropped. Without this (or a caller-driven
    /// [`ClusterNode::renew_all`] loop) a node loses its cells after one
    /// TTL and, correctly, stops serving.
    /// The node then also delivers what its cells send each other.
    pub fn start_renewal(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        self.start_mail();
        let me = Arc::downgrade(self);
        let every = self.renew_every;
        tokio::spawn(async move {
            // From start to start: a claim counts from when its renewal was
            // sent, so the time a slow bucket takes to answer must not be
            // added to the pause.
            let mut next = tokio::time::Instant::now() + every;
            loop {
                tokio::time::sleep_until(next).await;
                next = tokio::time::Instant::now() + every;
                let Some(node) = me.upgrade() else { break };
                if node.is_dead() {
                    break;
                }
                // Bucket I/O: off the async workers.
                let n = node.clone();
                let _ = tokio::task::spawn_blocking(move || n.renew_all()).await;
                // Quiet cells leave the save log (not waited for).
                let session = node.session.clone();
                tokio::task::spawn_blocking(move || session.fold());
                if !lock(&node.stale).is_empty() {
                    node.gc_stale().await;
                }
            }
        })
    }

    /// Renew this node's session: one bucket write, whatever the number of
    /// cells. Returns the cells lost with a session that somebody ended (a
    /// new session is opened at once, so the node keeps taking part). If the
    /// bucket cannot be reached nothing is dropped yet: the node stops
    /// serving at its deadline, and serves again if the session turns out
    /// not to have been ended.
    pub fn renew_all(&self) -> Vec<String> {
        if self.is_dead() {
            return Vec::new();
        }
        if let Err(FenceError::Lost { .. }) = self.session.keep_alive() {
            if let Err(e) = self.session.renew() {
                tracing::warn!(node = %self.id, error = %e, "cluster: no new session yet");
            }
        }
        self.tell_cell_count();
        // Whatever is bound to another session than the current one is gone.
        let sid = self.session.sid();
        let mut lost = Vec::new();
        lock(&self.owned).retain(|id, l| {
            let keep = sid.as_deref() == Some(&*l.sid);
            if !keep {
                lost.push(id.clone());
            }
            keep
        });
        if !lost.is_empty() {
            let mut stale = lock(&self.stale);
            for id in &lost {
                self.mail.forget(id);
                if let Some((v, n)) = id.split_once('/') {
                    stale.insert((v.to_string(), n.to_string()));
                }
            }
            tracing::warn!(node = %self.id, cells = lost.len(), "cluster: session was ended by another node; its cells are gone");
        }
        lost
    }

    /// Lease ids under `lease/<scope>` that are free and that this node
    /// should take now. A pass costs a listing of the sessions every quarter
    /// TTL plus one read per node whose last known expiry has passed. The
    /// leases themselves are listed only when a session has ended, and every
    /// [`FULL_SCAN_EVERY_TTLS`] TTLs.
    fn orphan_candidates(&self, scope: &str) -> Result<Vec<String>, CellError> {
        let dir = self.session.directory();
        let phases = dir.refresh().map_err(fence_err)?;
        let now = Instant::now();
        let mut live: Vec<String> = vec![self.id.clone()];
        let mut over: HashSet<(String, String)> = HashSet::new();
        // Sessions to end, with the replica that has to see to it, if any.
        let mut ending: Vec<(String, String, Option<String>)> = Vec::new();
        let mut others: Vec<(String, String)> = Vec::new();
        let mut look_again = None;
        let mut all_well = true;
        for (node, s, phase) in phases {
            let mine = node == self.id;
            if dir.is_own(&node, &s) {
                continue;
            }
            match phase {
                SessionPhase::Gone => {
                    over.insert((node, s));
                }
                // A past session of this very node needs no hold.
                SessionPhase::Live if mine => ending.push((node, s, None)),
                SessionPhase::Live => {
                    live.push(node.clone());
                    others.push((node, s));
                }
                SessionPhase::Lapsed { hold_left, replica } => {
                    if mine || hold_left.is_zero() {
                        ending.push((node, s, replica));
                    } else {
                        all_well = false;
                        // Soon: it, or whoever ends it, is about to be done.
                        look_again = Some(hold_left.min(self.ttl / 20));
                        others.push((node, s));
                    }
                }
                SessionPhase::Fenced { replica } => ending.push((node, s, replica)),
                _ => {}
            }
        }
        live.sort();
        live.dedup();
        // The two nodes that would end a session first keep an eye on it.
        others.retain(|(node, s)| {
            let but_it: Vec<String> = live.iter().filter(|n| *n != node).cloned().collect();
            takeover_rank(&but_it, &self.id, s) < 2
        });
        dir.watch_closely(&others);
        lock(&self.scan).look_again = look_again;
        // One node ends a session and moves its last saves into the
        // ordinary checkpoints; the others step in if that one does not.
        let mut ended_all = true;
        for (node, s, replica) in ending {
            let key = format!("session/{node}/{s}");
            let rank = if node == self.id || replica.as_deref() == Some(self.id.as_str()) {
                0
            } else {
                takeover_rank(&live, &self.id, &s) as u32
            };
            let since = *lock(&self.scan)
                .free_since
                .entry(key.clone())
                .or_insert(now);
            // Cells whose last saves are nowhere to be found (their node and
            // its replica are gone) may stay out for good. The others need
            // not wait for that to share the work.
            let stuck = replica.is_some() && now.duration_since(since) >= self.ttl * 5;
            all_well &= stuck;
            if now.duration_since(since) < self.ttl / 2 * rank {
                continue;
            }
            match dir.end(&node, &s) {
                Ok(()) => {
                    lock(&self.scan).free_since.remove(&key);
                    over.insert((node, s));
                }
                Err(FenceError::Held { .. }) => {}
                Err(FenceError::LossHold { .. }) if replica.is_some() => self.scan_trouble(
                    "taking over from a node whose replica is gone too",
                    &format!("{key} still has saves only that replica holds"),
                ),
                Err(FenceError::LossHold { .. }) => {}
                Err(e) => {
                    ended_all = false;
                    self.scan_trouble("ending a lost node's session", &e)
                }
            }
        }
        if ended_all {
            lock(&self.scan).trouble_since = None;
        }
        for w in dir.take_warnings() {
            tracing::error!(node = %self.id, "cluster: {w}");
        }
        let mut st = lock(&self.scan);
        if st.scope != scope {
            *st = ScanState {
                scope: scope.to_string(),
                loose: std::mem::take(&mut st.loose),
                ..Default::default()
            };
        }
        st.calm = all_well;
        st.cleared.retain(|k| over.contains(k));
        st.reread.retain(|k| over.contains(k));
        let full = st
            .last_full
            .is_none_or(|t| now.duration_since(t) >= self.ttl * FULL_SCAN_EVERY_TTLS);
        let list = full || over.iter().any(|k| !st.cleared.contains(k));
        let owned: HashSet<String> = lock(&self.owned).keys().cloned().collect();
        let mut out: Vec<String> = st
            .loose
            .iter()
            .filter(|id| id.starts_with(scope) && !owned.contains(*id))
            .filter(|id| st.retry_at.get(*id).is_none_or(|t| *t <= now))
            .cloned()
            .collect();
        let wall = sieveplate_store::fencing::wall_ms();
        // Leases of a build before node sessions say themselves when they
        // lapse, so no ended session points at them.
        let lapsed: Vec<String> = st
            .leases
            .iter()
            .filter(|(_, s)| {
                matches!(s, LeaseState::Timed { expires_wall_ms } if *expires_wall_ms <= wall)
            })
            .map(|(id, _)| id)
            .filter(|id| !owned.contains(*id))
            .filter(|id| st.retry_at.get(*id).is_none_or(|t| *t <= now))
            .cloned()
            .collect();
        if !list && lapsed.is_empty() {
            return Ok(out);
        }
        let round = st.round;
        let mut known_free: Vec<(String, bool)> = Vec::new();
        if full {
            st.last_full = Some(now);
            st.round += 1;
        }
        // Cells of an ended session that earlier scans have seen can be taken
        // right away; the listing, which finds any others, takes a while on a
        // slow bucket and is left to the next pass.
        if !full {
            for (id, s) in &st.leases {
                let bound_to_over = match s {
                    LeaseState::Bound { node, sid } => over
                        .iter()
                        .find(|(n, s)| n == node && s == sid)
                        .map(|(n, _)| *n == self.id),
                    _ => None,
                };
                if let Some(was_mine) = bound_to_over.filter(|_| !owned.contains(id)) {
                    known_free.push((id.clone(), was_mine));
                }
            }
            for (id, was_mine) in known_free {
                if self.my_turn(&mut st, &id, was_mine, &live, now) && !out.contains(&id) {
                    out.push(id);
                }
            }
            if !out.is_empty() {
                return Ok(out);
            }
        }
        let known = st.leases.clone();
        // A cell can have moved to a session that has ended since, and this
        // node still remember it with the node that gave it away. Each node
        // looks at the cells it would take first.
        let reread = over.iter().any(|k| !st.reread.contains(k));
        st.reread.extend(over.iter().cloned());
        drop(st);
        if full {
            dir.sweep_ended();
        }

        // Bucket reads without the scan state locked.
        let ids: Vec<String> = if list {
            self.bucket
                // Leases this node knows are not read again just to list them.
                .list_candidates(&format!("lease/{scope}"))
                .map_err(|e| CellError::Store(e.to_string()))?
                .0
                .into_iter()
                .filter_map(|k| k.strip_prefix("lease/").map(str::to_string))
                .filter(|id| !owned.contains(id))
                .collect()
        } else {
            lapsed
        };
        let is_over = |n: &String, s: &String| over.contains(&(n.clone(), s.clone()));
        let to_read: Vec<&String> = ids
            .iter()
            .filter(|id| match known.get(*id) {
                None => true,
                Some(LeaseState::Timed { expires_wall_ms }) => *expires_wall_ms <= wall,
                Some(LeaseState::Bound { node, sid }) if is_over(node, sid) => false,
                // Every lease is re-read now and then by one node, a
                // different one each round.
                Some(LeaseState::Bound { .. }) => {
                    let rank = takeover_rank(&live, &self.id, id) as u64;
                    (reread && rank == 0) || (full && rank == round % live.len() as u64)
                }
                Some(_) => false,
            })
            .collect();
        let workers = to_read.len().div_ceil(8).clamp(1, SCAN_READERS);
        let read_ok = std::sync::atomic::AtomicBool::new(true);
        let read: Vec<(String, Option<LeaseState>)> = std::thread::scope(|sc| {
            let hs: Vec<_> = (0..workers)
                .map(|w| {
                    let (to_read, read_ok) = (&to_read, &read_ok);
                    sc.spawn(move || {
                        let mut got = Vec::new();
                        for id in to_read.iter().skip(w).step_by(workers) {
                            match lease_state(self.bucket.as_ref(), id) {
                                Ok(s) => got.push(((*id).clone(), s)),
                                Err(_) => {
                                    read_ok.store(false, std::sync::atomic::Ordering::Relaxed)
                                }
                            }
                        }
                        got
                    })
                })
                .collect();
            hs.into_iter()
                .flat_map(|h| h.join().unwrap_or_default())
                .collect()
        });

        let mut st = lock(&self.scan);
        for (id, s) in read {
            match s {
                Some(s) => st.leases.insert(id, s),
                None => st.leases.remove(&id),
            };
        }
        let mut still_bound: HashSet<(String, String)> = HashSet::new();
        let mut free: Vec<String> = Vec::new();
        for id in ids {
            let is_free = match st.leases.get(&id) {
                Some(LeaseState::Released) => true,
                Some(LeaseState::Timed { expires_wall_ms }) => {
                    let lapsed = *expires_wall_ms <= wall;
                    // Its node is gone: look for cells of it that no full
                    // scan has listed yet.
                    if lapsed && !list && !st.free_since.contains_key(&id) {
                        st.last_full = None;
                    }
                    lapsed
                }
                Some(LeaseState::Bound { node, sid: s }) => {
                    // Bound to the current session but not served here: being
                    // created or adopted right now, or in `loose`.
                    if dir.is_own(node, s) {
                        false
                    } else {
                        let o = is_over(node, s);
                        if o {
                            still_bound.insert((node.clone(), s.clone()));
                        }
                        o
                    }
                }
                _ => false,
            };
            if is_free {
                free.push(id);
            } else {
                st.free_since.remove(&id);
            }
        }
        if read_ok.load(std::sync::atomic::Ordering::Relaxed) {
            for k in over {
                if !still_bound.contains(&k) {
                    st.cleared.insert(k);
                }
            }
        }
        for id in free {
            let was_mine = matches!(st.leases.get(&id), Some(LeaseState::Bound { node, .. }) if *node == self.id);
            if self.my_turn(&mut st, &id, was_mine, &live, now) && !out.contains(&id) {
                out.push(id);
            }
        }
        Ok(out)
    }

    /// Should this node take the free cell `id` now? The preferred node goes
    /// first and the others wait their turn, so survivors do not all race
    /// for every cell. Cells of an earlier life of this node (`was_mine`)
    /// come back to it.
    fn my_turn(
        &self,
        st: &mut ScanState,
        id: &str,
        was_mine: bool,
        live: &[String],
        now: Instant,
    ) -> bool {
        let since = *st.free_since.entry(id.to_string()).or_insert(now);
        let rank = if was_mine {
            0
        } else {
            takeover_rank(live, &self.id, id) as u32
        };
        now.duration_since(since) >= self.ttl / 2 * rank
            && st.retry_at.get(id).is_none_or(|t| *t <= now)
    }

    /// Something keeps this node from taking cells over. Worth a warning
    /// when it lasts, but not one per scan.
    fn scan_trouble(&self, what: &str, e: &dyn std::fmt::Display) {
        let mut st = lock(&self.scan);
        let now = Instant::now();
        let since = *st.trouble_since.get_or_insert(now);
        let quiet = st
            .warned
            .is_some_and(|t| now.duration_since(t) < Duration::from_secs(10));
        if now.duration_since(since) >= self.ttl && !quiet {
            st.warned = Some(now);
            drop(st);
            tracing::warn!(node = %self.id, error = %e, "cluster: {what} keeps failing");
        } else {
            tracing::debug!(node = %self.id, error = %e, "cluster: {what} failed");
        }
    }

    /// One failover pass: adopt the cells under `scope` that lost their
    /// owner (its session lapsed and stayed lapsed for the confirmed-loss
    /// hold, or it released them) and whose turn it is on this node, up to
    /// `parallel` adoptions at once. Several nodes may run this
    /// concurrently: the lease claim is a conditional write, so each cell
    /// gets exactly one new owner. Returns the ids adopted by this node in
    /// this pass.
    pub async fn adopt_orphans(self: &Arc<Self>, scope: &str, parallel: usize) -> Vec<String> {
        if self.is_dead() {
            return Vec::new();
        }
        let me = self.clone();
        let sc = scope.to_string();
        let cands = match tokio::task::spawn_blocking(move || me.orphan_candidates(&sc)).await {
            Ok(Ok(c)) => c,
            Ok(Err(e)) => {
                self.scan_trouble("the scan for cells without an owner", &e);
                return Vec::new();
            }
            Err(_) => return Vec::new(),
        };
        if !cands.is_empty() {
            lock(&self.scan).calm = false;
        }
        let sem = Arc::new(tokio::sync::Semaphore::new(parallel.max(1)));
        let mut js = tokio::task::JoinSet::new();
        for id in cands {
            let node = self.clone();
            let sem = sem.clone();
            js.spawn(async move {
                let _permit = sem.acquire().await.ok()?;
                node.adopt_one(id).await
            });
        }
        let mut adopted = Vec::new();
        while let Some(r) = js.join_next().await {
            if let Ok(Some(id)) = r {
                adopted.push(id);
            }
        }
        adopted
    }

    async fn adopt_one(&self, id: String) -> Option<String> {
        let _g = self.cell_lock(&id).write_owned().await;
        self.adopt_locked(&id).await.then_some(id)
    }

    /// Try once to take a free cell over. The caller holds its cell lock.
    pub(crate) async fn adopt_locked(&self, id: &str) -> bool {
        let Some((vat, name)) = id.split_once('/') else {
            return false;
        };
        if self.is_dead() || self.incarnation(vat, name).is_some() {
            return false;
        }
        let refused = match self.claim_async(id, None).await {
            Ok((lease, bytes)) => match self.finish_adopt(lease, bytes).await {
                Ok(_) => None,
                // E.g. no checkpoint (a deleted cell): back off this id.
                Err(e) => {
                    tracing::debug!(cell = %id, error = %e, "cluster: adoption failed");
                    lock(&self.scan)
                        .retry_at
                        .insert(id.to_string(), Instant::now() + ORPHAN_RETRY);
                    Some(false)
                }
            },
            Err(FenceError::Obj(_) | FenceError::Codec(_)) => {
                // The claim may have landed without an answer: this node
                // has to look after the cell, nobody else can tell.
                lock(&self.scan).loose.insert(id.to_string());
                Some(false)
            }
            Err(FenceError::LossHold { .. }) => Some(false),
            // Somebody else has it (or is taking it).
            Err(_) => Some(true),
        };
        let mut st = lock(&self.scan);
        match refused {
            None => {
                st.leases.remove(id);
                st.free_since.remove(id);
                st.retry_at.remove(id);
                st.loose.remove(id);
                true
            }
            Some(taken) => {
                if taken {
                    // Read afresh on the next listing.
                    st.leases.remove(id);
                    st.loose.remove(id);
                }
                false
            }
        }
    }

    // ---- for moves ([`crate::balance`]) ----

    pub(crate) fn owns(&self, id: &str) -> bool {
        lock(&self.owned).contains_key(id)
    }

    pub(crate) fn owned_ids(&self, scope: &str) -> Vec<String> {
        let owned = lock(&self.owned);
        let ids = owned.keys().filter(|id| id.starts_with(scope));
        ids.cloned().collect()
    }

    /// The lease of a cell this node serves right now.
    pub(crate) fn valid_lease(&self, id: &str) -> Option<BoundLease> {
        let (vat, name) = id.split_once('/')?;
        if !self.serves(vat, name) {
            return None;
        }
        lock(&self.owned).get(id).cloned()
    }

    /// The last scan found nothing to take over.
    pub(crate) fn is_calm(&self) -> bool {
        lock(&self.scan).calm
    }

    /// Serve a cell no more. Its copy here is still to be dropped.
    pub(crate) fn stop_owning(&self, id: &str) {
        lock(&self.owned).remove(id);
        self.mail.forget(id);
    }

    /// Take a cell that nobody else knows to be free, unless somebody has
    /// claimed it `after` this long.
    pub(crate) fn look_after(&self, id: &str, after: Duration) {
        let mut st = lock(&self.scan);
        st.leases.remove(id);
        st.retry_at.insert(id.to_string(), Instant::now() + after);
        st.loose.insert(id.to_string());
    }

    pub(crate) async fn drop_copy(&self, vat: &str, name: &str) {
        if self.host.destroy_cell_deferred(vat, name).await.is_err() {
            lock(&self.stale).insert((vat.to_string(), name.to_string()));
        }
    }

    /// Run [`ClusterNode::adopt_orphans`] every `every` until the node
    /// crashes or is dropped: automatic takeover of a dead node's cells.
    pub fn start_failover(
        self: &Arc<Self>,
        scope: &str,
        every: Duration,
        parallel: usize,
    ) -> tokio::task::JoinHandle<()> {
        self.start_mail();
        let me = Arc::downgrade(self);
        let scope = scope.to_string();
        tokio::spawn(async move {
            let mut pause = every;
            loop {
                tokio::time::sleep(pause).await;
                let Some(node) = me.upgrade() else { break };
                if node.is_dead() {
                    break;
                }
                let got = node.adopt_orphans(&scope, parallel).await;
                // (Not later than a lost node's cells can be taken over.)
                pause = lock(&node.scan).look_again.map_or(every, |t| t.min(every));
                if !got.is_empty() {
                    tracing::info!(node = %node.id, adopted = got.len(), "failover: adopted orphaned cells");
                }
            }
        })
    }

    /// Destroy local copies left by failed handoff destroys.
    pub async fn gc_stale(&self) -> usize {
        let items: Vec<_> = self.stale.lock().unwrap().iter().cloned().collect();
        let mut n = 0;
        for (v, c) in items {
            if self.incarnation(&v, &c).is_none()
                && self.host.destroy_cell_deferred(&v, &c).await.is_ok()
            {
                self.stale.lock().unwrap().remove(&(v, c));
                n += 1;
            }
        }
        n
    }

    /// Live (active) cell count on this host.
    pub async fn live_cells(&self) -> usize {
        self.host
            .cells_status()
            .await
            .iter()
            .filter(|c| c.state == "active")
            .count()
    }

    /// Publish this node's load into the bucket.
    pub async fn publish_load(&self) -> Result<(), CellError> {
        let r = LoadReport {
            node: self.id.clone(),
            live_cells: self.live_cells().await,
            owned_cells: self.owned.lock().unwrap().len(),
            at_ms: sieveplate_store::fencing::wall_ms(),
        };
        let b = serde_json::to_vec(&r).map_err(|e| CellError::Store(e.to_string()))?;
        self.bucket
            .put(&format!("load/{}", self.id), &b, PutCond::None)
            .map_err(|e| CellError::Store(e.to_string()))?;
        Ok(())
    }

    /// Read every published load report.
    pub fn load_reports(&self) -> Vec<LoadReport> {
        let mut out = Vec::new();
        for k in self.bucket.list("load/").unwrap_or_default() {
            if let Ok(Some((b, _))) = self.bucket.get(&k) {
                if let Ok(r) = serde_json::from_slice::<LoadReport>(&b) {
                    out.push(r);
                }
            }
        }
        out
    }
}

/// Outcome of a handoff.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandoffOutcome {
    pub incarnation: u64,
    /// Source destroy failed; an inert copy remains until `gc_stale`.
    pub stale_copy_left: bool,
}

/// Move ownership of a cell from `from` to `to` through the bucket.
pub async fn handoff(
    from: &ClusterNode,
    to: &ClusterNode,
    vat: &str,
    name: &str,
) -> Result<HandoffOutcome, CellError> {
    let id = cell_id(vat, name);
    let held = from
        .owned
        .lock()
        .unwrap()
        .get(&id)
        .cloned()
        .filter(|l| from.session.is_valid(&l.sid))
        .ok_or_else(|| CellError::Other(format!("{} does not own {id}", from.id)))?;
    from.handing_off.lock().unwrap().insert(id.clone());
    // New calls are refused from here on; those under way finish, and are
    // saved, before the cell is exported.
    let _from = from.cell_lock(&id).write_owned().await;
    let _to = to.cell_lock(&id).write_owned().await;
    let unmark = || {
        from.handing_off.lock().unwrap().remove(&id);
    };

    // 1+2. export + upload under the source incarnation. Failure: rollback.
    let pre = async {
        fp("handoff.export")?;
        let (bytes, _) = from.export_bytes(vat, name).await?;
        fp("handoff.upload")?;
        let (session, l) = (from.session.clone(), held.clone());
        tokio::task::spawn_blocking(move || {
            session.final_checkpoint(&l, &bytes).map_err(fence_err)?;
            fp("handoff.release")
        })
        .await
        .map_err(|e| CellError::Other(format!("handoff task: {e}")))?
    }
    .await;
    if let Err(e) = pre {
        unmark();
        return Err(e);
    }
    from.stop_owning(&id);

    // 3. release. If that gets no answer it may have landed all the same:
    // this copy must not serve again, and the next scan claims afresh.
    let session = from.session.clone();
    let released = tokio::task::spawn_blocking(move || session.release(&held))
        .await
        .map_err(|e| CellError::Other(format!("handoff task: {e}")))
        .and_then(|r| r.map_err(fence_err));
    if let Err(e) = released {
        from.look_after(&id, Duration::ZERO);
        from.drop_copy(vat, name).await;
        unmark();
        return Err(e);
    }

    // 4. target claims (released lease: no hold) + fences.
    let claimed = match fp("handoff.claim") {
        Ok(()) => to.claim_async(&id, None).await.map_err(fence_err),
        Err(e) => Err(e),
    };
    let new_held = match claimed {
        Ok((l, _)) => l,
        Err(e) => {
            let r = from.reclaim_local(&id).await;
            unmark();
            r?;
            return Err(e);
        }
    };

    // 5. target imports from the bucket.
    let imported = async {
        fp("handoff.import")?;
        to.import_from_bucket(&id, new_held.incarnation).await
    }
    .await;
    let post = match imported {
        Ok(p) => p,
        Err(e) => {
            to.release_async(new_held).await;
            let r = from.reclaim_local(&id).await;
            unmark();
            r?;
            return Err(e);
        }
    };
    let inc = new_held.incarnation;
    to.owned.lock().unwrap().insert(id.clone(), new_held);
    to.mail.saved(&id, &post, |_| 0);

    // 6. source destroys its (now inert) copy.
    let destroyed = async {
        fp("handoff.destroy")?;
        from.host.destroy_cell_deferred(vat, name).await
    }
    .await;
    let stale = destroyed.is_err();
    if stale {
        from.stale
            .lock()
            .unwrap()
            .insert((vat.to_string(), name.to_string()));
    }
    unmark();
    Ok(HandoffOutcome {
        incarnation: inc,
        stale_copy_left: stale,
    })
}

/// Where a woken cell should run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PlacementPolicy {
    /// Stay on the current (home) owner.
    Home,
    /// Move to the node that issued the wake.
    Caller,
    /// Move to the node with the fewest live cells (published load).
    LeastLoaded,
}

/// Wake a (possibly sleeping) cell, placing it per `policy`. `nodes` is the
/// cluster; `caller` indexes the node issuing the wake. Returns the index
/// of the node now serving the cell.
pub async fn wake_placed(
    nodes: &[&ClusterNode],
    caller: usize,
    vat: &str,
    name: &str,
    policy: PlacementPolicy,
) -> Result<usize, CellError> {
    let id = cell_id(vat, name);
    let owner = nodes
        .iter()
        .position(|n| n.incarnation(vat, name).is_some())
        .ok_or_else(|| CellError::Other(format!("no live owner for {id}")))?;
    let target = match policy {
        PlacementPolicy::Home => owner,
        PlacementPolicy::Caller => caller,
        PlacementPolicy::LeastLoaded => {
            for n in nodes {
                n.publish_load().await?;
            }
            let reports = nodes[caller].load_reports();
            let load = |i: usize| {
                reports
                    .iter()
                    .find(|r| r.node == nodes[i].id)
                    .map(|r| r.live_cells)
                    .unwrap_or(usize::MAX)
            };
            // Ties stay home (no needless move).
            (0..nodes.len())
                .min_by_key(|&i| (load(i), i != owner))
                .unwrap_or(owner)
        }
    };
    if target != owner {
        handoff(nodes[owner], nodes[target], vat, name).await?;
    }
    nodes[target].host.wake(vat, name).await?;
    Ok(target)
}
