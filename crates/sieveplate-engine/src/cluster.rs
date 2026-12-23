//! Lease-fenced cell ownership across hosts, handoff, and placement at wake.
//!
//! A [`ClusterNode`] wraps one [`Host`] plus a bucket. A node serves a cell
//! only while it holds the cell's lease (monotonic view) and is not in the
//! middle of handing it off; every other node answers
//! [`Route::Redirect`] to the lease holder. Durable state for ownership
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
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sieveplate_core::{CellError, Port};
use sieveplate_store::failpoint;
use sieveplate_store::{CheckpointStore, Held, LeaseConfig, LeaseManager, ObjectStore, PutCond};

use crate::host::{CellSpec, Host};
use crate::objtier::{cell_id, decode_export, encode_export, fence_err};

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
    leases: LeaseManager,
    ckpts: Arc<CheckpointStore>,
    owned: Mutex<HashMap<String, Held>>,
    handing_off: Mutex<HashSet<String>>,
    stale: Mutex<HashSet<(String, String)>>,
    dead: std::sync::atomic::AtomicBool,
    /// Per-cell serialization of [`ClusterNode::call_durable`] (two
    /// concurrent checkpoints of one cell could land out of order).
    cell_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Orphan scan cache: lease id -> wall ms until which its holder's
    /// record was seen valid (not re-read before then).
    seen_valid: Mutex<HashMap<String, u64>>,
    /// Renewal cadence for [`ClusterNode::start_renewal`] (ttl / 3).
    renew_every: Duration,
    /// Lease TTL (also the lifetime of this node's `alive/` record).
    ttl: Duration,
    /// Orphan scan cache: lease id -> holder last seen in its record.
    holders: Mutex<HashMap<String, String>>,
    /// Orphan scan cache: node -> wall ms until which its `alive/` record
    /// was seen valid.
    alive_until: Mutex<HashMap<String, u64>>,
    /// Wall ms of the last orphan scan that read every foreign lease.
    last_full_scan: std::sync::atomic::AtomicU64,
}

/// Node liveness record (`alive/<node>`), refreshed with every renewal
/// pass. Orphan scans skip the leases of nodes whose record is fresh, so a
/// scan costs O(nodes) bucket reads instead of O(cells in the cluster).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AliveRecord {
    pub node: String,
    pub expires_wall_ms: u64,
}

/// A scan reads EVERY foreign lease at least this many TTLs apart, so a
/// lease that lapsed while its holder stayed alive (a renewal that failed
/// for one cell, a release without a claimant) is still adopted.
pub const FULL_SCAN_EVERY_TTLS: u32 = 10;

/// Upper bound on concurrent lease renewals in [`ClusterNode::renew_all`].
pub const RENEW_PARALLEL: usize = 16;
/// Back-off before an orphan whose adoption failed is tried again.
/// Most lease reads one orphan scan runs at once.
const SCAN_READERS: usize = 32;
const ORPHAN_RETRY_MS: u64 = 5_000;

fn fp(name: &str) -> Result<(), CellError> {
    failpoint::check(name).map_err(CellError::Other)
}

impl ClusterNode {
    pub fn new(host: Arc<Host>, bucket: Arc<dyn ObjectStore>, cfg: LeaseConfig) -> Self {
        let id = host.host.clone();
        let renew_every = (cfg.ttl / 3).max(Duration::from_millis(5));
        Self {
            renew_every,
            ttl: cfg.ttl,
            holders: Mutex::new(HashMap::new()),
            alive_until: Mutex::new(HashMap::new()),
            last_full_scan: std::sync::atomic::AtomicU64::new(0),
            leases: LeaseManager::new(bucket.clone(), &id, cfg),
            ckpts: Arc::new(CheckpointStore::with_background_deletes(bucket.clone())),
            id,
            host,
            bucket,
            owned: Mutex::new(HashMap::new()),
            handing_off: Mutex::new(HashSet::new()),
            stale: Mutex::new(HashSet::new()),
            dead: std::sync::atomic::AtomicBool::new(false),
            cell_locks: Mutex::new(HashMap::new()),
            seen_valid: Mutex::new(HashMap::new()),
        }
    }

    /// Cells this node owns right now.
    pub fn owned_count(&self) -> usize {
        self.owned.lock().unwrap().len()
    }

    pub fn leases(&self) -> &LeaseManager {
        &self.leases
    }

    pub fn checkpoints(&self) -> &CheckpointStore {
        &self.ckpts
    }

    fn is_dead(&self) -> bool {
        self.dead.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Simulate a crash: stop serving and renewing WITHOUT releasing
    /// leases (other nodes must wait out expiry + confirmed-loss hold).
    pub async fn crash(&self) {
        self.dead.store(true, std::sync::atomic::Ordering::SeqCst);
        self.owned.lock().unwrap().clear();
        self.host.shutdown().await;
    }

    /// Graceful leave: write a last checkpoint of every owned cell, release
    /// its lease and stop serving, so other nodes can claim the cells at
    /// once instead of waiting out the lease and the loss hold. Returns how
    /// many leases were released. A cell whose last checkpoint fails keeps
    /// its lease (it lapses as after a crash: the bucket still holds the
    /// last acknowledged state).
    pub async fn leave(&self) -> usize {
        let held: Vec<Held> = self.owned.lock().unwrap().values().cloned().collect();
        let mut released = 0;
        for h in held {
            let Some((vat, name)) = h.id.split_once('/') else {
                continue;
            };
            let (vat, name) = (vat.to_string(), name.to_string());
            if self.checkpoint(&vat, &name).await.is_err() {
                continue;
            }
            self.owned.lock().unwrap().remove(&h.id);
            if self.leases.release(&h).is_ok() {
                released += 1;
            }
        }
        self.dead.store(true, std::sync::atomic::Ordering::SeqCst);
        // Mark this node gone, so orphan scans read its (released) leases
        // now instead of skipping them while its liveness record is fresh.
        let gone = AliveRecord {
            node: self.id.clone(),
            expires_wall_ms: 0,
        };
        if let Ok(b) = serde_json::to_vec(&gone) {
            let _ = self
                .bucket
                .put(&format!("alive/{}", self.id), &b, PutCond::None);
        }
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
            .filter(|h| h.is_valid())
            .map(|h| h.incarnation)
    }

    /// Routing decision for a cell.
    pub fn route(&self, vat: &str, name: &str) -> Route {
        if self.is_dead() {
            return Route::Unowned;
        }
        let id = cell_id(vat, name);
        let handing = self.handing_off.lock().unwrap().contains(&id);
        if !handing && self.incarnation(vat, name).is_some() {
            return Route::Local;
        }
        match self.leases.owner(&id) {
            Ok(Some(h)) if h != self.id => Route::Redirect(h),
            _ => Route::Unowned,
        }
    }

    /// True iff this node would serve the cell now.
    pub fn serves(&self, vat: &str, name: &str) -> bool {
        self.route(vat, name) == Route::Local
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
        match self.route(vat, name) {
            Route::Local => {
                self.host
                    .fabric
                    .call(
                        Port::new(&self.host.host, vat, name),
                        kind,
                        payload,
                        Duration::from_secs(5),
                    )
                    .await
            }
            Route::Redirect(h) => Err(CellError::Other(format!("redirect:{h}"))),
            Route::Unowned => Err(CellError::Other("unowned".into())),
        }
    }

    /// Durable call: run the turn, then checkpoint the cell to the bucket
    /// under this node's incarnation, and return the reply only after the
    /// bucket acknowledged. A reply therefore means the write survives the
    /// loss of this node (it is in every checkpoint a new owner imports).
    ///
    /// Calls on one cell are serialized here (turn + checkpoint), so a
    /// slower checkpoint of older state can never overwrite a newer one.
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
        let id = cell_id(vat, name);
        let lock = self
            .cell_locks
            .lock()
            .unwrap()
            .entry(id.clone())
            .or_default()
            .clone();
        let _g = lock.lock().await;
        let reply = self.call(vat, name, kind, payload).await?;
        match self.ack_checkpoint(vat, name, &id).await {
            Ok(()) => Ok(reply),
            Err(e) => {
                // The turn ran but was not made durable, so the caller gets
                // an error. Keeping the cell would serve (and later
                // checkpoint) a change the caller was told failed, and a
                // retry would apply it twice. Give the cell up instead: its
                // next owner (possibly this node again) starts from the
                // last acknowledged checkpoint.
                self.abandon(vat, name, &id).await;
                Err(e)
            }
        }
    }

    async fn ack_checkpoint(&self, vat: &str, name: &str, id: &str) -> Result<(), CellError> {
        let inc = self
            .incarnation(vat, name)
            .ok_or_else(|| CellError::Other(format!("lost ownership of {id} before ack")))?;
        let e = self.host.export_cell(vat, name).await?;
        let bytes = encode_export(&e)?;
        let (ckpts, id) = (self.ckpts.clone(), id.to_string());
        tokio::task::spawn_blocking(move || ckpts.put(&id, inc, &bytes))
            .await
            .map_err(|e| CellError::Other(format!("checkpoint task: {e}")))?
            .map(|_| ())
            .map_err(fence_err)
    }

    /// Stop owning and serving a cell whose in-memory state may be ahead of
    /// its last acknowledged checkpoint: drop the local copy and release
    /// the lease (best effort; if the store is unreachable the lease simply
    /// lapses).
    async fn abandon(&self, vat: &str, name: &str, id: &str) {
        let held = self.owned.lock().unwrap().remove(id);
        if self.host.destroy_cell(vat, name).await.is_err() {
            self.stale
                .lock()
                .unwrap()
                .insert((vat.to_string(), name.to_string()));
        }
        if let Some(h) = held {
            let _ = self.leases.release(&h);
        }
        tracing::warn!(cell = %id, "cluster: write not made durable; cell given up for re-adoption from its last checkpoint");
    }

    fn claim_and_fence(&self, id: &str, timeout: Option<Duration>) -> Result<Held, CellError> {
        let held = match timeout {
            Some(t) => self.leases.claim_blocking(id, t),
            None => self.leases.claim(id),
        }
        .map_err(fence_err)?;
        // Claim-time guard: raise the HWM before reading state.
        self.ckpts.fence(id, held.incarnation).map_err(fence_err)?;
        Ok(held)
    }

    /// Create a new cell owned by this node and checkpoint it durably.
    pub async fn create(&self, spec: &CellSpec) -> Result<(), CellError> {
        let id = cell_id(&spec.vat, &spec.name);
        let held = self.claim_and_fence(&id, None)?;
        self.owned.lock().unwrap().insert(id, held);
        self.host.create_cell(spec).await?;
        self.checkpoint(&spec.vat, &spec.name).await?;
        Ok(())
    }

    /// Durable checkpoint under this node's incarnation (ack after the
    /// bucket confirmed). Fails if the lease is not validly held.
    pub async fn checkpoint(&self, vat: &str, name: &str) -> Result<u64, CellError> {
        let inc = self
            .incarnation(vat, name)
            .ok_or_else(|| CellError::Other(format!("not owner of {vat}/{name}")))?;
        let e = self.host.export_cell(vat, name).await?;
        self.ckpts
            .put(&cell_id(vat, name), inc, &encode_export(&e)?)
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
        let held = self.claim_and_fence(&id, timeout)?;
        self.finish_adopt(vat, name, held).await
    }

    /// Second half of [`ClusterNode::adopt`]: the lease is claimed and the
    /// HWM fenced; import the latest checkpoint and start serving.
    async fn finish_adopt(&self, vat: &str, name: &str, held: Held) -> Result<u64, CellError> {
        let id = cell_id(vat, name);
        let inc = held.incarnation;
        let res = self.import_from_bucket(&id).await;
        match res {
            Ok(()) => {
                // The import can outlast a short lease: renew before
                // claiming ownership, so `adopt` never returns success with
                // a lease that already lapsed. If renewal fails the lease
                // is gone (fenced or taken): drop the imported copy.
                match self.leases.renew(&held) {
                    Ok(fresh) => {
                        self.owned.lock().unwrap().insert(id, fresh);
                        Ok(inc)
                    }
                    Err(e) => {
                        let _ = self.host.destroy_cell(vat, name).await;
                        Err(fence_err(e))
                    }
                }
            }
            Err(e) => {
                let _ = self.leases.release(&held);
                Err(e)
            }
        }
    }

    async fn import_from_bucket(&self, id: &str) -> Result<(), CellError> {
        let (_, _, bytes) = self
            .ckpts
            .get(id)
            .map_err(fence_err)?
            .ok_or_else(|| CellError::Store(format!("no checkpoint for {id}")))?;
        let export = decode_export(&bytes)?;
        let (vat, name) = (export.vat.clone(), export.cell.name.clone());
        // A leftover local copy (e.g. failed destroy earlier) is replaced.
        if self
            .host
            .cells_status()
            .await
            .iter()
            .any(|c| c.vat == vat && c.name == name)
        {
            self.host.destroy_cell(&vat, &name).await?;
        }
        self.stale.lock().unwrap().remove(&(vat, name));
        self.host.import_cell(export).await?;
        Ok(())
    }

    /// Re-claim a cell whose live copy is still here (handoff rollback
    /// after this node released). State is NOT re-imported: the local
    /// copy equals the uploaded checkpoint.
    fn reclaim_local(&self, id: &str) -> Result<(), CellError> {
        let held = self.claim_and_fence(id, Some(Duration::from_secs(30)))?;
        self.owned.lock().unwrap().insert(id.to_string(), held);
        Ok(())
    }

    /// Renew every held lease in the background, every ttl/3, until the
    /// node crashes or is dropped. Without this (or a caller-driven
    /// [`ClusterNode::renew_all`] loop) a node loses its leases after one
    /// TTL and, correctly, stops serving.
    pub fn start_renewal(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let me = Arc::downgrade(self);
        let every = self.renew_every;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let Some(node) = me.upgrade() else { break };
                if node.is_dead() {
                    break;
                }
                // Bucket I/O: off the async workers.
                let _ = tokio::task::spawn_blocking(move || node.renew_all()).await;
            }
        })
    }

    /// Renew every held lease; drop (and stop serving) any that were lost.
    /// Renewals run in parallel (up to [`RENEW_PARALLEL`] threads): with
    /// hundreds of cells a sequential pass of bucket round trips can take
    /// longer than the lease TTL, and every lease would lapse.
    pub fn renew_all(&self) -> Vec<String> {
        // Liveness record first: peers skip this node's leases while it is
        // fresh. It never grants anything (every claim is still a
        // conditional write on the lease itself); it only saves reads.
        self.publish_alive();
        let held: Vec<Held> = self.owned.lock().unwrap().values().cloned().collect();
        if held.is_empty() {
            return Vec::new();
        }
        let n = held.len().div_ceil(RENEW_PARALLEL).max(1);
        let results: Vec<(String, Result<Held, sieveplate_store::FenceError>)> =
            std::thread::scope(|sc| {
                let hs: Vec<_> = held
                    .chunks(n)
                    .map(|chunk| {
                        sc.spawn(move || {
                            chunk
                                .iter()
                                .map(|h| (h.id.clone(), self.leases.renew(h)))
                                .collect::<Vec<_>>()
                        })
                    })
                    .collect();
                hs.into_iter()
                    .flat_map(|h| h.join().unwrap_or_default())
                    .collect()
            });
        let mut lost = Vec::new();
        let mut owned = self.owned.lock().unwrap();
        for (id, r) in results {
            match r {
                Ok(fresh) => {
                    // Only if nobody replaced/removed the entry meanwhile.
                    if let Some(cur) = owned.get(&id) {
                        if cur.incarnation == fresh.incarnation {
                            owned.insert(id, fresh);
                        }
                    }
                }
                Err(_) => {
                    // Lost, unless the entry was replaced meanwhile.
                    let replaced = owned
                        .get(&id)
                        .zip(held.iter().find(|h| h.id == id))
                        .is_some_and(|(cur, old)| cur.incarnation != old.incarnation);
                    if !replaced {
                        owned.remove(&id);
                        lost.push(id);
                    }
                }
            }
        }
        lost
    }

    /// Write this node's `alive/` record (expires one TTL from now).
    fn publish_alive(&self) {
        if self.is_dead() {
            return;
        }
        let r = AliveRecord {
            node: self.id.clone(),
            expires_wall_ms: sieveplate_store::fencing::wall_ms() + self.ttl.as_millis() as u64,
        };
        if let Ok(b) = serde_json::to_vec(&r) {
            let _ = self
                .bucket
                .put(&format!("alive/{}", self.id), &b, PutCond::None);
        }
    }

    /// Wall ms until which `node`'s liveness record is valid (0: unknown
    /// or lapsed). Records are cached until their expiry.
    fn alive_until(&self, node: &str, now: u64) -> u64 {
        if let Some(u) = self.alive_until.lock().unwrap().get(node) {
            if *u > now {
                return *u;
            }
        }
        let until = match self.bucket.get(&format!("alive/{node}")) {
            Ok(Some((b, _))) => serde_json::from_slice::<AliveRecord>(&b)
                .map(|r| r.expires_wall_ms)
                .unwrap_or(0),
            _ => 0,
        };
        // Re-read at least every TTL/4 even while valid: a node that left
        // gracefully marks its record expired, and peers should notice
        // that well before the old expiry.
        let recheck = now + (self.ttl.as_millis() as u64 / 4).max(1);
        self.alive_until
            .lock()
            .unwrap()
            .insert(node.to_string(), until.min(recheck));
        until
    }

    /// Lease ids under `lease/<scope>` that look free or lapsed and that
    /// this node does not own. Records seen valid are cached until their
    /// expiry, and leases whose last-seen holder has a fresh `alive/`
    /// record are skipped, so a scan costs one LIST, one GET per node whose
    /// liveness record expired, and one GET per lease of a node that may be
    /// dead. Every [`FULL_SCAN_EVERY_TTLS`] TTLs a scan reads every foreign
    /// lease anyway.
    fn orphan_candidates(&self, scope: &str) -> Result<Vec<String>, CellError> {
        let keys = self
            .bucket
            .list(&format!("lease/{scope}"))
            .map_err(|e| CellError::Store(e.to_string()))?;
        let now = sieveplate_store::fencing::wall_ms();
        let full_every = self.ttl.as_millis() as u64 * FULL_SCAN_EVERY_TTLS as u64;
        let last_full = self
            .last_full_scan
            .load(std::sync::atomic::Ordering::Relaxed);
        let full = now.saturating_sub(last_full) >= full_every;
        if full {
            self.last_full_scan
                .store(now, std::sync::atomic::Ordering::Relaxed);
        }
        let holders: HashMap<String, String> = if full {
            HashMap::new()
        } else {
            self.holders.lock().unwrap().clone()
        };
        let mut live_nodes: HashMap<String, bool> = HashMap::new();
        let owned: HashSet<String> = self.owned.lock().unwrap().keys().cloned().collect();
        let mut todo = Vec::new();
        for k in keys {
            let Some(id) = k.strip_prefix("lease/") else {
                continue;
            };
            if owned.contains(id) {
                continue;
            }
            // Holder last seen: alive -> skip; gone (left or lapsed) ->
            // read now, even if the lease itself was cached as valid
            // (a node that left released its leases before its expiry).
            if let Some(h) = holders.get(id) {
                let live = *live_nodes
                    .entry(h.clone())
                    .or_insert_with(|| h != &self.id && self.alive_until(h, now) > now);
                if live {
                    continue;
                }
                todo.push(id.to_string());
                continue;
            }
            if self
                .seen_valid
                .lock()
                .unwrap()
                .get(id)
                .is_some_and(|until| *until > now)
            {
                continue;
            }
            todo.push(id.to_string());
        }
        // Read the remaining leases concurrently: live owners keep pushing
        // their expiry forward, so nearly every foreign lease is re-read on
        // every scan, and one-by-one reads made a scan of a few hundred
        // leases on a loaded bucket take seconds -- all of it added to the
        // takeover time.
        let workers = todo.len().div_ceil(8).clamp(1, SCAN_READERS);
        let mut buckets: Vec<Vec<String>> = vec![Vec::new(); workers];
        for (i, id) in todo.into_iter().enumerate() {
            buckets[i % workers].push(id);
        }
        let mut out = Vec::new();
        let read_bucket = |ids: Vec<String>| {
            let mut expired = Vec::new();
            for id in ids {
                match self.leases.read(&id) {
                    Ok(Some((r, _))) if !r.released && r.expires_wall_ms > now => {
                        self.holders
                            .lock()
                            .unwrap()
                            .insert(id.clone(), r.holder.clone());
                        self.seen_valid
                            .lock()
                            .unwrap()
                            .insert(id, r.expires_wall_ms);
                    }
                    Ok(Some(_)) => {
                        self.holders.lock().unwrap().remove(&id);
                        expired.push(id)
                    }
                    Ok(None) | Err(_) => {}
                }
            }
            expired
        };
        if workers == 1 {
            for b in buckets {
                out.extend(read_bucket(b));
            }
        } else {
            std::thread::scope(|sc| {
                let hs: Vec<_> = buckets
                    .into_iter()
                    .map(|b| sc.spawn(|| read_bucket(b)))
                    .collect();
                for h in hs {
                    if let Ok(v) = h.join() {
                        out.extend(v);
                    }
                }
            });
        }
        Ok(out)
    }

    /// One failover pass: adopt every cell under `scope` whose lease lapsed
    /// (after the confirmed-loss hold) or was released, up to `parallel`
    /// adoptions at once. Several nodes may run this concurrently: the
    /// lease claim is a conditional write, so each cell gets exactly one
    /// new owner. Returns the ids adopted by this node in this pass.
    pub async fn adopt_orphans(self: &Arc<Self>, scope: &str, parallel: usize) -> Vec<String> {
        if self.is_dead() {
            return Vec::new();
        }
        let me = self.clone();
        let sc = scope.to_string();
        let cands = match tokio::task::spawn_blocking(move || me.orphan_candidates(&sc)).await {
            Ok(Ok(c)) => c,
            _ => return Vec::new(),
        };
        let sem = Arc::new(tokio::sync::Semaphore::new(parallel.max(1)));
        let mut js = tokio::task::JoinSet::new();
        for id in cands {
            let node = self.clone();
            let sem = sem.clone();
            js.spawn(async move {
                let _permit = sem.acquire().await.ok()?;
                let (vat, name) = id.split_once('/')?;
                let (vat, name) = (vat.to_string(), name.to_string());
                let n2 = node.clone();
                let cid = id.clone();
                // claim (+ loss hold bookkeeping) and fence: bucket I/O
                let held = tokio::task::spawn_blocking(move || n2.claim_and_fence(&cid, None))
                    .await
                    .ok()?
                    .ok()?;
                node.seen_valid.lock().unwrap().remove(&id);
                if node.finish_adopt(&vat, &name, held).await.is_err() {
                    // e.g. no checkpoint (a deleted cell): back off this id
                    let until = sieveplate_store::fencing::wall_ms() + ORPHAN_RETRY_MS;
                    // Forget the holder so the back-off below applies.
                    node.holders.lock().unwrap().remove(&id);
                    node.seen_valid.lock().unwrap().insert(id, until);
                    return None;
                }
                Some(id)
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

    /// Run [`ClusterNode::adopt_orphans`] every `every` until the node
    /// crashes or is dropped: automatic takeover of a dead node's cells.
    pub fn start_failover(
        self: &Arc<Self>,
        scope: &str,
        every: Duration,
        parallel: usize,
    ) -> tokio::task::JoinHandle<()> {
        let me = Arc::downgrade(self);
        let scope = scope.to_string();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let Some(node) = me.upgrade() else { break };
                if node.is_dead() {
                    break;
                }
                let got = node.adopt_orphans(&scope, parallel).await;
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
            if self.incarnation(&v, &c).is_none() && self.host.destroy_cell(&v, &c).await.is_ok() {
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
        .filter(|h| h.is_valid())
        .ok_or_else(|| CellError::Other(format!("{} does not own {id}", from.id)))?;
    from.handing_off.lock().unwrap().insert(id.clone());
    let unmark = || {
        from.handing_off.lock().unwrap().remove(&id);
    };

    // 1+2. export + upload under the source incarnation. Failure: rollback.
    let pre = async {
        fp("handoff.export")?;
        let e = from.host.export_cell(vat, name).await?;
        fp("handoff.upload")?;
        from.ckpts
            .put(&id, held.incarnation, &encode_export(&e)?)
            .map_err(fence_err)?;
        fp("handoff.release")?;
        from.leases.release(&held).map_err(fence_err)?;
        Ok::<(), CellError>(())
    }
    .await;
    if let Err(e) = pre {
        unmark();
        return Err(e);
    }
    from.owned.lock().unwrap().remove(&id);

    // 4. target claims (released lease: no hold) + fences.
    let claimed = fp("handoff.claim").and_then(|_| to.claim_and_fence(&id, None));
    let new_held = match claimed {
        Ok(h) => h,
        Err(e) => {
            let r = from.reclaim_local(&id);
            unmark();
            r?;
            return Err(e);
        }
    };

    // 5. target imports from the bucket.
    let imported = async {
        fp("handoff.import")?;
        to.import_from_bucket(&id).await
    }
    .await;
    if let Err(e) = imported {
        let _ = to.leases.release(&new_held);
        let r = from.reclaim_local(&id);
        unmark();
        r?;
        return Err(e);
    }
    let inc = new_held.incarnation;
    to.owned.lock().unwrap().insert(id.clone(), new_held);

    // 6. source destroys its (now inert) copy.
    let destroyed = async {
        fp("handoff.destroy")?;
        from.host.destroy_cell(vat, name).await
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
