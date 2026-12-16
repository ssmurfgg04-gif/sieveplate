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
    ckpts: CheckpointStore,
    owned: Mutex<HashMap<String, Held>>,
    handing_off: Mutex<HashSet<String>>,
    stale: Mutex<HashSet<(String, String)>>,
    dead: std::sync::atomic::AtomicBool,
    /// Renewal cadence for [`ClusterNode::start_renewal`] (ttl / 3).
    renew_every: Duration,
}

fn fp(name: &str) -> Result<(), CellError> {
    failpoint::check(name).map_err(CellError::Other)
}

impl ClusterNode {
    pub fn new(host: Arc<Host>, bucket: Arc<dyn ObjectStore>, cfg: LeaseConfig) -> Self {
        let id = host.host.clone();
        let renew_every = (cfg.ttl / 3).max(Duration::from_millis(5));
        Self {
            renew_every,
            leases: LeaseManager::new(bucket.clone(), &id, cfg),
            ckpts: CheckpointStore::new(bucket.clone()),
            id,
            host,
            bucket,
            owned: Mutex::new(HashMap::new()),
            handing_off: Mutex::new(HashSet::new()),
            stale: Mutex::new(HashSet::new()),
            dead: std::sync::atomic::AtomicBool::new(false),
        }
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
                node.renew_all();
            }
        })
    }

    /// Renew every held lease; drop (and stop serving) any that were lost.
    pub fn renew_all(&self) -> Vec<String> {
        let mut lost = Vec::new();
        let mut owned = self.owned.lock().unwrap();
        let ids: Vec<String> = owned.keys().cloned().collect();
        for id in ids {
            let h = owned[&id].clone();
            match self.leases.renew(&h) {
                Ok(n) => {
                    owned.insert(id, n);
                }
                Err(_) => {
                    owned.remove(&id);
                    lost.push(id);
                }
            }
        }
        lost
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
