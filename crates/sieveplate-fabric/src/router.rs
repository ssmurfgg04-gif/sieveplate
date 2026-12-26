//! The Fabric router — local vat mailboxes + remote peers + promises.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::mesh::{RouteAnnounce, RouteAnnounceEntry, RouteTable, POISON};
use crate::read_mostly::ReadMostly;

/// Local vat mailboxes by vat name. Looked up on every local delivery, so
/// it uses foldhash rather than the default SipHash.
type LocalVats = HashMap<String, mpsc::Sender<VatInput>, foldhash::fast::RandomState>;
use sieveplate_core::{
    CellError, Continuation, Envelope, Port, PromiseId, Promises, Receipts, Route, VatInput,
};

/// Raw frame sender to a remote peer (net.rs fills this).
pub type PeerTx = mpsc::Sender<Vec<u8>>;

/// Routing-table announcement control kind (sealed channel, ADR-0006).
pub const KIND_ROUTES: &str = "__routes";

/// Routing facts for one in-flight remote call.
struct InflightCall {
    /// The peer key whose link carries this call (final dest when direct,
    /// the mesh next hop when forwarded). Link death = this call fails.
    next_hop: String,
    /// Original caller port (None-safe). `originator()` compares its host
    /// against ours.
    from: Option<Port>,
}

impl InflightCall {
    fn clone_for_fault(&self) -> InflightCall {
        InflightCall {
            next_hop: self.next_hop.clone(),
            from: self.from.clone(),
        }
    }

    fn is_originator(&self, self_host: &str) -> bool {
        match &self.from {
            Some(p) => p.host == self_host,
            None => true, // cannot route a fault back — resolve locally
        }
    }
}

struct Inner {
    host: String,
    /// Periodic mesh-refresh interval (seconds). Default
    /// [`Fabric::MESH_REFRESH_SECS`]; overridable for slow transports.
    mesh_refresh_secs: std::sync::atomic::AtomicU64,
    /// In-flight REMOTE calls: pid → routing info. On a link death every
    /// call whose NEXT HOP was that link fails fast — locally when we
    /// originated the call, or via a `__fault` envelope routed back to the
    /// original caller when we only forwarded it (multi-hop crash
    /// detection, ADR-0006).
    /// Keyed by (originating host, promise id): promise ids are only
    /// unique within the host that minted them, so a forwarded call must
    /// never be confused with one of our own that has the same number.
    inflight: RwLock<HashMap<(String, PromiseId), InflightCall>>,
    /// Set (for good) by the first insert into `inflight`. Until then the
    /// map is empty, and the reply/fault path skips its write lock: every
    /// local `call` reply used to take this host-wide lock.
    inflight_used: std::sync::atomic::AtomicBool,
    /// Live link tasks (accept loops + connection pumps). `crash_links`
    /// aborts them all, closing every socket — a host-level crash.
    links: RwLock<Vec<tokio::task::JoinHandle<()>>>,
    /// Listener handle (Network::shutdown aborts this).
    listener: RwLock<Option<tokio::task::JoinHandle<()>>>,
    /// Local vat mailboxes, read on every delivery (one copy per shard:
    /// see [`ReadMostly`]).
    locals: ReadMostly<LocalVats>,
    /// Per-cell proxies (process cells): raw envelope senders keyed
    /// "vat/cell". Take precedence over whole-vat mailboxes.
    proxies: RwLock<HashMap<String, mpsc::Sender<Envelope>>>,
    /// `proxies.len()`, kept under its write lock: the delivery fast path
    /// checks "no proxies" with a plain load instead of taking the lock.
    proxy_count: std::sync::atomic::AtomicUsize,
    /// Direct peer links: name → (frame sender, connection id). The id
    /// makes disconnect handling generation-aware: a LATE EOF from a dead
    /// socket must never erase the state of a NEWER link to the same peer
    /// (same name — hosts relink under one name), so pumps exit through
    /// `peer_disconnected_conn` and only the CURRENT connection's death
    /// counts.
    peers: RwLock<HashMap<String, (PeerTx, u64)>>,
    /// Monotonic connection-id source.
    conn_seq: std::sync::atomic::AtomicU64,
    /// Periodic-refresh loop started once, on first attach.
    refresh_started: std::sync::atomic::AtomicBool,
    promises: Promises,
    /// Multi-hop routing table (ADR-0006): dest host → next hop + cost.
    mesh: RouteTable,
    /// Storm admission control: per-vat count of senders currently blocked
    /// on a full mailbox (or proxy channel), and the limit beyond which
    /// `deliver` sheds with [`CellError::Overloaded`] instead of parking
    /// one more task (and its envelope) in memory.
    waiters: RwLock<HashMap<String, Arc<std::sync::atomic::AtomicUsize>>>,
    max_waiters: std::sync::atomic::AtomicUsize,
    overloaded: std::sync::atomic::AtomicU64,
    metrics: std::sync::OnceLock<Arc<sieveplate_core::Metrics>>,
    /// Engine-installed admission policy for envelopes from peers
    /// (SA-09). The always-on base checks live in `peer_gate::base_admit`.
    peer_gate: RwLock<Option<Arc<dyn crate::peer_gate::PeerGate>>>,
    /// Where receipts for this host's committed sends go. With one
    /// installed, this host answers its peers' sends with receipts too,
    /// and says so in its route announcements.
    receipt_sink: std::sync::OnceLock<ReceiptSink>,
    /// Other hosts, by whether they give receipts (from announcements).
    gives_receipts: RwLock<HashMap<String, bool>>,
}

/// Takes the name of the host a `__ack` came from and the keys in it.
pub type ReceiptSink = Box<dyn Fn(&str, Vec<String>) + Send + Sync>;

/// The `__routes` payload: the announcement, plus which of its hosts give
/// receipts. An extra JSON field, so hosts that do not know it (1.0 and
/// older) ignore it and its absence means "none".
#[derive(serde::Serialize)]
struct RoutesOut<'a> {
    #[serde(flatten)]
    ann: &'a RouteAnnounce,
    receipts: Vec<&'a str>,
}

#[derive(serde::Deserialize)]
struct RoutesReceipts {
    #[serde(default)]
    receipts: Vec<String>,
}

/// Default per-vat limit on senders blocked waiting for mailbox space.
pub const DEFAULT_MAX_BLOCKED_SENDERS: usize = 65_536;

/// Decrements a vat's blocked-sender gauge when the wait ends (success,
/// error or cancellation).
struct WaiterGuard(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// How a local delivery may wait for mailbox space.
#[derive(Clone, Copy)]
enum Admit {
    /// Wait (bounded by the blocked-sender limit).
    Wait,
    /// Never wait: a full mailbox is `Overloaded` immediately.
    Try,
    /// Wait at most until this instant, then `Timeout`.
    Until(tokio::time::Instant, u64),
}

/// The fabric: one instance per host. Clone freely.
#[derive(Clone)]
pub struct Fabric {
    inner: Arc<Inner>,
}

impl Fabric {
    /// A fabric for `host`. Promise registry is shared with all clones.
    pub fn new(host: impl Into<String>, promises: Promises) -> Self {
        let host = host.into();
        Fabric {
            inner: Arc::new(Inner {
                host: host.clone(),
                mesh_refresh_secs: std::sync::atomic::AtomicU64::new(Self::MESH_REFRESH_SECS),
                inflight: RwLock::new(HashMap::new()),
                inflight_used: std::sync::atomic::AtomicBool::new(false),
                links: RwLock::new(Vec::new()),
                listener: RwLock::new(None),
                locals: ReadMostly::new(LocalVats::default()),
                proxies: RwLock::new(HashMap::new()),
                proxy_count: std::sync::atomic::AtomicUsize::new(0),
                peers: RwLock::new(HashMap::new()),
                conn_seq: std::sync::atomic::AtomicU64::new(1),
                refresh_started: std::sync::atomic::AtomicBool::new(false),
                promises,
                mesh: RouteTable::new(host.clone()),
                waiters: RwLock::new(HashMap::new()),
                max_waiters: std::sync::atomic::AtomicUsize::new(DEFAULT_MAX_BLOCKED_SENDERS),
                overloaded: std::sync::atomic::AtomicU64::new(0),
                metrics: std::sync::OnceLock::new(),
                peer_gate: RwLock::new(None),
                receipt_sink: std::sync::OnceLock::new(),
                gives_receipts: RwLock::new(HashMap::new()),
            }),
        }
    }

    /// Set the per-vat limit on senders blocked waiting for mailbox space.
    /// Beyond it `deliver` fails fast with [`CellError::Overloaded`].
    /// `0` means never block (equivalent to always `try_deliver`).
    pub fn set_max_blocked_senders(&self, limit: usize) {
        self.inner
            .max_waiters
            .store(limit, std::sync::atomic::Ordering::Release);
    }

    pub fn max_blocked_senders(&self) -> usize {
        self.inner
            .max_waiters
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Senders currently blocked on `vat`'s full mailbox.
    pub fn blocked_senders(&self, vat: &str) -> usize {
        self.inner
            .waiters
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(vat)
            .map(|c| c.load(std::sync::atomic::Ordering::Acquire))
            .unwrap_or(0)
    }

    /// Total sends shed with `Overloaded` since start.
    pub fn overloaded_total(&self) -> u64 {
        self.inner
            .overloaded
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Also count sheds into the host metrics (`fabric_overloaded`).
    pub fn set_metrics(&self, metrics: Arc<sieveplate_core::Metrics>) {
        let _ = self.inner.metrics.set(metrics);
    }

    /// Deliver without ever waiting for mailbox space: a full local
    /// mailbox returns [`CellError::Overloaded`] at once. Remote sends
    /// behave as `deliver`.
    pub async fn try_deliver(&self, env: Envelope) -> Result<(), CellError> {
        self.deliver_with(env, Admit::Try).await
    }

    /// Deliver, waiting for mailbox space at most `timeout`; then
    /// [`CellError::Timeout`]. Still subject to the blocked-sender limit.
    pub async fn deliver_within(
        &self,
        env: Envelope,
        timeout: std::time::Duration,
    ) -> Result<(), CellError> {
        self.deliver_with(
            env,
            Admit::Until(
                tokio::time::Instant::now() + timeout,
                timeout.as_millis() as u64,
            ),
        )
        .await
    }

    fn waiter_gauge(&self, vat: &str) -> Arc<std::sync::atomic::AtomicUsize> {
        if let Some(c) = self
            .inner
            .waiters
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(vat)
        {
            return Arc::clone(c);
        }
        Arc::clone(
            self.inner
                .waiters
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .entry(vat.to_string())
                .or_default(),
        )
    }

    fn shed(&self, vat: &str) -> CellError {
        self.inner
            .overloaded
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Some(m) = self.inner.metrics.get() {
            m.count("fabric_overloaded");
        }
        CellError::Overloaded {
            vat: vat.to_string(),
        }
    }

    /// Bounded admission onto a local channel: try a non-blocking send
    /// first; on a full channel, take a waiter slot (or shed when the
    /// vat's limit is reached) and wait per `admit`.
    async fn admit_send<T: Send>(
        &self,
        tx: &mpsc::Sender<T>,
        item: T,
        vat: &str,
        closed: impl FnOnce() -> CellError,
        admit: Admit,
    ) -> Result<(), CellError> {
        use mpsc::error::TrySendError;
        use std::sync::atomic::Ordering;
        let item = match tx.try_send(item) {
            Ok(()) => return Ok(()),
            Err(TrySendError::Closed(_)) => return Err(closed()),
            Err(TrySendError::Full(item)) => item,
        };
        if matches!(admit, Admit::Try) {
            return Err(self.shed(vat));
        }
        let gauge = self.waiter_gauge(vat);
        let limit = self.inner.max_waiters.load(Ordering::Acquire);
        // Take a waiter slot only if one is free (CAS: the gauge never
        // overshoots the limit, even transiently).
        let mut cur = gauge.load(Ordering::Acquire);
        loop {
            if cur >= limit {
                return Err(self.shed(vat));
            }
            match gauge.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => break,
                Err(now) => cur = now,
            }
        }
        let _guard = WaiterGuard(gauge);
        match admit {
            Admit::Until(deadline, ms) => {
                match tokio::time::timeout_at(deadline, tx.send(item)).await {
                    Ok(r) => r.map_err(|_| closed()),
                    Err(_) => Err(CellError::Timeout(ms)),
                }
            }
            _ => tx.send(item).await.map_err(|_| closed()),
        }
    }

    /// [`Route::deliver`] for callers holding the concrete fabric (the
    /// host API, `call`): an envelope [`Route::deliver_now`] can accept
    /// (a plain message to a local mailbox with room, a reply to a local
    /// driver) is accepted without creating the trait's boxed future.
    /// Anything else takes `Route::deliver` unchanged. That boxed future
    /// holds the envelope, so it is large enough that glibc consolidates
    /// its free lists on each allocation: ~2.5% of the CPU of the actor
    /// comparison's mixed workload went to that alone, per client send.
    pub async fn deliver(&self, env: Envelope) -> Result<(), CellError> {
        match Route::deliver_now(self, env) {
            None => Ok(()),
            Some(env) => Route::deliver(self, env).await,
        }
    }

    async fn deliver_with(&self, env: Envelope, admit: Admit) -> Result<(), CellError> {
        if env.to.host == self.inner.host
            && env.kind != Envelope::KIND_FAULT
            && env.kind != Envelope::KIND_REPLY
        {
            self.deliver_local(env, admit).await
        } else {
            self.deliver(env).await
        }
    }

    /// Install the host's peer admission policy (SA-09).
    pub fn set_peer_gate(&self, gate: Arc<dyn crate::peer_gate::PeerGate>) {
        *self
            .inner
            .peer_gate
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Some(gate);
    }

    /// Install the consumer of receipts (once, before the first link): from
    /// then on this host announces that it gives receipts itself.
    pub fn set_receipt_sink(&self, sink: ReceiptSink) {
        let _ = self.inner.receipt_sink.set(sink);
    }

    /// Note which hosts of an announcement that `peer` sent us (raw
    /// `__routes` payload) give receipts. Only for hosts we reach through
    /// that peer, so the word of the path in use counts.
    pub(crate) fn learn_receipts(&self, peer: &str, ann: &RouteAnnounce, payload: &[u8]) {
        let listed = serde_json::from_slice::<RoutesReceipts>(payload)
            .map(|r| r.receipts)
            .unwrap_or_default();
        let mut changed = false;
        {
            let mut known = self
                .inner
                .gives_receipts
                .write()
                .unwrap_or_else(|p| p.into_inner());
            for e in &ann.entries {
                if e.hops >= POISON || self.inner.mesh.next_hop(&e.host).as_deref() != Some(peer) {
                    continue;
                }
                let gives = listed.contains(&e.host);
                changed |= known.insert(e.host.clone(), gives) != Some(gives);
            }
        }
        if changed {
            self.spawn_announce(None);
        }
    }

    /// Admission for an envelope that arrived on the link to `peer`:
    /// base checks, then the installed gate (if any).
    pub fn admit_from_peer(&self, peer: &str, env: &Envelope) -> Result<(), String> {
        crate::peer_gate::base_admit(self, peer, env)?;
        let gate = self
            .inner
            .peer_gate
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        match gate {
            Some(g) => g.admit(peer, env),
            None => Ok(()),
        }
    }

    /// A reply or fault for `pid` (minted by `origin`) arrived: the call is
    /// no longer in flight.
    fn forget_inflight(&self, origin: &str, pid: PromiseId) {
        if !self
            .inner
            .inflight_used
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return;
        }
        self.inner
            .inflight
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&(origin.to_string(), pid));
    }

    /// True while a remote call this host made with this promise id is in
    /// flight (sent toward a peer, no reply/fault yet).
    pub fn is_inflight(&self, pid: PromiseId) -> bool {
        self.is_inflight_for(&self.inner.host, pid)
    }

    /// True while a remote call minted by `origin` with this promise id is
    /// in flight through this host (originated or forwarded here).
    pub fn is_inflight_for(&self, origin: &str, pid: PromiseId) -> bool {
        self.inner
            .inflight
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(&(origin.to_string(), pid))
    }

    /// The multi-hop routing table (mesh, ADR-0006).
    pub fn mesh(&self) -> &RouteTable {
        &self.inner.mesh
    }

    pub fn host(&self) -> &str {
        &self.inner.host
    }

    pub fn promises(&self) -> &Promises {
        &self.inner.promises
    }

    /// Register a local vat's mailbox.
    pub fn attach_local_vat(&self, vat: &str, tx: mpsc::Sender<VatInput>) {
        self.inner.locals.update(|m| {
            m.insert(vat.to_string(), tx.clone());
        });
    }

    /// Register a per-cell proxy target (process cells): envelopes whose
    /// `to` resolves to this vat/cell pair go to the proxy verbatim.
    pub fn attach_proxy(&self, vat: &str, cell: &str, tx: mpsc::Sender<Envelope>) {
        let mut p = self
            .inner
            .proxies
            .write()
            .unwrap_or_else(|p| p.into_inner());
        p.insert(format!("{vat}/{cell}"), tx);
        self.inner
            .proxy_count
            .store(p.len(), std::sync::atomic::Ordering::Release);
    }

    pub fn drop_proxy(&self, vat: &str, cell: &str) {
        let mut p = self
            .inner
            .proxies
            .write()
            .unwrap_or_else(|p| p.into_inner());
        p.remove(&format!("{vat}/{cell}"));
        self.inner
            .proxy_count
            .store(p.len(), std::sync::atomic::Ordering::Release);
    }

    /// How often the full table is re-announced even with no topology
    /// change (ADR-0006). Triggered updates converge in O(diameter); the
    /// periodic refresh is the safety net that bounds recovery if ANY
    /// triggered edge is ever missed (lost frame, unlucky crash timing).
    /// Default: 1 s on TCP links (it doubles as the link heartbeat: a link
    /// silent for [`crate::DEFAULT_LINK_IDLE_TIMEOUT`] is closed as dead).
    /// Slow store-and-forward transports (the GitHub issue bus) override
    /// this via [`Fabric::set_mesh_refresh`].
    pub const MESH_REFRESH_SECS: u64 = 1;

    /// Register (or replace) a remote peer's frame sender. The peer joins
    /// the mesh at cost 1 and the full table is re-announced so both sides
    /// (and everyone else) converge. The first attach also starts the
    /// periodic refresh loop for this fabric.
    /// The periodic mesh-refresh interval in seconds.
    pub fn mesh_refresh_secs(&self) -> u64 {
        self.inner
            .mesh_refresh_secs
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Override the periodic mesh-refresh interval BEFORE the first peer
    /// attaches (the loop starts once, lazily, on first attach).
    pub fn set_mesh_refresh(&self, secs: u64) {
        self.inner
            .mesh_refresh_secs
            .store(secs, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn attach_peer(&self, host: &str, tx: PeerTx) -> u64 {
        let conn = self
            .inner
            .conn_seq
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner
            .peers
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(host.to_string(), (tx, conn));
        self.inner.mesh.add_direct(host);
        self.spawn_announce(None);
        if !self
            .inner
            .refresh_started
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            let this = self.clone();
            let secs = this
                .inner
                .mesh_refresh_secs
                .load(std::sync::atomic::Ordering::SeqCst)
                .max(1);
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(secs));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tick.tick().await;
                    if this.peers().is_empty() {
                        continue;
                    }
                    tracing::trace!("mesh periodic refresh");
                    this.spawn_announce(None);
                }
            });
        }
        conn
    }

    /// Send a control frame DIRECTLY to a peer (bypasses the route table —
    /// announcements must not be routed or they could not bootstrap).
    fn send_control(&self, peer: &str, kind: &str, payload: Vec<u8>) {
        let env = Envelope::new(Port::new("", "", ""), kind, payload);
        let bytes = match crate::net::frame(&env) {
            Ok(b) => b,
            Err(_) => return,
        };
        let tx = self
            .inner
            .peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(peer)
            .map(|(tx, _)| tx.clone());
        if let Some(tx) = tx {
            tokio::spawn(async move {
                let _ = tx.send(bytes).await;
            });
        }
    }

    /// Broadcast the full routing table to every direct peer. `poison`
    /// entries (destination, POISON) are appended as withdrawals — peers
    /// forget routes to them if they learned those routes from us.
    pub fn spawn_announce(&self, poison: Option<Vec<String>>) {
        let this = self.clone();
        tokio::spawn(async move {
            for peer in this.peers() {
                // Per peer: routes through that peer go back to it poisoned.
                let mut ann = this.inner.mesh.announce_for(&peer);
                if let Some(withdrawn) = &poison {
                    for host in withdrawn {
                        ann.entries.push(RouteAnnounceEntry {
                            host: host.clone(),
                            hops: POISON,
                        });
                    }
                }
                let payload = {
                    let known = this
                        .inner
                        .gives_receipts
                        .read()
                        .unwrap_or_else(|p| p.into_inner());
                    let gives = |h: &str| match h == this.inner.host {
                        true => this.inner.receipt_sink.get().is_some(),
                        false => known.get(h).copied().unwrap_or(false),
                    };
                    let receipts = ann
                        .entries
                        .iter()
                        .map(|e| e.host.as_str())
                        .filter(|h| gives(h))
                        .collect();
                    serde_json::to_vec(&RoutesOut {
                        ann: &ann,
                        receipts,
                    })
                    .unwrap_or_default()
                };
                this.send_control(&peer, KIND_ROUTES, payload);
            }
        });
    }

    /// A `__routes` announcement arrived on a sealed link. Learn from it;
    /// when our table changed, re-announce to everyone (triggered DV
    /// update). This is the mesh convergence step.
    pub fn mesh_receive(&self, ann: &RouteAnnounce) {
        if ann.from == self.inner.host {
            return; // our own table echoed back — nothing to learn
        }
        if self.inner.mesh.learn(ann) {
            self.spawn_announce(None);
        }
    }

    pub fn drop_peer(&self, host: &str) {
        self.inner
            .peers
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(host);
    }

    /// Drop the peer entry ONLY if it is still the connection that died
    /// (`conn` matches). Returns true when the entry was removed — i.e.
    /// this death is the CURRENT link's and the mesh must react.
    pub fn drop_peer_if_current(&self, host: &str, conn: u64) -> bool {
        let mut peers = self.inner.peers.write().unwrap_or_else(|p| p.into_inner());
        match peers.get(host) {
            Some((_, cur)) if *cur == conn => {
                peers.remove(host);
                true
            }
            _ => false,
        }
    }

    /// Crash detection: the link to `host` broke. Every in-flight call
    /// routed over that link fails immediately — a caller waits for an
    /// ANSWER or a FAILURE, never for a timeout that hides the difference.
    /// Calls we merely FORWARDED get a `__fault` envelope routed back to
    /// the original caller (multi-hop failure propagation, ADR-0006).
    /// Every mesh route that used this peer is withdrawn and poisoned
    /// outward so the rest of the grid stops forwarding through the dead
    /// link.
    pub fn peer_disconnected(&self, host: &str) {
        self.drop_peer(host);
        self.handle_disconnect(host);
    }

    /// The pump for connection `conn` to `host` died. If a newer
    /// connection to the same host has already replaced this entry, the
    /// death is STALE — the mesh keeps its routes and in-flight calls
    /// (they ride the new link). Otherwise this is the current link's
    /// death: fail calls, withdraw routes, poison outward.
    pub fn peer_disconnected_conn(&self, host: &str, conn: u64) {
        if !self.drop_peer_if_current(host, conn) {
            tracing::debug!(
                peer = %host,
                conn,
                "stale link death ignored — newer connection already in place"
            );
            return;
        }
        self.handle_disconnect(host);
    }

    fn handle_disconnect(&self, host: &str) {
        let self_host = self.inner.host.clone();
        // Mesh withdrawal: forget everything that routed via `host`, before
        // any caller hears of it and may try again.
        let withdrawn = self.inner.mesh.remove_peer(host);
        let mut inflight = self
            .inner
            .inflight
            .write()
            .unwrap_or_else(|p| p.into_inner());
        let dead: Vec<((String, PromiseId), InflightCall)> = inflight
            .iter()
            .filter(|(_, c)| c.next_hop == host)
            .map(|(k, c)| (k.clone(), c.clone_for_fault()))
            .collect();
        for (key, call) in dead {
            inflight.remove(&key);
            let pid = key.1;
            if call.is_originator(&self_host) {
                self.inner
                    .promises
                    .resolve_fail(pid, format!("peer '{host}' disconnected"));
            } else if let Some(from) = call.from {
                // Propagate: the caller may be one or more hops away.
                let mut fault = Envelope::new(
                    from,
                    Envelope::KIND_FAULT,
                    format!("peer '{host}' disconnected in transit").into_bytes(),
                );
                fault.id = pid;
                let this = self.clone();
                tokio::spawn(async move {
                    let _ = this.deliver(fault).await;
                });
            }
        }
        drop(inflight);
        // Poison the withdrawn destinations to the surviving peers.
        if !withdrawn.is_empty() {
            self.spawn_announce(Some(withdrawn));
        }
    }

    /// Register a link task for crash teardown.
    pub fn track_link(&self, task: tokio::task::JoinHandle<()>) {
        let mut links = self.inner.links.write().unwrap_or_else(|p| p.into_inner());
        // Links come and go (redials): forget finished tasks so the list
        // does not grow for the life of the host.
        if links.len() >= 64 {
            links.retain(|t| !t.is_finished());
        }
        links.push(task);
    }

    /// Set the listener task (so crash_links can stop accepting too).
    pub fn track_listener(&self, task: tokio::task::JoinHandle<()>) {
        *self
            .inner
            .listener
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Some(task);
    }

    /// CRASH: abort every link task and the listener. Sockets close; the
    /// far end sees EOF and runs its own crash detection.
    pub fn crash_links(&self) {
        if let Some(l) = self
            .inner
            .listener
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            l.abort();
        }
        let mut guard = self.inner.links.write().unwrap_or_else(|p| p.into_inner());
        let links = std::mem::take(&mut *guard);
        for t in links {
            t.abort();
        }
    }

    /// List connected peer hosts.
    pub fn peers(&self) -> Vec<String> {
        self.inner
            .peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect()
    }

    /// One-shot request/reply over a promise. Blocking at THIS call site —
    /// external drivers/tests use this; cells use `ctx.call` to stay
    /// non-blocking inside their turn. Rolled-back turns return `Err`.
    pub async fn call(
        &self,
        to: sieveplate_core::Port,
        kind: &str,
        payload: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<Vec<u8>, CellError> {
        let pid = self.inner.promises.mint();
        // Stamp the caller's host (empty cell = "the driver, not a cell")
        // so replies route back across hosts and resolve here.
        let env = Envelope::new(to, kind, payload)
            .with_from(Port::new(&self.inner.host, "", ""))
            .with_reply_to(pid);
        // Before the message leaves: the answer finds its waiter.
        let rx = self.inner.promises.waiter(pid);
        if let Err(e) = self.deliver(env).await {
            self.inner.promises.cancel(pid);
            return Err(e);
        }
        let res = tokio::time::timeout(timeout, rx).await;
        match res {
            Ok(Ok(Ok(v))) => Ok(v),
            Ok(Ok(Err(reason))) => Err(CellError::Other(reason)),
            Ok(Err(_)) => Err(CellError::Other("promise waiter dropped".into())),
            Err(_) => {
                self.inner.promises.cancel(pid);
                Err(CellError::Timeout(timeout.as_millis() as u64))
            }
        }
    }

    /// Fire a pipelined chain: send `first`; when its reply resolves, the
    /// fabric delivers `next` with that payload and resolves the returned
    /// promise with the *next hop's* reply. Registered before the first
    /// message is even sent — true pipelining.
    pub async fn call_pipelined(
        &self,
        first_to: sieveplate_core::Port,
        first_kind: &str,
        first_payload: Vec<u8>,
        next_to: sieveplate_core::Port,
        next_kind: &str,
    ) -> Result<PromiseId, CellError> {
        let pid = self.inner.promises.mint();
        let next_pid = self.inner.promises.mint();
        self.inner.promises.pipe(
            pid,
            Continuation {
                to: next_to,
                kind: next_kind.to_string(),
                next: Some(next_pid),
            },
        );
        let env = Envelope::new(first_to, first_kind, first_payload)
            .with_from(Port::new(&self.inner.host, "", ""))
            .with_reply_to(pid);
        if let Err(e) = self.deliver(env).await {
            // Fails `next_pid` too, which nobody will ever be given.
            self.inner.promises.cancel(pid);
            return Err(e);
        }
        Ok(next_pid)
    }

    async fn deliver_local(&self, env: Envelope, admit: Admit) -> Result<(), CellError> {
        let vat_name = env.to.vat.clone();
        // Per-cell proxies (process cells) take precedence over the
        // whole-vat mailbox: envelopes for a jailed cell never enter the
        // vat — the parent mediates them.
        // Hot path: hosts without process cells have no proxies, so skip
        // building the "vat/cell" key (an allocation per delivery).
        let proxy = {
            let proxies = self.inner.proxies.read().unwrap_or_else(|p| p.into_inner());
            if proxies.is_empty() {
                None
            } else {
                let cell_key = format!("{}/{}", env.to.vat, env.to.cell);
                proxies.get(&cell_key).cloned().map(|tx| (tx, cell_key))
            }
        };
        if let Some((tx, ck)) = proxy {
            return self
                .admit_send(&tx, env, &vat_name, move || CellError::VatClosed(ck), admit)
                .await;
        }
        let tx = self.inner.locals.read().get(env.to.vat.as_str()).cloned();
        match tx {
            Some(tx) => {
                let vn = vat_name.clone();
                self.admit_send(
                    &tx,
                    VatInput::Env(env),
                    &vat_name,
                    move || CellError::VatClosed(vn.to_string()),
                    admit,
                )
                .await
            }
            None => Err(CellError::Other(format!(
                "no local vat '{}' on host '{}'",
                vat_name, self.inner.host
            ))),
        }
    }

    async fn deliver_remote(&self, env: Envelope) -> Result<(), CellError> {
        let host_name = env.to.host.to_string();
        // Mesh loop guard: every forwarding host consumes one unit of TTL
        // (ADR-0006). An envelope that cycles dies here instead of forever.
        let env = {
            let mut e = env;
            if e.ttl == 0 {
                return Err(CellError::Other(format!(
                    "envelope to '{host_name}' exhausted its mesh TTL"
                )));
            }
            e.ttl -= 1;
            e
        };
        let bytes = crate::net::frame(&env)?;
        // Direct socket first; otherwise forward via the mesh next hop
        // (ADR-0006). A forwarder is any host on the path — including us.
        let direct = self
            .inner
            .peers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&host_name)
            .map(|(tx, _)| tx.clone());
        let (tx, used_hop) = match direct {
            Some(tx) => (Some(tx), host_name.clone()),
            None => match self.inner.mesh.next_hop(&host_name) {
                Some(hop) => {
                    let tx = self
                        .inner
                        .peers
                        .read()
                        .unwrap_or_else(|p| p.into_inner())
                        .get(&hop)
                        .map(|(tx, _)| tx.clone());
                    (tx, hop)
                }
                None => (None, host_name.clone()),
            },
        };
        // Track the call against the LINK it actually uses, so a link
        // death fails exactly the calls that depended on it.
        if let Some(pid) = env.reply_to {
            let mut inflight = self
                .inner
                .inflight
                .write()
                .unwrap_or_else(|p| p.into_inner());
            // Under the write lock: a reply can only be processed after its
            // call was sent, which is after this store.
            self.inner
                .inflight_used
                .store(true, std::sync::atomic::Ordering::Release);
            let origin = env
                .from
                .as_ref()
                .map(|p| p.host.to_string())
                .unwrap_or_else(|| self.inner.host.clone());
            inflight.insert(
                (origin, pid),
                InflightCall {
                    next_hop: used_hop,
                    from: env.from.clone(),
                },
            );
        }
        let call = env.reply_to.map(|pid| (pid, env.from));
        let sent = match tx {
            Some(tx) => tx
                .send(bytes)
                .await
                .map_err(|_| CellError::Other(format!("peer toward '{host_name}' closed"))),
            None => Err(CellError::Other(format!("no route to host '{host_name}'"))),
        };
        if let (Err(_), Some((pid, from))) = (&sent, call) {
            // It never left: no answer to it can come.
            let origin = from.map_or_else(|| self.inner.host.clone(), |p| p.host.to_string());
            self.forget_inflight(&origin, pid);
        }
        sent
    }

    /// Deliver a fired continuation: envelope to `cont.to` with the payload;
    /// its reply resolves `cont.next`. If it cannot be delivered,
    /// `cont.next` fails: no reply will ever come.
    async fn fire(&self, cont: Continuation, payload: Vec<u8>) {
        // From this host, so that a reply from another one finds its way.
        let mut env = Envelope::new(cont.to.clone(), cont.kind.clone(), payload)
            .with_from(Port::new(&self.inner.host, "", ""));
        env.reply_to = cont.next;
        if let Err(e) = self.deliver(env).await {
            tracing::warn!(error = %e, to = %cont.to, "continuation delivery failed");
            if let Some(next) = cont.next {
                self.inner
                    .promises
                    .resolve_fail(next, format!("message to {} not delivered: {e}", cont.to));
            }
        }
    }
}

#[async_trait]
impl Route for Fabric {
    async fn deliver(&self, mut env: Envelope) -> Result<(), CellError> {
        // Receipts for sends of this host: straight to the outbox relay.
        if env.kind == Envelope::KIND_ACK && env.to.host == self.inner.host {
            let from = env.from.as_ref().map(|p| p.host.as_str()).unwrap_or("");
            if let (Some(sink), Ok(keys)) = (
                self.inner.receipt_sink.get(),
                bincode::deserialize::<Vec<String>>(&env.payload),
            ) {
                sink(from, keys);
            }
            return Ok(());
        }
        // In-process cell runtimes (Wasm cells) settle a promise with a
        // reply addressed to no host at all: that means this host.
        if env.to.host.is_empty()
            && (env.kind == Envelope::KIND_REPLY || env.kind == Envelope::KIND_FAULT)
        {
            env.to.host = self.inner.host.as_str().into();
        }
        // Faults from the mesh resolve their promise as a FAILURE (the
        // caller gets an error, never a fabricated value) and keep
        // routing home when this host is only a transit stop.
        //
        // Promise ids are only unique within the host that minted them (the
        // reply's destination host): a host the reply merely transits must
        // never settle its OWN promise that happens to carry the same
        // number. Before this, a reply forwarded through a host resolved
        // that host's unrelated pending call with a foreign payload.
        let mine = env.to.host == self.inner.host;
        if env.kind == Envelope::KIND_FAULT {
            self.forget_inflight(&env.to.host, env.id);
            if mine {
                let reason = String::from_utf8(env.payload.clone())
                    .unwrap_or_else(|_| "mesh fault".to_string());
                self.inner.promises.resolve_fail(env.id, reason);
                return Ok(());
            }
        }
        // Replies resolve their promise on the caller's host and fire any
        // piped continuations chained onto it.
        if env.kind == Envelope::KIND_REPLY && !mine {
            self.forget_inflight(&env.to.host, env.id);
        }
        if env.kind == Envelope::KIND_REPLY && mine {
            self.forget_inflight(&env.to.host, env.id);
            let conts = self
                .inner
                .promises
                .resolve_notify(env.id, env.payload.clone());
            for c in conts {
                self.fire(c, env.payload.clone()).await;
            }
            // A reply addressed to *our* host with no cell destination has
            // finished its journey here. Replies in transit (foreign host
            // destination) must continue routing below.
            if env.to.cell.is_empty() {
                return Ok(());
            }
        }
        if env.to.host == self.inner.host {
            // Mailbox with room: the same non-blocking admission as the
            // first `try_send` of `deliver_local`, without its proxy-table
            // read lock and mailbox-sender clone (both shared by every
            // sender of the host). Anything else takes the full path.
            match self.deliver_now(env) {
                None => Ok(()),
                Some(env) => self.deliver_local(env, Admit::Wait).await,
            }
        } else {
            self.deliver_remote(env).await
        }
    }

    fn deliver_now(&self, mut env: Envelope) -> Option<Envelope> {
        // A reply to a driver on this host (a `call` waiting here): settle
        // its promise now, as `deliver` does, unless continuations are
        // piped onto it (firing them needs the async path).
        if env.kind == Envelope::KIND_REPLY
            && env.to.cell.is_empty()
            && env.to.host == self.inner.host
        {
            self.forget_inflight(&env.to.host, env.id);
            let payload = std::mem::take(&mut env.payload);
            return match self.inner.promises.resolve_unpiped(env.id, payload) {
                None => None,
                Some(payload) => {
                    env.payload = payload;
                    Some(env)
                }
            };
        }
        // Same admission as `deliver` -> `deliver_local` when the first,
        // non-blocking `try_send` succeeds; anything else (remote host,
        // reply/fault bookkeeping, process-cell proxies, a full or closed
        // mailbox, an unknown vat) goes back to the async path unchanged.
        if env.to.host != self.inner.host
            || env.kind == Envelope::KIND_FAULT
            || env.kind == Envelope::KIND_REPLY
        {
            return Some(env);
        }
        if self
            .inner
            .proxy_count
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
        {
            return Some(env);
        }
        // `try_send` never blocks, so it runs under the read guard (no
        // sender clone).
        let locals = self.inner.locals.read();
        let Some(tx) = locals.get(env.to.vat.as_str()) else {
            return Some(env);
        };
        match tx.try_send(VatInput::Env(env)) {
            Ok(()) => None,
            Err(
                mpsc::error::TrySendError::Full(VatInput::Env(env))
                | mpsc::error::TrySendError::Closed(VatInput::Env(env)),
            ) => Some(env),
            Err(_) => unreachable!("only an envelope was sent"),
        }
    }

    fn receipts(&self, host: &str) -> Receipts {
        let known = self
            .inner
            .gives_receipts
            .read()
            .unwrap_or_else(|p| p.into_inner());
        match known.get(host) {
            Some(true) => Receipts::Sent,
            Some(false) => Receipts::Never,
            None => Receipts::Unknown,
        }
    }

    fn pipe_continuation(&self, pid: PromiseId, cont: Continuation) -> Result<(), CellError> {
        if let Some((cont, payload)) = self.inner.promises.pipe_or_payload(pid, cont) {
            // Promise already resolved: fire immediately (spawn — this is
            // a sync entry point).
            let this = self.clone();
            tokio::spawn(async move {
                this.fire(cont, payload).await;
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;
    use std::collections::HashSet;

    /// Wasm and process cells answer with a reply addressed to no host;
    /// that settles the promise on this host and is not routed onward.
    #[tokio::test]
    async fn hostless_reply_settles_on_this_host() {
        use sieveplate_core::Route;
        let promises = Promises::new();
        let fabric = Fabric::new("h", promises.clone());
        let pid = promises.mint();
        let waiter = promises.waiter(pid);
        let mut env = Envelope::new(Port::new("", "", ""), Envelope::KIND_REPLY, b"w".to_vec());
        env.id = pid;
        Route::deliver(&fabric, env).await.unwrap();
        assert_eq!(waiter.await.unwrap().unwrap(), b"w".to_vec());
    }

    /// A local driver's reply is settled by the non-blocking path; one with
    /// a continuation piped onto it goes back to `deliver`, which fires it.
    #[tokio::test]
    async fn local_reply_settles_now_unless_piped() {
        use sieveplate_core::Route;
        let promises = Promises::new();
        let fabric = Fabric::new("h", promises.clone());
        let (tx, mut rx) = mpsc::channel::<VatInput>(8);
        fabric.attach_local_vat("core", tx);
        let reply = |pid| Envelope {
            id: pid,
            from: Some(Port::new("h", "core", "c")),
            to: Port::new("h", "", ""),
            reply_to: None,
            depends_on: None,
            kind: sieveplate_core::Name::const_new(Envelope::KIND_REPLY),
            payload: b"v".to_vec(),
            ttl: 0,
            dedup: None,
        };

        let plain = promises.mint();
        let waiter = promises.waiter(plain);
        assert!(fabric.deliver_now(reply(plain)).is_none());
        assert_eq!(waiter.await.unwrap().unwrap(), b"v".to_vec());

        let piped = promises.mint();
        let _ = promises.pipe(
            piped,
            sieveplate_core::Continuation {
                to: Port::new("h", "core", "next"),
                kind: "k".into(),
                next: None,
            },
        );
        let back = fabric
            .deliver_now(reply(piped))
            .expect("piped reply takes the async path");
        fabric.deliver(back).await.unwrap();
        match rx.recv().await {
            Some(VatInput::Env(e)) => {
                assert_eq!(e.to.cell, "next");
                assert_eq!(e.payload, b"v".to_vec());
            }
            _ => panic!("continuation not fired"),
        }
    }

    /// Storm: N ≫ limit concurrent senders into one vat whose mailbox is
    /// full. Waiters stay bounded, the excess is shed with a typed
    /// `Overloaded`, and every accepted send arrives once drained.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn storm_is_shed_with_bounded_waiters_and_no_loss() {
        const CAP: usize = 64;
        const LIMIT: usize = 256;
        const N: usize = 20_000;
        let fabric = Fabric::new("h", Promises::new());
        fabric.set_max_blocked_senders(LIMIT);
        let metrics = Arc::new(sieveplate_core::Metrics::new());
        fabric.set_metrics(Arc::clone(&metrics));
        let (tx, mut rx) = mpsc::channel::<VatInput>(CAP);
        fabric.attach_local_vat("core", tx);

        let mut tasks = Vec::with_capacity(N);
        for i in 0..N {
            let f = fabric.clone();
            tasks.push(tokio::spawn(async move {
                let env = Envelope::new(
                    Port::new("h", "core", "c"),
                    "k",
                    (i as u64).to_le_bytes().to_vec(),
                );
                (i, f.deliver(env).await)
            }));
        }
        // Let every sender reach its decision (blocked or shed).
        let mut peak = 0;
        for _ in 0..200 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            peak = peak.max(fabric.blocked_senders("core"));
            if fabric.overloaded_total() as usize + CAP + fabric.blocked_senders("core") >= N {
                break;
            }
        }
        assert!(
            peak <= LIMIT,
            "blocked senders {peak} exceeded limit {LIMIT}"
        );
        assert_eq!(fabric.blocked_senders("core"), LIMIT);
        // try_deliver never waits.
        let e = fabric
            .try_deliver(Envelope::new(Port::new("h", "core", "c"), "k", vec![]))
            .await
            .unwrap_err();
        assert!(matches!(e, CellError::Overloaded { ref vat } if vat == "core"));
        // A deadline-aware send times out instead of parking forever.
        let e = fabric
            .deliver_within(
                Envelope::new(Port::new("h", "core", "c"), "k", vec![]),
                std::time::Duration::from_millis(10),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(e, CellError::Overloaded { .. } | CellError::Timeout(_)),
            "{e:?}"
        );

        // Drain the mailbox: every accepted send must arrive exactly once.
        let drain = tokio::spawn(async move {
            let mut got = HashSet::new();
            while let Ok(Some(VatInput::Env(env))) =
                tokio::time::timeout(std::time::Duration::from_millis(500), rx.recv()).await
            {
                let mut b = [0u8; 8];
                if env.payload.len() == 8 {
                    b.copy_from_slice(&env.payload);
                    assert!(got.insert(u64::from_le_bytes(b)), "duplicate delivery");
                }
            }
            got
        });
        let mut accepted = HashSet::new();
        let mut shed = 0usize;
        for t in tasks {
            let (i, r) = t.await.unwrap();
            match r {
                Ok(()) => {
                    accepted.insert(i as u64);
                }
                Err(CellError::Overloaded { .. }) => shed += 1,
                Err(e) => panic!("unexpected error {e:?}"),
            }
        }
        let got = drain.await.unwrap();
        assert_eq!(accepted.len(), CAP + LIMIT, "accepted = mailbox + waiters");
        assert_eq!(shed, N - CAP - LIMIT);
        assert_eq!(got, accepted, "every accepted send arrives, nothing else");
        assert_eq!(fabric.blocked_senders("core"), 0);
        assert!(metrics.counter("fabric_overloaded") >= shed as u64);
    }

    async fn settled(p: &Promises, pid: PromiseId) -> Result<Vec<u8>, String> {
        tokio::time::timeout(std::time::Duration::from_secs(2), p.waiter(pid))
            .await
            .expect("the promise never settled")
            .unwrap()
    }

    fn piped(fabric: &Fabric, to: &str) -> (PromiseId, PromiseId) {
        let p = fabric.promises();
        let (first, next) = (p.mint(), p.mint());
        let cont = Continuation {
            to: Port::new(to, "gone", "c"),
            kind: "k".into(),
            next: Some(next),
        };
        Route::pipe_continuation(fabric, first, cont).unwrap();
        (first, next)
    }

    /// A follow-up message that cannot be delivered fails its promise: to a
    /// vat that is not there, to a host that is not linked, and when it is
    /// piped onto a call that is already answered.
    #[tokio::test]
    async fn an_undeliverable_continuation_fails_its_promise() {
        let fabric = Fabric::new("h", Promises::new());
        for (to, why) in [("h", "no local vat"), ("elsewhere", "no route")] {
            let (first, next) = piped(&fabric, to);
            let mut reply =
                Envelope::new(Port::new("h", "", ""), Envelope::KIND_REPLY, b"v".to_vec());
            reply.id = first;
            Route::deliver(&fabric, reply).await.unwrap();
            let e = settled(fabric.promises(), next).await.unwrap_err();
            assert!(e.contains(why), "{e}");
            assert!(!fabric.is_inflight(next), "still counted as under way");
        }
        let done = fabric.promises().mint();
        fabric.promises().resolve_notify(done, b"v".to_vec());
        let next = fabric.promises().mint();
        let cont = Continuation {
            to: Port::new("h", "gone", "c"),
            kind: "k".into(),
            next: Some(next),
        };
        Route::pipe_continuation(&fabric, done, cont).unwrap();
        assert!(settled(fabric.promises(), next).await.is_err());
    }

    /// The first message of a chain cannot be delivered: the error comes
    /// back and no promise of the chain is left behind.
    #[tokio::test]
    async fn a_chain_that_cannot_start_leaves_nothing_pending() {
        let fabric = Fabric::new("h", Promises::new());
        let to = Port::new("h", "gone", "c");
        let pending = |f: &Fabric| {
            f.promises()
                .expire_older_than(std::time::Duration::ZERO)
                .len()
        };
        let r = fabric
            .call_pipelined(to.clone(), "k", vec![], to.clone(), "k")
            .await;
        assert!(r.is_err());
        assert_eq!(pending(&fabric), 0);
        let r = fabric
            .call(to, "k", vec![], std::time::Duration::from_secs(1))
            .await;
        assert!(r.is_err());
        assert_eq!(pending(&fabric), 0);
    }
}
