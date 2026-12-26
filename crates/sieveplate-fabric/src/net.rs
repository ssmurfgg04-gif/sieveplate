//! Secure framed TCP transport — Phase 4 multi-host + hardening.
//!
//! Every TCP link runs the SIEVE1 handshake first (see [`crate::secure`]):
//! both hosts prove identity with hybrid Ed25519+ML-DSA signatures, and all
//! subsequent frames are sealed with ChaCha20-Poly1305 under per-direction
//! sequence numbers (replay/reorder rejected). The wire format per frame:
//! `u32 big-endian length | sealed ciphertext (payload + 16-byte tag)`.
//!
//! Inside the encrypted channel, frames carry length-prefixed bincode
//! [`Envelope`]s (the same `frame()`/`unframe()` codec as before). The
//! first inner envelope on an inbound link is the `__hello` handshake
//! naming the sender's host, so both sides learn how to route replies.
//!
//! The old plaintext transport is gone: encryption is on by default, not a
//! feature flag (ADR-0004). Host identities live in
//! `<runtime>/fabric/identity.json`, pinned peers in `known_peers.json`.

use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

use crate::error::FabricError;
use crate::identity::{HostIdentity, KnownPeers, RotationStatement};
use crate::router::{Fabric, PeerTx};
use crate::secure;
use sieveplate_core::{Envelope, Port};

/// Hard upper bound for any frame length field (plaintext or sealed).
const MAX_FRAME: u32 = 64 * 1024 * 1024;

/// SA-12: default limit for one sealed frame from an authenticated peer.
/// Larger frames are skipped without allocation and count as violations.
pub const DEFAULT_MAX_FRAME: u32 = 4 * 1024 * 1024;
/// SA-12: default per-peer (per authenticated identity, across all its
/// links) budget of sealed bytes allocated at once.
pub const DEFAULT_PEER_INFLIGHT_BUDGET: usize = 16 * 1024 * 1024;
/// SA-12: a link is closed after this many frame-limit violations.
///
/// Default 1 (review N4): the first oversized or over-budget frame closes
/// the link. A discarded frame was a message the peer meant to send, and
/// dropping it while the link stays up loses it without notice; a closed
/// link is visible to both sides and to the layers that retry (the outbox
/// relay). Raise it with [`LinkConfig::with_max_violations`] to tolerate
/// (and log) a few.
pub const DEFAULT_MAX_FRAME_VIOLATIONS: u32 = 1;

/// SA-12: in-flight sealed bytes per authenticated peer identity.
#[derive(Debug)]
pub struct PeerBudget {
    limit: usize,
    used: std::sync::Mutex<std::collections::HashMap<String, usize>>,
}

impl PeerBudget {
    pub fn new(limit: usize) -> Self {
        PeerBudget {
            limit,
            used: Default::default(),
        }
    }

    /// Reserve `len` bytes for `peer`; `None` when that would exceed the
    /// budget. The reservation is released on drop.
    pub fn reserve(self: &Arc<Self>, peer: &str, len: usize) -> Option<BudgetReservation> {
        let mut used = self.used.lock().unwrap_or_else(|e| e.into_inner());
        let cur = used.entry(peer.to_string()).or_insert(0);
        if cur.checked_add(len)? > self.limit {
            return None;
        }
        *cur += len;
        Some(BudgetReservation {
            budget: self.clone(),
            peer: peer.to_string(),
            len,
        })
    }

    /// Bytes currently reserved for `peer`.
    pub fn in_flight(&self, peer: &str) -> usize {
        let used = self.used.lock().unwrap_or_else(|e| e.into_inner());
        used.get(peer).copied().unwrap_or(0)
    }
}

/// A held slice of a peer's in-flight budget.
#[derive(Debug)]
pub struct BudgetReservation {
    budget: Arc<PeerBudget>,
    peer: String,
    len: usize,
}

impl Drop for BudgetReservation {
    fn drop(&mut self) {
        let mut used = self.budget.used.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cur) = used.get_mut(&self.peer) {
            *cur = cur.saturating_sub(self.len);
            if *cur == 0 {
                used.remove(&self.peer);
            }
        }
    }
}

/// SA-12: frame limits applied by the sealed-frame reader.
#[derive(Debug, Clone)]
pub struct FrameLimits {
    /// Largest sealed frame accepted (default [`DEFAULT_MAX_FRAME`]).
    pub max_frame: u32,
    /// Violations tolerated before the link is closed.
    pub max_violations: u32,
    /// Shared per-identity in-flight byte budget.
    pub budget: Arc<PeerBudget>,
}

impl Default for FrameLimits {
    fn default() -> Self {
        FrameLimits {
            max_frame: DEFAULT_MAX_FRAME,
            max_violations: DEFAULT_MAX_FRAME_VIOLATIONS,
            budget: Arc::new(PeerBudget::new(DEFAULT_PEER_INFLIGHT_BUDGET)),
        }
    }
}

/// Outcome of reading one sealed frame off the wire.
#[derive(Debug)]
pub(crate) enum SealedRead {
    /// A frame within limits; the reservation covers its allocation.
    Frame(Vec<u8>, BudgetReservation),
    /// Length over the limit or over the peer budget: the body was
    /// discarded in place (streamed to a sink, never allocated).
    Violation(usize),
}

/// Read one `len | sealed` frame, checking the length against the limit
/// and the peer's in-flight budget BEFORE allocating (SA-12).
pub(crate) async fn read_sealed<R: AsyncRead + Unpin>(
    rd: &mut R,
    limits: &FrameLimits,
    peer: &str,
) -> Result<SealedRead, FabricError> {
    let mut raw = [0u8; 4];
    rd.read_exact(&mut raw).await?;
    let len = u32::from_be_bytes(raw) as usize;
    let reservation = if len <= limits.max_frame as usize {
        limits.budget.reserve(peer, len)
    } else {
        None
    };
    match reservation {
        Some(res) => {
            let mut sealed = vec![0u8; len];
            rd.read_exact(&mut sealed).await?;
            Ok(SealedRead::Frame(sealed, res))
        }
        None => {
            let mut body = (&mut *rd).take(len as u64);
            let n = tokio::io::copy(&mut body, &mut tokio::io::sink()).await?;
            if n != len as u64 {
                return Err(FabricError::Codec("eof inside discarded frame".into()));
            }
            Ok(SealedRead::Violation(len))
        }
    }
}

/// Read buffer for TCP links.
const READ_BUF: usize = 64 * 1024;

/// The writer coalesces queued frames into one write up to this many bytes.
const WRITE_BATCH: usize = 256 * 1024;

/// Upper bound on the pre-authentication SIEVE1 handshake for TCP links.
/// Without it an unauthenticated client can open sockets and never speak,
/// pinning a task + fd each forever (security audit SA-03).
pub const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// A link that delivers no frame for this long is treated as dead (the
/// peer crashed, hung, or the network silently drops packets). Every
/// fabric re-announces its route table on every link every
/// [`Fabric::MESH_REFRESH_SECS`], so a live peer is never quiet this long.
/// Without it a silent partition (no FIN, no RST) left the link "up"
/// forever: calls waited for their timeout and routes kept pointing at it.
/// The effective timeout is never below 3x the fabric's mesh refresh.
pub const DEFAULT_LINK_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

/// Upper bound on an outbound TCP connect (a SYN into a partition can
/// otherwise wait for the kernel's ~2 minute retry limit).
pub const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Link security configuration: who we are, who we trust, and (after a
/// key rotation) the rotation statement we present to stale peers.
#[derive(Clone)]
pub struct LinkConfig {
    pub identity: HostIdentity,
    pub peers: Arc<KnownPeers>,
    /// Present when this host has rotated (ADR-0007): peers still pinning
    /// old keys verify the statement and re-pin during the handshake.
    pub rotation: Option<RotationStatement>,
    /// SA-07: extra FABRIC names an authenticated identity may announce in
    /// `__hello` (identity host → allowed fabric names). By default a peer
    /// may only claim its own identity name.
    pub fabric_aliases: std::collections::HashMap<String, Vec<String>>,
    /// SA-12: sealed-frame size limit, violation tolerance and per-peer
    /// in-flight budget.
    pub frame_limits: FrameLimits,
    /// Close a link that delivered nothing for this long (`None`: never,
    /// for slow store-and-forward transports). See
    /// [`DEFAULT_LINK_IDLE_TIMEOUT`].
    pub idle_timeout: Option<std::time::Duration>,
}

impl LinkConfig {
    pub fn new(identity: HostIdentity, peers: Arc<KnownPeers>) -> Self {
        LinkConfig {
            identity,
            peers,
            rotation: None,
            fabric_aliases: Default::default(),
            frame_limits: FrameLimits::default(),
            idle_timeout: Some(DEFAULT_LINK_IDLE_TIMEOUT),
        }
    }

    /// Dead-link detection: close a link with no frame for `t` (`None`
    /// disables it). Raised to at least 3x the fabric's mesh refresh.
    pub fn with_idle_timeout(mut self, t: Option<std::time::Duration>) -> Self {
        self.idle_timeout = t;
        self
    }

    /// Allow the peer authenticated as `identity` to announce itself under
    /// the fabric name `fabric_name` (SA-07 binding).
    pub fn with_fabric_alias(mut self, identity: &str, fabric_name: &str) -> Self {
        self.fabric_aliases
            .entry(identity.to_string())
            .or_default()
            .push(fabric_name.to_string());
        self
    }

    /// Set the largest sealed frame accepted from peers (SA-12).
    pub fn with_max_frame(mut self, max_frame: u32) -> Self {
        self.frame_limits.max_frame = max_frame.min(MAX_FRAME);
        self
    }

    /// Frame-limit violations tolerated (each discarded frame is logged)
    /// before the link is closed; at least 1. See
    /// [`DEFAULT_MAX_FRAME_VIOLATIONS`].
    pub fn with_max_violations(mut self, n: u32) -> Self {
        self.frame_limits.max_violations = n.max(1);
        self
    }

    /// May the peer authenticated as `identity` call itself `name`?
    pub fn hello_allowed(&self, identity: &str, name: &str) -> bool {
        name == identity
            || self
                .fabric_aliases
                .get(identity)
                .is_some_and(|v| v.iter().any(|n| n == name))
    }

    /// Open the standard fabric directory layout:
    /// identity + latest rotation statement + known peers.
    pub fn open(dir: &std::path::Path, host: &str) -> Result<Self, FabricError> {
        let identity = HostIdentity::load_or_create(dir, host)?;
        let rotation = HostIdentity::latest_rotation(dir)
            .filter(|stmt| stmt.core.new_generation == identity.generation);
        let peers = Arc::new(KnownPeers::open(dir.join("known_peers.json"))?);
        Ok(LinkConfig {
            identity,
            peers,
            rotation,
            fabric_aliases: Default::default(),
            frame_limits: FrameLimits::default(),
            idle_timeout: Some(DEFAULT_LINK_IDLE_TIMEOUT),
        })
    }
}

/// Serialize an envelope into a length-prefixed frame (the *plaintext*
/// payload carried inside a sealed channel frame).
pub fn frame(env: &Envelope) -> Result<Vec<u8>, FabricError> {
    let body = bincode::serialize(env).map_err(|e| FabricError::Codec(e.to_string()))?;
    let mut out = Vec::with_capacity(4 + body.len());
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&body);
    Ok(out)
}

/// Parse one plaintext frame from the buffer; returns (envelope, bytes consumed).
pub fn unframe(buf: &[u8]) -> Result<Option<(Envelope, usize)>, FabricError> {
    if buf.len() < 4 {
        return Ok(None);
    }
    let len = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
    if len > MAX_FRAME as usize {
        return Err(FabricError::Codec(format!("frame too large: {len}")));
    }
    if buf.len() < 4 + len {
        return Ok(None);
    }
    let env: Envelope =
        bincode::deserialize(&buf[4..4 + len]).map_err(|e| FabricError::Codec(e.to_string()))?;
    Ok(Some((env, 4 + len)))
}

/// Run the accept loop for this host. Every inbound connection performs a
/// SIEVE1 handshake before a single envelope flows.
pub async fn serve(fabric: Fabric, addr: &str, link: LinkConfig) -> Result<Network, FabricError> {
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    fabric.track_listener(tokio::spawn(async move {}));
    let net_fabric = fabric.clone();
    let task = tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, peer_addr)) => {
                    let accepted_fabric = fabric.clone();
                    let fabric = fabric.clone();
                    let link = link.clone();
                    let t = tokio::spawn(async move {
                        if let Err(e) = inbound(fabric, stream, link, peer_addr.to_string()).await {
                            tracing::debug!(error = %e, "inbound connection closed");
                        }
                    });
                    accepted_fabric.track_link(t);
                }
                Err(e) => {
                    tracing::warn!(error = %e, "accept failed");
                    break;
                }
            }
        }
    });
    Ok(Network {
        handle: task,
        local_addr,
        fabric: net_fabric,
    })
}

/// Handle to a running listener.
pub struct Network {
    handle: tokio::task::JoinHandle<()>,
    fabric: Fabric,
    /// The bound address (useful with port :0 in tests).
    pub local_addr: std::net::SocketAddr,
}

impl Network {
    /// Stop accepting AND tear down every established link (sockets close;
    /// the far end sees EOF and runs its crash detection).
    pub fn shutdown(&self) {
        self.handle.abort();
        self.fabric.crash_links();
    }
}

/// The authenticated identity of a link plus the fabric names it may use.
pub(crate) struct PeerAuth {
    identity: String,
    names: Vec<String>,
    limits: FrameLimits,
    idle: Option<std::time::Duration>,
}

impl PeerAuth {
    fn new(link: &LinkConfig, identity: &str) -> Self {
        PeerAuth {
            identity: identity.to_string(),
            names: link
                .fabric_aliases
                .get(identity)
                .cloned()
                .unwrap_or_default(),
            limits: link.frame_limits.clone(),
            idle: link.idle_timeout,
        }
    }

    fn allows(&self, name: &str) -> bool {
        name == self.identity || self.names.iter().any(|n| n == name)
    }
}

/// Ends a link's writer when the task that reads the link is dropped
/// before its time (a crash, or a panic). `Fabric::crash_links` aborts both,
/// but a link that is only just being made may have no writer to abort yet:
/// left alone, that writer kept the socket open and its heartbeats going, so
/// the far end took the link for a live one and sent, and sent again, into a
/// socket that nobody read.
pub(crate) struct WriterGuard(Option<tokio::task::AbortHandle>);

impl WriterGuard {
    /// The reader is done: the writer sends what it still has, and ends.
    fn finish(mut self) {
        self.0 = None;
    }
}

impl Drop for WriterGuard {
    fn drop(&mut self) {
        if let Some(w) = self.0.take() {
            w.abort();
        }
    }
}

/// Sealed-frame pump shared by inbound and outbound links.
///
/// Peers are keyed by their FABRIC host name (the name routes are
/// announced under), which arrives in the first `__hello` frame. Until
/// hello arrives the link is attached under `attach_now` (the handshake
/// identity name / caller alias); when hello names a different fabric
/// host the entry is moved. On ANY teardown the final name is used for
/// crash detection, so route withdrawal hits the right entry.
pub(crate) async fn pump<R>(
    fabric: Fabric,
    mut rd: R,
    mut sec_rx: secure::SecureRx,
    tx: PeerTx,
    writer: WriterGuard,
    attach_now: String,
    auth: PeerAuth,
) where
    R: AsyncRead + Unpin,
{
    let mut my_conn = fabric.attach_peer(&attach_now, tx.clone());
    let mut peer_name = attach_now;
    let limits = auth.limits.clone();
    let mut violations = 0u32;
    // Live peers re-announce routes every mesh refresh, so silence for
    // several refreshes means the peer (or the path to it) is gone.
    let idle = auth.idle.map(|d| {
        d.max(std::time::Duration::from_secs(
            3 * fabric.mesh_refresh_secs().max(1),
        ))
    });
    loop {
        let next = match idle {
            Some(d) => {
                match tokio::time::timeout(d, read_sealed(&mut rd, &limits, &auth.identity)).await {
                    Ok(r) => r,
                    Err(_) => {
                        tracing::warn!(
                            peer = %peer_name,
                            idle_s = d.as_secs_f64(),
                            "no frame from peer within the idle timeout; closing link as dead"
                        );
                        break;
                    }
                }
            }
            None => read_sealed(&mut rd, &limits, &auth.identity).await,
        };
        let plain = match next {
            Ok(SealedRead::Frame(sealed, _reservation)) => match sec_rx.open(&sealed) {
                Ok(p) => p,
                Err(_) => break, // tamper/replay: link down
            },
            Ok(SealedRead::Violation(len)) => {
                // SA-12: never allocated; skip its sequence slot.
                sec_rx.skip();
                violations += 1;
                tracing::warn!(
                    peer = %peer_name,
                    len,
                    max = limits.max_frame,
                    violations,
                    "sealed frame over limit or peer budget; discarded"
                );
                if violations >= limits.max_violations {
                    tracing::warn!(peer = %peer_name, "too many frame-limit violations; closing link");
                    break;
                }
                continue;
            }
            Err(_) => break, // EOF/IO error: link down
        };
        match unframe(&plain) {
            Ok(Some((env, _))) => {
                if env.kind == "__hello" {
                    // The remote's FABRIC name — routes are announced under
                    // it. Re-key the peer entry when it differs from the
                    // provisional attach name.
                    if let Ok(name) = String::from_utf8(env.payload) {
                        // SA-07: the announced fabric name must be bound
                        // to the authenticated identity. A mismatch is a
                        // takeover attempt: close the link.
                        if !name.is_empty() && !auth.allows(&name) {
                            tracing::warn!(
                                identity = %auth.identity,
                                claimed = %name,
                                "peer announced a fabric name not bound to its identity; closing link"
                            );
                            break;
                        }
                        if !name.is_empty() && name != peer_name {
                            fabric.drop_peer(&peer_name);
                            my_conn = fabric.attach_peer(&name, tx.clone());
                            peer_name = name;
                        }
                    }
                    continue;
                }
                if env.kind == crate::router::KIND_ROUTES {
                    // SA-07 (routes): a peer may not announce a path to
                    // us, nor present itself under another bound name.
                    match serde_json::from_slice::<crate::mesh::RouteAnnounce>(&env.payload) {
                        Ok(ann) if ann.from != peer_name => tracing::warn!(
                            peer = %peer_name,
                            claimed = %ann.from,
                            "route announcement under a foreign name dropped"
                        ),
                        Ok(mut ann) => {
                            let me = fabric.host().to_string();
                            ann.entries.retain(|e| e.host != me);
                            fabric.mesh_receive(&ann);
                            fabric.learn_receipts(&peer_name, &ann, &env.payload);
                        }
                        Err(e) => tracing::warn!(
                            error = %e,
                            peer = %peer_name,
                            "bad route announcement"
                        ),
                    }
                    continue;
                }
                // SA-09 / SA-11: per-peer admission before delivery.
                if let Err(reason) = fabric.admit_from_peer(&peer_name, &env) {
                    tracing::warn!(peer = %peer_name, kind = %env.kind, %reason, "envelope from peer denied");
                    if env.kind != Envelope::KIND_REPLY && env.kind != Envelope::KIND_FAULT {
                        if let (Some(pid), Some(from)) = (env.reply_to, env.from.clone()) {
                            // Fail the caller's promise on ITS host: the
                            // fault goes straight back on this link.
                            let mut fault = Envelope::new(
                                from,
                                Envelope::KIND_FAULT,
                                format!("denied by peer policy: {reason}").into_bytes(),
                            );
                            fault.id = pid;
                            if let Ok(bytes) = frame(&fault) {
                                let _ = tx.send(bytes).await;
                            }
                        }
                    }
                    continue;
                }
                let caller = env.reply_to.zip(env.from.clone());
                if let Err(e) = fabric.deliver(env).await {
                    tracing::warn!(
                        error = %e,
                        peer = %peer_name,
                        "inbound envelope delivery failed"
                    );
                    if let Some((pid, from)) = caller {
                        // A call: its promise, on its host, has to fail.
                        let mut fault =
                            Envelope::new(from, Envelope::KIND_FAULT, e.to_string().into_bytes());
                        fault.id = pid;
                        if let Ok(bytes) = frame(&fault) {
                            let _ = tx.send(bytes).await;
                        }
                    }
                }
            }
            Ok(None) => {
                // Clean EOF or protocol error: same treatment either way.
            }
            Err(e) => {
                // Replay/tamper: kill the link rather than risk state.
                tracing::warn!(error = %e, peer = %peer_name, "sealed frame rejected; closing link");
            }
        }
    }
    // Link down (EOF/tamper/error): treat as a peer crash under the name
    // the mesh knows — but ONLY if this connection is still the current
    // one for that name (a relinked peer supersedes a dead old socket).
    fabric.peer_disconnected_conn(&peer_name, my_conn);
    writer.finish();
}

/// Inbound: SIEVE1 responder handshake, then hello + sealed frame pump.
async fn inbound(
    fabric: Fabric,
    stream: TcpStream,
    link: LinkConfig,
    peer_addr: String,
) -> Result<(), FabricError> {
    // Frames are small and request/reply shaped: without TCP_NODELAY,
    // Nagle + delayed ACK stall every exchange by ~40 ms.
    stream.set_nodelay(true)?;
    let (rd, wr) = stream.into_split();
    let rd = tokio::io::BufReader::with_capacity(READ_BUF, rd);
    establish_inbound(fabric, rd, wr, link, peer_addr, Some(HANDSHAKE_TIMEOUT)).await
}

/// Transport-agnostic inbound link: SIEVE1 responder over ANY duplex byte
/// stream (TCP today, the GitHub-issue bus and stdio in tests). Runs the
/// handshake, announces our fabric name inside the sealed channel, then
/// pumps envelopes until the stream closes.
pub(crate) async fn establish_inbound<R, W>(
    fabric: Fabric,
    mut rd: R,
    mut wr: W,
    link: LinkConfig,
    peer_label: String,
    hs_timeout: Option<std::time::Duration>,
) -> Result<(), FabricError>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let hs = secure::responder(
        &mut rd,
        &mut wr,
        &link.identity,
        &link.peers,
        link.rotation.as_ref(),
    );
    let channel = match hs_timeout {
        Some(d) => tokio::time::timeout(d, hs)
            .await
            .map_err(|_| FabricError::Handshake(format!("timed out after {d:?}")))??,
        None => hs.await?,
    };
    let id_host = channel.peer.host.clone(); // authenticator name (pinning)
    let (tx, rx) = mpsc::channel::<Vec<u8>>(1024);
    let writer_task = spawn_writer(wr, rx, channel.tx, link.frame_limits.max_frame);
    let writer = WriterGuard(Some(writer_task.abort_handle()));
    fabric.track_link(writer_task);
    tracing::info!(peer = %id_host, addr = %peer_label, "secure link established (inbound)");

    // Announce ourselves INSIDE the encrypted channel (fabric name).
    let hello = Envelope::new(
        Port::new("", "", ""),
        "__hello",
        fabric.host().to_string().into_bytes(),
    );
    let _ = tx.send(frame(&hello)?).await;

    let auth = PeerAuth::new(&link, &id_host);
    pump(fabric, rd, channel.rx, tx, writer, id_host, auth).await;
    Ok(())
}

/// Outbound: SIEVE1 initiator handshake, then attach + pump.
pub async fn connect_peer(
    fabric: &Fabric,
    alias: &str,
    addr: &str,
    link: &LinkConfig,
) -> Result<(), FabricError> {
    let alias = alias.to_string(); // owned: the reader task outlives this call
    let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
        .await
        .map_err(|_| {
            FabricError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("connect to {addr} timed out after {CONNECT_TIMEOUT:?}"),
            ))
        })??;
    stream.set_nodelay(true)?;
    let (rd, wr) = stream.into_split();
    // Buffered reads: one syscall can carry many small sealed frames.
    let rd = tokio::io::BufReader::with_capacity(READ_BUF, rd);
    tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        establish_outbound(fabric, rd, wr, &alias, link),
    )
    .await
    .map_err(|_| FabricError::Handshake(format!("timed out after {HANDSHAKE_TIMEOUT:?}")))?
}

/// Keep a link to `peer` (fabric name) at `addr` up for as long as the
/// fabric lives: dial now, and redial with back-off (100 ms doubling to
/// 5 s) whenever the link is gone — the peer was not up yet, crashed and
/// restarted, or the link was closed as dead after a partition. Returns
/// a handle that stops the supervisor (it is also tracked by the fabric,
/// so a host shutdown stops it).
///
/// Run it on ONE side of each pair (for example the host whose name sorts
/// lower); both sides redialing is harmless but makes duplicate sockets
/// that the fabric then supersedes.
pub fn keep_linked(
    fabric: &Fabric,
    peer: &str,
    addr: &str,
    link: LinkConfig,
) -> tokio::task::AbortHandle {
    let (fabric2, peer, addr) = (fabric.clone(), peer.to_string(), addr.to_string());
    let task = tokio::spawn(async move {
        let fabric = fabric2;
        let mut backoff = std::time::Duration::from_millis(100);
        let mut failures = 0u32;
        loop {
            if fabric.peers().iter().any(|p| p == &peer) {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                continue;
            }
            match connect_peer(&fabric, &peer, &addr, &link).await {
                Ok(()) => {
                    if failures > 0 {
                        tracing::info!(peer = %peer, %addr, failures, "link re-established");
                    }
                    failures = 0;
                    backoff = std::time::Duration::from_millis(100);
                    // Give hello/attach a moment before checking again.
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                }
                Err(e) => {
                    failures += 1;
                    if failures == 1 || failures.is_power_of_two() {
                        tracing::warn!(peer = %peer, %addr, error = %e, failures, "dial failed; retrying");
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(std::time::Duration::from_secs(5));
                }
            }
        }
    });
    let abort = task.abort_handle();
    // Tracked like a link: a host crash/shutdown stops the redialing too.
    fabric.track_link(task);
    abort
}

/// Transport-agnostic outbound link: SIEVE1 initiator over ANY duplex byte
/// stream. Attach synchronously (alias) so callers can send immediately;
/// the pump re-keys the entry to the remote's announced fabric name.
pub(crate) async fn establish_outbound<R, W>(
    fabric: &Fabric,
    mut rd: R,
    mut wr: W,
    alias: &str,
    link: &LinkConfig,
) -> Result<(), FabricError>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let alias = alias.to_string(); // owned: the reader task outlives this call
    let channel = secure::initiator(
        &mut rd,
        &mut wr,
        &link.identity,
        &link.peers,
        &alias,
        link.rotation.as_ref(),
    )
    .await?;
    let (tx, rx) = mpsc::channel::<Vec<u8>>(1024);
    let writer_task = spawn_writer(wr, rx, channel.tx, link.frame_limits.max_frame);
    let writer = WriterGuard(Some(writer_task.abort_handle()));
    fabric.track_link(writer_task);
    tracing::info!(peer = %alias, "secure link established (outbound)");

    // Announce ourselves INSIDE the encrypted channel (fabric name). The
    // pump attaches the link under the remote's announced fabric name.
    let hello = Envelope::new(
        Port::new("", "", ""),
        "__hello",
        fabric.host().to_string().into_bytes(),
    );
    let _ = tx.send(frame(&hello)?).await;

    fabric.attach_peer(&alias, tx.clone());
    let auth = PeerAuth::new(link, &channel.peer.host);
    let reader = tokio::spawn(pump(
        fabric.clone(),
        rd,
        channel.rx,
        tx,
        writer,
        alias,
        auth,
    ));
    fabric.track_link(reader);
    Ok(())
}

/// Writer half: seals payloads and writes `len | sealed` to the socket.
/// Returns the task handle (tracked by the fabric so crash teardown can
/// close the write half — otherwise an aborted reader leaves the socket
/// half-open and the far end never sees EOF).
fn spawn_writer<W>(
    mut wr: W,
    mut rx: mpsc::Receiver<Vec<u8>>,
    mut sec: secure::SecureTx,
    max_frame: u32,
) -> tokio::task::JoinHandle<()>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut buf: Vec<u8> = Vec::with_capacity(64 * 1024);
        while let Some(first) = rx.recv().await {
            // Coalesce whatever is already queued into ONE write (frames stay
            // individually sealed and length-prefixed): a burst of small
            // envelopes costs one syscall + flush instead of two each.
            buf.clear();
            let mut next = Some(first);
            let mut stop = false;
            while let Some(plain) = next.take() {
                // SA-12: the peer would discard it as a violation; refuse here.
                if plain.len().saturating_add(secure::TAG) > max_frame as usize {
                    tracing::error!(
                        len = plain.len(),
                        max_frame,
                        "outbound frame over limit; dropped"
                    );
                } else {
                    match sec.seal(&plain) {
                        Ok(sealed) => {
                            buf.extend_from_slice(&(sealed.len() as u32).to_be_bytes());
                            buf.extend_from_slice(&sealed);
                        }
                        Err(e) => {
                            tracing::error!(error = %e, "seal failed; writer stopping");
                            stop = true;
                            break;
                        }
                    }
                }
                if buf.len() < WRITE_BATCH {
                    next = rx.try_recv().ok();
                }
            }
            if !buf.is_empty() && (wr.write_all(&buf).await.is_err() || wr.flush().await.is_err()) {
                break;
            }
            if stop {
                break;
            }
        }
    })
}

#[cfg(test)]
mod sa_tests {
    use super::*;
    use crate::identity::HostIdentity;
    use sieveplate_core::Promises;

    /// SA-03 regression: a client that connects and never speaks is cut
    /// off by the handshake timeout instead of holding the task forever.
    #[tokio::test]
    async fn silent_client_hits_handshake_timeout() {
        let dir = std::env::temp_dir().join(format!(
            "spx-net-sa-{}-{}",
            std::process::id(),
            sieveplate_core::ids::next_id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let link = LinkConfig::new(
            HostIdentity::generate("beta").unwrap(),
            Arc::new(KnownPeers::open(dir.join("peers.json")).unwrap()),
        );
        let fabric = Fabric::new("beta", Promises::new());
        let (_client, server) = tokio::io::duplex(1 << 16);
        let (rd, wr) = tokio::io::split(server);
        let r = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            establish_inbound(
                fabric,
                rd,
                wr,
                link,
                "silent".into(),
                Some(std::time::Duration::from_millis(100)),
            ),
        )
        .await
        .expect("handshake timeout did not fire");
        assert!(matches!(r, Err(FabricError::Handshake(_))), "{r:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Two hosts, "a" and "b", with their files below `root`.
    fn pair(root: &std::path::Path) -> [(Fabric, LinkConfig); 2] {
        ["a", "b"].map(|n| {
            let link = LinkConfig::open(&root.join(n), n).unwrap();
            (Fabric::new(n, Promises::new()), link)
        })
    }

    /// Half a link is no link: when the task that reads it dies, the
    /// writer must not go on answering for it. The far end would take its
    /// heartbeats for a live link and send into a socket that nobody reads.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dead_reader_takes_its_writer_along() {
        let root = std::env::temp_dir().join(format!(
            "spx-net-half-{}-{}",
            std::process::id(),
            sieveplate_core::ids::next_id()
        ));
        let [(a, link_a), (b, link_b)] = pair(&root);
        let (near, far) = tokio::io::duplex(1 << 16);
        let (rd, wr) = tokio::io::split(far);
        let task = tokio::spawn(establish_inbound(
            b.clone(),
            rd,
            wr,
            link_b,
            "a".into(),
            None,
        ));
        let (rd, wr) = tokio::io::split(near);
        establish_outbound(&a, rd, wr, "b", &link_a).await.unwrap();
        let t0 = std::time::Instant::now();
        while b.peers().is_empty() {
            assert!(t0.elapsed().as_secs() < 10, "no link");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        task.abort();
        // Longer than the idle timeout (3 s): it does not catch this one.
        let t0 = std::time::Instant::now();
        while !a.peers().is_empty() {
            assert!(
                t0.elapsed().as_secs() < 8,
                "the dead link still looks alive"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Oversized plaintext frame headers are rejected without allocating.
    #[test]
    fn oversized_inner_frame_rejected() {
        let mut buf = (MAX_FRAME + 1).to_be_bytes().to_vec();
        buf.extend_from_slice(&[0u8; 16]);
        assert!(unframe(&buf).is_err());
    }

    async fn write_discardable<W: AsyncWrite + Unpin>(w: &mut W, len: usize) {
        w.write_all(&(len as u32).to_be_bytes()).await.unwrap();
        let chunk = vec![0u8; 64 * 1024];
        let mut left = len;
        while left > 0 {
            let n = left.min(chunk.len());
            w.write_all(&chunk[..n]).await.unwrap();
            left -= n;
        }
    }

    /// SA-12: a header claiming 64 MiB is rejected before any allocation:
    /// nothing is reserved against the peer budget and the body is
    /// streamed to a sink; the next in-limit frame still reads.
    #[tokio::test]
    async fn sa12_64mib_frame_rejected_without_allocation() {
        let limits = FrameLimits::default();
        assert_eq!(limits.max_frame, 4 * 1024 * 1024);
        let (mut client, mut server) = tokio::io::duplex(1 << 16);
        let writer = tokio::spawn(async move {
            write_discardable(&mut client, 64 * 1024 * 1024).await;
            client.write_all(&3u32.to_be_bytes()).await.unwrap();
            client.write_all(b"abc").await.unwrap();
            client
        });
        let r = read_sealed(&mut server, &limits, "mallory").await.unwrap();
        assert!(
            matches!(r, SealedRead::Violation(n) if n == 64 * 1024 * 1024),
            "{r:?}"
        );
        assert_eq!(limits.budget.in_flight("mallory"), 0);
        match read_sealed(&mut server, &limits, "mallory").await.unwrap() {
            SealedRead::Frame(b, _res) => {
                assert_eq!(b, b"abc");
                assert_eq!(limits.budget.in_flight("mallory"), 3);
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(limits.budget.in_flight("mallory"), 0);
        let _ = writer.await;
    }

    /// SA-12: the per-peer in-flight budget is shared by all links of an
    /// identity and is checked before allocating.
    #[test]
    fn sa12_peer_budget_bounds_in_flight_bytes() {
        let b = Arc::new(PeerBudget::new(10));
        let r1 = b.reserve("p", 6).unwrap();
        assert!(b.reserve("p", 5).is_none());
        assert!(b.reserve("q", 5).is_some());
        drop(r1);
        assert!(b.reserve("p", 10).is_some());
        assert!(b.reserve("p", usize::MAX).is_none());
    }

    /// SA-12: an in-limit frame after a violation still opens (sequence
    /// slot skipped), and the link is closed after N violations.
    #[tokio::test]
    async fn sa12_link_closed_after_repeated_violations() {
        let (mut stx, srx) = secure::test_pair();
        let fabric = Fabric::new("beta", Promises::new());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (rd, _wr) = tokio::io::split(server);
        let (tx, _rx) = mpsc::channel::<Vec<u8>>(16);
        let link = LinkConfig::new(
            HostIdentity::generate("beta").unwrap(),
            Arc::new(
                KnownPeers::open(std::env::temp_dir().join(format!(
                    "spx-sa12-{}-{}.json",
                    std::process::id(),
                    sieveplate_core::ids::next_id()
                )))
                .unwrap(),
            ),
        )
        .with_max_frame(1024)
        .with_max_violations(3);
        let auth = PeerAuth::new(&link, "mallory");
        let pump_task = tokio::spawn(pump(
            fabric,
            rd,
            srx,
            tx,
            WriterGuard(None),
            "mallory".into(),
            auth,
        ));
        let mut client = client;
        // violation 1 (sender burned seq 1), then a valid frame at seq 2
        let _ = stx.seal(b"burned").unwrap();
        write_discardable(&mut client, 4096).await;
        let hello = Envelope::new(Port::new("", "", ""), "__hello", b"mallory".to_vec());
        let sealed = stx.seal(&frame(&hello).unwrap()).unwrap();
        client
            .write_all(&(sealed.len() as u32).to_be_bytes())
            .await
            .unwrap();
        client.write_all(&sealed).await.unwrap();
        // violations 2 and 3: link must close (pump returns) while the
        // client socket is still open.
        write_discardable(&mut client, 4096).await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            !pump_task.is_finished(),
            "valid frame after a skipped one must open"
        );
        write_discardable(&mut client, 64 * 1024 * 1024 / 1024).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), pump_task)
            .await
            .expect("link not closed after repeated violations")
            .unwrap();
        drop(client);
    }

    /// Review N4: by default the FIRST oversized frame closes the link
    /// instead of being skipped while the link stays up (the peer's
    /// message used to vanish without notice).
    #[tokio::test]
    async fn default_closes_link_on_first_oversized_frame() {
        let (_stx, srx) = secure::test_pair();
        let fabric = Fabric::new("beta", Promises::new());
        let (client, server) = tokio::io::duplex(1 << 16);
        let (rd, _wr) = tokio::io::split(server);
        let (tx, _rx) = mpsc::channel::<Vec<u8>>(16);
        let link = LinkConfig::new(
            HostIdentity::generate("beta").unwrap(),
            Arc::new(
                KnownPeers::open(std::env::temp_dir().join(format!(
                    "spx-n4-{}-{}.json",
                    std::process::id(),
                    sieveplate_core::ids::next_id()
                )))
                .unwrap(),
            ),
        )
        .with_max_frame(1024);
        let auth = PeerAuth::new(&link, "mallory");
        let pump_task = tokio::spawn(pump(
            fabric,
            rd,
            srx,
            tx,
            WriterGuard(None),
            "mallory".into(),
            auth,
        ));
        let mut client = client;
        write_discardable(&mut client, 4096).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), pump_task)
            .await
            .expect("link stayed up after an oversized frame")
            .unwrap();
        drop(client);
    }

    fn xorshift(state: &mut u64) -> u64 {
        let mut x = *state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *state = x;
        x
    }

    /// Fuzz pass (deterministic, CI-sized): random and mutated plaintext
    /// frames, random sealed frames and random wire bytes through the
    /// frame reader never panic, and never allocate past the limit.
    #[tokio::test]
    async fn fuzz_frame_and_envelope_decoding() {
        let mut rng = 0x9E37_79B9_7F4A_7C15u64;
        let mut env = Envelope::new(Port::new("h", "v", "c"), "k", b"payload".to_vec());
        env.from = Some(Port::new("a", "b", "c"));
        env.reply_to = Some(7);
        let valid = frame(&env).unwrap();
        let (_stx, mut srx) = secure::test_pair();
        for i in 0..20_000u32 {
            let mut buf = valid.clone();
            let r = xorshift(&mut rng);
            match r % 4 {
                0 => {
                    for _ in 0..(1 + r % 8) {
                        let pos = (xorshift(&mut rng) as usize) % buf.len();
                        buf[pos] ^= xorshift(&mut rng) as u8;
                    }
                }
                1 => buf.truncate((r as usize) % buf.len()),
                2 => {
                    let n = (r % 256) as usize;
                    buf = (0..n).map(|_| xorshift(&mut rng) as u8).collect();
                }
                _ => {
                    let pos = 4 + (r as usize) % (buf.len() - 4);
                    buf[pos..pos + 1].copy_from_slice(&[0xff]);
                }
            }
            let _ = unframe(&buf);
            if i.is_multiple_of(4) {
                let _ = srx.open(&buf);
            }
        }
        // random wire bytes through the sealed-frame reader
        let limits = FrameLimits {
            max_frame: 256,
            max_violations: 3,
            budget: Arc::new(PeerBudget::new(1024)),
        };
        for _ in 0..2_000 {
            let n = (xorshift(&mut rng) % 600) as usize;
            let mut bytes: Vec<u8> = (0..n).map(|_| xorshift(&mut rng) as u8).collect();
            if n >= 4 && xorshift(&mut rng).is_multiple_of(2) {
                let len = (xorshift(&mut rng) % 400) as u32;
                bytes[..4].copy_from_slice(&len.to_be_bytes());
            }
            let mut rd: &[u8] = &bytes;
            while let Ok(r) = read_sealed(&mut rd, &limits, "fuzz").await {
                if let SealedRead::Frame(b, _res) = r {
                    assert!(b.len() <= 256);
                    assert!(limits.budget.in_flight("fuzz") <= 256);
                }
            }
            assert_eq!(limits.budget.in_flight("fuzz"), 0);
        }
    }
}
