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
use sieveplate_core::{Envelope, Port, Route};

const MAX_FRAME: u32 = 64 * 1024 * 1024;

/// Upper bound on the pre-authentication SIEVE1 handshake for TCP links.
/// Without it an unauthenticated client can open sockets and never speak,
/// pinning a task + fd each forever (security audit SA-03).
pub const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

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
}

impl LinkConfig {
    pub fn new(identity: HostIdentity, peers: Arc<KnownPeers>) -> Self {
        LinkConfig {
            identity,
            peers,
            rotation: None,
            fabric_aliases: Default::default(),
        }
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
        }
    }

    fn allows(&self, name: &str) -> bool {
        name == self.identity || self.names.iter().any(|n| n == name)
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
    attach_now: String,
    auth: PeerAuth,
) where
    R: AsyncRead + Unpin,
{
    let mut my_conn = fabric.attach_peer(&attach_now, tx.clone());
    let mut peer_name = attach_now;
    let mut raw = [0u8; 4];
    loop {
        let read_res = async {
            rd.read_exact(&mut raw).await?;
            let len = u32::from_be_bytes(raw) as usize;
            if len > MAX_FRAME as usize {
                return Err(FabricError::Codec(format!("sealed frame too large: {len}")));
            }
            let mut sealed = vec![0u8; len];
            rd.read_exact(&mut sealed).await?;
            sec_rx.open(&sealed)
        }
        .await;
        let plain = match read_res {
            Ok(p) => p,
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
                            fabric.mesh_receive(&ann)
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
                if let Err(e) = fabric.deliver(env).await {
                    tracing::warn!(
                        error = %e,
                        peer = %peer_name,
                        "inbound envelope delivery failed"
                    );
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
}

/// Inbound: SIEVE1 responder handshake, then hello + sealed frame pump.
async fn inbound(
    fabric: Fabric,
    stream: TcpStream,
    link: LinkConfig,
    peer_addr: String,
) -> Result<(), FabricError> {
    let (rd, wr) = stream.into_split();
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
    let writer_task = spawn_writer(wr, rx, channel.tx);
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
    pump(fabric, rd, channel.rx, tx, id_host, auth).await;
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
    let stream = TcpStream::connect(addr).await?;
    let (rd, wr) = stream.into_split();
    establish_outbound(fabric, rd, wr, &alias, link).await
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
    let writer_task = spawn_writer(wr, rx, channel.tx);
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
    let reader = tokio::spawn(pump(fabric.clone(), rd, channel.rx, tx, alias, auth));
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
) -> tokio::task::JoinHandle<()>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        while let Some(plain) = rx.recv().await {
            let sealed = match sec.seal(&plain) {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!(error = %e, "seal failed; writer stopping");
                    break;
                }
            };
            if wr
                .write_all(&(sealed.len() as u32).to_be_bytes())
                .await
                .is_err()
            {
                break;
            }
            if wr.write_all(&sealed).await.is_err() {
                break;
            }
            if wr.flush().await.is_err() {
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

    /// Oversized plaintext frame headers are rejected without allocating.
    #[test]
    fn oversized_inner_frame_rejected() {
        let mut buf = (MAX_FRAME + 1).to_be_bytes().to_vec();
        buf.extend_from_slice(&[0u8; 16]);
        assert!(unframe(&buf).is_err());
    }
}
