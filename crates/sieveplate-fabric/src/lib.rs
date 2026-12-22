//! **sieveplate-fabric** — Layer 6: Asynchronous Dataflow Orchestration
//! ("the Nervous System").
//!
//! The fabric routes envelopes between cells with no central scheduler and
//! no polling:
//! - **local**: envelope → vat mailbox (mpsc)
//! - **remote**: envelope → length-prefixed bincode frame over TCP
//! - **promises**: replies resolve promises; piped continuations fire
//!   automatically, so a caller can compose multi-hop chains without ever
//!   blocking (the Pathways/Goblins pattern)

pub mod bus;
pub mod error;
#[doc(hidden)]
pub mod fuzz_hooks;
pub mod identity;
pub mod mesh;
pub mod net;
pub mod peer_gate;
mod read_mostly;
pub mod router;
pub mod secure;

pub use error::FabricError;
pub use identity::{
    fingerprint, HostIdentity, HostPublic, KnownPeers, PeerRecord, RotationCore, RotationStatement,
    IDENTITY_FORMAT, IDENTITY_VERSION,
};
pub use mesh::{RouteAnnounce, RouteTable, POISON};
pub use net::{
    connect_peer, frame, keep_linked, serve, unframe, FrameLimits, LinkConfig, Network, PeerBudget,
    CONNECT_TIMEOUT, DEFAULT_LINK_IDLE_TIMEOUT, DEFAULT_MAX_FRAME, DEFAULT_MAX_FRAME_VIOLATIONS,
    DEFAULT_PEER_INFLIGHT_BUDGET,
};
pub use peer_gate::PeerGate;
pub use router::{Fabric, DEFAULT_MAX_BLOCKED_SENDERS, KIND_ROUTES};
pub use secure::PROTOCOL;

use sieveplate_core::{CellError, Port, PromiseId, Promises};

/// Build the canonical id for a host alias + listener address.
pub fn peer_id(host: &str) -> String {
    host.to_string()
}

/// Convenience: a promise to await with timeout.
pub async fn promise_value(
    promises: &Promises,
    pid: PromiseId,
    timeout: std::time::Duration,
) -> Result<Vec<u8>, CellError> {
    let rx = promises.waiter(pid);
    match tokio::time::timeout(timeout, rx).await {
        Ok(Ok(Ok(v))) => Ok(v),
        Ok(Ok(Err(reason))) => Err(CellError::Other(reason)),
        Ok(Err(_)) => Err(CellError::Other("promise dropped".into())),
        Err(_) => Err(CellError::Timeout(timeout.as_millis() as u64)),
    }
}

/// Destination port + verb for a pipelined continuation.
pub fn continuation(
    to: Port,
    kind: impl Into<String>,
    next: Option<PromiseId>,
) -> sieveplate_core::Continuation {
    sieveplate_core::Continuation {
        to,
        kind: kind.into(),
        next,
    }
}
