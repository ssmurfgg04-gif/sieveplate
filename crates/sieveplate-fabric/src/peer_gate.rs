//! Per-peer admission for envelopes arriving over an authenticated link
//! (security audit SA-07 / SA-09 / SA-11, trust model in
//! `docs/security-audit-2026-12-15.md`).
//!
//! An authenticated peer is no longer fully trusted. Every inbound
//! envelope passes [`base_admit`] (fabric-level, always on) and then the
//! host's optional [`PeerGate`] (engine-level: which control kinds this
//! peer may use for which cells).
//!
//! Base rules:
//! 1. `from.host` must be the link's peer, or a host the mesh currently
//!    routes through that peer (legitimate forwarding). Nobody may claim
//!    to be us.
//! 2. Idempotency keys (`dedup`) are namespaced by origin host: the key
//!    must start with `"{from.host}/"`, so a peer can only pre-seed keys
//!    in its own namespace.
//! 3. `__reply` / `__fault` frames resolve promises. They are admitted only
//!    for a promise this fabric actually sent toward a peer and that is
//!    still in flight — unknown or already-resolved ids are rejected
//!    (exactly-once resolution per session).

use sieveplate_core::Envelope;

use crate::router::Fabric;

/// Engine-supplied admission policy for control kinds.
pub trait PeerGate: Send + Sync {
    /// `peer` is the authenticated fabric name of the link the envelope
    /// arrived on. `Err(reason)` drops the envelope (a call gets a fault).
    fn admit(&self, peer: &str, env: &Envelope) -> Result<(), String>;
}

/// The always-on fabric checks (see module docs).
pub fn base_admit(fabric: &Fabric, peer: &str, env: &Envelope) -> Result<(), String> {
    if let Some(from) = &env.from {
        if !from.host.is_empty() && from.host != peer {
            if from.host == fabric.host() {
                return Err(format!("peer '{peer}' spoofed our own host as sender"));
            }
            if fabric.mesh().next_hop(&from.host).as_deref() != Some(peer) {
                return Err(format!(
                    "peer '{peer}' claimed sender host '{}' it does not route",
                    from.host
                ));
            }
        }
    }
    if let Some(key) = &env.dedup {
        let origin = env.from.as_ref().map(|p| p.host.as_str()).unwrap_or("");
        if origin.is_empty() || !key.starts_with(&format!("{origin}/")) {
            return Err(format!(
                "dedup key outside sender namespace (peer '{peer}', origin '{origin}')"
            ));
        }
    }
    if (env.kind == Envelope::KIND_REPLY || env.kind == Envelope::KIND_FAULT)
        && !fabric.is_inflight_for(&env.to.host, env.id)
    {
        return Err(format!(
            "{} for unknown or already-resolved promise {} from peer '{peer}'",
            env.kind, env.id
        ));
    }
    Ok(())
}
