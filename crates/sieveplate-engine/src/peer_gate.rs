//! Host-side trust policy for authenticated peers (security audit SA-09,
//! SA-10). See the trust model in `docs/security-audit-2026-12-15.md`.
//!
//! [`HostPeerGate`] decides which runtime control kinds a peer may use,
//! and for which transactions/cells:
//! - `__tx_inquire` is answered only to hosts recorded as participants of
//!   that transaction in this host's coordinator ledger.
//! - `__tx_prepare` from a peer is recorded (durably) as "peer P
//!   coordinates tx T"; `__tx_commit` / `__tx_abort` for T are accepted only
//!   from that same peer.
//! - `__replica_put` is accepted only from configured replication sources,
//!   and only for bundles whose leader line names the sending peer.
//! - `__ack` (receipts for our own sends) and `__ping` are allowed; any
//!   other reserved kind from a peer is denied.
//!
//! [`CapImportPolicy`] re-validates capability tables that arrive with a
//! migrated or replicated cell against the importing host's policy.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};

use sieveplate_core::{CapTable, Envelope, Rights, TransactionCoordinator};

/// Host admission policy installed on the fabric at boot.
pub struct HostPeerGate {
    transactions: Arc<Mutex<TransactionCoordinator>>,
    replication_sources: RwLock<HashSet<String>>,
    /// tx id → peer that sent the prepare (durable: `peer_gate.json`).
    prepared_by: Mutex<HashMap<String, String>>,
    path: PathBuf,
}

fn first_line(payload: &[u8]) -> String {
    String::from_utf8_lossy(payload)
        .lines()
        .next()
        .unwrap_or("")
        .trim()
        .to_string()
}

impl HostPeerGate {
    pub fn open(transactions: Arc<Mutex<TransactionCoordinator>>, path: PathBuf) -> Self {
        let prepared_by = std::fs::read(&path)
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();
        HostPeerGate {
            transactions,
            replication_sources: RwLock::new(HashSet::new()),
            prepared_by: Mutex::new(prepared_by),
            path,
        }
    }

    /// Hosts allowed to ship `__replica_put` bundles to this host.
    pub fn set_replication_sources(&self, hosts: &[&str]) {
        *self
            .replication_sources
            .write()
            .unwrap_or_else(|p| p.into_inner()) = hosts.iter().map(|h| h.to_string()).collect();
    }

    fn record_prepare(&self, tx: &str, peer: &str) -> Result<(), String> {
        let mut m = self.prepared_by.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(prev) = m.get(tx) {
            if prev != peer {
                return Err(format!("tx {tx} is coordinated by '{prev}', not '{peer}'"));
            }
            return Ok(());
        }
        m.insert(tx.to_string(), peer.to_string());
        let bytes = serde_json::to_vec(&*m).map_err(|e| e.to_string())?;
        let tmp = self.path.with_extension("json.tmp");
        std::fs::write(&tmp, bytes)
            .and_then(|_| std::fs::rename(&tmp, &self.path))
            .map_err(|e| format!("peer gate persist failed: {e}"))
    }

    fn tx_participant_hosts(&self, tx: &str) -> Vec<String> {
        self.transactions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(tx)
            .map(|t| {
                t.participants
                    .iter()
                    .map(|p| p.port.split('/').next().unwrap_or("").to_string())
                    .collect()
            })
            .unwrap_or_default()
    }
}

impl sieveplate_fabric::PeerGate for HostPeerGate {
    fn admit(&self, peer: &str, env: &Envelope) -> Result<(), String> {
        if !Envelope::is_reserved_kind(&env.kind) {
            return Ok(());
        }
        match env.kind.as_str() {
            // A receipt settles only sends that went to the host it is from
            // (checked against the outbox by the relay).
            Envelope::KIND_REPLY
            | Envelope::KIND_FAULT
            | Envelope::KIND_PING
            | Envelope::KIND_ACK => Ok(()),
            Envelope::KIND_TX_INQUIRE => {
                let tx = first_line(&env.payload);
                if self.tx_participant_hosts(&tx).iter().any(|h| h == peer) {
                    Ok(())
                } else {
                    Err(format!("'{peer}' is not a participant of tx {tx}"))
                }
            }
            Envelope::KIND_TX_PREPARE => self.record_prepare(&first_line(&env.payload), peer),
            Envelope::KIND_TX_COMMIT | Envelope::KIND_TX_ABORT => {
                let tx = first_line(&env.payload);
                match self
                    .prepared_by
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get(&tx)
                {
                    Some(c) if c == peer => Ok(()),
                    Some(c) => Err(format!("tx {tx} is coordinated by '{c}', not '{peer}'")),
                    None => Err(format!("no prepare from '{peer}' recorded for tx {tx}")),
                }
            }
            Envelope::KIND_REPLICA_PUT => {
                let allowed = self
                    .replication_sources
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .contains(peer);
                if !allowed {
                    return Err(format!("'{peer}' is not a configured replication source"));
                }
                let leader = first_line(&env.payload);
                if leader != peer {
                    return Err(format!("replica bundle leader '{leader}' is not '{peer}'"));
                }
                Ok(())
            }
            other => Err(format!("reserved kind '{other}' not accepted from peers")),
        }
    }
}

/// SA-10: the importing host's policy for capability tables that arrive
/// with a migrated or replicated cell. Slot indices are preserved (a
/// denied cap leaves an empty slot), rights are intersected.
#[derive(Debug, Clone, Default)]
pub enum CapImportPolicy {
    /// Default: keep caps as exported, EXCEPT caps naming runtime-reserved
    /// endpoints (`__`-prefixed vat or cell) and caps to the importing
    /// host's own reserved vats — no cell may hold those.
    #[default]
    DenyReserved,
    /// Strict: a cap survives only if its target path (`host/vat/cell`)
    /// starts with one of the prefixes; its rights become the
    /// intersection with that entry's rights.
    AllowList(Vec<(String, Rights)>),
}

impl CapImportPolicy {
    /// Filter `caps` in place; returns the number of caps removed or
    /// attenuated.
    pub fn apply(&self, caps: &mut CapTable) -> usize {
        let mut changed = 0;
        for (idx, cap) in caps.list() {
            let reserved = Envelope::is_reserved_kind(&cap.target.vat)
                || Envelope::is_reserved_kind(&cap.target.cell);
            let decision: Option<Rights> = if reserved {
                None
            } else {
                match self {
                    CapImportPolicy::DenyReserved => Some(cap.rights),
                    CapImportPolicy::AllowList(rules) => {
                        let path = cap.target.to_path();
                        rules
                            .iter()
                            .find(|(prefix, _)| path.starts_with(prefix.as_str()))
                            .map(|(_, r)| Rights(r.0 & cap.rights.0))
                    }
                }
            };
            match decision {
                None => {
                    caps.revoke(idx);
                    changed += 1;
                }
                Some(r) if r != cap.rights => {
                    caps.restrict(idx, r);
                    changed += 1;
                }
                Some(_) => {}
            }
        }
        changed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sieveplate_core::{Cap, Port};

    #[test]
    fn sa10_import_policy_preserves_slots_and_intersects() {
        let mut t = CapTable::from_caps(vec![
            Cap {
                target: Port::new("h", "core", "a"),
                rights: Rights::all(),
            },
            Cap {
                target: Port::new("h", "core", "__coord"),
                rights: Rights::all(),
            },
            Cap {
                target: Port::new("evil", "core", "x"),
                rights: Rights::all(),
            },
        ]);
        let mut d = t.clone();
        assert_eq!(CapImportPolicy::DenyReserved.apply(&mut d), 1);
        assert!(d.get(1).is_none());
        assert!(d.get(2).is_some());
        let strict = CapImportPolicy::AllowList(vec![("h/core/".into(), Rights(Rights::SEND))]);
        assert_eq!(strict.apply(&mut t), 3);
        assert_eq!(t.get(0).unwrap().rights, Rights(Rights::SEND));
        assert!(t.get(1).is_none());
        assert!(t.get(2).is_none());
    }
}
