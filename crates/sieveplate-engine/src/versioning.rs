//! Live version migration (borrowed from StateKeep).
//!
//! A template is deployed with a version number and a state migration
//! hook, `migrate(from_version, state) -> state`. Deploying a newer
//! version swaps the template's code in place:
//! - **sleeping cells** adopt it on their next wake: the vat rebuilds the
//!   cell from the registry (which now builds the new version) and
//!   restores the persisted state, which carries its version header and is
//!   migrated on the way in;
//! - **live cells** adopt it at their next turn boundary: before handling
//!   the next envelope the cell snapshots its old-version state, migrates
//!   it, rebuilds itself from the new version and restores — then handles
//!   the envelope with the new code.
//!
//! In-flight calls complete exactly once across the switch: the upgrade
//! happens inside the turn, before the handler, so every envelope is
//! handled once, by exactly one version, and its reply is produced by the
//! normal turn commit. If the migration fails, the cell stays on its old
//! version (logged) and keeps serving. If the turn rolls back, the vat
//! restores the pre-turn snapshot (old version header), which is migrated
//! again — the same, deterministic result.
//!
//! State format: `b"SPV1"` + version (u32 LE) + the template's own bytes.
//! State without the header (a cell created before the template became
//! versioned) is treated as version 1.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use sieveplate_core::{
    BoxedCell, Cell, CellError, CellFactory, Envelope, TemplateRegistry, TurnCtx,
};

const MAGIC: &[u8; 4] = b"SPV1";

/// A versioned template: code + version + state migration hook.
pub trait VersionedTemplate: Send + Sync {
    fn version(&self) -> u32;
    /// Build a fresh instance of THIS version.
    fn build(&self) -> Result<BoxedCell, CellError>;
    /// Convert state written by `from_version` (< this version) into this
    /// version's format.
    fn migrate(&self, from_version: u32, state: Vec<u8>) -> Result<Vec<u8>, CellError> {
        let _ = state;
        Err(CellError::Other(format!(
            "no migration from version {from_version} to {}",
            self.version()
        )))
    }
    fn descriptor(&self) -> String {
        format!("versioned@{}", self.version())
    }
}

type Slot = Arc<RwLock<Arc<dyn VersionedTemplate>>>;

/// Current version per template id.
#[derive(Default, Clone)]
pub struct LiveTemplates {
    slots: Arc<Mutex<HashMap<String, Slot>>>,
}

impl LiveTemplates {
    /// Deploy `tpl` as template `id`. Returns the previous version.
    pub fn deploy(
        &self,
        registry: &TemplateRegistry,
        id: &str,
        tpl: Arc<dyn VersionedTemplate>,
    ) -> Result<Option<u32>, CellError> {
        let mut slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(slot) = slots.get(id) {
            let mut cur = slot.write().unwrap_or_else(|p| p.into_inner());
            let prev = cur.version();
            if tpl.version() <= prev {
                return Err(CellError::Other(format!(
                    "template {id}: version {} is not newer than deployed {prev}",
                    tpl.version()
                )));
            }
            *cur = tpl;
            return Ok(Some(prev));
        }
        let slot: Slot = Arc::new(RwLock::new(tpl));
        slots.insert(id.to_string(), Arc::clone(&slot));
        registry.register(id, Arc::new(VersionedFactory { slot }));
        Ok(None)
    }

    /// Currently deployed version of `id`.
    pub fn current(&self, id: &str) -> Option<u32> {
        self.slots
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(id)
            .map(|s| s.read().unwrap_or_else(|p| p.into_inner()).version())
    }
}

struct VersionedFactory {
    slot: Slot,
}

impl CellFactory for VersionedFactory {
    fn build(&self) -> Result<BoxedCell, CellError> {
        let tpl = Arc::clone(&self.slot.read().unwrap_or_else(|p| p.into_inner()));
        Ok(Box::new(VersionedCell {
            slot: Arc::clone(&self.slot),
            version: tpl.version(),
            inner: tpl.build()?,
        }))
    }

    fn descriptor(&self) -> String {
        self.slot
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .descriptor()
    }
}

/// Split a versioned state blob into (version, inner bytes).
pub fn decode_state(data: &[u8]) -> (u32, &[u8]) {
    if data.len() >= 8 && &data[..4] == MAGIC {
        let v = u32::from_le_bytes(data[4..8].try_into().unwrap_or([1, 0, 0, 0]));
        (v, &data[8..])
    } else {
        (1, data)
    }
}

fn encode_state(version: u32, inner: Vec<u8>) -> Vec<u8> {
    let mut out = Vec::with_capacity(inner.len() + 8);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&version.to_le_bytes());
    out.extend_from_slice(&inner);
    out
}

/// Wrapper cell that tracks its version and upgrades in place.
struct VersionedCell {
    slot: Slot,
    version: u32,
    inner: BoxedCell,
}

impl VersionedCell {
    fn current(&self) -> Arc<dyn VersionedTemplate> {
        Arc::clone(&self.slot.read().unwrap_or_else(|p| p.into_inner()))
    }

    /// Bring `state` (written by `from`) to the current version and
    /// install it in a freshly built current-version instance.
    fn adopt(&mut self, from: u32, state: Vec<u8>) -> Result<(), CellError> {
        let tpl = self.current();
        let to = tpl.version();
        let state = if from < to {
            tpl.migrate(from, state)?
        } else {
            state
        };
        let mut fresh = tpl.build()?;
        fresh.restore(&state)?;
        self.inner = fresh;
        self.version = to;
        Ok(())
    }
}

#[async_trait::async_trait]
impl Cell for VersionedCell {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        // Turn boundary: adopt a newer deployed version before handling.
        let latest = self.current().version();
        if latest > self.version {
            let from = self.version;
            match self.inner.snapshot().and_then(|s| self.adopt(from, s)) {
                Ok(()) => tracing::info!(from, to = latest, "cell upgraded at turn boundary"),
                Err(e) => {
                    tracing::warn!(from, to = latest, error = %e, "live upgrade failed; staying on old version")
                }
            }
        }
        self.inner.handle(env, ctx).await
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(encode_state(self.version, self.inner.snapshot()?))
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        let (from, inner) = decode_state(data);
        if from == self.version {
            return self.inner.restore(inner);
        }
        // Wake (or rollback) with state from another version.
        self.adopt(from, inner.to_vec())
    }
}
