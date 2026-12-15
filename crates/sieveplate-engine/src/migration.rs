//! Runtime-safe cell migrations.
//!
//! Two orthogonal things live here:
//! - [`MigrationRegistry`] upgrades cell STATE between template versions,
//!   composing registered single-hop functions into a chain (1→2→3 works
//!   without a direct 1→3 registration).
//! - [`relocate_cell`] moves a live cell between hosts: export (state +
//!   caps + policy, already fsynced) → transfer the bundle → import (hash
//!   verified by content addressing) → destroy on the source.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use crate::host::Host;
use sieveplate_core::CellError;

pub type StateMigration = Arc<dyn Fn(&[u8]) -> Result<Vec<u8>, CellError> + Send + Sync>;
type MigrationKey = (String, u32, u32);
type MigrationMap = HashMap<MigrationKey, StateMigration>;

#[derive(Default, Clone)]
pub struct MigrationRegistry {
    migrations: Arc<Mutex<MigrationMap>>,
}

impl MigrationRegistry {
    pub fn register(
        &self,
        template: impl Into<String>,
        from_version: u32,
        to_version: u32,
        migration: StateMigration,
    ) -> Result<(), CellError> {
        let key = (template.into(), from_version, to_version);
        let mut migrations = self
            .migrations
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if migrations.contains_key(&key) {
            return Err(CellError::Other(format!(
                "migration already registered for {key:?}"
            )));
        }
        migrations.insert(key, migration);
        Ok(())
    }

    /// Upgrade state from `from_version` to `to_version`. A direct
    /// registration is used when present; otherwise a chain of registered
    /// hops is composed (BFS over the edges), so 1→2 and 2→3 upgrade 1→3.
    pub fn migrate(
        &self,
        template: &str,
        from_version: u32,
        to_version: u32,
        state: &[u8],
    ) -> Result<Vec<u8>, CellError> {
        if from_version == to_version {
            return Ok(state.to_vec());
        }
        let migrations = self
            .migrations
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if let Some(direct) = migrations.get(&(template.to_string(), from_version, to_version)) {
            let f = Arc::clone(direct);
            drop(migrations);
            return f(state);
        }
        // BFS over registered edges for the shortest upgrade chain.
        let mut prev: HashMap<u32, u32> = HashMap::new();
        let mut queue = VecDeque::new();
        let mut seen: HashSet<u32> = HashSet::new();
        seen.insert(from_version);
        queue.push_back(from_version);
        while let Some(v) = queue.pop_front() {
            let mut found = None;
            for ((tpl, f, t), _) in migrations.iter() {
                if *tpl == template && *f == v && !seen.contains(t) {
                    prev.insert(*t, v);
                    if *t == to_version {
                        found = Some(*t);
                        break;
                    }
                    seen.insert(*t);
                    queue.push_back(*t);
                }
            }
            if found.is_some() {
                break;
            }
        }
        if !prev.contains_key(&to_version) {
            return Err(CellError::Other(format!(
                "no migration path for template {template} from version {from_version} to {to_version}"
            )));
        }
        // Walk the chain back to front, collect the hop functions, then
        // apply them forward after dropping the lock.
        let mut path = vec![to_version];
        let mut cur = to_version;
        while cur != from_version {
            cur = prev[&cur];
            path.push(cur);
        }
        path.reverse();
        let hops: Vec<StateMigration> = path
            .windows(2)
            .map(|w| {
                Arc::clone(
                    migrations
                        .get(&(template.to_string(), w[0], w[1]))
                        .expect("edge visited during BFS"),
                )
            })
            .collect();
        drop(migrations);
        let mut data = state.to_vec();
        for hop in hops {
            data = hop(&data)?;
        }
        Ok(data)
    }
}

/// Move a cell from one host to another: export (state + caps + policy,
/// fsynced on the source) → import on the target (hash verified by content
/// addressing) → destroy the source copy. The bundle is transferred
/// in-process here; cross-process callers use `export_cell` /
/// `import_cell` (a serializable [`crate::host::CellExport`]) with their
/// own transport.
///
/// Boundary: the relocation is not atomic. A crash after import but before
/// destroy leaves the cell live on both hosts — the source still owns
/// routing, so the target copy is inert until the source is destroyed
/// (retry the destroy); a crash before import leaves the cell untouched.
pub async fn relocate_cell(
    from: &Host,
    vat: &str,
    name: &str,
    to: &Host,
    to_vat: Option<String>,
) -> Result<sieveplate_store::Hash, CellError> {
    let mut export = from.export_cell(vat, name).await?;
    if let Some(v) = to_vat {
        export.vat = v;
    }
    let hash = to.import_cell(export).await?;
    from.destroy_cell(vat, name).await?;
    Ok(hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_registry_verifies_source_and_target() {
        let registry = MigrationRegistry::default();
        registry
            .register("counter", 1, 2, Arc::new(|bytes| Ok(bytes.to_vec())))
            .unwrap();
        assert_eq!(
            registry.migrate("counter", 1, 2, b"state").unwrap(),
            b"state"
        );
        assert!(registry.migrate("counter", 1, 3, b"state").is_err());
    }

    /// A chain of single-hop upgrades composes: 1→2→3 upgrades 1→3 without
    /// a direct 1→3 registration, applying each hop in order.
    #[test]
    fn chained_migrations_compose_a_path() {
        let registry = MigrationRegistry::default();
        // v1 state: u64 LE. v2: u64 LE + tag 0xFF. v3: u64 LE + tag + u64 LE copy.
        registry
            .register(
                "acct",
                1,
                2,
                Arc::new(|bytes| {
                    let mut out = bytes.to_vec();
                    out.push(0xFF);
                    Ok(out)
                }),
            )
            .unwrap();
        registry
            .register(
                "acct",
                2,
                3,
                Arc::new(|bytes| {
                    let mut out = bytes.to_vec();
                    out.extend_from_slice(&bytes[..8]);
                    Ok(out)
                }),
            )
            .unwrap();

        let mut state = 5u64.to_le_bytes().to_vec();
        let upgraded = registry.migrate("acct", 1, 3, &state).unwrap();
        assert_eq!(upgraded.len(), 8 + 1 + 8);
        assert_eq!(&upgraded[..8], &5u64.to_le_bytes());
        assert_eq!(upgraded[8], 0xFF);
        assert_eq!(&upgraded[9..], &5u64.to_le_bytes());

        // No path (1→4): explicit error, no silent passthrough.
        assert!(registry.migrate("acct", 1, 4, &state).is_err());
        state.clear();
    }
}
