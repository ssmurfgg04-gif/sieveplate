//! Runtime-safe cell state migrations.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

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
        let direct = migrations
            .get(&(template.to_string(), from_version, to_version))
            .cloned();
        drop(migrations);
        if let Some(migration) = direct {
            return migration(state);
        }
        Err(CellError::Other(format!(
            "no migration for template {template} from version {from_version} to {to_version}"
        )))
    }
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
}
