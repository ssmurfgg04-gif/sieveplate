//! Facets: atomic subtree clone and restore.
//!
//! A *subtree* is a root cell plus every cell of the same vat reachable
//! from it through capability targets (the cells it owns/created and was
//! granted authority over). [`Host::clone_subtree`] snapshots the whole set
//! in ONE vat step (`VatCtrl::ExportSubtree` — no turn of any member runs
//! between member snapshots, so the set is a consistent cut) and commits it
//! with a SINGLE event-log record (`facet.clone`), fsynced. Before that
//! record is durable the clone does not exist; after it, it is complete:
//! all-or-nothing. Member snapshots written before a failure are
//! unreferenced CAS objects (reclaimed by GC), never a partial clone.
//!
//! [`Host::restore_subtree`] validates every member (snapshot present,
//! template known) BEFORE touching live cells, takes a safety clone of the
//! current set, then replaces each member. If any replacement fails, the
//! safety clone is restored, so the set never ends up half old / half new.
//!
//! Scope: thread (in-vat) cells of one vat. Cross-vat or cross-host
//! members are not part of a facet (their capability edges are kept, the
//! targets are not cloned).

use serde::{Deserialize, Serialize};
use sieveplate_core::{CellError, VatCellExport, VatCtrl};
use tokio::sync::oneshot;

use crate::host::{CellExport, Host};

/// Event-log record kind committing a facet clone.
pub const FACET_CLONE: &str = "facet.clone";

/// One committed subtree clone.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FacetClone {
    pub id: String,
    pub vat: String,
    pub root: String,
    pub members: Vec<FacetMember>,
}

/// One member of a clone set.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FacetMember {
    pub name: String,
    pub template: String,
    pub persist_on_turn: bool,
    /// bincode CapTable, as exported.
    pub caps: Vec<u8>,
    pub snapshot_hash: String,
}

impl From<VatCellExport> for FacetMember {
    fn from(e: VatCellExport) -> Self {
        FacetMember {
            name: e.name,
            template: e.template,
            persist_on_turn: e.persist_on_turn,
            caps: e.caps,
            snapshot_hash: e.snapshot_hash,
        }
    }
}

/// Test hook: inject a failure at a point inside clone/restore.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FacetFault {
    #[default]
    None,
    /// Member snapshots are durable, the commit record is not written.
    CloneBeforeCommit,
    /// Restore fails after replacing this many members.
    RestoreAfter(usize),
}

impl Host {
    /// Atomically clone `root` and its subtree. Returns the committed set.
    pub async fn clone_subtree(&self, vat: &str, root: &str) -> Result<FacetClone, CellError> {
        self.clone_subtree_with(vat, root, FacetFault::None).await
    }

    #[doc(hidden)]
    pub async fn clone_subtree_with(
        &self,
        vat: &str,
        root: &str,
        fault: FacetFault,
    ) -> Result<FacetClone, CellError> {
        let (tx, rx) = oneshot::channel();
        self.vat_handle(vat)?
            .ctrl(VatCtrl::ExportSubtree {
                root: root.to_string(),
                reply: tx,
            })
            .await?;
        let exports = rx
            .await
            .map_err(|_| CellError::VatClosed(vat.to_string()))??;
        let clone = FacetClone {
            id: format!(
                "facet-{}-{:x}",
                sieveplate_core::now_ms(),
                sieveplate_core::ids::next_id()
            ),
            vat: vat.to_string(),
            root: root.to_string(),
            members: exports.into_iter().map(FacetMember::from).collect(),
        };
        if fault == FacetFault::CloneBeforeCommit {
            return Err(CellError::Other(
                "injected fault before facet commit".into(),
            ));
        }
        // Commit point: one record carrying the whole set, then fsync.
        let set = serde_json::to_string(&clone).map_err(|e| CellError::Store(e.to_string()))?;
        self.log.append(
            FACET_CLONE,
            vec![
                ("id".into(), clone.id.clone()),
                ("vat".into(), vat.to_string()),
                ("root".into(), root.to_string()),
                ("n".into(), clone.members.len().to_string()),
                ("set".into(), set),
            ],
        )?;
        self.log.flush()?;
        Ok(clone)
    }

    /// All committed clones, oldest first.
    pub fn facet_clones(&self) -> Result<Vec<FacetClone>, CellError> {
        Ok(self
            .log
            .records()?
            .into_iter()
            .filter(|r| r.kind == FACET_CLONE)
            .filter_map(|r| {
                r.attrs
                    .iter()
                    .find(|(k, _)| k == "set")
                    .and_then(|(_, v)| serde_json::from_str(v).ok())
            })
            .collect())
    }

    /// Restore a committed clone set (all members, consistently).
    pub async fn restore_subtree(&self, clone_id: &str) -> Result<(), CellError> {
        self.restore_subtree_with(clone_id, FacetFault::None).await
    }

    #[doc(hidden)]
    pub async fn restore_subtree_with(
        &self,
        clone_id: &str,
        fault: FacetFault,
    ) -> Result<(), CellError> {
        let clone = self
            .facet_clones()?
            .into_iter()
            .find(|c| c.id == clone_id)
            .ok_or_else(|| CellError::NotFound(format!("facet clone {clone_id}")))?;
        // 1. Validate everything before touching live cells.
        let mut bundles = Vec::with_capacity(clone.members.len());
        for m in &clone.members {
            if self.registry.descriptor(&m.template).is_none() {
                return Err(CellError::UnknownTemplate(m.template.clone()));
            }
            let bytes = sieveplate_core::materialize_snapshot(
                &self.registry,
                &m.template,
                &self.store,
                &m.snapshot_hash,
            )?
            .ok_or_else(|| CellError::Store(format!("snapshot {} missing", m.snapshot_hash)))?;
            bundles.push(CellExport {
                vat: clone.vat.clone(),
                cell: VatCellExport {
                    name: m.name.clone(),
                    template: m.template.clone(),
                    persist_on_turn: m.persist_on_turn,
                    audit: Default::default(),
                    caps: m.caps.clone(),
                    // Full-snapshot hash of the materialized bytes (equals
                    // m.snapshot_hash unless that named a delta chain).
                    snapshot_hash: sieveplate_store::put_snapshot(&self.store, &bytes)?,
                },
                bytes,
            });
        }
        // 2. Safety copy of the members that exist now.
        let mut safety = Vec::new();
        for m in &clone.members {
            if let Ok(e) = self.export_cell(&clone.vat, &m.name).await {
                safety.push(e);
            }
        }
        // 3. Replace members; on any failure roll back to the safety copy.
        let mut replaced = 0usize;
        let mut failure = None;
        for b in &bundles {
            if fault == FacetFault::RestoreAfter(replaced) {
                failure = Some(CellError::Other(
                    "injected fault during facet restore".into(),
                ));
                break;
            }
            // (On disk with the import, which waits.)
            let _ = self.destroy_cell_deferred(&clone.vat, &b.cell.name).await;
            if let Err(e) = self.import_cell(b.clone()).await {
                failure = Some(e);
                break;
            }
            replaced += 1;
        }
        if let Some(e) = failure {
            for s in &safety {
                let _ = self.destroy_cell_deferred(&s.vat, &s.cell.name).await;
                let _ = self.import_cell(s.clone()).await;
            }
            return Err(e);
        }
        let _ = self.log.append(
            "facet.restore",
            vec![
                ("id".into(), clone.id.clone()),
                ("n".into(), replaced.to_string()),
            ],
        );
        self.log.flush()?;
        Ok(())
    }
}
