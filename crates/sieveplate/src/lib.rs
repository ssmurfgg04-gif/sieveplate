//! Sieveplate: a durable cell runtime.
//!
//! One crate to depend on: it re-exports the pieces an application
//! needs. A cell is a transactional actor: [`Cell::handle`] runs each
//! message as a turn that rolls back on error, its state is snapshotted
//! for sleep, rollback and restart, and every send it makes is
//! capability-checked. Start with `docs/your-first-cell.md` and the
//! `first_cell` example in `sieveplate-engine`.
//!
//! ```no_run
//! use sieveplate::{Host, HostConfig};
//! let host = Host::start(
//!     HostConfig {
//!         host: "demo".into(),
//!         vats: vec!["core".into()],
//!         mailbox_capacity: 1024,
//!         worker_exe: None,
//!         drain_on_shutdown: true,
//!         max_blocked_senders_per_vat: sieveplate::engine::DEFAULT_MAX_BLOCKED_SENDERS,
//!     },
//!     "./data",
//! )
//! .unwrap();
//! # drop(host);
//! ```

pub use sieveplate_cells as cells;
pub use sieveplate_core as core;
pub use sieveplate_engine as engine;
pub use sieveplate_fabric as fabric;
pub use sieveplate_store as store;

pub use sieveplate_core::{BoxedCell, Cell, CellError, CellFactory, Envelope, Port, TurnCtx};
pub use sieveplate_engine::{CellSpec, ClusterNode, Host, HostConfig, Isolation};
