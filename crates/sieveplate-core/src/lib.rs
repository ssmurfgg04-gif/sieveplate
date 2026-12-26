//! **sieveplate-core** — Layer 5: the Actor Cell Substrate ("the Tissue").
//!
//! The fundamental unit of computation is the *cell*: a self-contained,
//! transactional, persistent actor. Cells live in *vats* (single-threaded
//! event loops with transactional turns), sleep when idle (zero CPU), and
//! hold *capability tables* (no ambient authority — L2 semantics in
//! userspace).
//!
//! Layout:
//! - [`cell::Cell`] / [`cell::TurnCtx`] — the actor trait and turn context
//! - [`vat`] — the transactional vat event loop + sleeping actors
//! - [`cap`] — capability tables (mint / attenuate / revoke)
//! - [`post`] — messages between cells that move from host to host
//! - [`promise`] — promise pipelining primitives (L6)
//! - [`route`] — the delivery abstraction implemented by the fabric
//! - [`metrics`] — counters + latency summaries (Phase 5 observability)

pub mod cap;
pub mod cell;
mod committer;
pub mod envelope;
pub mod error;
pub mod ids;
pub mod metrics;
pub mod mvcc;
pub mod port;
pub mod post;
pub mod promise;
pub mod relay;
pub mod route;
pub mod session;
pub mod timer;
pub mod transaction;
pub mod vat;

pub use cap::{Cap, CapTable, Rights};
pub use cell::{
    materialize_snapshot, restore_from_store, AuditLevel, BoxedCell, Cell, CellDelta, CellFactory,
    Durability, IdleHook, IdlePolicy, RestartPolicy, RestoredSnapshot, SleepPolicy,
    TemplateRegistry, TurnCtx, TurnRunner,
};
pub use envelope::{Envelope, PromiseId, MAX_HOPS};
pub use error::CellError;
pub use metrics::{Metrics, MetricsSnapshot, Summary};
pub use port::{parse_port, validate_name, Name, Port, MAX_NAME_LEN};
pub use post::{Post, PostItem, PostKey};
pub use promise::{Continuation, Promises};
pub use relay::{OutboxItem, OutboxRelay, SendOrigin, Unsettled};
pub use route::{Receipts, Route};
pub use session::{CapSession, SessionConfig, SessionError, DEFAULT_EXPORT_TTL};
pub use timer::{now_ms, DurableTimer, TimerQueue};
pub use transaction::{
    Transaction, TransactionCoordinator, TransactionParticipant, TransactionPhase, TxVerdict,
};
pub use vat::{
    spawn as spawn_vat, CellStub, InjectCell, RecoveredStub, VatCellExport, VatCtrl, VatDeps,
    VatHandle, VatInput, VatStatus,
};
