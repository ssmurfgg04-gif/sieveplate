//! Route trait — how envelopes leave a vat and cross the grid (L6).
//!
//! Implemented by `sieveplate-fabric::Fabric`, which routes locally to vat
//! mailboxes and remotely over framed TCP. The vat only sees this trait, so
//! the whole stack is transport-agnostic (in-proc, TCP, or — on the seL4
//! port — kernel IPC).

use crate::envelope::{Envelope, PromiseId};
use crate::error::CellError;
use crate::promise::Continuation;

/// Whether another host answers committed sends with a receipt (`__ack`)
/// once their receiver is done with them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Receipts {
    /// It does.
    Sent,
    /// It does not (it runs 1.0 or older): a send counts as delivered when
    /// the link has taken it.
    Never,
    /// Not known yet: it has not been heard from.
    Unknown,
}

/// Something that can deliver an envelope to its destination vat/host.
#[async_trait::async_trait]
pub trait Route: Send + Sync {
    /// Deliver an envelope. Must not block on the receiver's processing —
    /// enqueue and return (zero-poll, no synchronous round trips).
    async fn deliver(&self, env: Envelope) -> Result<(), CellError>;

    /// Synchronous fast path for [`Self::deliver`]: accept the envelope at
    /// once when that needs no waiting and no special routing (for the
    /// fabric: a plain message to a local vat whose mailbox has room).
    /// `None` means it was accepted, exactly as `deliver` returning `Ok`
    /// would; `Some(env)` hands it back untouched and the caller must use
    /// `deliver`, which also reports any error. Saves the boxed future of
    /// the async call on the vat's hot path. Default: always hand back.
    fn deliver_now(&self, env: Envelope) -> Option<Envelope> {
        Some(env)
    }

    /// Does `host` answer committed sends with receipts?
    fn receipts(&self, _host: &str) -> Receipts {
        Receipts::Never
    }

    /// Queue a pipelined continuation on a promise. When the promise
    /// resolves, the router delivers the continuation with the resolved
    /// payload (and resolves `cont.next` with the continuation's own reply,
    /// if any). If the promise is already resolved, implementations must
    /// deliver immediately (spawn — this is sync).
    fn pipe_continuation(&self, pid: PromiseId, cont: Continuation) -> Result<(), CellError>;
}

/// Envelope id helper: a stable way to reference an envelope's id in logs.
pub fn env_id(env: &Envelope) -> u64 {
    env.id
}
