//! The durable outbox contract (L5).
//!
//! Every committed turn's outgoing messages — the auto-reply and each
//! `TurnCtx::send` — are serialized into a CAS object written in the SAME
//! store flush as the cell snapshot, and referenced by the turn's `turn.ok`
//! audit record (`outbox`/`oseq`/`n` attrs). The commit point is the event
//! log flush: before it neither the turn nor its outbox exists; after it
//! both are durable.
//!
//! Delivery still happens in the vat right after the commit (fast path).
//! If the fabric rejects an envelope (dead peer, host down), the vat hands
//! it to an [`OutboxRelay`], which owns retries. On boot the relay
//! reconstructs the pending set from committed-but-unmarked outboxes, so a
//! crash between commit and delivery loses nothing.
//!
//! Guarantee: **at least once**. A delivery whose `outbox.del` mark is lost
//! to a crash is redelivered after restart, so consumers must tolerate
//! seeing the same envelope id twice (idempotent verbs, promise
//! resolution). Delivery is never duplicated within a process: the mark is
//! appended before the item leaves the pending set.

use crate::envelope::Envelope;

/// One undelivered, already-committed outgoing envelope.
#[derive(Debug, Clone)]
pub struct OutboxItem {
    /// Vat that committed the turn (the `vat` attr of `turn.ok`).
    pub vat: String,
    /// Durable per-vat batch sequence (the `oseq` attr of `turn.ok`).
    pub oseq: u64,
    /// Position inside the batch (0 = auto-reply when present, then sends).
    pub idx: u32,
    /// The committed envelope.
    pub envelope: Envelope,
}

/// Retry contract for committed-but-undelivered envelopes, implemented by
/// the engine's relay service. The turn is already committed — the relay
/// must keep trying until the fabric accepts the envelope, then durably
/// mark it delivered.
#[async_trait::async_trait]
pub trait OutboxRelay: Send + Sync {
    async fn submit(&self, item: OutboxItem);
}
