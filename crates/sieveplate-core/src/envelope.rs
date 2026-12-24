//! Envelopes — the wire format of the cell grid (L6 message passing).

use serde::{Deserialize, Serialize};

use crate::port::{Name, Port};

/// Reference to a pending reply. Promise ids are minted by the
/// [`crate::promise::Promises`] registry; carrying one in an envelope means
/// "send the reply to this promise, not back to me" — the essence of
/// promise pipelining: the caller does not block, the fabric completes the
/// chain on the caller's behalf.
pub type PromiseId = u64;

/// A message between cells. `kind` is a small string verb
/// (`add`, `get`, `greet`, ...); `payload` is opaque bytes (cells agree on
/// their own codec — the bundled cells use bincode).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Envelope {
    /// Unique id. For `__reply` envelopes this is the promise id being resolved.
    pub id: u64,
    pub from: Option<Port>,
    pub to: Port,
    /// Reply target when this message is part of a pipelined call.
    pub reply_to: Option<PromiseId>,
    /// Informational: promise this message logically depends on.
    pub depends_on: Option<PromiseId>,
    pub kind: Name,
    pub payload: Vec<u8>,
    /// Mesh forwarding budget (ADR-0006): decremented at every host that
    /// forwards this envelope toward its destination. Zero means the
    /// envelope was originated on THIS host and may be forwarded freely up
    /// to [`MAX_HOPS`] more times; a forwarded envelope that arrives with
    /// `ttl == 0` is dropped (loop kill). Bincode default keeps old
    /// serialized envelopes valid.
    #[serde(default)]
    pub ttl: u8,
    /// Idempotency key minted when a turn commits an outgoing send (before
    /// the outbox object is written, so every redelivery of the same item
    /// carries the same key). It names the send's place in the sender's
    /// outbox ([`crate::relay::SendOrigin`]), so the receiver can mark it
    /// delivered. Receivers drop a second delivery of a key they already
    /// applied. `None` for calls, replies and control kinds.
    /// Wire note: like `ttl`, a trailing field — mixed-version hosts must
    /// be upgraded together.
    #[serde(default)]
    pub dedup: Option<String>,
}

/// Maximum times a mesh may forward one envelope (ADR-0006).
pub const MAX_HOPS: u8 = 16;

impl Envelope {
    pub fn new(to: Port, kind: impl AsRef<str>, payload: Vec<u8>) -> Self {
        Envelope {
            id: crate::ids::next_id(),
            from: None,
            to,
            reply_to: None,
            depends_on: None,
            kind: Name::new(kind),
            payload,
            ttl: MAX_HOPS,
            dedup: None,
        }
    }

    pub fn with_from(mut self, from: Port) -> Self {
        self.from = Some(from);
        self
    }

    pub fn with_reply_to(mut self, pid: PromiseId) -> Self {
        self.reply_to = Some(pid);
        self
    }

    /// Reserved control kinds used by the runtime itself.
    pub const KIND_REPLY: &'static str = "__reply";
    pub const KIND_FAULT: &'static str = "__fault";
    /// Kernel-level wake probe: the vat wakes (restores) the target cell
    /// and replies without invoking the cell's handler.
    pub const KIND_PING: &'static str = "__ping";
    /// Two-phase-commit participant protocol (see [`crate::transaction`]):
    /// the coordinator asks the vat — not the cell — to hold a rollback
    /// point, apply the decision, or undo. Payload is `tx_id` + `\n` +
    /// `rollback_hash_hex` (prepare) or just `tx_id` (commit/abort).
    pub const KIND_TX_PREPARE: &'static str = "__tx_prepare";
    pub const KIND_TX_COMMIT: &'static str = "__tx_commit";
    pub const KIND_TX_ABORT: &'static str = "__tx_abort";
    /// A participant asks the coordinator's host how a transaction ended.
    /// Payload: `tx_id`. Reply: committed | aborted | pending | unknown.
    pub const KIND_TX_INQUIRE: &'static str = "__tx_inquire";
    pub const KIND_TX_PREFIX: &'static str = "__tx_";
    /// Cross-host replication shipping: the vat durably stores an opaque
    /// snapshot bundle and acks with the bundle's content hash. Payload is
    /// `leader\ncell\nsnapshot_hash\n` followed by the bundle bytes.
    pub const KIND_REPLICA_PUT: &'static str = "__replica_put";
    /// Receipts for committed sends, from the receiving host to the sending
    /// one: the receivers are done with the messages of these keys. Payload:
    /// bincode `Vec<String>`. Sent only to hosts whose keys name an outbox
    /// place ([`crate::relay::SendOrigin`]).
    pub const KIND_ACK: &'static str = "__ack";
    /// True for any runtime-reserved kind (`__` prefix). Cells (in-vat,
    /// wasm or jailed process) may never emit these: they drive kernel
    /// paths — promise resolution, 2PC rollback, replica storage — that
    /// bypass the target cell's handler (security audit 2026-12-15, SA-02).
    pub fn is_reserved_kind(kind: &str) -> bool {
        kind.starts_with("__")
    }

    pub fn is_control(&self) -> bool {
        self.kind == Self::KIND_REPLY
            || self.kind == Self::KIND_FAULT
            || self.kind == Self::KIND_PING
            || self.kind == Self::KIND_REPLICA_PUT
            || self.kind == Self::KIND_ACK
            || self.kind.starts_with(Self::KIND_TX_PREFIX)
    }
}
