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
//! it to an [`OutboxRelay`], which owns retries.
//!
//! A send counts as delivered when its RECEIVER is done with it, not when a
//! mailbox or a socket has taken it: every committed send carries a key
//! that names its place in the sender's outbox ([`SendOrigin`]), and the
//! receiver writes the `outbox.del` mark once its own turn is committed (or
//! has refused the message). A receiver on another host answers with a
//! `__ack` instead and the sender's host writes the mark. On boot the relay
//! redelivers every committed send without a mark, so a crash on either
//! side loses nothing.
//!
//! Guarantee: a send that was redelivered although its receiver had already
//! committed it (the mark was lost in the crash) is recognised by its key,
//! which the receiver committed together with its state, and dropped. A
//! receiver whose turns are not durable (`persist_on_turn = false`) has
//! only its memory to recognise it by. A handler that fails refuses the
//! message: it is not retried.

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

/// Where a committed send came from, read back from its [`Envelope::dedup`]
/// key: the sender's host and vat, and the send's place in the outbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendOrigin<'a> {
    pub host: &'a str,
    pub vat: &'a str,
    pub oseq: u64,
    pub idx: u32,
}

impl<'a> SendOrigin<'a> {
    /// The key of a send. `boot` tells a host's outbox from the one it had
    /// before its data directory was wiped.
    pub fn key(host: &str, vat: &str, boot: u64, oseq: u64, idx: u32) -> String {
        format!("{host}/{vat}/{boot:x}/{oseq}/{idx}")
    }

    /// `None` for keys that name no outbox place (minted by 1.0 and older,
    /// or by something other than a vat). Names never contain a `/`.
    pub fn parse(key: &'a str) -> Option<Self> {
        let mut it = key.split('/');
        let (host, vat, _boot) = (it.next()?, it.next()?, it.next()?);
        let (oseq, idx) = (it.next()?.parse().ok()?, it.next()?.parse().ok()?);
        it.next().is_none().then_some(SendOrigin {
            host,
            vat,
            oseq,
            idx,
        })
    }
}

/// Why a receiver could neither apply nor refuse a keyed message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Unsettled {
    /// Its turn ran, but could not be made durable and was rolled back.
    NotSaved,
    /// There is no such cell here (it may not have been brought back yet).
    NoCell,
    /// The process running the cell ended in the middle of the turn.
    CellDied,
}

/// Retry contract for committed-but-undelivered envelopes, implemented by
/// the engine's relay service. The turn is already committed — the relay
/// must keep trying until the fabric accepts the envelope, then durably
/// mark it delivered.
#[async_trait::async_trait]
pub trait OutboxRelay: Send + Sync {
    async fn submit(&self, item: OutboxItem);

    /// `item` is about to go to another host: keep it, and send it again,
    /// until that host's receipt arrives (or [`Self::submit`] says that it
    /// did not even leave).
    fn await_receipt(&self, _item: OutboxItem) {}

    /// The receiver here is done with this keyed message: committed it,
    /// refused it, or found it was a repeat. The caller has written the
    /// delivery mark itself if the key names an outbox of this host; for
    /// any other sender this sees to it.
    fn settled(&self, _env: &Envelope) {}

    /// The receiver here could not settle this keyed message. `true`: it
    /// will be delivered again later. `false`: nobody will, so the caller
    /// must refuse it.
    fn try_again(&self, _env: &Envelope, _why: Unsettled) -> bool {
        false
    }

    /// A cell with a [`crate::post::Post`] has changed in a way that has to
    /// be saved: it has sent something, or applied a message of another cell
    /// here. `awaited`: whoever sent the message that made it do so waits
    /// for the turn, and probably saves the cell.
    fn posted(&self, _vat: &str, _cell: &str, _awaited: bool) {}

    /// The vat is through with a message from a [`crate::post::Post`]
    /// (`key` is its [`Envelope::dedup`]), whatever came of it: the
    /// receiver's own post tells that.
    fn post_read(&self, _vat: &str, _cell: &str, _key: &str) {}
}

#[cfg(test)]
mod tests {
    use super::SendOrigin;

    #[test]
    fn key_round_trips_and_older_keys_name_no_place() {
        let k = SendOrigin::key("h-1", "core", 0xabc, 42, 3);
        let o = SendOrigin::parse(&k).unwrap();
        assert_eq!((o.host, o.vat, o.oseq, o.idx), ("h-1", "core", 42, 3));
        for old in [
            "h-1/core/18a3f00d/12345",
            "k1",
            "",
            "a/b/c/d/e",
            "a/b/c/1/2/3",
        ] {
            assert!(SendOrigin::parse(old).is_none(), "{old}");
        }
    }
}
