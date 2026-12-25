//! Messages between cells that move from host to host (cluster mode).
//!
//! The outbox of [`crate::relay`] is on the disk of the host a cell runs
//! on, so it is lost with that host. A cell that has a [`Post`] keeps what
//! it sends, and which messages it has applied, beside its state instead:
//! whoever saves the cell saves both together ([`crate::VatHandle::export_posts`])
//! and whoever takes it over gets both ([`crate::VatHandle::set_post`]).
//!
//! The vat only does the bookkeeping. A turn's sends go into
//! [`Post::out`] and stay there; the keeper of the cells delivers them once
//! they are saved, and says when a receiver has saved them in turn
//! ([`crate::VatHandle::settle_post`]).
//!
//! Every message has a number that grows per sending cell, and names the
//! message before it to the same receiver. A receiver applies a message
//! only if it has applied that one, and none after: so it needs to remember
//! one number per sender, and order holds.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::envelope::Envelope;
use crate::port::Port;

/// A turn fails instead of leaving its cell with more undelivered messages
/// than this: they are part of every save of the cell.
pub const MAX_UNSETTLED: usize = 10_000;

/// Receivers forget a sender once they know more than this many...
const KEEP_SENDERS: usize = 1000;
/// ...and it has been silent for this long.
const FORGET_AFTER_MS: u64 = 7 * 24 * 3600 * 1000;

/// A cell's mail: what it has sent and is not known to have arrived, and
/// how far it has read each of its senders.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Post {
    /// Grows each time a cell of this name is made anew, so that its
    /// messages are not taken for those of its predecessor.
    pub birth: u64,
    /// The number of the last message sent.
    pub sent: u64,
    /// Unsettled messages by receiver (`host/vat/cell`, as the cell wrote
    /// it, but with no host if that was the one the cell was on), oldest
    /// first.
    pub out: BTreeMap<String, VecDeque<PostItem>>,
    /// By stream ([`stream`]): what has been applied.
    pub seen: BTreeMap<String, Seen>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PostItem {
    pub seq: u64,
    pub env: Arc<Envelope>,
}

impl PartialEq for PostItem {
    fn eq(&self, o: &Self) -> bool {
        self.seq == o.seq
    }
}
impl Eq for PostItem {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Seen {
    pub birth: u64,
    pub last: u64,
    /// Wall clock, when `last` was applied.
    pub at_ms: u64,
}

/// What a receiver keeps one number for: a sending cell (`vat/cell`) and
/// the host part of its key in [`Post::out`].
pub fn stream(from_vat: &str, from_cell: &str, to_host: &str) -> String {
    format!("{from_vat}/{from_cell}>{to_host}")
}

/// Key ([`Envelope::dedup`]) of a message from a [`Post`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PostKey<'a> {
    pub birth: u64,
    pub seq: u64,
    /// The message before it in its stream; 0 if every one before it is
    /// settled.
    pub prev: u64,
    pub stream: &'a str,
}

impl<'a> PostKey<'a> {
    pub fn encode(&self) -> String {
        format!(
            "post:{}:{}:{}:{}",
            self.birth, self.seq, self.prev, self.stream
        )
    }

    pub fn parse(key: &'a str) -> Option<Self> {
        let mut it = key.strip_prefix("post:")?.splitn(4, ':');
        Some(PostKey {
            birth: it.next()?.parse().ok()?,
            seq: it.next()?.parse().ok()?,
            prev: it.next()?.parse().ok()?,
            stream: it.next()?,
        })
    }
}

/// What a receiver does with a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    Apply,
    /// Applied before.
    Repeat,
    /// One before it is missing: it will come again, after that one.
    Early,
}

impl Post {
    pub fn new(birth: u64) -> Self {
        Post {
            birth,
            ..Default::default()
        }
    }

    /// Nothing sent and nothing received yet.
    pub fn is_unused(&self) -> bool {
        self.sent == 0 && self.seen.is_empty()
    }

    pub fn unsettled(&self) -> usize {
        self.out.values().map(VecDeque::len).sum()
    }

    /// `host`: where the cell is. That changes, and must not make another
    /// receiver of the same cell.
    pub(crate) fn push(&mut self, env: Envelope, host: &str) {
        self.sent += 1;
        let to = if env.to.host == host {
            format!("/{}/{}", env.to.vat, env.to.cell)
        } else {
            env.to.to_path()
        };
        self.out.entry(to).or_default().push_back(PostItem {
            seq: self.sent,
            env: Arc::new(env),
        });
    }

    /// The receiver `to` is done with everything up to `through`.
    pub(crate) fn settle(&mut self, to: &str, through: u64) {
        if let Some(q) = self.out.get_mut(to) {
            while q.front().is_some_and(|i| i.seq <= through) {
                q.pop_front();
            }
            if q.is_empty() {
                self.out.remove(to);
            }
        }
    }

    pub(crate) fn judge(&self, k: &PostKey<'_>) -> Verdict {
        let last = match self.seen.get(k.stream) {
            Some(s) if s.birth > k.birth => return Verdict::Repeat,
            Some(s) if s.birth == k.birth => s.last,
            _ => 0,
        };
        if k.seq <= last {
            Verdict::Repeat
        } else if k.prev > last {
            Verdict::Early
        } else {
            Verdict::Apply
        }
    }

    /// Remember a message as applied; returns what stood there before, to
    /// be put back ([`Self::unsee`]) if its turn fails to commit.
    pub(crate) fn see(&mut self, k: &PostKey<'_>, now_ms: u64) -> Option<Seen> {
        if self.seen.len() > KEEP_SENDERS && !self.seen.contains_key(k.stream) {
            self.seen.retain(|_, s| s.at_ms + FORGET_AFTER_MS > now_ms);
        }
        self.seen.insert(
            k.stream.to_string(),
            Seen {
                birth: k.birth,
                last: k.seq,
                at_ms: now_ms,
            },
        )
    }

    pub(crate) fn unsee(&mut self, stream: &str, before: Option<Seen>) {
        match before {
            Some(s) => self.seen.insert(stream.to_string(), s),
            None => self.seen.remove(stream),
        };
    }

    /// Does this message of a turn go into the post? (Calls do not: whoever
    /// waits for the answer is gone with its host.)
    pub(crate) fn takes(env: &Envelope) -> bool {
        env.reply_to.is_none() && env.dedup.is_none() && !env.is_control()
    }

    /// `env` as the receiver on `host` gets it: cells of the cluster are
    /// addressed as cells of the host one is on, wherever they are.
    pub fn localized(env: &Envelope, host: &str, key: String) -> Envelope {
        let mut e = env.clone();
        e.to = Port::new(host, e.to.vat.as_str(), e.to.cell.as_str());
        if let Some(f) = &e.from {
            e.from = Some(Port::new(host, f.vat.as_str(), f.cell.as_str()));
        }
        e.dedup = Some(key);
        e
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(birth: u64, seq: u64, prev: u64) -> PostKey<'static> {
        PostKey {
            birth,
            seq,
            prev,
            stream: "core/a>n1",
        }
    }

    #[test]
    fn keys_round_trip_and_name_no_outbox_place() {
        let k = PostKey {
            birth: 7,
            seq: 12,
            prev: 9,
            stream: "v/odd:name>1",
        };
        let s = k.encode();
        assert_eq!(PostKey::parse(&s), Some(k));
        for s in [s, key(1, 2, 3).encode()] {
            assert!(crate::relay::SendOrigin::parse(&s).is_none());
        }
        assert!(PostKey::parse("h/core/1/2/3").is_none());
    }

    #[test]
    fn applied_once_and_in_order() {
        let mut p = Post::new(1);
        assert_eq!(p.judge(&key(4, 3, 0)), Verdict::Apply);
        let before = p.see(&key(4, 3, 0), 1);
        assert_eq!(p.judge(&key(4, 3, 0)), Verdict::Repeat);
        assert_eq!(p.judge(&key(4, 8, 5)), Verdict::Early);
        assert_eq!(p.judge(&key(4, 5, 3)), Verdict::Apply);
        // A new cell of the sender's name starts over; the old one is done.
        assert_eq!(p.judge(&key(6, 1, 0)), Verdict::Apply);
        assert_eq!(p.judge(&key(3, 99, 0)), Verdict::Repeat);
        p.unsee("core/a>n1", before);
        assert_eq!(p.judge(&key(4, 3, 0)), Verdict::Apply);
    }

    #[test]
    fn settled_messages_leave() {
        let mut p = Post::new(1);
        for to in ["a", "b", "a"] {
            p.push(Envelope::new(Port::new("h", "v", to), "k", vec![]), "h");
        }
        assert_eq!((p.sent, p.unsettled()), (3, 3));
        p.settle("/v/a", 1);
        assert_eq!(p.out["/v/a"][0].seq, 3);
        p.settle("/v/a", 3);
        p.settle("/v/b", 1);
        assert_eq!(p.unsettled(), 1);
    }

    #[test]
    fn silent_senders_are_forgotten_only_when_there_are_many() {
        let mut p = Post::new(1);
        let names: Vec<String> = (0..KEEP_SENDERS + 2).map(|i| format!("s{i}")).collect();
        let k = |s| PostKey {
            birth: 1,
            seq: 1,
            prev: 0,
            stream: s,
        };
        for n in &names[..KEEP_SENDERS + 1] {
            p.see(&k(n), 5);
        }
        assert_eq!(p.seen.len(), KEEP_SENDERS + 1);
        p.see(&k(&names[KEEP_SENDERS + 1]), 5 + FORGET_AFTER_MS);
        assert_eq!(p.seen.len(), 1);
    }
}
