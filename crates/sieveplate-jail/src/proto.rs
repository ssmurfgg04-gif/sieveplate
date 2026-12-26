//! Worker-protocol wire types and framing.
//!
//! The parent and the jailed worker exchange bincode frames over the
//! worker's stdin/stdout: `u32 big-endian length | bincode message`. The
//! channel is *mediated*: every envelope a worker emits flows through the
//! parent, which re-checks capabilities before routing — the worker has no
//! sockets, no files, no fork; its only I/O capability is this pipe.

use serde::{Deserialize, Serialize};
use sieveplate_core::{Continuation, Envelope};

pub const MAX_FRAME: u32 = 32 * 1024 * 1024;

/// Set (to `1`) in the environment of a worker whose parent takes
/// [`WorkerToParent::Persist`] with only what changed, see [`pack_change`].
pub const CHANGES_ENV: &str = "SIEVE_WORKER_CHANGES";

/// A `Persist` that starts with this is packed: a `1` and a patch
/// ([`sieveplate_store::bytepatch`]) of the state last shipped, or a `0`
/// and a state as it is.
const PACKED: &[u8] = b"\0sieveplate-packed-state\0";

fn pack(tag: u8, body: &[u8]) -> Vec<u8> {
    [PACKED, &[tag], body].concat()
}

/// What to put in a `Persist` for the parent that has `old`, for `new`:
/// only what changed if that is much less.
pub fn pack_change(old: Option<&[u8]>, new: &[u8]) -> Vec<u8> {
    let patch = old
        .filter(|_| new.len() >= sieveplate_store::patchchain::PATCH_FROM)
        .and_then(|old| sieveplate_store::bytepatch::diff(old, new, new.len() / 2));
    match patch {
        Some(p) => pack(1, &p),
        None if new.starts_with(PACKED) => pack(0, new),
        None => new.to_vec(),
    }
}

/// What a worker shipped.
#[derive(Debug, PartialEq, Eq)]
pub enum Shipped {
    /// The whole state.
    State(Vec<u8>),
    /// A patch of the state it shipped (or was given) before.
    Change(Vec<u8>),
}

/// Undo [`pack_change`].
pub fn unpack(mut persisted: Vec<u8>) -> Shipped {
    match persisted.strip_prefix(PACKED).and_then(|r| r.first()) {
        Some(1) => Shipped::Change(persisted.split_off(PACKED.len() + 1)),
        Some(_) => Shipped::State(persisted.split_off(PACKED.len() + 1)),
        None => Shipped::State(persisted),
    }
}

/// Parent → Worker.
#[derive(Debug, Serialize, Deserialize)]
pub enum ParentToWorker {
    /// Instantiate the template (optionally restoring persisted state).
    Init {
        template: String,
        restore_state: Option<Vec<u8>>,
        caps: Vec<sieveplate_core::Cap>,
    },
    /// Deliver an envelope to the cell (or resolve a local promise when
    /// it is a `__reply`).
    Envelope(Envelope),
    /// Register a pipelined continuation (from `ctx.pipe`).
    Pipe { pid: u64, cont: Continuation },
    /// Ask the worker to serialize its state.
    SnapshotReq { req_id: u64 },
    /// Kernel-level wake probe (no handler invocation).
    Ping { pid: u64 },
    /// Flush and exit cleanly.
    Shutdown,
}

/// Worker → Parent.
#[derive(Debug, Serialize, Deserialize)]
pub enum WorkerToParent {
    /// Cell instantiated and ready to receive. `report` is the JSON
    /// serialization of the worker's `SandboxReport` (enforcement result).
    Ready { report: String },
    /// An envelope produced by the cell (sends, calls, replies).
    Envelope(Envelope),
    /// Register a pipelined continuation with the parent's fabric.
    Pipe { pid: u64, cont: Continuation },
    /// State serialized (response to SnapshotReq).
    Snapshot { req_id: u64, state: Vec<u8> },
    /// State persisted after a committed turn (persist_on_turn).
    Persist { state: Vec<u8> },
    /// The turn failed (error or panic); state was rolled back.
    Fault { reason: String },
    /// Response to Ping.
    Pong { pid: u64 },
}

/// Serialize + frame a message.
pub fn send_frame<W: std::io::Write + ?Sized, T: Serialize>(
    w: &mut W,
    msg: &T,
) -> std::io::Result<()> {
    let body = bincode::serialize(msg).map_err(std::io::Error::other)?;
    if body.len() > MAX_FRAME as usize {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    // In one piece, so that a pipe is not woken for the length alone.
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(&body);
    w.write_all(&frame)?;
    w.flush()
}

/// Read + deserialize one frame. `Ok(None)` = clean EOF.
pub fn recv_frame<R: std::io::Read + ?Sized, T: for<'de> Deserialize<'de>>(
    r: &mut R,
) -> std::io::Result<Option<T>> {
    let mut len_buf = [0u8; 4];
    let mut n = 0;
    while n < 4 {
        // (A read may bring only some of the four bytes: a worker's stdout
        // is flushed at every newline, and a length can hold that byte.)
        match r.read(&mut len_buf[n..]) {
            Ok(0) if n == 0 => return Ok(None), // EOF
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated length",
                ))
            }
            Ok(m) => n += m,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_FRAME as usize {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body)?;
    bincode::deserialize(&body)
        .map(Some)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sieveplate_core::Port;

    #[test]
    fn frames_roundtrip() {
        let env = Envelope::new(Port::new("h", "v", "c"), "add", vec![1, 2, 3]);
        let msg = ParentToWorker::Envelope(env);
        let mut buf = Vec::new();
        send_frame(&mut buf, &msg).unwrap();
        let back: ParentToWorker = recv_frame(&mut buf.as_slice()).unwrap().unwrap();
        match back {
            ParentToWorker::Envelope(e) => assert_eq!(e.kind, "add"),
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn states_come_through_whatever_they_look_like() {
        let old = vec![5u8; 10_000];
        let mut new = old.clone();
        new[3_000] = 6;
        let packed = pack_change(Some(&old), &new);
        assert!(packed.len() < 100);
        let Shipped::Change(p) = unpack(packed) else {
            panic!("a change");
        };
        assert_eq!(sieveplate_store::bytepatch::apply(&old, &p).unwrap(), new);
        for state in [&new[..], b"", b"small", PACKED, &pack(1, b"x")] {
            let sent = pack_change(None, state);
            assert_eq!(unpack(sent), Shipped::State(state.to_vec()));
        }
        // Another state altogether is shipped whole.
        let other: Vec<u8> = (0..9_000u32).map(|i| (i * i % 253) as u8).collect();
        assert_eq!(pack_change(Some(&old), &other), other);
    }

    #[test]
    fn a_frame_that_arrives_byte_by_byte_is_read() {
        struct Slow<'a>(&'a [u8]);
        impl std::io::Read for Slow<'_> {
            fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
                let n = b.len().min(1);
                std::io::Read::read(&mut self.0, &mut b[..n])
            }
        }
        let mut buf = Vec::new();
        for n in 0..3 {
            send_frame(&mut buf, &WorkerToParent::Pong { pid: n }).unwrap();
        }
        let mut r = Slow(&buf);
        for n in 0..3 {
            let got: Option<WorkerToParent> = recv_frame(&mut r).unwrap();
            assert!(matches!(got, Some(WorkerToParent::Pong { pid }) if pid == n));
        }
        assert!(recv_frame::<_, WorkerToParent>(&mut r).unwrap().is_none());
        let cut: std::io::Result<Option<WorkerToParent>> = recv_frame(&mut Slow(&buf[..2]));
        assert!(cut.is_err());
    }

    #[test]
    fn eof_is_none() {
        let empty: &[u8] = &[];
        let mut cur: &[u8] = empty;
        let r: Option<ParentToWorker> = recv_frame(&mut cur).unwrap();
        assert!(r.is_none());
    }
}
