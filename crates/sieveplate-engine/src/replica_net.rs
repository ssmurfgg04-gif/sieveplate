//! The wire between a node and its replica: saves go one way, "on my disk"
//! comes back.
//!
//! Both ends prove they can read the cluster's bucket: the replica publishes
//! a random key in its session record, and every frame after the greeting is
//! encrypted (ChaCha20-Poly1305) under a key derived from it and from both
//! sides' nonces. A stranger on the network can neither read saves, nor
//! inject them, nor pretend to have stored them. Whoever can read the bucket
//! or its traffic can: reach it over `https://`.
//!
//! Frame: `u32 length | payload` (greeting), then `u32 length | sealed
//! payload | 16-byte tag`, the length being that of what follows it.

use std::sync::Arc;
use std::time::Duration;

use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use serde::{Deserialize, Serialize};
use sieveplate_store::objstore::hmac_sha256;
use sieveplate_store::replica_journal::{JournalError, ReplicaJournal};
use sieveplate_store::savelog::{decode_saves, encode_saves, Save};
use sieveplate_store::session::{ReplicaListener, ReplicaPeer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const MAX_FRAME: u32 = 1 << 30;
const MAX_GREETING: u32 = 4096;
const GREETING_TIMEOUT: Duration = Duration::from_secs(2);

const BEGIN: u8 = 1;
const SAVES: u8 = 2;
const OK: u8 = 0;
const SEALED: u8 = 1;
const FAILED: u8 = 2;

fn bad(m: impl Into<String>) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, m.into())
}

/// Why a save did not make it to the replica.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ReplicaError {
    #[error("replica connection: {0}")]
    Io(#[from] std::io::Error),
    #[error("replica gave no answer in time")]
    Timeout,
    /// The session is being taken over.
    #[error("replica refuses: this session is over")]
    Sealed,
    #[error("replica could not store it: {0}")]
    Failed(String),
}

#[derive(Serialize, Deserialize)]
struct Hello {
    v: u32,
    node: String,
    sid: String,
    nonce: String,
}

#[derive(Serialize, Deserialize)]
struct HelloBack {
    journal: String,
    nonce: String,
}

fn nonce() -> String {
    // Random per call; the store's journal ids use the same source.
    let mut h = sieveplate_store::content_hash(
        format!(
            "{:?}{:?}{}",
            std::thread::current().id(),
            std::time::Instant::now(),
            sieveplate_store::session::random_id()
        )
        .as_bytes(),
    );
    h.truncate(32);
    h
}

/// Both directions of one connection, encrypted.
struct Sealer {
    cipher: ChaCha20Poly1305,
    sent: u64,
    received: u64,
    /// 0 for the dialing side, 1 for the replica.
    side: u8,
}

/// The key is of one connection only, and there each side counts its frames.
fn frame_nonce(side: u8, n: u64) -> Nonce {
    let mut b = [0u8; 12];
    b[0] = side;
    b[4..].copy_from_slice(&n.to_le_bytes());
    b.into()
}

impl Sealer {
    fn new(listener_key: &str, hello: &Hello, back: &HelloBack, side: u8) -> Self {
        let msg = format!(
            "sieve-replica-2\n{}\n{}\n{}\n{}\n{}",
            hello.node, hello.sid, hello.nonce, back.nonce, back.journal
        );
        let key = Key::from(hmac_sha256(listener_key.as_bytes(), msg.as_bytes()));
        Self {
            cipher: ChaCha20Poly1305::new(&key),
            sent: 0,
            received: 0,
            side,
        }
    }

    fn seal(&mut self, payload: &[u8]) -> std::io::Result<Vec<u8>> {
        let nonce = frame_nonce(self.side, self.sent);
        self.sent += 1;
        self.cipher
            .encrypt(&nonce, payload)
            .map_err(|_| bad("payload too large"))
    }

    /// The next frame of the other side; anything else is an error.
    fn open(&mut self, sealed: &[u8]) -> std::io::Result<Vec<u8>> {
        let nonce = frame_nonce(1 - self.side, self.received);
        self.received += 1;
        self.cipher
            .decrypt(&nonce, sealed)
            .map_err(|_| bad("wrong key"))
    }

    async fn send(&mut self, s: &mut TcpStream, payload: &[u8]) -> std::io::Result<()> {
        write_plain(s, &self.seal(payload)?).await
    }

    async fn recv(&mut self, s: &mut TcpStream) -> std::io::Result<Vec<u8>> {
        self.open(&read_plain(s, MAX_FRAME).await?)
    }
}

async fn read_plain(s: &mut TcpStream, max: u32) -> std::io::Result<Vec<u8>> {
    let n = s.read_u32_le().await?;
    if n > max {
        return Err(bad(format!("frame of {n} bytes")));
    }
    // Grow with what actually arrives, not with what the length claims.
    let mut b = Vec::new();
    let got = (&mut *s).take(n as u64).read_to_end(&mut b).await?;
    if got != n as usize {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    Ok(b)
}

async fn write_plain(s: &mut TcpStream, payload: &[u8]) -> std::io::Result<()> {
    let mut out = (payload.len() as u32).to_le_bytes().to_vec();
    out.extend_from_slice(payload);
    s.write_all(&out).await
}

/// An open line to this node's replica.
pub(crate) struct ReplicaLink {
    stream: TcpStream,
    auth: Sealer,
    pub node: String,
    pub journal: String,
    pub sid: Arc<str>,
}

impl ReplicaLink {
    /// Dial a peer and have it begin a journal for session `sid` of `me`.
    pub async fn open(peer: &ReplicaPeer, me: &str, sid: &Arc<str>) -> Result<Self, ReplicaError> {
        let dial = async {
            let mut s = TcpStream::connect(&peer.listener.addr).await?;
            s.set_nodelay(true)?;
            let hello = Hello {
                v: 2,
                node: me.to_string(),
                sid: sid.to_string(),
                nonce: nonce(),
            };
            let b = serde_json::to_vec(&hello).map_err(|e| bad(e.to_string()))?;
            write_plain(&mut s, &b).await?;
            let b = read_plain(&mut s, MAX_GREETING).await?;
            let back: HelloBack = serde_json::from_slice(&b).map_err(|e| bad(e.to_string()))?;
            let mut link = Self {
                auth: Sealer::new(&peer.listener.key, &hello, &back, 0),
                stream: s,
                node: peer.node.clone(),
                journal: back.journal,
                sid: sid.clone(),
            };
            link.ask(&[BEGIN]).await?;
            Ok(link)
        };
        tokio::time::timeout(GREETING_TIMEOUT, dial)
            .await
            .map_err(|_| ReplicaError::Timeout)?
    }

    async fn ask(&mut self, payload: &[u8]) -> Result<(), ReplicaError> {
        self.auth.send(&mut self.stream, payload).await?;
        let r = self.auth.recv(&mut self.stream).await?;
        match r.split_first() {
            Some((&OK, _)) => Ok(()),
            Some((&SEALED, _)) => Err(ReplicaError::Sealed),
            Some((_, m)) => Err(ReplicaError::Failed(String::from_utf8_lossy(m).into())),
            None => Err(bad("empty answer").into()),
        }
    }

    /// Hand saves over; `Ok` once they are on the replica's disk. After any
    /// error the link is of no more use.
    pub async fn store(
        &mut self,
        saves: &[Save],
        sent_through: u64,
        limit: Duration,
    ) -> Result<(), ReplicaError> {
        let mut p = vec![SAVES];
        p.extend_from_slice(&sent_through.to_le_bytes());
        p.extend_from_slice(&encode_saves(saves.iter()));
        tokio::time::timeout(limit, self.ask(&p))
            .await
            .map_err(|_| ReplicaError::Timeout)?
    }
}

/// Take other nodes' saves until the task is aborted.
pub(crate) async fn serve(
    listener: TcpListener,
    advertised: ReplicaListener,
    journal: Arc<ReplicaJournal>,
) {
    // Dropped with this task: the connections go too.
    let mut conns = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            r = listener.accept() => match r {
                Ok((s, _)) => {
                    let (key, journal) = (advertised.key.clone(), journal.clone());
                    conns.spawn(async move {
                        if let Err(e) = connection(s, &key, journal).await {
                            tracing::debug!(error = %e, "replica connection closed");
                        }
                    });
                }
                Err(e) => {
                    tracing::warn!(error = %e, "replica listener");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
            Some(_) = conns.join_next() => {}
        }
    }
}

async fn connection(
    mut s: TcpStream,
    key: &str,
    journal: Arc<ReplicaJournal>,
) -> std::io::Result<()> {
    s.set_nodelay(true)?;
    let greet = async {
        let b = read_plain(&mut s, MAX_GREETING).await?;
        let hello: Hello = serde_json::from_slice(&b).map_err(|e| bad(e.to_string()))?;
        let plain = |x: &str| {
            !x.is_empty()
                && x.len() <= 200
                && !x.starts_with('.')
                && x.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
        };
        // Both become directory names here.
        if hello.v != 2 || !plain(&hello.node) || !plain(&hello.sid) {
            return Err(bad("greeting"));
        }
        let back = HelloBack {
            journal: journal.id().to_string(),
            nonce: nonce(),
        };
        let b = serde_json::to_vec(&back).map_err(|e| bad(e.to_string()))?;
        write_plain(&mut s, &b).await?;
        let mut auth = Sealer::new(key, &hello, &back, 1);
        // Nothing is stored before the caller has proved it knows the key.
        if auth.recv(&mut s).await? != [BEGIN] {
            return Err(bad("expected begin"));
        }
        Ok((hello, auth))
    };
    let (hello, mut auth) = tokio::time::timeout(GREETING_TIMEOUT, greet)
        .await
        .map_err(|_| bad("greeting timed out"))??;
    let (node, sid): (Arc<str>, Arc<str>) = (hello.node.into(), hello.sid.into());
    let (j, n, i) = (journal.clone(), node.clone(), sid.clone());
    let r = tokio::task::spawn_blocking(move || j.begin(&n, &i)).await?;
    auth.send(&mut s, &answer(r)).await?;
    loop {
        let p = auth.recv(&mut s).await?;
        if p.len() < 9 || p[0] != SAVES {
            return Err(bad("expected saves"));
        }
        let (j, n, i) = (journal.clone(), node.clone(), sid.clone());
        let r = tokio::task::spawn_blocking(move || {
            let through = u64::from_le_bytes(p[1..9].try_into().unwrap());
            let saves = decode_saves(&p[9..]).map_err(|e| JournalError::Io(bad(e.to_string())))?;
            j.append(&n, &i, &saves, through)
        })
        .await?;
        auth.send(&mut s, &answer(r)).await?;
    }
}

fn answer(r: Result<(), JournalError>) -> Vec<u8> {
    match r {
        Ok(()) => vec![OK],
        Err(JournalError::Sealed) => vec![SEALED],
        Err(e) => {
            let mut v = vec![FAILED];
            v.extend_from_slice(e.to_string().as_bytes());
            v
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn save(v: u64, len: usize) -> Save {
        Save {
            id: "core/x".into(),
            incarnation: 1,
            version: v,
            bytes: vec![v as u8; len].into(),
        }
    }

    #[test]
    fn frames_are_unreadable_and_good_for_one_place() {
        let hello = Hello {
            v: 2,
            node: "a".into(),
            sid: "s".into(),
            nonce: nonce(),
        };
        let back = HelloBack {
            journal: "j".into(),
            nonce: nonce(),
        };
        let pair = || [0, 1].map(|side| Sealer::new("key", &hello, &back, side));
        let secret = b"the state of a cell";
        let [mut a, mut b] = pair();
        let one = a.seal(secret).unwrap();
        assert!(!one.windows(8).any(|w| secret.windows(8).any(|x| x == w)));
        assert_eq!(b.open(&one).unwrap(), secret);
        // Again, or as the second frame.
        assert!(b.open(&one).is_err());
        // Back to where it came from.
        let [mut a, _] = pair();
        let one = a.seal(secret).unwrap();
        assert!(a.open(&one).is_err());
        // Changed on the way.
        let [_, mut b] = pair();
        let mut bent = one;
        bent[3] ^= 1;
        assert!(b.open(&bent).is_err());
    }

    #[tokio::test]
    async fn saves_arrive_and_strangers_do_not_get_in() {
        let dir = std::env::temp_dir().join(format!("sp-replica-net-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let j = Arc::new(ReplicaJournal::open(&dir).unwrap());
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener = ReplicaListener {
            addr: l.local_addr().unwrap().to_string(),
            key: "right".into(),
        };
        let t = tokio::spawn(serve(l, listener.clone(), j.clone()));
        let peer = |key: &str| {
            ReplicaPeer::new(
                "r",
                "s",
                ReplicaListener {
                    addr: listener.addr.clone(),
                    key: key.into(),
                },
            )
        };
        let sid: Arc<str> = "s-1".into();
        assert!(ReplicaLink::open(&peer("wrong"), "a", &sid).await.is_err());
        assert!(j.sessions().is_empty(), "stored something for a stranger");
        assert!(ReplicaLink::open(&peer("right"), "../a", &sid)
            .await
            .is_err());

        let mut link = ReplicaLink::open(&peer("right"), "a", &sid).await.unwrap();
        assert_eq!(link.journal, j.id());
        let limit = Duration::from_secs(5);
        link.store(&[save(1, 10)], 0, limit).await.unwrap();
        link.store(&[save(2, 3_000_000)], 0, limit).await.unwrap();
        let got = j.seal_and_read("a", "s-1").unwrap();
        assert_eq!((got.len(), got[0].version), (1, 2));
        assert!(matches!(
            link.store(&[save(3, 10)], 0, limit).await,
            Err(ReplicaError::Sealed)
        ));
        t.abort();
    }
}
