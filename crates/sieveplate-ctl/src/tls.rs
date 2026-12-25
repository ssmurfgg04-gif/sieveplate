//! HTTPS for the APIs of `sieve run` and `sieve kit run` (docs/tls.md).
//!
//! `SIEVE_API_TLS_CERT` and `SIEVE_API_TLS_KEY` name two PEM files. With
//! them the listener speaks HTTPS and nothing else; without them, plain
//! HTTP. A renewed certificate is taken up while running.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};
use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::service::HttpService;
use hyper_util::rt::{TokioIo, TokioTimer};
use sieveplate_store::tls::{client_config, server_config};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio_rustls::TlsAcceptor;

const CERT: &str = "SIEVE_API_TLS_CERT";
const KEY: &str = "SIEVE_API_TLS_KEY";
const PEER_CA: &str = "SIEVE_PEER_CA_FILE";

/// Longest a client may take to agree on a key.
const HANDSHAKE: Duration = Duration::from_secs(10);
/// How often the files are looked at for a renewed certificate.
const LOOK_EVERY: Duration = Duration::from_secs(10);

fn var(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// Whose certificates this node accepts from other nodes' APIs: those of
/// the authorities in `SIEVE_PEER_CA_FILE`, or the public ones.
pub fn for_peers() -> Result<Arc<rustls::ClientConfig>> {
    client_config(var(PEER_CA).as_deref()).map_err(|e| anyhow!("{PEER_CA}: {e}"))
}

/// The certificate a listener shows.
pub struct Https {
    cert: PathBuf,
    key: PathBuf,
    look_every: Duration,
    now: Mutex<Current>,
}

struct Current {
    config: Arc<rustls::ServerConfig>,
    looked: Instant,
    /// What the files held then, also if it was of no use.
    files: Option<Files>,
}

#[derive(PartialEq)]
struct Files {
    cert: Vec<u8>,
    key: Vec<u8>,
}

impl Https {
    /// `None`: this machine is set up for plain HTTP.
    pub fn from_env() -> Result<Option<Arc<Self>>> {
        match (var(CERT), var(KEY)) {
            (None, None) => Ok(None),
            (Some(c), Some(k)) => Ok(Some(Arc::new(
                Self::open(c, k, LOOK_EVERY).map_err(|e| anyhow!("{CERT}, {KEY}: {e}"))?,
            ))),
            (Some(_), None) => Err(anyhow!("{CERT} is set but {KEY} is not")),
            (None, Some(_)) => Err(anyhow!("{KEY} is set but {CERT} is not")),
        }
    }

    fn open(cert: PathBuf, key: PathBuf, look_every: Duration) -> Result<Self, String> {
        let files = read(&cert, &key)?;
        let config = Arc::new(server_config((&cert, &files.cert), (&key, &files.key))?);
        Ok(Self {
            cert,
            key,
            look_every,
            now: Mutex::new(Current {
                config,
                looked: Instant::now(),
                files: Some(files),
            }),
        })
    }

    /// The settings for a new connection. Now and then this reads the files
    /// again; if they are of no use, the certificate in use stays.
    fn current(&self) -> Arc<rustls::ServerConfig> {
        let mut now = self.now.lock().unwrap_or_else(|p| p.into_inner());
        if now.looked.elapsed() >= self.look_every {
            now.looked = Instant::now();
            let files = read(&self.cert, &self.key);
            if files.as_ref().ok() != now.files.as_ref() {
                let new = files
                    .as_ref()
                    .map_err(String::clone)
                    .and_then(|f| server_config((&self.cert, &f.cert), (&self.key, &f.key)));
                match new {
                    Ok(c) => {
                        tracing::info!(cert = %self.cert.display(), "new API certificate in use");
                        now.config = Arc::new(c);
                    }
                    Err(e) => tracing::warn!("API certificate not renewed, the old one stays: {e}"),
                }
                now.files = files.ok();
            }
        }
        now.config.clone()
    }
}

fn read(cert: &Path, key: &Path) -> Result<Files, String> {
    let get = |f: &Path| std::fs::read(f).map_err(|e| format!("{}: {e}", f.display()));
    Ok(Files {
        cert: get(cert)?,
        key: get(key)?,
    })
}

/// `http` or `https`.
pub fn scheme(https: &Option<Arc<Https>>) -> &'static str {
    match https {
        Some(_) => "https",
        None => "http",
    }
}

/// Serve HTTP/1.1 on an accepted connection until it ends.
pub async fn serve<S>(sock: TcpStream, https: Option<Arc<Https>>, header_timeout: Duration, svc: S)
where
    S: HttpService<Incoming, ResBody = Full<Bytes>>,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    let _ = sock.set_nodelay(true);
    let mut http = hyper::server::conn::http1::Builder::new();
    http.timer(TokioTimer::new())
        .header_read_timeout(header_timeout);
    match https {
        None => {
            let _ = http.serve_connection(TokioIo::new(sock), svc).await;
        }
        Some(h) => match tokio::time::timeout(HANDSHAKE, handshake(sock, h)).await {
            Ok(Ok(s)) => {
                let _ = http.serve_connection(TokioIo::new(s), svc).await;
            }
            Ok(Err(e)) => tracing::debug!(error = %e, "TLS handshake failed"),
            Err(_) => tracing::debug!("TLS handshake timed out"),
        },
    }
}

async fn handshake(
    mut sock: TcpStream,
    https: Arc<Https>,
) -> std::io::Result<tokio_rustls::server::TlsStream<TcpStream>> {
    let mut first = [0u8; 1];
    if sock.peek(&mut first).await? == 1 && first[0].is_ascii_uppercase() {
        // An HTTP request without TLS. Say what is wrong, and no more.
        let _ = sock
            .write_all(
                b"HTTP/1.1 400 Bad Request\r\nconnection: close\r\ncontent-type: text/plain\r\n\
                  content-length: 34\r\n\r\nthis address speaks https:// only\n",
            )
            .await;
        return Err(std::io::Error::other("plain HTTP on the HTTPS address"));
    }
    TlsAcceptor::from(https.current()).accept(sock).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(dir: &Path, name: &str) -> (PathBuf, PathBuf) {
        let c = rcgen::generate_simple_self_signed(vec![name.to_string()]).unwrap();
        let (cert, key) = (dir.join("cert.pem"), dir.join("key.pem"));
        std::fs::write(&cert, c.cert.pem()).unwrap();
        std::fs::write(&key, c.signing_key.serialize_pem()).unwrap();
        (cert, key)
    }

    #[test]
    fn a_renewed_certificate_is_used_and_a_broken_one_is_not() {
        let dir = std::env::temp_dir().join(format!("sp-https-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (cert, key) = write(&dir, "one");
        let h = Https::open(cert.clone(), key.clone(), Duration::ZERO).unwrap();
        let first = h.current();
        assert!(Arc::ptr_eq(&first, &h.current()), "nothing changed");
        write(&dir, "two");
        let second = h.current();
        assert!(!Arc::ptr_eq(&first, &second), "renewed");
        // Half of a renewal: the key does not belong to the certificate.
        let old = std::fs::read(&cert).unwrap();
        write(&dir, "three");
        let new = std::fs::read(&cert).unwrap();
        std::fs::write(&cert, old).unwrap();
        assert!(Arc::ptr_eq(&second, &h.current()));
        std::fs::remove_file(&key).unwrap();
        assert!(Arc::ptr_eq(&second, &h.current()));
        // The rest of it.
        write(&dir, "four");
        assert!(!Arc::ptr_eq(&second, &h.current()));
        std::fs::write(&cert, new).unwrap();
        let e = Https::open(cert, key, Duration::ZERO).err().unwrap();
        assert!(e.contains("key.pem"), "{e}");
    }

    #[test]
    fn not_after_the_time_to_look() {
        let dir = std::env::temp_dir().join(format!("sp-https-t-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (cert, key) = write(&dir, "one");
        let h = Https::open(cert, key, Duration::from_secs(3600)).unwrap();
        let first = h.current();
        write(&dir, "two");
        assert!(Arc::ptr_eq(&first, &h.current()));
    }
}
