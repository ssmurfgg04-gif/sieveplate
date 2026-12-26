//! Object-storage tier: a minimal bucket abstraction with conditional
//! writes, and three backends that all pass the same contract
//! (`tests/objstore_contract.rs`):
//!
//! * [`MemBucket`] — in-process compare-and-swap map (the "local CAS").
//! * [`FsBucket`]  — a directory on a local filesystem; conditional writes
//!   are serialized by an `flock` on `<root>/.bucket.lock`, so two
//!   *processes* sharing the directory get real CAS semantics.
//! * [`S3Bucket`]  — any S3-compatible endpoint (AWS, MinIO) over HTTPS or
//!   plain HTTP (HTTP/1.1) with SigV4 signing, conditional writes via
//!   `If-None-Match: *` and `If-Match: <etag>`. No SDK dependency.
//!
//! Rule: behavior that cannot be represented safely is refused, not
//! approximated. [`S3Bucket::open`] probes the endpoint for conditional
//! write support and refuses to open (`ObjError::Unsupported`) if a
//! second `If-None-Match: *` write succeeds — fencing on such a store
//! would be silently unsafe. Each backend states its durability boundary
//! in [`ObjectStore::durability_boundary`].

use std::collections::HashMap;
use std::fs;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rustls::pki_types::ServerName;
use sha2::{Digest, Sha256};

/// Write precondition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutCond {
    /// Unconditional overwrite.
    None,
    /// Succeed only if the key does not exist.
    IfAbsent,
    /// Succeed only if the key exists with exactly this ETag.
    IfMatch(String),
}

/// Bucket errors.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ObjError {
    #[error("precondition failed")]
    PreconditionFailed,
    #[error("invalid key: {0}")]
    InvalidKey(String),
    #[error("backend does not support: {0}")]
    Unsupported(String),
    #[error("io: {0}")]
    Io(String),
}

impl From<io::Error> for ObjError {
    fn from(e: io::Error) -> Self {
        ObjError::Io(e.to_string())
    }
}

/// A bucket. Keys are `/`-separated, `[A-Za-z0-9._~/-]`, no `..` segment.
pub trait ObjectStore: Send + Sync {
    /// Write `bytes` at `key` under `cond`; returns the new ETag.
    fn put(&self, key: &str, bytes: &[u8], cond: PutCond) -> Result<String, ObjError>;
    /// Read `key` → `(bytes, etag)`.
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjError>;
    /// Delete `key` (absent is not an error).
    fn delete(&self, key: &str) -> Result<(), ObjError>;
    /// Keys starting with `prefix`, sorted.
    fn list(&self, prefix: &str) -> Result<Vec<String>, ObjError>;
    /// Every key [`ObjectStore::list`] would return, for a caller that reads
    /// them anyway. `false`: some may be deleted, or not written yet (a
    /// quorum lists keys far more cheaply than it tells which still exist).
    fn list_candidates(&self, prefix: &str) -> Result<(Vec<String>, bool), ObjError> {
        Ok((self.list(prefix)?, true))
    }
    /// Backend name (`mem`, `fs`, `s3`).
    fn kind(&self) -> &'static str;
    /// When a successful `put` is durable, in one sentence.
    fn durability_boundary(&self) -> &'static str;

    /// Write an immutable blob: `key` is written once and never overwritten
    /// with different bytes (a content- or sequence-named object), and it is
    /// only ever reached through a pointer written after this call returned.
    /// Stores that order writes per key with consensus can skip it here.
    /// Read it back only with [`ObjectStore::get_blob`].
    fn put_blob(&self, key: &str, bytes: &[u8]) -> Result<(), ObjError> {
        self.put(key, bytes, PutCond::None).map(|_| ())
    }
    /// Read a blob written with [`ObjectStore::put_blob`].
    fn get_blob(&self, key: &str) -> Result<Option<Vec<u8>>, ObjError> {
        Ok(self.get(key)?.map(|(b, _)| b))
    }
    /// Delete a blob written with [`ObjectStore::put_blob`].
    fn delete_blob(&self, key: &str) -> Result<(), ObjError> {
        self.delete(key)
    }
}

pub fn validate_key(key: &str) -> Result<(), ObjError> {
    let ok = !key.is_empty()
        && key.len() <= 512
        && !key.starts_with('/')
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._~/-".contains(&b))
        && key
            .split('/')
            .all(|s| !s.is_empty() && s != "." && s != "..");
    if ok {
        Ok(())
    } else {
        Err(ObjError::InvalidKey(key.to_string()))
    }
}

fn etag_of(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn check_cond(cur: Option<&str>, cond: &PutCond) -> Result<(), ObjError> {
    match (cond, cur) {
        (PutCond::None, _) => Ok(()),
        (PutCond::IfAbsent, None) => Ok(()),
        (PutCond::IfMatch(want), Some(have)) if want == have => Ok(()),
        _ => Err(ObjError::PreconditionFailed),
    }
}

// ---------------------------------------------------------------- mem

/// In-process CAS bucket.
#[derive(Default)]
pub struct MemBucket {
    map: Mutex<HashMap<String, (Vec<u8>, String)>>,
}

impl MemBucket {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ObjectStore for MemBucket {
    fn put(&self, key: &str, bytes: &[u8], cond: PutCond) -> Result<String, ObjError> {
        validate_key(key)?;
        let mut m = self.map.lock().unwrap_or_else(|e| e.into_inner());
        check_cond(m.get(key).map(|(_, e)| e.as_str()), &cond)?;
        let e = etag_of(bytes);
        m.insert(key.to_string(), (bytes.to_vec(), e.clone()));
        Ok(e)
    }
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjError> {
        validate_key(key)?;
        Ok(self
            .map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .cloned())
    }
    fn delete(&self, key: &str) -> Result<(), ObjError> {
        validate_key(key)?;
        self.map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key);
        Ok(())
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, ObjError> {
        let m = self.map.lock().unwrap_or_else(|e| e.into_inner());
        let mut v: Vec<String> = m
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect();
        v.sort();
        Ok(v)
    }
    fn kind(&self) -> &'static str {
        "mem"
    }
    fn durability_boundary(&self) -> &'static str {
        "none: process memory only (tests); lost on exit"
    }
}

// ---------------------------------------------------------------- fs

/// Directory-backed bucket. Every mutation holds an exclusive `flock` on
/// `<root>/.bucket.lock`, writes temp → fsync → rename → fsync(dir), so a
/// `put` that returned is durable against crash of either process (on a
/// filesystem that honors fsync), and conditional writes are atomic across
/// processes sharing the directory (not across NFS clients without lock
/// support — refused territory, see docs).
pub struct FsBucket {
    root: PathBuf,
    lock_path: PathBuf,
    local: Mutex<()>,
}

struct FileLock(fs::File);
impl Drop for FileLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

impl FsBucket {
    pub fn open(root: impl AsRef<Path>) -> Result<Self, ObjError> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(root.join("o"))?;
        let lock_path = root.join(".bucket.lock");
        fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&lock_path)?;
        Ok(Self {
            root,
            lock_path,
            local: Mutex::new(()),
        })
    }

    fn lock(&self) -> Result<FileLock, ObjError> {
        let f = fs::OpenOptions::new().write(true).open(&self.lock_path)?;
        f.lock()?; // flock(LOCK_EX) on Linux
        Ok(FileLock(f))
    }

    fn path(&self, key: &str) -> PathBuf {
        self.root.join("o").join(key)
    }

    fn read_etag(&self, key: &str) -> Result<Option<String>, ObjError> {
        match fs::read(self.path(key)) {
            Ok(b) => Ok(Some(etag_of(&b))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}

fn fsync_dir(p: &Path) -> io::Result<()> {
    fs::File::open(p)?.sync_all()
}

impl ObjectStore for FsBucket {
    fn put(&self, key: &str, bytes: &[u8], cond: PutCond) -> Result<String, ObjError> {
        validate_key(key)?;
        let _g = self.local.lock().unwrap_or_else(|e| e.into_inner());
        let _l = self.lock()?;
        check_cond(self.read_etag(key)?.as_deref(), &cond)?;
        let p = self.path(key);
        let dir = p.parent().expect("key has parent").to_path_buf();
        fs::create_dir_all(&dir)?;
        let tmp = dir.join(format!(
            ".tmp-{}-{}",
            std::process::id(),
            p.file_name().unwrap().to_string_lossy()
        ));
        {
            let mut f = fs::File::create(&tmp)?;
            f.write_all(bytes)?;
            f.sync_all()?;
        }
        fs::rename(&tmp, &p)?;
        fsync_dir(&dir)?;
        Ok(etag_of(bytes))
    }
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjError> {
        validate_key(key)?;
        match fs::read(self.path(key)) {
            Ok(b) => {
                let e = etag_of(&b);
                Ok(Some((b, e)))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
    fn delete(&self, key: &str) -> Result<(), ObjError> {
        validate_key(key)?;
        let _g = self.local.lock().unwrap_or_else(|e| e.into_inner());
        let _l = self.lock()?;
        let p = self.path(key);
        match fs::remove_file(&p) {
            Ok(()) => {
                fsync_dir(p.parent().unwrap())?;
                Ok(())
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, ObjError> {
        fn walk(base: &Path, dir: &Path, out: &mut Vec<String>) -> io::Result<()> {
            let rd = match fs::read_dir(dir) {
                Ok(r) => r,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(e),
            };
            for ent in rd {
                let ent = ent?;
                let p = ent.path();
                let name = ent.file_name().to_string_lossy().to_string();
                if name.starts_with(".tmp-") {
                    continue;
                }
                if ent.file_type()?.is_dir() {
                    walk(base, &p, out)?;
                } else if let Ok(rel) = p.strip_prefix(base) {
                    out.push(rel.to_string_lossy().to_string());
                }
            }
            Ok(())
        }
        let base = self.root.join("o");
        let mut out = Vec::new();
        walk(&base, &base, &mut out)?;
        out.retain(|k| k.starts_with(prefix));
        out.sort();
        Ok(out)
    }
    fn kind(&self) -> &'static str {
        "fs"
    }
    fn durability_boundary(&self) -> &'static str {
        "put returns after fsync(file)+rename+fsync(dir) on the local filesystem; single-machine only"
    }
}

// ---------------------------------------------------------------- s3

/// S3 connection settings.
#[derive(Debug, Clone)]
pub struct S3Config {
    /// `https://host[:port]`, or `http://host[:port]` for a connection
    /// without encryption.
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
}

impl S3Config {
    /// From `SIEVE_S3_ENDPOINT`, `SIEVE_S3_BUCKET`, `SIEVE_S3_REGION`
    /// (default `us-east-1`), `SIEVE_S3_ACCESS_KEY`, `SIEVE_S3_SECRET_KEY`.
    pub fn from_env() -> Option<Self> {
        Some(Self {
            endpoint: std::env::var("SIEVE_S3_ENDPOINT").ok()?,
            bucket: std::env::var("SIEVE_S3_BUCKET").ok()?,
            region: std::env::var("SIEVE_S3_REGION").unwrap_or_else(|_| "us-east-1".into()),
            access_key: std::env::var("SIEVE_S3_ACCESS_KEY").ok()?,
            secret_key: std::env::var("SIEVE_S3_SECRET_KEY").ok()?,
        })
    }
}

/// Idle timeout for one S3 socket read or write: `SIEVE_S3_IO_TIMEOUT_MS`,
/// default 10 s.
fn s3_io_timeout() -> Duration {
    static T: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *T.get_or_init(|| {
        std::env::var("SIEVE_S3_IO_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .map(Duration::from_millis)
            .unwrap_or(Duration::from_secs(10))
    })
}

/// S3-compatible bucket (path-style addressing, SigV4, HTTP/1.1).
pub struct S3Bucket {
    cfg: S3Config,
    at: Endpoint,
    /// Set for `https://` endpoints. Never changes, so a panic elsewhere
    /// cannot leave it half done.
    tls: Option<AssertUnwindSafe<Arc<rustls::ClientConfig>>>,
    /// Key prefix so several test suites can share one bucket.
    prefix: String,
    /// Open connections nobody is using.
    idle: Mutex<Vec<(Conn, Instant)>>,
}

/// Where an endpoint URL leads.
#[derive(Debug, PartialEq, Eq)]
struct Endpoint {
    tls: bool,
    /// As written in the URL (the `Host` header).
    hostport: String,
    /// Without the brackets of an IPv6 address.
    host: String,
    port: u16,
}

impl Endpoint {
    fn parse(url: &str) -> Result<Self, ObjError> {
        let bad = |why: &str| ObjError::Unsupported(format!("S3 endpoint '{url}': {why}"));
        let (tls, rest) = match (url.strip_prefix("https://"), url.strip_prefix("http://")) {
            (Some(r), _) => (true, r),
            (_, Some(r)) => (false, r),
            _ => return Err(bad("must start with https:// or http://")),
        };
        let hostport = rest.trim_end_matches('/');
        if hostport.contains(['/', '?', '#', '@']) {
            return Err(bad("only a host and a port may follow the scheme"));
        }
        let default = if tls { 443 } else { 80 };
        let (host, port) = match hostport.rsplit_once(':') {
            // A colon inside [..] belongs to the address.
            Some((h, p)) if !p.ends_with(']') => {
                (h, p.parse().map_err(|_| bad("the port is not a number"))?)
            }
            _ => (hostport, default),
        };
        let host = host
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .unwrap_or(host);
        if host.is_empty() {
            return Err(bad("no host"));
        }
        Ok(Self {
            tls,
            hostport: hostport.to_string(),
            host: host.to_string(),
            port,
        })
    }
}

/// One connection to the endpoint.
enum Conn {
    Plain(TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl Read for Conn {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        match self {
            Conn::Plain(s) => s.read(b),
            Conn::Tls(s) => s.read(b),
        }
    }
}

impl Write for Conn {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        match self {
            Conn::Plain(s) => s.write(b),
            Conn::Tls(s) => s.write(b),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Conn::Plain(s) => s.flush(),
            Conn::Tls(s) => s.flush(),
        }
    }
}

impl Conn {
    /// Nothing has happened on this unused connection: not closed by the
    /// other side, no stray bytes.
    fn is_quiet(&mut self) -> bool {
        match self {
            Conn::Plain(s) => {
                let mut b = [0u8; 1];
                s.set_nonblocking(true).is_ok()
                    && matches!(s.peek(&mut b), Err(e) if e.kind() == io::ErrorKind::WouldBlock)
                    && s.set_nonblocking(false).is_ok()
            }
            // Bytes may be waiting that are not an answer: a server sends
            // session tickets whenever it likes. Take those in.
            Conn::Tls(s) => {
                s.sock.set_nonblocking(true).is_ok()
                    && loop {
                        match s.conn.read_tls(&mut s.sock) {
                            Ok(0) => break false,
                            Ok(_) => match s.conn.process_new_packets() {
                                Ok(st)
                                    if st.plaintext_bytes_to_read() == 0
                                        && !st.peer_has_closed() => {}
                                _ => break false,
                            },
                            Err(e) => break e.kind() == io::ErrorKind::WouldBlock,
                        }
                    }
                    && s.sock.set_nonblocking(false).is_ok()
            }
        }
    }
}

/// Unused connections kept open at most.
const MAX_IDLE_CONNS: usize = 32;
/// An unused connection is not trusted for longer than this (servers close
/// them after 20 s or more).
const IDLE_CONN_FOR: Duration = Duration::from_secs(8);

struct Resp {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Resp {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// HMAC-SHA-256 (RFC 2104).
pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut k = [0u8; 64];
    if key.len() > 64 {
        k[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    let inner = Sha256::new()
        .chain_update(ipad)
        .chain_update(msg)
        .finalize();
    Sha256::new()
        .chain_update(opad)
        .chain_update(inner)
        .finalize()
        .into()
}

fn uri_encode(s: &str, encode_slash: bool) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) || (b == b'/' && !encode_slash) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Civil date from days since epoch (Howard Hinnant's algorithm).
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    (y, m, d)
}

fn amz_date() -> (String, String) {
    let s = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let (y, mo, d) = civil(s.div_euclid(86400));
    let r = s.rem_euclid(86400);
    let date = format!("{y:04}{mo:02}{d:02}");
    (
        format!("{date}T{:02}{:02}{:02}Z", r / 3600, (r % 3600) / 60, r % 60),
        date,
    )
}

fn xml_values(body: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut rest = body;
    while let Some(i) = rest.find(&open) {
        let after = &rest[i + open.len()..];
        match after.find(&close) {
            Some(j) => {
                out.push(
                    after[..j]
                        .replace("&amp;", "&")
                        .replace("&lt;", "<")
                        .replace("&gt;", ">")
                        .replace("&quot;", "\"")
                        .replace("&apos;", "'"),
                );
                rest = &after[j + close.len()..];
            }
            None => break,
        }
    }
    out
}

impl S3Bucket {
    /// Open and probe. Creates the bucket if missing. Refuses endpoints
    /// that do not enforce conditional writes.
    ///
    /// The certificate of an `https://` endpoint must be signed by a public
    /// authority or, if `SIEVE_S3_CA_FILE` names a PEM file, by one of the
    /// authorities in it.
    pub fn open(cfg: S3Config, prefix: &str) -> Result<Self, ObjError> {
        let ca = std::env::var_os("SIEVE_S3_CA_FILE").filter(|v| !v.is_empty());
        Self::open_with_ca(cfg, prefix, ca.as_deref().map(Path::new))
    }

    /// [`S3Bucket::open`] with the PEM file of the only authorities whose
    /// certificates are accepted (`None`: the public ones).
    pub fn open_with_ca(
        cfg: S3Config,
        prefix: &str,
        ca_file: Option<&Path>,
    ) -> Result<Self, ObjError> {
        let at = Endpoint::parse(&cfg.endpoint)?;
        let tls =
            match at.tls {
                true => Some(crate::tls::client_config(ca_file).map_err(|e| {
                    ObjError::Unsupported(format!("S3 certificate authorities: {e}"))
                })?),
                false => None,
            };
        let tls = tls.map(AssertUnwindSafe);
        let prefix = prefix.trim_matches('/').to_string();
        let b = Self {
            cfg,
            at,
            tls,
            prefix,
            idle: Mutex::new(Vec::new()),
        };
        // Creating a bucket that exists needs rights (and, outside AWS's
        // first region, a request body) that using it does not.
        if b.request("HEAD", "", &[], &[], &[])?.status != 200 {
            let r = b.request("PUT", "", &[], &[], &[])?;
            if !(r.status == 200 || r.status == 409) {
                return Err(ObjError::Io(format!(
                    "create bucket: HTTP {} {}",
                    r.status,
                    String::from_utf8_lossy(&r.body)
                )));
            }
        }
        // Probe: conditional create must be enforced.
        let probe = format!("_probe/{}", etag_of(&now_nanos().to_le_bytes()));
        b.put(&probe, b"1", PutCond::IfAbsent)?;
        let second = b.put(&probe, b"2", PutCond::IfAbsent);
        let _ = b.delete(&probe);
        match second {
            Err(ObjError::PreconditionFailed) => Ok(b),
            Ok(_) => Err(ObjError::Unsupported(
                "endpoint ignores If-None-Match on PUT; fencing would be unsafe".into(),
            )),
            Err(e) => Err(e),
        }
    }

    fn full_key(&self, key: &str) -> String {
        if self.prefix.is_empty() {
            key.to_string()
        } else {
            format!("{}/{}", self.prefix, key)
        }
    }

    /// One S3 request, retried twice (50 / 100 ms apart) on an I/O error
    /// when that is safe: always for GET, HEAD, LIST and DELETE (they can
    /// be repeated), and for PUT only when the connection could not be
    /// opened (nothing was sent). MinIO and S3 reset connections now and
    /// then under load; one reset used to fail a lease renewal or a node's
    /// start-up outright.
    fn request(
        &self,
        method: &str,
        key: &str,
        query: &[(&str, String)],
        extra: &[(&str, String)],
        body: &[u8],
    ) -> Result<Resp, ObjError> {
        let mut attempt = 0u64;
        loop {
            match self.request_once(method, key, query, extra, body) {
                Err(ObjError::Io(m))
                    if attempt < 2 && (method != "PUT" || m.starts_with("connect ")) =>
                {
                    attempt += 1;
                    std::thread::sleep(Duration::from_millis(50 * attempt));
                    let _ = m;
                }
                r => return r,
            }
        }
    }

    fn request_once(
        &self,
        method: &str,
        key: &str,
        query: &[(&str, String)],
        extra: &[(&str, String)],
        body: &[u8],
    ) -> Result<Resp, ObjError> {
        let path = if key.is_empty() {
            format!("/{}", self.cfg.bucket)
        } else {
            format!("/{}/{}", self.cfg.bucket, uri_encode(key, false))
        };
        let mut q: Vec<(String, String)> = query
            .iter()
            .map(|(k, v)| (uri_encode(k, true), uri_encode(v, true)))
            .collect();
        q.sort();
        let qs = q
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        let (amz, date) = amz_date();
        let payload_hash = hex::encode(Sha256::digest(body));
        let mut headers: Vec<(String, String)> = vec![
            ("host".into(), self.at.hostport.clone()),
            ("x-amz-content-sha256".into(), payload_hash.clone()),
            ("x-amz-date".into(), amz.clone()),
        ];
        for (k, v) in extra {
            headers.push((k.to_ascii_lowercase(), v.clone()));
        }
        headers.sort();
        let canon_headers: String = headers.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
        let signed = headers
            .iter()
            .map(|(k, _)| k.as_str())
            .collect::<Vec<_>>()
            .join(";");
        let canon = format!("{method}\n{path}\n{qs}\n{canon_headers}\n{signed}\n{payload_hash}");
        let scope = format!("{date}/{}/s3/aws4_request", self.cfg.region);
        let sts = format!(
            "AWS4-HMAC-SHA256\n{amz}\n{scope}\n{}",
            hex::encode(Sha256::digest(canon.as_bytes()))
        );
        let k = hmac_sha256(
            format!("AWS4{}", self.cfg.secret_key).as_bytes(),
            date.as_bytes(),
        );
        let k = hmac_sha256(&k, self.cfg.region.as_bytes());
        let k = hmac_sha256(&k, b"s3");
        let k = hmac_sha256(&k, b"aws4_request");
        let sig = hex::encode(hmac_sha256(&k, sts.as_bytes()));
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={sig}",
            self.cfg.access_key
        );
        let target = if qs.is_empty() {
            path.clone()
        } else {
            format!("{path}?{qs}")
        };
        let mut req = format!("{method} {target} HTTP/1.1\r\n");
        for (k, v) in &headers {
            req.push_str(&format!("{k}: {v}\r\n"));
        }
        req.push_str(&format!(
            "authorization: {auth}\r\ncontent-length: {}\r\n\r\n",
            body.len()
        ));
        let mut out = req.into_bytes();
        out.extend_from_slice(body);
        let mut s = self.connection()?;
        s.write_all(&out)?;
        s.flush()?;
        let (resp, reusable) = read_response(&mut s, method == "HEAD")?;
        if reusable {
            let mut idle = self.idle.lock().unwrap_or_else(|p| p.into_inner());
            if idle.len() < MAX_IDLE_CONNS {
                idle.push((s, Instant::now()));
            }
        }
        Ok(resp)
    }

    /// An open connection: one kept from an earlier request if it is still
    /// good, else a new one.
    fn connection(&self) -> Result<Conn, ObjError> {
        loop {
            let last = self.idle.lock().unwrap_or_else(|p| p.into_inner()).pop();
            match last {
                Some((mut s, since)) => {
                    if since.elapsed() < IDLE_CONN_FOR && s.is_quiet() {
                        return Ok(s);
                    }
                }
                None => break,
            }
        }
        let hostport = &self.at.hostport;
        let addrs: Vec<SocketAddr> =
            std::net::ToSocketAddrs::to_socket_addrs(&(self.at.host.as_str(), self.at.port))?
                .collect();
        // The first IPv6 and the first IPv4 address: a server often listens
        // on one of the two only. Not more, or an endpoint with many
        // addresses that is cut off would hold a lease renewal for long.
        let first = |v4: bool| addrs.iter().find(|a| a.is_ipv4() == v4);
        let v4_first = addrs.first().is_some_and(|a| a.is_ipv4());
        let mut last = ObjError::Io(format!("cannot resolve {hostport}"));
        let mut open = None;
        for a in [first(v4_first), first(!v4_first)].into_iter().flatten() {
            match TcpStream::connect_timeout(a, Duration::from_secs(2)) {
                Ok(s) => {
                    open = Some(s);
                    break;
                }
                Err(e) => last = ObjError::Io(format!("connect {hostport}: {e}")),
            }
        }
        let Some(mut s) = open else {
            return Err(last);
        };
        // Idle limit per read/write call (data that keeps flowing is never
        // cut). It was 30 s on reads and unbounded on writes: a request
        // caught by a network partition then held lease renewals and
        // orphan scans for half a minute after the network came back.
        let idle = s3_io_timeout();
        s.set_read_timeout(Some(idle))?;
        s.set_write_timeout(Some(idle))?;
        s.set_nodelay(true)?;
        let Some(tls) = &self.tls else {
            return Ok(Conn::Plain(s));
        };
        // Finish the handshake before a request is handed over: until then
        // nothing was sent, so a failure is safe to retry ("connect ..").
        let mut hello = || -> io::Result<_> {
            let name = ServerName::try_from(self.at.host.clone()).map_err(io::Error::other)?;
            let mut c =
                rustls::ClientConnection::new(tls.0.clone(), name).map_err(io::Error::other)?;
            while c.is_handshaking() {
                c.complete_io(&mut s)?;
            }
            Ok(c)
        };
        let conn = hello().map_err(|e| ObjError::Io(format!("connect {hostport}: TLS: {e}")))?;
        Ok(Conn::Tls(Box::new(rustls::StreamOwned::new(conn, s))))
    }

    fn err(r: &Resp, what: &str) -> ObjError {
        ObjError::Io(format!(
            "{what}: HTTP {} {}",
            r.status,
            String::from_utf8_lossy(&r.body)
        ))
    }
}

fn now_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

/// Read one HTTP/1.1 response. The second value says whether the connection
/// can carry another request (the end of this response is certain and the
/// server did not announce a close).
fn read_response(s: &mut impl Read, head: bool) -> Result<(Resp, bool), ObjError> {
    let io = |m: &str| ObjError::Io(m.into());
    let mut buf: Vec<u8> = Vec::with_capacity(1024);
    // More bytes, or an error at the end of the stream.
    fn more(s: &mut impl Read, buf: &mut Vec<u8>) -> Result<usize, ObjError> {
        let mut chunk = [0u8; 16 * 1024];
        loop {
            match s.read(&mut chunk) {
                Ok(n) => {
                    buf.extend_from_slice(&chunk[..n]);
                    return Ok(n);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    let (status, headers, mut at) = loop {
        let end = loop {
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i;
            }
            if buf.len() > 256 * 1024 {
                return Err(io("HTTP header too long"));
            }
            if more(s, &mut buf)? == 0 {
                return Err(io("truncated HTTP response"));
            }
        };
        let head_s = String::from_utf8_lossy(&buf[..end]).to_string();
        let mut lines = head_s.split("\r\n");
        let status: u16 = lines
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| io("bad status line"))?;
        let headers: Vec<(String, String)> = lines
            .filter_map(|l| l.split_once(':'))
            .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
            .collect();
        if (100..200).contains(&status) {
            // Interim answer: the real one follows.
            buf.drain(..end + 4);
            continue;
        }
        break (status, headers, end + 4);
    };
    let header = |name: &str| {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.to_ascii_lowercase())
    };
    let mut reusable = !header("connection").is_some_and(|v| v.contains("close"));
    let body = if head || status == 204 || status == 304 {
        Vec::new()
    } else if header("transfer-encoding").is_some_and(|v| v.contains("chunked")) {
        let mut out = Vec::new();
        loop {
            let nl = loop {
                if let Some(i) = buf[at..].windows(2).position(|w| w == b"\r\n") {
                    break at + i;
                }
                if more(s, &mut buf)? == 0 {
                    return Err(io("truncated chunk"));
                }
            };
            let size_s = String::from_utf8_lossy(&buf[at..nl]).to_string();
            let size = usize::from_str_radix(size_s.split(';').next().unwrap_or("").trim(), 16)
                .map_err(|_| io("bad chunk size"))?;
            at = nl + 2;
            if size == 0 {
                // Trailers (if any) up to an empty line.
                loop {
                    let e = loop {
                        if let Some(i) = buf[at..].windows(2).position(|w| w == b"\r\n") {
                            break i;
                        }
                        if more(s, &mut buf)? == 0 {
                            return Err(io("truncated chunk"));
                        }
                    };
                    at += e + 2;
                    if e == 0 {
                        break;
                    }
                }
                break;
            }
            while buf.len() < at + size + 2 {
                if more(s, &mut buf)? == 0 {
                    return Err(io("truncated chunk"));
                }
            }
            out.extend_from_slice(&buf[at..at + size]);
            at += size + 2;
            // Large bodies: do not keep what is already copied.
            buf.drain(..at);
            at = 0;
        }
        out
    } else if let Some(n) = header("content-length") {
        let n: usize = n.parse().map_err(|_| io("bad content-length"))?;
        while buf.len() < at + n {
            if more(s, &mut buf)? == 0 {
                return Err(io("truncated HTTP body"));
            }
        }
        let b = buf[at..at + n].to_vec();
        at += n;
        b
    } else {
        // Ends with the connection.
        reusable = false;
        while more(s, &mut buf)? > 0 {}
        let b = buf[at..].to_vec();
        at = buf.len();
        b
    };
    // Bytes nobody asked for: do not guess what they are.
    reusable &= buf.len() == at;
    Ok((
        Resp {
            status,
            headers,
            body,
        },
        reusable,
    ))
}

impl ObjectStore for S3Bucket {
    fn put(&self, key: &str, bytes: &[u8], cond: PutCond) -> Result<String, ObjError> {
        validate_key(key)?;
        let mut h: Vec<(&str, String)> = Vec::new();
        match &cond {
            PutCond::None => {}
            PutCond::IfAbsent => h.push(("if-none-match", "*".into())),
            PutCond::IfMatch(e) => h.push(("if-match", format!("\"{e}\""))),
        }
        let r = self.request("PUT", &self.full_key(key), &[], &h, bytes)?;
        match r.status {
            200 => Ok(r
                .header("etag")
                .unwrap_or_default()
                .trim_matches('"')
                .to_string()),
            // 409: concurrent conditional write in flight (S3 semantics).
            412 | 409 => Err(ObjError::PreconditionFailed),
            // IfMatch on a missing key: S3 answers 404.
            404 if matches!(cond, PutCond::IfMatch(_)) => Err(ObjError::PreconditionFailed),
            _ => Err(Self::err(&r, "put")),
        }
    }
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjError> {
        validate_key(key)?;
        let r = self.request("GET", &self.full_key(key), &[], &[], &[])?;
        match r.status {
            200 => {
                let e = r
                    .header("etag")
                    .unwrap_or_default()
                    .trim_matches('"')
                    .to_string();
                Ok(Some((r.body, e)))
            }
            404 => Ok(None),
            _ => Err(Self::err(&r, "get")),
        }
    }
    fn delete(&self, key: &str) -> Result<(), ObjError> {
        validate_key(key)?;
        let r = self.request("DELETE", &self.full_key(key), &[], &[], &[])?;
        match r.status {
            200 | 204 | 404 => Ok(()),
            _ => Err(Self::err(&r, "delete")),
        }
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, ObjError> {
        let full = self.full_key(prefix);
        let full = if prefix.is_empty() && !self.prefix.is_empty() {
            format!("{}/", self.prefix)
        } else {
            full
        };
        let strip = if self.prefix.is_empty() {
            0
        } else {
            self.prefix.len() + 1
        };
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut q = vec![("list-type", "2".to_string()), ("prefix", full.clone())];
            if let Some(t) = &token {
                q.push(("continuation-token", t.clone()));
            }
            let r = self.request("GET", "", &q, &[], &[])?;
            if r.status != 200 {
                return Err(Self::err(&r, "list"));
            }
            let body = String::from_utf8_lossy(&r.body).to_string();
            for k in xml_values(&body, "Key") {
                if k.len() >= strip {
                    out.push(k[strip..].to_string());
                }
            }
            let truncated = xml_values(&body, "IsTruncated")
                .first()
                .map(|s| s == "true")
                .unwrap_or(false);
            token = xml_values(&body, "NextContinuationToken")
                .into_iter()
                .next();
            if !truncated || token.is_none() {
                break;
            }
        }
        out.sort();
        Ok(out)
    }
    fn kind(&self) -> &'static str {
        "s3"
    }
    fn durability_boundary(&self) -> &'static str {
        "put returns after the endpoint answers 200; durability is the endpoint's (MinIO single-node: its disk fsync; AWS S3: multi-AZ)"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_matches_rfc4231_case2() {
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex::encode(mac),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn civil_date_known_points() {
        assert_eq!(civil(0), (1970, 1, 1));
        assert_eq!(civil(19723), (2024, 1, 1));
        assert_eq!(civil(11016), (2000, 2, 29));
    }

    /// Feeds bytes in small pieces, as a network does.
    struct Drip<'a>(&'a [u8], usize);
    impl Read for Drip<'_> {
        fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
            let n = self.1.min(self.0.len()).min(b.len());
            b[..n].copy_from_slice(&self.0[..n]);
            self.0 = &self.0[n..];
            Ok(n)
        }
    }

    #[test]
    fn responses_end_where_they_say() {
        let cases: [(&[u8], u16, &[u8], bool); 7] = [
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello",
                200,
                b"hello",
                true,
            ),
            (b"HTTP/1.1 204 No Content\r\n\r\n", 204, b"", true),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2;x=1\r\nde\r\n0\r\nT: 1\r\n\r\n",
                200,
                b"abcde",
                true,
            ),
            (
                b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 1\r\n\r\nx",
                200,
                b"x",
                false,
            ),
            (b"HTTP/1.1 200 OK\r\n\r\nto the end", 200, b"to the end", false),
            (
                b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 412 P\r\ncontent-length: 0\r\n\r\n",
                412,
                b"",
                true,
            ),
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx?",
                200,
                b"x",
                false,
            ),
        ];
        for (raw, status, body, reusable) in cases {
            for step in [1, 3, 1000] {
                let (r, again) = read_response(&mut Drip(raw, step), false).unwrap();
                assert_eq!((r.status, &r.body[..]), (status, body));
                // Stray bytes are only seen if they arrived in time.
                if step == 1000 {
                    assert_eq!(again, reusable, "{}", String::from_utf8_lossy(raw));
                }
            }
            if raw.windows(4).any(|w| w == b"ngth" || w == b"ding") && status != 412 {
                let cut = &raw[..raw.len() - 2];
                assert!(read_response(&mut Drip(cut, 7), false).is_err() || raw.ends_with(b"?"));
            }
        }
        assert!(read_response(&mut Drip(b"HTTP/1.1 200", 4), false).is_err());
    }

    #[test]
    fn endpoints() {
        let at = |u: &str| {
            let e = Endpoint::parse(u).unwrap();
            (e.tls, e.hostport, e.host, e.port)
        };
        let is = |tls, hp: &str, h: &str, p| (tls, hp.to_string(), h.to_string(), p);
        assert_eq!(at("http://m:9000"), is(false, "m:9000", "m", 9000));
        assert_eq!(at("http://m/"), is(false, "m", "m", 80));
        assert_eq!(
            at("https://s3.x.org"),
            is(true, "s3.x.org", "s3.x.org", 443)
        );
        assert_eq!(
            at("https://[::1]:9000"),
            is(true, "[::1]:9000", "::1", 9000)
        );
        assert_eq!(at("https://[::1]"), is(true, "[::1]", "::1", 443));
        for bad in [
            "m:9000",
            "ftp://m",
            "https://",
            "https://:1",
            "https://m:x",
            "https://m/path",
            "https://user@m",
        ] {
            let e = Endpoint::parse(bad);
            assert!(matches!(e, Err(ObjError::Unsupported(_))), "{bad}");
        }
    }

    #[test]
    fn keys_are_validated() {
        assert!(validate_key("ckpt/core/a/meta").is_ok());
        assert!(validate_key("../x").is_err());
        assert!(validate_key("a//b").is_err());
        assert!(validate_key("a b").is_err());
    }
}
