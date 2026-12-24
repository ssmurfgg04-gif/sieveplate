//! Object-storage tier: a minimal bucket abstraction with conditional
//! writes, and three backends that all pass the same contract
//! (`tests/objstore_contract.rs`):
//!
//! * [`MemBucket`] — in-process compare-and-swap map (the "local CAS").
//! * [`FsBucket`]  — a directory on a local filesystem; conditional writes
//!   are serialized by an `flock` on `<root>/.bucket.lock`, so two
//!   *processes* sharing the directory get real CAS semantics.
//! * [`S3Bucket`]  — any S3-compatible endpoint (AWS, MinIO) over plain
//!   HTTP/1.1 with SigV4 signing, conditional writes via `If-None-Match: *`
//!   and `If-Match: <etag>`. No SDK dependency.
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
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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
    /// `http://host:port` (TLS endpoints are refused: no TLS client here).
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
    hostport: String,
    /// Key prefix so several test suites can share one bucket.
    prefix: String,
}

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
    pub fn open(cfg: S3Config, prefix: &str) -> Result<Self, ObjError> {
        let hostport = cfg
            .endpoint
            .strip_prefix("http://")
            .ok_or_else(|| {
                ObjError::Unsupported("only http:// endpoints (no TLS client built in)".into())
            })?
            .trim_end_matches('/')
            .to_string();
        let prefix = prefix.trim_matches('/').to_string();
        let b = Self {
            cfg,
            hostport,
            prefix,
        };
        let r = b.request("PUT", "", &[], &[], &[])?;
        if !(r.status == 200 || r.status == 409) {
            return Err(ObjError::Io(format!(
                "create bucket: HTTP {} {}",
                r.status,
                String::from_utf8_lossy(&r.body)
            )));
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
            ("host".into(), self.hostport.clone()),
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
            "authorization: {auth}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        ));
        let addr = std::net::ToSocketAddrs::to_socket_addrs(&self.hostport.as_str())?
            .next()
            .ok_or_else(|| ObjError::Io(format!("cannot resolve {}", self.hostport)))?;
        let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(2))
            .map_err(|e| ObjError::Io(format!("connect {}: {e}", self.hostport)))?;
        // Idle limit per read/write call (data that keeps flowing is never
        // cut). It was 30 s on reads and unbounded on writes: a request
        // caught by a network partition then held lease renewals and
        // orphan scans for half a minute after the network came back.
        let idle = s3_io_timeout();
        s.set_read_timeout(Some(idle))?;
        s.set_write_timeout(Some(idle))?;
        s.set_nodelay(true)?;
        s.write_all(req.as_bytes())?;
        s.write_all(body)?;
        let mut raw = Vec::new();
        s.read_to_end(&mut raw)?;
        parse_response(&raw, method == "HEAD")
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

fn parse_response(raw: &[u8], head: bool) -> Result<Resp, ObjError> {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| ObjError::Io("truncated HTTP response".into()))?;
    let head_s = String::from_utf8_lossy(&raw[..split]).to_string();
    let mut lines = head_s.split("\r\n");
    let status: u16 = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| ObjError::Io("bad status line".into()))?;
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .collect();
    let rest = &raw[split + 4..];
    let chunked = headers.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("transfer-encoding") && v.to_ascii_lowercase().contains("chunked")
    });
    let body = if head {
        Vec::new()
    } else if chunked {
        let mut out = Vec::new();
        let mut p = rest;
        loop {
            let nl = p
                .windows(2)
                .position(|w| w == b"\r\n")
                .ok_or_else(|| ObjError::Io("bad chunk".into()))?;
            let size_s = String::from_utf8_lossy(&p[..nl]).to_string();
            let size = usize::from_str_radix(size_s.split(';').next().unwrap_or("").trim(), 16)
                .map_err(|_| ObjError::Io("bad chunk size".into()))?;
            p = &p[nl + 2..];
            if size == 0 {
                break;
            }
            if p.len() < size {
                return Err(ObjError::Io("truncated chunk".into()));
            }
            out.extend_from_slice(&p[..size]);
            p = &p[(size + 2).min(p.len())..];
        }
        out
    } else {
        rest.to_vec()
    };
    Ok(Resp {
        status,
        headers,
        body,
    })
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

    #[test]
    fn keys_are_validated() {
        assert!(validate_key("ckpt/core/a/meta").is_ok());
        assert!(validate_key("../x").is_err());
        assert!(validate_key("a//b").is_err());
        assert!(validate_key("a b").is_err());
    }
}
