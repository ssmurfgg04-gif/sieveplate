//! Open an object store from a one-line spec.
//!
//! `fs:<dir>`, `s3:<prefix>` (endpoint, bucket and keys from `SIEVE_S3_*`),
//! `s3@<host:port>/<prefix>` (another endpoint, the rest from `SIEVE_S3_*`;
//! reached the way `SIEVE_S3_ENDPOINT` is, `https://` or `http://`, unless
//! it says so itself: `s3@https://<host:port>/<prefix>`),
//! `quorum:<member>,<member>,<member>[,...]` (a [`QuorumStore`] over the
//! members; reads through a consensus round) or `quorum-fast:<member>,...`
//! (reads answered by one parallel GET when a majority agree: valid on fs,
//! MinIO and AWS S3, whose GETs are linearizable). S3 members of a quorum
//! that are down at open are opened lazily (retried on use), so a process
//! can start with a minority of backends down.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::objstore::{FsBucket, ObjError, ObjectStore, PutCond, S3Bucket, S3Config};
use crate::quorum::{QuorumConfig, QuorumStore};

/// S3 member opened on first successful use.
struct LazyS3 {
    cfg: S3Config,
    prefix: String,
    inner: Mutex<(Option<Arc<S3Bucket>>, Option<Instant>)>,
}

impl LazyS3 {
    fn bucket(&self) -> Result<Arc<S3Bucket>, ObjError> {
        let mut g = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(b) = &g.0 {
            return Ok(b.clone());
        }
        if let Some(t) = g.1 {
            if t.elapsed() < Duration::from_millis(500) {
                return Err(ObjError::Io(format!(
                    "{}: down (lazy open)",
                    self.cfg.endpoint
                )));
            }
        }
        match S3Bucket::open(self.cfg.clone(), &self.prefix) {
            Ok(b) => {
                let b = Arc::new(b);
                g.0 = Some(b.clone());
                Ok(b)
            }
            Err(e) => {
                g.1 = Some(Instant::now());
                Err(e)
            }
        }
    }
}

impl ObjectStore for LazyS3 {
    fn put(&self, key: &str, bytes: &[u8], cond: PutCond) -> Result<String, ObjError> {
        self.bucket()?.put(key, bytes, cond)
    }
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjError> {
        self.bucket()?.get(key)
    }
    fn delete(&self, key: &str) -> Result<(), ObjError> {
        self.bucket()?.delete(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, ObjError> {
        self.bucket()?.list(prefix)
    }
    fn kind(&self) -> &'static str {
        "s3"
    }
    fn durability_boundary(&self) -> &'static str {
        "see S3Bucket"
    }
}

fn s3_env() -> Result<S3Config, ObjError> {
    S3Config::from_env().ok_or_else(|| {
        ObjError::Io(
            "S3 bucket spec needs SIEVE_S3_ENDPOINT, SIEVE_S3_BUCKET, SIEVE_S3_ACCESS_KEY, \
             SIEVE_S3_SECRET_KEY"
                .into(),
        )
    })
}

/// `[scheme://]<host:port>/<prefix>` → (endpoint, prefix). Without a scheme
/// it is that of `main`, so that one `https://` there covers every bucket.
fn other_endpoint(s: &str, main: &str) -> Result<(String, String), ObjError> {
    let (scheme, rest) = match s.split_once("://") {
        Some(x) => x,
        None if main.starts_with("https://") => ("https", s),
        None => ("http", s),
    };
    let (hp, prefix) = rest
        .split_once('/')
        .ok_or_else(|| ObjError::Io("bucket spec: s3@<host:port>/<prefix>".into()))?;
    Ok((format!("{scheme}://{hp}"), prefix.to_string()))
}

fn member(spec: &str, lazy: bool) -> Result<Arc<dyn ObjectStore>, ObjError> {
    if let Some(d) = spec.strip_prefix("fs:") {
        return Ok(Arc::new(FsBucket::open(d)?));
    }
    let (cfg, prefix) = if let Some(p) = spec.strip_prefix("s3:") {
        (s3_env()?, p.to_string())
    } else if let Some(r) = spec.strip_prefix("s3@") {
        let mut c = s3_env()?;
        let p;
        (c.endpoint, p) = other_endpoint(r, &c.endpoint)?;
        (c, p)
    } else {
        return Err(ObjError::Io(format!(
            "bucket spec '{spec}' must be fs:<dir>, s3:<prefix>, s3@<host:port>/<prefix>, \
             quorum:<m>,<m>,<m> or quorum-fast:<m>,<m>,<m>"
        )));
    };
    if lazy {
        let l = LazyS3 {
            cfg,
            prefix,
            inner: Mutex::new((None, None)),
        };
        if let Err(e) = l.bucket() {
            // Not down: it cannot be used as it is set up.
            if matches!(e, ObjError::Unsupported(_)) {
                return Err(e);
            }
            eprintln!("quorum member {spec} down at open ({e}); will retry on use");
        }
        Ok(Arc::new(l))
    } else {
        Ok(Arc::new(S3Bucket::open(cfg, &prefix)?))
    }
}

/// Open the object store a spec names (see the module docs).
pub fn open_bucket_spec(spec: &str) -> Result<Arc<dyn ObjectStore>, ObjError> {
    let (ms, fast) = match (
        spec.strip_prefix("quorum:"),
        spec.strip_prefix("quorum-fast:"),
    ) {
        (Some(ms), _) => (Some(ms), false),
        (None, Some(ms)) => (Some(ms), true),
        _ => (None, false),
    };
    if let Some(ms) = ms {
        let members = ms
            .split(',')
            .map(|m| member(m.trim(), true))
            .collect::<Result<Vec<_>, _>>()?;
        let cfg = QuorumConfig {
            fast_reads: fast,
            ..Default::default()
        };
        return Ok(Arc::new(QuorumStore::with_config(members, cfg)?));
    }
    member(spec, false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn other_endpoints_keep_the_scheme() {
        let at = |s, main| other_endpoint(s, main).unwrap();
        let is = |a: &str, b: &str| (a.to_string(), b.to_string());
        assert_eq!(at("m:9/a/b", "http://x"), is("http://m:9", "a/b"));
        assert_eq!(at("m:9/a", "https://x"), is("https://m:9", "a"));
        assert_eq!(at("https://m:9/a", "http://x"), is("https://m:9", "a"));
        assert_eq!(at("http://m:9/a", "https://x"), is("http://m:9", "a"));
        assert!(other_endpoint("https://m:9", "http://x").is_err());
    }

    #[test]
    fn fs_and_bad_specs() {
        let d = std::env::temp_dir().join(format!("sp-bspec-{}", std::process::id()));
        let b = open_bucket_spec(&format!("fs:{}", d.display())).unwrap();
        b.put("k", b"v", PutCond::None).unwrap();
        assert_eq!(b.get("k").unwrap().unwrap().0, b"v");
        assert!(open_bucket_spec("ftp:x").is_err());
        assert!(open_bucket_spec("s3@nohostport").is_err());
    }
}
