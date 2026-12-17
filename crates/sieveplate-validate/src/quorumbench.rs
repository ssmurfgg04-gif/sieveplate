//! Consensus-bucket measurements and bucket specs.
//!
//! Bucket spec: `fs:<dir>`, `s3:<prefix>` (endpoint from `SIEVE_S3_*`),
//! `s3@<host:port>/<prefix>` (endpoint override, credentials from
//! `SIEVE_S3_*`), or `quorum:<member>,<member>,<member>[,...]` — a
//! [`QuorumStore`] over the members. S3 members that are down at open are
//! opened lazily (retried on use), so a process can start with a minority
//! of backends down.
//!
//! * `quorum-ack <spec> <seconds> <state_bytes> <writers> <ckpt|log>` —
//!   durable-ack latency/throughput while the run lasts (the workflow
//!   `docker stop`s one MinIO mid-run), then verifies zero acked-write loss
//!   from a freshly opened bucket. Prints one `RESULT` line.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail};
use sieveplate_store::{
    CheckpointStore, FsBucket, LeaseConfig, ObjError, ObjectStore, PutCond, QuorumLog, QuorumStore,
    S3Bucket, S3Config,
};

use crate::pct;

/// S3 member opened on first successful use.
struct LazyS3 {
    cfg: S3Config,
    prefix: String,
    inner: Mutex<(Option<Arc<S3Bucket>>, Option<Instant>)>,
}

impl LazyS3 {
    fn get(&self) -> Result<Arc<S3Bucket>, ObjError> {
        let mut g = self.inner.lock().unwrap();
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
        self.get()?.put(key, bytes, cond)
    }
    fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjError> {
        LazyS3::get(self)?.get(key)
    }
    fn delete(&self, key: &str) -> Result<(), ObjError> {
        self.get()?.delete(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>, ObjError> {
        self.get()?.list(prefix)
    }
    fn kind(&self) -> &'static str {
        "s3"
    }
    fn durability_boundary(&self) -> &'static str {
        "see S3Bucket"
    }
}

fn s3_cfg() -> anyhow::Result<S3Config> {
    S3Config::from_env().ok_or_else(|| anyhow!("SIEVE_S3_* not set"))
}

fn member(spec: &str, lazy: bool) -> anyhow::Result<Arc<dyn ObjectStore>> {
    if let Some(d) = spec.strip_prefix("fs:") {
        return Ok(Arc::new(FsBucket::open(d)?));
    }
    let (cfg, prefix) = if let Some(p) = spec.strip_prefix("s3:") {
        (s3_cfg()?, p.to_string())
    } else if let Some(r) = spec.strip_prefix("s3@") {
        let (hp, p) = r
            .split_once('/')
            .ok_or_else(|| anyhow!("s3@<host:port>/<prefix>"))?;
        let mut c = s3_cfg()?;
        c.endpoint = format!("http://{hp}");
        (c, p.to_string())
    } else {
        bail!("bucket spec must be fs:<dir>, s3:<prefix>, s3@<host:port>/<prefix> or quorum:<m>,<m>,<m>");
    };
    if lazy {
        let l = LazyS3 {
            cfg,
            prefix,
            inner: Mutex::new((None, None)),
        };
        if let Err(e) = l.get() {
            eprintln!("quorum member {spec} down at open ({e}); will retry on use");
        }
        Ok(Arc::new(l))
    } else {
        Ok(Arc::new(S3Bucket::open(cfg, &prefix)?))
    }
}

/// `quorum:<m>,<m>,<m>` reads through a consensus round;
/// `quorum-fast:<m>,...` answers reads from one parallel GET when a majority
/// agree (`QuorumConfig::fast_reads`; valid on MinIO and S3, whose GETs are
/// linearizable).
pub fn open_spec(spec: &str) -> anyhow::Result<Arc<dyn ObjectStore>> {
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
            .collect::<anyhow::Result<Vec<_>>>()?;
        let cfg = sieveplate_store::quorum::QuorumConfig {
            fast_reads: fast,
            ..Default::default()
        };
        return Ok(Arc::new(QuorumStore::with_config(members, cfg)?));
    }
    member(spec, false)
}

/// (writer, log index, seq, completion time s, latency us).
type Ack = (usize, u64, u64, f64, f64);

pub fn ack_bench(a: &[String]) -> anyhow::Result<()> {
    let spec = a
        .first()
        .ok_or_else(|| anyhow!("quorum-ack <spec> <seconds> <bytes> <writers> <ckpt|log>"))?
        .clone();
    let secs: u64 = a.get(1).and_then(|s| s.parse().ok()).unwrap_or(20);
    let state: usize = a.get(2).and_then(|s| s.parse().ok()).unwrap_or(4096);
    let writers: usize = a.get(3).and_then(|s| s.parse().ok()).unwrap_or(4);
    let mode = a.get(4).cloned().unwrap_or_else(|| "ckpt".into());
    let bucket = open_spec(&spec)?;
    let tag = sieveplate_store::fencing::wall_ms();
    let start = Instant::now();
    let end = start + Duration::from_secs(secs);
    // (writer, id-or-index, seq, completion time s, latency us)
    let acks: Arc<Mutex<Vec<Ack>>> = Arc::default();
    let errors: Arc<Mutex<Vec<(f64, String)>>> = Arc::default();
    let payload = move |w: usize, seq: u64| -> Vec<u8> {
        let mut v = format!("w{w}-s{seq}-").into_bytes();
        v.extend(crate::blob(seq * 131 + w as u64, state));
        v
    };
    match mode.as_str() {
        "ckpt" => {
            let ck = Arc::new(CheckpointStore::new(bucket.clone()));
            let hs: Vec<_> = (0..writers)
                .map(|w| {
                    let (ck, acks, errors) = (ck.clone(), acks.clone(), errors.clone());
                    std::thread::spawn(move || {
                        let id = format!("qb{tag}/w{w}");
                        let mut seq = 0u64;
                        while Instant::now() < end {
                            seq += 1;
                            let t = Instant::now();
                            match ck.put(&id, 1, &payload(w, seq)) {
                                Ok(_) => acks.lock().unwrap().push((
                                    w,
                                    0,
                                    seq,
                                    start.elapsed().as_secs_f64(),
                                    t.elapsed().as_secs_f64() * 1e6,
                                )),
                                Err(e) => {
                                    errors
                                        .lock()
                                        .unwrap()
                                        .push((start.elapsed().as_secs_f64(), e.to_string()));
                                    std::thread::sleep(Duration::from_millis(20));
                                }
                            }
                        }
                    })
                })
                .collect();
            for h in hs {
                h.join().map_err(|_| anyhow!("writer panicked"))?;
            }
        }
        "log" => {
            let lease = LeaseConfig {
                ttl: Duration::from_secs(5),
                loss_hold: Duration::from_millis(500),
                safety_margin: Duration::from_millis(250),
            };
            let log = QuorumLog::new(bucket.clone(), &format!("qb{tag}"), "bench", lease);
            let mut l = log.elect(Duration::from_secs(10))?;
            let mut seq = 0u64;
            let mut last_renew = Instant::now();
            while Instant::now() < end {
                seq += 1;
                if last_renew.elapsed() > Duration::from_secs(1) {
                    if let Err(e) = log.renew(&mut l) {
                        errors
                            .lock()
                            .unwrap()
                            .push((start.elapsed().as_secs_f64(), e.to_string()));
                    }
                    last_renew = Instant::now();
                }
                let t = Instant::now();
                match log.append(&mut l, &payload(0, seq)) {
                    Ok(idx) => acks.lock().unwrap().push((
                        0,
                        idx,
                        seq,
                        start.elapsed().as_secs_f64(),
                        t.elapsed().as_secs_f64() * 1e6,
                    )),
                    Err(e) => {
                        errors
                            .lock()
                            .unwrap()
                            .push((start.elapsed().as_secs_f64(), e.to_string()));
                        std::thread::sleep(Duration::from_millis(20));
                        let _ = log.reestablish(&mut l);
                    }
                }
            }
        }
        m => bail!("mode must be ckpt or log, got {m}"),
    }
    let elapsed = start.elapsed().as_secs_f64();
    let acks = acks.lock().unwrap().clone();
    let errors = errors.lock().unwrap().clone();

    // Verify from a freshly opened bucket (new proposer, empty caches).
    let fresh = open_spec(&spec)?;
    let mut lost = Vec::new();
    match mode.as_str() {
        "ckpt" => {
            let ck = CheckpointStore::new(fresh);
            for w in 0..writers {
                let Some(last) = acks.iter().filter(|x| x.0 == w).map(|x| x.2).max() else {
                    continue;
                };
                let got = ck.get(&format!("qb{tag}/w{w}"))?;
                // The newest acked write, or a later one whose ack was lost
                // to an error (outcome unknown) — never anything older.
                let ok = got
                    .as_ref()
                    .map(|(_, _, b)| {
                        let s = String::from_utf8_lossy(&b[..b.len().min(40)]).to_string();
                        let seq: u64 = s
                            .split('-')
                            .nth(1)
                            .and_then(|x| x.strip_prefix('s'))
                            .and_then(|x| x.parse().ok())
                            .unwrap_or(0);
                        seq > last || *b == payload(w, last)
                    })
                    .unwrap_or(false);
                if !ok {
                    lost.push(format!("writer {w}: last acked seq {last} not found"));
                }
            }
        }
        _ => {
            let log = QuorumLog::new(fresh, &format!("qb{tag}"), "verify", LeaseConfig::default());
            let entries = log.entries()?;
            for (_, idx, seq, _, _) in &acks {
                match entries.get(*idx as usize) {
                    Some((_, e)) if e.data == payload(0, *seq) => {}
                    _ => lost.push(format!("index {idx} (seq {seq}) lost")),
                }
            }
        }
    }
    let mut lat: Vec<f64> = acks.iter().map(|x| x.4).collect();
    let mut times: Vec<f64> = acks.iter().map(|x| x.3).collect();
    times.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let max_gap_ms = times
        .windows(2)
        .map(|w| (w[1] - w[0]) * 1e3)
        .fold(0.0, f64::max);
    let mut per_s = vec![0u64; secs as usize + 1];
    for t in &times {
        let i = (*t as usize).min(per_s.len() - 1);
        per_s[i] += 1;
    }
    let first_err = errors.first().map(|e| e.1.clone());
    println!(
        "RESULT {}",
        serde_json::json!({
            "bench": "quorum-ack", "mode": mode, "backend": bucket.kind(),
            "seconds": elapsed, "writers": writers, "state_bytes": state,
            "acks": acks.len(), "ack_per_s": acks.len() as f64 / elapsed,
            "ack_p50_ms": pct(&mut lat.clone(), 0.50) / 1e3,
            "ack_p95_ms": pct(&mut lat.clone(), 0.95) / 1e3,
            "ack_p99_ms": pct(&mut lat.clone(), 0.99) / 1e3,
            "ack_max_ms": pct(&mut lat, 1.0) / 1e3,
            "max_gap_between_acks_ms": max_gap_ms,
            "acks_per_second_timeline": per_s,
            "errors": errors.len(), "first_error": first_err,
            "lost": lost.len(), "zero_loss": lost.is_empty(),
        })
    );
    if !lost.is_empty() {
        bail!("ACKED WRITES LOST: {lost:?}");
    }
    Ok(())
}
