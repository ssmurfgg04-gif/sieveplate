//! YCSB-style core workloads A/B/C/F against Sieveplate's `builtin:kv` cell.
//!
//! Native Rust driver (not the Java YCSB client), reproducing the core
//! workload definitions from brianfrankcooper/YCSB `workloads/workload{a,b,c,f}`:
//!
//! | workload | mix                                  | request distribution |
//! |----------|--------------------------------------|----------------------|
//! | A        | 50% read / 50% update                | zipfian              |
//! | B        | 95% read / 5% update                 | zipfian              |
//! | C        | 100% read                            | zipfian              |
//! | F        | 50% read / 50% read-modify-write     | zipfian              |
//!
//! Records follow YCSB defaults: `recordcount=1000`, `fieldcount=10`,
//! `fieldlength=100`, `readallfields=true` (a read returns all 10 fields),
//! `writeallfields=false` (an update writes one field). Keys are
//! `user<fnv64(i)>`; each field is stored as its own KV entry
//! `user…/fieldN`, a read is a prefix `scan` returning the 10 fields.
//! Zipfian constant 0.99 (YCSB `ZipfianGenerator`), scrambled with FNV-64
//! like YCSB's `ScrambledZipfianGenerator` (over `recordcount` items rather
//! than YCSB's 10^10 item space — same skew shape, no collisions folding).
//! A read-modify-write's latency is read + write, as YCSB records it.
//!
//! Layouts: `single` = one KV cell holding all 1000 records (every turn
//! snapshots the whole ~1 MB map — the honest worst case of the
//! snapshot-per-turn design), `shardN` = N KV cells, record → cell by hash.

use crate::pct;
use sieveplate_core::Port;
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn fnv64(mut v: u64) -> u64 {
    let mut h: u64 = 0xCBF2_9CE4_8422_2325;
    for _ in 0..8 {
        h ^= v & 0xff;
        h = h.wrapping_mul(0x0000_0100_0000_01B3);
        v >>= 8;
    }
    h
}

pub struct Zipf {
    n: u64,
    theta: f64,
    alpha: f64,
    zetan: f64,
    eta: f64,
}

impl Zipf {
    pub fn new(n: u64, theta: f64) -> Self {
        let zeta = |m: u64| (1..=m).map(|i| 1.0 / (i as f64).powf(theta)).sum::<f64>();
        let zetan = zeta(n);
        let zeta2 = zeta(2);
        let alpha = 1.0 / (1.0 - theta);
        let eta = (1.0 - (2.0 / n as f64).powf(1.0 - theta)) / (1.0 - zeta2 / zetan);
        Zipf {
            n,
            theta,
            alpha,
            zetan,
            eta,
        }
    }
    /// YCSB ZipfianGenerator.nextLong, u in [0,1).
    pub fn next(&self, u: f64) -> u64 {
        let uz = u * self.zetan;
        if uz < 1.0 {
            return 0;
        }
        if uz < 1.0 + 0.5f64.powf(self.theta) {
            return 1;
        }
        ((self.n as f64) * (self.eta * u - self.eta + 1.0).powf(self.alpha)) as u64 % self.n
    }
    pub fn scrambled(&self, u: f64) -> u64 {
        fnv64(self.next(u)) % self.n
    }
}

struct Rng(u64);
impl Rng {
    fn f(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn val(seed: u64) -> String {
    let b = crate::blob(seed, 50);
    b.iter().map(|x| format!("{x:02x}")).collect()
}

const FIELDS: u64 = 10;

#[derive(Clone)]
struct Kv {
    host: Arc<Host>,
    cells: Vec<Port>,
}

impl Kv {
    fn cell(&self, rec: u64) -> Port {
        self.cells[(fnv64(rec ^ 0x5bd1_e995) % self.cells.len() as u64) as usize].clone()
    }
    async fn read(&self, rec: u64) -> anyhow::Result<()> {
        let p = serde_json::to_vec(
            &serde_json::json!({"prefix": format!("user{}/", fnv64(rec)), "limit": FIELDS}),
        )?;
        let r = self
            .host
            .fabric
            .call(self.cell(rec), "scan", p, Duration::from_secs(120))
            .await?;
        let v: Vec<(String, String)> = serde_json::from_slice(&r)?;
        anyhow::ensure!(
            v.len() == FIELDS as usize,
            "read returned {} fields",
            v.len()
        );
        Ok(())
    }
    async fn update(&self, rec: u64, field: u64, seed: u64) -> anyhow::Result<()> {
        let p = serde_json::to_vec(
            &serde_json::json!({"k": format!("user{}/field{field}", fnv64(rec)), "v": val(seed)}),
        )?;
        self.host
            .fabric
            .call(self.cell(rec), "put", p, Duration::from_secs(120))
            .await?;
        Ok(())
    }
}

fn flag<T: std::str::FromStr>(a: &[String], name: &str, d: T) -> T {
    a.iter()
        .position(|x| x == name)
        .and_then(|i| a.get(i + 1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(d)
}

/// ycsb <dir> [--records 1000] [--ops 10000] [--durable-ops 2000]
///      [--layouts single,shard64] [--workloads a,b,c,f]
pub fn run(a: &[String]) -> anyhow::Result<()> {
    let dir = std::path::PathBuf::from(a.first().cloned().unwrap_or_else(|| "/tmp".into()));
    let records: u64 = flag(a, "--records", 1000);
    let ops: u64 = flag(a, "--ops", 10_000);
    let dops: u64 = flag(a, "--durable-ops", 2_000);
    let layouts: String = flag(a, "--layouts", "single,shard64".to_string());
    let workloads: String = flag(a, "--workloads", "a,b,c,f".to_string());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        for layout in layouts.split(',') {
            let shards: usize = if layout == "single" {
                1
            } else {
                layout.trim_start_matches("shard").parse()?
            };
            for durable in [false, true] {
                let root = dir.join(format!("ycsb-{layout}-{durable}"));
                let _ = std::fs::remove_dir_all(&root);
                let host = Arc::new(Host::start(
                    HostConfig {
                        host: "y".into(),
                        vats: vec!["core".into()],
                        mailbox_capacity: 4096,
                        worker_exe: None,
                        drain_on_shutdown: true,
                        max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
                    },
                    &root,
                )?);
                let mut cells = Vec::new();
                for s in 0..shards {
                    let name = format!("kv{s}");
                    host.create_cell(&CellSpec {
                        name: name.clone(),
                        vat: "core".into(),
                        template: "builtin:kv".into(),
                        caps: vec![],
                        sleep_after_ms: None,
                        persist_on_turn: durable,
                        max_restarts: 0,
                        isolation: Isolation::Thread,
                        sandbox: Default::default(),
                        audit: Default::default(),
                    })
                    .await?;
                    cells.push(Port::new("y", "core", &name));
                }
                let kv = Kv { host: host.clone(), cells };
                // Load phase (untimed): every record, all fields.
                let lt = Instant::now();
                let par = 16usize;
                let mut js = tokio::task::JoinSet::new();
                for c in 0..par {
                    let kv = kv.clone();
                    js.spawn(async move {
                        let mut r = c as u64;
                        while r < records {
                            for f in 0..FIELDS {
                                kv.update(r, f, r * FIELDS + f).await?;
                            }
                            r += par as u64;
                        }
                        Ok::<(), anyhow::Error>(())
                    });
                }
                while let Some(r) = js.join_next().await {
                    r??;
                }
                let load_s = lt.elapsed().as_secs_f64();
                eprintln!("ycsb {layout} durable={durable}: loaded {records} records in {load_s:.1}s");
                let clients: usize = if shards == 1 { 1 } else { 16 };
                let n = if durable { dops } else { ops };
                for w in workloads.split(',') {
                    let (read_p, rmw) = match w {
                        "a" => (0.5, false),
                        "b" => (0.95, false),
                        "c" => (1.0, false),
                        "f" => (0.5, true),
                        x => anyhow::bail!("unknown workload {x}"),
                    };
                    let zipf = Arc::new(Zipf::new(records, 0.99));
                    // warmup: 10% of ops, untimed
                    let mut js = tokio::task::JoinSet::new();
                    let t0 = Instant::now();
                    for c in 0..clients {
                        let (kv, zipf) = (kv.clone(), zipf.clone());
                        let per = n / clients as u64;
                        let warm = (per / 10).max(1);
                        js.spawn(async move {
                            let mut rng = Rng(0x2545_F491_4F6C_DD1D ^ ((c as u64 + 1) * 7919));
                            let mut lat_r = Vec::new();
                            let mut lat_w = Vec::new();
                            let mut first = None;
                            for i in 0..warm + per {
                                if i == warm {
                                    first = Some(Instant::now());
                                }
                                let rec = zipf.scrambled(rng.f());
                                let is_read = rng.f() < read_p;
                                let field = (rng.f() * FIELDS as f64) as u64 % FIELDS;
                                let st = Instant::now();
                                if is_read {
                                    kv.read(rec).await?;
                                } else {
                                    if rmw {
                                        kv.read(rec).await?;
                                    }
                                    kv.update(rec, field, i * 31 + c as u64).await?;
                                }
                                let us = st.elapsed().as_secs_f64() * 1e6;
                                if i >= warm {
                                    if is_read {
                                        lat_r.push(us)
                                    } else {
                                        lat_w.push(us)
                                    }
                                }
                            }
                            let el = first.map(|f| f.elapsed().as_secs_f64()).unwrap_or(0.0);
                            Ok::<_, anyhow::Error>((lat_r, lat_w, el))
                        });
                    }
                    let (mut all, mut rs, mut ws) = (Vec::new(), Vec::new(), Vec::new());
                    let mut max_el: f64 = 0.0;
                    while let Some(r) = js.join_next().await {
                        let (r, w, el) = r??;
                        all.extend_from_slice(&r);
                        all.extend_from_slice(&w);
                        rs.extend(r);
                        ws.extend(w);
                        max_el = max_el.max(el);
                    }
                    let _ = t0;
                    let total = all.len();
                    println!(
                        "RESULT {}",
                        serde_json::json!({"suite":"ycsb","workload":w.to_uppercase(),"layout":layout,
                        "cells":shards,"persist_on_turn":durable,"clients":clients,"records":records,
                        "fieldcount":FIELDS,"fieldlength":100,"ops":total,"zipf_theta":0.99,
                        "ops_s":(total as f64/max_el).round(),
                        "p50_us":pct(&mut all,0.5),"p95_us":pct(&mut all,0.95),"p99_us":pct(&mut all,0.99),
                        "read_p50_us":pct(&mut rs,0.5),"read_p99_us":pct(&mut rs,0.99),
                        "write_p50_us":pct(&mut ws,0.5),"write_p99_us":pct(&mut ws,0.99),
                        "write_kind": if rmw {"read-modify-write"} else {"update"},
                        "load_s":load_s})
                    );
                }
                drop(kv);
                if let Ok(h) = Arc::try_unwrap(host) {
                    h.shutdown().await;
                }
                let _ = std::fs::remove_dir_all(&root);
            }
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn zipf_is_skewed_and_in_range() {
        let z = Zipf::new(1000, 0.99);
        let mut rng = Rng(42);
        let mut hits = vec![0u32; 1000];
        for _ in 0..100_000 {
            let k = z.next(rng.f());
            assert!(k < 1000);
            hits[k as usize] += 1;
        }
        // item 0 is the hottest, and the top 10% of items take most traffic
        assert!(hits[0] > hits[10] && hits[0] > 5_000);
        let top: u32 = hits[..100].iter().sum();
        assert!(top > 50_000, "top-100 share {top}");
    }
}
