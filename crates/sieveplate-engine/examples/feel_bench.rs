//! The waits a user of sieveplate feels: saving a cell with a lot of state,
//! passing one message on in a cluster, and coming back after a crash.
//! Uses only the public API of older trees, so the same file builds against
//! them (`feel-ab.yml` does that).
//!
//! `feel_bench <case> <dir> ...`, one `RESULT {json}` line per number:
//!
//! * `process <dir> <sieve program>`: kv cell in a process, by state size
//! * `wasm <dir> <replay-kit.wasm>`: WebAssembly cell with 1 MiB of state
//! * `cluster <dir> [bucket spec]`: kv cell of a cluster node, by state size
//! * `chain <dir> <bucket ms>`: one message through five cells of a cluster
//! * `takeover <dir> <claim ms> <hold ms> <scan ms>`: a node dies
//! * `restart <dir> <cells>`: this process is killed and starts again

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use sieveplate_core::{BoxedCell, Cell, CellError, CellFactory, Envelope, Port, TurnCtx};
use sieveplate_engine::{CapSpec, CellSpec, ClusterNode, Host, HostConfig, Isolation, PeerCarrier};
use sieveplate_store::{FaultyBucket, FsBucket, LeaseConfig, MemBucket, ObjectStore};

/// Counts, and passes a message on to whatever it holds a capability for.
/// Its state is the count and some ballast.
struct Hop(u64, Vec<u8>);

#[async_trait::async_trait]
impl Cell for Hop {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        if env.kind != "get" {
            self.0 += 1;
            for (_, c) in ctx.capabilities() {
                ctx.send(&c.target.to_path(), "msg", vec![7; 64])?;
            }
        }
        ctx.set_reply(self.0.to_le_bytes().to_vec());
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok([&self.0.to_le_bytes()[..], &self.1].concat())
    }
    fn restore(&mut self, d: &[u8]) -> Result<(), CellError> {
        self.0 = u64::from_le_bytes(d[..8].try_into().unwrap());
        self.1 = d[8..].to_vec();
        Ok(())
    }
}

struct Make;
impl CellFactory for Make {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::new(Hop(0, vec![3; 492])))
    }
    fn descriptor(&self) -> String {
        "hop/v1".into()
    }
}

fn host(name: &str, dir: &Path, worker: Option<PathBuf>) -> Host {
    let h = Host::start(
        HostConfig {
            host: name.into(),
            vats: vec!["v0".into(), "v1".into(), "v2".into(), "v3".into()],
            mailbox_capacity: 4096,
            worker_exe: worker,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: 65_536,
        },
        dir,
    )
    .unwrap();
    h.registry.register("hop", Arc::new(Make));
    h
}

fn spec(vat: &str, name: &str, template: &str, to: &[String], isolation: Isolation) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: vat.into(),
        template: template.into(),
        caps: to
            .iter()
            .map(|to| CapSpec {
                to: to.clone(),
                rights: vec!["send".into()],
            })
            .collect(),
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn count(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

fn put(k: &str, v: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({"k": k, "v": v})).unwrap()
}

/// Text that is different for every `seed` and does not repeat.
fn text(len: usize, seed: usize) -> String {
    let mut x = (seed as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let next = |_| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        char::from(b'a' + (x >> 32) as u8 % 26)
    };
    (0..len).map(next).collect()
}

/// Median, 99th percentile and rate of the given waits.
fn report(case: &str, state: usize, mut us: Vec<f64>) {
    let sum: f64 = us.iter().sum();
    us.sort_by(f64::total_cmp);
    let at = |p: f64| us[((us.len() - 1) as f64 * p) as usize];
    println!(
        "RESULT {}",
        serde_json::json!({
            "case": case, "state": state, "n": us.len(),
            "p50_ms": (at(0.5) / 10.0).round() / 100.0,
            "p99_ms": (at(0.99) / 10.0).round() / 100.0,
            "per_s": (us.len() as f64 / sum * 1e6).round(),
        })
    );
}

const SIZES: [usize; 4] = [1 << 10, 100 << 10, 1 << 20, 10 << 20];

/// One small write at a time, for up to four seconds.
async fn writes<F: std::future::Future<Output = ()>>(mut one: impl FnMut(usize) -> F) -> Vec<f64> {
    let (t0, mut us) = (Instant::now(), Vec::new());
    while us.len() < 1000 && (us.len() < 20 || t0.elapsed() < Duration::from_secs(4)) {
        let t = Instant::now();
        one(us.len()).await;
        us.push(t.elapsed().as_secs_f64() * 1e6);
    }
    us
}

const LONG: Duration = Duration::from_secs(120);

async fn process(dir: &Path, sieve: PathBuf) {
    for size in SIZES {
        let h = host("a", &dir.join(format!("p{size}")), Some(sieve.clone()));
        let s = spec("v0", "kv", "builtin:kv", &[], Isolation::Process);
        h.create_cell(&s).await.unwrap();
        let call = |p: Vec<u8>| {
            let f = h.fabric.clone();
            async move {
                f.call(Port::new("a", "v0", "kv"), "put", p, LONG)
                    .await
                    .unwrap();
            }
        };
        for i in 0..100 {
            call(put(&format!("fill{i:03}"), &text(size / 100, i))).await;
        }
        // (The reply of a process cell that sends nothing may come before
        // its state is saved; the ping after it is answered in order.)
        let us = writes(|i| {
            let (c, h) = (call(put(&format!("hot{}", i % 8), &text(100, i))), &h);
            async move {
                c.await;
                h.procs.wake(&h.fabric, "v0", "kv").await.unwrap();
            }
        })
        .await;
        report("process", size, us);
        let t0 = Instant::now();
        let mut js = tokio::task::JoinSet::new();
        let n = if size > 1 << 20 { 100 } else { 1000 };
        for i in 0..n {
            js.spawn(call(put(&format!("hot{}", i % 8), &text(100, i))));
        }
        while let Some(r) = js.join_next().await {
            r.unwrap();
        }
        h.procs.wake(&h.fabric, "v0", "kv").await.unwrap();
        let each = t0.elapsed().as_secs_f64() * 1e6 / n as f64;
        report("process-burst", size, vec![each; n]);
        h.shutdown().await;
    }
}

#[cfg(feature = "wasm")]
async fn wasm(dir: &Path, kit: &Path) {
    let h = host("a", dir, None);
    std::fs::create_dir_all(dir.join("modules")).unwrap();
    std::fs::copy(kit, dir.join("modules/kit.wasm")).unwrap();
    for (cell, kind) in [("small", "add"), ("big", "kvput")] {
        let s = spec("v0", cell, "wasm:kit.wasm", &[], Isolation::Wasm);
        h.create_cell(&s).await.unwrap();
        let us = writes(|i| {
            let mut p = ((i * 37 % 1000) as u32).to_le_bytes().to_vec();
            p.extend(text(64, i).into_bytes());
            let f = h.fabric.clone();
            async move {
                f.call(Port::new("a", "v0", cell), kind, p, LONG)
                    .await
                    .unwrap();
            }
        })
        .await;
        report("wasm", if cell == "big" { 1 << 20 } else { 8 }, us);
    }
}

fn claims(ttl_ms: u64) -> LeaseConfig {
    LeaseConfig {
        ttl: Duration::from_millis(ttl_ms),
        loss_hold: Duration::from_millis(ttl_ms),
        safety_margin: Duration::from_millis(ttl_ms / 20),
    }
}

async fn cluster(dir: &Path, bucket: Option<&str>) {
    let b: Arc<dyn ObjectStore> = match bucket {
        Some(s) => sieveplate_store::open_bucket_spec(s).unwrap(),
        None => Arc::new(FsBucket::open(dir.join("bucket")).unwrap()),
    };
    let n = Arc::new(ClusterNode::new(
        Arc::new(host("a", &dir.join("node"), None)),
        b,
        claims(5000),
    ));
    n.start_renewal();
    for size in SIZES {
        // Eight cells of this size, written to one at a time, then together.
        for c in 0..8 {
            let name = format!("kv{size}-{c}");
            let s = spec("v0", &name, "builtin:kv", &[], Isolation::Thread);
            n.create(&s).await.unwrap();
            for i in 0..100 {
                n.call(
                    "v0",
                    &name,
                    "put",
                    put(&format!("fill{i:03}"), &text(size / 100, i)),
                )
                .await
                .unwrap();
            }
            n.call_durable("v0", &name, "put", put("a", "b"))
                .await
                .unwrap();
        }
        let node = n.clone();
        let one = move |c: usize, i: usize| {
            let (n, p) = (node.clone(), put(&format!("hot{}", i % 8), &text(100, i)));
            async move {
                n.call_durable("v0", &format!("kv{size}-{c}"), "put", p)
                    .await
                    .unwrap();
            }
        };
        report("cluster", size, writes(|i| one(0, i)).await);
        let t0 = Instant::now();
        let mut js = tokio::task::JoinSet::new();
        for w in 0..32 {
            let one = one.clone();
            js.spawn(async move {
                let mut n = 0u64;
                while t0.elapsed() < Duration::from_secs(4) {
                    one(w % 8, n as usize).await;
                    n += 1;
                }
                n
            });
        }
        let mut done = 0;
        while let Some(r) = js.join_next().await {
            done += r.unwrap();
        }
        let each = t0.elapsed().as_secs_f64() * 1e6 / done as f64;
        report("cluster-32-writers", size, vec![each; done as usize]);
    }
    n.leave().await;
}

/// Nodes of one process that hand each other messages directly.
#[derive(Default)]
struct Net(Mutex<HashMap<String, Weak<ClusterNode>>>);

#[async_trait::async_trait]
impl PeerCarrier for Net {
    async fn carry(&self, url: &str, body: Vec<u8>) -> Result<Vec<u8>, String> {
        let node = self.0.lock().unwrap().get(url).and_then(Weak::upgrade);
        let node = node.ok_or("connection refused")?;
        node.take_mail(&body).await.ok_or("403".into())
    }
}

async fn nodes(
    dir: &Path,
    b: &Arc<dyn ObjectStore>,
    n: usize,
    ttl_ms: u64,
) -> Vec<Arc<ClusterNode>> {
    let net = Arc::new(Net::default());
    let mut out = Vec::new();
    for i in 0..n {
        let name = format!("n{i}");
        let h = Arc::new(host(&name, &dir.join(&name), None));
        let node = Arc::new(ClusterNode::new(h, b.clone(), claims(ttl_ms)));
        node.start_renewal();
        node.start_failover("", Duration::from_millis(ttl_ms / 20), 16);
        net.0
            .lock()
            .unwrap()
            .insert(name.clone(), Arc::downgrade(&node));
        node.serve_peers(&name, net.clone()).await.unwrap();
        out.push(node);
    }
    out
}

/// A call to the first of five cells, each of which passes it on to the
/// next: until the last one has it.
async fn chain(dir: &Path, delay: u64) {
    for (case, count_nodes) in [("chain-one-node", 1), ("chain-three-nodes", 3)] {
        let slow = Arc::new(FaultyBucket::new(Arc::new(MemBucket::new()), 5));
        let b: Arc<dyn ObjectStore> = slow.clone();
        let ns = nodes(&dir.join(case), &b, count_nodes, 5000).await;
        for i in 0..5 {
            let to: Vec<String> = (i < 4)
                .then(|| format!("v0/c{}", i + 1))
                .into_iter()
                .collect();
            let s = spec("v0", &format!("c{i}"), "hop", &to, Isolation::Thread);
            ns[i % count_nodes].create(&s).await.unwrap();
        }
        slow.set_delay(Duration::from_millis(delay));
        let last = &ns[4 % count_nodes];
        let (mut first, mut end) = (Vec::new(), Vec::new());
        for i in 1..=60u64 {
            let t = Instant::now();
            ns[0].call_durable("v0", "c0", "go", vec![]).await.unwrap();
            first.push(t.elapsed().as_secs_f64() * 1e6);
            while count(&last.call("v0", "c4", "get", vec![]).await.unwrap()) < i {
                tokio::time::sleep(Duration::from_micros(100)).await;
            }
            end.push(t.elapsed().as_secs_f64() * 1e6);
            if i % 2 == 0 {
                // Half of them find the cluster at rest.
                tokio::time::sleep(Duration::from_millis(60)).await;
            }
        }
        report(&format!("{case}: first answer"), delay as usize, first);
        report(&format!("{case}: last cell has it"), delay as usize, end);
        for n in ns {
            n.crash().await;
        }
    }
}

/// Three nodes set up as `sieve run` does it; one dies.
async fn takeover(dir: &Path, claim: u64, hold: u64, scan: u64) {
    let mut us = Vec::new();
    for trial in 0..5 {
        let b: Arc<dyn ObjectStore> = Arc::new(MemBucket::new());
        let (ttl, loss_hold) = (Duration::from_millis(claim), Duration::from_millis(hold));
        let mut ns = Vec::new();
        for i in 0..3 {
            let h = Arc::new(host(
                &format!("n{i}"),
                &dir.join(format!("{trial}-{i}")),
                None,
            ));
            let safety_margin = ttl / 10;
            let cfg = LeaseConfig {
                ttl,
                loss_hold,
                safety_margin,
            };
            let n = Arc::new(ClusterNode::new(h, b.clone(), cfg));
            n.start_renewal();
            n.start_failover("", Duration::from_millis(scan), 16);
            ns.push(n);
        }
        for i in 0..16 {
            let s = spec("v0", &format!("c{i}"), "hop", &[], Isolation::Thread);
            ns[0].create(&s).await.unwrap();
            ns[0]
                .call_durable("v0", &s.name, "go", vec![])
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(1700 * (trial + 1) % 5000 + 5000)).await;
        ns[0].crash().await;
        let t = Instant::now();
        for i in 0..16 {
            while !ns[1..].iter().any(|n| n.serves("v0", &format!("c{i}"))) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        us.push(t.elapsed().as_secs_f64() * 1e6);
        for n in ns {
            n.crash().await;
        }
    }
    report("takeover", 16, us);
}

fn cell_name(i: usize) -> (String, String) {
    (format!("v{}", i % 4), format!("cell{i}"))
}

async fn restart(dir: &Path, cells: usize) {
    if std::env::var_os("FEEL_BUILD").is_some() {
        let h = Arc::new(host("a", dir, None));
        let mut js = tokio::task::JoinSet::new();
        for w in 0..256 {
            let h = h.clone();
            js.spawn(async move {
                for i in (w..cells).step_by(256) {
                    let (vat, name) = cell_name(i);
                    let to = vec![format!("a/v0/cell{}", (i + 1) % cells), "a/v1/x".into()];
                    let mut s = spec(&vat, &name, "hop", &to, Isolation::Thread);
                    s.sleep_after_ms = Some(500);
                    h.create_cell(&s).await.unwrap();
                    // Not "go": that would send.
                    for _ in 0..3 {
                        h.fabric
                            .call(Port::new("a", &vat, &name), "get", vec![], LONG)
                            .await
                            .unwrap();
                    }
                }
            });
        }
        while let Some(r) = js.join_next().await {
            r.unwrap();
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        // As `kill -9` would.
        let _ = std::process::Command::new("kill")
            .args(["-9", &std::process::id().to_string()])
            .status();
        std::thread::sleep(LONG);
    }
    let me = std::env::current_exe().unwrap();
    let st = std::process::Command::new(me)
        .args(["restart", dir.to_str().unwrap(), &cells.to_string()])
        .env("FEEL_BUILD", "1")
        .status()
        .unwrap();
    assert!(!st.success());
    for round in 0..3 {
        let t = Instant::now();
        let h = host("a", dir, None);
        let start = t.elapsed();
        let rep = h.recover_cells().await.unwrap();
        let ready = t.elapsed();
        assert_eq!(
            rep.recovered.len() + rep.fresh.len(),
            cells,
            "{:?}",
            rep.failed.first()
        );
        for i in (0..cells).step_by(cells / 100) {
            let (vat, name) = cell_name(i);
            h.fabric
                .call(Port::new("a", &vat, &name), "get", vec![], LONG)
                .await
                .unwrap();
        }
        println!(
            "RESULT {}",
            serde_json::json!({
                "case": "restart", "state": cells, "round": round,
                "start_ms": start.as_millis() as u64,
                "recover_ms": (ready - start).as_millis() as u64,
                "ready_ms": ready.as_millis() as u64,
            })
        );
        // (Rounds two and three follow a clean stop.)
        h.shutdown().await;
        drop(h);
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [case, dir, rest @ ..] = &args[..] else {
        panic!("usage: feel_bench <case> <dir> ...");
    };
    let dir = PathBuf::from(dir);
    if std::env::var_os("FEEL_BUILD").is_none() {
        let _ = std::fs::remove_dir_all(&dir);
    }
    let arg = |i: usize| rest.get(i).map(String::as_str);
    match case.as_str() {
        "process" => process(&dir, arg(0).expect("sieve program").into()).await,
        #[cfg(feature = "wasm")]
        "wasm" => wasm(&dir, Path::new(arg(0).expect("replay-kit.wasm"))).await,
        "cluster" => cluster(&dir, arg(0)).await,
        "chain" => chain(&dir, arg(0).unwrap_or("5").parse().unwrap()).await,
        "takeover" => {
            let ms = |i: usize, d| arg(i).unwrap_or(d).parse().unwrap();
            takeover(&dir, ms(0, "3000"), ms(1, "0"), ms(2, "300")).await
        }
        "restart" => restart(&dir, arg(0).unwrap_or("100000").parse().unwrap()).await,
        c => panic!("no case {c}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
    // (WebAssembly cells' threads end with the process.)
    std::process::exit(0);
}
