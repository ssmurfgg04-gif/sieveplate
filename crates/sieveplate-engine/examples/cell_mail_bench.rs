//! Speed of what process and WebAssembly cells send, and of messages
//! between the cells of a cluster. Uses only the public API of older trees,
//! so the same file builds against them (`fix-ab.yml` does that).
//!
//! `cargo run --release -p sieveplate-engine --example cell_mail_bench --
//! <dir> <sieve program> <replay-kit.wasm> [messages]`

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sieveplate_core::{BoxedCell, Cell, CellError, CellFactory, Envelope, Port, TurnCtx};
use sieveplate_engine::{CapSpec, CellSpec, ClusterNode, Host, HostConfig, Isolation};
use sieveplate_store::{FaultyBucket, FsBucket, LeaseConfig, ObjectStore};

/// `go` sends one message to every target; `get` replies with the count of
/// messages applied (or sent).
struct Node(u64);

#[async_trait::async_trait]
impl Cell for Node {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            "get" => {}
            "go" => {
                self.0 += 1;
                for (_, c) in ctx.capabilities() {
                    ctx.send(&c.target.to_path(), "msg", vec![7; 64])?;
                }
            }
            _ => self.0 += 1,
        }
        ctx.set_reply(self.0.to_le_bytes().to_vec());
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(self.0.to_le_bytes().to_vec())
    }
    fn restore(&mut self, d: &[u8]) -> Result<(), CellError> {
        self.0 = u64::from_le_bytes(d.try_into().unwrap());
        Ok(())
    }
}

struct Make;
impl CellFactory for Make {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::new(Node(0)))
    }
    fn descriptor(&self) -> String {
        "bench".into()
    }
}

fn host(dir: &Path, worker: &Path) -> Host {
    let h = Host::start(
        HostConfig {
            host: "a".into(),
            vats: vec!["one".into(), "two".into()],
            mailbox_capacity: 4096,
            worker_exe: Some(worker.to_path_buf()),
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: 65_536,
        },
        dir,
    )
    .unwrap();
    h.registry.register("b", Arc::new(Make));
    h
}

fn spec(vat: &str, name: &str, template: &str, to: &[&str], isolation: Isolation) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: vat.into(),
        template: template.into(),
        caps: to
            .iter()
            .map(|to| CapSpec {
                to: to.to_string(),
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

fn result(case: &str, n: u64, t0: Instant) {
    println!(
        "RESULT {{\"case\":\"{case}\",\"per_s\":{:.0}}}",
        n as f64 / t0.elapsed().as_secs_f64()
    );
}

/// A cell in a process or a WebAssembly cell sends to a thread cell, one
/// message per call, eight calls at a time.
async fn one_host(case: &str, dir: &Path, sieve: &Path, kit: &Path, msgs: u64) {
    let dir = dir.join(case);
    let h = host(&dir, sieve);
    std::fs::create_dir_all(dir.join("modules")).unwrap();
    std::fs::copy(kit, dir.join("modules/kit.wasm")).unwrap();
    let (template, isolation, payload) = match case {
        "process" => {
            let mut p = b"a/two/sink\n".to_vec();
            p.extend([7; 64]);
            ("builtin:sender", Isolation::Process, p)
        }
        "wasm" => ("wasm:kit.wasm", Isolation::Wasm, b"a/two/sink".to_vec()),
        _ => (
            "wasm:kit.wasm#deterministic",
            Isolation::Wasm,
            b"a/two/sink".to_vec(),
        ),
    };
    let sink = spec("two", "sink", "b", &[], Isolation::Thread);
    h.create_cell(&sink).await.unwrap();
    let from = spec("one", "from", template, &["a/two/sink"], isolation);
    h.create_cell(&from).await.unwrap();
    let call = |vat: &'static str, cell: &'static str, kind: &'static str, p: Vec<u8>| {
        let f = h.fabric.clone();
        async move {
            f.call(Port::new("a", vat, cell), kind, p, Duration::from_secs(60))
                .await
                .unwrap()
        }
    };
    let t0 = Instant::now();
    let mut js = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let one = (0..msgs / 8).map(|_| call("one", "from", "send", payload.clone()));
        let all: Vec<_> = one.collect();
        js.spawn(async move {
            for c in all {
                c.await;
            }
        });
    }
    while let Some(r) = js.join_next().await {
        r.unwrap();
    }
    while count(&call("two", "sink", "get", vec![]).await) < msgs / 8 * 8 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    result(case, msgs / 8 * 8, t0);
    h.shutdown().await;
}

/// One cluster node whose store takes 5 ms per operation.
async fn cluster(dir: &Path, sieve: &Path, msgs: u64) {
    let slow = Arc::new(FaultyBucket::new(
        Arc::new(FsBucket::open(dir.join("bucket")).unwrap()),
        5,
    ));
    let b: Arc<dyn ObjectStore> = slow.clone();
    let cfg = LeaseConfig {
        ttl: Duration::from_secs(5),
        loss_hold: Duration::from_secs(5),
        safety_margin: Duration::from_millis(500),
    };
    let n = Arc::new(ClusterNode::new(
        Arc::new(host(&dir.join("node"), sieve)),
        b,
        cfg,
    ));
    n.start_renewal();
    let sink = spec("two", "sink", "b", &[], Isolation::Thread);
    n.create(&sink).await.unwrap();
    for i in 0..32 {
        for (name, to) in [("s", &["a/two/sink"][..]), ("q", &[])] {
            let s = spec("one", &format!("{name}{i}"), "b", to, Isolation::Thread);
            n.create(&s).await.unwrap();
        }
    }
    slow.set_delay(Duration::from_millis(5));
    // Calls that send nothing, then calls that send one message each.
    for (cells, case) in [("q", "cluster-calls"), ("s", "cluster-calls-that-send")] {
        let t0 = Instant::now();
        let mut js = tokio::task::JoinSet::new();
        for i in 0..32 {
            let (n, cell) = (n.clone(), format!("{cells}{i}"));
            js.spawn(async move {
                for _ in 0..msgs / 32 {
                    n.call_durable("one", &cell, "go", vec![]).await.unwrap();
                }
            });
        }
        while let Some(r) = js.join_next().await {
            r.unwrap();
        }
        result(case, msgs / 32 * 32, t0);
        if cells == "s" {
            while count(&n.call("two", "sink", "get", vec![]).await.unwrap()) < msgs / 32 * 32 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            result("cluster-messages-applied", msgs / 32 * 32, t0);
        }
    }
    // One message at a time: from the call to the receiver having it.
    let base = msgs / 32 * 32;
    let t0 = Instant::now();
    for i in 1..=100 {
        n.call_durable("one", "s0", "go", vec![]).await.unwrap();
        while count(&n.call("two", "sink", "get", vec![]).await.unwrap()) < base + i {
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
    }
    result("cluster-one-by-one", 100, t0);
    n.host.shutdown().await;
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [dir, sieve, kit, rest @ ..] = &args[..] else {
        panic!("usage: <dir> <sieve program> <replay-kit.wasm> [messages]");
    };
    let (dir, sieve, kit) = (PathBuf::from(dir), PathBuf::from(sieve), PathBuf::from(kit));
    let msgs: u64 = rest.first().map_or(2_000, |a| a.parse().unwrap());
    let _ = std::fs::remove_dir_all(&dir);
    for case in ["process", "wasm", "replay"] {
        one_host(case, &dir, &sieve, &kit, msgs).await;
    }
    cluster(&dir.join("cluster"), &sieve, msgs * 4).await;
    let _ = std::fs::remove_dir_all(&dir);
    // (WebAssembly cells' threads end with the process.)
    std::process::exit(0);
}
