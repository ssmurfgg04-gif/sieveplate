//! Speed of committed cell-to-cell sends: messages per second from the
//! sender's commit to the receiver's. Uses only the public API of 1.0, so
//! the same file builds against older trees (`fix-ab.yml` does that).
//!
//! `cargo run --release -p sieveplate-engine --example saved_send_bench -- <dir> [messages]`

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sieveplate_core::{BoxedCell, Cell, CellError, CellFactory, Envelope, Port, TurnCtx};
use sieveplate_engine::{CapSpec, CellSpec, Host, HostConfig, Isolation};

const SENDERS: usize = 4;
const PER_TURN: u64 = 8;

/// `go` sends `PER_TURN` messages to `target`; `msg` counts; `get` replies.
struct Node {
    n: u64,
    target: String,
}

#[async_trait::async_trait]
impl Cell for Node {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            "go" => {
                for _ in 0..PER_TURN {
                    ctx.send(&self.target, "msg", vec![7; 64])?;
                }
                self.n += PER_TURN;
            }
            "msg" => self.n += 1,
            _ => ctx.set_reply(self.n.to_le_bytes().to_vec()),
        }
        Ok(())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(self.n.to_le_bytes().to_vec())
    }
    fn restore(&mut self, d: &[u8]) -> Result<(), CellError> {
        self.n = u64::from_le_bytes(d.try_into().unwrap());
        Ok(())
    }
}

struct Make(String);
impl CellFactory for Make {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::new(Node {
            n: 0,
            target: self.0.clone(),
        }))
    }
    fn descriptor(&self) -> String {
        "bench".into()
    }
}

async fn host(dir: &Path, name: &str, target: &str) -> Host {
    let h = Host::start(
        HostConfig {
            host: name.into(),
            vats: vec!["one".into(), "two".into()],
            mailbox_capacity: 4096,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: 65_536,
        },
        dir.join(name),
    )
    .unwrap();
    h.registry.register("b", Arc::new(Make(target.into())));
    h
}

async fn cell(h: &Host, vat: &str, name: &str, to: &str) {
    h.create_cell(&CellSpec {
        name: name.into(),
        vat: vat.into(),
        template: "b".into(),
        caps: vec![CapSpec {
            to: to.into(),
            rights: vec!["send".into()],
        }],
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    })
    .await
    .unwrap();
}

async fn call(h: &Host, vat: &str, cell: &str, kind: &str) -> Vec<u8> {
    let to = Port::new(h.host.as_str(), vat, cell);
    h.fabric
        .call(to, kind, vec![], Duration::from_secs(60))
        .await
        .unwrap()
}

/// Four senders, one receiver; time until the receiver has them all.
async fn run(case: &str, from: &Host, to: &Host, vat: &str, msgs: u64) {
    let target = format!("{}/{vat}/sink", to.host);
    cell(to, vat, "sink", &target).await;
    for i in 0..SENDERS {
        cell(from, "one", &format!("s{i}"), &target).await;
    }
    let turns = msgs / PER_TURN / SENDERS as u64;
    let total = turns * PER_TURN * SENDERS as u64;
    let t0 = Instant::now();
    futures(from, turns).await;
    loop {
        let n = call(to, vat, "sink", "get").await;
        if u64::from_le_bytes(n[..8].try_into().unwrap()) >= total {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    println!(
        "RESULT {{\"case\":\"{case}\",\"messages\":{total},\"msgs_s\":{:.0}}}",
        total as f64 / t0.elapsed().as_secs_f64()
    );
}

async fn futures(h: &Host, turns: u64) {
    let mut js = tokio::task::JoinSet::new();
    for i in 0..SENDERS {
        let (fabric, to) = (
            h.fabric.clone(),
            Port::new(h.host.as_str(), "one", format!("s{i}")),
        );
        js.spawn(async move {
            for _ in 0..turns {
                fabric
                    .call(to.clone(), "go", vec![], Duration::from_secs(60))
                    .await
                    .unwrap();
            }
        });
    }
    while let Some(r) = js.join_next().await {
        r.unwrap();
    }
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let dir = std::path::PathBuf::from(args.next().expect("usage: <dir> [messages]"));
    let msgs = args.next().map_or(40_000, |a| a.parse().unwrap());
    let _ = std::fs::remove_dir_all(&dir);
    for (case, vat) in [("same-vat", "one"), ("cross-vat", "two")] {
        let h = host(&dir.join(case), "a", &format!("a/{vat}/sink")).await;
        run(case, &h, &h, vat, msgs).await;
        h.shutdown().await;
    }
    let d = dir.join("two-hosts");
    let (a, b) = (host(&d, "a", "b/two/sink").await, host(&d, "b", "-").await);
    let link = |n: &str| sieveplate_fabric::LinkConfig::open(&d.join(n).join("fabric"), n).unwrap();
    let net = sieveplate_fabric::serve(b.fabric.clone(), "127.0.0.1:0", link("b"))
        .await
        .unwrap();
    let addr = net.local_addr.to_string();
    let _dial = sieveplate_fabric::keep_linked(&a.fabric, "b", &addr, link("a"));
    while a.fabric.peers().is_empty() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    run("two-hosts", &a, &b, "two", msgs).await;
    net.shutdown();
    a.shutdown().await;
    b.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
