//! Ractor two-node workload (ractor_cluster 0.16, plain TCP: ractor's
//! default `IncomingEncryptionMode::Raw`; TLS is optional and not used).
//!
//! `dist-ractor dist-server --listen 0.0.0.0:7410` hosts an echo actor and
//! a sink actor and publishes them in process groups. `dist-ractor
//! distributed --peer HOST:7410` runs node A: it joins the cluster, finds
//! the remote actors through the process groups and drives them.

use actor_bench_common::{self as c, check, ms_since, Iter, Lat, Params};
use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort};
use ractor_cluster::{NodeServer, RactorClusterMessage};
use std::time::{Duration, Instant};

const COOKIE: &str = "actor-compare";

#[derive(RactorClusterMessage)]
enum Msg {
    #[rpc]
    Echo(u64, RpcReplyPort<u64>),
    Rec(u64),
    #[rpc]
    Get(RpcReplyPort<u64>),
}

struct Node;
impl Actor for Node {
    type Msg = Msg;
    type State = u64;
    type Arguments = ();
    async fn pre_start(&self, _: ActorRef<Msg>, _: ()) -> Result<u64, ActorProcessingErr> {
        Ok(0)
    }
    async fn handle(
        &self,
        _: ActorRef<Msg>,
        m: Msg,
        s: &mut u64,
    ) -> Result<(), ActorProcessingErr> {
        match m {
            Msg::Echo(v, r) => {
                let _ = r.send(v + 1);
            }
            Msg::Rec(_) => *s += 1,
            Msg::Get(r) => {
                let _ = r.send(*s);
            }
        }
        Ok(())
    }
}

async fn node_server(port: u16, name: &str) -> ActorRef<ractor_cluster::NodeServerMessage> {
    // IPv4 listener: the default dual-stack [::] bind fails where IPv6 is off.
    let server = NodeServer::new(
        port,
        COOKIE.into(),
        name.into(),
        "localhost".into(),
        None,
        None,
    )
    .with_listen_addr(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
    Actor::spawn(None, server, ()).await.expect("node server").0
}

async fn find(group: &str) -> ActorRef<Msg> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let remote: Vec<_> = ractor::pg::get_members(&group.to_string())
            .into_iter()
            .filter(|c| !c.get_id().is_local())
            .collect();
        if let Some(cell) = remote.into_iter().next() {
            return cell.into();
        }
        assert!(
            Instant::now() < deadline,
            "remote group {group} never appeared"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn distributed(
    echo: &ActorRef<Msg>,
    sink: &ActorRef<Msg>,
    p: &Params,
) -> Result<Iter, String> {
    let mut lat = Lat::with_capacity(p.dist_asks as usize);
    let t0 = Instant::now();
    for i in 0..p.dist_asks {
        let t = Instant::now();
        let v = ractor::call!(echo, Msg::Echo, i).map_err(|e| format!("{e:?}"))?;
        lat.push(t);
        check(v == i + 1, || "remote echo value".into())?;
    }
    let ms = ms_since(t0);
    let before = ractor::call!(sink, Msg::Get).map_err(|e| format!("{e:?}"))?;
    let t1 = Instant::now();
    for i in 0..p.dist_flood {
        sink.cast(Msg::Rec(i)).map_err(|e| format!("{e:?}"))?;
    }
    // One node session per peer: the call is handled after the casts.
    let after = ractor::call!(sink, Msg::Get).map_err(|e| format!("{e:?}"))?;
    let flood_s = t1.elapsed().as_secs_f64();
    check(after - before == p.dist_flood, || {
        format!("sink saw {} of {}", after - before, p.dist_flood)
    })?;
    Ok(Iter::new(ms, p.dist_asks)
        .with("ask_p50_us", lat.p(0.5))
        .with("ask_p99_us", lat.p(0.99))
        .with("flood_msgs_per_s", p.dist_flood as f64 / flood_s))
}

fn main() {
    let args = c::Args::parse();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(c::threads())
        .enable_all()
        .build()
        .unwrap();
    if args.workloads == ["dist-server"] {
        let listen: String = args
            .get("--listen")
            .unwrap_or_else(|| "0.0.0.0:7410".into());
        let port: u16 = listen.rsplit(':').next().unwrap().parse().unwrap();
        rt.block_on(async {
            let _ns = node_server(port, "b").await;
            let (echo, _) = Actor::spawn(None, Node, ()).await.unwrap();
            let (sink, _) = Actor::spawn(None, Node, ()).await.unwrap();
            ractor::pg::join("echo".to_string(), vec![echo.get_cell()]);
            ractor::pg::join("sink".to_string(), vec![sink.get_cell()]);
            eprintln!("ractor node b listening on {port}");
            println!("READY");
            loop {
                tokio::time::sleep(Duration::from_secs(3600)).await;
            }
        });
        return;
    }
    let peer: String = args
        .get("--peer")
        .unwrap_or_else(|| "127.0.0.1:7410".into());
    let (echo, sink) = rt.block_on(async {
        let ns = node_server(0, "a").await;
        let deadline = Instant::now() + Duration::from_secs(60);
        while let Err(e) = ractor_cluster::client_connect(&ns, peer.as_str()).await {
            assert!(Instant::now() < deadline, "connect {peer}: {e:?}");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let r = (find("echo").await, find("sink").await);
        std::mem::forget(ns);
        r
    });
    c::run("ractor", "0.16.6", &args, |w, p, _| {
        rt.block_on(async {
            match w {
                "distributed" => distributed(&echo, &sink, p).await,
                _ => Err(format!("unknown workload {w}")),
            }
        })
    });
}
