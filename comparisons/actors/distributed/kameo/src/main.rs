//! Kameo two-node workload (kameo 0.22 remote actors over libp2p: TCP +
//! Noise encryption + Yamux, Kademlia registry). mDNS discovery from
//! `kameo::remote::bootstrap` is replaced by an explicit dial so the run
//! does not depend on multicast.
//!
//! `dist-kameo dist-server --listen 0.0.0.0:7420` registers an echo actor
//! and a sink actor; `dist-kameo distributed --peer HOST:7420` is node A.

use actor_bench_common::{self as c, check, ms_since, Iter, Lat, Params};
use kameo::actor::{ActorRef, RemoteActorRef, Spawn};
use kameo::error::Infallible;
use kameo::message::{Context, Message};
use kameo::{remote_message, Actor, RemoteActor};
use libp2p::futures::StreamExt;
use libp2p::swarm::{NetworkBehaviour, SwarmEvent};
use libp2p::{noise, tcp, yamux, Multiaddr, SwarmBuilder};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};

#[derive(RemoteActor)]
struct Node(u64);
impl Actor for Node {
    type Args = Self;
    type Error = Infallible;
    async fn on_start(s: Self, _: ActorRef<Self>) -> Result<Self, Infallible> {
        Ok(s)
    }
}

#[derive(Serialize, Deserialize)]
struct Echo(u64);
#[derive(Serialize, Deserialize)]
struct Rec(u64);
#[derive(Serialize, Deserialize)]
struct Get;

#[remote_message]
impl Message<Echo> for Node {
    type Reply = u64;
    async fn handle(&mut self, m: Echo, _: &mut Context<Self, u64>) -> u64 {
        m.0 + 1
    }
}
#[remote_message]
impl Message<Rec> for Node {
    type Reply = ();
    async fn handle(&mut self, _: Rec, _: &mut Context<Self, ()>) {
        self.0 += 1;
    }
}
#[remote_message]
impl Message<Get> for Node {
    type Reply = u64;
    async fn handle(&mut self, _: Get, _: &mut Context<Self, u64>) -> u64 {
        self.0
    }
}

#[derive(NetworkBehaviour)]
struct Beh {
    kameo: kameo::remote::Behaviour,
}

/// Build the swarm, start its event loop, optionally dial `peer`.
fn swarm(listen: Multiaddr, peer: Option<Multiaddr>) -> Result<(), Box<dyn std::error::Error>> {
    let mut swarm = SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_behaviour(|key| {
            Ok(Beh {
                kameo: kameo::remote::Behaviour::new(
                    key.public().to_peer_id(),
                    kameo::remote::messaging::Config::default(),
                ),
            })
        })?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(3600)))
        .build();
    swarm.behaviour().kameo.try_init_global()?;
    swarm.listen_on(listen)?;
    if let Some(p) = peer {
        swarm.dial(p)?;
    }
    tokio::spawn(async move {
        loop {
            if let SwarmEvent::ConnectionEstablished {
                peer_id, endpoint, ..
            } = swarm.select_next_some().await
            {
                // Feed the registry's Kademlia table (what mDNS would do).
                swarm.add_peer_address(peer_id, endpoint.get_remote_address().clone());
            }
        }
    });
    Ok(())
}

fn maddr(sa: std::net::SocketAddr) -> Multiaddr {
    format!("/ip4/{}/tcp/{}", sa.ip(), sa.port())
        .parse()
        .unwrap()
}

async fn find(name: &str) -> RemoteActorRef<Node> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Ok(Some(r)) = RemoteActorRef::<Node>::lookup(name).await {
            return r;
        }
        assert!(Instant::now() < deadline, "remote actor {name} never found");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn distributed(
    echo: &RemoteActorRef<Node>,
    sink: &RemoteActorRef<Node>,
    p: &Params,
) -> Result<Iter, String> {
    let mut lat = Lat::with_capacity(p.dist_asks as usize);
    let t0 = Instant::now();
    for i in 0..p.dist_asks {
        let t = Instant::now();
        let v = echo.ask(&Echo(i)).await.map_err(|e| format!("{e:?}"))?;
        lat.push(t);
        check(v == i + 1, || "remote echo value".into())?;
    }
    let ms = ms_since(t0);
    let before = sink.ask(&Get).await.map_err(|e| format!("{e:?}"))?;
    let t1 = Instant::now();
    // Each remote tell is its own libp2p request on a Yamux sub-stream, and
    // a connection allows 100 concurrent sub-streams by default, so an
    // unpaced burst fails ("max sub-streams reached"). Keep 64 acknowledged
    // tells in flight instead.
    libp2p::futures::stream::iter(0..p.dist_flood)
        .map(|i| async move { sink.tell(&Rec(i)).send_ack().await })
        .buffer_unordered(64)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("{e:?}"))?;
    // Remote tells carry no ordering promise relative to the ask, so poll
    // until every one has been handled.
    let mut after;
    loop {
        after = sink.ask(&Get).await.map_err(|e| format!("{e:?}"))?;
        if after - before >= p.dist_flood || t1.elapsed() > Duration::from_secs(120) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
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
            .unwrap_or_else(|| "0.0.0.0:7420".into());
        rt.block_on(async {
            swarm(maddr(listen.parse().unwrap()), None).expect("swarm");
            let echo = Node::spawn(Node(0));
            let sink = Node::spawn(Node(0));
            echo.register("echo").await.expect("register echo");
            sink.register("sink").await.expect("register sink");
            eprintln!("kameo node b listening on {listen}");
            println!("READY");
            loop {
                tokio::time::sleep(Duration::from_secs(3600)).await;
            }
        });
        return;
    }
    let peer: String = args
        .get("--peer")
        .unwrap_or_else(|| "127.0.0.1:7420".into());
    let (echo, sink) = rt.block_on(async {
        let sa = tokio::net::lookup_host(peer.as_str())
            .await
            .expect("resolve peer")
            .find(|a| a.is_ipv4())
            .expect("ipv4 peer");
        swarm("/ip4/0.0.0.0/tcp/0".parse().unwrap(), Some(maddr(sa))).expect("swarm");
        (find("echo").await, find("sink").await)
    });
    c::run("kameo", "0.22.2", &args, |w, p, _| {
        rt.block_on(async {
            match w {
                "distributed" => distributed(&echo, &sink, p).await,
                _ => Err(format!("unknown workload {w}")),
            }
        })
    });
}
