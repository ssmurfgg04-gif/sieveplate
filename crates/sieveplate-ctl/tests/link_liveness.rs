//! Link liveness across hosts: a link that goes silent (network drops
//! packets, no FIN/RST; or the peer hangs) is detected and closed, calls
//! over it fail fast instead of waiting out their timeout, and
//! `keep_linked` redials once the path is back — also to a peer that was
//! not up yet when the dialer started.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sieveplate_core::Port;
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use sieveplate_fabric::{keep_linked, serve, HostIdentity, KnownPeers, LinkConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn counter() -> CellSpec {
    CellSpec {
        name: "counter".into(),
        vat: "core".into(),
        template: "builtin:counter".into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: false,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn mk_link(tag: &str) -> LinkConfig {
    let dir = std::env::temp_dir().join(format!("sp-live-link-{tag}-{}", std::process::id()));
    let identity = HostIdentity::load_or_create(&dir, tag).unwrap();
    let peers = Arc::new(KnownPeers::open(dir.join("known_peers.json")).unwrap());
    LinkConfig::new(identity, peers).with_idle_timeout(Some(Duration::from_secs(1)))
}

async fn boot(tag: &str, listen: &str) -> (Host, sieveplate_fabric::Network) {
    let root = std::env::temp_dir().join(format!("sp-live-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let host = Host::start(
        HostConfig {
            host: tag.into(),
            vats: vec!["core".into()],
            mailbox_capacity: 1024,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        &root,
    )
    .unwrap();
    // 1 s refresh -> effective idle timeout max(1 s, 3 x 1 s) = 3 s.
    host.fabric.set_mesh_refresh(1);
    host.create_cell(&counter()).await.unwrap();
    let net = serve(host.fabric.clone(), listen, mk_link(tag))
        .await
        .unwrap();
    (host, net)
}

/// TCP forwarder that can be "frozen": it keeps every socket open but
/// moves no bytes (a silent partition: no FIN, no RST, no data).
struct Blackhole {
    addr: String,
    frozen: Arc<AtomicBool>,
}

async fn blackhole(target: String) -> Blackhole {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap().to_string();
    let frozen = Arc::new(AtomicBool::new(false));
    let f = frozen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((inb, _)) = l.accept().await else {
                return;
            };
            let f = f.clone();
            let target = target.clone();
            tokio::spawn(async move {
                let Ok(out) = TcpStream::connect(&target).await else {
                    return;
                };
                let (mut ir, mut iw) = inb.into_split();
                let (mut or, mut ow) = out.into_split();
                let f2 = f.clone();
                let a = tokio::spawn(async move { pipe(&mut ir, &mut ow, f2).await });
                let b = tokio::spawn(async move { pipe(&mut or, &mut iw, f).await });
                let _ = tokio::join!(a, b);
            });
        }
    });
    Blackhole { addr, frozen }
}

async fn pipe(
    r: &mut tokio::net::tcp::OwnedReadHalf,
    w: &mut tokio::net::tcp::OwnedWriteHalf,
    frozen: Arc<AtomicBool>,
) {
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        if frozen.load(Ordering::SeqCst) {
            // Silent: hold the socket, read and forward nothing. Once
            // frozen a connection stays dead even after the thaw (its
            // TCP stream lost bytes, as a real partition would).
            std::future::pending::<()>().await;
        }
        let n = match tokio::time::timeout(Duration::from_millis(50), r.read(&mut buf)).await {
            Ok(Ok(0)) | Ok(Err(_)) => return,
            Ok(Ok(n)) => n,
            Err(_) => continue,
        };
        if frozen.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if w.write_all(&buf[..n]).await.is_err() {
            return;
        }
    }
}

async fn wait_for(what: &str, limit: Duration, mut ok: impl FnMut() -> bool) -> Duration {
    let t = Instant::now();
    while !ok() {
        assert!(t.elapsed() < limit, "{what}: not within {limit:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    t.elapsed()
}

async fn add(a: &Host, n: u64) -> Result<(), String> {
    a.fabric
        .call(
            Port::new("b", "core", "counter"),
            "add",
            n.to_le_bytes().to_vec(),
            Duration::from_secs(30),
        )
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silent_partition_is_detected_and_the_link_comes_back() {
    let (a, _na) = boot("a", "127.0.0.1:0").await;
    let (b, nb) = boot("b", "127.0.0.1:0").await;
    let hole = blackhole(nb.local_addr.to_string()).await;
    let _dial = keep_linked(&a.fabric, "b", &hole.addr, mk_link("a"));
    wait_for("first link", Duration::from_secs(10), || {
        a.fabric.peers().contains(&"b".to_string())
    })
    .await;
    add(&a, 1).await.unwrap();

    // Partition: bytes stop, sockets stay open.
    hole.frozen.store(true, Ordering::SeqCst);
    let t = Instant::now();
    let r = add(&a, 1).await;
    let failed_after = t.elapsed();
    assert!(r.is_err(), "a call over a silent link must fail");
    assert!(
        failed_after < Duration::from_secs(10),
        "the call must fail when the link is declared dead (~3 s), not at its 30 s timeout; took {failed_after:?}"
    );
    wait_for("a drops b", Duration::from_secs(10), || {
        !a.fabric.peers().contains(&"b".to_string())
    })
    .await;
    wait_for("b drops a", Duration::from_secs(10), || {
        !b.fabric.peers().contains(&"a".to_string())
    })
    .await;
    assert_eq!(a.fabric.mesh().hops("b"), None, "route to b withdrawn");

    // Heal: keep_linked redials through the thawed path.
    hole.frozen.store(false, Ordering::SeqCst);
    let back = wait_for("relink after heal", Duration::from_secs(15), || {
        a.fabric.peers().contains(&"b".to_string())
    })
    .await;
    eprintln!("call failed after {failed_after:?}; relinked {back:?} after heal");
    let mut ok = false;
    for _ in 0..50 {
        if add(&a, 1).await.is_ok() {
            ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ok, "calls work again after the heal");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keep_linked_waits_for_a_peer_that_starts_later() {
    // Reserve a port, free it, dial it before anything listens there.
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let addr = format!("127.0.0.1:{port}");
    let (a, _na) = boot("c", "127.0.0.1:0").await;
    let _dial = keep_linked(&a.fabric, "d", &addr, mk_link("c"));
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(a.fabric.peers().is_empty());
    let (_d, _nd) = boot("d", &addr).await;
    wait_for("link to late peer", Duration::from_secs(15), || {
        a.fabric.peers().contains(&"d".to_string())
    })
    .await;
    a.fabric
        .call(
            Port::new("d", "core", "counter"),
            "get",
            vec![],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
}
