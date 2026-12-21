//! Full-host cluster probe (experiment, Dec 2026).
//!
//! Three real Host instances (separate stores, separate identities,
//! SIEVE1 TCP links on localhost) in a line: drv -- b -- c, plus a -- b.
//! Concurrent clients on drv, a and c drive add/read turns against the
//! counter cell on c over the mesh. Faults injected mid-run:
//!   1. partition: b.crash_links() (both links die, calls must fail fast)
//!   2. heal:      relink b with the same identity, routes reconverge
//!   3. kill+restart: snapshot c's counter, shut c down, start a fresh
//!      Host on the same store root, restore_cell from the snapshot,
//!      relink b -- c2, continue traffic
//!
//! Every op is recorded in Jepsen history format (EDN) so an external
//! checker (jepsen.checker/counter) can verify the counter history.
//! An invariant summary is printed as JSON on stdout.
//!
//! Honest scope: three Hosts in one OS process on one VM (not three
//! machines), restart is shutdown plus snapshot restore (not SIGKILL;
//! process-kill store consistency is covered by crash_harness and the
//! Jepsen KV run). Partition is a real fabric link teardown.
//!
//! Run: cargo run -p sieveplate-ctl --release --example cluster_probe -- [out.edn]

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sieveplate_core::Port;
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use sieveplate_fabric::{connect_peer, serve, Fabric, HostIdentity, KnownPeers, LinkConfig};

fn now_s() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn spec(name: &str, template: &str) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: template.into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

fn host_cfg(name: &str) -> HostConfig {
    HostConfig {
        host: name.into(),
        vats: vec!["core".into()],
        mailbox_capacity: 4096,
        worker_exe: None,
        drain_on_shutdown: true,
        max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
    }
}

fn mk_link(base: &std::path::Path, tag: &str) -> LinkConfig {
    let dir = base.join(format!("identity-{tag}"));
    let identity = HostIdentity::load_or_create(&dir, tag).unwrap();
    let peers = Arc::new(KnownPeers::open(dir.join("known_peers.json")).unwrap());
    LinkConfig::new(identity, peers)
}

struct Boot {
    host: Host,
    net: sieveplate_fabric::Network,
    _root: std::path::PathBuf,
}

async fn boot_host(base: &std::path::Path, tag: &str, root: std::path::PathBuf) -> Boot {
    let host = Host::start(host_cfg(tag), &root).unwrap();
    host.create_cell(&spec("counter", "builtin:counter"))
        .await
        .unwrap();
    host.create_cell(&spec("echo", "builtin:echo"))
        .await
        .unwrap();
    let net = serve(host.fabric.clone(), "127.0.0.1:0", mk_link(base, tag))
        .await
        .unwrap();
    Boot {
        host,
        net,
        _root: root,
    }
}

async fn link(base: &std::path::Path, from: &Fabric, from_tag: &str, to_tag: &str, addr: &str) {
    connect_peer(from, to_tag, addr, &mk_link(base, from_tag))
        .await
        .unwrap();
}

async fn await_route(from: &Host, dest: &str, hops: u32) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if from.fabric.mesh().hops(dest) == Some(hops) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "route to {dest} at {hops} hops never converged on {}; table={:?}",
            from.host,
            from.fabric.mesh().snapshot()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[derive(Default)]
struct Hist {
    lines: Mutex<Vec<String>>,
}

impl Hist {
    fn rec(&self, proc: i64, typ: &str, f: &str, value: &str) {
        let line = format!(
            "{{:process {proc} :type :{typ} :f :{f} :value {value} :time {:.3}}}",
            now_s()
        );
        self.lines.lock().unwrap().push(line);
    }
    fn edn(&self) -> String {
        format!("[{}]", self.lines.lock().unwrap().join("\n"))
    }
}

/// One client loop: alternate add(delta) and read against clus-c counter.
/// Returns (acked_add_sum, info_add_count).
async fn client(fabric: Fabric, pid: i64, iters: usize, hist: Arc<Hist>) -> (u64, u64) {
    let target = Port::new("clus-c", "core", "counter");
    let mut acked: u64 = 0;
    let mut info: u64 = 0;
    for i in 0..iters {
        if i % 2 == 0 {
            let delta: u64 = ((pid as u64) + (i % 3) as u64 + 1) % 5 + 1;
            hist.rec(pid, "invoke", "add", &delta.to_string());
            match fabric
                .call(
                    target.clone(),
                    "add",
                    delta.to_le_bytes().to_vec(),
                    Duration::from_secs(3),
                )
                .await
            {
                Ok(_) => {
                    acked += delta;
                    hist.rec(pid, "ok", "add", &delta.to_string());
                }
                Err(_) => {
                    info += 1;
                    hist.rec(pid, "info", "add", &delta.to_string());
                }
            }
        } else {
            hist.rec(pid, "invoke", "read", "nil");
            match fabric
                .call(target.clone(), "get", vec![], Duration::from_secs(3))
                .await
            {
                Ok(v) if v.len() >= 8 => {
                    let total = u64::from_le_bytes(v[..8].try_into().unwrap());
                    hist.rec(pid, "ok", "read", &total.to_string());
                }
                _ => {
                    info += 1;
                    hist.rec(pid, "info", "read", "nil");
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    (acked, info)
}

async fn run_phase(clients: &[(i64, Fabric)], iters: usize, hist: Arc<Hist>) -> (u64, u64) {
    let mut handles = Vec::new();
    for (pid, fab) in clients {
        handles.push(tokio::spawn(client(fab.clone(), *pid, iters, hist.clone())));
    }
    let (mut a, mut i) = (0u64, 0u64);
    for h in handles {
        let (x, y) = h.await.unwrap();
        a += x;
        i += y;
    }
    (a, i)
}

async fn get_total(fabric: &Fabric) -> Option<u64> {
    let v = fabric
        .call(
            Port::new("clus-c", "core", "counter"),
            "get",
            vec![],
            Duration::from_secs(5),
        )
        .await
        .ok()?;
    if v.len() >= 8 {
        Some(u64::from_le_bytes(v[..8].try_into().unwrap()))
    } else {
        None
    }
}

async fn app(out_path: &str) {
    let base = std::env::temp_dir().join(format!("sieve-cluster-probe-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();
    let hist = Arc::new(Hist::default());
    let t_all = tokio::time::Instant::now();

    // boot: drv -- b -- c and a -- b (line: drv-b-c, a hangs off b)
    let drv = boot_host(&base, "drv", base.join("drv")).await;
    let a = boot_host(&base, "clus-a", base.join("a")).await;
    let b = boot_host(&base, "clus-b", base.join("b")).await;
    let c = boot_host(&base, "clus-c", base.join("c")).await;
    let addr = |n: &sieveplate_fabric::Network| n.local_addr.to_string();
    link(&base, &drv.host.fabric, "drv", "clus-b", &addr(&b.net)).await;
    link(&base, &a.host.fabric, "clus-a", "clus-b", &addr(&b.net)).await;
    link(&base, &b.host.fabric, "clus-b", "clus-a", &addr(&a.net)).await;
    link(&base, &b.host.fabric, "clus-b", "clus-c", &addr(&c.net)).await;
    link(&base, &c.host.fabric, "clus-c", "clus-b", &addr(&b.net)).await;
    await_route(&drv.host, "clus-c", 2).await;
    await_route(&a.host, "clus-c", 2).await;
    await_route(&c.host, "drv", 2).await;

    let clients = vec![
        (0i64, drv.host.fabric.clone()),
        (1i64, a.host.fabric.clone()),
        (2i64, c.host.fabric.clone()),
    ];
    let mut acked_total: u64 = 0;
    let mut info_total: u64 = 0;

    println!("phase1: baseline traffic");
    let (x, y) = run_phase(&clients, 30, hist.clone()).await;
    acked_total += x;
    info_total += y;
    println!(
        "phase1 acked_sum={x} info={y} final={:?}",
        get_total(&drv.host.fabric).await
    );

    println!("phase2: partition (b.crash_links)");
    b.host.fabric.crash_links();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let t0 = tokio::time::Instant::now();
    let res = drv
        .host
        .fabric
        .call(
            Port::new("clus-c", "core", "counter"),
            "get",
            vec![],
            Duration::from_secs(10),
        )
        .await;
    let fail_fast_ms = t0.elapsed().as_millis();
    println!(
        "partition call err={} elapsed_ms={fail_fast_ms}",
        res.is_err()
    );
    let (x, y) = run_phase(&clients, 12, hist.clone()).await;
    acked_total += x;
    info_total += y;
    println!("phase2 acked_sum={x} info={y}");

    println!("phase3: heal relay b");
    let net_b2 = serve(
        b.host.fabric.clone(),
        "127.0.0.1:0",
        mk_link(&base, "clus-b"),
    )
    .await
    .unwrap();
    link(&base, &drv.host.fabric, "drv", "clus-b", &addr(&net_b2)).await;
    link(&base, &a.host.fabric, "clus-a", "clus-b", &addr(&net_b2)).await;
    link(&base, &b.host.fabric, "clus-b", "clus-a", &addr(&a.net)).await;
    link(&base, &b.host.fabric, "clus-b", "clus-c", &addr(&c.net)).await;
    link(&base, &c.host.fabric, "clus-c", "clus-b", &addr(&net_b2)).await;
    await_route(&drv.host, "clus-c", 2).await;
    await_route(&c.host, "drv", 2).await;
    let (x, y) = run_phase(&clients, 30, hist.clone()).await;
    acked_total += x;
    info_total += y;
    println!(
        "phase3 acked_sum={x} info={y} final={:?}",
        get_total(&drv.host.fabric).await
    );

    println!("phase4: kill c, restart from snapshot on same root");
    let snap = c.host.snapshot_cell("core", "counter").await.unwrap();
    let pre_kill_total = get_total(&drv.host.fabric).await;
    c.host.shutdown().await;
    drop(c.net);
    drop(c.host);
    let c2_host = Host::start(host_cfg("clus-c"), base.join("c")).unwrap();
    c2_host
        .restore_cell("core", "counter", "builtin:counter", &snap, true)
        .await
        .unwrap();
    c2_host
        .create_cell(&spec("echo", "builtin:echo"))
        .await
        .unwrap();
    let net_c2 = serve(
        c2_host.fabric.clone(),
        "127.0.0.1:0",
        mk_link(&base, "clus-c"),
    )
    .await
    .unwrap();
    link(&base, &b.host.fabric, "clus-b", "clus-c", &addr(&net_c2)).await;
    link(&base, &c2_host.fabric, "clus-c", "clus-b", &addr(&net_b2)).await;
    await_route(&drv.host, "clus-c", 2).await;
    await_route(&c2_host, "drv", 2).await;
    let restored_total = get_total(&drv.host.fabric).await;
    println!("pre_kill_total={pre_kill_total:?} restored_total={restored_total:?}");
    let clients2 = vec![
        (0i64, drv.host.fabric.clone()),
        (1i64, a.host.fabric.clone()),
        (2i64, c2_host.fabric.clone()),
    ];
    let (x, y) = run_phase(&clients2, 30, hist.clone()).await;
    acked_total += x;
    info_total += y;

    let final_total = get_total(&drv.host.fabric).await;
    std::fs::write(out_path, hist.edn()).unwrap();
    println!(
        "SUMMARY acked_add_sum={acked_total} info_ops={info_total} final_total={final_total:?} pre_kill={pre_kill_total:?} restored={restored_total:?} partition_fail_fast_ms={fail_fast_ms} wall_s={:.1}",
        t_all.elapsed().as_secs_f64()
    );
    for h in [&drv.host, &a.host, &b.host, &c2_host] {
        h.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}

fn main() {
    let out = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/tmp/cluster-history.edn".to_string());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(app(&out));
}
