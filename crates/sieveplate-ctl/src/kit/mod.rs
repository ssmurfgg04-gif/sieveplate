//! `sieve kit run`: host cells written in TypeScript or Python.
//!
//! The language kits (`kits/python`, `kits/typescript`) start this with the
//! command that runs the app's worker. See `docs/kits.md` for the promises,
//! `docs/kit-protocol.md` for the wire format, and ADR-0009 for why cells of
//! a kit run in a locked-down process rather than in WebAssembly.

mod cell;
mod http;
pub mod jail;
mod net;
mod proto;
mod runner;
mod worker;

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use sieveplate_engine::{Host, HostConfig};

/// Bearer token of the HTTP API.
pub const TOKEN_ENV: &str = "SIEVE_API_TOKEN";

#[derive(clap::Args)]
pub struct RunArgs {
    /// Where cells are kept
    #[arg(long, default_value = "./.sieveplate")]
    pub data: PathBuf,
    /// Address of the HTTP API. Beyond this machine only with SIEVE_API_TOKEN set
    #[arg(long, default_value = "127.0.0.1:7790")]
    pub listen: std::net::SocketAddr,
    /// Processes that run handlers, each one message at a time
    #[arg(long, default_value_t = 2)]
    pub workers: usize,
    /// Longest a handler may take; after that its message is undone
    #[arg(long, default_value_t = 10_000)]
    pub turn_timeout_ms: u64,
    /// Longest a caller waits for an answer (the work goes on after it)
    #[arg(long, default_value_t = 120)]
    pub answer_timeout_s: u64,
    /// Extra folders handlers may read
    #[arg(long = "ro")]
    pub ro: Vec<PathBuf>,
    /// Run handlers with your own access to files and the network
    #[arg(long)]
    pub no_sandbox: bool,
    /// Write {"url": ...} here once the API answers
    #[arg(long)]
    pub ready_file: Option<PathBuf>,
    /// Share the cells with other machines that run the same app, through
    /// this store: fs:<dir>, s3:<prefix>, ... (docs/cluster-mode.md), or
    /// SIEVE_CLUSTER
    #[arg(long, value_name = "STORE")]
    pub cluster: Option<String>,
    /// This machine's name in the cluster, or SIEVE_NODE
    #[arg(long)]
    pub node: Option<String>,
    /// Where the other machines reach this one's API, or SIEVE_API_URL
    /// (default: the address it listens on)
    #[arg(long, value_name = "URL")]
    pub advertise: Option<String>,
    /// In a cluster: how long a silent machine keeps its cells
    #[arg(long, default_value_t = 5000)]
    pub lease_ttl_ms: u64,
    /// In a cluster: extra wait before another machine takes them over
    #[arg(long, default_value_t = 5000)]
    pub loss_hold_ms: u64,
    /// The command that starts the app's worker (after --)
    #[arg(last = true, required = true)]
    pub worker: Vec<OsString>,
}

fn token(listen: &std::net::SocketAddr) -> Result<Option<Vec<u8>>> {
    match std::env::var(TOKEN_ENV) {
        Ok(t) if t.len() < crate::api::MIN_TOKEN_LEN => bail!(
            "{TOKEN_ENV} is shorter than {} characters",
            crate::api::MIN_TOKEN_LEN
        ),
        Ok(t) => Ok(Some(t.into_bytes())),
        Err(_) if listen.ip().is_loopback() => Ok(None),
        Err(_) => {
            bail!("other machines can reach {listen}: set {TOKEN_ENV} to a secret of your choice")
        }
    }
}

/// Where and as whom to join a cluster.
struct Cluster {
    store: String,
    node: String,
    /// Where the others reach this machine, if that was given.
    reach: Option<String>,
}

fn given(arg: &Option<String>, var: &str) -> Option<String> {
    let s = arg.clone().or_else(|| std::env::var(var).ok());
    s.filter(|s| !s.trim().is_empty())
}

impl Cluster {
    fn of(a: &RunArgs, https: bool) -> Result<Option<Self>> {
        let Some(store) = given(&a.cluster, "SIEVE_CLUSTER") else {
            return Ok(None);
        };
        let node = given(&a.node, "SIEVE_NODE").ok_or_else(|| {
            anyhow!("a machine in a cluster needs a name of its own: --node or SIEVE_NODE")
        })?;
        sieveplate_core::validate_name("node", &node)?;
        if a.lease_ttl_ms < 200 {
            bail!("--lease-ttl-ms must be at least 200");
        }
        let reach = crate::run::reachable(given(&a.advertise, "SIEVE_API_URL"), https)?;
        Ok(Some(Cluster { store, node, reach }))
    }

    /// Cells kept on one machine and cells kept in a shared store are not the
    /// same ones: do not take one for the other.
    fn check_data(me: Option<&Self>, data: &std::path::Path) -> Result<()> {
        let mark = data.join("in-a-cluster");
        let used = std::fs::read_dir(data)?.next().is_some();
        match (me, mark.exists()) {
            (Some(_), false) if used => bail!(
                "{} has cells of a machine on its own, which a cluster would not see: \
                 use another --data",
                data.display()
            ),
            (Some(c), false) => Ok(std::fs::write(&mark, &c.store)?),
            (None, true) => bail!(
                "{} belongs to a machine in a cluster; its cells are in {}: \
                 give --cluster, or another --data",
                data.display(),
                std::fs::read_to_string(&mark)?.trim()
            ),
            _ => Ok(()),
        }
    }
}

pub async fn run(a: RunArgs) -> Result<()> {
    let token = token(&a.listen)?;
    let https = crate::tls::Https::from_env()?;
    let peer_tls = crate::tls::for_peers()?;
    let cluster = Cluster::of(&a, https.is_some())?;
    let launch = Arc::new(worker::Launch {
        cmd: a.worker.clone(),
        ro: a.ro.clone(),
        sandbox: !a.no_sandbox,
        start_timeout: Duration::from_secs(30),
    });
    // The app first: a typo in it should not touch any data.
    let pool = Arc::new(
        worker::CellPool::start(
            launch.clone(),
            a.workers.clamp(1, 64),
            Duration::from_millis(a.turn_timeout_ms.max(1)),
        )
        .await
        .map_err(|e| anyhow!("{e}"))?,
    );
    let app = pool.app().clone();
    let outside = worker::Outside::start(launch, app.clone())
        .await
        .map_err(|e| anyhow!("{e}"))?;
    // Bound early, answered late: a taken port fails before any data is open.
    let listener = tokio::net::TcpListener::bind(a.listen)
        .await
        .with_context(|| format!("cannot listen on {}", a.listen))?;
    let url = format!(
        "{}://{}",
        crate::tls::scheme(&https),
        listener.local_addr()?
    );

    std::fs::create_dir_all(&a.data)
        .with_context(|| format!("cannot create {}", a.data.display()))?;
    Cluster::check_data(cluster.as_ref(), &a.data)?;
    sieveplate_engine::check_data_format(&a.data)?;
    let mut cfg = HostConfig::named(cluster.as_ref().map_or("kit", |c| &c.node));
    cfg.vats = (0..cell::VATS)
        .map(|i| format!("kit{i}"))
        .chain((0..cell::INDEX_VATS).map(|i| format!("kitix{i}")))
        .collect();
    let host = Arc::new(Host::start(cfg, &a.data)?);
    let shared = Arc::new(cell::Shared {
        pool: pool.clone(),
        fabric: host.fabric.clone(),
        boot: format!("{:x}", sieveplate_core::now_ms()),
        indexed: Default::default(),
        cluster: cluster.is_some(),
        asked: Default::default(),
    });
    host.registry.register(
        cell::KIT_CELL,
        Arc::new(cell::KitCellFactory(shared.clone())),
    );
    host.registry
        .register(cell::KIT_INDEX, Arc::new(cell::IndexFactory));
    // In a cluster the shared store has the cells, not this host's log.
    let back = match cluster {
        Some(_) => Default::default(),
        None => host.recover_cells().await?,
    };
    if !back.is_clean() {
        bail!(
            "some cells could not be restored: missing {:?}, failed {:?}",
            back.missing_snapshot,
            back.failed
        );
    }
    // Every message writes a new version of its cell: tidy up old ones.
    host.start_gc(sieveplate_engine::GcConfig {
        interval_s: 3600,
        keep_snapshots: Some(8),
    });
    host.start_auto_compaction(Duration::from_secs(600), 64 << 20);

    let net = match &cluster {
        Some(c) => Some(net::Net::new(node(&a, c, host.clone(), &app).await?)),
        None => None,
    };
    let member = net.as_ref().map(|n| n.node.clone());
    let runner = Arc::new(runner::Runner::new(host.clone(), shared, outside, net));
    let left = match &member {
        Some(n) => {
            runner.join();
            n.start_renewal();
            let scan = a.lease_ttl_ms.min(a.loss_hold_ms) / 5;
            n.start_failover("", Duration::from_millis(scan.clamp(20, 500)), 16);
            0
        }
        None => runner.recover(back.present().cloned()).await?,
    };

    let carrier = crate::api::HttpCarrier::new(token.as_deref(), peer_tls).patient(
        // As long as a turn may take there, and its save.
        Duration::from_millis(a.turn_timeout_ms) + Duration::from_secs(80),
        32 << 20,
    );
    let srv = Arc::new(http::Server {
        runner: runner.clone(),
        app: app.clone(),
        token,
        answer_timeout: Duration::from_secs(a.answer_timeout_s.max(1)),
    });
    let api = tokio::spawn(http::accept(srv, listener, https));
    if let Some(n) = &member {
        let reach = cluster.as_ref().and_then(|c| c.reach.clone());
        let reach = reach.unwrap_or_else(|| url.clone());
        if reach.contains("//0.0.0.0") || reach.contains("//[::]") {
            bail!("the other machines need an address to reach this one: --advertise or SIEVE_API_URL");
        }
        n.serve_peers(&reach, Arc::new(carrier)).await?;
        if crate::run::rebalance_on()? {
            n.start_balancing("");
        }
        println!(
            "\u{2713} machine {} of the cluster in {}",
            n.id,
            cluster.as_ref().map_or("", |c| &c.store)
        );
    }

    let names = |v: Vec<&String>| v.into_iter().cloned().collect::<Vec<_>>().join(", ");
    println!(
        "\u{2713} {}: {}",
        app.name,
        names(app.cells.keys().collect())
    );
    if !app.outside.is_empty() {
        println!("\u{2713} outside: {}", names(app.outside.keys().collect()));
    }
    if a.no_sandbox {
        println!("! sandbox off: handlers can use the network and your files");
    } else {
        println!("\u{2713} sandbox on: handlers have no network and cannot write files");
    }
    let cells = back.present().filter(|c| !c.ends_with("/index")).count();
    if cells > 0 {
        println!("\u{2713} {cells} saved cells, {left} unfinished steps taken up again");
    }
    if url.starts_with("http:") && !a.listen.ip().is_loopback() {
        println!(
            "! no encryption: the token and all data can be read on the network (docs/tls.md)"
        );
    }
    println!("\u{2713} ready on {url}  (Ctrl-C to stop)");
    if let Some(f) = &a.ready_file {
        std::fs::write(f, serde_json::json!({ "url": url }).to_string())?;
    }

    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        r = tokio::signal::ctrl_c() => r?,
        _ = term.recv() => {}
    }
    println!("stopping\u{2026}");
    api.abort();
    runner.stop().await;
    if let Some(n) = &member {
        // The others take over at once.
        n.leave().await;
    }
    pool.stop();
    host.shutdown().await;
    println!("\u{2713} stopped, every cell saved");
    Ok(())
}

async fn node(
    a: &RunArgs,
    c: &Cluster,
    host: Arc<Host>,
    app: &proto::Manifest,
) -> Result<Arc<sieveplate_engine::ClusterNode>> {
    let store = crate::run::open_shared_store(&c.store)
        .await
        .map_err(|e| anyhow!("--cluster {}: {e}", c.store))?;
    crate::run::wait_for_bucket(&store).await;
    let ttl = Duration::from_millis(a.lease_ttl_ms);
    let n = Arc::new(sieveplate_engine::ClusterNode::with_saving(
        host,
        store,
        sieveplate_store::LeaseConfig {
            ttl,
            loss_hold: Duration::from_millis(a.loss_hold_ms),
            safety_margin: ttl / 10,
        },
        sieveplate_engine::SaveOptions::from_env()?,
    )?);
    let types = app.cells.clone();
    n.set_idle_policy(Arc::new(move |_, name| {
        let (ty, _) = cell::parse_name(name)?;
        types.get(&ty).map(|t| t.sleep_after_ms)
    }));
    Ok(n)
}
