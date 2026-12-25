//! `sieve kit run`: host cells written in TypeScript or Python.
//!
//! The language kits (`kits/python`, `kits/typescript`) start this with the
//! command that runs the app's worker. See `docs/kits.md` for the promises,
//! `docs/kit-protocol.md` for the wire format, and ADR-0009 for why cells of
//! a kit run in a locked-down process rather than in WebAssembly.

mod cell;
mod http;
pub mod jail;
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

pub async fn run(a: RunArgs) -> Result<()> {
    let token = token(&a.listen)?;
    let https = crate::tls::Https::from_env()?;
    let launch = Arc::new(worker::Launch {
        cmd: a.worker,
        ro: a.ro,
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
    sieveplate_engine::check_data_format(&a.data)?;
    let mut cfg = HostConfig::named("kit");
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
    });
    host.registry.register(
        cell::KIT_CELL,
        Arc::new(cell::KitCellFactory(shared.clone())),
    );
    host.registry
        .register(cell::KIT_INDEX, Arc::new(cell::IndexFactory));
    let back = host.recover_cells().await?;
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

    let runner = Arc::new(runner::Runner::new(host.clone(), shared, outside));
    let left = runner.recover(back.present().cloned()).await?;

    let srv = Arc::new(http::Server {
        runner: runner.clone(),
        app: app.clone(),
        token,
        answer_timeout: Duration::from_secs(a.answer_timeout_s.max(1)),
    });
    let api = tokio::spawn(http::accept(srv, listener, https));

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
    pool.stop();
    host.shutdown().await;
    println!("\u{2713} stopped, every cell saved");
    Ok(())
}
