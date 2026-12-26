//! `sieve` — the Sieveplate control plane CLI.
//!
//! - `sieve demo`       : the Phase-1 vertical slice, end to end, live
//! - `sieve run -f ...` : apply + execute a declarative system until Ctrl-C
//! - `sieve apply`      : validate + record a plan (content-addressed)
//! - `sieve plan`       : dry-run — print the closure hash and the diff
//! - `sieve rollback`   : apply the previous plan (Nix-style)
//! - `sieve status`     : inspect plans
//! - `sieve bench`      : measure wake latency, turns, store, scale-to-zero
//! - `sieve store ...`  : put/get/gc/Datalog-query the content store
//! - `sieve metrics export` : snapshot host metrics (Prometheus text or JSON)

mod api;
mod bench;
mod bus_cmd;
mod demo;
#[cfg(target_os = "linux")]
mod exec_cmd;
#[cfg(not(target_os = "linux"))]
#[path = "exec_cmd_unsupported.rs"]
mod exec_cmd;
mod hearth_cmd;
mod kit;
mod metrics_cmd;
mod run;
mod store_cmd;
mod tls;
mod top;
#[cfg(test)]
mod web_search_tests;

use clap::{Parser, Subcommand};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
#[command(
    name = "sieve",
    version,
    about = "Sieveplate: a living cell-grid runtime — capability-gated cells, transactional turns, scale-to-zero",
    after_help = "Start with: sieve demo"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// INTERNAL: jailed worker process (spawned by `sieve run` for
    /// process-isolated cells). Not for interactive use.
    #[command(hide = true, name = "__worker")]
    __Worker {
        /// JSON-encoded SandboxPolicy.
        #[arg(long)]
        sandbox: String,
    },
    /// Run a one-off command in an ephemeral sandbox (AI agent tool mode):
    /// Landlock filesystem limits, no network, no leftover processes,
    /// rlimits. See `sieve exec --help` and SECURITY.md for what it enforces.
    Exec {
        /// Timeout in seconds
        #[arg(long, default_value_t = 30)]
        timeout: u64,
        /// Optional address-space memory limit in MiB
        #[arg(long)]
        mem_mb: Option<u64>,
        /// Optional cap on processes (RLIMIT_NPROC; the kernel counts every
        /// process of the user, not only the sandbox's)
        #[arg(long)]
        max_procs: Option<u64>,
        /// Bytes kept per output stream; the rest is dropped and reported
        /// as truncated
        #[arg(long, default_value_t = exec_cmd::DEFAULT_MAX_OUTPUT)]
        max_output: usize,
        /// Allow network access (off by default)
        #[arg(long)]
        net: bool,
        /// Run even when the kernel cannot enforce Landlock (no filesystem
        /// limits at all)
        #[arg(long)]
        allow_unsandboxed: bool,
        /// Extra read-only paths
        #[arg(long = "ro")]
        ro: Vec<std::path::PathBuf>,
        /// Read-write paths
        #[arg(long = "rw")]
        rw: Vec<std::path::PathBuf>,
        /// Emit machine-readable JSON output
        #[arg(long)]
        json: bool,
        /// Command and arguments to run (after --)
        #[arg(last = true, required = true)]
        cmd: Vec<String>,
    },
    /// Run the Phase-1 vertical slice: sleep → wake → transact → persist → restore
    Demo {
        /// Reduce output
        #[arg(long)]
        quiet: bool,
    },
    /// Execute a declarative system spec until Ctrl-C
    Run {
        #[arg(short, long)]
        file: String,
        /// Data root for the store/event log/plans
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Host cells written in TypeScript or Python. Normally started by the
    /// kits (`sieveplate run app.py`, `npx sieveplate run app.ts`)
    Kit {
        #[command(subcommand)]
        cmd: KitCmd,
    },
    /// Validate a spec and record its plan (content-addressed)
    Apply {
        #[arg(short, long)]
        file: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Dry-run: print closure hash and diff vs the applied plan
    Plan {
        #[arg(short, long)]
        file: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Roll back to the previously applied plan
    Rollback {
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Show the applied plan (HEAD)
    Status {
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Benchmark the cell grid
    Bench {
        /// Which suite: wake | turns | store | cells | jail | handshake | linux | all
        #[arg(long, default_value = "all")]
        suite: String,
        /// Also write machine-readable results here (for CI summaries)
        #[arg(long)]
        json: Option<String>,
    },
    /// Content-addressed versioning: snapshots, branches, diff/ddiff
    Hearth {
        #[command(subcommand)]
        cmd: HearthCmd,
    },
    /// Content store operations
    Store {
        #[command(subcommand)]
        cmd: StoreCmd,
    },
    /// Live dashboard over a running/declared system (Catppuccin Mocha TUI)
    Top {
        #[arg(short, long)]
        file: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
        /// Headless: render one frame to this JSON file and exit
        #[arg(long)]
        screenshot: Option<String>,
        /// Screenshot geometry (WxH)
        #[arg(long, default_value = "100x31")]
        size: String,
        /// Screenshot: seed hearth demo branches when empty
        #[arg(long)]
        seed_hearth: bool,
    },
    /// Host identity operations (key format v1, ADR-0007)
    Identity {
        #[command(subcommand)]
        cmd: IdentityCmd,
    },
    /// Export a host metrics snapshot (Prometheus text or JSON).
    ///
    /// Boots the host from --file in this process, snapshots its
    /// in-memory counters/series, then tears it down. Metrics are
    /// per-boot and in memory only: this does not attach to a separately
    /// running `sieve run` (no metrics server or IPC exists yet), and
    /// no tracing/OTLP export is wired (tracing goes to stderr via
    /// tracing-subscriber fmt only). See docs/observability.md.
    Metrics {
        #[command(subcommand)]
        cmd: MetricsCmd,
    },
    /// Three-host demo over a GitHub issue-comment bus (no inbound ports)
    Bus {
        /// My fabric host name (alpha | beta | gamma ...)
        #[arg(long)]
        name: String,
        /// GitHub repo as owner/name owning the bus issue
        #[arg(long)]
        repo: String,
        /// The bus issue number (must be fresh per run)
        #[arg(long)]
        issue: u64,
        /// All participants, comma-separated
        #[arg(long)]
        peers: String,
        /// Who I dial, comma-separated (topology edges from my side)
        #[arg(long)]
        links: String,
        /// Role script: alpha (multi-hop caller + verifier) | beta (relay) | gamma (receiver)
        #[arg(long)]
        role: String,
        /// Runtime root (identity, store, ledgers live here)
        #[arg(long, default_value = "./runtime")]
        root: String,
        /// Whole-demo window in seconds
        #[arg(long, default_value = "300")]
        window: u64,
        /// Bus poll interval in ms
        #[arg(long, default_value = "3000")]
        poll_ms: u64,
        /// GitHub token (falls back to $GITHUB_TOKEN)
        #[arg(long, default_value = "")]
        token: String,
    },
}

#[derive(Subcommand)]
enum KitCmd {
    /// Run an app until Ctrl-C
    Run(kit::RunArgs),
}

#[derive(Subcommand)]
enum MetricsCmd {
    /// Boot the spec host, snapshot metrics, tear it down, print/write.
    Export {
        /// System spec to boot for the snapshot
        #[arg(short, long)]
        file: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
        /// Output format: prometheus (text exposition) or json
        #[arg(long, default_value = "prometheus", value_parser = ["prometheus", "json"])]
        format: String,
        /// Write to this file instead of stdout
        #[arg(long)]
        out: Option<String>,
    },
}

#[derive(Subcommand)]
enum IdentityCmd {
    /// Show the host identity: fingerprint, key generation, pinned peers
    Show {
        /// Host alias (defaults to the system name in the spec)
        #[arg(long, default_value = "host")]
        host: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Rotate to a fresh key pair (generation + 1). Produces a
    /// RotationStatement signed by both generations with both algorithms;
    /// peers still pinning old keys re-pin automatically on the next
    /// handshake.
    Rotate {
        /// Host alias to rotate
        #[arg(long, default_value = "host")]
        host: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
}

#[derive(Subcommand)]
enum HearthCmd {
    /// Write a blob: `sieve hearth write KEY --text T`
    Write {
        key: String,
        #[arg(long)]
        text: Option<String>,
        #[arg(long)]
        file: Option<String>,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Commit a snapshot tree on a branch: entries are `key=blobhash`
    Snapshot {
        branch: String,
        /// key=blobhash entries
        entries: Vec<String>,
        #[arg(long, default_value = "")]
        message: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// List branches and their tips
    Branches {
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// First-parent history of a branch
    Log {
        branch: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Logical diff between two branch tips
    Diff {
        branch_a: String,
        branch_b: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Byte-level delta between two snapshot trees (tree hashes)
    Ddiff {
        tree_a: String,
        tree_b: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Reconstruct a tree from a base tree + delta (hash-verified)
    ApplyDelta {
        base_tree: String,
        delta: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Materialize a commit's snapshot into a directory
    Checkout {
        commit: String,
        #[arg(long, default_value = "./checkout")]
        out: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
}

#[derive(Subcommand)]
enum StoreCmd {
    /// Put bytes (from --text or file) and print the content hash
    Put {
        #[arg(long)]
        text: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Get an object by hash
    Get {
        hash: String,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Count objects
    Stats {
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Delete unreachable objects (refused while a host runs). Roots: every
    /// hash named by the event log or sidecar files, the current cell table,
    /// and the closure of embedded hashes. Run with --dry-run first.
    Gc {
        #[arg(long, default_value = "./runtime")]
        root: String,
        /// Report what would be deleted; delete nothing.
        #[arg(long)]
        dry_run: bool,
        /// Keep only the newest N committed snapshots per cell (older
        /// revisions become collectable); the current one is always kept.
        #[arg(long)]
        keep_snapshots: Option<usize>,
        /// Proceed even if the root has no event log.
        #[arg(long)]
        force: bool,
    },
    /// Compact the event log safely (refused while a host runs): writes a
    /// checkpoint, then deletes segments below --keep-from clamped to the
    /// latest checkpoint, the oldest unacked relay send and the oldest open
    /// tx.prepared. Prints the effective boundary and why.
    Compact {
        #[arg(long, default_value = "./runtime")]
        root: String,
        /// Requested first seq to keep (default: as far as is safe).
        #[arg(long)]
        keep_from: Option<u64>,
    },
    /// Re-hash every reachable object (and with --all every object) to find
    /// cold bitrot; exits nonzero when any object is corrupt.
    Scrub {
        #[arg(long, default_value = "./runtime")]
        root: String,
        /// Move corrupt objects to objects/quarantine/ (needs the host stopped).
        #[arg(long)]
        quarantine: bool,
        /// Also scrub objects nothing references.
        #[arg(long)]
        all: bool,
        /// Byte-rate limit (bytes/s; 0 = unthrottled).
        #[arg(long, default_value_t = 0)]
        rate: u64,
    },
    /// Verify the hash-chained event log
    Verify {
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Print the event log as JSON lines (every shard, merged by seq). The
    /// log is stored in a binary record format; this is its readable form.
    Log {
        #[arg(long, default_value = "./runtime")]
        root: String,
        /// Only records of this kind (e.g. turn.ok)
        #[arg(long)]
        kind: Option<String>,
        /// Only the last N records (after the kind filter)
        #[arg(long)]
        last: Option<usize>,
    },
    /// Query the event log with Datalog: rules then a goal ending in '?'
    /// Example: sieve store query 'wake(C, U)?' --us-threshold 0
    Query {
        /// Datalog: facts are projected from the log; e.g. "wake(C, U)?"
        goal: String,
        /// Extra rules (repeatable), e.g. --rule 'slow(C) :- wake(C, U)...'
        /// (Datalog ints only; write constants inline)
        #[arg(long = "rule")]
        rules: Vec<String>,
        #[arg(long, default_value = "./runtime")]
        root: String,
    },
    /// Create a verified backup of a runtime root (refused while a host runs)
    Backup {
        #[arg(long, default_value = "./runtime")]
        root: String,
        #[arg(long)]
        destination: String,
    },
    /// Verify a backup end to end (hashes, objects, event-log chain)
    BackupVerify {
        #[arg(long)]
        backup: String,
    },
    /// Restore a backup into a new, absent runtime root
    Restore {
        #[arg(long)]
        backup: String,
        #[arg(long)]
        destination: String,
    },
}

fn init_logging(quiet: bool) {
    let filter = if quiet { "warn" } else { "info" };
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(filter)),
        )
        .with_target(false)
        .init();
}

fn main() -> anyhow::Result<()> {
    // Fast path for the jail worker: it is spawned per cell (~2ms budget),
    // and turns are synchronous (futures::executor::block_on per turn), so
    // building a multi-thread Tokio runtime + full clap parse first would
    // be pure startup tax. Dispatch __worker before either.
    let argv: Vec<std::ffi::OsString> = std::env::args_os().collect();
    if argv.get(1).map(|a| a == "__worker").unwrap_or(false) {
        return worker_main(&argv[2..]);
    }
    // Locks itself down and execs the worker of a kit app: one thread, no
    // runtime.
    if argv.get(1).map(|a| a == "__kit-jail").unwrap_or(false) {
        return kit::jail::main(&argv[2..]);
    }
    // `sieve exec` forks the sandboxed command: do it before the Tokio
    // runtime starts any thread, so the forked child is a copy of a
    // single-threaded process and its pre_exec hook may allocate.
    if argv.get(1).map(|a| a == "exec").unwrap_or(false) {
        if let Cmd::Exec {
            timeout,
            mem_mb,
            max_procs,
            max_output,
            net,
            allow_unsandboxed,
            ro,
            rw,
            json,
            cmd,
        } = Cli::parse().cmd
        {
            init_logging(true);
            return exec_cmd::run(exec_cmd::ExecOpts {
                cmd,
                timeout_secs: timeout,
                mem_mb,
                max_procs,
                max_output,
                ro_paths: ro,
                rw_paths: rw,
                allow_net: net,
                allow_unsandboxed,
                json,
            });
        }
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(cli_main())
}

fn worker_main(rest: &[std::ffi::OsString]) -> anyhow::Result<()> {
    let mut sandbox_json: Option<String> = None;
    let mut it = rest.iter();
    while let Some(a) = it.next() {
        let s = a.to_string_lossy();
        if s == "--sandbox" {
            sandbox_json = it.next().map(|v| v.to_string_lossy().into_owned());
        } else if let Some(v) = s.strip_prefix("--sandbox=") {
            sandbox_json = Some(v.to_owned());
        }
    }
    let sandbox =
        sandbox_json.ok_or_else(|| anyhow::anyhow!("__worker requires --sandbox <json>"))?;
    init_logging(true);
    let policy: sieveplate_jail::SandboxPolicy =
        serde_json::from_str(&sandbox).map_err(|e| anyhow::anyhow!("bad sandbox policy: {e}"))?;
    let registry = sieveplate_cells::builtin_registry();
    let mut stdin = std::io::stdin();
    sieveplate_jail::run_worker(&registry, &policy, &mut stdin)
        .map_err(|e| anyhow::anyhow!("worker exited: {e}"))
}

async fn cli_main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::__Worker { sandbox } => {
            // NO logging on stdout (the protocol pipe owns it).
            init_logging(true);
            let policy: sieveplate_jail::SandboxPolicy = serde_json::from_str(&sandbox)
                .map_err(|e| anyhow::anyhow!("bad sandbox policy: {e}"))?;
            let registry = sieveplate_cells::builtin_registry();
            let mut stdin = std::io::stdin();
            sieveplate_jail::run_worker(&registry, &policy, &mut stdin)
                .map_err(|e| anyhow::anyhow!("worker exited: {e}"))
        }
        Cmd::Exec { .. } => unreachable!("dispatched before the runtime starts"),
        Cmd::Demo { quiet } => {
            init_logging(quiet);
            demo::run().await
        }
        Cmd::Run { file, root } => {
            init_logging(false);
            run::run_file(&file, &root).await
        }
        Cmd::Apply { file, root } => {
            init_logging(false);
            run::apply(&file, &root)
        }
        Cmd::Plan { file, root } => {
            init_logging(true);
            run::plan(&file, &root)
        }
        Cmd::Rollback { root } => {
            init_logging(false);
            run::rollback(&root)
        }
        Cmd::Status { root } => {
            init_logging(true);
            run::status(&root)
        }
        Cmd::Bench { suite, json } => {
            init_logging(true);
            bench::run(&suite, json.as_deref()).await
        }
        Cmd::Kit {
            cmd: KitCmd::Run(a),
        } => {
            // Not on stdout: that is for what the developer reads.
            tracing_subscriber::fmt()
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
                )
                .with_target(false)
                .with_writer(std::io::stderr)
                .init();
            kit::run(a).await
        }
        Cmd::Bus {
            name,
            repo,
            issue,
            peers,
            links,
            role,
            root,
            window,
            poll_ms,
            token,
        } => {
            init_logging(true);
            let split = |s: &str| -> Vec<String> {
                s.split(',')
                    .map(|x| x.trim().to_string())
                    .filter(|x| !x.is_empty())
                    .collect()
            };
            bus_cmd::run(bus_cmd::BusArgs {
                name,
                repo,
                issue,
                peers: split(&peers),
                links: split(&links),
                role,
                root,
                window,
                poll_ms,
                token,
            })
            .await
        }
        Cmd::Hearth { cmd } => {
            init_logging(true);
            match cmd {
                HearthCmd::Write {
                    key,
                    text,
                    file,
                    root,
                } => hearth_cmd::write(&root, &key, &text, &file),
                HearthCmd::Snapshot {
                    branch,
                    entries,
                    message,
                    root,
                } => hearth_cmd::snapshot(&root, &branch, &entries, &message),
                HearthCmd::Branches { root } => hearth_cmd::branches(&root),
                HearthCmd::Log { branch, root } => hearth_cmd::log(&root, &branch),
                HearthCmd::Diff {
                    branch_a,
                    branch_b,
                    root,
                } => hearth_cmd::diff(&root, &branch_a, &branch_b),
                HearthCmd::Ddiff {
                    tree_a,
                    tree_b,
                    root,
                } => hearth_cmd::ddiff(&root, &tree_a, &tree_b),
                HearthCmd::ApplyDelta {
                    base_tree,
                    delta,
                    root,
                } => hearth_cmd::apply_delta(&root, &base_tree, &delta),
                HearthCmd::Checkout { commit, out, root } => {
                    hearth_cmd::checkout(&root, &commit, &out)
                }
            }
        }
        Cmd::Store { cmd } => {
            init_logging(true);
            match cmd {
                StoreCmd::Put { text, root } => store_cmd::put(&text, &root),
                StoreCmd::Get { hash, root } => store_cmd::get(&hash, &root),
                StoreCmd::Stats { root } => store_cmd::stats(&root),
                StoreCmd::Gc {
                    root,
                    dry_run,
                    keep_snapshots,
                    force,
                } => store_cmd::gc(&root, dry_run, keep_snapshots, force),
                StoreCmd::Verify { root } => store_cmd::verify(&root),
                StoreCmd::Log { root, kind, last } => {
                    store_cmd::log_dump(&root, kind.as_deref(), last)
                }
                StoreCmd::Compact { root, keep_from } => store_cmd::compact(&root, keep_from),
                StoreCmd::Scrub {
                    root,
                    quarantine,
                    all,
                    rate,
                } => store_cmd::scrub(&root, quarantine, all, rate),
                StoreCmd::Query { goal, rules, root } => store_cmd::query(&goal, &rules, &root),
                StoreCmd::Backup { root, destination } => store_cmd::backup(&root, &destination),
                StoreCmd::BackupVerify { backup } => store_cmd::backup_verify(&backup),
                StoreCmd::Restore {
                    backup,
                    destination,
                } => store_cmd::restore(&backup, &destination),
            }
        }
        Cmd::Top {
            file,
            root,
            screenshot,
            size,
            seed_hearth,
        } => {
            init_logging(true);
            match screenshot {
                Some(out) => top::screenshot(&file, &root, &out, &size, seed_hearth).await,
                None => top::interactive(&file, &root).await,
            }
        }
        Cmd::Metrics { cmd } => {
            init_logging(true);
            match cmd {
                MetricsCmd::Export {
                    file,
                    root,
                    format,
                    out,
                } => metrics_cmd::export(&file, &root, &format, out.as_deref()).await,
            }
        }
        Cmd::Identity { cmd } => {
            init_logging(true);
            match cmd {
                IdentityCmd::Show { host, root } => {
                    let dir = std::path::Path::new(&root).join("fabric");
                    if !dir.join("identity.json").exists() {
                        eprintln!("no identity at {}/fabric yet — run a system first", root);
                        std::process::exit(1);
                    }
                    let id = sieveplate_fabric::HostIdentity::load_or_create(&dir, &host)?;
                    let pubk = id.public();
                    let peers = sieveplate_fabric::KnownPeers::open(dir.join("known_peers.json"))?;
                    println!("host\t{}", id.host);
                    println!("format\t{} v{}", id.format, id.version);
                    println!("generation\t{}", id.generation);
                    println!("fingerprint\t{}", sieveplate_fabric::fingerprint(&pubk));
                    println!("algorithms\tEd25519 + ML-DSA-65 (hybrid, no downgrade)");
                    println!("pinned_peers\t{}", peers.list().len());
                    for (name, rec) in peers.list() {
                        println!(
                            "peer\t{}\t{}\tgen {}",
                            name, rec.fingerprint, rec.generation
                        );
                    }
                    Ok(())
                }
                IdentityCmd::Rotate { host, root } => {
                    let dir = std::path::Path::new(&root).join("fabric");
                    let id = sieveplate_fabric::HostIdentity::load_or_create(&dir, &host)?;
                    let old_fp = sieveplate_fabric::fingerprint(&id.public());
                    let (next, stmt) = id.rotate(&dir)?;
                    stmt.verify()?;
                    println!(
                        "rotated\t{}\tgen {} -> gen {}",
                        host, stmt.core.old_generation, stmt.core.new_generation
                    );
                    println!("old_fingerprint\t{}", old_fp);
                    println!(
                        "new_fingerprint\t{}",
                        sieveplate_fabric::fingerprint(&next.public())
                    );
                    println!(
                        "statement\tfabric/rotation-{}.json (4 signatures: Ed25519+ML-DSA-65 x old+new)",
                        stmt.core.new_generation
                    );
                    println!(
                        "next_handshake\tpeers still pinning the old keys re-pin automatically"
                    );
                    Ok(())
                }
            }
        }
    }
}
