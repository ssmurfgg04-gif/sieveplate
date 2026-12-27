//! `sieve run` / `apply` / `plan` / `rollback` / `status`.
//!
//! `run` = apply + execute: boot the declarative system, wire senses and
//! routes, serve the network (if configured), until Ctrl-C.

use anyhow::{anyhow, Context, Result};
use std::sync::Arc;

use sieveplate_engine::{Host, HostConfig};
use sieveplate_senses::{SensePump, SignalRoute};
use sieveplate_sysdef::{Plan, PlanStore, SystemSpec};

fn read_spec(file: &str) -> Result<SystemSpec> {
    let src =
        std::fs::read_to_string(file).with_context(|| format!("cannot read spec '{file}'"))?;
    SystemSpec::from_toml(&src).map_err(|e| anyhow!("spec error: {e}"))
}

/// Materialize the plan of a spec. Built-in templates are identified by
/// their descriptor, WebAssembly modules by the hash of the module file.
fn make_plan(spec: &SystemSpec, root: &str) -> Result<Plan> {
    let reg = sieveplate_cells::builtin_registry();
    let mut modules = std::collections::HashMap::new();
    for c in spec.cells.iter().filter(|c| c.is_module()) {
        if !modules.contains_key(&c.template) {
            let id = module_descriptor(root, &c.template)
                .with_context(|| format!("cell {}/{}", c.vat, c.name))?;
            modules.insert(c.template.clone(), id);
        }
    }
    Plan::from_spec(spec, |t| {
        modules.get(t).cloned().or_else(|| reg.descriptor(t))
    })
    .map_err(|e| anyhow!("plan error: {e}"))
}

#[cfg(feature = "wasm")]
fn module_descriptor(root: &str, template: &str) -> Result<String> {
    let store = Arc::new(sieveplate_store::ContentStore::open(
        std::path::Path::new(root).join("objects"),
    )?);
    let modules = sieveplate_engine::wasm_cell::WasmCellManager::new(store, root, Arc::default());
    Ok(format!(
        "wasm-module/sha256:{}",
        modules.module_hash(template)?
    ))
}

#[cfg(not(feature = "wasm"))]
fn module_descriptor(_root: &str, template: &str) -> Result<String> {
    Err(anyhow!(
        "template '{template}' is a WebAssembly module, and this sieve was built without the `wasm` feature"
    ))
}

/// Validate + materialize + record the plan. Prints the closure hash.
pub fn apply(file: &str, root: &str) -> Result<()> {
    let spec = read_spec(file)?;
    let plan = make_plan(&spec, root)?;
    let store = PlanStore::open(root)?;
    let h = store.record(&plan)?;
    println!("✓ spec valid");
    println!("  closure: {}", plan.closure);
    println!("  plan:    {h} (HEAD)");
    println!("  cells:   {}", plan.cells.len());
    println!("  senses:  {}", plan.senses.len());
    println!("  routes:  {}", plan.routes.len());
    Ok(())
}

/// Dry-run: closure hash + diff against the applied plan.
pub fn plan(file: &str, root: &str) -> Result<()> {
    let spec = read_spec(file)?;
    let next = make_plan(&spec, root)?;
    let store = PlanStore::open(root)?;
    let prev = store.head()?.map(|(_, p)| p);
    let diff = Plan::diff(prev.as_ref(), &next);
    println!(
        "closure: {}{}",
        next.closure,
        if diff.is_empty() { " (no changes)" } else { "" }
    );
    if let Some(from) = &diff.closure_from {
        println!("     was: {from}");
    }
    for c in &diff.added_cells {
        println!("  + cell {}/{}", c.vat, c.name);
    }
    for c in &diff.removed_cells {
        println!("  - cell {}/{}", c.vat, c.name);
    }
    if diff.changed_cells > 0 {
        println!("  ~ changed cells: {}", diff.changed_cells);
    }
    Ok(())
}

pub fn rollback(root: &str) -> Result<()> {
    let store = PlanStore::open(root)?;
    match store.previous()? {
        Some(plan) => {
            println!("✓ rolled back to closure {}", plan.closure);
            println!("  run `sieve run -f <spec>` to execute it (plan saved as HEAD)");
            Ok(())
        }
        None => Err(anyhow!("nothing to roll back (need ≥2 applied plans)")),
    }
}

pub fn status(root: &str) -> Result<()> {
    let store = PlanStore::open(root)?;
    match store.head()? {
        Some((h, plan)) => {
            println!("HEAD plan: {h}");
            println!("  closure: {}", plan.closure);
            println!("  system:  {}", plan.system);
            for c in &plan.cells {
                println!(
                    "  cell {}/{} <{}> sleep={:?}",
                    c.vat, c.name, c.template, c.sleep_after_ms
                );
            }
        }
        None => println!("no plan applied"),
    }
    Ok(())
}

/// Execute a declarative system until Ctrl-C.
/// A booted system: everything `sieve run` sets up, held for teardown.
pub struct Booted {
    pub host: Arc<Host>,
    pub sense_handles: Vec<tokio::task::JoinHandle<()>>,
    pub pump_handle: tokio::task::JoinHandle<()>,
    pub network: Option<sieveplate_fabric::Network>,
    pub api: Option<crate::api::ApiServer>,
    /// Cluster mode: this node (renews leases, adopts orphans).
    pub cluster: Option<Arc<sieveplate_engine::ClusterNode>>,
    pub cluster_tasks: Vec<tokio::task::JoinHandle<()>>,
}

/// Tear a booted system down cleanly.
pub async fn teardown(b: Booted) {
    if let Some(a) = &b.api {
        a.stop();
    }
    // Cluster mode: last checkpoints + lease releases first, so other
    // nodes take this node's cells over at once (a rolling restart does
    // not wait out the lease).
    if let Some(node) = &b.cluster {
        let n = node.leave().await;
        tracing::info!(released = n, "cluster: left, leases released");
    }
    for t in b.cluster_tasks {
        t.abort();
    }
    for h in b.sense_handles {
        h.abort();
    }
    b.pump_handle.abort();
    if let Some(n) = b.network {
        n.shutdown();
    }
    b.host.shutdown().await;
}

/// Boot the declarative spec: host + cells + secure links + senses + pump.
/// Cluster mode: this node's name (`SIEVE_NODE` over `[cluster] node`).
fn cluster_node_name(c: &sieveplate_sysdef::ClusterCfg) -> Result<String> {
    std::env::var("SIEVE_NODE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| c.node.clone())
        .ok_or_else(|| anyhow!("[cluster] needs a node name: set SIEVE_NODE or [cluster] node"))
}

/// `SIEVE_REBALANCE`: does this node take a share of the others' cells, and
/// give them some of its own?
pub fn rebalance_on() -> Result<bool> {
    match std::env::var("SIEVE_REBALANCE").as_deref().map(str::trim) {
        Err(_) | Ok("") | Ok("on") => Ok(true),
        Ok("off") => Ok(false),
        Ok(v) => Err(anyhow!("SIEVE_REBALANCE: '{v}' (on or off)")),
    }
}

/// The engine's spec for a declared cell.
fn cell_spec(c: &sieveplate_sysdef::CellCfg) -> Result<sieveplate_engine::CellSpec> {
    Ok(sieveplate_engine::CellSpec {
        name: c.name.clone(),
        vat: c.vat.clone(),
        template: c.template.clone(),
        caps: c
            .caps
            .iter()
            .map(|cap| sieveplate_engine::CapSpec {
                to: cap.to.clone(),
                rights: cap.rights.clone(),
            })
            .collect(),
        sleep_after_ms: c.sleep_after_ms,
        persist_on_turn: match c.durability.as_deref() {
            Some(d) => d
                .parse::<sieveplate_core::Durability>()
                .map_err(|e| anyhow::anyhow!("cell {}: {e}", c.name))?
                .persist_on_turn(),
            None => c.persist_on_turn,
        },
        max_restarts: c.max_restarts,
        isolation: c.effective_isolation(),
        sandbox: c.sandbox.clone().unwrap_or_default(),
        audit: Default::default(),
    })
}

/// Cluster mode boot: every declared cell is owned by exactly one node.
/// A cell with a checkpoint in the shared store is adopted from it (state
/// survives a restart of the whole cluster); one without is created. Both
/// start with a conditional lease claim, so when several nodes boot at
/// once each cell gets one owner and the others leave it alone. Returns
/// how many cells this node took.
/// Block until the shared store answers. Nodes started together with
/// their bucket (docker compose, a reboot of the whole rack) would
/// otherwise boot against a store they cannot read yet.
pub async fn wait_for_bucket(bucket: &Arc<dyn sieveplate_store::ObjectStore>) {
    let mut wait = std::time::Duration::from_millis(200);
    let mut logged = false;
    loop {
        let b = bucket.clone();
        let r = tokio::task::spawn_blocking(move || b.list("lease/").map(|_| ())).await;
        match r {
            Ok(Ok(())) => {
                if logged {
                    eprintln!("sieve: shared store is reachable");
                }
                return;
            }
            Ok(Err(e)) if !logged => {
                eprintln!("sieve: waiting for the shared store: {e}");
                logged = true;
            }
            _ => {}
        }
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(std::time::Duration::from_secs(5));
    }
}

/// The store may still be starting (nodes and bucket brought up together):
/// retry opening it for a minute before giving up.
pub async fn open_shared_store(spec: &str) -> Result<Arc<dyn sieveplate_store::ObjectStore>> {
    let mut tries = 0u32;
    loop {
        match sieveplate_store::open_bucket_spec(spec) {
            Ok(b) => return Ok(b),
            // Waiting changes nothing about settings that cannot work.
            Err(e) if tries < 30 && !matches!(e, sieveplate_store::ObjError::Unsupported(_)) => {
                if tries == 0 {
                    eprintln!("sieve: waiting for the shared store: {e}");
                }
                tries += 1;
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
            Err(e) => return Err(anyhow!("{e}")),
        }
    }
}

/// Create the cells nobody has yet, and take over those without an owner:
/// how many this node has in the end.
async fn cluster_boot(
    node: &Arc<sieveplate_engine::ClusterNode>,
    specs: &[sieveplate_engine::CellSpec],
) -> usize {
    // Each costs a few round trips to the store.
    let gate = Arc::new(tokio::sync::Semaphore::new(16));
    let mut js = tokio::task::JoinSet::new();
    for cs in specs {
        let (node, gate, cs) = (node.clone(), gate.clone(), cs.clone());
        js.spawn(async move {
            let _permit = gate.acquire().await;
            cluster_boot_cell(node, cs).await
        });
    }
    let mut mine = 0;
    while let Some(r) = js.join_next().await {
        mine += usize::from(r.unwrap_or(false));
    }
    mine
}

async fn cluster_boot_cell(
    node: Arc<sieveplate_engine::ClusterNode>,
    cs: sieveplate_engine::CellSpec,
) -> bool {
    if node.serves(&cs.vat, &cs.name) {
        return true;
    }
    let id = format!("{}/{}", cs.vat, cs.name);
    // "Can't read the bucket" must not pass for "no checkpoint": that
    // would create a fresh cell over one that exists.
    let mut has_ckpt = None;
    for attempt in 0..5u32 {
        let (n, cid) = (node.clone(), id.clone());
        match tokio::task::spawn_blocking(move || n.checkpoints().get(&cid)).await {
            Ok(Ok(c)) => {
                has_ckpt = Some(c.is_some());
                break;
            }
            Ok(Err(e)) => {
                tracing::warn!(cell = %id, error = %e, attempt, "cluster: checkpoint read failed")
            }
            Err(e) => {
                tracing::warn!(cell = %id, error = %e, "cluster: checkpoint read panicked")
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    let Some(has_ckpt) = has_ckpt else {
        tracing::warn!(cell = %id, "cluster: bucket unreadable, not booting this cell here");
        return false;
    };
    let r = if has_ckpt {
        node.adopt(&cs.vat, &cs.name, None).await.map(|_| ())
    } else {
        node.create(&cs).await
    };
    match r {
        Ok(()) => true,
        Err(e) => {
            tracing::debug!(cell = %id, error = %e, "cluster: cell owned elsewhere");
            false
        }
    }
}

/// Where clients, and the other nodes, reach this one (redirect target).
fn api_url(cc: &sieveplate_sysdef::ClusterCfg, https: bool) -> Result<Option<String>> {
    let url = std::env::var("SIEVE_API_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| cc.api_url.clone());
    reachable(url, https)
}

pub fn reachable(url: Option<String>, https: bool) -> Result<Option<String>> {
    match &url {
        Some(u) if https && u.starts_with("http://") => Err(anyhow!(
            "SIEVE_API_URL is {u}, but this node's API has a certificate and speaks https:// only"
        )),
        _ => Ok(url),
    }
}

/// How often a node looks for lost ones: how exactly the end of a lost
/// node's claim is met.
pub fn scan_every(ttl_ms: u64, hold_ms: u64) -> std::time::Duration {
    let wait = match hold_ms {
        0 => ttl_ms,
        hold => hold.min(ttl_ms),
    };
    std::time::Duration::from_millis((wait / 10).clamp(20, 500))
}

pub async fn boot_from_spec(spec: &SystemSpec, root: &str) -> Result<Booted> {
    // Certificates first: a mistake there should not cost a cluster a node
    // that has already taken cells.
    let https = match &spec.api {
        Some(_) => crate::tls::Https::from_env()?,
        None => None,
    };
    let peer_tls = crate::tls::for_peers()?;
    let api_url = match &spec.cluster {
        Some(cc) => api_url(cc, https.is_some())?,
        None => None,
    };
    let host_name = match &spec.cluster {
        Some(c) => cluster_node_name(c)?,
        None => spec.system.name.clone(),
    };
    let host = Host::start(
        HostConfig {
            host: host_name,
            vats: dedup_vats(spec),
            mailbox_capacity: 1024,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        root,
    )?;

    if let Some(sc) = &spec.scrub {
        host.start_scrubber(sieveplate_engine::ScrubConfig {
            interval_s: sc.interval_s,
            bytes_per_sec: sc.bytes_per_sec,
            quarantine: sc.quarantine,
        });
    }

    if let Some(cc) = &spec.compaction {
        host.start_auto_compaction(
            std::time::Duration::from_secs(cc.interval_s),
            cc.threshold_bytes,
        );
    }

    if let Some(gc) = &spec.gc {
        host.start_gc(sieveplate_engine::GcConfig {
            interval_s: gc.interval_s,
            keep_snapshots: gc.keep_snapshots,
        });
    }

    // Web search add-on (off by default). Registered before recovery so a
    // search cell from an earlier run comes back: working when the add-on
    // is on, refusing every search when it is off.
    let web_search = web_search_config(spec)?;
    match &web_search {
        Some(cfg) => sieveplate_cells::web_search::register(&host.registry, cfg.clone()),
        None => sieveplate_cells::web_search::register_disabled(&host.registry),
    }

    // Restart recovery: cells committed by a previous run come back at
    // their last durable snapshot. A missing snapshot is fatal — silently
    // recreating the cell empty would lose state without telling anyone.
    let host = Arc::new(host);
    let specs: Vec<sieveplate_engine::CellSpec> =
        spec.cells.iter().map(cell_spec).collect::<Result<_>>()?;
    let mut cluster = None;
    let mut cluster_tasks = Vec::new();
    if let Some(cc) = &spec.cluster {
        // Cluster mode: cells live in the shared store, not this host's
        // log. Local recovery is skipped: resurrecting a cell another node
        // now owns would serve stale state.
        let bucket = open_shared_store(&cc.bucket)
            .await
            .map_err(|e| anyhow!("[cluster] bucket: {e}"))?;
        let ttl = std::time::Duration::from_millis(cc.lease_ttl_ms);
        let node = Arc::new(sieveplate_engine::ClusterNode::with_saving(
            host.clone(),
            bucket.clone(),
            sieveplate_store::LeaseConfig {
                ttl,
                loss_hold: std::time::Duration::from_millis(cc.loss_hold_ms),
                safety_margin: ttl / 10,
            },
            sieveplate_engine::SaveOptions::from_env()?,
        )?);
        // A module that is not there, or a sandbox that does not start, is
        // for whoever starts this node to see; other nodes may do better.
        for c in &specs {
            if c.isolation != sieveplate_engine::Isolation::Thread {
                node.check(c)
                    .await
                    .map_err(|e| anyhow!("cell {}/{}: {e}", c.vat, c.name))?;
            }
        }
        wait_for_bucket(&bucket).await;
        cluster_tasks.push(node.start_renewal());
        let mine = cluster_boot(&node, &specs).await;
        let scan = scan_every(cc.lease_ttl_ms, cc.loss_hold_ms);
        cluster_tasks.push(node.start_failover("", scan, 16));
        if let Some(u) = &api_url {
            let u = u.clone();
            let (b, k) = (bucket.clone(), crate::api::api_url_key(&node.id));
            tokio::task::spawn_blocking(move || {
                b.put(&k, u.as_bytes(), sieveplate_store::PutCond::None)
            })
            .await?
            .map_err(|e| anyhow!("[cluster] advertising api_url: {e}"))?;
        }
        println!(
            "\u{2713} cluster node {} owns {mine} of {} cells",
            node.id,
            specs.len()
        );
        cluster = Some(crate::api::ClusterCtx { node, bucket });
    }
    let recovered = if cluster.is_some() {
        sieveplate_engine::RecoveryReport::default()
    } else {
        host.recover_cells().await?
    };
    if !recovered.is_clean() {
        return Err(anyhow!(
            "cell recovery incomplete: missing snapshots {:?}, failures {:?}",
            recovered.missing_snapshot,
            recovered.failed
        ));
    }
    let already: std::collections::HashSet<String> = recovered.present().cloned().collect();

    // Create cells (declaratively), skipping those just recovered.
    if cluster.is_none() {
        for cs in &specs {
            if already.contains(&format!("{}/{}", cs.vat, cs.name)) {
                continue;
            }
            host.create_cell_deferred(cs).await?;
        }
        host.log.flush()?;
    }

    if let (Some(cfg), Some(w)) = (&web_search, spec.web_search_on()) {
        use sieveplate_cells::web_search::{CELL_NAME, TEMPLATE};
        if !already.contains(&format!("{}/{CELL_NAME}", w.vat)) {
            host.create_cell(&sieveplate_engine::CellSpec {
                name: CELL_NAME.into(),
                vat: w.vat.clone(),
                template: TEMPLATE.into(),
                caps: Vec::new(),
                sleep_after_ms: None,
                persist_on_turn: false,
                max_restarts: 3,
                isolation: sieveplate_engine::Isolation::Thread,
                sandbox: Default::default(),
                audit: Default::default(),
            })
            .await?;
        }
        println!(
            "\u{2713} web search add-on on: {}/{CELL_NAME} ({:?}, {} results, {} searches/min)",
            w.vat, cfg.provider, cfg.max_results, cfg.max_queries_per_minute
        );
    }

    // Network (Phase 4) if configured. Links are always secured (SIEVE1).
    let mut network = None;
    if let Some(net) = &spec.network {
        // Standard fabric dir: identity + latest rotation statement (ADR-0007)
        // + known peers.
        let link = sieveplate_fabric::LinkConfig::open(
            std::path::Path::new(root).join("fabric").as_path(),
            &host.host,
        )?;
        if let Some(listen) = &net.listen {
            network =
                Some(sieveplate_fabric::serve(host.fabric.clone(), listen, link.clone()).await?);
        }
        for peer in &net.peers {
            let (alias, addr) = match peer.split_once('=') {
                Some(x) => x,
                None => return Err(anyhow!("peer '{peer}' must be alias=addr")),
            };
            // Kept up for the life of the host: dialed now and redialed
            // after a peer restart or a partition, so nodes can start in
            // any order (a peer that is not up yet no longer aborts the run).
            let _ = sieveplate_fabric::keep_linked(&host.fabric, alias, addr, link.clone());
            println!("\u{2713} keeping a link to {alias} at {addr}");
        }
    }

    // Senses (L1) + pump.
    let (tx, rx) = tokio::sync::mpsc::channel(256);
    let mut handles = Vec::new();
    for s in &spec.senses {
        match s.kind.as_str() {
            "timer" => handles.push(sieveplate_senses::spawn_timer(
                &s.name,
                s.period_ms.unwrap_or(1000),
                tx.clone(),
            )),
            "tcp" => handles.push(sieveplate_senses::spawn_tcp(
                &s.name,
                s.listen.as_deref().unwrap_or("127.0.0.1:7780"),
                tx.clone(),
            )),
            "file" => handles.push(sieveplate_senses::spawn_file_tail(
                &s.name,
                std::path::PathBuf::from(s.path.as_deref().unwrap_or("./events.in")),
                tx.clone(),
            )),
            "modbus" => handles.push(sieveplate_senses::spawn_modbus_tcp(
                &s.name,
                sieveplate_senses::ModbusConfig {
                    addr: s.listen.clone().unwrap_or_default(),
                    unit_id: s.unit_id.unwrap_or(1),
                    address: s.address.unwrap_or(0),
                    count: s.registers.unwrap_or(1),
                    period_ms: s.period_ms.unwrap_or(1000),
                },
                tx.clone(),
            )),
            other => return Err(anyhow!("unknown sense kind '{other}'")),
        }
    }
    drop(tx);

    let routes: Vec<SignalRoute> = spec
        .routes
        .iter()
        .filter_map(|r| {
            if !r.from.starts_with("sense:") {
                return None;
            }
            let sense_name = r.from["sense:".len()..].to_string();
            let target = sieveplate_core::parse_port(&r.to, &host.host, "core").ok()?;
            Some(SignalRoute {
                sense_name,
                target,
                msg_kind: r.name.clone(),
            })
        })
        .collect();

    let pump = SensePump::new(
        rx,
        Arc::new(host.fabric.clone()),
        routes,
        Some(host.event_log()),
    );
    let pump_handle = tokio::spawn(pump.run());

    // Request/reply API last: it reports ready only once everything above
    // (recovery, cells, links, senses) is up.
    let api = match &spec.api {
        Some(cfg) => {
            // Per-node override (cluster nodes share one spec).
            let mut cfg = cfg.clone();
            if let Ok(l) = std::env::var("SIEVE_API_LISTEN") {
                if !l.trim().is_empty() {
                    cfg.listen = l;
                    cfg.validate()
                        .map_err(|e| anyhow!("SIEVE_API_LISTEN: {e}"))?;
                }
            }
            let cfg = &cfg;
            let token = crate::api::token_from_env(cfg)?;
            let carrier = crate::api::HttpCarrier::new(token.as_deref(), peer_tls);
            let api = Some(
                crate::api::serve(
                    cfg.clone(),
                    host.host.clone(),
                    host.fabric.clone(),
                    token,
                    cluster.clone(),
                    {
                        let h = host.clone();
                        let node = cluster.as_ref().map(|c| c.node.clone());
                        Arc::new(move || {
                            let mut t = crate::metrics_cmd::render(&h.metrics_snapshot(), "prometheus")
                                .unwrap_or_default();
                            t.push_str("# TYPE sieveplate_up gauge\nsieveplate_up 1\n");
                            if let Some(n) = &node {
                                t.push_str(&format!(
                                    "# TYPE sieveplate_cluster_owned_cells gauge\nsieveplate_cluster_owned_cells {}\n",
                                    n.owned_count()
                                ));
                                let s = n.save_stats();
                                t.push_str(&format!(
                                    "# TYPE sieveplate_cluster_undelivered_messages gauge\nsieveplate_cluster_undelivered_messages {}\n",
                                    n.undelivered()
                                ));
                                let m = n.move_stats();
                                for (k, v) in [
                                    ("cells_moved_in", m.received),
                                    ("cells_moved_out", m.given),
                                    ("saved_calls", s.calls),
                                    ("save_batches", s.batches),
                                    ("save_batches_second_machine", s.second_machine),
                                    ("replica_fallbacks", s.fallbacks),
                                ] {
                                    t.push_str(&format!(
                                        "# TYPE sieveplate_cluster_{k}_total counter\nsieveplate_cluster_{k}_total {v}\n"
                                    ));
                                }
                            }
                            t
                        })
                    },
                    https,
                )
                .await?,
            );
            // Open for clients, so open for the other nodes' messages.
            match (&cluster, &api_url) {
                (Some(c), Some(u)) => {
                    c.node.serve_peers(u, Arc::new(carrier)).await?;
                    if rebalance_on()? {
                        cluster_tasks.push(c.node.start_balancing(""));
                    }
                }
                (Some(_), None) => tracing::warn!(
                    "cluster: without SIEVE_API_URL, other nodes cannot bring messages for this node's cells (they wait), nor share cells out with it"
                ),
                _ => {}
            }
            api
        }
        None => None,
    };

    Ok(Booted {
        host,
        sense_handles: handles,
        pump_handle,
        network,
        api,
        cluster: cluster.map(|c| c.node),
        cluster_tasks,
    })
}

pub async fn run_file(file: &str, root: &str) -> Result<()> {
    let spec = read_spec(file)?;
    // Refuse a newer data format before anything is written (plan record).
    sieveplate_engine::check_data_format(std::path::Path::new(root))?;

    // Record the plan first (apply semantics).
    {
        let plan = make_plan(&spec, root)?;
        let store = PlanStore::open(root)?;
        let h = store.record(&plan)?;
        println!("\u{2713} applied closure {} (plan {h})", plan.closure);
    }

    let booted = boot_from_spec(&spec, root).await?;
    for c in &spec.cells {
        println!("\u{2713} cell {}/{} <{}>", c.vat, c.name, c.template);
    }
    if let Some(n) = &booted.network {
        println!("\u{2713} listening on {} (secure link)", n.local_addr);
    }
    if let Some(a) = &booted.api {
        println!("\u{2713} API on {}://{}", a.scheme, a.local_addr);
    }
    for s in &spec.senses {
        println!("\u{2713} sense {} (kind={})", s.name, s.kind);
    }

    println!("Sieveplate running \u{2014} Ctrl-C to stop");
    // Ctrl-C or SIGTERM (systemd, docker stop): both shut down cleanly.
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        r = tokio::signal::ctrl_c() => r?,
        _ = term.recv() => {}
    }

    println!("shutting down\u{2026}");
    teardown(booted).await;
    println!("\u{2713} clean shutdown (state persisted, rollback available)");
    Ok(())
}

/// The web search add-on's runtime config when the spec turns it on. The
/// API key is read from the environment variable the spec names, here, at
/// boot; it is never stored in the spec or the plan.
pub fn web_search_config(
    spec: &SystemSpec,
) -> Result<Option<sieveplate_cells::web_search::WebSearchConfig>> {
    use sieveplate_cells::web_search::{Provider, WebSearchConfig, BRAVE_ENDPOINT};
    let Some(w) = spec.web_search_on() else {
        return Ok(None);
    };
    let provider: Provider = w.provider.parse().map_err(|e: String| anyhow!(e))?;
    let api_key = match w.api_key_env.as_deref() {
        Some(var) => Some(std::env::var(var).map_err(|_| {
            anyhow!("web search add-on: environment variable {var} (api_key_env) is not set")
        })?),
        None => None,
    };
    let endpoint = match (provider, &w.endpoint) {
        (_, Some(e)) => e.clone(),
        (Provider::Brave, None) => BRAVE_ENDPOINT.into(),
        (Provider::Searxng, None) => {
            return Err(anyhow!("web search add-on: searxng needs endpoint"))
        }
    };
    Ok(Some(WebSearchConfig {
        provider,
        endpoint,
        api_key,
        max_results: w.max_results,
        timeout: std::time::Duration::from_millis(w.timeout_ms),
        max_queries_per_minute: w.max_queries_per_minute,
    }))
}

fn dedup_vats(spec: &SystemSpec) -> Vec<String> {
    let mut vats: Vec<String> = spec.cells.iter().map(|c| c.vat.clone()).collect();
    // The add-on's vat exists whenever the section does, also when it is
    // switched off, so a search cell kept from an earlier run can be
    // recovered (and refuse searches).
    if let Some(w) = &spec.web_search {
        vats.push(w.vat.clone());
    }
    vats.push("core".into());
    vats.sort();
    vats.dedup();
    vats
}
