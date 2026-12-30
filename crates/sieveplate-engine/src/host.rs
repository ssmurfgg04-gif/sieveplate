//! **sieveplate-engine** — Layer 4: the Cell Instantiation Engine
//! ("the Membrane").
//!
//! A [`Host`] owns vats, cells, the fabric, the content store and the event
//! log. Lifecycle API (mirroring the spec):
//! - `create_cell`   — instantiate from a content-addressed template
//! - `destroy_cell`  — terminate
//! - `snapshot_cell` — persist state → content hash
//! - `restore_cell`  — rebuild from a snapshot hash
//! - `scale_to_zero` — evict an idle cell (stub keeps live references)
//! - `wake`          — force-restore a sleeping cell and measure latency
//!
//! Performance targets from the 2026 spec: cell creation/wake in the
//! sub-millisecond range in-process; scale-to-zero < 10 ms.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::migration::MigrationRegistry;
use crate::proc_cell::ProcCellManager;
use crate::relay::RelayService;
use crate::replication::ReplicationLedger;
use crate::timer_service::{SystemClock, TimerFence, TimerService};
#[cfg(feature = "wasm")]
use crate::wasm_cell::WasmCellManager;
use sieveplate_cells::builtin_registry;
use sieveplate_core::{
    parse_port, spawn_vat, Cap, CapTable, CellError, DurableTimer, Envelope, Metrics, OutboxRelay,
    Port, Promises, RecoveredStub, Rights, TimerQueue, Transaction, TransactionCoordinator,
    TransactionParticipant, TransactionPhase, VatCtrl, VatDeps, VatHandle, VatStatus,
};
use sieveplate_fabric::Fabric;
use sieveplate_jail::SandboxPolicy;
use sieveplate_store::{ContentStore, EventLog, EventRecord, Hash};

/// Cell isolation mode. `thread` (default): classic in-vat actor.
/// `process`: a jailed OS process (seccomp + Landlock + mediated pipe).
/// `wasm`: a Wasmtime WASI instance (ABI v1, one turn per instance).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Isolation {
    #[default]
    Thread,
    Process,
    Wasm,
}

/// Declarative capability grant: `to` is a port path, rights are names.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapSpec {
    pub to: String,
    pub rights: Vec<String>,
}

/// Everything needed to instantiate one cell.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellSpec {
    pub name: String,
    pub vat: String,
    pub template: String,
    #[serde(default)]
    pub caps: Vec<CapSpec>,
    /// Idle duration before scale-to-zero (ms). None = never sleeps.
    #[serde(default)]
    pub sleep_after_ms: Option<u64>,
    #[serde(default = "default_persist")]
    pub persist_on_turn: bool,
    #[serde(default)]
    pub max_restarts: u32,
    /// `thread` (default) or `process` (jailed OS process).
    #[serde(default)]
    pub isolation: Isolation,
    /// Sandbox policy for process cells (ignored for thread cells).
    #[serde(default)]
    pub sandbox: SandboxPolicy,
    /// Per-turn audit level of non-durable turns: `full` (default),
    /// `sampled:N` or `none`. Durable turns always write their commit
    /// record.
    #[serde(default)]
    pub audit: sieveplate_core::AuditLevel,
}

impl CellSpec {
    /// The cell's acknowledgement durability class (maps onto
    /// `persist_on_turn`): `Fast` acks after the in-memory turn, `Durable`
    /// acks after the group-committed, fsynced turn record.
    pub fn durability(&self) -> sieveplate_core::Durability {
        sieveplate_core::Durability::from_persist_on_turn(self.persist_on_turn)
    }

    /// Builder-style setter for the durability class.
    pub fn with_durability(mut self, d: sieveplate_core::Durability) -> Self {
        self.persist_on_turn = d.persist_on_turn();
        self
    }
}

fn default_persist() -> bool {
    true
}

/// A portable cell bundle produced by [`Host::export_cell`] and consumed by
/// [`Host::import_cell`]. Serializable: this is the wire format for
/// cross-host relocation (the ctl layer posts it to the target host).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellExport {
    pub vat: String,
    pub cell: sieveplate_core::VatCellExport,
    /// Snapshot bytes; the CAS hash (`cell.snapshot_hash`) must verify.
    pub bytes: Vec<u8>,
}

impl CellExport {
    /// Fill in the hash of the state, if it was left out.
    pub(crate) fn hash_state(&mut self) -> Result<(), CellError> {
        if self.cell.snapshot_hash.is_empty() {
            self.cell.snapshot_hash = sieveplate_store::snapshot_hash(&self.bytes)?;
        }
        Ok(())
    }
}

/// Host configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostConfig {
    pub host: String,
    #[serde(default = "default_vats")]
    pub vats: Vec<String>,
    #[serde(default = "default_mailbox")]
    pub mailbox_capacity: usize,
    /// Worker executable for process cells. Defaults to the current exe
    /// (the `sieve` binary supports `sieve __worker`).
    #[serde(default)]
    pub worker_exe: Option<PathBuf>,
    /// Graceful shutdown (default): let in-flight turns finish (drain).
    /// When false, `shutdown` HARD-STOPS vats — in-flight turns are
    /// dropped mid-flight, replies never sent (crash semantics).
    #[serde(default = "default_drain")]
    pub drain_on_shutdown: bool,
    /// Storm admission control: per-vat limit on senders blocked waiting
    /// for mailbox space. Beyond it `deliver` fails fast with
    /// `CellError::Overloaded` (retryable). Default
    /// [`DEFAULT_MAX_BLOCKED_SENDERS`].
    #[serde(default = "default_max_blocked")]
    pub max_blocked_senders_per_vat: usize,
}

pub use sieveplate_fabric::DEFAULT_MAX_BLOCKED_SENDERS;

fn default_max_blocked() -> usize {
    DEFAULT_MAX_BLOCKED_SENDERS
}

impl HostConfig {
    /// A config with every field at its default (one `core` vat).
    pub fn named(host: impl Into<String>) -> Self {
        HostConfig {
            host: host.into(),
            vats: default_vats(),
            mailbox_capacity: default_mailbox(),
            worker_exe: None,
            drain_on_shutdown: default_drain(),
            max_blocked_senders_per_vat: DEFAULT_MAX_BLOCKED_SENDERS,
        }
    }
}

impl Default for HostConfig {
    fn default() -> Self {
        HostConfig::named("local")
    }
}

fn default_drain() -> bool {
    true
}

fn default_vats() -> Vec<String> {
    vec!["core".to_string()]
}

fn default_mailbox() -> usize {
    1024
}

/// Background scrubber settings (off unless [`Host::start_scrubber`] is
/// called, e.g. from a spec's `[scrub]` table).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScrubConfig {
    /// Seconds between the end of one pass and the start of the next.
    #[serde(default = "default_scrub_interval")]
    pub interval_s: u64,
    /// Byte-rate limit for re-hashing (0 = unthrottled).
    #[serde(default = "default_scrub_rate")]
    pub bytes_per_sec: u64,
    /// Move corrupt objects to `objects/quarantine/`.
    #[serde(default)]
    pub quarantine: bool,
}

fn default_scrub_interval() -> u64 {
    3600
}

fn default_scrub_rate() -> u64 {
    8 << 20
}

/// Periodic garbage-collection settings (off unless [`Host::start_gc`] is
/// called, e.g. from a spec's `[gc]` table).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GcConfig {
    /// Seconds between the end of one pass and the start of the next.
    #[serde(default = "default_gc_interval")]
    pub interval_s: u64,
    /// Keep only the newest N snapshot revisions per cell in the log
    /// reachability scan (same meaning as `sieve store gc
    /// --keep-snapshots`); `None` keeps every revision the log names.
    #[serde(default)]
    pub keep_snapshots: Option<usize>,
}

fn default_gc_interval() -> u64 {
    86400
}

type ScrubberHandle = (
    Arc<std::sync::atomic::AtomicBool>,
    std::thread::JoinHandle<()>,
);

/// Status of one cell slot (active or sleeping).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellStatus {
    pub name: String,
    pub vat: String,
    pub state: String,
}

/// A running host.
pub struct Host {
    pub host: String,
    pub fabric: Fabric,
    pub store: Arc<ContentStore>,
    pub log: Arc<EventLog>,
    pub metrics: Arc<Metrics>,
    pub registry: Arc<sieveplate_core::TemplateRegistry>,
    /// Process-cell backing store (empty unless process cells exist).
    pub procs: Arc<ProcCellManager>,
    /// WASM-cell backing store (empty unless wasm cells exist).
    #[cfg(feature = "wasm")]
    pub wasms: Arc<WasmCellManager>,
    pub timers: Arc<Mutex<TimerQueue>>,
    pub migrations: MigrationRegistry,
    pub replication: Arc<Mutex<ReplicationLedger>>,
    /// Durable outbox relay: retries committed-but-undelivered envelopes
    /// and recovers them from the event log on boot.
    pub relay: Arc<RelayService>,
    /// Durable two-phase-commit coordinator ledger.
    pub transactions: Arc<Mutex<TransactionCoordinator>>,
    /// Durable timer firing service over the persisted TimerQueue.
    pub timer_service: Arc<TimerService>,
    /// Per-peer admission policy (SA-09), installed on the fabric.
    pub peer_gate: Arc<crate::peer_gate::HostPeerGate>,
    /// SA-10: policy applied to capability tables of imported cells.
    pub cap_import_policy: std::sync::RwLock<crate::peer_gate::CapImportPolicy>,
    /// Live template versions (hot upgrade, see `versioning`).
    pub versions: crate::versioning::LiveTemplates,
    drain_on_shutdown: bool,
    vats: Vec<(String, VatHandle)>,
    scrubber: Mutex<Option<ScrubberHandle>>,
    compactor: Mutex<Option<ScrubberHandle>>,
    gc_worker: Mutex<Option<ScrubberHandle>>,
    /// Objects found unreachable by the last GC pass; a later pass deletes
    /// only objects still unreachable then (see `gc_pass`).
    gc_candidates: Arc<Mutex<std::collections::HashSet<String>>>,
    /// See [`Host::name_lock`].
    names: [tokio::sync::Mutex<()>; 64],
    boot_table: Arc<BootTable>,
}

/// The newest on-disk data format this build reads. Bump it whenever a
/// change makes data unreadable to the previous release, and keep reading
/// every older format (the upgrade gate, `scripts/upgrade-check.sh`, tests
/// the last releases' data in CI).
///
/// Format 3 has states of process and WebAssembly cells stored as what
/// changed (`sieveplate_store::patchchain`), and checkpoints of many cells
/// in segments (`recovery::put_checkpoint_table`). A directory is marked
/// with it just before the first of those is written, so one that never
/// holds any can still be opened by a build that reads up to format 2.
pub const DATA_FORMAT: u32 = 3;
/// What a new directory is marked with.
const FIRST_FORMAT: u32 = 2;

/// `<root>/FORMAT`: which data format a directory holds and which build
/// wrote it last.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct DataFormat {
    pub format: u32,
    pub written_by: String,
}

/// Refuse a data directory written in a NEWER format than this build
/// reads (a downgrade), with a message that says so, instead of failing
/// later on an unreadable record. Records the format for directories that
/// have none yet (anything written before this check is format 2 or
/// older, and readable).
pub fn check_data_format(root: &Path) -> Result<(), CellError> {
    let path = root.join("FORMAT");
    let mut here = DataFormat {
        format: FIRST_FORMAT,
        written_by: env!("CARGO_PKG_VERSION").to_string(),
    };
    match std::fs::read(&path) {
        Ok(b) => {
            let found: DataFormat = serde_json::from_slice(&b).map_err(|e| {
                CellError::Store(format!(
                    "{}: unreadable data format marker: {e}",
                    path.display()
                ))
            })?;
            if found.format > DATA_FORMAT {
                return Err(CellError::Store(format!(
                    "{} holds data format {} (written by sieveplate {}); this build ({}) reads up to \
                     format {DATA_FORMAT}. Run a newer sieveplate, or restore a backup taken before \
                     the upgrade. The data was not changed.",
                    root.display(),
                    found.format,
                    found.written_by,
                    here.written_by
                )));
            }
            here.format = here.format.max(found.format);
            if found == here {
                return Ok(());
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    std::fs::create_dir_all(root)?;
    mark_data_format(root, &here)
}

fn mark_data_format(root: &Path, format: &DataFormat) -> Result<(), CellError> {
    use std::io::Write as _;
    let tmp = root.join("FORMAT.tmp");
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(&serde_json::to_vec(format).map_err(|e| CellError::Store(e.to_string()))?)?;
    f.sync_all()?;
    std::fs::rename(&tmp, root.join("FORMAT"))?;
    std::fs::File::open(root)?.sync_all()?;
    Ok(())
}

/// Mark `root` with [`DATA_FORMAT`], if it is not yet: to be called before
/// anything is written there that an older build cannot read.
pub(crate) fn raise_data_format(root: &Path) -> Result<(), CellError> {
    // Cells and the log compactor may get here at the same time.
    static ONE: Mutex<()> = Mutex::new(());
    let _one = ONE.lock().unwrap_or_else(|p| p.into_inner());
    // (Refuses a directory from a newer build.)
    check_data_format(root)?;
    let found: DataFormat = serde_json::from_slice(&std::fs::read(root.join("FORMAT"))?)
        .map_err(|e| CellError::Store(e.to_string()))?;
    if found.format == DATA_FORMAT {
        return Ok(());
    }
    mark_data_format(
        root,
        &DataFormat {
            format: DATA_FORMAT,
            ..found
        },
    )
}

/// Lets states be stored as what changed, once the directory is marked so
/// that an older build leaves it alone.
pub(crate) struct ChangesAllowed {
    root: PathBuf,
    marked: Mutex<bool>,
}

impl ChangesAllowed {
    fn new(root: &Path) -> Self {
        Self {
            root: root.into(),
            marked: Mutex::new(false),
        }
    }

    /// May a state be stored as what changed? Marks the directory first.
    pub(crate) fn yes(&self) -> bool {
        let mut marked = self.marked.lock().unwrap_or_else(|p| p.into_inner());
        if !*marked {
            match raise_data_format(&self.root) {
                Ok(()) => *marked = true,
                Err(e) => tracing::warn!(error = %e, "data format not marked: states stay whole"),
            }
        }
        *marked
    }
}

impl Host {
    /// Boot a host: store + log + registry + fabric + vats.
    pub fn start(cfg: HostConfig, root: impl AsRef<Path>) -> Result<Self, CellError> {
        let root = root.as_ref().to_path_buf();
        for v in &cfg.vats {
            sieveplate_core::validate_name("vat", v)?;
        }
        check_data_format(&root)?;
        let store = Arc::new(ContentStore::open(root.join("objects"))?);
        let log = Arc::new(EventLog::open(root.join("events.jsonl"))?);
        let metrics = Arc::new(Metrics::new());
        let registry = Arc::new(builtin_registry());
        let promises = Promises::new();
        let fabric = Fabric::new(cfg.host.clone(), promises);
        fabric.set_max_blocked_senders(cfg.max_blocked_senders_per_vat);
        fabric.set_metrics(Arc::clone(&metrics));

        // Durable outbox relay. Recovery runs BEFORE the vats spawn: it
        // re-queues committed-but-undelivered envelopes from the previous
        // run and reports each vat's durable outbox sequence watermark, so
        // new commits never reuse an `oseq`.
        let relay = RelayService::new(
            cfg.host.clone(),
            Arc::clone(&store),
            Arc::clone(&log),
            Arc::new(fabric.clone()),
            Arc::clone(&metrics),
        );
        // The log is read once, for all that has to be known from it.
        let records = log.records()?;
        let outbox_seq = relay.recover_from(&records)?;
        let mut dedup_seeds: HashMap<&str, Vec<String>> = std::thread::scope(|sc| {
            let of_vat = |v| {
                let (records, store) = (&records, &store);
                sc.spawn(move || crate::compaction::dedup_keys(records, store, v))
            };
            let started: Vec<_> = cfg.vats.iter().map(|v| (v.as_str(), of_vat(v))).collect();
            let done = started.into_iter().map(|(v, t)| (v, t.join()));
            done.map(|(v, keys)| (v, keys.unwrap_or_default()))
                .collect()
        });
        let mut timer_fence = TimerFence::default();
        records.iter().for_each(|r| timer_fence.see(r));
        let boot_table = BootTable::start(records, &store);
        {
            // Weak: links outlive a crashed host's log handle otherwise.
            let relay = Arc::downgrade(&relay);
            fabric.set_receipt_sink(Box::new(move |from, keys| {
                if let Some(r) = relay.upgrade() {
                    r.receipts_arrived(from, &keys);
                }
            }));
        }

        let transactions = Arc::new(Mutex::new(TransactionCoordinator::open(
            root.join("transactions.json"),
        )?));
        let oracle: Arc<dyn Fn(&str) -> sieveplate_core::TxVerdict + Send + Sync> = {
            let coord = Arc::clone(&transactions);
            Arc::new(move |id: &str| {
                use sieveplate_core::{TransactionPhase as P, TxVerdict as V};
                match coord
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get(id)
                    .map(|t| t.phase)
                {
                    Some(P::Committed) => V::Committed,
                    Some(P::Aborted) => V::Aborted,
                    Some(P::Preparing) | Some(P::Prepared) => V::Pending,
                    None => V::Unknown,
                }
            })
        };
        let mut vats = Vec::new();
        for name in &cfg.vats {
            let handle = spawn_vat(VatDeps {
                idle_hook: None,
                host: cfg.host.clone(),
                name: name.clone(),
                store: Arc::clone(&store),
                // per-vat log shard: own chain, own writer; durable
                // flushes join the host-wide fsync coordinator's rounds
                log: Arc::new(log.for_shard(name)?),
                metrics: Arc::clone(&metrics),
                fabric: Arc::new(fabric.clone()),
                registry: Arc::clone(&registry),
                promises: Arc::new(fabric.promises().clone()),
                mailbox_capacity: cfg.mailbox_capacity,
                relay: Some(Arc::clone(&relay) as Arc<dyn OutboxRelay>),
                outbox_seq_start: outbox_seq.get(name).copied().unwrap_or(0),
                tx_oracle: Some(Arc::clone(&oracle)),
                dedup_seed: dedup_seeds.remove(name.as_str()).unwrap_or_default(),
            });
            fabric.attach_local_vat(name, handle.sender());
            vats.push((name.clone(), handle));
        }

        let _ = log.append(
            "host.boot",
            vec![
                ("host".into(), cfg.host.clone()),
                ("vats".into(), cfg.vats.join(",")),
            ],
        );

        let worker_exe = cfg
            .worker_exe
            .clone()
            .unwrap_or_else(|| std::env::current_exe().unwrap_or_else(|_| PathBuf::from("sieve")));
        let procs = Arc::new(ProcCellManager::new(Arc::clone(&store), worker_exe));
        let changes = Arc::new(ChangesAllowed::new(&root));
        procs.set_changes(Arc::clone(&changes));
        #[cfg(feature = "wasm")]
        let wasms = {
            let w = Arc::new(WasmCellManager::new(
                Arc::clone(&store),
                &root,
                Arc::clone(&metrics),
            ));
            w.set_log(Arc::clone(&log));
            w.set_relay(&relay);
            w.set_changes(changes);
            w
        };
        procs.set_log(Arc::clone(&log));
        procs.set_relay(&relay);
        let timers = Arc::new(Mutex::new(TimerQueue::open(root.join("timers.json"))?));
        let replication = Arc::new(Mutex::new(ReplicationLedger::open(
            root.join("replication.json"),
        )?));

        // Coordinator recovery: in-doubt transactions (Preparing/Prepared)
        // resolve to ABORT — safe by 2PC, because the commit decision is
        // recorded in the ledger only after every participant acknowledged
        // prepare. Undo messages are best-effort: participants without a
        // stash treat them as no-ops.
        {
            let coord = Arc::clone(&transactions);
            let fabric = fabric.clone();
            tokio::spawn(async move {
                let in_doubt = coord.lock().unwrap_or_else(|p| p.into_inner()).recover();
                for tx in in_doubt {
                    tracing::warn!(tx = %tx.id, "aborting in-doubt transaction from the previous run");
                    let decided = coord
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .abort(&tx.id);
                    // Nobody hears of a decision that is not on disk: while
                    // the ledger still says "in doubt", a retry of the
                    // transaction could commit it.
                    if let Err(e) = decided {
                        tracing::error!(tx = %tx.id, error = %e, "abort not saved; the transaction stays in doubt");
                        continue;
                    }
                    for p in &tx.participants {
                        if let Ok(port) = parse_port(&p.port, "", "") {
                            let _ = fabric
                                .call(
                                    port,
                                    Envelope::KIND_TX_ABORT,
                                    tx.id.as_bytes().to_vec(),
                                    Duration::from_secs(5),
                                )
                                .await;
                        }
                    }
                }
            });
        }

        // Durable timer firing: the queue survived on disk; this re-arms
        // it (timers scheduled before a restart fire after it) and fires
        // due deadlines at-least-once.
        let timer_service = TimerService::with_fence(
            cfg.host.clone(),
            Arc::clone(&timers),
            Arc::new(fabric.clone()),
            Arc::clone(&log),
            Arc::clone(&metrics),
            Arc::new(SystemClock::default()),
            timer_fence,
        );
        timer_service.go();

        // Retry loop for everything recovered above plus anything a vat
        // hands over mid-run (dead peer, host down). Its handle is kept in
        // the service so shutdown can stop it and release the event log.
        relay.go();

        // SA-09: authenticated peers are admitted per control kind.
        let peer_gate = Arc::new(crate::peer_gate::HostPeerGate::open(
            Arc::clone(&transactions),
            root.join("peer_gate.json"),
        ));
        fabric.set_peer_gate(Arc::clone(&peer_gate) as Arc<dyn sieveplate_fabric::PeerGate>);

        // Wall-clock limit on outstanding promises (capability-session
        // checklist): anything pending longer than the limit is broken.
        crate::capsession::spawn_promise_reaper(fabric.promises().clone());

        Ok(Host {
            host: cfg.host,
            fabric,
            store,
            log,
            metrics,
            registry,
            procs,
            #[cfg(feature = "wasm")]
            wasms,
            timers,
            migrations: MigrationRegistry::default(),
            replication,
            transactions,
            timer_service,
            relay,
            peer_gate,
            cap_import_policy: std::sync::RwLock::new(Default::default()),
            versions: Default::default(),
            drain_on_shutdown: cfg.drain_on_shutdown,
            vats,
            scrubber: Mutex::new(None),
            compactor: Mutex::new(None),
            gc_worker: Mutex::new(None),
            gc_candidates: Arc::new(Mutex::new(std::collections::HashSet::new())),
            names: std::array::from_fn(|_| Default::default()),
            boot_table,
        })
    }

    pub(crate) fn vat_handle(&self, vat: &str) -> Result<&VatHandle, CellError> {
        self.vats
            .iter()
            .find(|(n, _)| n == vat)
            .map(|(_, h)| h)
            .ok_or_else(|| CellError::NotFound(format!("vat '{vat}'")))
    }

    pub fn schedule_timer(&self, timer: DurableTimer) -> Result<(), CellError> {
        self.timers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .schedule(timer)
    }

    pub fn due_timers(&self, now_ms: u128) -> Vec<DurableTimer> {
        self.timers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .due(now_ms)
    }

    /// Convenience wrapper: schedule a durable timer `delay_ms` from now.
    /// `target` is a port path ("host/vat/cell" or shorter with defaults).
    pub fn schedule_timer_after(
        &self,
        idempotency_key: impl Into<String>,
        delay_ms: u128,
        target: impl Into<String>,
        kind: impl Into<String>,
        payload: Vec<u8>,
    ) -> Result<DurableTimer, CellError> {
        let timer = DurableTimer {
            id: format!(
                "tm-{}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos()
            ),
            deadline_ms: sieveplate_core::now_ms() + delay_ms,
            target: target.into(),
            kind: kind.into(),
            payload,
            idempotency_key: idempotency_key.into(),
            firing_epoch: 0,
        };
        self.schedule_timer(timer.clone())?;
        Ok(timer)
    }

    pub fn cancel_timer(&self, id: &str) -> Result<bool, CellError> {
        self.timers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .cancel(id)
    }

    pub fn remove_fired_timer(&self, id: &str) -> Result<(), CellError> {
        self.timers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .remove_fired(id)
    }

    /// Two-phase-commit coordinator: drive the participant protocol over
    /// the fabric and record the decision durably in the ledger.
    ///
    /// The caller supplies, per participant, the rollback snapshot hash the
    /// participant must be able to restore to (typically `snapshot_cell`
    /// taken BEFORE the work turns). Work happens in ordinary committed
    /// turns before `transact`; prepare holds the rollback point, commit
    /// applies the decision, abort restores.
    ///
    /// Crash semantics: the ledger decision (abort while in-doubt; commit
    /// only after every prepare ack) is fsynced BEFORE participants learn
    /// of it, and boot recovery aborts anything left in-doubt — so a crash
    /// at any point resolves to abort-or-commit, never both. An `Err` that
    /// does not say "aborted" (the ledger could not be written) leaves it
    /// undecided: call again with the same key, or a restart aborts it. A
    /// participant that could not undo is named in the error; it still
    /// holds its rollback point and undoes after its next restart. Commit
    /// messages are best-effort: a lost one only leaks the participant's
    /// in-memory stash (the ledger stays authoritative).
    pub async fn transact(
        &self,
        idempotency_key: impl Into<String>,
        participants: Vec<TransactionParticipant>,
        timeout: Duration,
    ) -> Result<Transaction, CellError> {
        let tx = {
            let mut coord = self.transactions.lock().unwrap_or_else(|p| p.into_inner());
            coord.begin(idempotency_key, participants)?
        };
        match tx.phase {
            // Idempotent retry: this transaction already resolved.
            TransactionPhase::Committed => return Ok(tx),
            TransactionPhase::Aborted => {
                return Err(CellError::Other(format!(
                    "transaction {} was aborted",
                    tx.id
                )))
            }
            TransactionPhase::Preparing | TransactionPhase::Prepared => {}
        }

        // Prepare phase: hold the rollback point at every participant.
        let mut acked = 0;
        let mut refusal: Option<String> = None;
        for p in &tx.participants {
            let port = parse_port(&p.port, &self.host, "")?;
            let payload = format!("{}\n{}", tx.id, p.rollback_hash).into_bytes();
            match self
                .fabric
                .call(port, Envelope::KIND_TX_PREPARE, payload, timeout)
                .await
            {
                Ok(reply) if reply == b"ok" => acked += 1,
                Ok(other) => {
                    refusal = Some(format!(
                        "participant {} replied non-ok ({} bytes)",
                        p.port,
                        other.len()
                    ));
                    break;
                }
                Err(e) => {
                    refusal = Some(format!("participant {} refused prepare: {e}", p.port));
                    break;
                }
            }
        }
        if let Some(reason) = refusal {
            {
                let mut coord = self.transactions.lock().unwrap_or_else(|p| p.into_inner());
                coord.abort(&tx.id)?;
            }
            let undo = |p: &TransactionParticipant| {
                let (fabric, id) = (self.fabric.clone(), tx.id.clone());
                let port = parse_port(&p.port, &self.host, "");
                async move {
                    fabric
                        .call(
                            port?,
                            Envelope::KIND_TX_ABORT,
                            id.as_bytes().to_vec(),
                            timeout,
                        )
                        .await
                }
            };
            let mut not_undone = String::new();
            for p in &tx.participants[..acked] {
                if let Err(e) = undo(p).await {
                    tracing::warn!(tx = %tx.id, port = %p.port, error = %e, "participant not undone");
                    not_undone += &format!("; {} not undone yet: {e}", p.port);
                }
            }
            // The one that did not say "ok" may only have been late, and
            // then it holds a rollback point too. Nothing waits for it.
            tokio::spawn(undo(&tx.participants[acked]));
            self.metrics.count("tx_aborted");
            return Err(CellError::Other(format!(
                "transaction {} aborted: {reason}{not_undone}",
                tx.id
            )));
        }

        // Decision: durable in the ledger before participants learn of it.
        let committed = {
            let mut coord = self.transactions.lock().unwrap_or_else(|p| p.into_inner());
            let epoch = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as u64;
            coord.commit_prepared(&tx.id, epoch)?
        };
        // Apply the decision (best-effort; see the crash-semantics note).
        for p in &committed.participants {
            if let Ok(port) = parse_port(&p.port, &self.host, "") {
                let _ = self
                    .fabric
                    .call(
                        port,
                        Envelope::KIND_TX_COMMIT,
                        committed.id.as_bytes().to_vec(),
                        timeout,
                    )
                    .await;
            }
        }
        self.metrics.count("tx_committed");
        Ok(committed)
    }

    /// Ledger lookup (tests and operators).
    pub fn transaction(&self, id: &str) -> Option<Transaction> {
        self.transactions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(id)
    }

    /// Create a cell from a template, with capability grants.
    /// `isolation = Process` spawns a jailed OS process instead;
    /// `isolation = Wasm` instantiates a Wasmtime WASI module (template
    /// must be `wasm:<path>` or `cas:<hash>`, ADR-0008).
    ///
    /// On return the cell is on disk: a crash or a power cut does not undo
    /// it. Creates and destroys that wait at the same time share one sync.
    /// If the record cannot be saved the error says so, and the cell goes
    /// again (as with any failed fsync, the record may still have reached
    /// the disk). To make many cells one after another, use
    /// [`Host::create_cell_deferred`] or `VatCtrl::CreateMany`.
    pub async fn create_cell(&self, spec: &CellSpec) -> Result<(), CellError> {
        self.create_cell_deferred(spec).await?;
        let saved = self.saved(&spec.vat).await;
        self.kept_if(saved, &spec.vat, &spec.name).await
    }

    /// Held while a thread cell is logged and put into its vat, or taken
    /// out: two steps for a new cell, and a removal of its predecessor must
    /// not come between them, or the log ends with it. Not held for the sync.
    async fn name_lock(&self, vat: &str, name: &str) -> tokio::sync::MutexGuard<'_, ()> {
        use std::hash::{Hash as _, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        (vat, name).hash(&mut h);
        self.names[h.finish() as usize % self.names.len()]
            .lock()
            .await
    }

    /// Wait until what `vat` and this host have logged is on disk. Off the
    /// async workers; calls that overlap share the sync.
    async fn saved(&self, vat: &str) -> Result<(), CellError> {
        let log = self.log.for_shard(vat)?;
        tokio::task::spawn_blocking(move || log.flush())
            .await
            .map_err(|e| CellError::Other(format!("log sync task: {e}")))?
            .map_err(CellError::from)
    }

    /// The end of making a cell: it goes again if it was not `saved`.
    async fn kept_if(
        &self,
        saved: Result<(), CellError>,
        vat: &str,
        name: &str,
    ) -> Result<(), CellError> {
        let Err(e) = saved else {
            return Ok(());
        };
        tracing::error!(cell = %name, vat = %vat, error = %e, "cell not saved");
        // (Refused if the vat's own log has failed. That vat saves nothing
        // more until the host is started again, and then the cell is gone.)
        let _ = self.remove_cell(vat, name).await;
        Err(CellError::Store(format!("cell not saved: {e}")))
    }

    /// [`Host::create_cell`] without waiting for the disk: the cell is on
    /// disk with the next durable write in its vat, or the next
    /// `log.flush()`. For many cells made one after another, and for
    /// callers that save something in the cell right away.
    pub async fn create_cell_deferred(&self, spec: &CellSpec) -> Result<(), CellError> {
        // Names become path components (wasm-state/<vat>/<cell>, proc
        // state): reject traversal before anything touches disk (SA-04).
        sieveplate_core::validate_name("vat", &spec.vat)?;
        sieveplate_core::validate_name("cell", &spec.name)?;
        if spec.isolation == Isolation::Wasm {
            #[cfg(feature = "wasm")]
            {
                let caps = spec
                    .caps
                    .iter()
                    .map(|c| {
                        Ok(Cap {
                            target: sieveplate_core::parse_port(&c.to, &self.host, &spec.vat)?,
                            rights: Rights::parse(&c.rights)?,
                        })
                    })
                    .collect::<Result<Vec<Cap>, CellError>>()?;
                self.log_proc_spec(spec, "wasm")?;
                let created = self
                    .wasms
                    .create(
                        &self.fabric,
                        spec.name.clone(),
                        spec.vat.clone(),
                        spec.template.clone(),
                        caps,
                        None,
                    )
                    .await;
                if let Err(e) = created {
                    self.log_spec_rollback(&spec.vat, &spec.name);
                    return Err(e);
                }
                let _ = self.log.append(
                    "cell.create",
                    vec![
                        ("cell".into(), spec.name.clone()),
                        ("template".into(), spec.template.clone()),
                        ("isolation".into(), "wasm".into()),
                    ],
                );
                return Ok(());
            }
            #[cfg(not(feature = "wasm"))]
            {
                return Err(CellError::Other(
                    "wasm isolation requires the `wasm` feature".into(),
                ));
            }
        }
        if spec.isolation == Isolation::Process {
            let caps = spec
                .caps
                .iter()
                .map(|c| {
                    Ok(Cap {
                        target: sieveplate_core::parse_port(&c.to, &self.host, &spec.vat)?,
                        rights: Rights::parse(&c.rights)?,
                    })
                })
                .collect::<Result<Vec<Cap>, CellError>>()?;
            self.log_proc_spec(spec, "process")?;
            let created = self
                .procs
                .create_as(
                    &self.fabric,
                    spec.name.clone(),
                    spec.vat.clone(),
                    spec.template.clone(),
                    caps,
                    spec.sandbox.clone(),
                    None,
                    spec.persist_on_turn,
                )
                .await;
            if let Err(e) = created {
                self.log_spec_rollback(&spec.vat, &spec.name);
                return Err(e);
            }
            let _ = self.log.append(
                "cell.create",
                vec![
                    ("cell".into(), spec.name.clone()),
                    ("template".into(), spec.template.clone()),
                    ("isolation".into(), "process".into()),
                ],
            );
            return Ok(());
        }
        let cell = self.registry.build(&spec.template)?;
        let mut table = CapTable::default();
        for c in &spec.caps {
            let target = sieveplate_core::parse_port(&c.to, &self.host, &spec.vat)?;
            let rights = Rights::parse(&c.rights)?;
            table.insert(Cap { target, rights });
        }
        let policy = sieveplate_core::SleepPolicy {
            after_idle_ms: spec.sleep_after_ms,
            persist_on_turn: spec.persist_on_turn,
            audit: spec.audit,
            ..Default::default()
        };
        let restart = sieveplate_core::RestartPolicy {
            max_restarts: spec.max_restarts,
            ..Default::default()
        };
        // The spec record goes in BEFORE the inject so a fast first turn's
        // `turn.ok` can never precede it in the log (replay ignores
        // snapshots for cells it has no spec for).
        let _name = self.name_lock(&spec.vat, &spec.name).await;
        self.log_spec(
            &spec.vat,
            &spec.name,
            &spec.template,
            spec.persist_on_turn,
            spec.sleep_after_ms,
            &table,
            spec.audit,
        )?;
        let (tx, rx) = oneshot::channel();
        let sent = self
            .vat_handle(&spec.vat)?
            .ctrl(VatCtrl::Inject {
                name: spec.name.clone(),
                template: spec.template.clone(),
                cell,
                caps: table,
                policy,
                restart,
                reply: tx,
            })
            .await;
        let done = match sent {
            Ok(()) => rx
                .await
                .map_err(|_| CellError::VatClosed(spec.vat.clone()))
                .and_then(|r| r),
            Err(e) => Err(e),
        };
        if let Err(e) = done {
            self.log_spec_rollback(&spec.vat, &spec.name);
            return Err(e);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn log_spec(
        &self,
        vat: &str,
        name: &str,
        template: &str,
        persist_on_turn: bool,
        sleep_after_ms: Option<u64>,
        caps: &CapTable,
        audit: sieveplate_core::AuditLevel,
    ) -> Result<(), CellError> {
        with_spec_json(
            vat,
            name,
            template,
            persist_on_turn,
            sleep_after_ms,
            caps,
            audit,
            |json| {
                self.log.append_attrs(
                    crate::recovery::KIND_SPEC,
                    &[("vat", vat), ("cell", name), ("spec", json)],
                )?;
                Ok(())
            },
        )
    }

    /// Spec record for a process/wasm cell: the whole `CellSpec` as JSON so
    /// caps and sandbox policy can be rebuilt after a restart.
    fn log_proc_spec(&self, spec: &CellSpec, isolation: &str) -> Result<(), CellError> {
        let cellspec = serde_json::to_string(spec)
            .map_err(|e| CellError::Store(format!("cell spec encode failed: {e}")))?;
        let stored = crate::recovery::StoredSpec {
            vat: spec.vat.clone(),
            name: spec.name.clone(),
            template: spec.template.clone(),
            persist_on_turn: true,
            sleep_after_ms: spec.sleep_after_ms,
            caps: String::new(),
            isolation: Some(isolation.into()),
            cellspec: Some(cellspec),
            audit: Default::default(),
            max_restarts: spec.max_restarts,
        };
        let json = serde_json::to_string(&stored)
            .map_err(|e| CellError::Store(format!("spec encode failed: {e}")))?;
        self.log.append(
            crate::recovery::KIND_SPEC,
            vec![
                ("vat".into(), spec.vat.clone()),
                ("cell".into(), spec.name.clone()),
                ("spec".into(), json),
            ],
        )?;
        Ok(())
    }

    /// The inject failed after its spec record was logged: retract it so
    /// recovery does not resurrect a cell that never existed.
    fn log_spec_rollback(&self, vat: &str, name: &str) {
        let _ = self.log.append(
            "cell.destroy",
            vec![("cell".into(), name.into()), ("vat".into(), vat.into())],
        );
    }

    /// [`Self::cell_table`], from what the start of this host has read of
    /// the log, if that is still there.
    async fn table_at_boot(&self) -> Result<crate::recovery::CellTable, CellError> {
        let Some((next, made)) = self.boot_table.take() else {
            return self.cell_table();
        };
        let (log, store) = (Arc::clone(&self.log), Arc::clone(&self.store));
        let table = tokio::task::spawn_blocking(move || {
            let mut table = made
                .join()
                .map_err(|_| CellError::Other("reading the cell table failed".into()))??;
            let since = log.records_since(next)?;
            if since
                .iter()
                .any(|r| r.kind == crate::recovery::KIND_CHECKPOINT)
            {
                return crate::recovery::table_from_records(&since, &store);
            }
            table.apply(&since);
            Ok(table)
        });
        match table.await {
            Ok(Ok(t)) => Ok(t),
            // As if it had never been made.
            _ => self.cell_table(),
        }
    }

    /// Current cell table as replayed from the log (latest checkpoint, if
    /// any, plus everything after it).
    pub fn cell_table(&self) -> Result<crate::recovery::CellTable, CellError> {
        // Read only from the newest checkpoint on (review N3): the
        // checkpoint table already holds everything before it.
        let records = match self.log.latest_in_shard(crate::recovery::KIND_CHECKPOINT)? {
            Some(ck) => self.log.records_since(ck.seq)?,
            None => self.log.records()?,
        };
        crate::recovery::table_from_records(&records, &self.store)
    }

    /// Write the replayed cell table to the store and log a
    /// `cells.checkpoint` record pointing at it. Durable on return. After
    /// this, compacting the event log with `keep_from_seq` no higher than
    /// the checkpoint record's seq loses no cell information.
    pub fn checkpoint_cells(&self) -> Result<Hash, CellError> {
        let previous = self
            .log
            .latest_in_shard(crate::recovery::KIND_CHECKPOINT)?
            .as_ref()
            .and_then(crate::recovery::checkpoint_table_hash)
            .map(str::to_string);
        let table = self.cell_table()?;
        let h = crate::recovery::put_checkpoint_table(&self.store, &table, previous.as_deref())?;
        self.log.append(
            crate::recovery::KIND_CHECKPOINT,
            vec![("table".into(), h.clone())],
        )?;
        self.log.flush()?;
        Ok(h)
    }

    /// Runtime root (parent of the object store directory).
    pub(crate) fn runtime_root(&self) -> PathBuf {
        self.store
            .root_dir()
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."))
    }

    /// One scrub pass now: re-hash every object reachable from the log,
    /// sidecars, the current cell table and their closure.
    pub fn scrub_now(
        &self,
        opts: &sieveplate_store::scrub::ScrubOptions,
    ) -> Result<sieveplate_store::scrub::ScrubReport, CellError> {
        scrub_pass(&self.runtime_root(), &self.store, &self.metrics, opts, None)
    }

    /// Start the rate-limited background scrubber (off by default). It
    /// reads the log read-only (no handle pinned) and stops on shutdown.
    pub fn start_scrubber(&self, cfg: ScrubConfig) {
        use std::sync::atomic::{AtomicBool, Ordering};
        self.stop_scrubber();
        let stop = Arc::new(AtomicBool::new(false));
        let (store, metrics, root) = (
            Arc::clone(&self.store),
            Arc::clone(&self.metrics),
            self.runtime_root(),
        );
        let flag = Arc::clone(&stop);
        let opts = sieveplate_store::scrub::ScrubOptions {
            quarantine: cfg.quarantine,
            bytes_per_sec: (cfg.bytes_per_sec > 0).then_some(cfg.bytes_per_sec),
        };
        let spawned = std::thread::Builder::new()
            .name("store-scrubber".into())
            .spawn(move || {
                while !flag.load(Ordering::Relaxed) {
                    match scrub_pass(&root, &store, &metrics, &opts, Some(&flag)) {
                        Ok(r) if !r.is_clean() => tracing::error!(
                            corrupt = r.corrupt.len(),
                            unreadable = r.unreadable.len(),
                            quarantined = r.quarantined.len(),
                            "scrub found damaged objects"
                        ),
                        Ok(r) => tracing::debug!(
                            checked = r.checked,
                            bytes = r.bytes,
                            "scrub pass clean"
                        ),
                        Err(e) => tracing::warn!(error = %e, "scrub pass failed"),
                    }
                    let until = Instant::now() + Duration::from_secs(cfg.interval_s);
                    while Instant::now() < until && !flag.load(Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_millis(50));
                    }
                }
            });
        match spawned {
            Ok(h) => {
                *self.scrubber.lock().unwrap_or_else(|p| p.into_inner()) = Some((stop, h));
            }
            Err(e) => tracing::warn!(error = %e, "could not start scrubber"),
        }
    }

    /// Stop the background scrubber, if running, and wait for it.
    pub fn stop_scrubber(&self) {
        let taken = self
            .scrubber
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some((stop, h)) = taken {
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            let _ = h.join();
        }
    }

    /// Safe log compaction: checkpoint the cell table, carry outbox
    /// watermarks and receiver dedup keys forward, then compact with
    /// `keep_from_seq` clamped to `min(requested, latest checkpoint, oldest
    /// unacked relay send, oldest open tx.prepared)`. The report says which
    /// bound applied. See [`crate::compaction`].
    pub fn compact_log(
        &self,
        requested: u64,
    ) -> Result<crate::compaction::CompactionReport, CellError> {
        let pending = self.relay.pending_outboxes();
        let report =
            crate::compaction::compact_safely(&self.log, &self.store, requested, &pending)?;
        tracing::info!(
            requested,
            keep_from_seq = report.plan.keep_from_seq,
            deleted = report.segments_deleted,
            reason = %report.plan.reason(),
            "event log compacted"
        );
        Ok(report)
    }

    /// Start background auto-compaction (off by default, mirrors the
    /// scrubber): every `interval`, if the event log exceeds
    /// `threshold_bytes`, run one safe compaction pass (checkpoint and
    /// clamp rules in [`crate::compaction`] still bound what may be
    /// deleted). Stops on shutdown.
    pub fn start_auto_compaction(&self, interval: Duration, threshold_bytes: u64) {
        use std::sync::atomic::{AtomicBool, Ordering};
        self.stop_auto_compaction();
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let (log, store, relay) = (
            Arc::clone(&self.log),
            Arc::clone(&self.store),
            Arc::clone(&self.relay),
        );
        let spawned = std::thread::Builder::new()
            .name("log-compactor".into())
            .spawn(move || {
                while !flag.load(Ordering::Relaxed) {
                    let until = Instant::now() + interval;
                    while Instant::now() < until && !flag.load(Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_millis(50));
                    }
                    if flag.load(Ordering::Relaxed) {
                        break;
                    }
                    if log.total_bytes() > threshold_bytes {
                        let pending = relay.pending_outboxes();
                        match crate::compaction::compact_safely(&log, &store, u64::MAX, &pending) {
                            Ok(r) => tracing::info!(
                                deleted = r.segments_deleted,
                                keep_from_seq = r.plan.keep_from_seq,
                                reason = %r.plan.reason(),
                                "auto compaction done"
                            ),
                            Err(e) => tracing::warn!(error = %e, "auto compaction failed"),
                        }
                    }
                }
            });
        match spawned {
            Ok(h) => {
                *self.compactor.lock().unwrap_or_else(|p| p.into_inner()) = Some((stop, h));
            }
            Err(e) => tracing::warn!(error = %e, "could not start auto compaction"),
        }
    }

    /// Stop background auto-compaction, if running, and wait for it.
    pub fn stop_auto_compaction(&self) {
        let taken = self
            .compactor
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some((stop, h)) = taken {
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            let _ = h.join();
        }
    }

    /// One garbage-collection pass now, using the same reachability
    /// rules as `sieve store gc` (log, sidecars, closure, plus the
    /// current cell table). Returns `(objects removed, bytes freed)` for
    /// objects this pass deleted.
    ///
    /// Live-host safety: the CLI form holds the log flock with the host
    /// stopped, so its reachability snapshot cannot go stale. A running
    /// host cannot offer that barrier, so this pass confirms across two
    /// consecutive passes: objects found unreachable are recorded, and a
    /// later pass deletes only objects still unreachable then. This
    /// greatly reduces risk, but it is not a perfect crash-window proof:
    /// if a turn's bytes were flushed to the store but its naming log
    /// record is still missing on the confirming pass (crash between store
    /// flush and log append, or pause/manual short-interval GC), the
    /// object could still be deleted. Default 24h interval makes this
    /// unlikely. Deferred (pending) objects are additionally skipped by
    /// the store's own `gc`.
    pub fn gc_now(&self, keep_snapshots: Option<usize>) -> Result<(usize, u64), CellError> {
        gc_pass(
            &self.runtime_root(),
            &self.store,
            &self.log,
            &self.metrics,
            &self.gc_candidates,
            keep_snapshots,
        )
    }

    /// Start periodic garbage collection (off by default, mirrors the
    /// scrubber and the auto-compactor): one `gc_now` pass every
    /// `cfg.interval_s` seconds. Stops on shutdown.
    pub fn start_gc(&self, cfg: GcConfig) {
        use std::sync::atomic::{AtomicBool, Ordering};
        self.stop_gc();
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let (store, log, metrics, root, candidates) = (
            Arc::clone(&self.store),
            Arc::clone(&self.log),
            Arc::clone(&self.metrics),
            self.runtime_root(),
            Arc::clone(&self.gc_candidates),
        );
        let spawned = std::thread::Builder::new()
            .name("store-gc".into())
            .spawn(move || {
                while !flag.load(Ordering::Relaxed) {
                    match gc_pass(
                        &root,
                        &store,
                        &log,
                        &metrics,
                        &candidates,
                        cfg.keep_snapshots,
                    ) {
                        Ok((removed, freed)) if removed > 0 => {
                            tracing::info!(removed, freed, "gc pass deleted unreachable objects")
                        }
                        Ok(_) => tracing::debug!("gc pass clean"),
                        Err(e) => tracing::warn!(error = %e, "gc pass failed"),
                    }
                    let until = Instant::now() + Duration::from_secs(cfg.interval_s);
                    while Instant::now() < until && !flag.load(Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_millis(50));
                    }
                }
            });
        match spawned {
            Ok(h) => {
                *self.gc_worker.lock().unwrap_or_else(|p| p.into_inner()) = Some((stop, h));
            }
            Err(e) => tracing::warn!(error = %e, "could not start gc"),
        }
    }

    /// Stop periodic garbage collection, if running, and wait for it.
    pub fn stop_gc(&self) {
        let taken = self
            .gc_worker
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some((stop, h)) = taken {
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            let _ = h.join();
        }
    }

    /// One synchronous auto-compaction decision: compact now iff the
    /// log exceeds `threshold_bytes`. Returns whether a pass ran.
    /// (The background task is a loop of this check on an interval.)
    pub fn maybe_auto_compact_once(&self, threshold_bytes: u64) -> bool {
        if self.log.total_bytes() > threshold_bytes {
            match self.compact_log(u64::MAX) {
                Ok(_) => true,
                Err(e) => {
                    tracing::warn!(error = %e, "auto compaction pass failed");
                    false
                }
            }
        } else {
            false
        }
    }

    /// Rebuild a process or wasm cell from its logged `CellSpec`, seeding it
    /// with its last durable state when there is one. `Ok(true)` = restored
    /// from state, `Ok(false)` = fresh (never persisted anything).
    async fn recover_out_of_vat(
        &self,
        stored: &crate::recovery::StoredSpec,
        snap: Option<&str>,
    ) -> Result<bool, RecoverOov> {
        let json = stored
            .cellspec
            .as_deref()
            .ok_or_else(|| RecoverOov::Failed("spec record has no cellspec".into()))?;
        let spec: CellSpec = serde_json::from_str(json)
            .map_err(|e| RecoverOov::Failed(format!("cellspec decode: {e}")))?;
        let state = match snap {
            Some(h) => Some((
                h.to_string(),
                sieveplate_store::read_state(&self.store, h)
                    .map_err(|e| RecoverOov::Failed(e.to_string()))?
                    .ok_or(RecoverOov::MissingSnapshot)?,
            )),
            None => None,
        };
        let caps = spec
            .caps
            .iter()
            .map(|c| {
                Ok(Cap {
                    target: sieveplate_core::parse_port(&c.to, &self.host, &spec.vat)?,
                    rights: Rights::parse(&c.rights)?,
                })
            })
            .collect::<Result<Vec<Cap>, CellError>>()
            .map_err(|e| RecoverOov::Failed(e.to_string()))?;
        let restored = state.is_some();
        let res = match spec.isolation {
            Isolation::Wasm => {
                #[cfg(feature = "wasm")]
                {
                    self.wasms
                        .create_at(
                            &self.fabric,
                            spec.name.clone(),
                            spec.vat.clone(),
                            spec.template.clone(),
                            caps,
                            state.map(|(h, b)| (b, Some(h))),
                        )
                        .await
                        .map(|_| ())
                }
                #[cfg(not(feature = "wasm"))]
                {
                    let _ = (caps, state, snap);
                    Err(CellError::Other(
                        "wasm isolation requires the `wasm` feature".into(),
                    ))
                }
            }
            Isolation::Process => self
                .procs
                .create_as(
                    &self.fabric,
                    spec.name.clone(),
                    spec.vat.clone(),
                    spec.template.clone(),
                    caps,
                    spec.sandbox.clone(),
                    state.map(|(h, b)| (b, Some(h))),
                    spec.persist_on_turn,
                )
                .await
                .map(|_| ()),
            Isolation::Thread => {
                return Err(RecoverOov::Failed("thread cell in out-of-vat path".into()))
            }
        };
        res.map_err(|e| RecoverOov::Failed(e.to_string()))?;
        Ok(restored)
    }

    /// Resolve journaled 2PC participants against the local coordinator
    /// ledger. Committed → retire the journal entry. Aborted / undecided →
    /// re-arm the rollback point and send the abort the dead coordinator
    /// could not. Unknown to the ledger → leave armed (remote coordinator).
    async fn recover_prepared(
        &self,
        prepared: &std::collections::BTreeMap<String, String>,
        coords: &std::collections::BTreeMap<String, String>,
        rep: &mut crate::recovery::RecoveryReport,
    ) {
        let mut undecided: Vec<InDoubt> = Vec::new();
        for (k, rollback) in prepared {
            // k = "vat/cell/tx"; cell names may not contain '/', tx ids are
            // the last segment.
            let mut it = k.splitn(3, '/');
            let (Some(vat), Some(cell), Some(tx)) = (it.next(), it.next(), it.next()) else {
                continue;
            };
            let Ok(handle) = self.vat_handle(vat) else {
                rep.failed.push((k.clone(), "vat not configured".into()));
                continue;
            };
            let phase = self
                .transactions
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(tx)
                .map(|t| t.phase);
            match phase {
                Some(TransactionPhase::Committed) => {
                    let _ = self.log.append(
                        "tx.done",
                        vec![
                            ("cell".into(), cell.into()),
                            ("vat".into(), vat.into()),
                            ("tx".into(), tx.into()),
                        ],
                    );
                    let _ = self.log.flush();
                    rep.tx_committed.push(k.clone());
                }
                None => {
                    let (rtx, rrx) = oneshot::channel();
                    let sent = handle
                        .ctrl(VatCtrl::RestoreStash {
                            tx: tx.into(),
                            cell: cell.into(),
                            rollback: rollback.clone(),
                            reply: rtx,
                        })
                        .await;
                    match sent {
                        Ok(()) => match rrx.await {
                            Ok(Ok(())) => {
                                let item = InDoubt {
                                    vat: vat.to_string(),
                                    cell: cell.to_string(),
                                    tx: tx.to_string(),
                                    coord: coords.get(k).cloned().unwrap_or_default(),
                                };
                                // Ask the coordinator's host. Resolved now,
                                // or left armed and retried in the background.
                                if try_resolve(&self.fabric, &self.host, &item).await {
                                    rep.tx_resolved_by_inquiry.push(k.clone());
                                } else {
                                    rep.tx_in_doubt.push(k.clone());
                                    undecided.push(item);
                                }
                            }
                            _ => rep.failed.push((k.clone(), "stash restore failed".into())),
                        },
                        Err(e) => rep.failed.push((k.clone(), e.to_string())),
                    }
                }
                Some(_) => {
                    // Decide on disk before anything is undone (see the
                    // recovery task in `start`, which does the same).
                    let decided = self
                        .transactions
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .abort(tx);
                    if let Err(e) = decided {
                        rep.failed
                            .push((k.clone(), format!("abort not saved: {e}")));
                        continue;
                    }
                    let (rtx, rrx) = oneshot::channel();
                    let sent = handle
                        .ctrl(VatCtrl::RestoreStash {
                            tx: tx.into(),
                            cell: cell.into(),
                            rollback: rollback.clone(),
                            reply: rtx,
                        })
                        .await;
                    let armed = matches!(sent, Ok(())) && matches!(rrx.await, Ok(Ok(())));
                    if !armed {
                        rep.failed.push((k.clone(), "stash restore failed".into()));
                        continue;
                    }
                    let r = self
                        .fabric
                        .call(
                            Port::new(&self.host, vat, cell),
                            Envelope::KIND_TX_ABORT,
                            tx.as_bytes().to_vec(),
                            Duration::from_secs(10),
                        )
                        .await;
                    match r {
                        Ok(_) => rep.tx_aborted.push(k.clone()),
                        Err(e) => rep.failed.push((k.clone(), format!("abort: {e}"))),
                    }
                }
            }
        }
        if !undecided.is_empty() {
            let fabric = self.fabric.clone();
            let me = self.host.clone();
            tokio::spawn(async move {
                // Retry until every coordinator has answered (or the host
                // shuts down and the runtime drops this task).
                while !undecided.is_empty() {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    let mut still = Vec::new();
                    for item in undecided {
                        if !try_resolve(&fabric, &me, &item).await {
                            still.push(item);
                        }
                    }
                    undecided = still;
                }
            });
        }
    }

    /// Register the sleeping cells of one vat, if their snapshots are there.
    async fn recover_asleep(
        &self,
        vat: &str,
        cells: Vec<(String, RecoveredStub)>,
        rep: &mut crate::recovery::RecoveryReport,
    ) -> Result<(), CellError> {
        let store = Arc::clone(&self.store);
        let (here, gone): (Vec<_>, Vec<_>) = tokio::task::spawn_blocking(move || {
            // One look on the disk each: several at a time.
            let workers = std::thread::available_parallelism().map_or(1, |n| n.get().min(8));
            let each = cells.len().div_ceil(workers).max(1);
            let there: Vec<bool> = std::thread::scope(|sc| {
                let look = |c: &[(String, RecoveredStub)]| {
                    c.iter()
                        .map(|(_, s)| store.has(&s.snapshot))
                        .collect::<Vec<bool>>()
                };
                let started: Vec<_> = (cells.chunks(each))
                    .map(|c| sc.spawn(move || look(c)))
                    .collect();
                let done = started
                    .into_iter()
                    .flat_map(|t| t.join().unwrap_or_default());
                done.collect()
            });
            let known = there.into_iter().chain(std::iter::repeat(false));
            cells.into_iter().zip(known).partition(|(_, there)| *there)
        })
        .await
        .map_err(|e| CellError::Other(format!("recovery: {e}")))?;
        rep.missing_snapshot
            .extend(gone.into_iter().map(|((k, _), _)| k));
        let (keys, stubs): (Vec<String>, Vec<RecoveredStub>) =
            here.into_iter().map(|(c, _)| c).unzip();
        let done = match self.vat_handle(vat)?.recover_stubs(stubs).await {
            Ok(d) => d,
            Err(e) => {
                let e = e.to_string();
                rep.failed.extend(keys.into_iter().map(|k| (k, e.clone())));
                return Ok(());
            }
        };
        for (k, r) in keys.into_iter().zip(done) {
            match r {
                Ok(()) => rep.recovered.push(k),
                Err(e) => rep.failed.push((k, e.to_string())),
            }
        }
        Ok(())
    }

    /// Restart recovery: re-register every thread cell that existed when
    /// the previous run stopped (or crashed), at its last committed
    /// snapshot. Call once, right after [`Host::start`] and before creating
    /// cells; cells already present are reported as failed, not replaced.
    pub async fn recover_cells(&self) -> Result<crate::recovery::RecoveryReport, CellError> {
        let table = self.table_at_boot().await?;
        let mut rep = crate::recovery::RecoveryReport::default();
        // Sleeping cells are only registered: many at a time.
        let mut asleep: BTreeMap<String, Vec<(String, RecoveredStub)>> = BTreeMap::new();
        for (k, e) in table.cells {
            let spec = e.spec;
            let fail = |rep: &mut crate::recovery::RecoveryReport, why: String| {
                rep.failed.push((k.clone(), why));
            };
            if spec.isolation.is_some() {
                match self.recover_out_of_vat(&spec, e.snap.as_deref()).await {
                    Ok(true) => rep.recovered.push(k),
                    Ok(false) => rep.fresh.push(k),
                    Err(RecoverOov::MissingSnapshot) => rep.missing_snapshot.push(k),
                    Err(RecoverOov::Failed(why)) => fail(&mut rep, why),
                }
                continue;
            }
            let vat = match self.vat_handle(&spec.vat) {
                Ok(v) => v,
                Err(_) => {
                    fail(&mut rep, format!("vat '{}' not configured", spec.vat));
                    continue;
                }
            };
            let caps: CapTable = match spec
                .decode_caps()
                .and_then(|b| bincode::deserialize(&b).map_err(|e| e.to_string()))
            {
                Ok(c) => c,
                Err(why) => {
                    fail(&mut rep, format!("caps decode: {why}"));
                    continue;
                }
            };
            let policy = sieveplate_core::SleepPolicy {
                after_idle_ms: spec.sleep_after_ms,
                persist_on_turn: spec.persist_on_turn,
                audit: spec.audit,
                ..Default::default()
            };
            match e.snap {
                Some(snapshot) => {
                    let stub = RecoveredStub {
                        name: spec.name,
                        template: spec.template,
                        caps,
                        policy,
                        snapshot,
                    };
                    asleep.entry(spec.vat).or_default().push((k, stub));
                }
                None => {
                    let (tx, rx) = oneshot::channel();
                    let cell = match self.registry.build(&spec.template) {
                        Ok(c) => c,
                        Err(err) => {
                            fail(&mut rep, format!("template: {err}"));
                            continue;
                        }
                    };
                    let sent = vat
                        .ctrl(VatCtrl::Inject {
                            name: spec.name.clone(),
                            template: spec.template.clone(),
                            cell,
                            caps,
                            policy,
                            restart: Default::default(),
                            reply: tx,
                        })
                        .await;
                    match sent {
                        Ok(()) => match rx.await {
                            Ok(Ok(())) => rep.fresh.push(k),
                            Ok(Err(err)) => fail(&mut rep, err.to_string()),
                            Err(_) => fail(&mut rep, "vat closed".into()),
                        },
                        Err(err) => fail(&mut rep, err.to_string()),
                    }
                }
            }
        }
        for (vat, cells) in asleep {
            self.recover_asleep(&vat, cells, &mut rep).await?;
        }
        self.recover_prepared(&table.prepared, &table.prepared_coord, &mut rep)
            .await;
        tracing::info!(
            recovered = rep.recovered.len(),
            fresh = rep.fresh.len(),
            missing = rep.missing_snapshot.len(),
            failed = rep.failed.len(),
            "cell recovery finished"
        );
        Ok(rep)
    }

    /// Migration export: a portable cell bundle — state bytes (already
    /// fsynced in this host's store), template, capability table and
    /// persist policy. Works for evicted cells (the stub carries the same
    /// metadata). The caller transfers `bytes` to the target host, which
    /// stores them with `ContentStore::put`; content addressing makes the
    /// hash match the integrity check.
    pub async fn export_cell(&self, vat: &str, name: &str) -> Result<CellExport, CellError> {
        let (tx, rx) = oneshot::channel();
        self.vat_handle(vat)?
            .ctrl(VatCtrl::ExportState {
                name: name.into(),
                reply: tx,
            })
            .await?;
        let cell = rx
            .await
            .map_err(|_| CellError::VatClosed(vat.to_string()))??;
        let bytes = sieveplate_store::get_snapshot(&self.store, &cell.snapshot_hash)?
            .ok_or_else(|| CellError::Store(format!("snapshot {} missing", cell.snapshot_hash)))?;
        Ok(CellExport {
            vat: vat.to_string(),
            cell,
            bytes,
        })
    }

    /// Export several cells of one vat in one step, without writing their
    /// snapshots to this host's content store: for a caller that makes them
    /// durable elsewhere. One result per name, in order.
    pub async fn export_states(
        &self,
        vat: &str,
        names: Vec<String>,
    ) -> Result<Vec<Result<CellExport, CellError>>, CellError> {
        Ok(self
            .vat_handle(vat)?
            .export_states(names)
            .await?
            .into_iter()
            .map(|r| {
                let (cell, bytes) = r?;
                let mut e = CellExport {
                    vat: vat.to_string(),
                    cell,
                    bytes,
                };
                e.hash_state()?;
                Ok(e)
            })
            .collect())
    }

    /// [`Self::export_states`], each in the form a cluster saves it in:
    /// with the cell's post, which is also returned. Without `hashed` the
    /// state's hash is left out: the save log has checksums of its own, and
    /// for a large state the hash takes longer than all the rest.
    pub(crate) async fn export_saved(
        &self,
        vat: &str,
        names: Vec<String>,
        hashed: bool,
    ) -> Result<Vec<Result<(Vec<u8>, sieveplate_core::Post), CellError>>, CellError> {
        let cells = self.vat_handle(vat)?.export_posts(names).await?;
        let one = |(state, post): (Result<_, CellError>, Option<sieveplate_core::Post>)| {
            let (cell, bytes) = state?;
            let mut e = CellExport {
                vat: vat.to_string(),
                cell,
                bytes,
            };
            if hashed {
                e.hash_state()?;
            }
            let mut b = crate::objtier::encode_export(&e)?;
            let t = crate::mail::Trailer {
                host: self.host.clone(),
                post: post.unwrap_or_default(),
            };
            t.append(&mut b)?;
            Ok((b, t.post))
        };
        Ok(cells.into_iter().map(one).collect())
    }

    /// Migration import: store the transferred bytes (hash must match —
    /// content addressing IS the integrity check), rebuild the cell with
    /// its migrated capability table and persist policy, and audit the
    /// arrival. Routing does NOT move automatically: the fabric learns the
    /// new owner when the source host destroys its copy and peers refresh.
    ///
    /// On return the cell is on disk here, so the source may go.
    pub async fn import_cell(&self, export: CellExport) -> Result<Hash, CellError> {
        let (vat, name) = (export.vat.clone(), export.cell.name.clone());
        let hash = self.import_cell_deferred(export).await?;
        let saved = self.saved(&vat).await;
        self.kept_if(saved, &vat, &name).await?;
        Ok(hash)
    }

    /// [`Host::import_cell`] without waiting for the disk, as
    /// [`Host::create_cell_deferred`].
    pub async fn import_cell_deferred(&self, export: CellExport) -> Result<Hash, CellError> {
        self.import_with(export, None).await
    }

    /// [`Self::import_cell_deferred`], to sleep when idle for this long.
    pub(crate) async fn import_with(
        &self,
        export: CellExport,
        after_idle_ms: Option<u64>,
    ) -> Result<Hash, CellError> {
        sieveplate_core::validate_name("vat", &export.vat)?;
        sieveplate_core::validate_name("cell", &export.cell.name)?;
        // Same chunking rule as the source, so the snapshot hash (manifest
        // hash for large states) is reproducible and doubles as the check.
        let h = sieveplate_store::put_snapshot(&self.store, &export.bytes)?;
        if h != export.cell.snapshot_hash {
            return Err(CellError::Store(format!(
                "migrated snapshot hash mismatch: got {h}, want {}",
                export.cell.snapshot_hash
            )));
        }
        let mut cell = self.registry.build(&export.cell.template)?;
        cell.restore(&export.bytes)?;
        let mut caps: CapTable = bincode::deserialize(&export.cell.caps)
            .map_err(|e| CellError::Store(format!("migrated caps decode failed: {e}")))?;
        // SA-10: imported authority is re-validated against THIS host's
        // policy; the snapshot hash proves integrity, not authority.
        let narrowed = self
            .cap_import_policy
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .apply(&mut caps);
        if narrowed > 0 {
            let _ = self.log.append(
                "cap.import_narrowed",
                vec![
                    ("cell".into(), export.cell.name.clone()),
                    ("vat".into(), export.vat.clone()),
                    ("n".into(), narrowed.to_string()),
                ],
            );
        }
        let policy = sieveplate_core::SleepPolicy {
            after_idle_ms,
            persist_on_turn: export.cell.persist_on_turn,
            audit: export.cell.audit,
            ..Default::default()
        };
        let _name = self.name_lock(&export.vat, &export.cell.name).await;
        self.log_spec(
            &export.vat,
            &export.cell.name,
            &export.cell.template,
            export.cell.persist_on_turn,
            after_idle_ms,
            &caps,
            export.cell.audit,
        )?;
        let (tx, rx) = oneshot::channel();
        let sent = self
            .vat_handle(&export.vat)?
            .ctrl(VatCtrl::Inject {
                name: export.cell.name.clone(),
                template: export.cell.template.clone(),
                cell,
                caps,
                policy,
                restart: Default::default(),
                reply: tx,
            })
            .await;
        let done = match sent {
            Ok(()) => rx
                .await
                .map_err(|_| CellError::VatClosed(export.vat.clone()))
                .and_then(|r| r),
            Err(e) => Err(e),
        };
        if let Err(e) = done {
            self.log_spec_rollback(&export.vat, &export.cell.name);
            return Err(e);
        }
        let _ = self.log.append(
            "cell.migrate_in",
            vec![
                ("cell".into(), export.cell.name.clone()),
                ("vat".into(), export.vat.clone()),
                ("hash".into(), h.clone()),
                ("template".into(), export.cell.template.clone()),
            ],
        );
        Ok(h)
    }

    /// Live version migration: deploy `tpl` as the current version of
    /// template `id`. Sleeping cells adopt it on their next wake, live
    /// cells at their next turn boundary; state is converted by the
    /// template's `migrate` hook. Versions must increase.
    pub fn deploy_template(
        &self,
        id: &str,
        tpl: std::sync::Arc<dyn crate::versioning::VersionedTemplate>,
    ) -> Result<(), CellError> {
        let version = tpl.version();
        let prev = self.versions.deploy(&self.registry, id, tpl)?;
        let _ = self.log.append(
            "template.deploy",
            vec![
                ("template".into(), id.to_string()),
                ("version".into(), version.to_string()),
                (
                    "prev".into(),
                    prev.map(|v| v.to_string()).unwrap_or_default(),
                ),
            ],
        );
        Ok(())
    }

    /// Accept `__replica_put` bundles only from these hosts (SA-09).
    pub fn allow_replication_from(&self, hosts: &[&str]) {
        self.peer_gate.set_replication_sources(hosts);
    }

    /// Set the SA-10 capability import policy.
    pub fn set_cap_import_policy(&self, policy: crate::peer_gate::CapImportPolicy) {
        *self
            .cap_import_policy
            .write()
            .unwrap_or_else(|p| p.into_inner()) = policy;
    }

    fn is_wasm_cell(&self, vat: &str, name: &str) -> bool {
        #[cfg(feature = "wasm")]
        {
            self.wasms.is_wasm_cell(vat, name)
        }
        #[cfg(not(feature = "wasm"))]
        {
            let _ = (vat, name);
            false
        }
    }

    /// Destroy a cell (terminates it; content-addressed state remains).
    ///
    /// On return the removal is on disk: a crash or a power cut does not
    /// bring the cell back. A log that has failed refuses, and the cell
    /// stays. If only the sync fails the cell is gone here, and the error
    /// says that a restart may bring it back.
    pub async fn destroy_cell(&self, vat: &str, name: &str) -> Result<(), CellError> {
        self.destroy_cell_deferred(vat, name).await?;
        self.saved(vat).await.map_err(|e| {
            CellError::Store(format!(
                "removal of the cell not saved, a restart may bring it back: {e}"
            ))
        })
    }

    /// [`Host::destroy_cell`] without waiting for the disk: the removal is
    /// on disk with the next durable write in the vat, or the next
    /// `log.flush()`.
    pub async fn destroy_cell_deferred(&self, vat: &str, name: &str) -> Result<(), CellError> {
        if let Some(e) = self.log.failure() {
            return Err(e.into());
        }
        if self.is_wasm_cell(vat, name) || self.procs.is_proc_cell(vat, name) {
            self.log
                .append_attrs("cell.destroy", &[("cell", name), ("vat", vat)])?;
        }
        self.remove_cell(vat, name).await
    }

    /// Take a cell away. A thread cell's vat logs that itself, in the same
    /// step: whatever is logged for a new cell of the name comes after.
    async fn remove_cell(&self, vat: &str, name: &str) -> Result<(), CellError> {
        #[cfg(feature = "wasm")]
        if self.wasms.is_wasm_cell(vat, name) {
            return self.wasms.destroy(&self.fabric, vat, name);
        }
        if self.procs.is_proc_cell(vat, name) {
            return self.procs.destroy(vat, name).await;
        }
        let _name = self.name_lock(vat, name).await;
        let (tx, rx) = oneshot::channel();
        self.vat_handle(vat)?
            .ctrl(VatCtrl::Destroy {
                name: name.into(),
                reply: tx,
            })
            .await?;
        rx.await
            .map_err(|_| CellError::VatClosed(vat.to_string()))?
    }

    /// Snapshot a cell now; returns the content hash.
    pub async fn snapshot_cell(&self, vat: &str, name: &str) -> Result<Hash, CellError> {
        #[cfg(feature = "wasm")]
        if self.wasms.is_wasm_cell(vat, name) {
            let h = self.wasms.snapshot(vat, name)?;
            let _ = self.log.append(
                "cell.snapshot",
                vec![
                    ("cell".into(), name.into()),
                    ("vat".into(), vat.into()),
                    ("hash".into(), h.clone()),
                ],
            );
            return Ok(h);
        }
        if self.procs.is_proc_cell(vat, name) {
            let h = self.procs.snapshot(vat, name).await?;
            let _ = self.log.append(
                "cell.snapshot",
                vec![
                    ("cell".into(), name.into()),
                    ("vat".into(), vat.into()),
                    ("hash".into(), h.clone()),
                ],
            );
            return Ok(h);
        }
        let (tx, rx) = oneshot::channel();
        self.vat_handle(vat)?
            .ctrl(VatCtrl::Snapshot {
                name: name.into(),
                reply: tx,
            })
            .await?;
        let h = rx
            .await
            .map_err(|_| CellError::VatClosed(vat.to_string()))??;
        let _ = self.log.append(
            "cell.snapshot",
            vec![
                ("cell".into(), name.into()),
                ("vat".into(), vat.into()),
                ("hash".into(), h.clone()),
            ],
        );
        Ok(h)
    }

    /// Restore a cell from a snapshot hash (build + restore + inject).
    ///
    /// Capabilities are restored too: the grants recorded with that
    /// snapshot hash (from the cell it was taken from — survives
    /// `cell.destroy`), else the live spec of a cell with this name, else
    /// none. Use [`Host::restore_cell_with_caps`] to set them explicitly.
    pub async fn restore_cell(
        &self,
        vat: &str,
        name: &str,
        template: &str,
        hash: &Hash,
        persist_on_turn: bool,
    ) -> Result<(), CellError> {
        self.restore_cell_deferred(vat, name, template, hash, persist_on_turn)
            .await?;
        let saved = self.saved(vat).await;
        self.kept_if(saved, vat, name).await
    }

    /// [`Host::restore_cell`] without waiting for the disk, as
    /// [`Host::create_cell_deferred`].
    pub async fn restore_cell_deferred(
        &self,
        vat: &str,
        name: &str,
        template: &str,
        hash: &Hash,
        persist_on_turn: bool,
    ) -> Result<(), CellError> {
        let caps = self.caps_for_snapshot(vat, name, hash)?;
        self.restore_with_caps_deferred(vat, name, template, hash, persist_on_turn, caps)
            .await
    }

    /// Capability table recorded for a snapshot hash (see `restore_cell`).
    pub fn caps_for_snapshot(
        &self,
        vat: &str,
        name: &str,
        hash: &Hash,
    ) -> Result<CapTable, CellError> {
        let table = self.cell_table()?;
        let encoded = table.snap_caps.get(hash).cloned().or_else(|| {
            table
                .cells
                .get(&crate::recovery::key(vat, name))
                .map(|e| e.spec.caps.clone())
                .filter(|c| !c.is_empty())
        });
        let Some(encoded) = encoded else {
            return Ok(CapTable::default());
        };
        let probe = crate::recovery::StoredSpec {
            vat: vat.into(),
            name: name.into(),
            template: String::new(),
            persist_on_turn: false,
            sleep_after_ms: None,
            caps: encoded,
            isolation: None,
            cellspec: None,
            audit: Default::default(),
            max_restarts: 0,
        };
        let bytes = probe.decode_caps().map_err(CellError::Store)?;
        bincode::deserialize(&bytes)
            .map_err(|e| CellError::Store(format!("snapshot caps decode failed: {e}")))
    }

    /// `restore_cell` with an explicit capability table.
    pub async fn restore_cell_with_caps(
        &self,
        vat: &str,
        name: &str,
        template: &str,
        hash: &Hash,
        persist_on_turn: bool,
        caps: CapTable,
    ) -> Result<(), CellError> {
        self.restore_with_caps_deferred(vat, name, template, hash, persist_on_turn, caps)
            .await?;
        let saved = self.saved(vat).await;
        self.kept_if(saved, vat, name).await
    }

    async fn restore_with_caps_deferred(
        &self,
        vat: &str,
        name: &str,
        template: &str,
        hash: &Hash,
        persist_on_turn: bool,
        caps: CapTable,
    ) -> Result<(), CellError> {
        sieveplate_core::validate_name("vat", vat)?;
        sieveplate_core::validate_name("cell", name)?;
        // Chain-aware: `hash` may name a delta head (a `turn.ok` snap).
        let mut cell = self.registry.build(template)?;
        sieveplate_core::restore_from_store(&mut cell, &self.store, hash)?
            .ok_or_else(|| CellError::Store(format!("snapshot {hash} missing")))?;

        let policy = sieveplate_core::SleepPolicy {
            after_idle_ms: None,
            persist_on_turn,
            ..Default::default()
        };
        let _name = self.name_lock(vat, name).await;
        self.log_spec(
            vat,
            name,
            template,
            persist_on_turn,
            None,
            &caps,
            Default::default(),
        )?;
        let (tx, rx) = oneshot::channel();
        let sent = self
            .vat_handle(vat)?
            .ctrl(VatCtrl::Inject {
                name: name.into(),
                template: template.into(),
                cell,
                caps,
                policy,
                restart: Default::default(),
                reply: tx,
            })
            .await;
        let done = match sent {
            Ok(()) => rx
                .await
                .map_err(|_| CellError::VatClosed(vat.to_string()))
                .and_then(|r| r),
            Err(e) => Err(e),
        };
        if let Err(e) = done {
            self.log_spec_rollback(vat, name);
            return Err(e);
        }
        let _ = self.log.append(
            "cell.restore",
            vec![
                ("cell".into(), name.into()),
                ("vat".into(), vat.into()),
                ("hash".into(), hash.clone()),
            ],
        );
        Ok(())
    }

    /// Scale a cell to zero (evict → content-addressed snapshot).
    /// For process cells this KILLS the child OS process; the next message
    /// respawns it from the content store. Wasm cells are structurally at
    /// zero between turns; this clears the live state file.
    pub async fn scale_to_zero(&self, vat: &str, name: &str) -> Result<Hash, CellError> {
        #[cfg(feature = "wasm")]
        if self.wasms.is_wasm_cell(vat, name) {
            return self.wasms.scale_to_zero(vat, name);
        }
        if self.procs.is_proc_cell(vat, name) {
            return self.procs.scale_to_zero(vat, name).await;
        }
        let (tx, rx) = oneshot::channel();
        self.vat_handle(vat)?
            .ctrl(VatCtrl::Evict {
                name: name.into(),
                reply: tx,
            })
            .await?;
        rx.await
            .map_err(|_| CellError::VatClosed(vat.to_string()))?
    }

    /// Evict many thread cells as ONE batch (one store flush and one
    /// log flush for the whole set, via `VatCtrl::EvictMany`). Wasm and
    /// process cells in the list fall back to their per-cell paths.
    /// Results are in input order. Already-asleep thread cells report
    /// `Err(NotFound)` from the batch path (see `evict_batch`).
    pub async fn scale_to_zero_many(
        &self,
        vat: &str,
        names: &[String],
    ) -> Result<Vec<Result<Hash, CellError>>, CellError> {
        let mut results: Vec<Option<Result<Hash, CellError>>> =
            (0..names.len()).map(|_| None).collect();
        let mut thread_idx: Vec<usize> = Vec::new();
        for (i, name) in names.iter().enumerate() {
            if self.is_wasm_cell(vat, name) || self.procs.is_proc_cell(vat, name) {
                results[i] = Some(self.scale_to_zero(vat, name).await);
            } else {
                thread_idx.push(i);
            }
        }
        if !thread_idx.is_empty() {
            let batch: Vec<String> = thread_idx.iter().map(|&i| names[i].clone()).collect();
            let (tx, rx) = oneshot::channel();
            self.vat_handle(vat)?
                .ctrl(VatCtrl::EvictMany {
                    names: batch,
                    reply: tx,
                })
                .await?;
            let batch_results = rx
                .await
                .map_err(|_| CellError::VatClosed(vat.to_string()))?;
            for (slot, r) in thread_idx.into_iter().zip(batch_results) {
                results[slot] = Some(r);
            }
        }
        self.trim_allocator();
        Ok(results
            .into_iter()
            .map(|r| r.unwrap_or_else(|| Err(CellError::NotFound("unresolved".into()))))
            .collect())
    }

    /// Force-wake a sleeping (or absent-but-stubbed) cell via the
    /// kernel-level `__ping`; returns wake latency in microseconds.
    pub async fn wake(&self, vat: &str, name: &str) -> Result<u64, CellError> {
        #[cfg(feature = "wasm")]
        if self.wasms.is_wasm_cell(vat, name) {
            return self.wasms.wake(&self.fabric, vat, name).await;
        }
        if self.procs.is_proc_cell(vat, name) {
            return self.procs.wake(&self.fabric, vat, name).await;
        }
        let port = Port::new(&self.host, vat, name);
        let start = Instant::now();
        let reply = self
            .fabric
            .call(
                port,
                sieveplate_core::Envelope::KIND_PING,
                Vec::new(),
                Duration::from_secs(5),
            )
            .await?;
        if &reply != b"pong" {
            return Err(CellError::Other("unexpected ping reply".into()));
        }
        Ok(start.elapsed().as_micros() as u64)
    }

    /// Wake many cells in one vat control step (thread cells) or one
    /// by one (wasm/process cells). Returns per-cell wake latencies
    /// in microseconds (0 = already live), in input order.
    pub async fn wake_many(
        &self,
        vat: &str,
        names: &[String],
    ) -> Result<Vec<Result<u64, CellError>>, CellError> {
        let mut results: Vec<Option<Result<u64, CellError>>> =
            (0..names.len()).map(|_| None).collect();
        let mut thread_idx: Vec<usize> = Vec::new();
        for (i, name) in names.iter().enumerate() {
            if self.is_wasm_cell(vat, name) || self.procs.is_proc_cell(vat, name) {
                results[i] = Some(self.wake(vat, name).await);
            } else {
                thread_idx.push(i);
            }
        }
        if !thread_idx.is_empty() {
            let batch: Vec<String> = thread_idx.iter().map(|&i| names[i].clone()).collect();
            let (tx, rx) = oneshot::channel();
            self.vat_handle(vat)?
                .ctrl(VatCtrl::WakeMany {
                    names: batch,
                    reply: tx,
                })
                .await?;
            let batch_results = rx
                .await
                .map_err(|_| CellError::VatClosed(vat.to_string()))?;
            for (slot, r) in thread_idx.into_iter().zip(batch_results) {
                results[slot] = Some(r);
            }
        }
        Ok(results
            .into_iter()
            .map(|r| r.unwrap_or_else(|| Err(CellError::NotFound("unresolved".into()))))
            .collect())
    }

    /// Return free heap pages to the OS (Linux/glibc malloc_trim).
    /// After a mass eviction the allocator typically retains arenas
    /// that RSS accounting would otherwise charge to sleeping stubs.
    /// No-op on non-glibc targets.
    pub fn trim_allocator(&self) {
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        {
            extern "C" {
                fn malloc_trim(pad: usize) -> i32;
            }
            // SAFETY: glibc's `malloc_trim` takes a plain integer, has no
            // preconditions, is thread-safe (it locks every arena) and only
            // returns free heap pages to the OS; no Rust-visible memory
            // changes.
            unsafe {
                malloc_trim(0);
            }
        }
    }

    /// Typed metrics snapshot (counters + latency summaries) for this
    /// host process. Metrics are in-memory only: they reset on restart
    /// and are not readable from another process. Operators render this
    /// via `Host::metrics` in-process, or via `sieve metrics export`
    /// which boots a host from a spec in the CLI process (see
    /// `docs/observability.md`).
    pub fn metrics_snapshot(&self) -> sieveplate_core::MetricsSnapshot {
        self.metrics.snapshot()
    }

    /// Status of all vats + metrics snapshot.
    pub async fn status(&self) -> Result<(Vec<VatStatus>, serde_json::Value), CellError> {
        let mut out = Vec::new();
        for (_, h) in &self.vats {
            let (tx, rx) = oneshot::channel();
            h.ctrl(VatCtrl::Status { reply: tx }).await?;
            out.push(rx.await.map_err(|_| CellError::VatClosed(h.name.clone()))?);
        }
        Ok((out, self.metrics.snapshot_json()))
    }

    /// Process cells: (vat, name, running).
    pub fn proc_cells(&self) -> Vec<(String, String, bool)> {
        self.procs.list()
    }

    /// Flat list of cell slots for status output.
    pub async fn cells_status(&self) -> Vec<CellStatus> {
        let (vats, _) = self.status().await.unwrap_or_default();
        let mut out = Vec::new();
        for v in vats {
            for c in v.active {
                out.push(CellStatus {
                    name: c,
                    vat: v.name.clone(),
                    state: "active".into(),
                });
            }
            for c in v.sleeping {
                out.push(CellStatus {
                    name: c,
                    vat: v.name.clone(),
                    state: "sleeping".into(),
                });
            }
        }
        out
    }

    /// Shut the host down. Graceful by default (in-flight turns finish);
    /// with `drain_on_shutdown = false` vats are aborted mid-turn — the
    /// crash semantics the adversarial tests rely on.
    pub async fn shutdown(&self) {
        self.boot_table.end();
        self.stop_gc();
        self.stop_auto_compaction();
        self.stop_scrubber();
        // Stop the relay first: its task pins the event log flock, and no
        // delivery may race the durability drain below. Aborting mid-tick
        // is safe (at-least-once; the boot scan re-queues unmarked sends).
        self.timer_service.shutdown().await;
        self.relay.shutdown().await;
        // Best-effort durability drain before vats stop: any deferred
        // snapshot not yet fsynced would be lost on exit. Failures are
        // surfaced (the process may be going away regardless, but the
        // operator must know what did not reach disk).
        if let Err(e) = self.store.flush() {
            tracing::warn!(
                error = %e,
                "store flush during shutdown failed; unflushed deferred objects may be lost"
            );
        }
        for (_, h) in &self.vats {
            if !self.drain_on_shutdown {
                h.abort();
                continue;
            }
            let (tx, rx) = oneshot::channel();
            if h.ctrl(VatCtrl::Shutdown { reply: tx }).await.is_ok() {
                let _ = rx.await;
            }
        }
        // Pumps of process cells must not hold the log past shutdown.
        self.procs.close_log().await;
        // Kill any jailed workers too: crash, not drain.
        for (vat, name, _) in self.procs.list() {
            let _ = self.procs.destroy(&vat, &name).await;
        }
        // Wasm cells hold no OS resources; forget them (closing their
        // mailboxes so the blocking pumps end before runtime shutdown).
        #[cfg(feature = "wasm")]
        {
            for (vat, name, _) in self.wasms.list() {
                let _ = self.wasms.destroy(&self.fabric, &vat, &name);
            }
            self.wasms.wait_pumps(Duration::from_secs(5)).await;
        }
        let _ = self.log.append("host.shutdown", vec![]);
    }

    /// Access the event log (for Datalog queries over system history).
    pub fn event_log(&self) -> Arc<EventLog> {
        Arc::clone(&self.log)
    }
}

enum RecoverOov {
    MissingSnapshot,
    Failed(String),
}

/// A prepared participant whose coordinator is on another host.
struct InDoubt {
    vat: String,
    cell: String,
    tx: String,
    coord: String,
}

/// Ask the coordinator host how `item` ended and apply the answer locally.
/// `true` = resolved (journal retired by the participant's own commit/abort
/// path); `false` = no answer yet (coordinator unreachable or still deciding).
///
/// Unknown to the coordinator means presumed abort: a coordinator records
/// COMMIT only after every participant acked prepare, so a transaction it has
/// no record of can never have committed.
async fn try_resolve(fabric: &sieveplate_fabric::Fabric, me: &str, item: &InDoubt) -> bool {
    use sieveplate_core::TxVerdict;
    if item.coord.is_empty() || item.coord == me {
        return false;
    }
    let answer = fabric
        .call(
            Port::new(&item.coord, &item.vat, "__coord"),
            Envelope::KIND_TX_INQUIRE,
            item.tx.as_bytes().to_vec(),
            Duration::from_secs(3),
        )
        .await;
    let Ok(bytes) = answer else { return false };
    let Some(verdict) = TxVerdict::parse(&String::from_utf8_lossy(&bytes)) else {
        return false;
    };
    let kind = match verdict {
        TxVerdict::Committed => Envelope::KIND_TX_COMMIT,
        TxVerdict::Aborted | TxVerdict::Unknown => Envelope::KIND_TX_ABORT,
        TxVerdict::Pending => return false,
    };
    fabric
        .call(
            Port::new(me, &item.vat, &item.cell),
            kind,
            item.tx.as_bytes().to_vec(),
            Duration::from_secs(10),
        )
        .await
        .is_ok()
}

/// Idempotency keys this vat applied in earlier runs (`turn.ok` `dk`
/// attributes), oldest first, newest 100k only.
fn scrub_pass(
    root: &Path,
    store: &ContentStore,
    metrics: &Metrics,
    opts: &sieveplate_store::scrub::ScrubOptions,
    stop: Option<&std::sync::atomic::AtomicBool>,
) -> Result<sieveplate_store::scrub::ScrubReport, CellError> {
    let records = sieveplate_store::gcroots::read_log(root)?;
    let mut extra: Vec<String> = Vec::new();
    if let Ok(t) = crate::recovery::table_from_records(&records, store) {
        extra.extend(t.cells.values().filter_map(|e| e.snap.clone()));
        extra.extend(t.prepared.values().cloned());
    }
    let r = sieveplate_store::scrub::scrub_root(root, store, &extra, false, opts, stop)?;
    metrics.count("scrub_pass");
    for _ in &r.corrupt {
        metrics.count("scrub_corrupt");
    }
    Ok(r)
}

/// One GC pass over a live host, mirroring `sieve store gc`: verify the
/// log, replay the cell table, compute the reachable set with
/// `gcroots::compute_roots`, refuse when a root is unreadable, then hand
/// the set to `ContentStore::gc`. The difference from the CLI form is
/// the two-pass confirmation described on [`Host::gc_now`]: only objects
/// already recorded unreachable by an earlier pass (candidate set shared
/// through `candidates`) and still unreachable now are deleted, so an
/// object named by a record appended after the reachability snapshot is
/// kept. Returns `(objects removed, bytes freed)` deleted by this pass.
#[allow(clippy::too_many_arguments)]
fn gc_pass(
    root: &Path,
    store: &ContentStore,
    log: &EventLog,
    metrics: &Metrics,
    candidates: &Mutex<std::collections::HashSet<String>>,
    keep_snapshots: Option<usize>,
) -> Result<(usize, u64), CellError> {
    log.verify()?;
    let records = log.records()?;
    let table = crate::recovery::table_from_records(&records, store)?;
    let mut current: Vec<String> = table
        .cells
        .values()
        .filter_map(|e| e.snap.clone())
        .collect();
    current.extend(table.prepared.values().cloned());
    let rs =
        sieveplate_store::gcroots::compute_roots(root, store, &records, keep_snapshots, &current)?;
    if !rs.unreadable_roots.is_empty() {
        return Err(CellError::Store(format!(
            "refusing to gc: {} root object(s) unreadable/corrupt (first: {})",
            rs.unreadable_roots.len(),
            rs.unreadable_roots[0]
        )));
    }
    let all = store.list()?;
    let unreachable: std::collections::HashSet<String> = all
        .into_iter()
        .filter(|h| !rs.reachable.contains(h))
        .collect();
    let confirmed: std::collections::HashSet<String> = {
        let mut seen = candidates.lock().unwrap_or_else(|p| p.into_inner());
        let confirmed: std::collections::HashSet<String> =
            seen.intersection(&unreachable).cloned().collect();
        *seen = unreachable;
        confirmed
    };
    // Delete exactly the confirmed set: everything else stays reachable
    // for this pass by adding it to the keep set.
    let mut keep = rs.reachable;
    for h in store.list()? {
        if !confirmed.contains(&h) {
            keep.insert(h);
        }
    }
    metrics.count("gc_pass");
    // Fast path: nothing confirmed, skip the delete walk entirely.
    if confirmed.is_empty() {
        return Ok((0, 0));
    }
    let (removed, freed) = store.gc(&keep)?;
    metrics.bump("gc_removed", removed as u64);
    metrics.bump("gc_freed_bytes", freed);
    Ok((removed, freed))
}

/// The cell table of the log as it was when the host started, made in the
/// background from the records that had to be read anyway. Kept for the
/// [`Host::recover_cells`] that usually follows at once.
struct BootTable(Mutex<Option<(u64, TableThread)>>);

type TableThread = std::thread::JoinHandle<Result<crate::recovery::CellTable, CellError>>;

impl BootTable {
    /// Given up after this long, as it can be large.
    const KEPT: Duration = Duration::from_secs(60);

    fn start(records: Vec<EventRecord>, store: &Arc<ContentStore>) -> Arc<Self> {
        let next = records.last().map_or(0, |r| r.seq + 1);
        let store = Arc::clone(store);
        let made = std::thread::Builder::new()
            .name("sieve-boot-table".into())
            .spawn(move || {
                let table = crate::recovery::table_from_records(&records, &store);
                // Nobody has to wait until all of it is freed.
                std::thread::spawn(move || drop(records));
                table
            })
            .ok();
        let me = Arc::new(Self(Mutex::new(made.map(|t| (next, t)))));
        let kept = Arc::downgrade(&me);
        tokio::spawn(async move {
            tokio::time::sleep(Self::KEPT).await;
            if let Some(t) = kept.upgrade() {
                drop(t.take());
            }
        });
        me
    }

    /// End it, so that it does not hold on to the store.
    fn end(&self) {
        if let Some((_, t)) = self.take() {
            let _ = t.join();
        }
    }

    /// The table, and from which record on it knows nothing.
    fn take(&self) -> Option<(u64, TableThread)> {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).take()
    }
}

impl Drop for BootTable {
    fn drop(&mut self) {
        self.end();
    }
}

/// A thread cell's `cell.spec` JSON, encoded in per-thread scratch buffers
/// (caps bytes, their base64, the JSON) instead of three fresh allocations
/// per cell creation, and handed to `f`. Same bytes as encoding
/// [`crate::recovery::StoredSpecRef`] with fresh buffers
/// (`spec_json_matches_fresh_encoding`).
#[allow(clippy::too_many_arguments)]
fn with_spec_json<R>(
    vat: &str,
    name: &str,
    template: &str,
    persist_on_turn: bool,
    sleep_after_ms: Option<u64>,
    caps: &CapTable,
    audit: sieveplate_core::AuditLevel,
    f: impl FnOnce(&str) -> Result<R, CellError>,
) -> Result<R, CellError> {
    thread_local! {
        static SCRATCH: std::cell::RefCell<(Vec<u8>, String, Vec<u8>)> =
            const { std::cell::RefCell::new((Vec::new(), String::new(), Vec::new())) };
    }
    SCRATCH.with(|s| {
        let mut s = s.borrow_mut();
        let (bin, b64, json) = &mut *s;
        bin.clear();
        b64.clear();
        json.clear();
        bincode::serialize_into(&mut *bin, caps)
            .map_err(|e| CellError::Store(format!("caps encode failed: {e}")))?;
        base64::Engine::encode_string(&base64::engine::general_purpose::STANDARD, &*bin, b64);
        let spec = crate::recovery::StoredSpecRef {
            vat,
            name,
            template,
            persist_on_turn,
            sleep_after_ms,
            caps: b64,
            isolation: None,
            cellspec: None,
            audit,
            max_restarts: 0,
        };
        serde_json::to_writer(&mut *json, &spec)
            .map_err(|e| CellError::Store(format!("spec encode failed: {e}")))?;
        let big = json.len() > 64 * 1024;
        let out = f(std::str::from_utf8(json)
            .map_err(|e| CellError::Store(format!("spec encode failed: {e}")))?);
        // Do not keep a rare huge spec's buffers for the thread's life.
        if big {
            *s = Default::default();
        }
        out
    })
}

#[cfg(test)]
mod spec_json_tests {
    use super::*;

    #[test]
    fn spec_json_matches_fresh_encoding() {
        for (n, audit) in [
            (0usize, sieveplate_core::AuditLevel::default()),
            (3, sieveplate_core::AuditLevel::None),
            (40, sieveplate_core::AuditLevel::default()),
        ] {
            let mut t = CapTable::default();
            for i in 0..n {
                t.insert(Cap {
                    target: Port::new("h", "v1", format!("peer-{i}")),
                    rights: Rights::parse(&["send".to_string()]).unwrap(),
                });
            }
            let fresh = {
                let b = bincode::serialize(&t).unwrap();
                let b64 = crate::recovery::StoredSpec::encode_caps(&b);
                serde_json::to_string(&crate::recovery::StoredSpecRef {
                    vat: "v\"0",
                    name: "s-1",
                    template: "bench:session",
                    persist_on_turn: n % 2 == 0,
                    sleep_after_ms: Some(5),
                    caps: &b64,
                    isolation: None,
                    cellspec: None,
                    audit,
                    max_restarts: 0,
                })
                .unwrap()
            };
            // Twice: the second run reuses the warm scratch buffers.
            for _ in 0..2 {
                let got = with_spec_json(
                    "v\"0",
                    "s-1",
                    "bench:session",
                    n % 2 == 0,
                    Some(5),
                    &t,
                    audit,
                    |j| Ok(j.to_string()),
                )
                .unwrap();
                assert_eq!(got, fresh);
            }
        }
    }
}
