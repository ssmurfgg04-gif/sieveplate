//! WASM-cell backing: cells that are WebAssembly components executed by
//! Wasmtime with WASI preview1 (ADR-0008).
//!
//! Flow of an envelope to a wasm cell `core/wasm-ctr`:
//!
//! ```text
//! caller → fabric.deliver(env)             (env.to = host/core/wasm-ctr)
//!        → proxies["core/wasm-ctr"]         (per-cell mailbox)
//!        → pump task
//!            → run one WASI turn:
//!                fresh Store + instance (state re-materialized first)
//!                stdin  = one JSON line (the turn)
//!                guest reads /state/state.bin, mutates, rewrites it
//!                stdout = JSON lines (reply / send / error)
//!            → capability re-check → fabric
//! ```
//!
//! Isolation model: the guest has no sockets, no fork, no host memory
//! access — its ONLY capabilities are the WASI functions it imports and
//! the single preopened `/state` directory. Envelopes it emits are
//! re-checked against the parent's CapTable exactly like process cells'
//! (the guest's view is advisory; the parent is the authority).
//!
//! Scale-to-zero is structural: instances live for exactly one turn, so
//! between messages the cell occupies nothing but its compiled module
//! (cached) and its content-addressed state. Waking = next turn.
//!
//! The wire protocol (SIEVE-WASI ABI v1) is frozen and documented in
//! `docs/wasm-abi.md`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use sieveplate_core::{
    Cap, CapTable, CellError, Envelope, Metrics, OutboxRelay, Port, Rights, Unsettled,
};
use sieveplate_store::patchchain::PATCH_FROM;
use sieveplate_store::{bytepatch, ContentStore, Hash, StoreError, StoredState};
use tokio::sync::mpsc;
use wasmtime::{Config, Engine, Linker, Module, Store, StoreLimits, StoreLimitsBuilder};
use wasmtime_wasi::p1::{self, WasiP1Ctx};
use wasmtime_wasi::p2::pipe::{MemoryInputPipe, MemoryOutputPipe};
use wasmtime_wasi::WasiCtxBuilder;

use crate::host::ChangesAllowed;
use crate::relay::{RelayService, StagedSends};
use crate::wasm_replay::TurnFailure;

/// The state of the last committed turn.
#[derive(Default)]
struct Committed {
    /// Where it is stored and named by the log; `None` = not (yet).
    at: Option<StoredState>,
    /// Checksum of the state file, when that holds this state.
    file: Option<u64>,
}

/// Everything known about one wasm-backed cell.
pub struct WasmCell {
    pub name: String,
    pub vat: String,
    pub caps: CapTable,
    pub store: Arc<ContentStore>,
    pub state_hash: Mutex<Option<Hash>>,
    /// Held while a state is committed.
    committed: Mutex<Committed>,
    /// States may be stored as what changed.
    changes: Option<Arc<ChangesAllowed>>,
    log: Option<std::sync::Weak<sieveplate_store::EventLog>>,
    /// Host-side directory preopened at `/state` in the guest.
    state_dir: PathBuf,
    /// Cached compilation (engine + module + linker) — the expensive part.
    runtime: Mutex<Option<Arc<WasmRuntime>>>,
    /// Deterministic-replay durability (template `...#deterministic`):
    /// turns log inputs only; see `wasm_replay`.
    pub replay: Option<Arc<crate::wasm_replay::ReplayCell>>,
}

/// A compiled module ready to instantiate (one per cell).
pub struct WasmRuntime {
    pub engine: Engine,
    pub module: Module,
    pub linker: Linker<TurnData>,
}

/// Per-turn instruction budget (wasmtime fuel). An infinite-looping guest
/// traps with "all fuel consumed" instead of pinning a blocking-pool
/// thread forever (security audit SA-05).
pub const WASM_TURN_FUEL: u64 = 10_000_000_000;
/// Linear-memory cap per guest instance (matches the process jail's
/// default 512 MiB address-space rlimit).
pub const WASM_MAX_MEMORY: usize = 512 * 1024 * 1024;

/// Store data for one turn: WASI context plus resource limiter.
pub struct TurnData {
    wasi: WasiP1Ctx,
    limits: StoreLimits,
}

impl WasmCell {
    fn full_name(&self) -> String {
        format!("{}/{}", self.vat, self.name)
    }

    fn state_file(&self) -> PathBuf {
        self.state_dir.join("state.bin")
    }

    /// The state of the last committed turn; `None` = none committed yet.
    fn current_state(&self) -> Result<Option<Vec<u8>>, String> {
        let Some(h) = self
            .state_hash
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        else {
            return Ok(None);
        };
        match sieveplate_store::read_state(&self.store, &h) {
            Ok(Some(state)) => Ok(Some(state)),
            Ok(None) => Err(format!("committed state {h} is missing from the store")),
            Err(e) => Err(format!("committed state {h}: {e}")),
        }
    }

    /// Put the state of the last committed turn where the guest reads it.
    fn lay_out_state(&self) -> Result<Option<Vec<u8>>, String> {
        let path = self.state_file();
        // The last turn left it there, unless something changed it since.
        // The guest is about to: from here on the file is not known.
        let left = lock(&self.committed).file.take();
        if let Some(sum) = left {
            match std::fs::read(&path) {
                Ok(b) if bytepatch::checksum(&b) == sum => return Ok(Some(b)),
                _ => {}
            }
        }
        let state = self.current_state()?;
        put_state_file(&path, state.as_deref())?;
        Ok(state)
    }

    /// Store the state a turn made of `old` (durable with the next
    /// `flush()`): of a large one, only what changed.
    fn put_state(
        &self,
        at: Option<&StoredState>,
        old: Option<&[u8]>,
        new: &[u8],
    ) -> Result<StoredState, StoreError> {
        if let (Some(at), Some(old)) = (at, old) {
            if old == new {
                return Ok(at.clone());
            }
            let patch = (new.len() >= PATCH_FROM && self.changes.is_some())
                .then(|| bytepatch::diff(old, new, new.len() / 2))
                .flatten();
            if let Some(p) = patch.filter(|_| self.changes.as_ref().is_some_and(|c| c.yes())) {
                if let Some(next) = at.put_change(&self.store, &p)? {
                    return Ok(next);
                }
            }
        }
        StoredState::put_whole(&self.store, new)
    }

    /// Append a `cell.pstate` record and make it durable. `false`: no log.
    fn log_state(&self, more: Vec<(String, String)>) -> Result<bool, StoreError> {
        let Some(l) = self.log.as_ref().and_then(|w| w.upgrade()) else {
            return Ok(false);
        };
        let mut attrs = vec![
            ("vat".into(), self.vat.clone()),
            ("cell".into(), self.name.clone()),
        ];
        attrs.extend(more);
        l.append("cell.pstate", attrs).and_then(|_| l.flush())?;
        Ok(true)
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Manager for all wasm cells of a host.
pub struct WasmCellManager {
    pub store: Arc<ContentStore>,
    /// Where state-pointer records (`cell.pstate`) go, for restart recovery.
    log: std::sync::OnceLock<std::sync::Weak<sieveplate_store::EventLog>>,
    /// Told when a saved message is done with here.
    relay: std::sync::OnceLock<std::sync::Weak<RelayService>>,
    /// States may be stored as what changed.
    changes: std::sync::OnceLock<Arc<ChangesAllowed>>,
    /// Runtime root: per-cell state dirs live under `wasm-state/`.
    pub(crate) root: PathBuf,
    /// Shared metrics (turn latencies/counters land in the same series as
    /// thread cells so the dashboard treats every isolation uniformly).
    metrics: Arc<Metrics>,
    cells: Mutex<HashMap<String, Arc<WasmCell>>>,
    /// Inbound pumps still running (shutdown waits for these to exit so no
    /// pump outlives the host holding the event log).
    pumps: Arc<std::sync::atomic::AtomicUsize>,
    /// SA-16: directories `wasm:<path>` modules may be loaded from
    /// (default `<root>/modules`, plus `SIEVE_WASM_MODULE_DIRS`).
    module_dirs: Mutex<Vec<PathBuf>>,
}

/// SA-16: env var with extra allowlisted wasm module directories
/// (`:`-separated, like `PATH`).
pub const WASM_MODULE_DIRS_ENV: &str = "SIEVE_WASM_MODULE_DIRS";

impl WasmCellManager {
    /// Replace the allowlisted module directories (SA-16).
    pub fn set_module_dirs(&self, dirs: Vec<PathBuf>) {
        *self.module_dirs.lock().unwrap_or_else(|p| p.into_inner()) = dirs;
    }

    /// The allowlisted module directories (SA-16).
    pub fn module_dirs(&self) -> Vec<PathBuf> {
        self.module_dirs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// SA-16: resolve `wasm:<path>` to a canonical file inside an
    /// allowlisted module directory. Relative paths are looked up in each
    /// directory in order; absolute paths must already lie inside one.
    /// `..` components are refused outright, and the canonical (symlinks
    /// resolved) target must stay inside the canonical directory.
    fn resolve_module_path(&self, p: &str) -> Result<PathBuf, CellError> {
        let deny = |why: &str| {
            CellError::Other(format!(
                "module '{p}' refused: {why} (allowed: module dirs {:?} or wasm:sha256:<hash>)",
                self.module_dirs()
            ))
        };
        let path = std::path::Path::new(p);
        if p.is_empty()
            || path
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err(deny("path must not contain '..'"));
        }
        for dir in self.module_dirs() {
            let Ok(cdir) = dir.canonicalize() else {
                continue;
            };
            let cand = if path.is_absolute() {
                path.to_path_buf()
            } else {
                cdir.join(path)
            };
            let Ok(canon) = cand.canonicalize() else {
                continue;
            };
            if canon.starts_with(&cdir) && canon.is_file() {
                return Ok(canon);
            }
        }
        Err(deny("not a file inside an allowlisted module directory"))
    }

    /// Wait (bounded) until every inbound pump has exited.
    pub async fn wait_pumps(&self, max: std::time::Duration) {
        let t0 = std::time::Instant::now();
        while self.pumps.load(std::sync::atomic::Ordering::SeqCst) > 0 && t0.elapsed() < max {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    pub fn new(store: Arc<ContentStore>, root: impl Into<PathBuf>, metrics: Arc<Metrics>) -> Self {
        let root: PathBuf = root.into();
        let mut dirs = vec![root.join("modules")];
        if let Some(extra) = std::env::var_os(WASM_MODULE_DIRS_ENV) {
            dirs.extend(std::env::split_paths(&extra).filter(|d| !d.as_os_str().is_empty()));
        }
        let m = WasmCellManager {
            store,
            log: std::sync::OnceLock::new(),
            relay: std::sync::OnceLock::new(),
            changes: std::sync::OnceLock::new(),
            root,
            metrics,
            cells: Mutex::new(HashMap::new()),
            pumps: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            module_dirs: Mutex::new(Vec::new()),
        };
        m.set_module_dirs(dirs);
        m
    }

    /// Attach the event log (once, at host start).
    pub fn set_log(&self, log: Arc<sieveplate_store::EventLog>) {
        let _ = self.log.set(Arc::downgrade(&log));
    }

    /// Attach the outbox relay (once, at host start).
    pub(crate) fn set_relay(&self, relay: &Arc<RelayService>) {
        let _ = self.relay.set(Arc::downgrade(relay));
    }

    /// Allow states to be stored as what changed (once, at host start).
    pub(crate) fn set_changes(&self, allowed: Arc<ChangesAllowed>) {
        let _ = self.changes.set(allowed);
    }

    /// The relay, for a message that is a committed send.
    fn relay_for(&self, env: &Envelope) -> Option<Arc<RelayService>> {
        env.dedup.as_ref()?;
        self.relay.get()?.upgrade()
    }

    pub fn get(&self, vat: &str, name: &str) -> Option<Arc<WasmCell>> {
        self.cells
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&format!("{vat}/{name}"))
            .cloned()
    }

    pub fn is_wasm_cell(&self, vat: &str, name: &str) -> bool {
        self.get(vat, name).is_some()
    }

    /// (vat, cell, running) for every wasm cell. A wasm cell is always
    /// "running" in the sense that its next message will execute — there
    /// is no resident process to die.
    pub fn list(&self) -> Vec<(String, String, bool)> {
        self.cells
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .map(|c| (c.vat.clone(), c.name.clone(), true))
            .collect()
    }

    /// Resolve a `wasm:`/`cas:` template reference to module bytes.
    /// - `wasm:sha256:<hash>` / `cas:<hash>` — module bytes already in the
    ///   content store (integrity-checked on read).
    /// - `wasm:<path>` — a file inside an allowlisted module directory
    ///   (SA-16); `.wat` text modules are assembled automatically.
    pub(crate) fn module_bytes(&self, template: &str) -> Result<Vec<u8>, CellError> {
        if let Some(h) = template
            .strip_prefix("cas:")
            .or_else(|| template.strip_prefix("wasm:sha256:"))
        {
            return self
                .store
                .get(h)
                .map_err(|e| CellError::Store(e.to_string()))?
                .ok_or_else(|| CellError::NotFound(format!("module {h}")));
        }
        if let Some(p) = template.strip_prefix("wasm:") {
            let path = self.resolve_module_path(p)?;
            let bytes = std::fs::read(&path)
                .map_err(|e| CellError::Other(format!("module '{p}' unreadable: {e}")))?;
            // WAT text → binary (dev convenience; committed modules are wasm).
            if String::from_utf8_lossy(&bytes[..bytes.len().min(4)]).starts_with("(mod")
                || path.extension().is_some_and(|e| e == "wat")
            {
                return wat::parse_bytes(&bytes)
                    .map(|cow: std::borrow::Cow<'_, [u8]>| cow.into_owned())
                    .map_err(|e| CellError::Other(format!("wat parse: {e}")));
            }
            return Ok(bytes);
        }
        Err(CellError::Other(format!(
            "template '{template}' is not a wasm: or cas: module reference"
        )))
    }

    /// The content hash of the module a `wasm:`/`cas:` template names: what
    /// a system plan records, so that a changed module is a changed plan.
    pub fn module_hash(&self, template: &str) -> Result<Hash, CellError> {
        let (template, _) = crate::wasm_replay::split_template(template);
        Ok(sieveplate_store::content_hash(
            &self.module_bytes(template)?,
        ))
    }

    /// Instantiate a wasm cell: compile the module, wire the fabric proxy,
    /// start the pump.
    pub async fn create(
        self: &Arc<Self>,
        fabric: &sieveplate_fabric::Fabric,
        name: String,
        vat: String,
        template: String,
        caps: Vec<Cap>,
        restore_state: Option<Vec<u8>>,
    ) -> Result<Arc<WasmCell>, CellError> {
        let restore = restore_state.map(|s| (s, None));
        self.create_at(fabric, name, vat, template, caps, restore)
            .await
    }

    /// [`Self::create`] with a state that may be stored already, under the
    /// hash given with it, which the log names.
    pub(crate) async fn create_at(
        self: &Arc<Self>,
        fabric: &sieveplate_fabric::Fabric,
        name: String,
        vat: String,
        template: String,
        caps: Vec<Cap>,
        restore_state: Option<(Vec<u8>, Option<Hash>)>,
    ) -> Result<Arc<WasmCell>, CellError> {
        sieveplate_core::validate_name("vat", &vat)?;
        sieveplate_core::validate_name("cell", &name)?;
        let (template, deterministic) = crate::wasm_replay::split_template(&template);
        let bytes = self.module_bytes(template)?;
        let replay = if deterministic {
            let log = self.log.get().and_then(|w| w.upgrade()).ok_or_else(|| {
                CellError::Other("deterministic replay needs an event log".into())
            })?;
            // Recovery replays guest turns (sync WASI): off the async thread.
            let (v2, n2, b2) = (vat.clone(), name.clone(), bytes.clone());
            let dir = self.root.join("wasm-replay").join(&vat).join(&name);
            let st = Arc::clone(&self.store);
            let (rc, stats) = tokio::task::spawn_blocking(move || {
                crate::wasm_replay::ReplayCell::open(
                    &v2,
                    &n2,
                    &b2,
                    dir,
                    st,
                    log,
                    crate::wasm_replay::ReplayConfig::default(),
                )
            })
            .await
            .map_err(|e| CellError::Other(format!("replay recovery: {e}")))??;
            if let Some(q) = rc.quarantined() {
                tracing::error!(cell = %format!("{vat}/{name}"), %q, "replay cell opened quarantined");
            }
            self.metrics.record_us("replay_recover_us", stats.micros);
            Some(Arc::new(rc))
        } else {
            None
        };
        let state_dir = self.root.join("wasm-state").join(&vat).join(&name);
        std::fs::create_dir_all(&state_dir)
            .map_err(|e| CellError::Other(format!("state dir: {e}")))?;

        let cell = Arc::new(WasmCell {
            name: name.clone(),
            vat: vat.clone(),
            caps: CapTable::from_caps(caps),
            store: Arc::clone(&self.store),
            state_hash: Mutex::new(None),
            committed: Mutex::default(),
            changes: self.changes.get().cloned(),
            log: self.log.get().cloned(),
            state_dir,
            runtime: Mutex::new(None),
            replay,
        });
        if let Some((state, hash)) = restore_state {
            // The committed state every turn starts from; set before the
            // first message can arrive.
            let h = match hash {
                Some(h) => {
                    lock(&cell.committed).at = StoredState::find(&cell.store, &h)?;
                    h
                }
                None => {
                    let at = StoredState::put_whole(&cell.store, &state)?;
                    cell.store.flush()?;
                    at.hash().clone()
                }
            };
            *lock(&cell.state_hash) = Some(h);
        }

        // Replay cells compiled their own deterministic runtime.
        let bytes = if cell.replay.is_some() {
            wat::parse_str("(module (func (export \"_start\")))")
                .map_err(|e| CellError::Other(e.to_string()))?
        } else {
            bytes
        };
        // Compile once (sync — module bytes are already in memory).
        let runtime = Arc::new(compile(&bytes)?);
        *cell.runtime.lock().unwrap_or_else(|p| p.into_inner()) = Some(runtime);

        // Inbound pump: fabric proxy mailbox → WASI turns.
        let (in_tx, mut in_rx) = mpsc::channel::<Envelope>(256);
        fabric.attach_proxy(&vat, &name, in_tx);
        let cell2 = Arc::clone(&cell);
        let fabric2 = fabric.clone();
        let manager = Arc::clone(self);
        let pumps = Arc::clone(&self.pumps);
        pumps.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::task::spawn_blocking(move || {
            struct Done(Arc<std::sync::atomic::AtomicUsize>);
            impl Drop for Done {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                }
            }
            let _done = Done(pumps);
            while let Some(env) = in_rx.blocking_recv() {
                if env.kind == Envelope::KIND_PING {
                    // Kernel-level wake probe: no handler runs; the cell
                    // is "woken" by materializing its state.
                    if let Some(pid) = env.reply_to {
                        let rep = reply_env(pid, b"pong".to_vec());
                        let fl = fabric2.clone();
                        tokio::spawn(async move {
                            let _ = fl.deliver(rep).await;
                        });
                    }
                    continue;
                }
                if manager.relay_for(&env).is_some_and(|r| r.is_repeat(&env)) {
                    continue;
                }
                let res = manager.run_turn(fabric2.host(), &cell2, &env);
                if let Some(relay) = manager.relay_for(&env) {
                    // A caller is told that its call failed; a plain send
                    // that could not be saved is still owed to the cell.
                    let again = matches!(res, Err(TurnFailure::NotSaved(_)))
                        && env.reply_to.is_none()
                        && relay.try_again(&env, Unsettled::NotSaved);
                    if !again {
                        relay.settle_out_of_vat(&env);
                    }
                }
                match res.map_err(TurnFailure::reason) {
                    Ok((messages, staged)) => {
                        if let (Some(s), Some(relay)) = (
                            staged,
                            manager.relay.get().and_then(std::sync::Weak::upgrade),
                        ) {
                            tokio::spawn(async move { relay.release(s).await });
                        }
                        // SA-11: a guest may answer only the promise of the
                        // envelope it is handling, and only once.
                        let messages =
                            owed_replies_only(&cell2.full_name(), env.reply_to, messages);
                        // Guest reported an error? Its state changes were
                        // ignored (no harvest); fail the caller's promise
                        // unless the guest also produced the matching
                        // reply — pipelined calls never hang.
                        let errored = messages.iter().any(|m| matches!(m, GuestMessage::Error(_)));
                        if errored {
                            if let Some(pid) = env.reply_to {
                                let replied = messages.iter().any(
                                    |m| matches!(m, GuestMessage::Reply { id, .. } if *id == pid),
                                );
                                if !replied {
                                    fabric2
                                        .promises()
                                        .resolve_fail(pid, "wasm turn failed: guest error".into());
                                }
                            }
                        }
                        apply_messages(&fabric2, &cell2, messages);
                    }
                    Err(reason) => {
                        // The turn was suppressed (never committed, no guest
                        // message delivered): fail the caller's promise so
                        // the error surfaces immediately instead of as a
                        // timeout.
                        if let Some(pid) = env.reply_to {
                            fabric2
                                .promises()
                                .resolve_fail(pid, format!("wasm turn failed: {reason}"));
                        }
                        tracing::warn!(cell = %cell2.full_name(), %reason, "wasm turn failed");
                    }
                }
            }
        });

        self.cells
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(cell.full_name(), Arc::clone(&cell));
        Ok(cell)
    }

    /// Take the plain sends out of a successful turn's messages and put them
    /// in the outbox, to be committed with the turn. (Calls stay: whoever
    /// waits for their answer is gone after a crash.) `None`: no sends.
    fn stage_sends(
        &self,
        host: &str,
        cell: &WasmCell,
        messages: &mut Vec<GuestMessage>,
    ) -> Result<Option<StagedSends>, TurnFailure> {
        let Some(relay) = self.relay.get().and_then(std::sync::Weak::upgrade) else {
            return Ok(None);
        };
        if messages.iter().any(|m| matches!(m, GuestMessage::Error(_))) {
            return Ok(None);
        }
        let self_port = Port::new(host, cell.vat.clone(), cell.name.clone());
        let mut sends = Vec::new();
        messages.retain_mut(|m| match m {
            GuestMessage::Send {
                to,
                kind,
                payload,
                reply_to: None,
            } => {
                let env = Envelope::new(to.clone(), kind, std::mem::take(payload));
                sends.extend(authorized(cell, &self_port, env));
                false
            }
            _ => true,
        });
        if sends.is_empty() {
            return Ok(None);
        }
        relay
            .stage(sends)
            .map(Some)
            .map_err(|e| TurnFailure::NotSaved(format!("turn not committed (outbox): {e}")))
    }

    /// Execute one turn synchronously (runs on the blocking pool). Returns
    /// the guest's messages for delivery ONLY if the turn fully committed —
    /// including the fsync of the new snapshot and of what it sends (see the
    /// commit boundary below); otherwise `Err` and the pump fails the
    /// caller's promise.
    fn run_turn(
        &self,
        host: &str,
        cell: &Arc<WasmCell>,
        env: &Envelope,
    ) -> Result<TurnOutput, TurnFailure> {
        let turn_started = std::time::Instant::now();
        self.metrics
            .inc(sieveplate_core::metrics::Ctr::MessagesIn, 1);
        if let Some(rc) = &cell.replay {
            // Log-first: input appended + flushed before outputs escape.
            let mut messages = Vec::new();
            let mut staged = None;
            rc.turn_keyed(turn_json(env)?, env.dedup.as_deref(), &mut |lines| {
                messages = parse_guest_lines(&cell.full_name(), lines.iter().map(String::as_str));
                staged = self.stage_sends(host, cell, &mut messages)?;
                let Some(s) = &staged else {
                    return Ok(Vec::new());
                };
                if s.flush {
                    cell.store.flush().map_err(|e| {
                        TurnFailure::NotSaved(format!("turn not committed (outbox flush): {e}"))
                    })?;
                }
                Ok(s.attrs.clone())
            })?;
            self.metrics
                .record_us("turn_us", turn_started.elapsed().as_micros() as u64);
            return Ok((messages, staged));
        }
        let runtime = cell
            .runtime
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or_else(|| "cell not compiled".to_string())?;

        let old = cell.lay_out_state().map_err(TurnFailure::NotSaved)?;
        let out = run_guest(&runtime, &cell.state_dir, turn_json(env)?)?;
        // Parse the guest's stdout: one JSON object per line.
        let mut messages = parse_guest_lines(
            &cell.full_name(),
            out.lines().filter(|l| !l.trim().is_empty()),
        );

        self.metrics
            .record_us("turn_us", turn_started.elapsed().as_micros() as u64);
        // COMMIT BOUNDARY for the wasm turn — the exact analogue of the
        // vat's persist_on_turn commit (crates/sieveplate-core/src/vat.rs):
        // the new snapshot must be fsynced (put_deferred + flush) BEFORE any
        // guest message is delivered, because a delivered reply is a
        // durability claim. On failure the turn is *failed-but-durable-
        // state-persisted*: state_hash keeps the LAST DURABLE hash (the next
        // turn re-materializes from it — the wasm equivalent of a memory
        // rollback), no guest message escapes, and the pump fails the
        // caller's promise. A snapshot object fsynced before a later-step
        // failure is an unreferenced orphan GC will reap (last_snapshot is
        // never advanced to it).
        let errored = messages.iter().any(|m| matches!(m, GuestMessage::Error(_)));
        // What the turn sends is part of it: written with the snapshot, named
        // by the same record, and delivered only after both are durable.
        let staged = self.stage_sends(host, cell, &mut messages)?;
        let has_state = !errored && cell.state_file().exists();
        if has_state || staged.is_some() {
            let not_saved = |what: &str, e: String| {
                TurnFailure::NotSaved(format!(
                    "turn not committed (durable persist failed): {what}: {e}"
                ))
            };
            let new = has_state
                .then(|| std::fs::read(cell.state_file()))
                .transpose()
                .map_err(|e| not_saved("state harvest", e.to_string()))?;
            let mut last = lock(&cell.committed);
            let at = new
                .as_ref()
                .map(|new| cell.put_state(last.at.as_ref(), old.as_deref(), new))
                .transpose()
                .map_err(|e| not_saved("snapshot persist", e.to_string()))?;
            cell.store
                .flush()
                .map_err(|e| not_saved("snapshot flush", e.to_string()))?;
            // Pointer for restart recovery; flushed before any guest message
            // is delivered (same boundary as the snapshot). It names the
            // message the turn applied (`dk`), so a repeat of it is
            // recognised after a restart.
            let mut attrs = Vec::new();
            if let Some(at) = &at {
                attrs.push(("snap".into(), at.hash().clone()));
            }
            if let Some(k) = &env.dedup {
                attrs.push(("dk".into(), k.clone()));
            }
            if let Some(s) = &staged {
                attrs.extend(s.attrs.iter().cloned());
            }
            let logged = cell.log_state(attrs).map_err(|e| {
                TurnFailure::NotSaved(format!("turn not committed (state pointer): {e}"))
            })?;
            if let (Some(at), Some(new)) = (at, new) {
                *lock(&cell.state_hash) = Some(at.hash().clone());
                *last = Committed {
                    at: logged.then_some(at),
                    file: Some(bytepatch::checksum(&new)),
                };
            }
        }

        // Every other message of the guest flows back through the pump's
        // caller with the parent cap check (apply_messages). Replies that
        // reference the incoming envelope's promise are addressed by id.
        Ok((messages, staged))
    }

    /// Snapshot: the cell's persisted state hash (turns persist on
    /// commit).
    pub fn snapshot(&self, vat: &str, name: &str) -> Result<Hash, CellError> {
        let cell = self
            .get(vat, name)
            .ok_or_else(|| CellError::NotFound(format!("{vat}/{name}")))?;
        if let Some(rc) = &cell.replay {
            return rc.checkpoint().map_err(CellError::Store);
        }
        let mut last = lock(&cell.committed);
        let hash = lock(&cell.state_hash)
            .clone()
            .ok_or_else(|| CellError::Store("wasm cell has no persisted state yet".into()))?;
        if StoredState::find(&cell.store, &hash)?.is_some_and(|at| !at.is_whole()) {
            // Whoever asks gets the state itself, not what changed.
            let state = cell.current_state().map_err(CellError::Store)?;
            let at = StoredState::put_whole(&cell.store, &state.unwrap_or_default())?;
            cell.store.flush()?;
            let logged = cell.log_state(vec![("snap".into(), at.hash().clone())])?;
            *lock(&cell.state_hash) = Some(at.hash().clone());
            last.at = logged.then(|| at.clone());
            return Ok(at.hash().clone());
        }
        // Turn commits use put_deferred: flush so the hash we return is durable.
        cell.store.flush().map_err(CellError::from)?;
        Ok(hash)
    }

    /// Scale to zero: wasm cells are structurally at zero between turns —
    /// this just returns the persisted hash (and clears any live state
    /// file so the next turn re-materializes from the CAS).
    pub fn scale_to_zero(&self, vat: &str, name: &str) -> Result<Hash, CellError> {
        let cell = self
            .get(vat, name)
            .ok_or_else(|| CellError::NotFound(format!("{vat}/{name}")))?;
        let h = self.snapshot(vat, name)?;
        lock(&cell.committed).file = None;
        let _ = std::fs::remove_file(cell.state_file());
        Ok(h)
    }

    /// Destroy: forget the cell and CLOSE its mailbox (dropping the proxy
    /// sender ends the pump's blocking loop — required for clean runtime
    /// shutdown, which waits for blocking tasks).
    pub fn destroy(
        &self,
        fabric: &sieveplate_fabric::Fabric,
        vat: &str,
        name: &str,
    ) -> Result<(), CellError> {
        fabric.drop_proxy(vat, name);
        self.cells
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&format!("{vat}/{name}"));
        Ok(())
    }

    /// Force-wake via the kernel-level ping; returns elapsed microseconds.
    pub async fn wake(
        &self,
        fabric: &sieveplate_fabric::Fabric,
        vat: &str,
        name: &str,
    ) -> Result<u64, CellError> {
        let _cell = self
            .get(vat, name)
            .ok_or_else(|| CellError::NotFound(format!("{vat}/{name}")))?;
        let start = std::time::Instant::now();
        let port = Port::new(fabric.host(), vat, name);
        let rep = fabric
            .call(
                port,
                Envelope::KIND_PING,
                Vec::new(),
                std::time::Duration::from_secs(15),
            )
            .await?;
        if rep != b"pong" {
            return Err(CellError::Other("unexpected ping reply".into()));
        }
        let us = start.elapsed().as_micros() as u64;
        self.metrics
            .sample(sieveplate_core::metrics::Ser::WakeUs, us);
        Ok(us)
    }
}

/// Put a guest's state where it reads it.
pub(crate) fn put_state_file(file: &std::path::Path, state: Option<&[u8]>) -> Result<(), String> {
    // With none yet, the file must not exist: a turn that failed (or was cut
    // off by a crash) before the first commit leaves its writes in it.
    match state {
        Some(state) => std::fs::write(file, state),
        None => match std::fs::remove_file(file) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        },
    }
    .map_err(|e| format!("state materialize: {e}"))
}

/// One run of a guest: it reads its state from `<dir>/state.bin`
/// ([`put_state_file`]), and what it leaves there is the new one. Returns
/// what it wrote to stdout.
pub(crate) fn run_guest(
    runtime: &WasmRuntime,
    dir: &std::path::Path,
    stdin_line: Vec<u8>,
) -> Result<String, TurnFailure> {
    let stdout = MemoryOutputPipe::new(1 << 20);
    let mut builder = WasiCtxBuilder::new();
    builder.stdin(MemoryInputPipe::new(stdin_line));
    builder.stdout(stdout.clone());
    builder.stderr(MemoryOutputPipe::new(1 << 16));
    builder
        .preopened_dir(dir, "/state", wasmtime_wasi::FsPerms::ReadWrite)
        .map_err(|e| e.to_string())?;
    let wasi = builder.build_p1();

    let mut store = turn_store(&runtime.engine, wasi, WASM_TURN_FUEL)?;
    let instance = runtime
        .linker
        .instantiate(&mut store, &runtime.module)
        .map_err(|e| format!("instantiate: {e}"))?;
    let start = instance
        .get_typed_func::<(), ()>(&mut store, "_start")
        .map_err(|e| format!("no _start: {e}"))?;
    start
        .call(&mut store, ())
        .map_err(|e| format!("trap: {e}"))?;
    Ok(String::from_utf8_lossy(&stdout.contents()).into_owned())
}

/// A store for one turn with the resource limits applied: linear memory
/// capped at [`WASM_MAX_MEMORY`], one instance, `fuel` instructions.
fn turn_store(engine: &Engine, wasi: WasiP1Ctx, fuel: u64) -> Result<Store<TurnData>, String> {
    let mut store = Store::new(
        engine,
        TurnData {
            wasi,
            limits: StoreLimitsBuilder::new()
                .memory_size(WASM_MAX_MEMORY)
                .instances(1)
                .build(),
        },
    );
    store.limiter(|d| &mut d.limits);
    store.set_fuel(fuel).map_err(|e| format!("fuel: {e}"))?;
    Ok(store)
}

/// Process-wide AOT precompiled module cache keyed by `(fnv1a_64(bytes), bytes.len())`.
type AotCacheMap = HashMap<(u64, usize), Vec<u8>>;

fn aot_cache() -> &'static Mutex<AotCacheMap> {
    static CACHE: std::sync::OnceLock<Mutex<AotCacheMap>> = std::sync::OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// One compiled module (cached per cell, with process-wide AOT cache).
pub(crate) fn compile(bytes: &[u8]) -> Result<WasmRuntime, CellError> {
    let mut config = Config::new();
    config.consume_fuel(true);
    let mut pool = wasmtime::PoolingAllocationConfig::default();
    pool.total_core_instances(64)
        .total_memories(64)
        .total_tables(64)
        .total_stacks(64);
    config.allocation_strategy(wasmtime::InstanceAllocationStrategy::Pooling(pool));
    let engine = Engine::new(&config).map_err(|e| CellError::Other(format!("wasm engine: {e}")))?;

    let key = (fnv1a_64(bytes), bytes.len());
    let cached = aot_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&key)
        .cloned();
    let module = if let Some(aot_bytes) = cached {
        // SAFETY: `aot_bytes` was produced by `Module::serialize` on an `Engine`
        // with the identical `Config` in this process.
        unsafe { Module::deserialize(&engine, &aot_bytes) }
            .map_err(|e| CellError::Other(format!("bad cached wasm module: {e}")))?
    } else {
        let module = Module::from_binary(&engine, bytes)
            .map_err(|e| CellError::Other(format!("bad wasm module: {e}")))?;
        if let Ok(aot_bytes) = module.serialize() {
            aot_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(key, aot_bytes);
        }
        module
    };

    let mut linker: Linker<TurnData> = Linker::new(&engine);
    p1::add_to_linker_sync(&mut linker, |t| &mut t.wasi)
        .map_err(|e| CellError::Other(format!("linker: {e}")))?;
    Ok(WasmRuntime {
        engine,
        module,
        linker,
    })
}

/// The turn request serialized for the guest's stdin (ABI v1).
pub(crate) fn turn_json(env: &Envelope) -> Result<Vec<u8>, String> {
    use serde_json::json;
    let from = env.from.as_ref().map(|p| p.to_path());
    let line = json!({
        "op": "turn",
        "kind": env.kind,
        "payload_b64": b64(&env.payload),
        "reply_to": env.reply_to,
        "from": from,
    });
    let mut out = serde_json::to_vec(&line).map_err(|e| e.to_string())?;
    out.push(b'\n');
    Ok(out)
}

/// What a committed turn leaves to do: the messages to pass on now, and the
/// sends that were committed with it.
type TurnOutput = (Vec<GuestMessage>, Option<StagedSends>);

/// Messages a guest may produce in one turn (ABI v1).
pub(crate) enum GuestMessage {
    /// Resolve the referenced promise with a payload.
    Reply { id: u64, payload: Vec<u8> },
    /// Emit an envelope (subject to the parent capability check).
    Send {
        to: Port,
        kind: String,
        payload: Vec<u8>,
        reply_to: Option<u64>,
    },
    /// The turn failed; state changes are ignored.
    Error(String),
}

fn parse_guest_line(line: &str) -> Result<GuestMessage, String> {
    let v: serde_json::Value = serde_json::from_str(line).map_err(|e| format!("json: {e}"))?;
    match v["op"].as_str() {
        Some("reply") => {
            let id = v["id"].as_u64().ok_or("reply missing id")?;
            let payload = v["payload_b64"].as_str().map(unb64).unwrap_or_default();
            Ok(GuestMessage::Reply { id, payload })
        }
        Some("send") => {
            let to = v["to"].as_str().ok_or("send missing to")?.to_string();
            let kind = v["kind"].as_str().ok_or("send missing kind")?.to_string();
            let payload = v["payload_b64"].as_str().map(unb64).unwrap_or_default();
            let reply_to = v["reply_to"].as_u64();
            Ok(GuestMessage::Send {
                to: parse_loose_port(&to)?,
                kind,
                payload,
                reply_to,
            })
        }
        Some("error") => Ok(GuestMessage::Error(
            v["message"].as_str().unwrap_or("guest error").to_string(),
        )),
        // Unknown ops are ignored: forward compatibility.
        _ => Err(format!("unknown op in '{line}'")),
    }
}

pub(crate) fn parse_guest_lines<'a>(
    cell: &str,
    lines: impl Iterator<Item = &'a str>,
) -> Vec<GuestMessage> {
    lines
        .filter_map(|line| {
            parse_guest_line(line)
                .map_err(|e| tracing::warn!(cell, line, error = %e, "bad guest line"))
                .ok()
        })
        .collect()
}

/// `host/vat/cell` or `vat/cell` (host defaults to the local host).
fn parse_loose_port(s: &str) -> Result<Port, String> {
    let segs: Vec<&str> = s.split('/').filter(|x| !x.is_empty()).collect();
    match segs.len() {
        3 => Ok(Port::new(segs[0], segs[1], segs[2])),
        2 => Ok(Port::new("", segs[0], segs[1])),
        _ => Err(format!("'{s}' is not a port path")),
    }
}

/// Stamp the cell as the sender of `env`, then check it against the
/// parent-side capability table: the guest's view is advisory.
fn authorized(cell: &WasmCell, self_port: &Port, mut env: Envelope) -> Option<Envelope> {
    env.from = Some(self_port.clone());
    let bit = if env.reply_to.is_some() {
        Rights::CALL
    } else {
        Rights::SEND
    };
    if Envelope::is_reserved_kind(&env.kind) || !cell.caps.grants(&env.to, bit) {
        tracing::warn!(
            cell = %cell.full_name(),
            to = %env.to.to_path(),
            "wasm envelope denied by capability table"
        );
        return None;
    }
    Some(env)
}

fn apply_messages(
    fabric: &sieveplate_fabric::Fabric,
    cell: &Arc<WasmCell>,
    messages: Vec<GuestMessage>,
) {
    let self_port = Port::new(fabric.host(), cell.vat.clone(), cell.name.clone());
    for msg in messages {
        match msg {
            GuestMessage::Error(reason) => {
                tracing::warn!(cell = %cell.full_name(), %reason, "guest error");
            }
            GuestMessage::Reply { id, payload } => {
                let rep = reply_env(id, payload);
                let rt = fabric.clone();
                tokio::spawn(async move {
                    let _ = rt.deliver(rep).await;
                });
            }
            GuestMessage::Send {
                to,
                kind,
                payload,
                reply_to,
            } => {
                let mut env = Envelope::new(to, kind, payload);
                env.reply_to = reply_to;
                let Some(env) = authorized(cell, &self_port, env) else {
                    continue;
                };
                let rt = fabric.clone();
                tokio::spawn(async move {
                    let _ = rt.deliver(env).await;
                });
            }
        }
    }
}

/// Keep at most one guest `Reply`, and only for `owed` (the handled
/// envelope's `reply_to`). Forged or duplicate replies are dropped.
fn owed_replies_only(
    cell: &str,
    owed: Option<u64>,
    messages: Vec<GuestMessage>,
) -> Vec<GuestMessage> {
    let mut answered = false;
    messages
        .into_iter()
        .filter(|m| match m {
            GuestMessage::Reply { id, .. } => {
                let ok = Some(*id) == owed && !answered;
                if ok {
                    answered = true;
                } else {
                    tracing::warn!(%cell, pid = *id, "wasm reply for a promise it does not owe; dropped");
                }
                ok
            }
            _ => true,
        })
        .collect()
}

/// A `__reply` envelope resolving `id` (delivered to the promise registry).
fn reply_env(id: u64, payload: Vec<u8>) -> Envelope {
    let mut rep = Envelope::new(Port::new("", "", ""), Envelope::KIND_REPLY, payload);
    rep.id = id;
    rep
}

fn b64(b: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(b)
}

fn unb64(s: &str) -> Vec<u8> {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode(s)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sa11_wasm_reply_only_for_handled_promise_once() {
        let msgs = vec![
            GuestMessage::Reply {
                id: 99,
                payload: vec![],
            },
            GuestMessage::Reply {
                id: 5,
                payload: b"a".to_vec(),
            },
            GuestMessage::Reply {
                id: 5,
                payload: b"b".to_vec(),
            },
            GuestMessage::Error("x".into()),
        ];
        let out = owed_replies_only("v/c", Some(5), msgs);
        let replies: Vec<_> = out
            .iter()
            .filter_map(|m| match m {
                GuestMessage::Reply { id, payload } => Some((*id, payload.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(replies, vec![(5, b"a".to_vec())]);
        assert_eq!(out.len(), 2);
        let none = owed_replies_only(
            "v/c",
            None,
            vec![GuestMessage::Reply {
                id: 1,
                payload: vec![],
            }],
        );
        assert!(none.is_empty());
    }

    use std::time::Duration;

    use sieveplate_core::Promises;
    use sieveplate_fabric::Fabric;

    fn fixture_path() -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples/cells/counter.wasm")
            .canonicalize()
            .unwrap()
    }

    /// The committed fixture module (same one the ctl integration tests
    /// use): a real Rust counter compiled to wasm32-wasip1, installed in
    /// the default allowlisted module dir `<root>/modules` (SA-16).
    fn wasm_module(root: &std::path::Path) -> String {
        std::fs::create_dir_all(root.join("modules")).unwrap();
        std::fs::copy(fixture_path(), root.join("modules/counter.wasm")).unwrap();
        "wasm:counter.wasm".into()
    }

    /// The wasm analogue of the vat's persist-failure regression test: after
    /// a successful turn, make every CAS fsync fail and assert the next turn's reply is
    /// suppressed (the caller's promise FAILS) and the cell's durable state
    /// stays at the last flushed snapshot.
    #[tokio::test]
    async fn wasm_persist_failure_suppresses_reply_and_keeps_last_durable_state() {
        let root = std::env::temp_dir().join(format!(
            "sp-wasm-cell-{}-{}",
            std::process::id(),
            sieveplate_core::ids::next_id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();

        // Host::start uses ContentStore::open(root/"objects"); mirror that.
        let store = Arc::new(ContentStore::open(root.join("objects")).unwrap());
        let manager = Arc::new(WasmCellManager::new(
            Arc::clone(&store),
            &root,
            Arc::new(Metrics::new()),
        ));
        let fabric = Fabric::new("test-host", Promises::new());

        manager
            .create(
                &fabric,
                "wctr".into(),
                "core".into(),
                wasm_module(&root),
                vec![],
                None,
            )
            .await
            .unwrap();
        let port = Port::new("test-host", "core", "wctr");

        // Turn 1: add 5 — commits, replies, and its snapshot is fsynced
        // BEFORE the reply is delivered.
        let r1 = fabric
            .call(
                port.clone(),
                "add",
                5u64.to_le_bytes().to_vec(),
                Duration::from_secs(30),
            )
            .await
            .unwrap();
        let _ = r1;
        assert_eq!(
            store.flush().unwrap(),
            0,
            "wasm turn must flush the deferred snapshot before delivering the reply"
        );

        // Snapshot of the last durable state, for the rollback comparison.
        let h1 = manager.snapshot("core", "wctr").unwrap();

        // Inject failure: every CAS fsync fails, so the turn's commit
        // cannot be made durable (reads still work). This used to chmod the
        // staging dir read-only, which root ignores: run as root the turn
        // succeeded and the test hung (review I8).
        store.inject_sync_faults(u64::MAX);

        // Turn 2: the guest runs (its live state file now says 7), but the
        // commit cannot be made durable — the turn must FAIL and the caller
        // must see an error, never a reply.
        let r2 = fabric
            .call(
                port.clone(),
                "add",
                2u64.to_le_bytes().to_vec(),
                Duration::from_secs(30),
            )
            .await;
        let err = r2.unwrap_err();
        assert!(
            err.to_string().contains("durable persist failed"),
            "caller must see the durability failure, got: {err}"
        );

        // Restore the store, then prove the cell rolled back to the last
        // DURABLE state: the next turn re-materializes from the CAS hash
        // that was current before the failure (5, not the uncommitted 7).
        store.inject_sync_faults(0);
        let n = fabric
            .call(port.clone(), "get", vec![], Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(
            u64::from_le_bytes(n[..8].try_into().unwrap()),
            5,
            "state must be the last durable snapshot, not the uncommitted turn's value"
        );

        // And the published hash still points at the durable snapshot.
        let h2 = manager.snapshot("core", "wctr").unwrap();
        assert_eq!(
            h2, h1,
            "state_hash must not advance past the last durable snapshot"
        );
        assert_eq!(store.get(&h2).unwrap().unwrap(), b"5");

        manager.destroy(&fabric, "core", "wctr").unwrap();
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Replay cell through the fabric: outputs (sends) are delivered once
    /// live; restart recovers by replay with the same state and re-sends
    /// nothing.
    #[tokio::test]
    async fn replay_cell_restart_never_resends_outputs() {
        let root = sa_root("replay");
        let kit = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../examples/cells/replay-kit.wasm")
            .canonicalize()
            .unwrap();
        let tpl = format!("wasm:{}#deterministic", kit.display());
        let fabric = Fabric::new("test-host", Promises::new());
        let (sink_tx, mut sink_rx) = mpsc::channel::<Envelope>(64);
        fabric.attach_proxy("core", "sink", sink_tx);
        let caps = vec![Cap {
            target: Port::new("test-host", "core", "sink"),
            rights: Rights(Rights::SEND),
        }];
        let port = Port::new("test-host", "core", "rk");
        let mut live = 0u64;
        for incarnation in 0..2 {
            let store = Arc::new(ContentStore::open(root.join("objects")).unwrap());
            let log =
                Arc::new(sieveplate_store::EventLog::open(root.join("events.jsonl")).unwrap());
            let m = Arc::new(WasmCellManager::new(store, &root, Arc::new(Metrics::new())));
            // SA-16: the committed kit lives outside <root>/modules
            let mut dirs = m.module_dirs();
            dirs.push(kit.parent().unwrap().to_path_buf());
            m.set_module_dirs(dirs);
            m.set_log(Arc::clone(&log));
            let c = m
                .create(
                    &fabric,
                    "rk".into(),
                    "core".into(),
                    tpl.clone(),
                    caps.clone(),
                    None,
                )
                .await
                .unwrap();
            let rc = c.replay.clone().unwrap();
            assert_eq!(rc.seq(), incarnation * 3, "recovered by replay");
            for _ in 0..3 {
                let r = fabric
                    .call(
                        port.clone(),
                        "send",
                        b"test-host/core/sink".to_vec(),
                        Duration::from_secs(30),
                    )
                    .await
                    .unwrap();
                live = u64::from_le_bytes(r[..8].try_into().unwrap());
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            let mut got = 0;
            while sink_rx.try_recv().is_ok() {
                got += 1;
            }
            assert_eq!(
                got, 3,
                "incarnation {incarnation}: exactly the live sends, no replayed ones"
            );
            m.destroy(&fabric, "core", "rk").unwrap();
            m.wait_pumps(Duration::from_secs(5)).await;
            drop(c);
            drop(rc);
            drop(m);
            drop(log);
        }
        assert_eq!(live, 6);
        let _ = std::fs::remove_dir_all(&root);
    }

    fn sa_root(tag: &str) -> std::path::PathBuf {
        let root = std::env::temp_dir().join(format!(
            "sp-wasm-sa-{tag}-{}-{}",
            std::process::id(),
            sieveplate_core::ids::next_id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        root
    }

    /// SA-04 regression: a cell or vat name that would escape
    /// `wasm-state/` is rejected before any directory is created.
    #[tokio::test]
    async fn traversal_cell_name_rejected() {
        let root = sa_root("trav");
        let store = Arc::new(ContentStore::open(root.join("objects")).unwrap());
        let manager = Arc::new(WasmCellManager::new(store, &root, Arc::new(Metrics::new())));
        let fabric = Fabric::new("test-host", Promises::new());
        for (vat, name) in [("core", "../../escape"), ("..", "x"), ("core", "a/b")] {
            let r = manager
                .create(
                    &fabric,
                    name.into(),
                    vat.into(),
                    wasm_module(&root),
                    vec![],
                    None,
                )
                .await;
            assert!(r.is_err(), "{vat}/{name} accepted");
        }
        assert!(!root.join("escape").exists());
        assert!(!root.parent().unwrap().join("escape").exists());
        let _ = std::fs::remove_dir_all(&root);
    }

    fn hostile(wat: &str) -> (Store<TurnData>, wasmtime::Instance) {
        let bytes = wat::parse_str(wat).unwrap();
        let rt = compile(&bytes).unwrap();
        let mut store =
            turn_store(&rt.engine, WasiCtxBuilder::new().build_p1(), 1_000_000).unwrap();
        let inst = rt.linker.instantiate(&mut store, &rt.module).unwrap();
        (store, inst)
    }

    /// SA-05 regression: an infinite-looping guest runs out of fuel and
    /// traps instead of pinning a blocking thread forever.
    #[test]
    fn infinite_loop_guest_exhausts_fuel() {
        let (mut store, inst) = hostile(
            r#"(module (memory (export "memory") 1) (func (export "_start") (loop br 0)))"#,
        );
        let f = inst.get_typed_func::<(), ()>(&mut store, "_start").unwrap();
        assert!(f.call(&mut store, ()).is_err(), "looping guest returned");
    }

    /// SA-05 regression: memory.grow past the cap returns -1.
    #[test]
    fn memory_grow_past_cap_denied() {
        let (mut store, inst) = hostile(
            r#"(module (memory (export "memory") 1)
                 (func (export "grow") (param i32) (result i32)
                   (memory.grow (local.get 0))))"#,
        );
        let f = inst.get_typed_func::<i32, i32>(&mut store, "grow").unwrap();
        // 1 GiB (16384 pages) exceeds the 512 MiB cap.
        assert_eq!(f.call(&mut store, 16384).unwrap(), -1);
        // A modest growth is still allowed.
        assert_eq!(f.call(&mut store, 16).unwrap(), 1);
    }

    /// SA-16: `wasm:<path>` may only name files inside an allowlisted
    /// module dir; absolute host paths, `..` and symlink escapes are
    /// refused; the content-hash form loads from the CAS.
    #[test]
    fn sa16_wasm_module_paths_confined() {
        let root = sa_root("sa16");
        let store = Arc::new(ContentStore::open(root.join("objects")).unwrap());
        let manager = WasmCellManager::new(Arc::clone(&store), &root, Arc::new(Metrics::new()));
        let rel = wasm_module(&root);
        let fixture = std::fs::read(fixture_path()).unwrap();
        assert_eq!(manager.module_bytes(&rel).unwrap(), fixture);
        // absolute path inside the module dir is fine
        let abs = format!(
            "wasm:{}",
            root.join("modules/counter.wasm")
                .canonicalize()
                .unwrap()
                .display()
        );
        assert!(manager.module_bytes(&abs).is_ok());
        // host files and traversal are refused
        std::fs::write(root.join("x.wasm"), &fixture).unwrap();
        for bad in [
            "wasm:/etc/passwd",
            "wasm:../x.wasm",
            "wasm:modules/../../x.wasm",
            &format!("wasm:{}", fixture_path().display()),
        ] {
            let e = manager.module_bytes(bad).expect_err(bad);
            assert!(e.to_string().contains("refused"), "{bad}: {e}");
        }
        // symlink inside the module dir pointing outside it
        std::os::unix::fs::symlink(root.join("x.wasm"), root.join("modules/escape.wasm")).unwrap();
        assert!(manager.module_bytes("wasm:escape.wasm").is_err());
        // content-hash form
        let h = store.put(&fixture).unwrap();
        assert_eq!(
            manager.module_bytes(&format!("wasm:sha256:{h}")).unwrap(),
            fixture
        );
        assert!(manager
            .module_bytes("wasm:sha256:../../etc/passwd")
            .is_err());
        let _ = std::fs::remove_dir_all(&root);
    }
}
