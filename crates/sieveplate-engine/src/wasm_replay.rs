//! Deterministic-replay durability for wasm cells (ADR-0001 "log-first
//! core", option B). See `docs/deterministic-replay.md`.
//!
//! A replay cell is a wasm cell whose guest runs with determinism
//! enforced, so its state is a pure function of
//! `(module, checkpoint, logged inputs)`:
//!
//! - Wasmtime is configured for determinism: NaN canonicalization, no
//!   threads / shared memory, relaxed-SIMD forced to its deterministic
//!   lowering, fuel as the only notion of time.
//! - The WASI clock and random imports are replaced by host functions
//!   that return values derived from the LOG: `clock_time_get` returns the
//!   turn's logged timestamp, `random_get` a PRNG seeded from
//!   `(cell id, turn seq)`. Args and environment are empty. File
//!   timestamps under `/state` are pinned to the logged timestamp.
//! - Imports outside an allowlist (`poll_oneoff`, sockets, `proc_raise`,
//!   anything that is not `wasi_snapshot_preview1`) are rejected when the
//!   module is compiled: the cell is never created.
//!
//! Durability: a committed turn appends only its INPUT (`cell.rinput`:
//! the guest's stdin line plus the logged timestamp) and acks after the
//! group-committed log flush — no state snapshot per turn. Every
//! `checkpoint_every` turns (or `checkpoint_bytes` of logged input) the
//! state goes to the CAS and a `cell.rckpt` record points at it. Every
//! `digest_every` turns the post-turn state digest rides on the input
//! record. Recovery = latest loadable checkpoint + replay of the inputs
//! after it; each logged digest is re-checked, and a mismatch QUARANTINES
//! the cell (it refuses every later turn) instead of silently diverging.
//!
//! Outputs: during replay the guest's stdout (replies / sends) is
//! discarded. Those effects were delivered when the turn first committed
//! (they are only released AFTER the input record is durable), so replay
//! never re-sends them — exactly-once effects are preserved.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use sieveplate_core::CellError;
use sieveplate_store::{content_hash, ContentStore, EventLog, EventRecord};
use wasmtime::{
    Caller, Config, Engine, Extern, Linker, Module, Store, StoreLimits, StoreLimitsBuilder,
};
use wasmtime_wasi::p1::{self, WasiP1Ctx};
use wasmtime_wasi::p2::pipe::{MemoryInputPipe, MemoryOutputPipe};
use wasmtime_wasi::WasiCtxBuilder;

use crate::wasm_cell::{WASM_MAX_MEMORY, WASM_TURN_FUEL};

/// Template suffix that turns a wasm cell into a replay cell:
/// `wasm:cells/kv.wasm#deterministic`.
pub const DETERMINISTIC_SUFFIX: &str = "#deterministic";

/// Log record kinds.
pub const REC_INPUT: &str = "cell.rinput";
pub const REC_CHECKPOINT: &str = "cell.rckpt";
pub const REC_QUARANTINE: &str = "cell.rquarantine";

/// WASI preview1 functions a deterministic guest may import. Everything
/// here is either pure over (stdin, /state) or overridden by a logged
/// value (`clock_*`, `random_get`).
const ALLOWED_IMPORTS: &[&str] = &[
    "args_get",
    "args_sizes_get",
    "environ_get",
    "environ_sizes_get",
    "clock_res_get",
    "clock_time_get",
    "random_get",
    "proc_exit",
    "sched_yield",
    "fd_advise",
    "fd_allocate",
    "fd_close",
    "fd_datasync",
    "fd_fdstat_get",
    "fd_fdstat_set_flags",
    "fd_filestat_get",
    "fd_filestat_set_size",
    "fd_filestat_set_times",
    "fd_pread",
    "fd_prestat_get",
    "fd_prestat_dir_name",
    "fd_pwrite",
    "fd_read",
    "fd_readdir",
    "fd_renumber",
    "fd_seek",
    "fd_sync",
    "fd_tell",
    "fd_write",
    "path_create_directory",
    "path_filestat_get",
    "path_filestat_set_times",
    "path_open",
    "path_readlink",
    "path_remove_directory",
    "path_rename",
    "path_unlink_file",
];

/// Strip [`DETERMINISTIC_SUFFIX`]; returns (template, deterministic).
pub fn split_template(template: &str) -> (&str, bool) {
    match template.strip_suffix(DETERMINISTIC_SUFFIX) {
        Some(t) => (t, true),
        None => (template, false),
    }
}

/// Why a wasm turn did not happen.
pub(crate) enum TurnFailure {
    /// The guest (or its runtime) failed: the message is refused.
    Refused(String),
    /// The turn ran, but could not be made durable and was undone.
    NotSaved(String),
}

impl TurnFailure {
    pub(crate) fn reason(self) -> String {
        match self {
            TurnFailure::Refused(r) | TurnFailure::NotSaved(r) => r,
        }
    }
}

impl From<String> for TurnFailure {
    fn from(r: String) -> Self {
        TurnFailure::Refused(r)
    }
}

/// Checkpoint / digest cadence.
#[derive(Clone, Debug)]
pub struct ReplayConfig {
    /// Checkpoint after this many committed turns (0 = never by count).
    pub checkpoint_every: u64,
    /// ... or once this many input bytes were logged since the last one.
    pub checkpoint_bytes: u64,
    /// Record the post-turn state digest every M turns (1 = every turn).
    pub digest_every: u64,
    /// TEST ONLY: the live run reads the real host clock instead of the
    /// logged timestamp — a deliberately nondeterministic host, used to
    /// prove divergence is detected and quarantined.
    #[doc(hidden)]
    pub test_leak_real_clock: bool,
    /// TEST ONLY: simulate a crash at a point inside the commit.
    #[doc(hidden)]
    pub test_crash: Option<CrashPoint>,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        ReplayConfig {
            checkpoint_every: 256,
            checkpoint_bytes: 4 << 20,
            digest_every: 16,
            test_leak_real_clock: false,
            test_crash: None,
        }
    }
}

/// Simulated crash points (tests only).
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrashPoint {
    /// The guest ran, nothing was logged (the turn was never acked).
    AfterGuestBeforeAppend,
    /// The checkpoint object is in the CAS, its record never written.
    AfterCheckpointObjectBeforeRecord,
}

/// A module compiled under the deterministic configuration.
pub struct DetRuntime {
    engine: Engine,
    module: Module,
    linker: Linker<DetData>,
}

/// Store data for one deterministic turn.
pub struct DetData {
    wasi: WasiP1Ctx,
    limits: StoreLimits,
    now_ns: u64,
    rng: u64,
    leak_real_clock: bool,
}

/// The engine configuration of a replay cell.
fn det_config() -> Config {
    let mut c = Config::new();
    c.consume_fuel(true);
    c.cranelift_nan_canonicalization(true);
    c.wasm_threads(false);
    c.wasm_relaxed_simd(false);
    c.relaxed_simd_deterministic(true);
    c
}

/// Compile `bytes` for deterministic execution. Fails if the module
/// imports anything outside the allowlist.
pub fn compile_deterministic(bytes: &[u8]) -> Result<DetRuntime, CellError> {
    let engine =
        Engine::new(&det_config()).map_err(|e| CellError::Other(format!("wasm engine: {e}")))?;
    let module = Module::from_binary(&engine, bytes)
        .map_err(|e| CellError::Other(format!("bad wasm module: {e}")))?;
    for imp in module.imports() {
        let ok = imp.module() == "wasi_snapshot_preview1" && ALLOWED_IMPORTS.contains(&imp.name());
        if !ok {
            return Err(CellError::Other(format!(
                "deterministic mode denies nondeterministic import {}::{}",
                imp.module(),
                imp.name()
            )));
        }
    }
    let mut linker: Linker<DetData> = Linker::new(&engine);
    p1::add_to_linker_sync(&mut linker, |t| &mut t.wasi)
        .map_err(|e| CellError::Other(format!("linker: {e}")))?;
    linker.allow_shadowing(true);
    let wasi = "wasi_snapshot_preview1";
    linker
        .func_wrap(
            wasi,
            "clock_time_get",
            |mut caller: Caller<'_, DetData>, _id: i32, _prec: i64, out: i32| -> i32 {
                let d = caller.data();
                let ns = if d.leak_real_clock {
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_nanos() as u64)
                        .unwrap_or(0)
                } else {
                    d.now_ns
                };
                guest_write(&mut caller, out, &ns.to_le_bytes())
            },
        )
        .and_then(|l| {
            l.func_wrap(
                wasi,
                "clock_res_get",
                |mut caller: Caller<'_, DetData>, _id: i32, out: i32| -> i32 {
                    guest_write(&mut caller, out, &1u64.to_le_bytes())
                },
            )
        })
        .and_then(|l| {
            l.func_wrap(
                wasi,
                "random_get",
                |mut caller: Caller<'_, DetData>, buf: i32, len: i32| -> i32 {
                    let mut bytes = vec![0u8; len.max(0) as usize];
                    for chunk in bytes.chunks_mut(8) {
                        let v = splitmix(&mut caller.data_mut().rng).to_le_bytes();
                        chunk.copy_from_slice(&v[..chunk.len()]);
                    }
                    guest_write(&mut caller, buf, &bytes)
                },
            )
        })
        .map_err(|e| CellError::Other(format!("linker: {e}")))?;
    Ok(DetRuntime {
        engine,
        module,
        linker,
    })
}

/// WASI errno: 0 = success, 21 = EFAULT, 28 = EINVAL.
fn guest_write(caller: &mut Caller<'_, DetData>, ptr: i32, bytes: &[u8]) -> i32 {
    let Some(Extern::Memory(mem)) = caller.get_export("memory") else {
        return 28;
    };
    match mem.write(caller, ptr as u32 as usize, bytes) {
        Ok(()) => 0,
        Err(_) => 21,
    }
}

fn splitmix(s: &mut u64) -> u64 {
    *s = s.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *s;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// PRNG seed for turn `seq` of cell `id`.
fn seed(id: &str, seq: u64) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in id.as_bytes().iter().chain(seq.to_le_bytes().iter()) {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100_0000_01b3);
    }
    h
}

/// State digest recorded in the log (sha256 of the state bytes).
pub fn digest(state: &[u8]) -> String {
    content_hash(state)
}

/// One logged turn input.
#[derive(Clone, Debug)]
pub struct TurnInput {
    pub seq: u64,
    pub ts_ns: u64,
    pub stdin: Vec<u8>,
}

/// Run one turn deterministically over `state`; returns (new state, guest
/// stdout lines). An `{"op":"error"}` line or a trap leaves the state
/// unchanged (Err for a trap, Ok with the old state for a guest error).
pub(crate) fn execute(
    rt: &DetRuntime,
    dir: &Path,
    id: &str,
    input: &TurnInput,
    state: &[u8],
    leak_real_clock: bool,
) -> Result<(Vec<u8>, Vec<String>), String> {
    // A clean /state per turn: only state.bin exists, with pinned times,
    // so nothing outside (checkpoint, inputs) can influence the guest.
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir).map_err(|e| format!("state dir: {e}"))?;
    let file = dir.join("state.bin");
    let t = std::time::UNIX_EPOCH + std::time::Duration::from_nanos(input.ts_ns);
    if !state.is_empty() {
        std::fs::write(&file, state).map_err(|e| format!("state materialize: {e}"))?;
        let f = std::fs::File::options()
            .write(true)
            .open(&file)
            .map_err(|e| format!("state open: {e}"))?;
        f.set_times(std::fs::FileTimes::new().set_accessed(t).set_modified(t))
            .map_err(|e| format!("state times: {e}"))?;
    }
    let stdout = MemoryOutputPipe::new(1 << 20);
    let mut b = WasiCtxBuilder::new();
    b.stdin(MemoryInputPipe::new(input.stdin.clone()));
    b.stdout(stdout.clone());
    b.stderr(MemoryOutputPipe::new(1 << 16));
    b.preopened_dir(dir, "/state", wasmtime_wasi::FsPerms::ReadWrite)
        .map_err(|e| e.to_string())?;
    let mut store = Store::new(
        &rt.engine,
        DetData {
            wasi: b.build_p1(),
            limits: StoreLimitsBuilder::new()
                .memory_size(WASM_MAX_MEMORY)
                .instances(1)
                .build(),
            now_ns: input.ts_ns,
            rng: seed(id, input.seq),
            leak_real_clock,
        },
    );
    store.limiter(|d| &mut d.limits);
    store
        .set_fuel(WASM_TURN_FUEL)
        .map_err(|e| format!("fuel: {e}"))?;
    let inst = rt
        .linker
        .instantiate(&mut store, &rt.module)
        .map_err(|e| format!("instantiate: {e}"))?;
    let start = inst
        .get_typed_func::<(), ()>(&mut store, "_start")
        .map_err(|e| format!("no _start: {e}"))?;
    if let Err(e) = start.call(&mut store, ()) {
        // proc_exit(0) is a normal exit.
        let ok = e
            .downcast_ref::<wasmtime_wasi::I32Exit>()
            .is_some_and(|x| x.0 == 0);
        if !ok {
            return Err(format!("trap: {e}"));
        }
    }
    let lines: Vec<String> = String::from_utf8_lossy(&stdout.contents())
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(str::to_string)
        .collect();
    if lines.iter().any(|l| is_error_line(l)) {
        return Ok((state.to_vec(), lines));
    }
    let new_state = match std::fs::read(&file) {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => state.to_vec(),
        Err(e) => return Err(format!("state harvest: {e}")),
    };
    Ok((new_state, lines))
}

fn is_error_line(l: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(l)
        .ok()
        .is_some_and(|v| v["op"].as_str() == Some("error"))
}

fn attr<'a>(r: &'a EventRecord, k: &str) -> Option<&'a str> {
    r.attrs
        .iter()
        .find(|(a, _)| a == k)
        .map(|(_, v)| v.as_str())
}

fn b64e(b: &[u8]) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(b)
}

fn b64d(s: &str) -> Result<Vec<u8>, String> {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode(s)
        .map_err(|e| format!("input b64: {e}"))
}

/// The replay engine shared by the leader's recovery and a follower:
/// state + position, advanced only by logged inputs, outputs discarded.
pub struct Replayer {
    vat: String,
    name: String,
    rt: Arc<DetRuntime>,
    dir: PathBuf,
    state: Vec<u8>,
    seq: u64,
    quarantined: Option<String>,
    /// Guest output lines produced during replay and discarded.
    pub suppressed_outputs: u64,
    /// Inputs replayed so far.
    pub replayed: u64,
}

impl Replayer {
    pub fn new(vat: &str, name: &str, rt: Arc<DetRuntime>, dir: PathBuf) -> Self {
        Replayer {
            vat: vat.into(),
            name: name.into(),
            rt,
            dir,
            state: Vec::new(),
            seq: 0,
            quarantined: None,
            suppressed_outputs: 0,
            replayed: 0,
        }
    }

    fn id(&self) -> String {
        format!("{}/{}", self.vat, self.name)
    }

    fn mine(&self, r: &EventRecord) -> bool {
        attr(r, "vat") == Some(self.vat.as_str()) && attr(r, "cell") == Some(self.name.as_str())
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }
    pub fn state(&self) -> &[u8] {
        &self.state
    }
    pub fn digest(&self) -> String {
        digest(&self.state)
    }
    pub fn quarantined(&self) -> Option<&str> {
        self.quarantined.as_deref()
    }

    /// Start from the latest checkpoint in `records` whose object `store`
    /// holds and whose digest verifies (older ones are tried next).
    pub fn seek_checkpoint(&mut self, records: &[EventRecord], store: &ContentStore) {
        for r in records.iter().rev() {
            if r.kind != REC_CHECKPOINT || !self.mine(r) {
                continue;
            }
            let (Some(seq), Some(snap), Some(dg)) = (
                attr(r, "seq").and_then(|s| s.parse::<u64>().ok()),
                attr(r, "snap"),
                attr(r, "digest"),
            ) else {
                continue;
            };
            if seq <= self.seq {
                return;
            }
            if let Ok(Some(bytes)) = store.get(snap) {
                if digest(&bytes) == dg {
                    self.state = bytes;
                    self.seq = seq;
                    return;
                }
            }
        }
    }

    /// Apply every logged input of this cell with seq > current, in order.
    /// Gaps and digest mismatches quarantine. Returns inputs applied.
    pub fn apply(&mut self, records: &[EventRecord]) -> Result<u64, String> {
        if let Some(q) = &self.quarantined {
            return Err(format!("quarantined: {q}"));
        }
        let mut n = 0;
        for r in records {
            if r.kind != REC_INPUT || !self.mine(r) {
                continue;
            }
            let seq: u64 = attr(r, "seq")
                .and_then(|s| s.parse().ok())
                .ok_or("input without seq")?;
            if seq <= self.seq {
                continue;
            }
            if seq != self.seq + 1 {
                return Err(self.quarantine(format!(
                    "input log gap: at seq {} next logged is {seq}",
                    self.seq
                )));
            }
            let input = TurnInput {
                seq,
                ts_ns: attr(r, "ts").and_then(|s| s.parse().ok()).unwrap_or(0),
                stdin: b64d(attr(r, "in").unwrap_or(""))?,
            };
            let (state, lines) =
                match execute(&self.rt, &self.dir, &self.id(), &input, &self.state, false) {
                    Ok(x) => x,
                    Err(e) => {
                        return Err(self.quarantine(format!("replay of seq {seq} failed: {e}")))
                    }
                };
            // Outputs of a replayed turn were delivered when it first
            // committed: drop them (exactly-once effects).
            self.suppressed_outputs += lines.len() as u64;
            self.state = state;
            self.seq = seq;
            self.replayed += 1;
            n += 1;
            if let Some(want) = attr(r, "digest") {
                let got = digest(&self.state);
                if got != want {
                    return Err(self.quarantine(format!(
                        "nondeterminism detected at seq {seq}: logged digest {want}, replay {got}"
                    )));
                }
            }
        }
        Ok(n)
    }

    fn quarantine(&mut self, why: String) -> String {
        tracing::error!(cell = %self.id(), %why, "replay cell quarantined");
        self.quarantined = Some(why.clone());
        why
    }
}

/// Attributes of a log record.
type Attrs = Vec<(String, String)>;

/// Counters for one recovery.
#[derive(Clone, Debug, Default)]
pub struct RecoveryStats {
    pub checkpoint_seq: u64,
    pub replayed: u64,
    pub suppressed_outputs: u64,
    pub micros: u64,
}

/// A live (leader) replay cell: durable turns log inputs only.
pub struct ReplayCell {
    pub vat: String,
    pub name: String,
    store: Arc<ContentStore>,
    log: Arc<EventLog>,
    cfg: ReplayConfig,
    inner: Mutex<Inner>,
}

struct Inner {
    r: Replayer,
    since_ckpt_turns: u64,
    since_ckpt_bytes: u64,
    last_ckpt: Option<String>,
}

impl ReplayCell {
    /// Open the cell, recovering from `log`: latest checkpoint + replay.
    /// A cell whose replay diverges opens QUARANTINED (see
    /// [`ReplayCell::quarantined`]); every later turn is refused.
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        vat: &str,
        name: &str,
        module: &[u8],
        dir: PathBuf,
        store: Arc<ContentStore>,
        log: Arc<EventLog>,
        cfg: ReplayConfig,
    ) -> Result<(Self, RecoveryStats), CellError> {
        let rt = Arc::new(compile_deterministic(module)?);
        let t0 = std::time::Instant::now();
        let records = log.records().map_err(CellError::from)?;
        let mut r = Replayer::new(vat, name, rt, dir);
        r.seek_checkpoint(&records, &store);
        let ckpt = r.seq;
        if let Err(e) = r.apply(&records) {
            let _ = log.append(
                REC_QUARANTINE,
                vec![
                    ("vat".into(), vat.into()),
                    ("cell".into(), name.into()),
                    ("reason".into(), e),
                ],
            );
            let _ = log.flush();
        }
        let stats = RecoveryStats {
            checkpoint_seq: ckpt,
            replayed: r.replayed,
            suppressed_outputs: r.suppressed_outputs,
            micros: t0.elapsed().as_micros() as u64,
        };
        Ok((Self::from_replayer(r, store, log, cfg), stats))
    }

    /// Promote a caught-up follower to leader on `log` (failover). Writes
    /// a checkpoint first so the new log is self-contained.
    pub fn promote(
        r: Replayer,
        store: Arc<ContentStore>,
        log: Arc<EventLog>,
        cfg: ReplayConfig,
    ) -> Result<Self, CellError> {
        if let Some(q) = r.quarantined() {
            return Err(CellError::Other(format!(
                "cannot promote: quarantined: {q}"
            )));
        }
        let c = Self::from_replayer(r, store, log, cfg);
        c.checkpoint().map_err(CellError::Other)?;
        Ok(c)
    }

    fn from_replayer(
        r: Replayer,
        store: Arc<ContentStore>,
        log: Arc<EventLog>,
        cfg: ReplayConfig,
    ) -> Self {
        ReplayCell {
            vat: r.vat.clone(),
            name: r.name.clone(),
            store,
            log,
            cfg,
            inner: Mutex::new(Inner {
                r,
                since_ckpt_turns: 0,
                since_ckpt_bytes: 0,
                last_ckpt: None,
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn seq(&self) -> u64 {
        self.lock().r.seq
    }
    pub fn digest(&self) -> String {
        self.lock().r.digest()
    }
    pub fn state(&self) -> Vec<u8> {
        self.lock().r.state.clone()
    }
    pub fn quarantined(&self) -> Option<String> {
        self.lock().r.quarantined.clone()
    }

    /// One DURABLE turn: run the guest, append its input (+ digest every
    /// M turns), group-commit flush, and only then return the guest's
    /// output lines for delivery. Errored/trapped turns change nothing and
    /// log nothing.
    pub fn turn(&self, stdin: Vec<u8>) -> Result<Vec<String>, String> {
        self.turn_keyed(stdin, None, &mut |_| Ok(Vec::new()))
            .map_err(TurnFailure::reason)
    }

    /// [`Self::turn`], with the key of the message that causes it: logged
    /// with the input, so a repeat of the message is recognised after a
    /// restart. `extra` sees the output lines before the turn is committed
    /// and may add attributes to its record.
    pub(crate) fn turn_keyed(
        &self,
        stdin: Vec<u8>,
        key: Option<&str>,
        extra: &mut dyn FnMut(&[String]) -> Result<Attrs, TurnFailure>,
    ) -> Result<Vec<String>, TurnFailure> {
        let mut g = self.lock();
        if let Some(q) = &g.r.quarantined {
            return Err(format!("cell quarantined: {q}").into());
        }
        let ts_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let input = TurnInput {
            seq: g.r.seq + 1,
            ts_ns,
            stdin,
        };
        let id = g.r.id();
        let (state, lines) = execute(
            &g.r.rt,
            &g.r.dir,
            &id,
            &input,
            &g.r.state,
            self.cfg.test_leak_real_clock,
        )?;
        let more = extra(&lines)?;
        if lines.iter().any(|l| is_error_line(l)) {
            return Ok(lines); // state unchanged, nothing to log
        }
        if self.cfg.test_crash == Some(CrashPoint::AfterGuestBeforeAppend) {
            return Err("simulated crash before append".to_string().into());
        }
        let mut attrs = vec![
            ("vat".to_string(), self.vat.clone()),
            ("cell".to_string(), self.name.clone()),
            ("seq".to_string(), input.seq.to_string()),
            ("ts".to_string(), input.ts_ns.to_string()),
            ("in".to_string(), b64e(&input.stdin)),
        ];
        let m = self.cfg.digest_every.max(1);
        if input.seq.is_multiple_of(m) {
            attrs.push(("digest".into(), digest(&state)));
        }
        if let Some(k) = key {
            attrs.push(("dk".into(), k.to_string()));
        }
        attrs.extend(more);
        self.log
            .append(REC_INPUT, attrs)
            .and_then(|_| self.log.flush())
            .map_err(|e| TurnFailure::NotSaved(format!("turn not committed (input log): {e}")))?;
        g.r.state = state;
        g.r.seq = input.seq;
        g.since_ckpt_turns += 1;
        g.since_ckpt_bytes += input.stdin.len() as u64;
        let due = (self.cfg.checkpoint_every > 0
            && g.since_ckpt_turns >= self.cfg.checkpoint_every)
            || (self.cfg.checkpoint_bytes > 0 && g.since_ckpt_bytes >= self.cfg.checkpoint_bytes);
        if due {
            // A failed checkpoint is not a failed turn: the input is
            // durable; recovery just replays further.
            if let Err(e) = self.checkpoint_locked(&mut g) {
                tracing::warn!(cell = %id, error = %e, "replay checkpoint failed");
            }
        }
        Ok(lines)
    }

    /// Write a checkpoint now; returns its CAS hash.
    pub fn checkpoint(&self) -> Result<String, String> {
        let mut g = self.lock();
        self.checkpoint_locked(&mut g)
    }

    fn checkpoint_locked(&self, g: &mut Inner) -> Result<String, String> {
        let h = self
            .store
            .put_deferred(&g.r.state)
            .and_then(|h| self.store.flush().map(|_| h))
            .map_err(|e| format!("checkpoint persist: {e}"))?;
        if self.cfg.test_crash == Some(CrashPoint::AfterCheckpointObjectBeforeRecord) {
            return Err("simulated crash before checkpoint record".into());
        }
        self.log
            .append(
                REC_CHECKPOINT,
                vec![
                    ("vat".into(), self.vat.clone()),
                    ("cell".into(), self.name.clone()),
                    ("seq".into(), g.r.seq.to_string()),
                    ("snap".into(), h.clone()),
                    ("digest".into(), g.r.digest()),
                ],
            )
            .and_then(|_| self.log.flush())
            .map_err(|e| format!("checkpoint record: {e}"))?;
        g.since_ckpt_turns = 0;
        g.since_ckpt_bytes = 0;
        g.last_ckpt = Some(h.clone());
        Ok(h)
    }
}

/// A replica following a leader's input log (shipped segments / object
/// tier): replays, stays warm, can be promoted on failover.
pub struct ReplayFollower {
    pub r: Replayer,
}

impl ReplayFollower {
    pub fn new(vat: &str, name: &str, module: &[u8], dir: PathBuf) -> Result<Self, CellError> {
        let rt = Arc::new(compile_deterministic(module)?);
        Ok(ReplayFollower {
            r: Replayer::new(vat, name, rt, dir),
        })
    }

    /// Catch up from the records of a shipped log (read-only; safe while
    /// the leader still writes it). `store` lets a cold follower start at a
    /// checkpoint instead of genesis.
    pub fn catch_up(
        &mut self,
        records: &[EventRecord],
        store: Option<&ContentStore>,
    ) -> Result<u64, String> {
        if let Some(s) = store {
            self.r.seek_checkpoint(records, s);
        }
        self.r.apply(records)
    }

    /// Catch up from a log file path (read-only, no lock).
    pub fn catch_up_path(&mut self, path: &Path) -> Result<u64, String> {
        let recs = EventLog::read_records(path).map_err(|e| e.to_string())?;
        self.catch_up(&recs, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kit() -> Vec<u8> {
        let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/cells/replay-kit.wasm");
        std::fs::read(p).unwrap()
    }

    fn root(tag: &str) -> PathBuf {
        let r = std::env::temp_dir().join(format!(
            "sp-replay-{tag}-{}-{}",
            std::process::id(),
            sieveplate_core::ids::next_id()
        ));
        let _ = std::fs::remove_dir_all(&r);
        std::fs::create_dir_all(&r).unwrap();
        r
    }

    fn line(kind: &str, payload: &[u8], reply_to: Option<u64>) -> Vec<u8> {
        let mut v = serde_json::to_vec(&serde_json::json!({
            "op": "turn", "kind": kind, "payload_b64": b64e(payload),
            "reply_to": reply_to, "from": null,
        }))
        .unwrap();
        v.push(b'\n');
        v
    }

    struct Env {
        root: PathBuf,
        store: Arc<ContentStore>,
        log: Option<Arc<EventLog>>,
    }

    impl Env {
        fn new(tag: &str) -> Self {
            let root = root(tag);
            let store = Arc::new(ContentStore::open(root.join("objects")).unwrap());
            let log = Some(Arc::new(EventLog::open(root.join("events.jsonl")).unwrap()));
            Env { root, store, log }
        }
        fn open(&self, cfg: ReplayConfig) -> (ReplayCell, RecoveryStats) {
            ReplayCell::open(
                "core",
                "kv",
                &kit(),
                self.root.join("st"),
                Arc::clone(&self.store),
                Arc::clone(self.log.as_ref().unwrap()),
                cfg,
            )
            .unwrap()
        }
        /// Simulated crash + restart: drop the log handle, reopen it.
        fn restart(&mut self) {
            self.log = None;
            self.log = Some(Arc::new(
                EventLog::open(self.root.join("events.jsonl")).unwrap(),
            ));
        }
    }

    fn mixed_workload(c: &ReplayCell, n: u64) {
        for i in 0..n {
            let l = match i % 4 {
                0 => line("add", &(i + 1).to_le_bytes(), Some(i)),
                1 => line("rand", &[], None),
                2 => line("now", &[], None),
                _ => {
                    let mut p = (i as u32).to_le_bytes().to_vec();
                    p.extend_from_slice(b"value");
                    line("kvput", &p, Some(i))
                }
            };
            c.turn(l).unwrap();
        }
    }

    /// Restart recovery by checkpoint + replay reproduces the live state
    /// bit-for-bit (digest), including clock and random reads.
    #[test]
    fn restart_recovery_by_replay_equals_live_state() {
        let mut env = Env::new("restart");
        let cfg = ReplayConfig {
            checkpoint_every: 7,
            digest_every: 1,
            ..Default::default()
        };
        let (c, s0) = env.open(cfg.clone());
        assert_eq!(s0.replayed, 0);
        mixed_workload(&c, 30);
        let (live_digest, live_seq) = (c.digest(), c.seq());
        drop(c);
        env.restart();
        let (c2, st) = env.open(cfg);
        assert_eq!(c2.quarantined(), None);
        assert_eq!(c2.seq(), live_seq);
        assert_eq!(c2.digest(), live_digest);
        assert_eq!(st.checkpoint_seq, 28, "latest checkpoint used");
        assert_eq!(st.replayed, 2, "only inputs after the checkpoint replayed");
        let _ = std::fs::remove_dir_all(&env.root);
    }

    /// Safe compaction keeps a replay cell's newest checkpoint and the
    /// inputs after it, even when the boundary asked for (and the host's
    /// own cells.checkpoint) lie past them: recovery after compaction still
    /// reproduces the live state.
    #[test]
    fn compaction_keeps_replay_checkpoint_and_inputs() {
        let mut env = Env::new("compact");
        let cfg = ReplayConfig {
            checkpoint_every: 7,
            digest_every: 1,
            ..Default::default()
        };
        let (c, _) = env.open(cfg.clone());
        mixed_workload(&c, 30);
        let (live_digest, live_seq) = (c.digest(), c.seq());
        drop(c);
        // Pad past one segment so the replay records sit in a sealed
        // segment that compaction could delete.
        let log = Arc::clone(env.log.as_ref().unwrap());
        let pad = "x".repeat(4096);
        let mut written = 0u64;
        while written < sieveplate_store::SEGMENT_ROTATE_BYTES + (1 << 20) {
            log.append("test.pad", vec![("p".into(), pad.clone())])
                .unwrap();
            written += pad.len() as u64;
        }
        log.flush().unwrap();
        let rep = crate::compaction::compact_safely(&log, &env.store, u64::MAX, &[]).unwrap();
        assert!(
            rep.plan.reason().contains("cell.rckpt"),
            "replay checkpoint binds: {rep:?}"
        );
        drop(log);
        env.restart();
        let (c2, st) = env.open(cfg);
        assert_eq!(c2.quarantined(), None);
        assert_eq!(c2.seq(), live_seq);
        assert_eq!(c2.digest(), live_digest);
        assert_eq!(st.checkpoint_seq, 28);
        let _ = std::fs::remove_dir_all(&env.root);
    }

    /// The live host leaks the real clock (nondeterministic): the logged
    /// digest cannot be reproduced on replay, so the cell is quarantined
    /// and refuses turns, never silently diverging.
    #[test]
    fn nondeterministic_host_value_is_detected_and_quarantined() {
        let mut env = Env::new("nondet");
        let bad = ReplayConfig {
            checkpoint_every: 0,
            checkpoint_bytes: 0,
            digest_every: 1,
            test_leak_real_clock: true,
            ..Default::default()
        };
        let (c, _) = env.open(bad);
        c.turn(line("add", &3u64.to_le_bytes(), None)).unwrap();
        c.turn(line("now", &[], None)).unwrap();
        drop(c);
        env.restart();
        let (c2, st) = env.open(ReplayConfig::default());
        let q = c2.quarantined().expect("divergence must quarantine");
        assert!(q.contains("nondeterminism detected at seq 2"), "{q}");
        assert_eq!(st.replayed, 2);
        assert!(c2.turn(line("add", &1u64.to_le_bytes(), None)).is_err());
        let recs = env.log.as_ref().unwrap().records().unwrap();
        assert!(recs.iter().any(|r| r.kind == REC_QUARANTINE));
        let _ = std::fs::remove_dir_all(&env.root);
    }

    /// A guest importing anything outside the deterministic allowlist
    /// (here: a host clock import) is rejected at compile.
    #[test]
    fn nondeterministic_import_rejected() {
        let wat = r#"(module
            (import "env" "host_now" (func $now (result i64)))
            (memory (export "memory") 1)
            (func (export "_start") (drop (call $now))))"#;
        let err = compile_deterministic(&wat::parse_str(wat).unwrap())
            .err()
            .expect("must be rejected");
        assert!(err.to_string().contains("env::host_now"), "{err}");
        let wat2 = r#"(module
            (import "wasi_snapshot_preview1" "poll_oneoff" (func (param i32 i32 i32 i32) (result i32)))
            (memory (export "memory") 1)
            (func (export "_start")))"#;
        assert!(compile_deterministic(&wat::parse_str(wat2).unwrap()).is_err());
        // The deterministic kit itself is accepted.
        assert!(compile_deterministic(&kit()).is_ok());
    }

    /// Crash after the guest ran but before its input was logged: the turn
    /// was never acked and is absent after recovery. Crash between the
    /// checkpoint object and its record: recovery uses the older
    /// checkpoint and replays further — same state either way.
    #[test]
    fn crash_mid_turn_and_mid_checkpoint_recover_to_last_acked() {
        let mut env = Env::new("crash");
        let cfg = ReplayConfig {
            checkpoint_every: 4,
            digest_every: 1,
            ..Default::default()
        };
        let (c, _) = env.open(cfg.clone());
        mixed_workload(&c, 9); // checkpoints at 4, 8
        let acked = (c.seq(), c.digest());
        drop(c);
        // Mid-turn crash.
        env.restart();
        let (c, _) = env.open(ReplayConfig {
            test_crash: Some(CrashPoint::AfterGuestBeforeAppend),
            ..cfg.clone()
        });
        assert!(c.turn(line("add", &100u64.to_le_bytes(), None)).is_err());
        drop(c);
        env.restart();
        let (c, st) = env.open(cfg.clone());
        assert_eq!((c.seq(), c.digest()), acked);
        assert_eq!(st.checkpoint_seq, 8);
        drop(c);
        // Mid-checkpoint crash: turns 10..12 commit, the checkpoint at 12
        // writes its object but not its record.
        env.restart();
        let (c, _) = env.open(ReplayConfig {
            test_crash: Some(CrashPoint::AfterCheckpointObjectBeforeRecord),
            ..cfg.clone()
        });
        for i in 0..3u64 {
            c.turn(line("add", &(i + 1).to_le_bytes(), None)).unwrap();
        }
        let acked = (c.seq(), c.digest());
        assert_eq!(acked.0, 12);
        drop(c);
        env.restart();
        let (c, st) = env.open(cfg);
        assert_eq!((c.seq(), c.digest()), acked);
        assert_eq!(st.checkpoint_seq, 8, "orphan checkpoint object ignored");
        assert_eq!(st.replayed, 4);
        let _ = std::fs::remove_dir_all(&env.root);
    }

    /// Tampered input log (a stand-in for any divergence source) is caught
    /// by the recorded digest.
    #[test]
    fn tampered_input_detected() {
        let env = Env::new("tamper");
        let cfg = ReplayConfig {
            checkpoint_every: 0,
            checkpoint_bytes: 0,
            digest_every: 1,
            ..Default::default()
        };
        let (c, _) = env.open(cfg.clone());
        mixed_workload(&c, 5);
        let mut recs = env.log.as_ref().unwrap().records().unwrap();
        let r = recs
            .iter_mut()
            .find(|r| r.kind == REC_INPUT && attr(r, "seq") == Some("1"))
            .unwrap();
        for (k, v) in r.attrs.iter_mut() {
            if k == "in" {
                *v = b64e(&line("add", &999u64.to_le_bytes(), Some(0)));
            }
        }
        let mut f = ReplayFollower::new("core", "kv", &kit(), env.root.join("f")).unwrap();
        let e = f.catch_up(&recs, None).unwrap_err();
        assert!(e.contains("nondeterminism detected at seq 1"), "{e}");
        let _ = std::fs::remove_dir_all(&env.root);
    }

    /// Replication by replay: a follower consuming the leader's log stays
    /// in lock-step (digest equal after N turns), discards every output,
    /// and after the leader dies is promoted with no acked turn lost.
    #[test]
    fn follower_tracks_leader_and_failover_loses_no_acked_turn() {
        let env = Env::new("follow");
        let cfg = ReplayConfig {
            checkpoint_every: 10,
            digest_every: 5,
            ..Default::default()
        };
        let (leader, _) = env.open(cfg.clone());
        let mut f = ReplayFollower::new("core", "kv", &kit(), env.root.join("f")).unwrap();
        let log_path = env.root.join("events.jsonl");
        let mut outputs = 0u64;
        for round in 0..5u64 {
            for i in 0..8u64 {
                let out = leader
                    .turn(line("send", b"core/sink", Some(round * 8 + i)))
                    .unwrap();
                outputs += out.len() as u64;
            }
            f.catch_up_path(&log_path).unwrap();
            assert_eq!(f.r.seq(), leader.seq());
            assert_eq!(f.r.digest(), leader.digest(), "round {round}");
        }
        // Every replayed output was suppressed (send + reply per turn).
        assert_eq!(f.r.suppressed_outputs, outputs);
        assert_eq!(outputs, 80);
        // More acked turns, then the leader dies before the follower polls.
        for _ in 0..3 {
            leader.turn(line("rand", &[], None)).unwrap();
        }
        let acked = (leader.seq(), leader.digest());
        drop(leader);
        drop(env.log);
        f.catch_up_path(&log_path).unwrap();
        assert_eq!((f.r.seq(), f.r.digest()), acked, "no acked turn lost");
        // Promote on a fresh host (own log + CAS) and keep going.
        let r2 = root("follow-b");
        let store2 = Arc::new(ContentStore::open(r2.join("objects")).unwrap());
        let log2 = Arc::new(EventLog::open(r2.join("events.jsonl")).unwrap());
        let newl =
            ReplayCell::promote(f.r, Arc::clone(&store2), Arc::clone(&log2), cfg.clone()).unwrap();
        newl.turn(line("add", &1u64.to_le_bytes(), None)).unwrap();
        let after = (newl.seq(), newl.digest());
        assert_eq!(after.0, acked.0 + 1);
        drop(newl);
        drop(log2);
        let log2 = Arc::new(EventLog::open(r2.join("events.jsonl")).unwrap());
        let (re, _) =
            ReplayCell::open("core", "kv", &kit(), r2.join("st"), store2, log2, cfg).unwrap();
        assert_eq!((re.seq(), re.digest()), after);
        let _ = std::fs::remove_dir_all(&env.root);
        let _ = std::fs::remove_dir_all(&r2);
    }

    /// The PRNG and clock really are log-derived: two independent runs of
    /// the same inputs produce the same state.
    #[test]
    fn same_inputs_same_state_across_runs() {
        let rt = Arc::new(compile_deterministic(&kit()).unwrap());
        let r = root("same");
        let mut digests = vec![];
        for k in 0..2 {
            let mut st = Vec::new();
            for seq in 1..=6u64 {
                let kind = ["rand", "now"][(seq % 2) as usize];
                let inp = TurnInput {
                    seq,
                    ts_ns: 1_000 * seq,
                    stdin: line(kind, &[], None),
                };
                st = execute(&rt, &r.join(format!("d{k}")), "core/x", &inp, &st, false)
                    .unwrap()
                    .0;
            }
            digests.push(digest(&st));
        }
        assert_eq!(digests[0], digests[1]);
        let _ = std::fs::remove_dir_all(&r);
    }
}
