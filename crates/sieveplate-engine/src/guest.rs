//! Process and WebAssembly cells in a cluster.
//!
//! On a single machine these cells keep their own state pointers in the
//! host's event log. A cluster cell's state is saved from its vat, together
//! with the messages it sends, and handed on by it. So here such a cell is a
//! thread cell that has a guest do the work: it gives the guest the message,
//! waits for what comes of it, and has the vat commit that like any other
//! turn. Saving, moving, takeover and messages between cells need to know
//! nothing about it.
//!
//! What the guest may do is the same as on a single machine: a process runs
//! under the same sandbox, a module sees `/state` and nothing else, and
//! whatever either sends is checked against the cell's capabilities here.
//!
//! The kind of cell is part of its template id, which is saved with it:
//! `wasm:...` and `cas:...` as ever, `process:<template>` for a process, or
//! `process:{...}` with its sandbox and idle time if those are not the
//! usual ones.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sieveplate_core::{
    BoxedCell, Cap, Cell, CellError, CellFactory, Envelope, Port, PromiseId, TurnCtx,
};
use sieveplate_jail::proto::{ParentToWorker, WorkerToParent};
use sieveplate_jail::{JailProc, SandboxPolicy};
use tokio::sync::mpsc;

use crate::host::{CellSpec, Host, Isolation};
use crate::proc_cell::ProcCellManager;

/// A worker process that is not through with a message by then is killed:
/// the cells of its vat are waiting. (A module has its fuel.)
const TURN_LIMIT: Duration = Duration::from_secs(30);

const PROCESS: &str = "process:";

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// A process cell's template id, where the plain form does not say it all.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Process {
    template: String,
    #[serde(default)]
    sandbox: SandboxPolicy,
    /// End the process after this long without a message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    idle_ms: Option<u64>,
}

impl Process {
    fn parse(id: &str) -> Option<Result<Self, CellError>> {
        let rest = id.strip_prefix(PROCESS)?;
        if !rest.starts_with('{') {
            return Some(Ok(Process {
                template: rest.to_string(),
                sandbox: SandboxPolicy::default(),
                idle_ms: None,
            }));
        }
        Some(
            serde_json::from_str(rest)
                .map_err(|e| CellError::Other(format!("template '{id}': {e}"))),
        )
    }

    fn id(&self) -> Result<String, CellError> {
        let json = |p: &SandboxPolicy| serde_json::to_value(p).ok();
        if self.idle_ms.is_none()
            && json(&self.sandbox) == json(&SandboxPolicy::default())
            && !self.template.starts_with('{')
        {
            return Ok(format!("{PROCESS}{}", self.template));
        }
        let all = serde_json::to_string(self).map_err(|e| CellError::Other(e.to_string()))?;
        Ok(format!("{PROCESS}{all}"))
    }
}

/// The cell as a cluster runs it: in a vat, whatever it is.
pub(crate) fn in_a_vat(spec: &CellSpec) -> Result<CellSpec, CellError> {
    let mut s = spec.clone();
    match spec.isolation {
        Isolation::Thread => return Ok(s),
        Isolation::Wasm => {
            if !is_module(&spec.template) {
                return Err(CellError::Other(format!(
                    "template '{}' is not a wasm: or cas: module reference",
                    spec.template
                )));
            }
        }
        Isolation::Process => {
            let mut sandbox = spec.sandbox.clone();
            // (Filled in anew wherever a process is started.)
            sandbox.ns_plan = Default::default();
            s.template = Process {
                template: spec.template.clone(),
                sandbox,
                idle_ms: spec.sleep_after_ms,
            }
            .id()?;
        }
    }
    s.isolation = Isolation::Thread;
    // The guest is what takes up room, and it ends by itself.
    s.sleep_after_ms = None;
    Ok(s)
}

fn is_module(template: &str) -> bool {
    template.starts_with("wasm:") || template.starts_with("cas:")
}

/// What the guests of one host have in common.
pub(crate) struct Guests {
    procs: Arc<ProcCellManager>,
    #[cfg(feature = "wasm")]
    wasms: Arc<crate::wasm_cell::WasmCellManager>,
    /// Compiled modules, by the hash of their bytes and their mode.
    #[cfg(feature = "wasm")]
    modules: Mutex<HashMap<(String, bool), Module>>,
    /// Templates that have started here once.
    seen: Mutex<HashSet<String>>,
}

impl Guests {
    /// From now on `host` can run process and WebAssembly cells in its vats.
    pub fn install(host: &Host) -> Arc<Self> {
        let me = Arc::new(Guests {
            procs: host.procs.clone(),
            #[cfg(feature = "wasm")]
            wasms: host.wasms.clone(),
            #[cfg(feature = "wasm")]
            modules: Mutex::default(),
            seen: Mutex::default(),
        });
        let guests = me.clone();
        host.registry.add_resolver(Arc::new(move |id| {
            let made: Result<Arc<dyn CellFactory>, CellError> = if is_module(id) {
                #[cfg(feature = "wasm")]
                {
                    guests.module(id).map(|m| {
                        Arc::new(WasmMaker {
                            id: id.to_string(),
                            module: m,
                            root: guests.wasms.root.join("wasm-state").join("cluster"),
                        }) as Arc<dyn CellFactory>
                    })
                }
                #[cfg(not(feature = "wasm"))]
                Err(CellError::Other(
                    "wasm isolation requires the `wasm` feature".into(),
                ))
            } else {
                Process::parse(id)?.map(|p| {
                    Arc::new(ProcMaker {
                        id: id.to_string(),
                        what: Arc::new(p),
                        procs: guests.procs.clone(),
                    }) as Arc<dyn CellFactory>
                })
            };
            Some(made)
        }));
        me
    }

    /// Can this node run cells of this template? Finds out by starting one,
    /// the first time: a node that cannot must not take such a cell.
    pub async fn check(self: &Arc<Self>, template: &str) -> Result<(), CellError> {
        if !(is_module(template) || template.starts_with(PROCESS))
            || lock(&self.seen).contains(template)
        {
            return Ok(());
        }
        if let Some(p) = Process::parse(template) {
            let p = p?;
            let (jail, _out) = self
                .procs
                .spawn_for_cell(&p.template, None, Vec::new(), &p.sandbox)
                .await?;
            jail.kill();
        } else {
            #[cfg(feature = "wasm")]
            {
                // (Compiling takes a while.)
                let (me, t) = (self.clone(), template.to_string());
                tokio::task::spawn_blocking(move || me.module(&t).map(|_| ()))
                    .await
                    .map_err(|e| CellError::Other(format!("compiling {template}: {e}")))??;
            }
        }
        lock(&self.seen).insert(template.to_string());
        Ok(())
    }

    #[cfg(feature = "wasm")]
    fn module(&self, template: &str) -> Result<Module, CellError> {
        let (name, deterministic) = crate::wasm_replay::split_template(template);
        let bytes = self.wasms.module_bytes(name)?;
        let key = (sieveplate_store::content_hash(&bytes), deterministic);
        // Held while compiling: the next one wants the same module.
        let mut all = lock(&self.modules);
        if let Some(m) = all.get(&key) {
            return Ok(m.clone());
        }
        let m = if deterministic {
            Module::Deterministic(Arc::new(crate::wasm_replay::compile_deterministic(&bytes)?))
        } else {
            Module::Plain(Arc::new(crate::wasm_cell::compile(&bytes)?))
        };
        all.insert(key, m.clone());
        Ok(m)
    }
}

/// A guest's state as the cell saves it: none yet, or these bytes.
fn encode(state: Option<&[u8]>) -> Vec<u8> {
    let mut v = Vec::with_capacity(1 + state.map_or(0, <[u8]>::len));
    match state {
        None => v.push(0),
        Some(s) => {
            v.push(1);
            v.extend_from_slice(s);
        }
    }
    v
}

fn decode(data: &[u8]) -> Result<Option<Vec<u8>>, CellError> {
    match data.split_first() {
        Some((0, [])) => Ok(None),
        Some((1, s)) => Ok(Some(s.to_vec())),
        _ => Err(CellError::Store("saved guest state is damaged".into())),
    }
}

/// Send what a guest asked to be sent; what its cell may not do is left out,
/// as on a single machine. The id of the call's promise, if it is a call.
fn pass_on(
    ctx: &mut TurnCtx<'_>,
    to: &Port,
    kind: &str,
    payload: Vec<u8>,
    call: bool,
) -> Option<PromiseId> {
    // (A module may leave the host out.)
    let to = if to.host.is_empty() {
        format!("{}/{}", to.vat, to.cell)
    } else {
        to.to_path()
    };
    let r = if call {
        ctx.call(&to, kind, payload).map(Some)
    } else {
        ctx.send(&to, kind, payload).map(|()| None)
    };
    r.unwrap_or_else(|e| {
        tracing::warn!(cell = %ctx.self_port().to_path(), to, kind, error = %e, "a guest's message was not sent");
        None
    })
}

// ---------------------------------------------------------------- processes

struct ProcMaker {
    id: String,
    what: Arc<Process>,
    procs: Arc<ProcCellManager>,
}

impl CellFactory for ProcMaker {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::new(ProcGuest {
            what: self.what.clone(),
            procs: self.procs.clone(),
            state: None,
            parked: Arc::default(),
            frames: 0,
        }))
    }
    fn descriptor(&self) -> String {
        self.id.clone()
    }
}

/// A running worker process. Dropping it ends the process.
struct Worker {
    jail: JailProc,
    out: mpsc::Receiver<WorkerToParent>,
    /// What it was started with.
    caps: Vec<Cap>,
    used: Instant,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.jail.kill();
    }
}

/// The worker between two messages.
#[derive(Default)]
struct Parked {
    worker: Option<Worker>,
    /// Somebody looks whether it has been idle for too long.
    watched: bool,
}

struct ProcGuest {
    what: Arc<Process>,
    procs: Arc<ProcCellManager>,
    /// After the last message, as the worker reported it. The worker, if
    /// there is one, is in this state.
    state: Option<Vec<u8>>,
    parked: Arc<Mutex<Parked>>,
    frames: u64,
}

impl ProcGuest {
    async fn worker(&self, caps: Vec<Cap>) -> Result<Worker, CellError> {
        let parked = lock(&self.parked).worker.take();
        if let Some(w) = parked.filter(|w| !w.jail.is_dead() && w.caps == caps) {
            return Ok(w);
        }
        let (jail, out) = self
            .procs
            .spawn_for_cell(
                &self.what.template,
                self.state.clone(),
                caps.clone(),
                &self.what.sandbox,
            )
            .await?;
        Ok(Worker {
            jail,
            out,
            caps,
            used: Instant::now(),
        })
    }

    fn park(&self, mut w: Worker) {
        w.used = Instant::now();
        let mut p = lock(&self.parked);
        p.worker = Some(w);
        let Some(idle) = self.what.idle_ms.map(Duration::from_millis) else {
            return;
        };
        if !std::mem::replace(&mut p.watched, true) {
            tokio::spawn(end_when_idle(Arc::downgrade(&self.parked), idle));
        }
    }
}

async fn end_when_idle(parked: Weak<Mutex<Parked>>, idle: Duration) {
    let mut wait = idle;
    loop {
        tokio::time::sleep(wait).await;
        let Some(p) = parked.upgrade() else { return };
        let ended = {
            let mut p = lock(&p);
            let unused = p
                .worker
                .as_ref()
                .map_or(Duration::ZERO, |w| w.used.elapsed());
            if unused >= idle {
                p.watched = false;
                p.worker.take()
            } else {
                wait = idle - unused;
                None
            }
        };
        if ended.is_some() {
            return;
        }
    }
}

/// All that came of one message.
#[derive(Default)]
struct Outcome {
    reply: Option<Vec<u8>>,
    sent: Vec<Envelope>,
    pipes: Vec<(PromiseId, sieveplate_core::Continuation)>,
    state: Option<Vec<u8>>,
    fault: Option<String>,
}

impl Worker {
    /// Give the worker a message and wait until it is through with it.
    async fn turn(&mut self, env: &Envelope, frame: u64) -> Result<Outcome, CellError> {
        let gone = || CellError::Other("the worker process ended".into());
        let mut given = env.clone();
        given.dedup = None;
        // It answers in order: what comes before the pong is this message's.
        for m in [
            ParentToWorker::Envelope(given),
            ParentToWorker::Ping { pid: frame },
        ] {
            self.jail.stdin_tx.send(m).await.map_err(|_| gone())?;
        }
        let mut o = Outcome::default();
        loop {
            match self.out.recv().await.ok_or_else(gone)? {
                WorkerToParent::Pong { pid } if pid == frame => return Ok(o),
                WorkerToParent::Envelope(e) if e.kind == Envelope::KIND_REPLY => {
                    if env.reply_to == Some(e.id) && o.reply.is_none() {
                        o.reply = Some(e.payload);
                    } else {
                        tracing::warn!(cell = %env.to.to_path(), pid = e.id, "worker reply for a promise it does not owe; dropped");
                    }
                }
                WorkerToParent::Envelope(e) => {
                    if e.from.as_ref() == Some(&env.to) {
                        o.sent.push(e);
                    } else {
                        tracing::warn!(cell = %env.to.to_path(), from = ?e.from, "worker envelope denied: not its own port");
                    }
                }
                WorkerToParent::Pipe { pid, cont } => o.pipes.push((pid, cont)),
                WorkerToParent::Persist { state } => o.state = Some(state),
                WorkerToParent::Fault { reason } => o.fault = Some(reason),
                _ => {}
            }
        }
    }
}

#[async_trait::async_trait]
impl Cell for ProcGuest {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        let caps = ctx.capabilities().into_iter().map(|(_, c)| c).collect();
        let mut w = self.worker(caps).await?;
        self.frames += 1;
        // If this does not come to an end the worker is dropped with it.
        let o = tokio::time::timeout(TURN_LIMIT, w.turn(env, self.frames))
            .await
            .map_err(|_| CellError::Timeout(TURN_LIMIT.as_millis() as u64))??;
        self.park(w);
        if let Some(reason) = o.fault {
            // (It has undone the turn.)
            return Err(CellError::Other(reason));
        }
        if o.state.is_some() {
            self.state = o.state;
        }
        // The worker's promise ids mean nothing here.
        let mut ids: HashMap<PromiseId, PromiseId> = HashMap::new();
        for e in o.sent {
            let id = pass_on(ctx, &e.to, &e.kind, e.payload, e.reply_to.is_some());
            if let (Some(theirs), Some(ours)) = (e.reply_to, id) {
                ids.insert(theirs, ours);
            }
        }
        for (pid, cont) in o.pipes {
            let Some(on) = ids.get(&pid).copied() else {
                continue;
            };
            match ctx.pipe(on, &cont.to.to_path(), &cont.kind) {
                Ok(next) => {
                    ids.extend(cont.next.map(|theirs| (theirs, next)));
                }
                Err(e) => {
                    tracing::warn!(cell = %env.to.to_path(), to = %cont.to.to_path(), error = %e, "worker continuation denied")
                }
            }
        }
        if let Some(r) = o.reply {
            ctx.set_reply(r);
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(encode(self.state.as_deref()))
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        let state = decode(data)?;
        if state != self.state {
            // The worker is in another one.
            drop(lock(&self.parked).worker.take());
            self.state = state;
        }
        Ok(())
    }
}

// ------------------------------------------------------------------ modules

#[cfg(feature = "wasm")]
#[derive(Clone)]
enum Module {
    Plain(Arc<crate::wasm_cell::WasmRuntime>),
    /// `...#deterministic`: the module sees no clock and no randomness but
    /// what its input fixes. Its state is saved like any other cell's here,
    /// so nothing is replayed.
    Deterministic(Arc<crate::wasm_replay::DetRuntime>),
}

#[cfg(feature = "wasm")]
struct WasmMaker {
    id: String,
    module: Module,
    root: std::path::PathBuf,
}

#[cfg(feature = "wasm")]
impl CellFactory for WasmMaker {
    fn build(&self) -> Result<BoxedCell, CellError> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static N: AtomicU64 = AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(WasmGuest {
            module: self.module.clone(),
            state: None,
            dir: StateDir(self.root.join(format!("{}-{n}", std::process::id()))),
        }))
    }
    fn descriptor(&self) -> String {
        self.id.clone()
    }
}

/// The directory a module sees as `/state` while it runs.
#[cfg(feature = "wasm")]
struct StateDir(std::path::PathBuf);

#[cfg(feature = "wasm")]
impl Drop for StateDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[cfg(feature = "wasm")]
struct WasmGuest {
    module: Module,
    state: Option<Vec<u8>>,
    dir: StateDir,
}

#[cfg(feature = "wasm")]
impl WasmGuest {
    /// One run of the module over the state: its output, and the new state.
    fn run(
        module: &Module,
        dir: &std::path::Path,
        env: &Envelope,
        state: Option<&[u8]>,
    ) -> Result<(String, Option<Vec<u8>>), String> {
        let line = crate::wasm_cell::turn_json(env)?;
        match module {
            Module::Plain(rt) => {
                // Only `state.bin` outlasts a turn. Elsewhere a file beside
                // it does until a restart; here the next turn may well be
                // on another node.
                let _ = std::fs::remove_dir_all(dir);
                std::fs::create_dir_all(dir).map_err(|e| format!("state dir: {e}"))?;
                crate::wasm_cell::put_state_file(&dir.join("state.bin"), state)?;
                let out = crate::wasm_cell::run_guest(rt, dir, line)
                    .map_err(crate::wasm_replay::TurnFailure::reason)?;
                match std::fs::read(dir.join("state.bin")) {
                    Ok(s) => Ok((out, Some(s))),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok((out, None)),
                    Err(e) => Err(format!("state harvest: {e}")),
                }
            }
            Module::Deterministic(rt) => {
                let input = crate::wasm_replay::TurnInput {
                    seq: env.id,
                    ts_ns: sieveplate_store::fencing::wall_ms() * 1_000_000,
                    stdin: line,
                };
                let (s, lines) = crate::wasm_replay::execute(
                    rt,
                    dir,
                    &env.to.to_path(),
                    &input,
                    state.unwrap_or_default(),
                    false,
                )?;
                Ok((lines.join("\n"), Some(s)))
            }
        }
    }
}

#[cfg(feature = "wasm")]
#[async_trait::async_trait]
impl Cell for WasmGuest {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        use crate::wasm_cell::{parse_guest_lines, GuestMessage};
        let failed = |e: String| CellError::Other(format!("wasm turn failed: {e}"));
        // A module may take its time: not on the vat's own thread.
        let (module, dir) = (self.module.clone(), self.dir.0.clone());
        let (given, state) = (env.clone(), self.state.clone());
        let (out, state) = tokio::task::spawn_blocking(move || {
            WasmGuest::run(&module, &dir, &given, state.as_deref())
        })
        .await
        .map_err(|e| failed(e.to_string()))?
        .map_err(failed)?;
        let name = env.to.to_path();
        let messages = parse_guest_lines(&name, out.lines().filter(|l| !l.trim().is_empty()));
        for m in &messages {
            match m {
                GuestMessage::Error(e) => return Err(failed(format!("guest error: {e}"))),
                GuestMessage::Send {
                    reply_to: Some(_), ..
                } => {
                    return Err(failed(
                        "in a cluster a module cannot pass its caller's promise on (a send with reply_to)"
                            .into(),
                    ))
                }
                _ => {}
            }
        }
        if state.is_some() {
            self.state = state;
        }
        let mut answered = false;
        for m in messages {
            match m {
                GuestMessage::Reply { id, payload } if env.reply_to == Some(id) && !answered => {
                    answered = true;
                    ctx.set_reply(payload);
                }
                GuestMessage::Reply { id, .. } => {
                    tracing::warn!(cell = %name, pid = id, "wasm reply for a promise it does not owe; dropped")
                }
                GuestMessage::Send {
                    to, kind, payload, ..
                } => {
                    pass_on(ctx, &to, &kind, payload, false);
                }
                GuestMessage::Error(_) => {}
            }
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(encode(self.state.as_deref()))
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        self.state = decode(data)?;
        Ok(())
    }
}
