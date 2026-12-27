//! The `Cell` trait — the fundamental unit of computation (L5 "Tissue").
//!
//! A cell is a self-contained actor with private state and a mailbox.
//! Handlers run inside *transactional turns*: the vat snapshots the cell's
//! state before the turn and rolls it back if the handler errors or panics.
//! Cells never block on other cells — they `ctx.send()` (async) or
//! `ctx.call()` (promise-pipelined) and finish their turn.

use sieveplate_store::Hash;

use crate::cap::CapTable;
use crate::envelope::Envelope;
use crate::error::CellError;
use crate::port::Port;
use crate::promise::{Continuation, Promises};
use crate::route::Route;
use std::sync::Arc;

/// A standalone turn runner for cells executing OUTSIDE a vat — the
/// process-cell worker path (`sieveplate-jail`). It owns everything a
/// [`TurnCtx`] borrows, so a worker process can drive cell turns against a
/// mediated route (every send/call flows through the parent process, where
/// the capability table is re-checked and the OS sandbox bounds the
/// process itself).
pub struct TurnRunner {
    outbox: Vec<Envelope>,
    reply: Option<Vec<u8>>,
    caps: CapTable,
    fabric: Arc<dyn Route>,
    promises: Arc<Promises>,
    self_port: Port,
}

impl TurnRunner {
    pub fn new(
        self_port: Port,
        caps: CapTable,
        fabric: Arc<dyn Route>,
        promises: Arc<Promises>,
    ) -> Self {
        TurnRunner {
            outbox: Vec::new(),
            reply: None,
            caps,
            fabric,
            promises,
            self_port,
        }
    }

    /// Borrow the context for one handler invocation.
    pub fn ctx(&mut self) -> TurnCtx<'_> {
        TurnCtx {
            outbox: &mut self.outbox,
            reply: &mut self.reply,
            caps: &self.caps,
            fabric: &self.fabric,
            promises: &self.promises,
            self_port: &self.self_port,
        }
    }

    /// Re-point the runner at a cell port (workers host exactly one cell
    /// per process but stay generic over which).
    pub fn set_self_port(&mut self, port: Port) {
        self.self_port = port;
    }

    /// Drain the outbox produced by the turn.
    pub fn take_outbox(&mut self) -> Vec<Envelope> {
        std::mem::take(&mut self.outbox)
    }

    /// Take the auto-reply payload (if the handler set one).
    pub fn take_reply(&mut self) -> Option<Vec<u8>> {
        self.reply.take()
    }

    /// The capability table this runner enforces.
    pub fn caps(&self) -> &CapTable {
        &self.caps
    }

    pub fn promises(&self) -> &Arc<Promises> {
        &self.promises
    }
}

/// A type-erased cell living in a vat.
pub type BoxedCell = Box<dyn Cell + Send>;

/// Turn context: everything a handler may touch. Sends are capability-
/// checked here (the L2 discipline, userspace edition).
pub struct TurnCtx<'a> {
    pub(crate) outbox: &'a mut Vec<Envelope>,
    pub(crate) reply: &'a mut Option<Vec<u8>>,
    pub(crate) caps: &'a crate::cap::CapTable,
    // Borrowed, not cloned: a clone per turn was two atomic increments
    // (and two decrements) on Arcs shared by every vat of the host.
    pub(crate) fabric: &'a Arc<dyn Route>,
    pub(crate) promises: &'a Arc<Promises>,
    pub(crate) self_port: &'a Port,
}

/// Cells may not emit runtime-reserved (`__`) kinds (SA-02).
fn reject_reserved(kind: &str) -> Result<(), CellError> {
    if Envelope::is_reserved_kind(kind) {
        return Err(CellError::Other(format!(
            "kind '{kind}' is reserved for the runtime"
        )));
    }
    Ok(())
}

impl<'a> TurnCtx<'a> {
    /// Capability-checked async send (fire-and-forget).
    pub fn send(&mut self, to: &str, kind: &str, payload: Vec<u8>) -> Result<(), CellError> {
        reject_reserved(kind)?;
        let target = crate::port::parse_port(to, &self.self_port.host, &self.self_port.vat)?;
        // Implicit self-authority; otherwise a SEND capability is required.
        if target != *self.self_port && !self.caps.grants(&target, crate::cap::Rights::SEND) {
            return Err(CellError::NoCap {
                needed: "send".into(),
                target: target.to_path(),
            });
        }
        // Built in place (no builder moves: an envelope is ~260 bytes).
        self.outbox.push(Envelope {
            id: crate::ids::next_id(),
            from: Some(self.self_port.clone()),
            to: target,
            reply_to: None,
            depends_on: None,
            kind: crate::port::Name::new(kind),
            payload,
            ttl: crate::envelope::MAX_HOPS,
            dedup: None,
        });
        Ok(())
    }

    /// Capability-checked pipelined call: returns a promise id immediately.
    /// The reply (a `__reply` envelope from the target's vat) resolves the
    /// promise. Await it via [`Self::promise_receiver`] — or don't: pipe
    /// another call onto it with [`Self::pipe`].
    pub fn call(
        &mut self,
        to: &str,
        kind: &str,
        payload: Vec<u8>,
    ) -> Result<crate::envelope::PromiseId, CellError> {
        reject_reserved(kind)?;
        let target = crate::port::parse_port(to, &self.self_port.host, &self.self_port.vat)?;
        if target != *self.self_port && !self.caps.grants(&target, crate::cap::Rights::CALL) {
            return Err(CellError::NoCap {
                needed: "call".into(),
                target: target.to_path(),
            });
        }
        let pid = self.promises.mint();
        self.outbox.push(
            Envelope::new(target, kind, payload)
                .with_from(self.self_port.clone())
                .with_reply_to(pid),
        );
        Ok(pid)
    }

    /// Pipe a follow-up message onto a promise: when the promise resolves,
    /// the fabric sends `kind` with the resolved payload to `to`. True
    /// pipelining: no local waiting, the chain completes in the fabric.
    pub fn pipe(
        &self,
        pid: crate::envelope::PromiseId,
        to: &str,
        kind: &str,
    ) -> Result<crate::envelope::PromiseId, CellError> {
        reject_reserved(kind)?;
        let target = crate::port::parse_port(to, &self.self_port.host, &self.self_port.vat)?;
        // A fired continuation is a CALL to `target` (its reply resolves
        // `next`): it needs the same authority as `call` (SA-01).
        if target != *self.self_port && !self.caps.grants(&target, crate::cap::Rights::CALL) {
            return Err(CellError::NoCap {
                needed: "call".into(),
                target: target.to_path(),
            });
        }
        let next = self.promises.mint();
        let cont = Continuation {
            to: target.clone(),
            kind: kind.to_string(),
            next: Some(next),
        };
        // The fabric owns delivery of fired continuations; queue it.
        let _ = self.fabric.pipe_continuation(pid, cont);
        Ok(next)
    }

    /// Register a local waiter for a promise minted by this cell.
    /// The receiver yields `Ok(payload)` on success or `Err(reason)` when
    /// the call's turn rolled back (or the target was unreachable).
    pub fn promise_receiver(
        &self,
        pid: crate::envelope::PromiseId,
    ) -> tokio::sync::oneshot::Receiver<crate::promise::PromiseResult> {
        self.promises.waiter(pid)
    }

    /// Set the automatic reply payload. If the incoming envelope carried a
    /// `reply_to` promise, the vat sends a `__reply` with this payload when
    /// the turn commits — no explicit send needed.
    pub fn set_reply(&mut self, payload: Vec<u8>) {
        *self.reply = Some(payload);
    }

    /// The port of the cell currently running this turn.
    pub fn self_port(&self) -> &Port {
        self.self_port
    }

    /// Live capabilities (for audit/debug inside handlers).
    pub fn capabilities(&self) -> Vec<(u32, crate::cap::Cap)> {
        self.caps.list()
    }
}

/// A sleeping-actor persistence policy.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SleepPolicy {
    /// Evict the cell (scale to zero) after this idle duration. `None` = never.
    pub after_idle_ms: Option<u64>,
    /// Persist a fresh snapshot to the store after every committed turn.
    pub persist_on_turn: bool,
    /// When the idle deadline passes, offer the cell to the vat's placement
    /// policy ([`IdleHook`]) before passivating it. No-op without one.
    #[serde(default)]
    pub migrate_on_idle: bool,
    /// Per-turn audit level for turns that make no durability claim
    /// (durable turns always write their commit record).
    #[serde(default)]
    pub audit: AuditLevel,
}

/// How much per-turn audit trail a cell's non-durable turns leave in the
/// hash-chained event log. Durability never depends on it: a
/// `persist_on_turn` turn always writes its `turn.ok` commit record.
/// Rollback, capability checks and the outbox rule are the same at every
/// level.
///
/// - `Full`: one chained `turn.ok` per turn (default; unchanged behaviour).
/// - `Sampled(n)`: one chained `turn.ok` every `n` turns, carrying the
///   cell's turn count and a rolling SHA-256 over every turn's envelope id
///   (`count`, `digest`), so a missing record or turn is detectable
///   ([`crate::vat::verify_sampled_audit`]).
/// - `None`: no per-turn record.
///
/// Text form (CellSpec / sysdef): `full`, `sampled:N`, `none`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AuditLevel {
    #[default]
    Full,
    Sampled(u32),
    None,
}

impl std::fmt::Display for AuditLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AuditLevel::Full => f.write_str("full"),
            AuditLevel::Sampled(n) => write!(f, "sampled:{n}"),
            AuditLevel::None => f.write_str("none"),
        }
    }
}

impl std::str::FromStr for AuditLevel {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s.trim() {
            "full" => Ok(AuditLevel::Full),
            "none" => Ok(AuditLevel::None),
            t => match t.strip_prefix("sampled:").map(|n| n.parse::<u32>()) {
                Some(Ok(n)) if n >= 1 => Ok(AuditLevel::Sampled(n)),
                _ => Err(format!(
                    "audit level '{s}': expected full | sampled:N (N >= 1) | none"
                )),
            },
        }
    }
}

impl serde::Serialize for AuditLevel {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> serde::Deserialize<'de> for AuditLevel {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

impl Default for SleepPolicy {
    fn default() -> Self {
        SleepPolicy {
            after_idle_ms: None,
            persist_on_turn: true,
            migrate_on_idle: false,
            audit: AuditLevel::Full,
        }
    }
}

impl SleepPolicy {
    /// The cell's idle policy (`None` = never passivated).
    pub fn idle_policy(&self) -> Option<IdlePolicy> {
        self.after_idle_ms.map(|ms| IdlePolicy {
            after: std::time::Duration::from_millis(ms),
            migrate: self.migrate_on_idle,
        })
    }

    pub fn durability(&self) -> Durability {
        Durability::from_persist_on_turn(self.persist_on_turn)
    }
}

/// Per-cell idle policy: after `after` without a turn the cell reaches its
/// idle deadline (one entry in the vat's deadline index) and goes through
/// the vat's single passivation point; with `migrate`, the placement
/// policy is consulted first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdlePolicy {
    pub after: std::time::Duration,
    pub migrate: bool,
}

/// Placement policy consulted at the passivation point for cells whose
/// idle policy has `migrate = true`. Called on the vat task, before the
/// cell's snapshot is taken; it must not block. The cell is passivated
/// (snapshot → stub) regardless — a placement policy that wants to move
/// it uses the stub's durable snapshot (export/import) afterwards.
pub trait IdleHook: Send + Sync {
    fn on_idle(&self, vat: &str, cell: &str, policy: &IdlePolicy);
}

/// Acknowledgement durability class of a cell's turns.
///
/// * `Fast` — the reply is sent after the in-memory turn; the turn's state
///   is NOT persisted per turn and is lost on node death (persisted only
///   when the cell is passivated or snapshotted). Maps to
///   `persist_on_turn = false`.
/// * `Durable` — the reply is sent only after the turn's snapshot, outbox
///   and `turn.ok` record are fsynced (group-committed with the other
///   turns queued in the same vat batch). Maps to `persist_on_turn = true`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Durability {
    Fast,
    #[default]
    Durable,
}

impl Durability {
    pub fn from_persist_on_turn(p: bool) -> Self {
        if p {
            Durability::Durable
        } else {
            Durability::Fast
        }
    }
    pub fn persist_on_turn(self) -> bool {
        matches!(self, Durability::Durable)
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Durability::Fast => "fast",
            Durability::Durable => "durable",
        }
    }
}

impl std::str::FromStr for Durability {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "fast" => Ok(Durability::Fast),
            "durable" => Ok(Durability::Durable),
            o => Err(format!("unknown durability class '{o}' (fast|durable)")),
        }
    }
}

/// Supervisor policy (one_for_one with exponential backoff).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RestartPolicy {
    pub max_restarts: u32,
    pub backoff_base_ms: u64,
    pub backoff_max_ms: u64,
}

impl Default for RestartPolicy {
    fn default() -> Self {
        RestartPolicy {
            max_restarts: 3,
            backoff_base_ms: 10,
            backoff_max_ms: 2_000,
        }
    }
}

/// The cell trait. `S` implementations are type-erased into [`BoxedCell`].
#[async_trait::async_trait]
pub trait Cell: Send {
    /// Handle one message inside a transactional turn.
    /// Return `Err` (or panic) to roll the cell's state back.
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError>;

    /// Serialize the cell's private state (the rollback/persist payload).
    fn snapshot(&self) -> Result<Vec<u8>, CellError>;

    /// Restore private state from bytes.
    fn restore(&mut self, data: &[u8]) -> Result<(), CellError>;

    // -----------------------------------------------------------------
    // Optional incremental state (delta commits). Defaults = unsupported:
    // the vat keeps full snapshots for such cells, exactly as before.
    // -----------------------------------------------------------------

    /// Start tracking changes from the CURRENT state (discarding whatever
    /// was tracked so far). Returns `false` if the cell has no incremental
    /// state support. Called by the vat right before a durable turn.
    fn delta_begin(&mut self) -> bool {
        false
    }

    /// Whether this cell can produce deltas at all. The vat keeps a delta
    /// chain position (a heap allocation) only for cells that can, so
    /// waking millions of full-snapshot cells costs no extra memory.
    fn supports_delta(&self) -> bool {
        false
    }

    /// Every change since the last [`Cell::delta_begin`] / `take_delta`,
    /// as a `redo` delta (old state + redo = current state) and an `undo`
    /// delta (current state + undo = old state); tracking restarts from the
    /// current state. `None` = not tracking / unsupported. An EMPTY `redo`
    /// means "nothing changed" (the vat then commits no new state object).
    fn take_delta(&mut self) -> Option<Result<CellDelta, CellError>> {
        None
    }

    /// Apply a delta produced by `take_delta` (redo or undo). Must not be
    /// recorded as a tracked change.
    fn apply_delta(&mut self, _delta: &[u8]) -> Result<(), CellError> {
        Err(CellError::Other(
            "cell does not support incremental state (apply_delta)".into(),
        ))
    }
}

/// Redo/undo pair returned by [`Cell::take_delta`].
#[derive(Debug, Clone, Default)]
pub struct CellDelta {
    pub redo: Vec<u8>,
    pub undo: Vec<u8>,
}

/// Where a restored cell sits on its snapshot chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoredSnapshot {
    pub base: String,
    pub head: String,
    pub dseq: u64,
    pub chain_bytes: u64,
    /// Byte length of the base (full) snapshot.
    pub base_len: u64,
}

/// Load the snapshot named by `hash` (plain, chunked or a delta chain) into
/// `cell`: restore the base, then apply every delta in order. `None` if the
/// object is absent.
pub fn restore_from_store(
    cell: &mut BoxedCell,
    store: &sieveplate_store::ContentStore,
    hash: &str,
) -> Result<Option<RestoredSnapshot>, CellError> {
    let Some(chain) = sieveplate_store::resolve_snapshot(store, hash)? else {
        return Ok(None);
    };
    cell.restore(&chain.base_bytes)?;
    for d in &chain.deltas {
        cell.apply_delta(d)?;
    }
    Ok(Some(RestoredSnapshot {
        base_len: chain.base_bytes.len() as u64,
        base: chain.base,
        head: chain.head,
        dseq: chain.dseq,
        chain_bytes: chain.chain_bytes,
    }))
}

/// Full state bytes of the snapshot named by `hash`. A plain snapshot is
/// returned as stored; a delta chain is materialized through a scratch cell
/// built from `template` (base + deltas, hash-verified) and re-serialized.
pub fn materialize_snapshot(
    registry: &TemplateRegistry,
    template: &str,
    store: &sieveplate_store::ContentStore,
    hash: &str,
) -> Result<Option<Vec<u8>>, CellError> {
    let Some(chain) = sieveplate_store::resolve_snapshot(store, hash)? else {
        return Ok(None);
    };
    if !chain.is_delta() {
        return Ok(Some(chain.base_bytes));
    }
    let mut cell = registry.build(template)?;
    cell.restore(&chain.base_bytes)?;
    for d in &chain.deltas {
        cell.apply_delta(d)?;
    }
    cell.snapshot().map(Some)
}

/// Factory rebuilding cells from a template id (used for wake-from-store
/// and supervisor restarts).
pub trait CellFactory: Send + Sync {
    fn build(&self) -> Result<BoxedCell, CellError>;
    /// Content descriptor of the template; contributes to the system
    /// closure hash (L7: system_state = f(input_hashes)).
    fn descriptor(&self) -> String;
}

/// Makes the factory of a template whose id says all there is to know about
/// it, such as a module's path. `None`: not one of its own.
pub type TemplateResolver =
    dyn Fn(&str) -> Option<Result<Arc<dyn CellFactory>, CellError>> + Send + Sync;

/// Registry of templates by id (e.g. `builtin:counter`).
#[derive(Default)]
pub struct TemplateRegistry {
    templates: std::sync::RwLock<std::collections::BTreeMap<String, Arc<dyn CellFactory>>>,
    /// Asked, in order, about ids nobody registered.
    resolvers: std::sync::RwLock<Vec<Arc<TemplateResolver>>>,
}

impl TemplateRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, id: impl Into<String>, factory: Arc<dyn CellFactory>) {
        self.templates
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(id.into(), factory);
    }

    /// Ask `resolver` about ids that are not registered.
    pub fn add_resolver(&self, resolver: Arc<TemplateResolver>) {
        self.resolvers
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .push(resolver);
    }

    pub fn build(&self, id: &str) -> Result<BoxedCell, CellError> {
        if let Some(f) = self
            .templates
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(id)
        {
            return f.build();
        }
        let resolvers = self
            .resolvers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        for r in &resolvers {
            if let Some(f) = r(id) {
                return f?.build();
            }
        }
        Err(CellError::UnknownTemplate(id.to_string()))
    }

    pub fn descriptor(&self, id: &str) -> Option<String> {
        self.templates
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(id)
            .map(|f| f.descriptor())
    }

    /// All registered template ids.
    pub fn ids(&self) -> Vec<String> {
        self.templates
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect()
    }

    /// Content hash over all template descriptors (sorted) — an input to
    /// the declarative closure hash.
    pub fn descriptors_hash(&self) -> Hash {
        let mut buf = String::new();
        for (id, f) in self
            .templates
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
        {
            buf.push_str(id);
            buf.push('@');
            buf.push_str(&f.descriptor());
            buf.push('\n');
        }
        sieveplate_store::content_hash(buf.as_bytes())
    }
}
