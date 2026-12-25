//! The declarative system spec (TOML) — L7.
//!
//! ```toml
//! [system]
//! name = "demo"              # becomes the host alias
//!
//! [network]                  # optional: Phase-4 multi-host
//! listen = "127.0.0.1:7770"
//! peers = []
//!
//! [[sense]]                  # L1 sources
//! name = "tick"
//! kind = "timer"             # timer | tcp | file
//! period_ms = 500
//!
//! [[cell]]                   # L5 cells on L4 vats
//! name = "counter"
//! vat = "core"
//! template = "builtin:counter"
//! sleep_after_ms = 250
//! [[cell.caps]]              # L2 capability grants (no ambient authority)
//! to = "core/counter"
//! rights = ["send", "call"]
//!
//! [[route]]                  # L6 wiring: sense → cell
//! from = "sense:tick"
//! to = "core/counter"
//! name = "add"
//! ```
//!
//! The closure hash is sha256 over the canonical spec JSON plus the content
//! descriptors of every referenced template — change any input (even a
//! cell's semantics) and the system closure changes.

use serde::{Deserialize, Serialize};

use crate::error::SpecError;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SystemSpec {
    pub system: SystemMeta,
    #[serde(default)]
    pub network: Option<NetworkCfg>,
    #[serde(default, rename = "sense")]
    pub senses: Vec<SenseCfg>,
    #[serde(default, rename = "cell")]
    pub cells: Vec<CellCfg>,
    #[serde(default, rename = "route")]
    pub routes: Vec<RouteCfg>,
    /// Optional background store scrubber (off when absent). Skipped when
    /// absent so existing specs keep their closure hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scrub: Option<ScrubCfg>,
    /// Optional background log auto-compaction (off when absent). Skipped
    /// when absent so existing specs keep their closure hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<CompactionCfg>,
    /// Optional periodic store garbage collection (off when absent).
    /// Skipped when absent so existing specs keep their closure hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gc: Option<GcCfg>,
    /// Optional web search add-on for agent cells. Off when absent and off
    /// unless `enabled = true`; a cell uses it only with a CALL capability
    /// for its port. Skipped when absent so existing specs keep their
    /// closure hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_search: Option<WebSearchCfg>,
    /// Optional request/reply HTTP API for applications (off when absent).
    /// Skipped when absent so existing specs keep their closure hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api: Option<ApiCfg>,
    /// Optional cluster mode: several `sieve run` nodes share one object
    /// store, each cell is owned by one node at a time (lease-fenced), and
    /// a dead node's cells are taken over automatically. Skipped when
    /// absent so existing specs keep their closure hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster: Option<ClusterCfg>,
}

/// `[cluster]` (see `docs/cluster-mode.md`). Every node runs the same spec;
/// the node name and the address it advertises come from the environment
/// (`SIEVE_NODE`, `SIEVE_API_URL`) or the fields below.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClusterCfg {
    /// Object store shared by every node: `fs:<dir>`, `s3:<prefix>`,
    /// `s3@<host:port>/<prefix>`, `quorum:<m>,<m>,<m>` or
    /// `quorum-fast:<m>,<m>,<m>` (S3 credentials from `SIEVE_S3_*`).
    pub bucket: String,
    /// This node's name (overridden by `SIEVE_NODE`). Must be unique.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    /// URL clients use to reach this node's `[api]` (overridden by
    /// `SIEVE_API_URL`); other nodes redirect callers here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_url: Option<String>,
    /// Lease time-to-live: how long a silent owner keeps its cells.
    #[serde(default = "default_lease_ttl_ms")]
    pub lease_ttl_ms: u64,
    /// Extra wait after a lease lapses before another node may claim it,
    /// unless that node has seen the claim unchanged for a whole
    /// `lease_ttl_ms` by then (its owner has stopped for sure).
    #[serde(default = "default_loss_hold_ms")]
    pub loss_hold_ms: u64,
}

fn default_lease_ttl_ms() -> u64 {
    3000
}
fn default_loss_hold_ms() -> u64 {
    3000
}

impl ClusterCfg {
    fn validate(&self) -> Result<(), SpecError> {
        let err = |m: String| Err(SpecError::Validation(m));
        let known = ["fs:", "s3:", "s3@", "quorum:", "quorum-fast:"];
        if !known.iter().any(|p| self.bucket.starts_with(p)) {
            return err(format!(
                "[cluster] bucket '{}' must start with one of {known:?}",
                self.bucket
            ));
        }
        if self.lease_ttl_ms < 200 {
            return err("[cluster] lease_ttl_ms must be at least 200".into());
        }
        Ok(())
    }
}

/// `[api]`: HTTP/1.1 request/reply API for applications (see
/// `docs/http-api.md`). Nothing is reachable unless an `[[api.allow]]`
/// entry names the cell and the message kind.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApiCfg {
    /// Address to listen on, e.g. `127.0.0.1:7790`.
    pub listen: String,
    /// NAME of the environment variable that holds the bearer token. The
    /// token itself never goes in the spec. Required unless `listen` is a
    /// loopback address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    /// Per-request reply timeout.
    #[serde(default = "default_api_timeout_ms")]
    pub timeout_ms: u64,
    /// Largest request body accepted.
    #[serde(default = "default_api_max_body")]
    pub max_body_bytes: usize,
    /// Cells and message kinds callers may reach.
    #[serde(default, rename = "allow")]
    pub allow: Vec<ApiAllow>,
}

/// One `[[api.allow]]` entry.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApiAllow {
    /// `vat/cell`, e.g. `core/counter`.
    pub cell: String,
    /// Message kinds callers may send; `["*"]` allows every kind.
    pub kinds: Vec<String>,
    /// In cluster mode, kinds that only read: answered without writing a
    /// checkpoint to the shared store. Every other kind is acknowledged only
    /// after the store confirmed the cell's new state.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub read_kinds: Vec<String>,
}

fn default_api_timeout_ms() -> u64 {
    5000
}
fn default_api_max_body() -> usize {
    1 << 20
}

impl ApiCfg {
    /// Is `kind` on `vat/cell` listed as read-only (cluster mode)?
    pub fn is_read(&self, vat: &str, cell: &str, kind: &str) -> bool {
        self.allow.iter().any(|a| {
            a.cell.split_once('/') == Some((vat, cell)) && a.read_kinds.iter().any(|k| k == kind)
        })
    }

    /// Is a call of `kind` to `vat/cell` allowed?
    pub fn allows(&self, vat: &str, cell: &str, kind: &str) -> bool {
        self.allow.iter().any(|a| {
            a.cell.split_once('/') == Some((vat, cell))
                && a.kinds.iter().any(|k| k == "*" || k == kind)
        })
    }

    /// Check the settings (also run on values overridden at boot).
    pub fn validate(&self) -> Result<(), SpecError> {
        let err = |m: String| Err(SpecError::Validation(m));
        let addr: std::net::SocketAddr = match self.listen.parse() {
            Ok(a) => a,
            Err(_) => return err(format!("[api] listen '{}' is not ip:port", self.listen)),
        };
        if !addr.ip().is_loopback() && self.token_env.is_none() {
            return err(format!(
                "[api] listen {} is reachable from other machines: set token_env to the \
                 name of an environment variable holding a bearer token",
                self.listen
            ));
        }
        for a in &self.allow {
            if a.cell
                .split_once('/')
                .is_none_or(|(v, c)| v.is_empty() || c.is_empty())
            {
                return err(format!("[[api.allow]] cell '{}' must be vat/cell", a.cell));
            }
            if a.kinds.is_empty() {
                return err(format!("[[api.allow]] for '{}' lists no kinds", a.cell));
            }
        }
        if self.timeout_ms == 0 {
            return err("[api] timeout_ms must be above 0".into());
        }
        Ok(())
    }
}

/// `[web_search]`: the opt-in web search add-on (see
/// `docs/web-search-addon.md`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WebSearchCfg {
    /// The switch. `false` (the default) keeps the settings but runs no
    /// search cell, and capabilities for it are rejected.
    #[serde(default)]
    pub enabled: bool,
    /// `searxng` (default; self-hosted, no key) or `brave`.
    #[serde(default = "default_ws_provider")]
    pub provider: String,
    /// SearXNG base URL (required for `searxng`); for `brave`, optional
    /// override of the API URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// NAME of the environment variable that holds the API key (`brave`).
    /// The key itself never goes in the spec.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_env: Option<String>,
    #[serde(default = "default_ws_max_results")]
    pub max_results: usize,
    #[serde(default = "default_ws_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_ws_qpm")]
    pub max_queries_per_minute: u32,
    /// Vat the search cell runs in (default `addons`, its own vat, so a
    /// slow provider never holds up other cells).
    #[serde(default = "default_ws_vat")]
    pub vat: String,
}

fn default_ws_provider() -> String {
    "searxng".into()
}
fn default_ws_max_results() -> usize {
    5
}
fn default_ws_timeout_ms() -> u64 {
    5000
}
fn default_ws_qpm() -> u32 {
    30
}
fn default_ws_vat() -> String {
    sieveplate_cells::web_search::DEFAULT_VAT.into()
}

impl SystemSpec {
    /// The web search add-on's config when it is switched on.
    pub fn web_search_on(&self) -> Option<&WebSearchCfg> {
        self.web_search.as_ref().filter(|w| w.enabled)
    }

    /// The add-on stays off unless switched on, and nothing can reach it
    /// while it is off: a capability for the search cell is an error then.
    fn validate_web_search(&self) -> Result<(), SpecError> {
        use sieveplate_cells::web_search::{CELL_NAME, MAX_RESULTS_CAP};
        let err = |m: String| Err(SpecError::Validation(m));
        let targets_search = |to: &str| to.rsplit('/').next() == Some(CELL_NAME);
        let Some(w) = self.web_search_on() else {
            for c in &self.cells {
                if c.caps.iter().any(|cap| targets_search(&cap.to)) {
                    return err(format!(
                        "cell '{}' has a capability for the web search add-on, which is off; \
                         set [web_search] enabled = true to turn it on",
                        c.name
                    ));
                }
            }
            return Ok(());
        };
        if w.vat.trim().is_empty() {
            return err("web_search.vat must not be empty".into());
        }
        if let Some(c) = self
            .cells
            .iter()
            .find(|c| c.name == CELL_NAME && c.vat == w.vat)
        {
            return err(format!(
                "cell '{}/{}' uses the name the web search add-on needs",
                c.vat, c.name
            ));
        }
        match w.provider.as_str() {
            "searxng" => {
                if w.endpoint.is_none() {
                    return err(
                        "web_search: provider searxng needs endpoint (the SearXNG base URL)".into(),
                    );
                }
            }
            "brave" => {
                if w.api_key_env.as_deref().is_none_or(str::is_empty) {
                    return err("web_search: provider brave needs api_key_env (the NAME of the variable holding the key)".into());
                }
            }
            other => {
                return err(format!(
                    "web_search: unknown provider '{other}' (searxng | brave)"
                ))
            }
        }
        if let Some(e) = &w.endpoint {
            if !(e.starts_with("https://") || e.starts_with("http://")) {
                return err(format!(
                    "web_search.endpoint must be an http(s) URL, got '{e}'"
                ));
            }
        }
        if w.max_results == 0 || w.max_results > MAX_RESULTS_CAP {
            return err(format!(
                "web_search.max_results must be 1..={MAX_RESULTS_CAP}"
            ));
        }
        if w.timeout_ms == 0 || w.timeout_ms > 60_000 {
            return err("web_search.timeout_ms must be 1..=60000".into());
        }
        if w.max_queries_per_minute == 0 {
            return err("web_search.max_queries_per_minute must be > 0".into());
        }
        Ok(())
    }
}

/// `[scrub]`: periodic re-hash of every reachable object (bitrot finder).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScrubCfg {
    #[serde(default = "default_scrub_interval_s")]
    pub interval_s: u64,
    /// Byte-rate limit (0 = unthrottled).
    #[serde(default = "default_scrub_bytes_per_sec")]
    pub bytes_per_sec: u64,
    #[serde(default)]
    pub quarantine: bool,
}

fn default_scrub_interval_s() -> u64 {
    3600
}

fn default_scrub_bytes_per_sec() -> u64 {
    8 << 20
}

/// `[compaction]`: periodic safe compaction of the event log once it
/// exceeds `threshold_bytes`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CompactionCfg {
    #[serde(default = "default_compaction_interval_s")]
    pub interval_s: u64,
    /// Compact only when the log is larger than this (0 = whenever checked).
    #[serde(default = "default_compaction_threshold_bytes")]
    pub threshold_bytes: u64,
}

fn default_compaction_interval_s() -> u64 {
    3600
}

fn default_compaction_threshold_bytes() -> u64 {
    64 << 20
}

/// `[gc]`: periodic collection of objects nothing reachable references,
/// using the same reachability rules as `sieve store gc`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GcCfg {
    #[serde(default = "default_gc_interval_s")]
    pub interval_s: u64,
    /// Keep only the newest N snapshot revisions per cell in the log
    /// reachability scan (same meaning as `sieve store gc
    /// --keep-snapshots`); absent keeps every revision the log names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_snapshots: Option<usize>,
}

fn default_gc_interval_s() -> u64 {
    86400
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SystemMeta {
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NetworkCfg {
    #[serde(default)]
    pub listen: Option<String>,
    #[serde(default)]
    pub peers: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SenseCfg {
    pub name: String,
    /// timer | tcp | file | modbus
    pub kind: String,
    #[serde(default)]
    pub period_ms: Option<u64>,
    /// file: path to watch
    #[serde(default)]
    pub path: Option<String>,
    /// tcp: listen address; modbus: device address (`host:port`)
    #[serde(default)]
    pub listen: Option<String>,
    /// modbus: Modbus unit id (default 1 when booting). Skipped when
    /// absent so existing specs keep their closure hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit_id: Option<u8>,
    /// modbus: first holding-register address (default 0 when booting)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<u16>,
    /// modbus: registers per poll, 1..=125 (default 1 when booting)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registers: Option<u16>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellCfg {
    pub name: String,
    #[serde(default = "default_vat")]
    pub vat: String,
    pub template: String,
    #[serde(default)]
    pub caps: Vec<CapCfg>,
    #[serde(default)]
    pub sleep_after_ms: Option<u64>,
    #[serde(default = "default_persist")]
    pub persist_on_turn: bool,
    /// Acknowledgement durability class: `fast` (ack after the in-memory
    /// turn) or `durable` (ack after the fsynced turn record). When set it
    /// overrides `persist_on_turn`.
    #[serde(default)]
    pub durability: Option<String>,
    /// Per-turn audit level of non-durable turns: `full` (default),
    /// `sampled:N` or `none` (durable turns always write their commit
    /// record).
    #[serde(default)]
    pub audit: Option<sieveplate_core::AuditLevel>,
    #[serde(default = "default_restarts")]
    pub max_restarts: u32,
    /// `thread` (default), `process` (jailed OS process with seccomp +
    /// Landlock) or `wasm` (Wasmtime WASI instance; the default, and the
    /// only choice, for `wasm:` and `cas:` templates). Anything else is
    /// rejected. See ADR-0005 and ADR-0008.
    #[serde(default)]
    pub isolation: Option<String>,
    /// Sandbox policy JSON for process cells.
    #[serde(default)]
    pub sandbox: Option<sieveplate_jail::SandboxPolicy>,
}

fn default_vat() -> String {
    "core".into()
}
fn default_persist() -> bool {
    true
}
fn default_restarts() -> u32 {
    3
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapCfg {
    /// Port path of the target (vat/cell or host/vat/cell).
    pub to: String,
    /// send | call | persist | spawn | control
    pub rights: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteCfg {
    /// `sense:<name>`
    pub from: String,
    /// `[host/]vat/cell`
    pub to: String,
    /// Optional message kind override (default: the signal's name).
    #[serde(default)]
    pub name: Option<String>,
}

impl SystemSpec {
    /// Parse from TOML text.
    pub fn from_toml(src: &str) -> Result<Self, SpecError> {
        let spec: SystemSpec = toml::from_str(src).map_err(|e| SpecError::Toml(e.to_string()))?;
        spec.validate()?;
        Ok(spec)
    }

    /// Canonical JSON (fields in struct order; serde_json preserves order of
    /// struct fields via serde's default serializer for structs).
    pub fn canonical_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// Validate structure: unique names, known sense kinds, routes pointing
    /// at declared senses, capability right names.
    pub fn validate(&self) -> Result<(), SpecError> {
        if self.system.name.trim().is_empty() {
            return Err(SpecError::Validation("system.name must be set".into()));
        }
        if let Some(c) = &self.compaction {
            if c.interval_s == 0 {
                return Err(SpecError::Validation(
                    "compaction.interval_s must be > 0".into(),
                ));
            }
        }
        if let Some(g) = &self.gc {
            if g.interval_s == 0 {
                return Err(SpecError::Validation("gc.interval_s must be > 0".into()));
            }
        }
        for c in &self.cells {
            if let Some(d) = &c.durability {
                d.parse::<sieveplate_core::Durability>()
                    .map_err(|e| SpecError::Validation(format!("cell '{}': {e}", c.name)))?;
            }
            // Refuse unknown levels instead of falling back to `thread`: a
            // typo must not run a cell with less isolation than it asked for.
            let known = ["thread", "process", "wasm"];
            if let Some(i) = c.isolation.as_deref().filter(|i| !known.contains(i)) {
                return Err(SpecError::Validation(format!(
                    "cell '{}': unknown isolation '{i}', expected one of {known:?}",
                    c.name
                )));
            }
            if let Some(i) = c.isolation.as_deref().filter(|i| *i != "wasm") {
                if c.is_module() {
                    return Err(SpecError::Validation(format!(
                        "cell '{}': template '{}' is a WebAssembly module and needs isolation \"wasm\", not \"{i}\"",
                        c.name, c.template
                    )));
                }
            }
        }
        self.validate_web_search()?;
        if let Some(a) = &self.api {
            a.validate()?;
        }
        if let Some(c) = &self.cluster {
            c.validate()?;
        }
        let mut seen = std::collections::BTreeSet::new();
        for s in &self.senses {
            if !seen.insert(format!("sense:{}", s.name)) {
                return Err(SpecError::Validation(format!(
                    "duplicate sense '{}'",
                    s.name
                )));
            }
            match s.kind.as_str() {
                "timer" => {
                    if s.period_ms.is_none() {
                        return Err(SpecError::Validation(format!(
                            "sense '{}' kind=timer requires period_ms",
                            s.name
                        )));
                    }
                }
                "tcp" => {
                    if s.listen.is_none() {
                        return Err(SpecError::Validation(format!(
                            "sense '{}' kind=tcp requires listen",
                            s.name
                        )));
                    }
                }
                "file" => {
                    if s.path.is_none() {
                        return Err(SpecError::Validation(format!(
                            "sense '{}' kind=file requires path",
                            s.name
                        )));
                    }
                }
                "modbus" => {
                    if s.listen.is_none() {
                        return Err(SpecError::Validation(format!(
                            "sense '{}' kind=modbus requires listen (device address host:port)",
                            s.name
                        )));
                    }
                    if let Some(n) = s.registers {
                        if n == 0 || n > 125 {
                            return Err(SpecError::Validation(format!(
                                "sense '{}' kind=modbus registers must be 1..=125, got {n}",
                                s.name
                            )));
                        }
                    }
                }
                other => {
                    return Err(SpecError::Validation(format!(
                        "sense '{}' has unknown kind '{other}' (timer|tcp|file|modbus)",
                        s.name
                    )))
                }
            }
        }
        let mut cell_names = std::collections::BTreeSet::new();
        for c in &self.cells {
            if !cell_names.insert(format!("cell:{}", c.name)) {
                return Err(SpecError::Validation(format!(
                    "duplicate cell '{}'",
                    c.name
                )));
            }
            if !c.template.starts_with("builtin:")
                && !c.template.starts_with("cas:")
                && !c.template.starts_with("wasm:")
            {
                return Err(SpecError::Validation(format!(
                    "cell '{}' template '{}' must start with builtin:, cas: or wasm:",
                    c.name, c.template
                )));
            }
        }
        for r in &self.routes {
            if !r.from.starts_with("sense:") {
                return Err(SpecError::Validation(format!(
                    "route from '{}' must be sense:<name>",
                    r.from
                )));
            }
            let sense = &r.from["sense:".len()..];
            if !self.senses.iter().any(|s| s.name == sense) {
                return Err(SpecError::Validation(format!(
                    "route references unknown sense '{sense}'"
                )));
            }
            // Target: strip host if 3 segments.
            let segs: Vec<&str> = r.to.split('/').filter(|s| !s.is_empty()).collect();
            let cell_ref = match segs.len() {
                3 => segs[2],
                2 => segs[1],
                1 => segs[0],
                _ => {
                    return Err(SpecError::Validation(format!(
                        "route to '{}' not a port path",
                        r.to
                    )))
                }
            };
            if !cell_names.contains(&format!("cell:{cell_ref}")) {
                return Err(SpecError::Validation(format!(
                    "route references unknown cell '{cell_ref}'"
                )));
            }
        }
        for c in &self.cells {
            for cap in &c.caps {
                for r in &cap.rights {
                    if !["send", "call", "persist", "spawn", "control"]
                        .contains(&r.to_lowercase().as_str())
                    {
                        return Err(SpecError::Validation(format!(
                            "cell '{}' cap right '{}' invalid",
                            c.name, r
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

impl CellCfg {
    /// Effective `persist_on_turn`: the durability class when set (already
    /// checked by `validate`), else the explicit flag.
    pub fn effective_persist_on_turn(&self) -> bool {
        self.durability
            .as_deref()
            .and_then(|d| d.parse::<sieveplate_core::Durability>().ok())
            .map(|d| d.persist_on_turn())
            .unwrap_or(self.persist_on_turn)
    }

    /// Whether the template is a WebAssembly module (`wasm:` or `cas:`).
    pub fn is_module(&self) -> bool {
        self.template.starts_with("wasm:") || self.template.starts_with("cas:")
    }

    /// The isolation the cell runs with (already checked by `validate`).
    pub fn effective_isolation(&self) -> sieveplate_engine::Isolation {
        use sieveplate_engine::Isolation;
        match self.isolation.as_deref() {
            Some("process") => Isolation::Process,
            Some("wasm") => Isolation::Wasm,
            None if self.is_module() => Isolation::Wasm,
            _ => Isolation::Thread,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEMO: &str = r#"
[system]
name = "demo"

[[sense]]
name = "tick"
kind = "timer"
period_ms = 500

[[cell]]
name = "counter"
vat = "core"
template = "builtin:counter"
sleep_after_ms = 250
[[cell.caps]]
to = "core/counter"
rights = ["send"]

[[route]]
from = "sense:tick"
to = "core/counter"
name = "add"
"#;

    #[test]
    fn parses_and_validates() {
        let spec = SystemSpec::from_toml(DEMO).unwrap();
        assert_eq!(spec.cells.len(), 1);
        assert_eq!(spec.routes.len(), 1);
        assert_eq!(spec.cells[0].caps[0].rights, vec!["send"]);
    }

    #[test]
    fn unknown_isolation_is_rejected() {
        let with = |i: &str| {
            DEMO.replace(
                "sleep_after_ms = 250",
                &format!("sleep_after_ms = 250\nisolation = \"{i}\""),
            )
        };
        use sieveplate_engine::Isolation;
        for (ok, want) in [
            ("thread", Isolation::Thread),
            ("process", Isolation::Process),
            ("wasm", Isolation::Wasm),
        ] {
            let spec = SystemSpec::from_toml(&with(ok)).unwrap();
            assert_eq!(spec.cells[0].effective_isolation(), want);
        }
        assert_eq!(
            SystemSpec::from_toml(DEMO).unwrap().cells[0].effective_isolation(),
            Isolation::Thread
        );
        // `microvm` was documented but never wired up: such a cell ran as a
        // plain thread. `proces` stands for any typo.
        for bad in ["microvm", "proces", ""] {
            let e = SystemSpec::from_toml(&with(bad)).unwrap_err().to_string();
            assert!(e.contains("unknown isolation"), "{bad}: {e}");
        }
    }

    #[test]
    fn a_module_runs_as_a_wasm_cell() {
        use sieveplate_engine::Isolation;
        for t in ["wasm:counter.wasm", "cas:00ff"] {
            let src = DEMO.replace("builtin:counter", t);
            let spec = SystemSpec::from_toml(&src).unwrap();
            assert_eq!(spec.cells[0].effective_isolation(), Isolation::Wasm);
            let e = src.replace(
                "sleep_after_ms = 250",
                "sleep_after_ms = 250\nisolation = \"process\"",
            );
            let e = SystemSpec::from_toml(&e).unwrap_err().to_string();
            assert!(e.contains("needs isolation"), "{e}");
        }
    }

    #[test]
    fn parses_modbus_sense() {
        let src = DEMO.replace(
            "kind = \"timer\"\nperiod_ms = 500",
            "kind = \"modbus\"\nlisten = \"192.168.1.20:502\"\nperiod_ms = 250\nunit_id = 7\naddress = 256\nregisters = 4",
        );
        let spec = SystemSpec::from_toml(&src).unwrap();
        let s = &spec.senses[0];
        assert_eq!(s.kind, "modbus");
        assert_eq!(s.listen.as_deref(), Some("192.168.1.20:502"));
        assert_eq!(s.unit_id, Some(7));
        assert_eq!(s.address, Some(256));
        assert_eq!(s.registers, Some(4));
        // Out-of-range register counts and a missing device address fail.
        assert!(SystemSpec::from_toml(&src.replace("registers = 4", "registers = 0")).is_err());
        assert!(SystemSpec::from_toml(&src.replace("registers = 4", "registers = 126")).is_err());
        assert!(
            SystemSpec::from_toml(&src.replace("listen = \"192.168.1.20:502\"\n", "")).is_err()
        );
    }

    #[test]
    fn rejects_unknown_sense_kind() {
        let bad = DEMO.replace("kind = \"timer\"", "kind = \"wifi\"");
        assert!(SystemSpec::from_toml(&bad).is_err());
    }

    #[test]
    fn rejects_dangling_route() {
        let bad = DEMO.replace("to = \"core/counter\"", "to = \"core/ghost\"");
        assert!(SystemSpec::from_toml(&bad).is_err());
    }

    #[test]
    fn audit_level_parses() {
        use sieveplate_core::AuditLevel;
        assert_eq!(SystemSpec::from_toml(DEMO).unwrap().cells[0].audit, None);
        for (txt, want) in [
            ("none", AuditLevel::None),
            ("full", AuditLevel::Full),
            ("sampled:64", AuditLevel::Sampled(64)),
        ] {
            let src = DEMO.replace(
                "sleep_after_ms = 250",
                &format!("sleep_after_ms = 250\naudit = \"{txt}\""),
            );
            assert_eq!(
                SystemSpec::from_toml(&src).unwrap().cells[0].audit,
                Some(want)
            );
        }
        for bad in ["sampled:0", "sampled:x", "loud"] {
            let src = DEMO.replace(
                "sleep_after_ms = 250",
                &format!("sleep_after_ms = 250\naudit = \"{bad}\""),
            );
            assert!(SystemSpec::from_toml(&src).is_err(), "{bad}");
        }
    }

    #[test]
    fn maintenance_tables_absent_by_default() {
        let spec = SystemSpec::from_toml(DEMO).unwrap();
        assert_eq!(spec.compaction, None);
        assert_eq!(spec.gc, None);
        // Absent tables stay out of the canonical JSON, so existing specs
        // keep their closure hash (same rule as `[scrub]`).
        let json = spec.canonical_json();
        assert!(!json.contains("compaction"), "{json}");
        assert!(!json.contains("\"gc\""), "{json}");
        // Round-trip through the canonical JSON preserves absence.
        let back: SystemSpec = serde_json::from_str(&json).unwrap();
        assert_eq!(back.compaction, None);
        assert_eq!(back.gc, None);
    }

    #[test]
    fn maintenance_tables_parse_with_defaults_and_round_trip() {
        let src = format!(
            "{DEMO}\n[compaction]\ninterval_s = 60\nthreshold_bytes = 1024\n[gc]\ninterval_s = 120\nkeep_snapshots = 3\n"
        );
        let spec = SystemSpec::from_toml(&src).unwrap();
        assert_eq!(
            spec.compaction,
            Some(CompactionCfg {
                interval_s: 60,
                threshold_bytes: 1024,
            })
        );
        assert_eq!(
            spec.gc,
            Some(GcCfg {
                interval_s: 120,
                keep_snapshots: Some(3),
            })
        );
        let back: SystemSpec = serde_json::from_str(&spec.canonical_json()).unwrap();
        assert_eq!(back.compaction, spec.compaction);
        assert_eq!(back.gc, spec.gc);

        // Present but empty tables take the field defaults.
        let src = format!("{DEMO}\n[compaction]\n[gc]\n");
        let spec = SystemSpec::from_toml(&src).unwrap();
        assert_eq!(
            spec.compaction,
            Some(CompactionCfg {
                interval_s: 3600,
                threshold_bytes: 64 << 20,
            })
        );
        assert_eq!(
            spec.gc,
            Some(GcCfg {
                interval_s: 86400,
                keep_snapshots: None,
            })
        );
    }

    #[test]
    fn maintenance_tables_reject_zero_interval() {
        for extra in ["[compaction]\ninterval_s = 0\n", "[gc]\ninterval_s = 0\n"] {
            let src = format!("{DEMO}\n{extra}");
            assert!(SystemSpec::from_toml(&src).is_err(), "{extra}");
        }
    }
}
