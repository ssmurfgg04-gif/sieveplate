//! What the host and a language worker say to each other
//! (`docs/kit-protocol.md`): one JSON object per line on file descriptor 3.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

pub const VERSION: u32 = 1;

/// What the app declares when its worker starts.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Manifest {
    pub name: String,
    pub cells: BTreeMap<String, CellType>,
    #[serde(default)]
    pub outside: BTreeMap<String, OutsideFn>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CellType {
    /// Messages clients and permitted cells may send.
    pub messages: Vec<String>,
    /// Handlers only the cell itself is ever called back on.
    #[serde(default)]
    pub internal: Vec<String>,
    /// Cells this type may message: `Type` (any key) or `Type/key`.
    #[serde(default)]
    pub may_message: Vec<String>,
    /// Outside functions this type may run.
    #[serde(default)]
    pub may_run: Vec<String>,
    #[serde(default = "default_sleep")]
    pub sleep_after_ms: u64,
}

fn default_sleep() -> u64 {
    30_000
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OutsideFn {
    #[serde(default = "default_outside_timeout")]
    pub timeout_ms: u64,
}

fn default_outside_timeout() -> u64 {
    60_000
}

/// `Type`, `kind` and outside function names.
pub fn valid_ident(s: &str) -> bool {
    let mut c = s.chars();
    c.next().is_some_and(|f| f.is_ascii_alphabetic())
        && s.len() <= 48
        && c.all(|x| x.is_ascii_alphanumeric() || x == '_')
}

impl Manifest {
    pub fn check(&self) -> Result<(), String> {
        if self.name.is_empty() || self.name.len() > 64 {
            return Err("the app needs a name of 1 to 64 characters".into());
        }
        if self.cells.is_empty() {
            return Err("the app has no cells".into());
        }
        for f in self.outside.keys() {
            if !valid_ident(f) {
                return Err(format!("outside function '{f}': {IDENT}"));
            }
        }
        for (t, c) in &self.cells {
            if t == "client" || t == "outside" {
                return Err(format!("a cell cannot be called '{t}'"));
            }
            for n in std::iter::once(t).chain(&c.messages).chain(&c.internal) {
                if !valid_ident(n) {
                    return Err(format!("'{n}' in cell {t}: {IDENT}"));
                }
            }
            for f in &c.may_run {
                if !self.outside.contains_key(f) {
                    return Err(format!(
                        "cell {t} may run '{f}', but the app has no such outside function"
                    ));
                }
            }
            for m in &c.may_message {
                let ty = m.split_once('/').map_or(m.as_str(), |(ty, _)| ty);
                if !self.cells.contains_key(ty) {
                    return Err(format!(
                        "cell {t} may message '{m}', but the app has no cell {ty}"
                    ));
                }
            }
        }
        Ok(())
    }
}

const IDENT: &str = "names are letters, digits and _, start with a letter, and have at most 48";

/// Host to worker.
#[derive(Serialize)]
#[serde(tag = "t", rename_all = "lowercase")]
pub enum ToWorker<'a> {
    /// Run one message of one cell.
    Turn {
        id: u64,
        cell: &'a str,
        key: &'a str,
        kind: &'a str,
        args: &'a RawValue,
        #[serde(skip_serializing_if = "Option::is_none")]
        kwargs: Option<&'a RawValue>,
        /// `null` the first time.
        state: Option<&'a RawValue>,
        /// `client`, `Type/key` or `outside:<fn>`.
        caller: &'a str,
    },
    /// Run one outside function.
    Run {
        id: u64,
        #[serde(rename = "fn")]
        func: &'a str,
        args: &'a RawValue,
        /// Same value if the call is repeated after a crash.
        call_id: &'a str,
    },
}

/// Worker to host.
#[derive(Deserialize)]
#[serde(try_from = "Line")]
pub enum FromWorker {
    App {
        v: u32,
        app: Manifest,
    },
    Ok {
        id: u64,
        result: Option<Box<RawValue>>,
        /// Absent: unchanged.
        state: Option<Box<RawValue>>,
        effects: Vec<Wish>,
        /// Index in `effects`: the caller's answer is that effect's outcome.
        later: Option<usize>,
    },
    Err {
        id: u64,
        error: String,
        code: WorkerCode,
    },
}

/// The line as written. Flat, because serde cannot pass raw JSON through a
/// tagged enum.
#[derive(Deserialize)]
struct Line {
    t: String,
    id: Option<u64>,
    v: Option<u32>,
    app: Option<Manifest>,
    result: Option<Box<RawValue>>,
    state: Option<Box<RawValue>>,
    #[serde(default)]
    effects: Vec<Wish>,
    later: Option<usize>,
    error: Option<String>,
    #[serde(default)]
    code: WorkerCode,
}

impl TryFrom<Line> for FromWorker {
    type Error = String;
    fn try_from(l: Line) -> Result<Self, String> {
        let id = || l.id.ok_or_else(|| "no id".to_string());
        match l.t.as_str() {
            "app" => Ok(FromWorker::App {
                v: l.v.ok_or("no v")?,
                app: l.app.ok_or("no app")?,
            }),
            "ok" => Ok(FromWorker::Ok {
                id: id()?,
                result: l.result,
                state: l.state,
                effects: l.effects,
                later: l.later,
            }),
            "err" => Ok(FromWorker::Err {
                id: id()?,
                error: l.error.unwrap_or_else(|| "failed".into()),
                code: l.code,
            }),
            t => Err(format!("unknown t '{t}'")),
        }
    }
}

/// What kind of failure a worker may report.
#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerCode {
    /// The handler said no on purpose.
    Refused,
    /// The arguments do not fit the handler.
    Invalid,
    #[default]
    Failed,
}

impl From<WorkerCode> for Code {
    fn from(c: WorkerCode) -> Code {
        match c {
            WorkerCode::Refused => Code::Refused,
            WorkerCode::Invalid => Code::Invalid,
            WorkerCode::Failed => Code::Failed,
        }
    }
}

/// Something a handler asked for. Nothing happens until its turn is saved.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Wish {
    pub op: Op,
    /// `Type/key` (message) or function name (run).
    #[serde(default)]
    pub to: String,
    #[serde(default)]
    pub kind: String,
    pub args: Box<RawValue>,
    #[serde(default)]
    pub kwargs: Option<Box<RawValue>>,
    /// Which handler gets the result, and which the reason of a failure.
    #[serde(default)]
    pub then: Option<Next>,
    #[serde(default)]
    pub failed: Option<Next>,
    /// `after`: delay.
    #[serde(default)]
    pub ms: u64,
}

/// A handler to call back: with the outcome, then `args`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Next {
    pub kind: String,
    #[serde(default)]
    pub args: Vec<Box<RawValue>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Op {
    Message,
    Run,
    After,
}

/// A wish of a saved turn. Part of the saved state of the cell that asked
/// until it is done, so it exists exactly when the turn was saved.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Effect {
    pub eid: String,
    /// `Type/key` that asked.
    pub src: String,
    /// Who the receiver of a message is told it is from.
    pub caller: String,
    /// The waiting caller this effect's outcome answers, if any.
    #[serde(default)]
    pub rid: Option<String>,
    /// `after`: wall-clock time it is due.
    #[serde(default)]
    pub due_ms: u64,
    pub wish: Wish,
    /// In a cluster: incarnation of the lease under which this node has the
    /// cell that asked. (Not saved: another node's is another.)
    #[serde(skip)]
    pub inc: u64,
}

/// A message as a kit cell receives it (envelope payload; the envelope kind
/// is the handler name).
#[derive(Serialize, Deserialize, Clone)]
pub struct Msg {
    pub args: Box<RawValue>,
    #[serde(default)]
    pub kwargs: Option<Box<RawValue>>,
    pub caller: String,
    /// Where a later answer goes.
    #[serde(default)]
    pub rid: Option<String>,
    /// Names this delivery: a second one with the same id is not applied.
    #[serde(default)]
    pub eid: Option<String>,
    /// The cell's own effect that is done once this message is saved.
    #[serde(default)]
    pub closes: Option<String>,
    /// May reach `internal` handlers.
    #[serde(default)]
    pub internal: bool,
    /// Only store it; it runs as a message of its own.
    #[serde(default)]
    pub oneway: bool,
    #[serde(default)]
    pub news: News,
    /// In a cluster: which cell sent it, and which attempt this is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<Fence>,
}

/// An attempt `n` to deliver a message of the cell `tag`, made by the node
/// that had it under incarnation `inc` of its lease. What a receiver keeps of
/// it: earlier ones than this, by (`inc`, `n`), are refused.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Fence {
    pub tag: String,
    pub inc: u64,
    pub n: u64,
}

/// What the runner tells a cell about deliveries it remembers.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct News {
    /// These are done for good and will not come again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub settled: Vec<String>,
    /// First contact in the host's run `.0`: of all deliveries of earlier
    /// runs, only `.1` can still come again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left: Option<(String, Vec<String>)>,
    /// In a cluster: these are done for good, and this was the last attempt
    /// (`inc`, `n`) to deliver them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub done: Vec<(String, u64, u64)>,
    /// In a cluster, until the receiver has heard it once from the sending
    /// cell's present incarnation: of all deliveries of that cell, only these
    /// can still come again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open: Option<Vec<String>>,
}

/// A kit cell's answer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Answer {
    #[serde(rename = "r")]
    Final(Box<RawValue>),
    /// The outcome of an effect will answer (addressed to the message's `rid`).
    #[serde(rename = "later")]
    Later,
    /// It came to nothing. Only kept for whoever asks again (in a cluster).
    #[serde(rename = "f")]
    Failed(KitError),
}

/// Why a message or an outside call failed. Travels as the turn's error text.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct KitError {
    pub code: Code,
    pub message: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Code {
    /// The handler refused.
    Refused,
    /// The handler failed (an uncaught exception), or returned nonsense.
    Failed,
    /// A permission is missing.
    Denied,
    /// No such cell type, message or function.
    Unknown,
    /// The request itself is malformed.
    Invalid,
    /// The worker process died, hung or could not start.
    Crashed,
    /// No answer in time; the work may still finish.
    Timeout,
    /// The host is overloaded or shutting down.
    Unavailable,
}

const PREFIX: &str = "kit:";

impl KitError {
    pub fn new(code: Code, message: impl Into<String>) -> Self {
        KitError {
            code,
            message: message.into(),
        }
    }
    pub fn into_cell_error(self) -> sieveplate_core::CellError {
        sieveplate_core::CellError::Other(format!(
            "{PREFIX}{}",
            serde_json::to_string(&self).unwrap_or_default()
        ))
    }
    /// What a kit cell said, if this is from one.
    pub fn said(e: &sieveplate_core::CellError) -> Option<Self> {
        match e {
            sieveplate_core::CellError::Other(s) => {
                serde_json::from_str(s.strip_prefix(PREFIX)?).ok()
            }
            _ => None,
        }
    }
    pub fn from_cell_error(e: sieveplate_core::CellError) -> Self {
        use sieveplate_core::CellError as C;
        if let Some(k) = Self::said(&e) {
            return k;
        }
        match e {
            C::Other(s) => KitError::new(Code::Failed, s),
            C::Timeout(ms) => KitError::new(Code::Timeout, format!("no answer after {ms} ms")),
            C::Overloaded { .. } | C::VatClosed(_) => {
                KitError::new(Code::Unavailable, e.to_string())
            }
            C::NoCap { .. } => KitError::new(Code::Denied, e.to_string()),
            C::NotFound(_) => KitError::new(Code::Unknown, e.to_string()),
            other => KitError::new(Code::Failed, other.to_string()),
        }
    }
}

impl std::fmt::Display for KitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

pub fn raw(v: &impl Serialize) -> Box<RawValue> {
    serde_json::value::to_raw_value(v).expect("plain JSON")
}

pub fn null() -> Box<RawValue> {
    raw(&())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_lines_keep_raw_json() {
        let l = r#"{"t":"ok","id":7,"state":{"n":123456789012345678901,"f":1.0},"result":null,"effects":[{"op":"run","to":"f","args":[1.50]}],"later":0}"#;
        let FromWorker::Ok {
            id,
            state,
            effects,
            later,
            ..
        } = serde_json::from_str(l).unwrap()
        else {
            panic!()
        };
        assert_eq!((id, later), (7, Some(0)));
        assert_eq!(
            state.unwrap().get(),
            r#"{"n":123456789012345678901,"f":1.0}"#
        );
        assert_eq!(effects[0].args.get(), "[1.50]");
        assert!(serde_json::from_str::<FromWorker>(r#"{"t":"nope"}"#).is_err());
        assert!(serde_json::from_str::<FromWorker>(r#"{"t":"ok"}"#).is_err());
    }

    #[test]
    fn errors_survive_the_trip_through_a_turn() {
        let e = KitError::new(Code::Refused, "no: \"never\"");
        assert_eq!(KitError::from_cell_error(e.clone().into_cell_error()), e);
    }

    #[test]
    fn manifests_are_checked() {
        let m = |j: &str| serde_json::from_str::<Manifest>(j).unwrap().check();
        assert!(m(r#"{"name":"a","cells":{"A":{"messages":["x"]}}}"#).is_ok());
        for bad in [
            r#"{"name":"","cells":{"A":{"messages":["x"]}}}"#,
            r#"{"name":"a","cells":{}}"#,
            r#"{"name":"a","cells":{"client":{"messages":["x"]}}}"#,
            r#"{"name":"a","cells":{"A":{"messages":["__x"]}}}"#,
            r#"{"name":"a","cells":{"A":{"messages":["x"],"may_run":["f"]}}}"#,
            r#"{"name":"a","cells":{"A":{"messages":["x"],"may_message":["B/k"]}}}"#,
        ] {
            assert!(m(bad).is_err(), "{bad}");
        }
    }
}
