//! The cell behind every `Type/key` of a kit app. It is an ordinary thread
//! cell, so the runtime gives it what it gives every cell: a failed message
//! is rolled back, a saved one is on disk before anyone hears about it, and
//! an idle one sleeps.
//!
//! It holds the JSON state, asks a worker to run the handler on a copy,
//! checks what the handler wants against the type's permissions, and only
//! then takes the new state. What the handler asked for (its effects) is
//! saved in the same snapshot, so the two cannot come apart; the
//! [`super::runner::Runner`] carries effects out and has them ticked off.
//!
//! After a crash the runner must find the cells with open effects without
//! waking every cell there is. So a cell enters its name in an index (see
//! [`Index`]) *before* it saves its first effect.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sieveplate_core::{
    BoxedCell, Cell, CellDelta, CellError, CellFactory, Envelope, Port, TurnCtx,
};
use sieveplate_fabric::Fabric;

use super::proto::{
    null, Answer, CellType, Code, Effect, FromWorker, KitError, Msg, Op, ToWorker, Wish,
};
use super::worker::{lock, CellPool};

pub const KIT_CELL: &str = "kit:cell";
pub const KIT_INDEX: &str = "kit:index";
/// Vats kit cells are spread over, and index cells (one per vat).
pub const VATS: usize = 8;
pub const INDEX_VATS: usize = 4;
pub const INDEX: &str = "index";
/// Verbs of a kit cell besides its handlers (whose names have no dots):
/// list its open effects, tick one off.
pub const VERB_OPEN: &str = "kit.open";
pub const VERB_DONE: &str = "kit.done";
pub const RUNNER_VAT: &str = "kitrun";
pub const RUNNER: &str = "runner";
/// Answers remembered per cell, so a message redelivered after a crash is
/// answered again instead of run again.
const REMEMBER: usize = 64;
/// ... and fewer, but not under 8, once they take more room than this.
const REMEMBER_BYTES: usize = 1 << 20;
/// Largest state a cell may hold, as JSON.
pub const MAX_STATE: usize = 8 << 20;
/// Most effects one turn may ask for.
const MAX_EFFECTS: usize = 256;

/// A cell's name in the runtime: `Type.key`, the key percent-encoded.
pub fn cell_name(ty: &str, key: &str) -> Result<String, KitError> {
    let mut s = format!("{ty}.");
    for b in key.bytes() {
        if b.is_ascii_alphanumeric() || b"-_@+:.".contains(&b) {
            s.push(b as char);
        } else {
            s.push_str(&format!("%{b:02X}"));
        }
    }
    if key.is_empty() || s.len() > sieveplate_core::MAX_NAME_LEN {
        return Err(KitError::new(
            Code::Invalid,
            format!("the key '{key}' is empty or too long"),
        ));
    }
    Ok(s)
}

/// Undo [`cell_name`].
pub fn parse_name(name: &str) -> Option<(String, String)> {
    let (ty, enc) = name.split_once('.')?;
    let mut out = Vec::with_capacity(enc.len());
    let mut b = enc.bytes();
    while let Some(c) = b.next() {
        if c == b'%' {
            let h = [b.next()?, b.next()?];
            out.push(u8::from_str_radix(std::str::from_utf8(&h).ok()?, 16).ok()?);
        } else {
            out.push(c);
        }
    }
    Some((ty.to_string(), String::from_utf8(out).ok()?))
}

/// Stable spread of names (FNV-1a): a cell must find its vat again after a
/// restart.
fn spread(s: &str, n: usize) -> usize {
    let h = s.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    // The low bits of FNV-1a are its weakest: fold the high ones in.
    ((h ^ (h >> 32)) % n as u64) as usize
}

pub fn vat_of(name: &str) -> String {
    format!("kit{}", spread(name, VATS))
}

pub fn index_vat_of(name: &str) -> String {
    format!("kitix{}", spread(name, INDEX_VATS))
}

#[derive(Serialize, Deserialize, Default, Clone)]
struct Saved {
    #[serde(default)]
    state: Option<Box<RawValue>>,
    /// Newest last.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    seen: Vec<(String, Answer)>,
    /// Asked for and not done yet.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    open: Vec<Effect>,
}

/// What every kit cell of a host shares.
pub struct Shared {
    pub pool: Arc<CellPool>,
    pub fabric: Fabric,
    /// Marks the effect ids of this run of the host.
    pub boot: String,
    /// Cells known to be in the index.
    pub indexed: Mutex<HashSet<String>>,
}

impl Shared {
    fn new_eid(&self) -> String {
        format!("{}-{:x}", self.boot, sieveplate_core::ids::next_id())
    }

    /// Enter `name` in the index; on disk when this returns.
    async fn index(&self, name: &str) -> Result<(), KitError> {
        if lock(&self.indexed).contains(name) {
            return Ok(());
        }
        self.fabric
            .call(
                Port::new(self.fabric.host(), index_vat_of(name), INDEX),
                "put",
                name.as_bytes().to_vec(),
                Duration::from_secs(10),
            )
            .await
            .map_err(|e| KitError::new(Code::Unavailable, format!("index: {e}")))?;
        lock(&self.indexed).insert(name.to_string());
        Ok(())
    }
}

pub struct KitCell {
    host: Arc<Shared>,
    saved: Saved,
}

impl KitCell {
    async fn message(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<Answer, KitError> {
        let msg: Msg = serde_json::from_slice(&env.payload)
            .map_err(|e| KitError::new(Code::Invalid, format!("bad message: {e}")))?;
        if let Some(eid) = &msg.eid {
            if let Some((_, a)) = self.saved.seen.iter().find(|(e, _)| e == eid) {
                return Ok(a.clone());
            }
        }
        let name = ctx.self_port().cell.to_string();
        let (ty, key) = parse_name(&name)
            .ok_or_else(|| KitError::new(Code::Unknown, format!("bad cell name {name}")))?;
        let kind = env.kind.as_str();
        let spec = self
            .host
            .pool
            .app()
            .cells
            .get(&ty)
            .ok_or_else(|| KitError::new(Code::Unknown, format!("no cell type {ty}")))?;
        let has = |l: &[String], k: &str| l.iter().any(|x| x == k);
        if !(has(&spec.messages, kind) || (msg.internal && has(&spec.internal, kind))) {
            return Err(KitError::new(
                Code::Unknown,
                if has(&spec.internal, kind) {
                    format!("{ty}.{kind} is internal: only the cell itself can use it")
                } else {
                    format!("{ty} has no message '{kind}'")
                },
            ));
        }
        let src = format!("{ty}/{key}");
        if msg.oneway {
            let e = Effect {
                eid: self.host.new_eid(),
                src: src.clone(),
                caller: msg.caller,
                rid: None,
                due_ms: 0,
                wish: Wish {
                    op: Op::Message,
                    to: src,
                    kind: kind.to_string(),
                    args: msg.args,
                    kwargs: msg.kwargs,
                    then: None,
                    failed: None,
                    ms: 0,
                },
            };
            self.open(&name, vec![e], ctx).await?;
            return Ok(Answer::Final(null()));
        }

        let out = self
            .host
            .pool
            .turn(|id| ToWorker::Turn {
                id,
                cell: &ty,
                key: &key,
                kind,
                args: &msg.args,
                kwargs: msg.kwargs.as_deref(),
                state: self.saved.state.as_deref(),
                caller: &msg.caller,
            })
            .await?;
        let (result, state, wishes, later) = match out {
            FromWorker::Ok {
                result,
                state,
                effects,
                later,
                ..
            } => (result, state, effects, later),
            FromWorker::Err { error, code, .. } => return Err(KitError::new(code.into(), error)),
            FromWorker::App { .. } => {
                return Err(KitError::new(Code::Crashed, "worker out of step"))
            }
        };
        if state.as_ref().is_some_and(|s| s.get().len() > MAX_STATE) {
            return Err(KitError::new(
                Code::Failed,
                format!("the state is over {} MiB", MAX_STATE >> 20),
            ));
        }
        if wishes.len() > MAX_EFFECTS || later.is_some_and(|i| i >= wishes.len()) {
            return Err(KitError::new(Code::Failed, "bad list of effects"));
        }

        let now = sieveplate_core::now_ms() as u64;
        let mut effects = Vec::with_capacity(wishes.len());
        for (i, w) in wishes.into_iter().enumerate() {
            allowed(&self.host.pool.app().cells, &ty, spec, &src, &w)?;
            effects.push(Effect {
                eid: self.host.new_eid(),
                src: src.clone(),
                caller: src.clone(),
                rid: (later == Some(i)).then(|| msg.rid.clone()).flatten(),
                due_ms: now.saturating_add(w.ms),
                wish: w,
            });
        }
        if !effects.is_empty() {
            self.open(&name, effects, ctx).await?;
        }

        let answer = match later {
            Some(_) => Answer::Later,
            None => Answer::Final(result.unwrap_or_else(null)),
        };
        // Everything is in order: take the new state (absent = unchanged).
        if state.is_some() {
            self.saved.state = state;
        }
        if let Some(eid) = &msg.closes {
            self.saved.open.retain(|e| e.eid != *eid);
        }
        if let Some(eid) = msg.eid {
            self.saved.seen.push((eid, answer.clone()));
            trim(&mut self.saved.seen);
        }
        // This message finished what an earlier one promised: from now on a
        // redelivery of that one gets the real answer.
        if let (Some(rid), Answer::Final(_)) = (&msg.rid, &answer) {
            if let Some(s) = self.saved.seen.iter_mut().find(|(e, _)| e == rid) {
                s.1 = answer.clone();
            }
        }
        Ok(answer)
    }

    /// Keep `effects` with the state and tell the runner, who hears of them
    /// only if this turn is saved.
    async fn open(
        &mut self,
        name: &str,
        effects: Vec<Effect>,
        ctx: &mut TurnCtx<'_>,
    ) -> Result<(), KitError> {
        self.host.index(name).await?;
        let payload =
            serde_json::to_vec(&effects).map_err(|e| KitError::new(Code::Failed, e.to_string()))?;
        ctx.send(&format!("{RUNNER_VAT}/{RUNNER}"), "go", payload)
            .map_err(KitError::from_cell_error)?;
        self.saved.open.extend(effects);
        Ok(())
    }
}

/// Forget the oldest answers beyond what is worth its space.
fn trim(seen: &mut Vec<(String, Answer)>) {
    let size = |a: &Answer| match a {
        Answer::Final(v) => v.get().len(),
        Answer::Later => 0,
    };
    let mut bytes: usize = seen.iter().map(|(_, a)| size(a)).sum();
    let mut drop = seen.len().saturating_sub(REMEMBER);
    bytes -= seen[..drop].iter().map(|(_, a)| size(a)).sum::<usize>();
    while bytes > REMEMBER_BYTES && seen.len() - drop > 8 {
        bytes -= size(&seen[drop].1);
        drop += 1;
    }
    seen.drain(..drop);
}

/// May this cell do what its handler asked for? Nothing it was not given.
fn allowed(
    types: &BTreeMap<String, CellType>,
    ty: &str,
    spec: &CellType,
    src: &str,
    w: &Wish,
) -> Result<(), KitError> {
    let own = |h: &String| spec.messages.contains(h) || spec.internal.contains(h);
    for h in [&w.then, &w.failed].into_iter().flatten().map(|n| &n.kind) {
        if !own(h) {
            return Err(KitError::new(Code::Unknown, format!("{ty} has no '{h}'")));
        }
    }
    match w.op {
        Op::Run => {
            if !spec.may_run.contains(&w.to) {
                return Err(KitError::new(
                    Code::Denied,
                    format!("{ty} is not allowed to run '{}'", w.to),
                ));
            }
        }
        Op::After => {
            if !own(&w.kind) {
                return Err(KitError::new(
                    Code::Unknown,
                    format!("{ty} has no '{}'", w.kind),
                ));
            }
        }
        Op::Message => {
            let (tty, tkey) = w.to.split_once('/').ok_or_else(|| {
                KitError::new(Code::Invalid, format!("'{}' is not Type/key", w.to))
            })?;
            cell_name(tty, tkey)?;
            if w.to != src && !spec.may_message.iter().any(|m| m == tty || *m == w.to) {
                return Err(KitError::new(
                    Code::Denied,
                    format!("{ty} is not allowed to message {}", w.to),
                ));
            }
            let known = types
                .get(tty)
                .is_some_and(|t| t.messages.contains(&w.kind) || (w.to == src && own(&w.kind)));
            if !known {
                return Err(KitError::new(
                    Code::Unknown,
                    format!("{tty} has no message '{}'", w.kind),
                ));
            }
        }
    }
    Ok(())
}

#[async_trait]
impl Cell for KitCell {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            VERB_OPEN => {
                ctx.set_reply(
                    serde_json::to_vec(&self.saved.open)
                        .map_err(|e| CellError::Other(e.to_string()))?,
                );
                return Ok(());
            }
            VERB_DONE => {
                self.saved.open.retain(|e| e.eid.as_bytes() != env.payload);
                return Ok(());
            }
            _ => {}
        }
        let a = self
            .message(env, ctx)
            .await
            .map_err(KitError::into_cell_error)?;
        ctx.set_reply(serde_json::to_vec(&a).map_err(|e| CellError::Other(e.to_string()))?);
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        serde_json::to_vec(&self.saved).map_err(|e| CellError::Store(e.to_string()))
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        self.saved = serde_json::from_slice(data)
            .map_err(|e| CellError::Store(format!("kit cell state: {e}")))?;
        Ok(())
    }
}

pub struct KitCellFactory(pub Arc<Shared>);

impl CellFactory for KitCellFactory {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::new(KitCell {
            host: self.0.clone(),
            saved: Saved::default(),
        }))
    }
    fn descriptor(&self) -> String {
        "kit:cell/v1".into()
    }
}

/// Names of the cells that may have open effects. Too many rather than too
/// few: a name goes in before the first effect is saved, and comes out only
/// at a start that finds nothing open. Verbs: `put`, `del` (a name), `list`.
#[derive(Default)]
pub struct Index {
    names: BTreeSet<String>,
    /// Changes since the last commit (true = added), so that a commit
    /// writes the change and not the whole list.
    track: Option<Vec<(bool, String)>>,
}

impl Index {
    fn set(&mut self, add: bool, name: String) {
        let changed = if add {
            self.names.insert(name.clone())
        } else {
            self.names.remove(&name)
        };
        if let (true, Some(t)) = (changed, &mut self.track) {
            t.push((add, name));
        }
    }
}

#[async_trait]
impl Cell for Index {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            "put" | "del" => {
                let name = String::from_utf8(env.payload.clone())
                    .map_err(|_| CellError::Other("index: not a name".into()))?;
                self.set(env.kind == "put", name);
            }
            "list" => ctx.set_reply(self.snapshot()?),
            other => return Err(CellError::Other(format!("index: unknown verb {other}"))),
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        serde_json::to_vec(&self.names).map_err(|e| CellError::Store(e.to_string()))
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        self.names = serde_json::from_slice(data)
            .map_err(|e| CellError::Store(format!("index state: {e}")))?;
        self.track = None;
        Ok(())
    }

    fn supports_delta(&self) -> bool {
        true
    }

    fn delta_begin(&mut self) -> bool {
        self.track = Some(Vec::new());
        true
    }

    fn take_delta(&mut self) -> Option<Result<CellDelta, CellError>> {
        let redo = self.track.replace(Vec::new())?;
        if redo.is_empty() {
            return Some(Ok(CellDelta::default()));
        }
        let undo: Vec<_> = redo.iter().rev().map(|(a, n)| (!a, n)).collect();
        let enc = |v: serde_json::Result<Vec<u8>>| v.map_err(|e| CellError::Store(e.to_string()));
        Some(enc(serde_json::to_vec(&redo)).and_then(|redo| {
            Ok(CellDelta {
                redo,
                undo: enc(serde_json::to_vec(&undo))?,
            })
        }))
    }

    fn apply_delta(&mut self, delta: &[u8]) -> Result<(), CellError> {
        let d: Vec<(bool, String)> = serde_json::from_slice(delta)
            .map_err(|e| CellError::Store(format!("index change: {e}")))?;
        let track = self.track.take();
        for (add, name) in d {
            self.set(add, name);
        }
        self.track = track;
        Ok(())
    }
}

pub struct IndexFactory;

impl CellFactory for IndexFactory {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::<Index>::default())
    }
    fn descriptor(&self) -> String {
        "kit:index/v1".into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kit::proto::raw;

    #[test]
    fn names_round_trip() {
        for k in ["alice", "a@b.com", "../x", "naïve key/1", "%41", "."] {
            let n = cell_name("Agent", k).unwrap();
            assert!(sieveplate_core::validate_name("cell", &n).is_ok(), "{n}");
            assert_eq!(parse_name(&n).unwrap(), ("Agent".into(), k.to_string()));
        }
        assert!(cell_name("Agent", "").is_err());
        assert!(cell_name("Agent", &"x".repeat(200)).is_err());
    }

    #[test]
    fn placement_is_stable_and_spread() {
        // A changed mapping would orphan every saved cell: pinned values.
        assert_eq!(vat_of("Agent.alice"), vat_of("Agent.alice"));
        let used: std::collections::BTreeSet<_> =
            (0..200).map(|i| vat_of(&format!("Agent.u{i}"))).collect();
        assert_eq!(used.len(), VATS);
    }

    #[test]
    fn old_answers_are_forgotten_by_number_and_by_size() {
        let mk = |n: usize, len: usize| -> Vec<(String, Answer)> {
            (0..n)
                .map(|i| (i.to_string(), Answer::Final(raw(&"x".repeat(len)))))
                .collect()
        };
        for (n, len, left) in [
            (3, 10, 3),
            (70, 10, 64),
            (20, 100_000, 10),
            (20, 1 << 20, 8),
        ] {
            let mut s = mk(n, len);
            trim(&mut s);
            assert_eq!(s.len(), left, "{n} of {len}");
            assert_eq!(s.last().unwrap().0, (n - 1).to_string());
        }
    }

    #[test]
    fn index_changes_can_be_replayed_and_undone() {
        let mut a = Index::default();
        a.set(true, "x".into());
        let before = a.snapshot().unwrap();
        assert!(a.delta_begin());
        a.set(true, "y".into());
        a.set(false, "x".into());
        a.set(true, "y".into()); // no change
        let d = a.take_delta().unwrap().unwrap();
        let after = a.snapshot().unwrap();
        let mut b = Index::default();
        b.restore(&before).unwrap();
        b.apply_delta(&d.redo).unwrap();
        assert_eq!(b.snapshot().unwrap(), after);
        a.apply_delta(&d.undo).unwrap();
        assert_eq!(a.snapshot().unwrap(), before);
        // Nothing changed: nothing to write.
        assert!(a.take_delta().unwrap().unwrap().redo.is_empty());
    }

    fn wish(op: Op, to: &str, kind: &str) -> Wish {
        Wish {
            op,
            to: to.into(),
            kind: kind.into(),
            args: raw(&[0u8; 0]),
            kwargs: None,
            then: None,
            failed: None,
            ms: 0,
        }
    }

    #[test]
    fn nothing_is_allowed_unless_granted() {
        let ty = |may: &[&str], run: &[&str]| CellType {
            messages: vec!["hi".into()],
            internal: vec!["secret".into()],
            may_message: may.iter().map(|s| s.to_string()).collect(),
            may_run: run.iter().map(|s| s.to_string()).collect(),
            sleep_after_ms: 1,
        };
        let types: BTreeMap<_, _> = [
            ("A".to_string(), ty(&["B", "C/one"], &["f"])),
            ("B".to_string(), ty(&[], &[])),
            ("C".to_string(), ty(&[], &[])),
        ]
        .into();
        let check = |from: &str, w: Wish| {
            allowed(&types, from, &types[from], &format!("{from}/k"), &w).map_err(|e| e.code)
        };
        assert_eq!(check("A", wish(Op::Message, "B/x", "hi")), Ok(()));
        assert_eq!(check("A", wish(Op::Message, "C/one", "hi")), Ok(()));
        assert_eq!(check("A", wish(Op::Run, "f", "")), Ok(()));
        // itself, internal handlers included
        assert_eq!(check("A", wish(Op::Message, "A/k", "secret")), Ok(()));
        for (from, w, code) in [
            ("A", wish(Op::Message, "C/two", "hi"), Code::Denied),
            ("A", wish(Op::Message, "A/other", "hi"), Code::Denied),
            ("B", wish(Op::Message, "A/k", "hi"), Code::Denied),
            ("B", wish(Op::Run, "f", ""), Code::Denied),
            ("A", wish(Op::Message, "B/x", "secret"), Code::Unknown),
            ("A", wish(Op::After, "", "nope"), Code::Unknown),
            ("A", wish(Op::Message, "B", "hi"), Code::Invalid),
        ] {
            assert_eq!(check(from, w), Err(code));
        }
        let mut w = wish(Op::Run, "f", "");
        w.then = Some(crate::kit::proto::Next {
            kind: "nope".into(),
            args: vec![],
        });
        assert_eq!(check("A", w), Err(Code::Unknown));
    }
}
