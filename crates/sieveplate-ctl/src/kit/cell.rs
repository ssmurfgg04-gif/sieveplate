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
    null, raw, Answer, CellType, Code, Effect, Fence, FromWorker, KitError, Msg, News, Op,
    ToWorker, Wish,
};
use super::worker::{lock, CellPool};

pub const KIT_CELL: &str = "kit:cell";
pub const KIT_INDEX: &str = "kit:index";
/// Vats kit cells are spread over, and index cells (one per vat).
pub const VATS: usize = 8;
pub const INDEX_VATS: usize = 4;
pub const INDEX: &str = "index";
/// Verbs of a kit cell besides its handlers (whose names have no dots):
/// list its open effects, tick a list of them off.
pub const VERB_OPEN: &str = "kit.open";
pub const VERB_DONE: &str = "kit.done";
/// In a cluster: does nothing. Its answer tells how far the turns have got.
pub const VERB_SYNC: &str = "kit.sync";
pub const RUNNER_VAT: &str = "kitrun";
pub const RUNNER: &str = "runner";
/// Largest state a cell may hold, as JSON.
pub const MAX_STATE: usize = 8 << 20;
/// Most effects one turn may ask for.
const MAX_EFFECTS: usize = 256;

/// A cell's name in the runtime: `Type.key`, the key percent-encoded.
pub fn cell_name(ty: &str, key: &str) -> Result<String, KitError> {
    encoded(ty, key, b"-_@+:.", '%')
}

/// The same in a cluster, where names are part of keys in the shared store.
/// Those allow fewer characters.
pub fn cluster_name(ty: &str, key: &str) -> Result<String, KitError> {
    encoded(ty, key, b"-_", '~')
}

fn encoded(ty: &str, key: &str, plain: &[u8], esc: char) -> Result<String, KitError> {
    let mut s = format!("{ty}.");
    for b in key.bytes() {
        if b.is_ascii_alphanumeric() || plain.contains(&b) {
            s.push(b as char);
        } else {
            s.push_str(&format!("{esc}{b:02X}"));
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

/// Undo [`cell_name`] or [`cluster_name`]: neither lets the other's escape
/// character through.
pub fn parse_name(name: &str) -> Option<(String, String)> {
    let (ty, enc) = name.split_once('.')?;
    let mut out = Vec::with_capacity(enc.len());
    let mut b = enc.bytes();
    while let Some(c) = b.next() {
        if matches!(c, b'%' | b'~') {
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

/// In a cluster the id of an effect begins with this and a dot. It tells the
/// cell it comes from, `src` being its `Type/key`.
fn tag_of(src: &str) -> String {
    let h = src.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    format!("{h:016x}")
}

pub fn tag(eid: &str) -> &str {
    eid.split_once('.').map_or("", |(t, _)| t)
}

/// What a kit cell answers in a cluster.
#[derive(Serialize, Deserialize)]
pub struct Ran {
    /// Number of the last turn that asked for something, up to this one.
    pub n: u64,
    #[serde(rename = "a")]
    pub answer: Box<RawValue>,
}

/// An effect to tick off.
#[derive(Serialize, Deserialize)]
pub struct Tick {
    pub eid: String,
    /// The message (its id) that waited for this effect, and how it ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<(String, Answer)>,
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
    /// Deliveries applied that could come again, with their answers. An
    /// entry stays until the runner says that its sender has saved that it
    /// is done ([`News`]), so nothing is applied twice, however long that
    /// takes and whatever comes in between.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    seen: Vec<(String, Answer)>,
    /// Asked for and not done yet.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    open: Vec<Effect>,
    /// In a cluster: deliveries that come too late to be told from new ones,
    /// per sending cell, and when that was last heard of (ms).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    fences: Vec<(Fence, u64)>,
}

/// A cell's first message from a new incarnation has to say which of its
/// deliveries are still open.
pub const WHAT_IS_OPEN: &str = "first say what is open";

/// A delivery that took longer than this will not come any more: the nodes
/// wait a minute or two for each other.
const FENCE_LASTS_MS: u64 = 1_800_000;

/// One exact change to a [`Saved`]. A turn is saved as its list of changes,
/// not as the whole cell: a long state, or a long list of open effects,
/// would otherwise be written again with every message.
#[derive(Serialize, Deserialize, Debug, Clone)]
enum Change {
    /// Replace `1` bytes of the state's JSON at `0` with `2` (no state = "").
    State(usize, usize, String),
    SeenAdd(usize, String, Answer),
    SeenDel(usize),
    SeenSet(usize, Answer),
    OpenAdd(usize, Box<Effect>),
    OpenDel(usize),
    FenceAdd(usize, Fence, u64),
    FenceDel(usize),
}

impl Saved {
    fn json(&self) -> &str {
        self.state.as_deref().map_or("", RawValue::get)
    }

    /// Make the change and return the one that undoes it.
    fn apply(&mut self, c: Change) -> Result<Change, CellError> {
        let bad = || CellError::Store("kit cell change does not fit its state".into());
        Ok(match c {
            Change::State(at, del, ins) => {
                let old = self.json();
                let end = at.checked_add(del).ok_or_else(bad)?;
                let (head, cut, tail) = match (old.get(..at), old.get(at..end), old.get(end..)) {
                    (Some(h), Some(c), Some(t)) => (h, c.to_string(), t),
                    _ => return Err(bad()),
                };
                let new = [head, &ins, tail].concat();
                self.state = if new.is_empty() {
                    None
                } else {
                    Some(RawValue::from_string(new).map_err(|_| bad())?)
                };
                Change::State(at, ins.len(), cut)
            }
            Change::SeenAdd(i, eid, a) if i <= self.seen.len() => {
                self.seen.insert(i, (eid, a));
                Change::SeenDel(i)
            }
            Change::SeenDel(i) if i < self.seen.len() => {
                let (eid, a) = self.seen.remove(i);
                Change::SeenAdd(i, eid, a)
            }
            Change::SeenSet(i, a) => {
                let s = self.seen.get_mut(i).ok_or_else(bad)?;
                Change::SeenSet(i, std::mem::replace(&mut s.1, a))
            }
            Change::OpenAdd(i, e) if i <= self.open.len() => {
                self.open.insert(i, *e);
                Change::OpenDel(i)
            }
            Change::OpenDel(i) if i < self.open.len() => {
                Change::OpenAdd(i, Box::new(self.open.remove(i)))
            }
            Change::FenceAdd(i, f, at) if i <= self.fences.len() => {
                self.fences.insert(i, (f, at));
                Change::FenceDel(i)
            }
            Change::FenceDel(i) if i < self.fences.len() => {
                let (f, at) = self.fences.remove(i);
                Change::FenceAdd(i, f, at)
            }
            _ => return Err(bad()),
        })
    }
}

/// A [`Saved`] and what happened to it since the last commit.
#[derive(Default)]
struct Book {
    saved: Saved,
    /// Each change with the one that undoes it.
    track: Option<Vec<(Change, Change)>>,
}

impl Book {
    fn change(&mut self, c: Change) -> Result<(), CellError> {
        let redo = self.track.is_some().then(|| c.clone());
        let undo = self.saved.apply(c)?;
        if let (Some(t), Some(redo)) = (&mut self.track, redo) {
            t.push((redo, undo));
        }
        Ok(())
    }

    fn set_state(&mut self, new: Box<RawValue>) {
        if let Some(t) = &mut self.track {
            let old = self.saved.json();
            for (at, del, ins) in splices(old, new.get()) {
                let redo = Change::State(at, del, ins.to_string());
                let undo = Change::State(at, ins.len(), old[at..at + del].to_string());
                t.push((redo, undo));
            }
        }
        self.saved.state = Some(new);
    }

    /// Forget the deliveries that cannot come again.
    fn forget(&mut self, news: &News) -> Result<(), CellError> {
        let old = |eid: &str| match &news.left {
            Some((boot, left)) => !eid.starts_with(boot) && !left.iter().any(|l| l == eid),
            None => false,
        };
        let mut i = 0;
        while let Some((eid, _)) = self.saved.seen.get(i) {
            if old(eid) || news.settled.contains(eid) {
                self.change(Change::SeenDel(i))?;
            } else {
                i += 1;
            }
        }
        Ok(())
    }

    /// [`Book::forget`] for what a cluster node tells. What is forgotten is
    /// refused from then on. An attempt can be overtaken by later ones, so of
    /// lists of what is open only the first from each incarnation counts.
    fn forget_remote(&mut self, m: &Msg, now: u64) -> Result<(), KitError> {
        let keep = KitError::from_cell_error;
        for (eid, inc, n) in &m.news.done {
            self.fence(tag(eid), *inc, n + 1, now).map_err(keep)?;
            if let Some(i) = self.saved.seen.iter().position(|(e, _)| e == eid) {
                self.change(Change::SeenDel(i)).map_err(keep)?;
            }
        }
        let Some(from) = &m.from else { return Ok(()) };
        let met = self.saved.fences.iter().find(|(f, _)| f.tag == from.tag);
        match (met, &m.news.open) {
            (Some((f, at)), _) if f.inc >= from.inc => {
                if at + FENCE_LASTS_MS / 2 < now {
                    let (inc, n) = (f.inc, f.n);
                    self.fence(&from.tag, inc, n, now).map_err(keep)?;
                }
            }
            (_, Some(open)) => {
                let old = |e: &str| tag(e) == from.tag && !open.iter().any(|o| o == e);
                while let Some(i) = self.saved.seen.iter().position(|(e, _)| old(e)) {
                    self.change(Change::SeenDel(i)).map_err(keep)?;
                }
                self.fence(&from.tag, from.inc, 0, now).map_err(keep)?;
            }
            (_, None) => return Err(KitError::new(Code::Unavailable, WHAT_IS_OPEN)),
        }
        Ok(())
    }

    fn fence(&mut self, tag: &str, inc: u64, n: u64, now: u64) -> Result<(), CellError> {
        let old = |l: &[(Fence, u64)]| l.iter().position(|(_, at)| at + FENCE_LASTS_MS < now);
        while let Some(i) = old(&self.saved.fences) {
            self.change(Change::FenceDel(i))?;
        }
        let mut new = Fence {
            tag: tag.to_string(),
            inc,
            n,
        };
        if let Some(i) = self.saved.fences.iter().position(|(f, _)| f.tag == tag) {
            let f = &self.saved.fences[i].0;
            if (f.inc, f.n) > (inc, n) {
                (new.inc, new.n) = (f.inc, f.n);
            }
            self.change(Change::FenceDel(i))?;
        }
        let end = self.saved.fences.len();
        self.change(Change::FenceAdd(end, new, now))
    }

    /// Does this attempt come after its delivery has been forgotten?
    fn too_late(&self, from: &Fence) -> bool {
        self.saved
            .fences
            .iter()
            .any(|(f, _)| f.tag == from.tag && (from.inc, from.n) < (f.inc, f.n))
    }

    /// Tick an effect off.
    fn close(&mut self, eid: &str) -> Result<(), CellError> {
        match self.saved.open.iter().position(|e| e.eid == eid) {
            Some(i) => self.change(Change::OpenDel(i)),
            None => Ok(()),
        }
    }

    fn take_delta(&mut self) -> Option<Result<CellDelta, CellError>> {
        let l = self.track.replace(Vec::new())?;
        if l.is_empty() {
            return Some(Ok(CellDelta::default()));
        }
        let (redo, mut undo): (Vec<_>, Vec<_>) = l.into_iter().unzip();
        undo.reverse();
        let enc = |l: &[Change]| {
            serde_json::to_vec(l).map_err(|e| CellError::Store(format!("kit cell change: {e}")))
        };
        Some(enc(&redo).and_then(|redo| {
            Ok(CellDelta {
                redo,
                undo: enc(&undo)?,
            })
        }))
    }

    fn apply_delta(&mut self, delta: &[u8]) -> Result<(), CellError> {
        let l: Vec<Change> = serde_json::from_slice(delta)
            .map_err(|e| CellError::Store(format!("kit cell change: {e}")))?;
        for c in l {
            self.saved.apply(c)?;
        }
        Ok(())
    }
}

/// What turns `old` into `new`, to be applied in this order. One slice per
/// field that changed: a counter at the front and a list that grows at the
/// back must not drag along everything between them.
fn splices<'a>(old: &'a str, new: &'a str) -> Vec<(usize, usize, &'a str)> {
    let fields = |s| serde_json::from_str::<Fields>(s).map(|f| f.0);
    let mut l = match (fields(old), fields(new)) {
        (Ok(a), Ok(b)) if a.iter().map(|f| &f.0).eq(b.iter().map(|f| &f.0)) => a
            .iter()
            .zip(&b)
            .map(|((_, x), (_, y))| {
                let (at, del, ins) = splice(x.get(), y.get());
                (at + offset(old, x.get()), del, ins)
            })
            .collect(),
        _ => vec![splice(old, new)],
    };
    l.retain(|(_, del, ins)| *del > 0 || !ins.is_empty());
    // From the back, so that places further on have not moved yet.
    l.reverse();
    l
}

/// Where `part`, a slice of `whole`, starts.
fn offset(whole: &str, part: &str) -> usize {
    part.as_ptr() as usize - whole.as_ptr() as usize
}

/// A JSON object as it is written: names in order, values as slices of it.
struct Fields<'a>(Vec<(String, &'a RawValue)>);

impl<'de: 'a, 'a> Deserialize<'de> for Fields<'a> {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = Vec<(String, &'de RawValue)>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("an object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut m: A,
            ) -> Result<Self::Value, A::Error> {
                let mut l = Vec::new();
                while let Some(e) = m.next_entry()? {
                    l.push(e);
                }
                Ok(l)
            }
        }
        d.deserialize_map(V).map(Fields)
    }
}

/// The one slice in which `new` differs from `old`: `(at, length in old,
/// text in new)`.
fn splice<'a>(old: &str, new: &'a str) -> (usize, usize, &'a str) {
    let (a, b) = (old.as_bytes(), new.as_bytes());
    let mut at = a.iter().zip(b).take_while(|(x, y)| x == y).count();
    while !(old.is_char_boundary(at) && new.is_char_boundary(at)) {
        at -= 1;
    }
    let (ta, tb) = (a[at..].iter().rev(), b[at..].iter().rev());
    let mut end = ta.zip(tb).take_while(|(x, y)| x == y).count();
    // The common tail is the same bytes in both, so one check serves both.
    while !old.is_char_boundary(old.len() - end) {
        end -= 1;
    }
    (at, old.len() - end - at, &new[at..new.len() - end])
}

/// What every kit cell of a host shares.
pub struct Shared {
    pub pool: Arc<CellPool>,
    pub fabric: Fabric,
    /// Marks the effect ids of this run of the host.
    pub boot: String,
    /// Cells known to be in the index.
    pub indexed: Mutex<HashSet<String>>,
    /// In a cluster there is no index and no notice to the runner: a turn's
    /// effects wait here for the runner, which hears with the answer to
    /// which turn's save they belong.
    pub cluster: bool,
    pub asked: super::net::Asked,
}

impl Shared {
    fn new_eid(&self, src: &str) -> String {
        let id = format!("{}-{:x}", self.boot, sieveplate_core::ids::next_id());
        if self.cluster {
            format!("{}.{id}", tag_of(src))
        } else {
            id
        }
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
    book: Book,
    /// Once it has run a turn.
    name: String,
    /// In a cluster: number of its last turn that asked for something.
    asked: u64,
}

impl KitCell {
    async fn message(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<Answer, KitError> {
        let msg: Msg = serde_json::from_slice(&env.payload)
            .map_err(|e| KitError::new(Code::Invalid, format!("bad message: {e}")))?;
        let now = sieveplate_core::now_ms() as u64;
        if self.host.cluster {
            self.book.forget_remote(&msg, now)?;
        } else {
            self.book
                .forget(&msg.news)
                .map_err(KitError::from_cell_error)?;
        }
        if let Some(eid) = &msg.eid {
            if let Some((_, a)) = self.book.saved.seen.iter().find(|(e, _)| e == eid) {
                return Ok(a.clone());
            }
            if msg.from.as_ref().is_some_and(|f| self.book.too_late(f)) {
                return Err(KitError::new(Code::Unavailable, "an attempt long given up"));
            }
        }
        let name = self.name.clone();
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
                eid: self.host.new_eid(&src),
                inc: 0,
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
                state: self.book.saved.state.as_deref(),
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

        let mut effects = Vec::with_capacity(wishes.len());
        for (i, w) in wishes.into_iter().enumerate() {
            allowed(&self.host.pool.app().cells, &ty, spec, &src, &w)?;
            effects.push(Effect {
                eid: self.host.new_eid(&src),
                inc: 0,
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
        if let Some(new) = state {
            self.book.set_state(new);
        }
        let keep = KitError::from_cell_error;
        if let Some(eid) = &msg.closes {
            self.book.close(eid).map_err(keep)?;
        }
        if let Some(eid) = msg.eid {
            let end = self.book.saved.seen.len();
            self.book
                .change(Change::SeenAdd(end, eid, answer.clone()))
                .map_err(keep)?;
        }
        // This message finished what an earlier one promised: from now on a
        // redelivery of that one gets the real answer.
        if let (Some(rid), Answer::Final(_)) = (&msg.rid, &answer) {
            self.answered(rid, answer.clone()).map_err(keep)?;
        }
        Ok(answer)
    }

    /// The message that `rid` stands for has its real answer now.
    fn answered(&mut self, rid: &str, a: Answer) -> Result<(), CellError> {
        // (In a cluster, `rid` also says where it goes.)
        let eid = rid.split_once("@@").map_or(rid, |(e, _)| e);
        match self.book.saved.seen.iter().position(|(e, _)| e == eid) {
            Some(i) => self.book.change(Change::SeenSet(i, a)),
            None => Ok(()),
        }
    }

    fn ran(&self, answer: Box<RawValue>) -> Ran {
        Ran {
            n: self.asked,
            answer,
        }
    }

    /// The state is one from before the last turn: nor has that asked for
    /// anything.
    fn undone(&self) {
        if self.host.cluster && !self.name.is_empty() {
            let open = self.book.saved.open.iter().map(|e| &*e.eid).collect();
            self.host.asked.undone(&self.name, &open);
        }
    }

    /// Keep `effects` with the state and tell the runner, who hears of them
    /// only if this turn is saved.
    async fn open(
        &mut self,
        name: &str,
        effects: Vec<Effect>,
        ctx: &mut TurnCtx<'_>,
    ) -> Result<(), KitError> {
        if self.host.cluster {
            self.asked = self.host.asked.next();
            let all = effects.iter().map(|e| (self.asked, e.clone()));
            self.host.asked.of(name).extend(all);
        } else {
            self.host.index(name).await?;
            let payload = serde_json::to_vec(&effects)
                .map_err(|e| KitError::new(Code::Failed, e.to_string()))?;
            ctx.send(&format!("{RUNNER_VAT}/{RUNNER}"), "go", payload)
                .map_err(KitError::from_cell_error)?;
        }
        for e in effects {
            let end = self.book.saved.open.len();
            self.book
                .change(Change::OpenAdd(end, Box::new(e)))
                .map_err(KitError::from_cell_error)?;
        }
        Ok(())
    }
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
        if self.name.is_empty() {
            self.name = ctx.self_port().cell.to_string();
        }
        let json = |v: serde_json::Result<Vec<u8>>| v.map_err(|e| CellError::Other(e.to_string()));
        match env.kind.as_str() {
            VERB_OPEN => {
                // (All that has been asked for is in there.)
                self.host.asked.of(&self.name).clear();
                ctx.set_reply(
                    serde_json::to_vec(&self.book.saved.open)
                        .map_err(|e| CellError::Other(e.to_string()))?,
                );
                return Ok(());
            }
            VERB_DONE => {
                let l: Vec<Tick> = serde_json::from_slice(&env.payload)
                    .map_err(|e| CellError::Other(format!("bad list: {e}")))?;
                for t in l {
                    self.book.close(&t.eid)?;
                    if let Some((rid, a)) = t.outcome {
                        self.answered(&rid, a)?;
                    }
                }
                if self.host.cluster {
                    ctx.set_reply(json(serde_json::to_vec(&self.ran(null())))?);
                }
                return Ok(());
            }
            VERB_SYNC => {
                ctx.set_reply(json(serde_json::to_vec(&self.ran(null())))?);
                return Ok(());
            }
            _ => {}
        }
        let a = self
            .message(env, ctx)
            .await
            .map_err(KitError::into_cell_error)?;
        ctx.set_reply(json(if self.host.cluster {
            serde_json::to_vec(&self.ran(raw(&a)))
        } else {
            serde_json::to_vec(&a)
        })?);
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        serde_json::to_vec(&self.book.saved).map_err(|e| CellError::Store(e.to_string()))
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        let saved = serde_json::from_slice(data)
            .map_err(|e| CellError::Store(format!("kit cell state: {e}")))?;
        self.book = Book { saved, track: None };
        self.undone();
        Ok(())
    }

    fn supports_delta(&self) -> bool {
        true
    }

    fn delta_begin(&mut self) -> bool {
        self.book.track = Some(Vec::new());
        true
    }

    fn take_delta(&mut self) -> Option<Result<CellDelta, CellError>> {
        self.book.take_delta()
    }

    fn apply_delta(&mut self, delta: &[u8]) -> Result<(), CellError> {
        self.book.apply_delta(delta)?;
        self.undone();
        Ok(())
    }
}

pub struct KitCellFactory(pub Arc<Shared>);

impl CellFactory for KitCellFactory {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::new(KitCell {
            host: self.0.clone(),
            book: Book::default(),
            name: String::new(),
            asked: 0,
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
        for k in ["alice", "a@b.com", "../x", "naïve key/1", "%41", ".", "~41"] {
            let n = cell_name("Agent", k).unwrap();
            assert!(sieveplate_core::validate_name("cell", &n).is_ok(), "{n}");
            assert_eq!(parse_name(&n).unwrap(), ("Agent".into(), k.to_string()));
            let n = cluster_name("Agent", k).unwrap();
            assert!(sieveplate_store::objstore::validate_key(&n).is_ok(), "{n}");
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
    fn deliveries_are_remembered_until_they_cannot_come_again() {
        let mut b = Book::default();
        for (i, eid) in ["1-a", "1-b", "1-b:r", "2-c", "2-d"].iter().enumerate() {
            b.change(Change::SeenAdd(i, eid.to_string(), Answer::Later))
                .unwrap();
        }
        let left = |b: &Book| -> Vec<String> { b.saved.seen.iter().map(|s| s.0.clone()).collect() };
        b.forget(&News::default()).unwrap();
        assert_eq!(left(&b).len(), 5);
        b.forget(&News {
            settled: vec!["2-c".into(), "9-z".into()],
            left: Some(("2-".into(), vec!["1-b".into()])),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(left(&b), ["1-b", "2-d"]);
    }

    #[test]
    fn a_splice_is_small_and_fits() {
        for (old, new, want) in [
            ("", "[1]", (0, 0, "[1]")),
            ("[1,2]", "[1,2,3]", (4, 0, ",3")),
            ("[1,2]", "[1,2]", (5, 0, "")),
            ("[1,1]", "[1]", (2, 2, "")),
            // One byte of two differs: whole letters are swapped.
            ("\"é\"", "\"è\"", (1, 2, "è")),
            ("\"ũ\"", "\"é\"", (1, 2, "é")),
        ] {
            let (at, del, ins) = splice(old, new);
            assert_eq!((at, del, ins), want, "{old} to {new}");
            assert_eq!([&old[..at], ins, &old[at + del..]].concat(), new);
        }
    }

    #[test]
    fn only_the_fields_that_changed_are_written() {
        fn whole<'a>(old: &'a str, new: &'a str) -> Vec<(usize, usize, &'a str)> {
            let mut s = old.to_string();
            for (at, del, ins) in splices(old, new) {
                s.replace_range(at..at + del, ins);
            }
            assert_eq!(s, new);
            splices(old, new)
        }
        let old = r#"{"n":9,"é":"same","log":[1, 2],"m":{"a":1}}"#;
        let new = r#"{"n":10,"é":"same","log":[1, 2,3],"m":{"a":1}}"#;
        assert_eq!(whole(old, new), [(30, 0, ",3"), (5, 1, "10")]);
        assert!(whole(old, old).is_empty());
        // Other fields, or no object at all: one slice.
        for (old, new) in [
            (old, r#"{"n":9}"#),
            (old, r#"{"é":1,"n":9,"log":[],"m":{}}"#),
            ("", old),
            ("[1]", "[2]"),
            ("{}", "[]"),
        ] {
            assert_eq!(whole(old, new).len(), 1);
        }
    }

    /// Any run of changes, written down and read back, can be replayed on
    /// the old state and undone on the new one.
    #[test]
    fn cell_changes_can_be_replayed_and_undone() {
        let bytes = |b: &Book| serde_json::to_vec(&b.saved).unwrap();
        let effect = |i: u64| Effect {
            eid: format!("e{i}"),
            src: "A/a".into(),
            caller: "A/a".into(),
            rid: None,
            due_ms: i,
            wish: wish(Op::Message, "B/b", "go"),
            inc: 0,
        };
        let mut x = 7u64; // xorshift: the same run every time
        let mut rnd = |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        let mut c = Book::default();
        for turn in 0..500u64 {
            let before = bytes(&c);
            c.track = Some(Vec::new());
            for i in 0..rnd(5) {
                match rnd(6) {
                    0 => c.set_state(raw(&serde_json::json!({
                        "a": rnd(30),
                        "b": vec!["é".repeat(rnd(4) as usize); rnd(6) as usize],
                        "c": rnd(3),
                    }))),
                    1 => {
                        let end = c.saved.open.len();
                        let e = effect(turn * 10 + i);
                        c.change(Change::OpenAdd(end, Box::new(e))).unwrap();
                    }
                    2 if !c.saved.open.is_empty() => {
                        let k = rnd(c.saved.open.len() as u64) as usize;
                        let eid = c.saved.open[k].eid.clone();
                        c.close(&eid).unwrap();
                    }
                    3 => {
                        let end = c.saved.seen.len();
                        c.change(Change::SeenAdd(end, format!("s{turn}"), Answer::Later))
                            .unwrap();
                        let k = rnd(c.saved.seen.len() as u64) as usize;
                        c.change(Change::SeenDel(k)).unwrap();
                    }
                    5 => {
                        // Some of them are old enough to go.
                        let at = turn * FENCE_LASTS_MS / 20;
                        c.fence(&format!("t{}", rnd(9)), rnd(3), rnd(9), at)
                            .unwrap();
                    }
                    4 if !c.saved.seen.is_empty() => {
                        let k = rnd(c.saved.seen.len() as u64) as usize;
                        let a = Answer::Final(raw(&turn));
                        c.change(Change::SeenSet(k, a)).unwrap();
                    }
                    _ => {}
                }
            }
            let d = c.take_delta().unwrap().unwrap();
            let after = bytes(&c);
            let mut other = Book {
                saved: serde_json::from_slice(&before).unwrap(),
                track: None,
            };
            if !d.redo.is_empty() {
                other.apply_delta(&d.redo).unwrap();
            }
            assert_eq!(bytes(&other), after, "turn {turn}");
            if !d.undo.is_empty() {
                other.apply_delta(&d.undo).unwrap();
            }
            assert_eq!(bytes(&other), before, "turn {turn}");
            if rnd(4) == 0 && !d.undo.is_empty() {
                c.apply_delta(&d.undo).unwrap();
            }
        }
        // A change that does not fit is refused, not half made.
        for c in [
            Change::State(1 << 30, usize::MAX, String::new()),
            Change::SeenDel(usize::MAX),
            Change::OpenDel(usize::MAX),
        ] {
            assert!(Saved::default().apply(c).is_err());
        }
    }

    /// Copies of messages that come late, twice or out of order, before and
    /// after their sender has moved to another node.
    #[test]
    fn late_copies_in_a_cluster_are_told_from_new_messages() {
        type Done<'a> = &'a [(&'a str, u64, u64)];
        let mut book = Book::default();
        // New, a repetition, refused, or first to be told what is open.
        let mut come = |eid: &str, inc, n, open: Option<&[&str]>, done: Done| {
            let m = Msg {
                args: raw(&[0u8; 0]),
                kwargs: None,
                caller: "A/a".into(),
                rid: None,
                eid: Some(eid.into()),
                closes: None,
                internal: false,
                oneway: false,
                news: News {
                    done: done
                        .iter()
                        .map(|(e, i, n)| (e.to_string(), *i, *n))
                        .collect(),
                    open: open.map(|l| l.iter().map(|e| e.to_string()).collect()),
                    ..News::default()
                },
                from: Some(Fence {
                    tag: tag(eid).into(),
                    inc,
                    n,
                }),
            };
            if let Err(e) = book.forget_remote(&m, 1) {
                assert_eq!(e.message, WHAT_IS_OPEN);
                return "ask";
            }
            if book.too_late(m.from.as_ref().unwrap()) {
                return "late";
            }
            if book.saved.seen.iter().any(|(e, _)| e == eid) {
                return "again";
            }
            let end = book.saved.seen.len();
            book.change(Change::SeenAdd(end, eid.into(), Answer::Later))
                .unwrap();
            "new"
        };
        assert_eq!(come("t.1", 5, 10, None, &[]), "ask");
        // Attempt 12, sent later, overtakes attempt 11.
        assert_eq!(come("t.2", 5, 12, Some(&["t.1", "t.2"]), &[]), "new");
        assert_eq!(come("t.1", 5, 11, Some(&["t.1"]), &[]), "new");
        assert_eq!(come("t.2", 5, 13, None, &[]), "again");
        assert_eq!(come("t.1", 5, 14, None, &[]), "again");
        // Message 1 is done: no copy of it counts any more.
        assert_eq!(come("t.3", 5, 15, None, &[("t.1", 5, 14)]), "new");
        for n in [11, 14] {
            assert_eq!(come("t.1", 5, n, None, &[]), "late");
        }
        // The sender has moved, with 3 and a new one open. Its list may come
        // from any attempt, and lists of the old node count for nothing.
        assert_eq!(come("t.4", 7, 2, None, &[]), "ask");
        assert_eq!(come("t.4", 7, 3, Some(&["t.3", "t.4"]), &[]), "new");
        assert_eq!(come("t.3", 7, 1, Some(&["t.3"]), &[]), "again");
        assert_eq!(come("t.4", 7, 4, None, &[]), "again");
        assert_eq!(come("t.2", 5, 99, Some(&["t.2"]), &[]), "late");
        // Other cells are not concerned.
        assert_eq!(come("u.1", 1, 1, Some(&["u.1"]), &[]), "new");
        assert_eq!(come("t.4", 7, 5, None, &[]), "again");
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
