//! Messages between the cells of a cluster ([`crate::ClusterNode`]).
//!
//! What a cell sends is part of its saved state ([`sieveplate_core::post`]):
//! it leaves only once a save that contains it is acknowledged, so it can
//! never come from a turn that is later lost. It goes to whichever node
//! owns the receiver; that node runs the turns, saves the receiver (which
//! remembers what it has applied), and only then says so. From then on the
//! sender drops the message, at the latest a second later in the bucket
//! too. If the receiver is on the same node, its turn is run before the
//! sender is saved, and one save has both ([`Ahead`]). A node that takes a cell over takes over its unsettled messages and
//! delivers them, again if need be: the receiver knows them. So a message
//! is applied once, whichever machine dies when.
//!
//! Between nodes a batch of messages travels over a [`PeerCarrier`] (the
//! HTTP API's port in `sieve run`). Both ends prove that they can read the
//! cluster's bucket: every node publishes a random key there
//! (`peer/<node>`), and requests to it and its answers carry an HMAC under
//! that key. The payload is not encrypted by this layer:
//! an `https://` address does that (docs/tls.md).

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sieveplate_core::post::stream;
use sieveplate_core::{CellError, Envelope, Port, Post, PostItem, PostKey};
use sieveplate_store::objstore::hmac_sha256;
use sieveplate_store::session::{lease_state, random_id};
use sieveplate_store::{LeaseManager, ObjectStore, PutCond};
use tokio::sync::oneshot;

use crate::cluster::{ClusterNode, PeerService};
use crate::host::Host;
use crate::objtier::cell_id;

/// At most this many messages, and about this many bytes, at a time.
const BATCH: usize = 256;
const BATCH_BYTES: usize = 1 << 20;
/// Pause after a batch that got nowhere: this at first, then doubling.
const RETRY_MIN: Duration = Duration::from_millis(50);
const RETRY_MAX: Duration = Duration::from_secs(2);
/// A message to a cell that has never existed is given up after this long.
const UNKNOWN_GRACE: Duration = Duration::from_secs(60);
/// A caller that waits for a turn mostly saves the cell itself. If it has
/// not after this long, we do.
const CALLER_SAVES: Duration = Duration::from_millis(20);
/// How long the turns of a batch may take before we answer with what has
/// been applied so far.
const TURNS_TAKE: Duration = Duration::from_secs(5);
/// A cell that takes longer than this for its turn holds a save up. It is
/// left alone for a while.
const TOO_SLOW: Duration = Duration::from_millis(1);
const SLOW_FOR: Duration = Duration::from_millis(500);
/// When a settled message leaves the saved state, if nothing else saves the
/// cell before.
const TRIM_AFTER: Duration = Duration::from_secs(1);

/// Takes a sealed batch to another node and brings its sealed answer back.
#[async_trait::async_trait]
pub trait PeerCarrier: Send + Sync {
    /// `url` is what that node gave to [`ClusterNode::serve_peers`]; there,
    /// `body` goes to [`ClusterNode::take_mail`].
    async fn carry(&self, url: &str, body: Vec<u8>) -> Result<Vec<u8>, String>;
}

/// `peer/<node>` in the bucket.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PeerRecord {
    url: String,
    key: String,
}

fn peer_key(node: &str) -> String {
    format!("peer/{node}")
}

/// Messages of one cell for another, in order.
#[derive(Serialize, Deserialize)]
struct Batch {
    v: u8,
    /// The node they are for, and one they come from.
    to_node: String,
    from_node: String,
    vat: String,
    cell: String,
    stream: String,
    birth: u64,
    items: Vec<PostItem>,
}

#[derive(Debug, Serialize, Deserialize)]
enum Answer {
    /// The receiver has saved every message up to this number.
    Through(u64),
    /// The receiver is not on this node (any more).
    NotHere,
    Failed(String),
}

const VERSION: u8 = 1;

fn seal(key: &str, what: &[u8], body: &[u8]) -> Vec<u8> {
    let mut m = what.to_vec();
    m.extend_from_slice(body);
    let mut out = hmac_sha256(key.as_bytes(), &m).to_vec();
    out.extend_from_slice(body);
    out
}

fn open<'a>(key: &str, what: &[u8], sealed: &'a [u8]) -> Option<(&'a [u8], &'a [u8])> {
    let (mac, body) = sealed.split_at_checked(32)?;
    let want = seal(key, what, body);
    // Without an early exit.
    let diff = mac.iter().zip(&want).fold(0u8, |d, (a, b)| d | (a ^ b));
    (diff == 0).then_some((mac, body))
}

const REQUEST: &[u8] = b"sieve-mail-1";
/// The other thing nodes tell each other this way: [`crate::balance`].
pub(crate) const MOVES: &[u8] = b"sieve-moves-1";
/// What whoever runs the nodes has them ask each other.
pub(crate) const ASK: &[u8] = b"sieve-ask-1";

/// What an answer is sealed as: it belongs to one request.
fn answer_to(request_mac: &[u8]) -> Vec<u8> {
    [b"sieve-mail-1-answer", request_mac].concat()
}

/// The saved, unsettled messages of one cell to one receiver.
struct OutBox {
    /// Tells it from an earlier one in the same place.
    uid: u64,
    birth: u64,
    items: VecDeque<PostItem>,
    settled: u64,
    /// Being delivered, or waiting for its next try.
    busy: bool,
    tries: u32,
    /// The receiver's owner, as far as we know.
    owner: Option<String>,
    /// Since when nobody has heard of the receiver.
    unknown_since: Option<Instant>,
}

/// A cell and its receiver, or a cell and a message.
type Key = (String, String);

#[derive(Default)]
struct Boxes {
    by_cell: HashMap<String, HashMap<String, OutBox>>,
    ready: Vec<Key>,
    later: BinaryHeap<Reverse<(Instant, Key)>>,
    last_uid: u64,
}

impl Boxes {
    fn get(&mut self, k: &Key) -> Option<&mut OutBox> {
        self.by_cell.get_mut(&k.0)?.get_mut(&k.1)
    }
}

/// Messages passed on to cells of this node before the save that has their
/// senders, so that the same save can have the receivers too. While this is
/// held, the receivers stay on this node.
#[derive(Default)]
pub(crate) struct Ahead {
    /// By sender and receiver.
    passed: HashMap<Key, Passed>,
    /// The receivers, and what keeps them here.
    held: HashMap<String, tokio::sync::OwnedRwLockReadGuard<()>>,
}

struct Passed {
    target: String,
    stream: String,
    birth: u64,
    last: u64,
    /// The save has the receiver up to here.
    settled: u64,
}

impl Ahead {
    /// How far the receivers of `id`'s messages are in the same save.
    pub fn settled<'a>(&'a self, id: &'a str) -> impl Fn(&str) -> u64 + 'a {
        move |to| self.passed.get(&k_of(id, to)).map_or(0, |p| p.settled)
    }
}

/// One node's part in it.
pub(crate) struct Mail {
    me: String,
    host: Arc<Host>,
    bucket: Arc<dyn ObjectStore>,
    leases: Arc<LeaseManager>,
    node: OnceLock<Weak<ClusterNode>>,
    carrier: OnceLock<(String, Arc<dyn PeerCarrier>)>,
    service: OnceLock<Arc<dyn PeerService>>,
    boxes: Mutex<Boxes>,
    /// Cells with something that is not saved yet, and when we save them.
    unsaved: Mutex<HashMap<String, Instant>>,
    peers: Mutex<HashMap<String, PeerRecord>>,
    /// Batches a vat here is at, by their last message (cell id and key).
    reading: Mutex<HashMap<Key, Vec<oneshot::Sender<()>>>>,
    /// Cells that a batch being put together will save.
    joining: Mutex<HashSet<String>>,
    /// Cells whose turns took too long to run ahead of a save, until when.
    slow: Mutex<HashMap<String, Instant>>,
    bell: tokio::sync::Notify,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(f)
        .await
        .unwrap_or_else(|e| Err(e.to_string()))
}

impl Mail {
    pub fn new(
        host: Arc<Host>,
        bucket: Arc<dyn ObjectStore>,
        leases: Arc<LeaseManager>,
    ) -> Arc<Self> {
        let me = Arc::new(Self {
            me: host.host.clone(),
            bucket,
            leases,
            node: OnceLock::new(),
            carrier: OnceLock::new(),
            service: OnceLock::new(),
            boxes: Mutex::default(),
            unsaved: Mutex::default(),
            peers: Mutex::default(),
            reading: Mutex::default(),
            joining: Mutex::default(),
            slow: Mutex::default(),
            bell: tokio::sync::Notify::new(),
            host,
        });
        me.host.relay.set_mail(&me);
        me
    }

    /// Start delivering for `node`; `None` if that has been done.
    pub fn start(self: &Arc<Self>, node: &Arc<ClusterNode>) -> Option<tokio::task::AbortHandle> {
        self.node.set(Arc::downgrade(node)).ok()?;
        let me = Arc::downgrade(self);
        Some(tokio::spawn(Self::run(me)).abort_handle())
    }

    /// The dispatcher: hands out what is due, and sleeps until more is.
    async fn run(me: Weak<Self>) {
        loop {
            let Some(mail) = me.upgrade() else { return };
            let Some(node) = mail.node.get().and_then(Weak::upgrade) else {
                return;
            };
            let now = Instant::now();
            let mut wake = now + Duration::from_secs(1);
            let due = {
                let mut b = lock(&mail.boxes);
                let mut due = std::mem::take(&mut b.ready);
                while let Some(Reverse((t, _))) = b.later.peek() {
                    if *t > now {
                        wake = wake.min(*t);
                        break;
                    }
                    if let Some(Reverse((_, k))) = b.later.pop() {
                        due.push(k);
                    }
                }
                due
            };
            for k in due {
                let mail = mail.clone();
                tokio::spawn(async move { mail.deliver_some(k).await });
            }
            let to_save: Vec<String> = {
                let mut u = lock(&mail.unsaved);
                let ids: Vec<String> = u
                    .iter()
                    .filter(|(_, t)| **t <= now)
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in &ids {
                    u.remove(id);
                }
                wake = u.values().fold(wake, |w, t| w.min(*t));
                ids
            };
            for id in to_save {
                let node = node.clone();
                tokio::spawn(async move { node.save_quietly(&id).await });
            }
            // The node is not kept alive while we sleep (it ends this task).
            drop(node);
            tokio::select! {
                _ = mail.bell.notified() => {}
                _ = tokio::time::sleep_until(wake.into()) => {}
            }
        }
    }

    // ---- what the vats, the saver and the node tell us ----

    /// A turn of a cell here has to be saved (see
    /// [`sieveplate_core::OutboxRelay::posted`]).
    pub fn posted(&self, vat: &str, cell: &str, awaited: bool) {
        let id = cell_id(vat, cell);
        let wait = if awaited || lock(&self.joining).contains(&id) {
            CALLER_SAVES
        } else {
            Duration::ZERO
        };
        self.save_within(id, wait);
    }

    pub fn save_within(&self, id: String, wait: Duration) {
        let at = Instant::now() + wait;
        let sooner = {
            let mut u = lock(&self.unsaved);
            let known = u.get(&id).copied();
            if known.is_none_or(|t| at < t) {
                u.insert(id, at);
            }
            known.is_none_or(|t| at < t)
        };
        if sooner {
            self.bell.notify_one();
        }
    }

    /// A vat is through with a message from another cell.
    pub fn read(&self, vat: &str, cell: &str, key: &str) {
        let mut r = lock(&self.reading);
        if !r.is_empty() {
            for w in r
                .remove(&(cell_id(vat, cell), key.to_string()))
                .into_iter()
                .flatten()
            {
                let _ = w.send(());
            }
        }
    }

    /// The cell is about to be exported: whatever it did up to here will be
    /// in that save.
    pub fn exporting(&self, id: &str) {
        lock(&self.unsaved).remove(id);
    }

    /// A save of the cell that contains `post` is acknowledged, or the cell
    /// was just taken over with it: these messages may leave, but those up
    /// to number `settled(receiver)`, which the receiver has saved already.
    pub fn saved(&self, id: &str, post: &Post, settled: impl Fn(&str) -> u64) {
        for to in post.out.keys() {
            let through = settled(to);
            if through > 0 {
                self.settle(id, post.birth, to, through);
            }
        }
        let mut b = lock(&self.boxes);
        let b = &mut *b;
        if post.out.is_empty() {
            b.by_cell.remove(id);
            return;
        }
        let of_cell = b.by_cell.entry(id.to_string()).or_default();
        of_cell.retain(|to, x| x.birth == post.birth && post.out.contains_key(to));
        let mut any = false;
        for (to, items) in &post.out {
            b.last_uid += 1;
            let x = of_cell.entry(to.clone()).or_insert_with(|| OutBox {
                uid: b.last_uid,
                birth: post.birth,
                items: VecDeque::new(),
                settled: 0,
                busy: false,
                tries: 0,
                owner: None,
                unknown_since: None,
            });
            x.settled = x.settled.max(settled(to));
            x.items = items
                .iter()
                .filter(|i| i.seq > x.settled)
                .cloned()
                .collect();
            if !x.busy && !x.items.is_empty() {
                x.busy = true;
                any = true;
                b.ready.push((id.to_string(), to.clone()));
            }
        }
        if any {
            self.bell.notify_one();
        }
    }

    /// The cell is no longer ours: its next owner sees to its messages.
    pub fn forget(&self, id: &str) {
        lock(&self.boxes).by_cell.remove(id);
        lock(&self.unsaved).remove(id);
    }

    /// Unsettled messages this node is to deliver.
    pub fn pending(&self) -> usize {
        let b = lock(&self.boxes);
        let all = b.by_cell.values().flat_map(HashMap::values);
        all.map(|x| x.items.len()).sum()
    }

    // ---- sending ----

    /// The receiver has saved these: they leave the sender's post.
    fn settle(&self, id: &str, birth: u64, to: &str, through: u64) {
        if let Some((vat, name)) = id.split_once('/') {
            if let Ok(v) = self.host.vat_handle(vat) {
                v.settle_post(name, birth, to, through);
                self.save_within(id.to_string(), TRIM_AFTER);
            }
        }
    }

    /// Pass on what these cells send to cells here, before they are saved.
    /// `sent` is what the save being put together has of them; it goes to
    /// the end or takes this whole node with it. Returns the cells that are
    /// through with something new by `deadline`, for that same save.
    pub async fn pass_on(
        &self,
        ahead: &mut Ahead,
        sent: impl Iterator<Item = (&str, Arc<Post>)>,
        deadline: Instant,
    ) -> Vec<(String, String)> {
        let Some(node) = self.node.get().and_then(Weak::upgrade) else {
            return Vec::new();
        };
        let mut waits = Vec::new();
        for (id, post) in sent {
            for (to, items) in &post.out {
                let k = k_of(id, to);
                let known = ahead.passed.get(&k).map(|p| p.last);
                let from = match known {
                    Some(last) => last,
                    // Earlier ones that are on their way go first.
                    None => match lock(&self.boxes).get(&k) {
                        Some(x) if x.busy || !x.items.is_empty() => continue,
                        Some(x) if x.birth == post.birth => x.settled,
                        _ => 0,
                    },
                };
                let new: Vec<&PostItem> = items.iter().filter(|i| i.seq > from).collect();
                let bytes: usize = new.iter().map(|i| i.env.payload.len()).sum();
                let (Some(first), Some(last)) = (new.first(), new.last()) else {
                    continue;
                };
                if new.len() > BATCH || bytes > BATCH_BYTES || Instant::now() >= deadline {
                    continue;
                }
                let (vat, cell) = (first.env.to.vat.as_str(), first.env.to.cell.as_str());
                let target = cell_id(vat, cell);
                if lock(&self.slow)
                    .get(&target)
                    .is_some_and(|t| *t > Instant::now())
                {
                    continue;
                }
                if !ahead.held.contains_key(&target) {
                    // (Never wait here: whoever has the lock may be waiting
                    // for a save.)
                    let Ok(held) = node.cell_lock(&target).try_read_owned() else {
                        continue;
                    };
                    if !node.serves(vat, cell) {
                        continue;
                    }
                    ahead.held.insert(target.clone(), held);
                }
                let Some((from_vat, from_cell)) = id.split_once('/') else {
                    continue;
                };
                let host = to.split('/').next().unwrap_or_default();
                let stream = stream(from_vat, from_cell, host);
                lock(&self.joining).insert(target.clone());
                let mut prev = known.unwrap_or(0);
                let mut wait = None;
                for i in &new {
                    let key = PostKey {
                        birth: post.birth,
                        seq: i.seq,
                        prev,
                        stream: &stream,
                    }
                    .encode();
                    prev = i.seq;
                    if i.seq == last.seq {
                        let (tx, rx) = oneshot::channel();
                        let w = (target.clone(), key.clone());
                        lock(&self.reading).entry(w.clone()).or_default().push(tx);
                        wait = Some((w, rx));
                    }
                    let given = self
                        .host
                        .fabric
                        .deliver(Post::localized(&i.env, &self.me, key));
                    let given = tokio::time::timeout_at(deadline.into(), given).await;
                    if !matches!(given, Ok(Ok(()))) {
                        // The rest goes the usual way.
                        if let Some((w, rx)) = wait.take() {
                            drop(rx);
                            self.stop_reading(&w);
                        }
                        break;
                    }
                }
                ahead.passed.insert(
                    k,
                    Passed {
                        target: target.clone(),
                        stream,
                        birth: post.birth,
                        last: last.seq,
                        settled: 0,
                    },
                );
                if let Some((w, rx)) = wait {
                    waits.push((w, rx, (vat.to_string(), cell.to_string())));
                }
            }
        }
        let since = Instant::now();
        let mut done = Vec::new();
        for (k, rx, cell) in waits {
            if let Ok(Ok(())) = tokio::time::timeout_at(deadline.into(), rx).await {
                if !done.contains(&cell) {
                    done.push(cell);
                }
                continue;
            }
            self.stop_reading(&k);
            if since.elapsed() >= TOO_SLOW {
                let mut slow = lock(&self.slow);
                if slow.len() > 1000 {
                    slow.retain(|_, t| *t > Instant::now());
                }
                slow.insert(k.0, Instant::now() + SLOW_FOR);
            }
        }
        done
    }

    /// The save is put together: `saved` tells what it has of a cell.
    pub fn passed(&self, ahead: &mut Ahead, saved: impl Fn(&str) -> Option<Arc<Post>>) {
        let mut joining = lock(&self.joining);
        for p in ahead.passed.values_mut() {
            joining.remove(&p.target);
            p.settled = saved(&p.target)
                .and_then(|post| post.seen.get(&p.stream).copied())
                .filter(|s| s.birth == p.birth)
                .map_or(0, |s| s.last);
        }
    }

    async fn deliver_some(self: Arc<Self>, k: Key) {
        let (id, to) = &k;
        let (uid, birth, items, owner) = {
            let mut b = lock(&self.boxes);
            let Some(x) = b.get(&k) else { return };
            let mut bytes = 0;
            let items: Vec<PostItem> = x
                .items
                .iter()
                .take(BATCH)
                .take_while(|i| {
                    let fits = bytes == 0 || bytes + i.env.payload.len() <= BATCH_BYTES;
                    bytes += i.env.payload.len() + 100;
                    fits
                })
                .cloned()
                .collect();
            if items.is_empty() {
                x.busy = false;
                return;
            }
            (x.uid, x.birth, items, x.owner.clone())
        };
        let first = items[0].seq;
        let (res, owner) = self.dispatch(id, to, birth, items, owner).await;
        let through = match &res {
            Ok(n) => *n,
            Err(_) => 0,
        };
        if through >= first {
            self.settle(id, birth, to, through);
        }
        let mut b = lock(&self.boxes);
        let Some(x) = b.get(&k).filter(|x| x.uid == uid) else {
            return;
        };
        x.owner = owner;
        if through >= first {
            x.settled = x.settled.max(through);
            while x.items.front().is_some_and(|i| i.seq <= through) {
                x.items.pop_front();
            }
            x.tries = 0;
            x.unknown_since = None;
            if x.items.is_empty() {
                x.busy = false;
                return;
            }
            b.ready.push(k);
        } else {
            if let Err(e) = &res {
                tracing::debug!(from = %id, %to, error = %e, "cluster: message not delivered yet");
            }
            let wait = RETRY_MIN
                .saturating_mul(1 << x.tries.min(10))
                .min(RETRY_MAX);
            x.tries += 1;
            b.later.push(Reverse((Instant::now() + wait, k)));
        }
        self.bell.notify_one();
    }

    /// Get a batch to its receiver, wherever that is. Returns how far the
    /// receiver has got, and which other node has it (if that is known).
    async fn dispatch(
        &self,
        id: &str,
        to: &str,
        birth: u64,
        items: Vec<PostItem>,
        owner: Option<String>,
    ) -> (Result<u64, String>, Option<String>) {
        let Some(node) = self.node.get().and_then(Weak::upgrade) else {
            return (Err("node gone".into()), None);
        };
        let (mut port, last) = match (items.first(), items.last()) {
            (Some(i), Some(l)) => (i.env.to.clone(), l.seq),
            _ => return (Err("empty batch".into()), None),
        };
        // (No host: a cell of the cluster, or of the node its sender is on.)
        let host = to.split('/').next().unwrap_or_default();
        if host.is_empty() {
            port = Port::new(&self.me, port.vat.as_str(), port.cell.as_str());
        }
        let Some((from_vat, from_cell)) = id.split_once('/') else {
            return (Err(format!("no cell id: {id}")), None);
        };
        let mut batch = Batch {
            v: VERSION,
            to_node: self.me.clone(),
            from_node: self.me.clone(),
            vat: port.vat.to_string(),
            cell: port.cell.to_string(),
            stream: stream(from_vat, from_cell, host),
            birth,
            items,
        };
        if node.serves(&port.vat, &port.cell) {
            return match self.take(&node, batch).await {
                Answer::Through(n) => (Ok(n), None),
                a => (Err(format!("{a:?}")), None),
            };
        }
        let target = cell_id(&port.vat, &port.cell);
        let owner = match owner {
            Some(o) => Some(o),
            None => {
                let (leases, t) = (self.leases.clone(), target.clone());
                match blocking(move || leases.owner_or_next(&t).map_err(|e| e.to_string())).await {
                    Ok(o) => o.filter(|o| *o != self.me),
                    Err(e) => return (Err(e), None),
                }
            }
        };
        let Some(owner) = owner else {
            let r = self.no_owner(&k_of(id, to), &target, &port, &batch).await;
            return (r.map(|done| if done { last } else { 0 }), None);
        };
        batch.to_node = owner.clone();
        match self.carry(&owner, &batch).await {
            Ok(Some(Answer::Through(n))) => (Ok(n), Some(owner)),
            Ok(Some(Answer::NotHere)) => (Err(format!("{target} is not on {owner}")), None),
            Ok(Some(Answer::Failed(e))) => (Err(format!("{owner}: {e}")), None),
            // It has given no address. A fabric link will do.
            Ok(None) if self.host.fabric.peers().contains(&owner) => {
                let done = self.over_fabric(&owner, &batch).await;
                (done.map(|()| last), None)
            }
            Ok(None) => {
                let e = format!("node {owner} has given no address for messages");
                (Err(e), None)
            }
            Err(e) => (Err(format!("{owner}: {e}")), None),
        }
    }

    /// No node has the receiver: it is being taken over, or it is no cell
    /// of the cluster. `true`: the batch is done with.
    async fn no_owner(
        &self,
        k: &Key,
        target: &str,
        port: &Port,
        batch: &Batch,
    ) -> Result<bool, String> {
        let (bucket, t) = (self.bucket.clone(), target.to_string());
        let lease =
            blocking(move || lease_state(bucket.as_ref(), &t).map_err(|e| e.to_string())).await?;
        if lease.is_some() {
            return Err(format!("nobody has {target} right now"));
        }
        if port.host != self.me && self.host.fabric.peers().iter().any(|p| *p == *port.host) {
            return self.over_fabric(&port.host, batch).await.map(|()| true);
        }
        let status = self.host.cells_status().await;
        if status
            .iter()
            .any(|c| port.vat == c.vat && port.cell == c.name)
        {
            // A cell of this very host, like the web search add-on's.
            return self.over_fabric(&self.me, batch).await.map(|()| true);
        }
        let since = match lock(&self.boxes).get(k) {
            Some(x) => *x.unknown_since.get_or_insert_with(Instant::now),
            None => return Err("cell gone".into()),
        };
        if since.elapsed() < UNKNOWN_GRACE {
            return Err(format!("there is no cell {target}"));
        }
        self.host.metrics.count("outbox_undeliverable");
        tracing::warn!(from = %k.0, to = %target, messages = batch.items.len(), "messages given up: there is no such cell");
        Ok(true)
    }

    /// To a host outside the cluster, or a cell outside it: done with once
    /// the link or the mailbox has taken them.
    async fn over_fabric(&self, host: &str, batch: &Batch) -> Result<(), String> {
        for i in &batch.items {
            let key = PostKey {
                birth: batch.birth,
                seq: i.seq,
                prev: 0,
                stream: &batch.stream,
            };
            let mut env = Post::localized(&i.env, &self.me, key.encode());
            env.to = Port::new(host, i.env.to.vat.as_str(), i.env.to.cell.as_str());
            self.host
                .fabric
                .deliver(env)
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// Hand a batch to another node. `None`: that node has no address.
    async fn carry(&self, node: &str, batch: &Batch) -> Result<Option<Answer>, String> {
        let body = bincode::serialize(batch).map_err(|e| e.to_string())?;
        let Some(answer) = self.exchange(node, REQUEST, &body).await? else {
            return Ok(None);
        };
        bincode::deserialize(&answer)
            .map(Some)
            .map_err(|e| e.to_string())
    }

    /// Send `body`, sealed as `what`, to another node; its answer. `None`:
    /// that node has no address.
    pub async fn exchange(
        &self,
        node: &str,
        what: &[u8],
        body: &[u8],
    ) -> Result<Option<Vec<u8>>, String> {
        let Some((_, carrier)) = self.carrier.get() else {
            return Ok(None);
        };
        let known = lock(&self.peers).get(node).cloned();
        let peer = match known {
            Some(p) => p,
            None => {
                let (bucket, k) = (self.bucket.clone(), peer_key(node));
                let Some((b, _)) =
                    blocking(move || bucket.get(&k).map_err(|e| e.to_string())).await?
                else {
                    return Ok(None);
                };
                let p: PeerRecord = serde_json::from_slice(&b).map_err(|e| e.to_string())?;
                lock(&self.peers).insert(node.to_string(), p.clone());
                p
            }
        };
        let request = seal(&peer.key, what, body);
        let what = answer_to(&request[..32]);
        let answer = async {
            let sealed = carrier.carry(&peer.url, request).await?;
            let (_, body) = open(&peer.key, &what, &sealed).ok_or("answer with a wrong seal")?;
            Ok(body.to_vec())
        }
        .await;
        if answer.is_err() {
            // It may have come back elsewhere, with a new key.
            lock(&self.peers).remove(node);
        }
        answer.map(Some)
    }

    // ---- receiving ----

    pub fn answer_with(&self, service: Arc<dyn PeerService>) {
        let _ = self.service.set(service);
    }

    /// Publish where this node takes messages, under a new key.
    pub async fn serve_peers(
        &self,
        url: &str,
        carrier: Arc<dyn PeerCarrier>,
    ) -> Result<(), CellError> {
        let rec = PeerRecord {
            url: url.to_string(),
            key: random_id(),
        };
        let b = serde_json::to_vec(&rec).map_err(|e| CellError::Store(e.to_string()))?;
        let key = rec.key;
        if self.carrier.set((key, carrier)).is_err() {
            return Err(CellError::Other("already serving peers".into()));
        }
        let (bucket, k) = (self.bucket.clone(), peer_key(&self.me));
        blocking(move || {
            bucket
                .put(&k, &b, PutCond::None)
                .map(|_| ())
                .map_err(|e| e.to_string())
        })
        .await
        .map_err(CellError::Store)
    }

    /// A sealed batch from another node; `None` if it is not one for us.
    pub async fn take_sealed(&self, node: &Arc<ClusterNode>, sealed: &[u8]) -> Option<Vec<u8>> {
        let (key, _) = self.carrier.get()?;
        if let Some((mac, body)) = open(key, MOVES, sealed) {
            let answer = node.answer_ask(body).await?;
            return Some(seal(key, &answer_to(mac), &answer));
        }
        if let Some((mac, body)) = open(key, ASK, sealed) {
            let answer = self.service.get()?.answer(body).await;
            return Some(seal(key, &answer_to(mac), &answer));
        }
        let (mac, body) = open(key, REQUEST, sealed)?;
        let batch: Batch = bincode::deserialize(body).ok()?;
        let answer = if batch.v != VERSION || batch.to_node != self.me {
            Answer::NotHere
        } else {
            self.take(node, batch).await
        };
        let body = bincode::serialize(&answer).ok()?;
        Some(seal(key, &answer_to(mac), &body))
    }

    /// Drop who no longer waits for a message to be read.
    fn stop_reading(&self, k: &Key) {
        let mut r = lock(&self.reading);
        if let Some(v) = r.get_mut(k) {
            v.retain(|tx| !tx.is_closed());
            if v.is_empty() {
                r.remove(k);
            }
        }
    }

    /// Run a batch on a cell of ours and save the cell.
    async fn take(&self, node: &ClusterNode, batch: Batch) -> Answer {
        let (vat, cell) = (&*batch.vat, &*batch.cell);
        let Some(first) = batch.items.first().map(|i| i.seq) else {
            return Answer::Through(0);
        };
        let id = cell_id(vat, cell);
        let shared = node.cell_lock(&id).read_owned().await;
        let Some(inc) = node
            .incarnation(vat, cell)
            .filter(|_| node.serves(vat, cell))
        else {
            return Answer::NotHere;
        };
        let mut prev = 0;
        let mut done = None;
        for (n, i) in batch.items.iter().enumerate() {
            let key = PostKey {
                birth: batch.birth,
                seq: i.seq,
                prev,
                stream: &batch.stream,
            }
            .encode();
            prev = i.seq;
            if n + 1 == batch.items.len() {
                let (tx, rx) = oneshot::channel();
                let k = (id.clone(), key.clone());
                lock(&self.reading).entry(k.clone()).or_default().push(tx);
                done = Some((k, rx));
            }
            let env: Envelope = Post::localized(&i.env, &self.me, key);
            if self.host.fabric.deliver(env).await.is_err() {
                // Its mailbox is overloaded; the rest comes again.
                if let Some((k, rx)) = done.take() {
                    drop(rx);
                    self.stop_reading(&k);
                }
                break;
            }
        }
        // Until the vat is through with the last one. (A cell that takes
        // longer than this has at least got somewhere.)
        if let Some((k, rx)) = done {
            if tokio::time::timeout(TURNS_TAKE, rx).await.is_err() {
                self.stop_reading(&k);
            }
        }
        match node.save_turn(shared, vat, cell, &id, inc).await {
            // What counts is what the save says.
            Ok(post) => match post.seen.get(&batch.stream) {
                Some(s) if s.birth == batch.birth && s.last >= first => Answer::Through(s.last),
                Some(s) if s.birth > batch.birth => Answer::Through(prev),
                _ => Answer::Failed(format!("{id} has applied none of them yet")),
            },
            Err(e) => Answer::Failed(e.to_string()),
        }
    }
}

fn k_of(id: &str, to: &str) -> Key {
    (id.to_string(), to.to_string())
}

/// What follows a cell's export in its saved form: its post, and the node
/// that saved it. Builds without posts read the export and ignore the rest.
#[derive(Serialize, Deserialize)]
pub(crate) struct Trailer {
    pub host: String,
    pub post: Post,
}

const TRAILER: &[u8; 8] = b"SVPOST01";

impl Trailer {
    pub fn append(&self, export: &mut Vec<u8>) -> Result<(), CellError> {
        let b = bincode::serialize(self).map_err(|e| CellError::Store(e.to_string()))?;
        export.extend_from_slice(&b);
        export.extend_from_slice(&(b.len() as u32).to_le_bytes());
        export.extend_from_slice(TRAILER);
        Ok(())
    }

    pub fn read(saved: &[u8]) -> Option<Self> {
        let rest = saved.strip_suffix(TRAILER)?;
        let (rest, len) = rest.split_last_chunk::<4>()?;
        let at = rest.len().checked_sub(u32::from_le_bytes(*len) as usize)?;
        bincode::deserialize(&rest[at..]).ok()
    }
}

/// The hosts among `caps`' targets that are nodes of this cluster: `saver`
/// (who saved the cell), and any that has left its mark in the bucket.
/// Blocking bucket reads, for hosts not known otherwise.
pub(crate) fn cluster_hosts(
    bucket: &dyn ObjectStore,
    hosts: HashSet<String>,
    saver: Option<&str>,
) -> HashSet<String> {
    let known = |h: &String| {
        saver == Some(h.as_str())
            || [peer_key(h), format!("api/{h}"), format!("alive/{h}")]
                .iter()
                .any(|k| matches!(bucket.get(k), Ok(Some(_))))
    };
    hosts.into_iter().filter(known).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trailer_follows_an_export_unseen() {
        #[derive(Serialize, Deserialize, PartialEq, Debug)]
        struct Old(String, u64);
        let mut b = bincode::serialize(&Old("x".into(), 7)).unwrap();
        assert!(Trailer::read(&b).is_none());
        let t = Trailer {
            host: "n1".into(),
            post: Post::new(5),
        };
        t.append(&mut b).unwrap();
        assert_eq!(
            bincode::deserialize::<Old>(&b).unwrap(),
            Old("x".into(), 7),
            "a build that knows no trailer"
        );
        let got = Trailer::read(&b).unwrap();
        assert_eq!((got.host.as_str(), got.post.birth), ("n1", 5));
    }

    #[test]
    fn a_seal_binds_key_purpose_and_body() {
        let s = seal("k", REQUEST, b"body");
        assert_eq!(open("k", REQUEST, &s).unwrap().1, b"body");
        assert!(open("other", REQUEST, &s).is_none());
        assert!(open("k", &answer_to(&s[..32]), &s).is_none());
        let mut bad = s.clone();
        *bad.last_mut().unwrap() ^= 1;
        assert!(open("k", REQUEST, &bad).is_none());
        assert!(open("k", REQUEST, &s[..20]).is_none());
    }
}
