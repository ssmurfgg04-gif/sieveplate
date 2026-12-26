//! Sharing cells out evenly between the nodes of a cluster.
//!
//! A node that has fewer cells than its share asks the one with the most for
//! some; nobody pushes. So a node that joins fills up by itself, and one
//! that only gives needs no idea of who is out there. A cell moves from a
//! node above the average to one below it, and neither passes the average
//! on the way: the moves come to an end, and cells do not go back and forth.
//!
//! How a move goes, for a few cells at a time:
//!
//! 1. The taker asks for some; the giver names the cells it would part with.
//! 2. The taker gets ready: from here on it lets callers for them wait. Then
//!    it says "go ahead".
//! 3. The giver lets calls under way finish and be saved, writes the cell's
//!    last checkpoint (its undelivered messages are in it), stops serving it,
//!    releases its lease with a note of who comes next, and answers. From the
//!    moment it stops, it sends callers to the taker.
//! 4. The taker claims the lease and starts from that checkpoint.
//!
//! The lease alone decides who may serve, as in every other change of
//! owner; the two messages only make it quick. Whoever dies at whatever
//! point: before the release the cell is the giver's (and goes the way of
//! all of its cells if that is who died), afterwards it is free, and the
//! giver takes it back if nobody has claimed it after a while.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::cluster::{lock, takeover_rank, ClusterNode};

/// Most cells under way between two nodes at a time. Each of them answers
/// late for as long as its own move takes, not for the whole batch.
const BATCH: usize = 16;
/// A cell whose calls do not come to an end within this stays where it is.
const DRAIN: Duration = Duration::from_secs(2);
/// How long a caller is kept waiting for a cell that is on its way here.
const ARRIVAL: Duration = Duration::from_secs(4);
/// Longest pause after moves that failed.
const MAX_PAUSE: Duration = Duration::from_secs(600);

/// Moves of this node since it started.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct MoveStats {
    /// Cells taken over from a node that had more.
    pub received: u64,
    /// Cells given to a node that had fewer.
    pub given: u64,
}

/// One node's part in it.
#[derive(Default)]
pub(crate) struct Moves {
    /// Takes part. (Only then does it say how many cells it has.)
    on: AtomicBool,
    /// Leaving: takes and gives nothing more.
    closing: AtomicBool,
    /// Cells this node gave away, to whom, and when.
    given: Mutex<HashMap<String, (String, Instant)>>,
    /// Cells on their way here. Whoever holds one of them in here holds its
    /// cell lock as well.
    incoming: Mutex<HashSet<String>>,
    /// Cells that are to stay for now, and how many reasons there are.
    held: Mutex<HashMap<String, usize>>,
    /// Held while cells are given away: one taker at a time.
    giving: tokio::sync::Mutex<()>,
    /// No node is asked before then, and how long the next pause will be.
    pause: Mutex<(Option<Instant>, Duration)>,
    /// Nodes that have asked for cells, and how many they had then. Such a
    /// node may be too new to be found in the bucket's records.
    heard: Mutex<HashMap<String, (u64, Instant)>>,
    /// Nodes that did not answer, and until when they are left alone.
    avoid: Mutex<HashMap<String, Instant>>,
    received: AtomicU64,
    given_n: AtomicU64,
}

/// What a taker asks of a giver.
#[derive(Debug, Serialize, Deserialize)]
struct Ask {
    v: u8,
    /// The giver, and the taker.
    to_node: String,
    from_node: String,
    scope: String,
    /// Cells the taker has, and how many the giver is to keep.
    have: u64,
    keep: u64,
    /// How many cells the taker thinks every node has: it may know of nodes
    /// that the giver has not heard from yet.
    counts: Vec<(String, u64)>,
    what: What,
}

#[derive(Debug, Serialize, Deserialize)]
enum What {
    /// Which cells can I have? (At most this many.)
    Offer(u32),
    /// Give me these.
    Give(Vec<String>),
    /// I could not start these: take them back.
    Back(Vec<String>),
}

/// The giver's answer: cells it has now, and the ones offered or given.
#[derive(Debug, Serialize, Deserialize)]
struct Told {
    cells: u64,
    ids: Vec<String>,
}

const VERSION: u8 = 1;

/// What everybody can count on having: the total, shared out, rounded down.
fn share(others: &[(String, u64)], own: u64) -> u64 {
    let total: u64 = others.iter().map(|(_, n)| n).sum::<u64>() + own;
    total / (others.len() as u64 + 1)
}

/// Whom a node with `own` cells should ask, for how many, and how many that
/// one is to keep. A node below its share fills up to it. One that has just
/// its share takes one more from a node that is two ahead, so that what does
/// not divide evenly does not pile up either.
fn wish(others: &[(String, u64)], own: u64) -> Option<(&str, u64, u64)> {
    let (from, most) = others.iter().max_by_key(|(_, n)| *n)?;
    let floor = share(others, own);
    if own < floor && *most > floor {
        Some((from, (floor - own).min(most - floor), floor))
    } else if own == floor && *most >= floor + 2 {
        Some((from, 1, floor + 1))
    } else {
        None
    }
}

impl Moves {
    pub fn is_on(&self) -> bool {
        self.on.load(Ordering::Relaxed)
    }

    pub fn close(&self) {
        self.closing.store(true, Ordering::SeqCst);
    }

    fn is_closing(&self) -> bool {
        self.closing.load(Ordering::SeqCst)
    }

    /// Whom this node gave the cell to, if that was a moment ago.
    pub fn given_to(&self, id: &str, within: Duration) -> Option<String> {
        let mut g = lock(&self.given);
        match g.get(id) {
            Some((to, at)) if at.elapsed() < within => Some(to.clone()),
            Some(_) => {
                g.remove(id);
                None
            }
            None => None,
        }
    }

    pub fn is_incoming(&self, id: &str) -> bool {
        let i = lock(&self.incoming);
        !i.is_empty() && i.contains(id)
    }

    /// (Under the cell's lock, shared: a move in progress has it alone.)
    pub fn hold(&self, id: &str) {
        *lock(&self.held).entry(id.to_string()).or_default() += 1;
    }

    pub fn let_go(&self, id: &str) {
        let mut h = lock(&self.held);
        if let Some(n) = h.get_mut(id) {
            *n -= 1;
            if *n == 0 {
                h.remove(id);
            }
        }
    }

    fn is_held(&self, id: &str) -> bool {
        lock(&self.held).contains_key(id)
    }

    /// The cell is this node's (again).
    pub fn arrived(&self, id: &str) {
        lock(&self.given).remove(id);
    }

    fn stats(&self) -> MoveStats {
        MoveStats {
            received: self.received.load(Ordering::Relaxed),
            given: self.given_n.load(Ordering::Relaxed),
        }
    }

    fn worked(&self) {
        *lock(&self.pause) = (None, Duration::ZERO);
    }

    /// Something went wrong: ask nobody for a while, longer each time.
    fn failed(&self, at_least: Duration) -> Duration {
        let mut p = lock(&self.pause);
        let wait = (p.1 * 2).clamp(at_least, MAX_PAUSE);
        *p = (Some(Instant::now() + wait), wait);
        wait
    }

    /// Most cells to ask for: one, to try it, after moves that failed.
    fn batch(&self) -> usize {
        if lock(&self.pause).0.is_some() {
            1
        } else {
            BATCH
        }
    }

    fn pausing(&self) -> bool {
        lock(&self.pause).0.is_some_and(|t| Instant::now() < t)
    }
}

impl ClusterNode {
    /// Take a fair share of the cluster's cells (those whose id starts with
    /// `scope`), now and whenever the shares change, and give cells to nodes
    /// that have fewer. Runs until the node crashes, leaves or is dropped.
    /// It needs [`ClusterNode::serve_peers`] and
    /// [`ClusterNode::start_failover`] on every node that is to take part.
    ///
    /// What is shared out evenly is the number of cells, not the work they
    /// do. A cell moves in good order: calls under way finish first, callers
    /// that come meanwhile wait or are sent on, nothing acknowledged is
    /// lost, and messages between cells still arrive once.
    pub fn start_balancing(self: &Arc<Self>, scope: &str) -> tokio::task::JoinHandle<()> {
        self.moves.on.store(true, Ordering::Relaxed);
        self.tell_cell_count();
        let me = Arc::downgrade(self);
        let scope = scope.to_string();
        let idle = (self.ttl / 10).clamp(Duration::from_millis(50), Duration::from_secs(1));
        tokio::spawn(async move {
            loop {
                let Some(node) = me.upgrade() else { break };
                if node.is_dead() || node.moves.is_closing() {
                    break;
                }
                let moved = node.balance_once(&scope).await;
                drop(node);
                if moved == 0 {
                    tokio::time::sleep(idle).await;
                }
            }
        })
    }

    /// Cells moved here and away to even out the load, since start.
    pub fn move_stats(&self) -> MoveStats {
        self.moves.stats()
    }

    pub(crate) fn tell_cell_count(&self) {
        if self.moves.is_on() {
            self.session().set_cell_count(self.owned_count());
        }
    }

    /// The other nodes, and how many cells each has, as far as we know.
    fn cell_counts(&self) -> Vec<(String, u64)> {
        let mut v = self.session().directory().cell_counts();
        let mut heard = lock(&self.moves.heard);
        heard.retain(|_, (_, at)| at.elapsed() < self.ttl * 2);
        for (n, (cells, _)) in heard.iter() {
            if !v.iter().any(|(o, _)| o == n) {
                v.push((n.clone(), *cells));
            }
        }
        v
    }

    fn note_count(&self, node: &str, cells: u64) {
        self.session().directory().note_cell_count(node, cells);
        lock(&self.moves.heard).insert(node.to_string(), (cells, Instant::now()));
    }

    /// One round of asking: at most one batch from one node. Returns how
    /// many cells came.
    async fn balance_once(self: &Arc<Self>, scope: &str) -> usize {
        // While a node's cells are being taken over nobody's count is right.
        if self.moves.pausing() || !self.is_calm() || !self.session().is_open() {
            return 0;
        }
        let own = self.owned_count() as u64;
        let counts = self.cell_counts();
        let Some((_, want, keep)) = wish(&counts, own) else {
            return 0;
        };
        let from = {
            let mut avoid = lock(&self.moves.avoid);
            avoid.retain(|_, t| *t > Instant::now());
            // The one with the most that also answers.
            let most = counts
                .iter()
                .filter(|(n, cells)| *cells > keep && !avoid.contains_key(n))
                .max_by_key(|(_, cells)| *cells);
            most.map(|(n, _)| n.clone())
        };
        let Some(from) = from else {
            return 0;
        };
        let want = want.min(self.moves.batch() as u64);
        let ask = |what| Ask {
            v: VERSION,
            to_node: from.clone(),
            from_node: self.id.clone(),
            scope: scope.to_string(),
            have: own,
            keep,
            counts: counts.clone(),
            what,
        };
        let offer = match self.ask_node(&ask(What::Offer(want as u32))).await {
            Ok(t) => t,
            Err(e) => {
                tracing::debug!(node = %self.id, giver = %from, error = %e, "cluster: no answer about moving cells");
                lock(&self.moves.avoid).insert(from, Instant::now() + self.ttl * 4);
                return 0;
            }
        };
        self.note_count(&from, offer.cells);
        // From here on callers for these cells wait for them here.
        let mut ready = Vec::new();
        for id in offer.ids.into_iter().take(BATCH) {
            if !id.starts_with(scope) || self.owns(&id) {
                continue;
            }
            let g = self.cell_lock(&id).write_owned();
            if let Ok(g) = tokio::time::timeout(Duration::from_secs(1), g).await {
                lock(&self.moves.incoming).insert(id.clone());
                ready.push((id, g));
            }
        }
        if ready.is_empty() {
            return 0;
        }
        let ids: Vec<String> = ready.iter().map(|(id, _)| id.clone()).collect();
        let told = self.ask_node(&ask(What::Give(ids.clone()))).await;
        let sure = told.is_ok();
        let given: HashSet<String> = match told {
            Ok(t) => {
                self.note_count(&from, t.cells);
                t.ids.into_iter().collect()
            }
            // It may have given them all the same: the leases will tell.
            Err(e) => {
                tracing::debug!(node = %self.id, giver = %from, error = %e, "cluster: no answer from a node giving cells");
                lock(&self.moves.avoid).insert(from.clone(), Instant::now() + self.ttl * 4);
                ids.into_iter().collect()
            }
        };
        let mut js = tokio::task::JoinSet::new();
        for (id, guard) in ready {
            let node = self.clone();
            let take = given.contains(&id);
            js.spawn(async move {
                let got = take && node.adopt_locked(&id).await;
                // (In this order: see `incoming`.)
                lock(&node.moves.incoming).remove(&id);
                drop(guard);
                (id, take, got)
            });
        }
        let mut n = 0;
        let mut back = Vec::new();
        while let Some(r) = js.join_next().await {
            match r {
                Ok((_, _, true)) => n += 1,
                Ok((id, true, false)) => back.push(id),
                _ => {}
            }
        }
        if sure && !back.is_empty() {
            let _ = self.ask_node(&ask(What::Back(back))).await;
        }
        self.moves.received.fetch_add(n as u64, Ordering::Relaxed);
        self.tell_cell_count();
        if sure && n < given.len() {
            // Such as a cell of a kind that this node cannot run. Its giver
            // takes it back; asking for the next one at once would go on
            // like that for ever.
            let wait = self.moves.failed(self.ttl * 2);
            tracing::warn!(node = %self.id, giver = %from, failed = given.len() - n, pause_s = wait.as_secs(),
                "cluster: cells offered to this node could not be started here");
        } else if n > 0 {
            self.moves.worked();
            tracing::info!(node = %self.id, giver = %from, cells = n, owned = self.owned_count(), "cluster: took over cells to even out the load");
        }
        n
    }

    async fn ask_node(&self, ask: &Ask) -> Result<Told, String> {
        let body = bincode::serialize(ask).map_err(|e| e.to_string())?;
        let b = self
            .mail
            .exchange(&ask.to_node, crate::mail::MOVES, &body)
            .await?
            .ok_or("it has given no address")?;
        bincode::deserialize(&b).map_err(|e| e.to_string())
    }

    /// Another node of this cluster (its seal was checked) asks for cells.
    pub(crate) async fn answer_ask(self: &Arc<Self>, body: &[u8]) -> Option<Vec<u8>> {
        let ask: Ask = bincode::deserialize(body).ok()?;
        if ask.v != VERSION || ask.to_node != self.id {
            return None;
        }
        let ids = match &ask.what {
            What::Offer(n) => self.offer(&ask, *n as usize),
            What::Give(ids) => {
                // On its own: the asker may hang up, a move must not stop
                // half way.
                let (me, ids) = (self.clone(), ids.clone());
                let (to, spare) = (ask.from_node.clone(), self.spare(&ask));
                let given = tokio::spawn(async move { me.give(ids, &to, spare).await })
                    .await
                    .unwrap_or_default();
                self.note_count(&ask.from_node, ask.have + given.len() as u64);
                given
            }
            What::Back(ids) => {
                for id in ids {
                    // (Whether it is free the lease says.)
                    if lock(&self.moves.given).remove(id).is_some() {
                        self.look_after(id, Duration::ZERO);
                    }
                }
                Vec::new()
            }
        };
        let told = Told {
            cells: self.owned_count() as u64,
            ids,
        };
        bincode::serialize(&told).ok()
    }

    /// How many cells this node can give to the asker and still have its
    /// share, by the asker's count and by its own.
    fn spare(&self, ask: &Ask) -> usize {
        if !self.moves.is_on() || self.moves.is_closing() || self.is_dead() {
            return 0;
        }
        let mut others = self.cell_counts();
        for (n, cells) in &ask.counts {
            if *n != self.id && !others.iter().any(|(o, _)| o == n) {
                others.push((n.clone(), *cells));
            }
        }
        others.retain(|(n, _)| *n != ask.from_node);
        others.push((ask.from_node.clone(), ask.have));
        let own = self.owned_count() as u64;
        own.saturating_sub(share(&others, own).max(ask.keep)) as usize
    }

    fn offer(&self, ask: &Ask, want: usize) -> Vec<String> {
        let n = want.min(self.spare(ask)).min(BATCH);
        if n == 0 {
            return Vec::new();
        }
        // The cells that would go to the asker first if this node died: that
        // spreads them over the vats, and two askers are offered different
        // ones.
        let counts = self.cell_counts();
        let mut nodes: Vec<String> = counts.into_iter().map(|(n, _)| n).collect();
        nodes.retain(|n| *n != self.id && *n != ask.from_node);
        nodes.push(ask.from_node.clone());
        let mut ids: Vec<(usize, String)> = self
            .owned_ids(&ask.scope)
            .into_iter()
            .filter(|id| !self.moves.is_held(id))
            .map(|id| (takeover_rank(&nodes, &ask.from_node, &id), id))
            .collect();
        ids.sort();
        ids.into_iter().take(n).map(|(_, id)| id).collect()
    }

    async fn give(self: Arc<Self>, ids: Vec<String>, to: &str, spare: usize) -> Vec<String> {
        let _one = self.moves.giving.lock().await;
        let mut js = tokio::task::JoinSet::new();
        for id in ids.into_iter().take(spare.min(BATCH)) {
            let (node, to) = (self.clone(), to.to_string());
            js.spawn(async move { node.give_one(&id, &to).await.then_some(id) });
        }
        let mut given = Vec::new();
        while let Some(r) = js.join_next().await {
            given.extend(r.ok().flatten());
        }
        self.moves
            .given_n
            .fetch_add(given.len() as u64, Ordering::Relaxed);
        self.tell_cell_count();
        given
    }

    /// Step 3 of a move. `true`: the lease is released, or may be.
    async fn give_one(&self, id: &str, to: &str) -> bool {
        let Some((vat, name)) = id.split_once('/') else {
            return false;
        };
        // Calls under way finish and are saved; new ones wait behind this.
        let lock_ = self.cell_lock(id).write_owned();
        let Ok(_g) = tokio::time::timeout(DRAIN, lock_).await else {
            return false;
        };
        let Some(lease) = self.valid_lease(id) else {
            return false;
        };
        if self.moves.is_closing() || self.moves.is_held(id) {
            return false;
        }
        let Ok((bytes, _)) = self.export_bytes(vat, name).await else {
            return false;
        };
        let (session, l) = (self.session.clone(), lease.clone());
        let stored = tokio::task::spawn_blocking(move || session.final_checkpoint(&l, &bytes));
        if !matches!(stored.await, Ok(Ok(_))) {
            // Still ours, and nothing has changed.
            return false;
        }
        // No return from here: whether a release without an answer landed
        // cannot be known, so this copy must not serve again.
        self.stop_owning(id);
        lock(&self.moves.given).insert(id.to_string(), (to.to_string(), Instant::now()));
        let (session, next) = (self.session.clone(), to.to_string());
        let released =
            tokio::task::spawn_blocking(move || session.release_to(&lease, Some(&next))).await;
        // If nobody claims it, this node takes it back.
        let grace = match released {
            Ok(Ok(())) => self.ttl.max(Duration::from_secs(2)),
            _ => Duration::ZERO,
        };
        self.look_after(id, grace);
        self.drop_copy(vat, name).await;
        true
    }

    /// Wait for a cell that is on its way here.
    pub(crate) async fn await_arrival(&self, id: &str) {
        if self.moves.is_incoming(id) {
            let arrived = self.cell_lock(id);
            let _ = tokio::time::timeout(ARRIVAL, arrived.read()).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Any start ends in shares that differ by at most one, every move goes
    /// from more to less, and none passes the average.
    #[test]
    fn asking_for_a_share_comes_to_an_end() {
        for start in [
            vec![64, 0],
            vec![64, 0, 0, 0],
            vec![5, 5, 3],
            vec![15, 0, 0, 0, 0, 0, 0, 0],
            vec![1, 0, 0],
            vec![100, 7, 0, 33, 1],
            vec![3, 3, 3],
        ] {
            let mut cells: Vec<u64> = start.clone();
            let total: u64 = cells.iter().sum();
            let mut moves = 0;
            loop {
                let mut moved = false;
                for me in 0..cells.len() {
                    let others: Vec<(String, u64)> = (0..cells.len())
                        .filter(|i| *i != me)
                        .map(|i| (i.to_string(), cells[i]))
                        .collect();
                    if let Some((from, n, keep)) = wish(&others, cells[me]) {
                        let from: usize = from.parse().unwrap();
                        let n = n.min(BATCH as u64);
                        cells[from] -= n;
                        cells[me] += n;
                        assert!(cells[from] >= keep && keep >= cells[me]);
                        moves += n;
                        moved = true;
                    }
                }
                if !moved {
                    break;
                }
                assert!(moves <= total, "{start:?}: cells go round in circles");
            }
            let (min, max) = (cells.iter().min().unwrap(), cells.iter().max().unwrap());
            assert!(max - min <= 1, "{start:?} -> {cells:?}");
        }
    }

    #[test]
    fn pauses_grow_and_end_with_a_success() {
        let m = Moves::default();
        let s = Duration::from_secs;
        assert_eq!(m.failed(s(2)), s(2));
        assert_eq!(m.failed(s(2)), s(4));
        for _ in 0..20 {
            m.failed(s(2));
        }
        assert_eq!(m.failed(s(2)), MAX_PAUSE);
        assert!(m.pausing());
        m.worked();
        assert!(!m.pausing());
        assert_eq!(m.failed(s(2)), s(2));
    }
}
