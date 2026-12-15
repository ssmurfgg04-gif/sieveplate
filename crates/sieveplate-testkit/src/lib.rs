//! **Rehearsal** — a seeded, virtual-time, in-process multi-host fault
//! testkit (borrowed from troupe's "Rehearsal").
//!
//! Every scenario runs N simulated hosts in one process on a virtual
//! clock. The [`Net`] fabric injects faults from a seeded RNG: message
//! drop, duplication, random delay (which reorders), and timed network
//! partitions, plus host crash/restart where the scenario models it. A
//! scenario is a deterministic function of its seed, so any failure is
//! replayed exactly with `REHEARSAL_SEED=<seed>`.
//!
//! Scenarios ([`scenarios`]):
//! - `two_phase_commit` — the REAL `TransactionCoordinator` ledger
//!   (reopened from disk on coordinator crash) with participants that
//!   resolve in-doubt state by **remote tx inquiry**;
//! - `relay_dedup` — at-least-once outbox relay + receiver idempotency
//!   keys, with sender crashes that lose the delivered mark;
//! - `replication` — leader → replicas bundle shipping with content-hash
//!   verification, bit-flip corruption, quorum, and a rogue sender the
//!   SA-09 source policy must reject;
//! - `cap_session` — the REAL `CapSession` (sequence numbers,
//!   exactly-once resolution, pipelining, session loss) over a lossy,
//!   duplicating, reordering link.
//!
//! What this is NOT: a power-loss or fsync-ordering test. The simulated
//! hosts' "durable" state is in memory (except the coordinator ledger,
//! which is a real file but never torn). Rehearsal finds *logic* bugs in
//! protocols under message-level faults; the `durability` workflow and
//! `sieveplate-validate` crash probes cover storage.

pub mod scenarios;

/// SplitMix64: tiny, fast, deterministic.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed ^ 0x9E37_79B9_7F4A_7C15)
    }
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// Uniform in `[lo, hi]`.
    pub fn range(&mut self, lo: u64, hi: u64) -> u64 {
        if hi <= lo {
            return lo;
        }
        lo + self.next_u64() % (hi - lo + 1)
    }
    pub fn chance(&mut self, p: f64) -> bool {
        let x = (self.next_u64() >> 11) as f64 / ((1u64 << 53) as f64);
        x < p
    }
}

/// A timed partition between two hosts (both directions).
#[derive(Debug, Clone)]
pub struct Partition {
    pub a: usize,
    pub b: usize,
    pub from: u64,
    pub until: u64,
}

/// Fault plan for one run. Faults that lose messages (drop, partitions)
/// stop at `heal_at` so liveness can be checked; duplication and
/// reordering continue forever.
#[derive(Debug, Clone)]
pub struct Faults {
    pub drop: f64,
    pub dup: f64,
    pub max_delay: u64,
    pub partitions: Vec<Partition>,
    pub heal_at: u64,
}

impl Faults {
    pub fn none() -> Self {
        Faults {
            drop: 0.0,
            dup: 0.0,
            max_delay: 1,
            partitions: Vec::new(),
            heal_at: 0,
        }
    }

    /// A random plan for `nodes` hosts.
    pub fn random(rng: &mut Rng, nodes: usize) -> Self {
        let heal_at = rng.range(500, 3_000);
        let mut partitions = Vec::new();
        for _ in 0..rng.range(0, 3) {
            let a = rng.range(0, nodes as u64 - 1) as usize;
            let b = rng.range(0, nodes as u64 - 1) as usize;
            if a != b {
                let from = rng.range(0, heal_at);
                partitions.push(Partition {
                    a,
                    b,
                    from,
                    until: rng.range(from, heal_at),
                });
            }
        }
        Faults {
            drop: rng.range(0, 30) as f64 / 100.0,
            dup: rng.range(0, 30) as f64 / 100.0,
            max_delay: rng.range(1, 60),
            partitions,
            heal_at,
        }
    }
}

/// Fault counters (printed on failure).
#[derive(Debug, Clone, Default)]
pub struct NetStats {
    pub sent: u64,
    pub dropped: u64,
    pub duplicated: u64,
    pub delivered: u64,
}

struct InFlight<M> {
    at: u64,
    seq: u64,
    from: usize,
    to: usize,
    msg: M,
}

/// The simulated fabric + virtual clock.
pub struct Net<M> {
    pub now: u64,
    pub rng: Rng,
    pub faults: Faults,
    pub stats: NetStats,
    /// Hosts currently down: messages to them are lost.
    pub down: Vec<bool>,
    seq: u64,
    queue: Vec<InFlight<M>>,
}

impl<M: Clone> Net<M> {
    pub fn new(nodes: usize, rng: Rng, faults: Faults) -> Self {
        Net {
            now: 0,
            rng,
            faults,
            stats: NetStats::default(),
            down: vec![false; nodes],
            seq: 0,
            queue: Vec::new(),
        }
    }

    pub fn healed(&self) -> bool {
        self.now >= self.faults.heal_at
    }

    fn partitioned(&self, a: usize, b: usize) -> bool {
        self.faults.partitions.iter().any(|p| {
            ((p.a == a && p.b == b) || (p.a == b && p.b == a))
                && self.now >= p.from
                && self.now < p.until
        })
    }

    /// Send with faults applied.
    pub fn send(&mut self, from: usize, to: usize, msg: M) {
        self.stats.sent += 1;
        if !self.healed() && (self.partitioned(from, to) || self.rng.chance(self.faults.drop)) {
            self.stats.dropped += 1;
            return;
        }
        let copies = if self.rng.chance(self.faults.dup) {
            self.stats.duplicated += 1;
            2
        } else {
            1
        };
        for _ in 0..copies {
            let at = self.now + self.rng.range(1, self.faults.max_delay);
            self.seq += 1;
            self.queue.push(InFlight {
                at,
                seq: self.seq,
                from,
                to,
                msg: msg.clone(),
            });
        }
    }

    fn pop_due(&mut self, until: u64) -> Option<(usize, usize, M)> {
        let (i, _) = self
            .queue
            .iter()
            .enumerate()
            .filter(|(_, m)| m.at <= until)
            .min_by_key(|(_, m)| (m.at, m.seq))?;
        let m = self.queue.swap_remove(i);
        self.now = self.now.max(m.at);
        Some((m.from, m.to, m.msg))
    }

    pub fn idle(&self) -> bool {
        self.queue.is_empty()
    }
}

/// A simulated multi-host system.
pub trait World {
    type M: Clone;
    /// Deliver `m` (from → to). Not called for hosts that are down.
    fn deliver(&mut self, net: &mut Net<Self::M>, from: usize, to: usize, m: Self::M);
    /// Periodic timer tick on every host (retries, timeouts, crashes).
    fn tick(&mut self, net: &mut Net<Self::M>);
    /// Safety invariants, checked after every step.
    fn check_safety(&self) -> Result<(), String>;
    /// Liveness: true once the protocol has reached its final state.
    fn done(&self) -> bool;
}

/// Tick period in virtual ms.
pub const TICK: u64 = 10;

/// Run a world until done (after healing) or `limit` virtual ms.
pub fn run<W: World>(w: &mut W, net: &mut Net<W::M>, limit: u64) -> Result<(), String> {
    let mut next_tick = 0;
    loop {
        if net.healed() && w.done() {
            return Ok(());
        }
        if net.now > limit {
            return Err(format!(
                "liveness: not done after {limit} virtual ms ({:?})",
                net.stats
            ));
        }
        match net.pop_due(next_tick) {
            Some((from, to, m)) => {
                if !net.down[to] {
                    net.stats.delivered += 1;
                    w.deliver(net, from, to, m);
                }
            }
            None => {
                net.now = next_tick;
                w.tick(net);
                next_tick += TICK;
            }
        }
        w.check_safety()?;
    }
}

/// A deliberately planted protocol bug. Used to prove the harness
/// catches real logic errors (a harness that cannot fail proves nothing).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mutation {
    None,
    /// Relay receiver ignores idempotency keys.
    NoDedup,
    /// Replica skips the content-hash check.
    NoHashCheck,
    /// In-doubt 2PC participant presumes COMMIT instead of inquiring.
    PresumeCommit,
    /// Capability session re-executes duplicate frames.
    NoExactlyOnce,
}

/// Run every scenario for `seed`. `Err` carries the failing scenario.
pub fn rehearse(seed: u64, scratch: &std::path::Path) -> Result<(), String> {
    rehearse_with(seed, scratch, Mutation::None)
}

/// [`rehearse`] with a planted bug.
pub fn rehearse_with(seed: u64, scratch: &std::path::Path, m: Mutation) -> Result<(), String> {
    scenarios::two_phase_commit(seed, scratch, m).map_err(|e| format!("two_phase_commit: {e}"))?;
    scenarios::relay_dedup(seed, m).map_err(|e| format!("relay_dedup: {e}"))?;
    scenarios::replication(seed, m).map_err(|e| format!("replication: {e}"))?;
    scenarios::cap_session(seed, m).map_err(|e| format!("cap_session: {e}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rng_is_deterministic() {
        let mut a = Rng::new(42);
        let mut b = Rng::new(42);
        for _ in 0..100 {
            assert_eq!(a.next_u64(), b.next_u64());
        }
    }

    #[test]
    fn net_reorders_and_duplicates() {
        let mut net: Net<u32> = Net::new(
            2,
            Rng::new(1),
            Faults {
                drop: 0.0,
                dup: 1.0,
                max_delay: 50,
                partitions: vec![],
                heal_at: 0,
            },
        );
        for i in 0..20 {
            net.send(0, 1, i);
        }
        let mut got = Vec::new();
        while let Some((_, _, m)) = net.pop_due(u64::MAX) {
            got.push(m);
        }
        assert_eq!(got.len(), 40);
        let mut sorted = got.clone();
        sorted.sort();
        assert_ne!(got, sorted, "delays must reorder");
    }
}
