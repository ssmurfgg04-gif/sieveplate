//! Durable timer firing (L4): turns the persisted `TimerQueue` into
//! deliveries.
//!
//! `TimerQueue` (core) makes schedule/cancel/due durable with an
//! idempotency key per timer; this service closes the loop: every tick it
//! delivers the due timers through the fabric and removes a timer from the
//! queue ONLY after the fabric accepted the envelope. A crash between
//! delivery and removal refires the timer on the next boot — at-least-once,
//! same contract as the outbox relay. A peer that is down simply delays
//! firing: the timer stays due in the durable queue.
//!
//! Boot re-arm is free: the queue is reloaded from disk, so timers
//! scheduled before a restart fire after it.
//!
//! Clock discipline: deadlines are persisted as WALL-clock milliseconds
//! (they must survive a restart), but while the service runs each timer is
//! armed on a MONOTONIC clock — remaining = wall deadline − wall now,
//! measured once when the timer is first seen. A wall-clock jump
//! (NTP step, manual change) after that neither fires a timer early
//! (forward jump) nor stalls it (backward jump). After a restart nothing is
//! armed, so overdue timers fire on the first tick.
//!
//! Fencing: each service start appends a `timer.epoch` record (incarnation
//! number). Before a timer is delivered a `timer.fired` record with its id
//! and epoch is appended and flushed; a later incarnation (or a later tick)
//! skips — and retires — any queued timer whose id already has one, so a
//! timer delivered by a previous incarnation that crashed before removing
//! it from the queue does not fire twice. A failed delivery appends
//! `timer.unfired`, which re-opens the id for retry. The one residual
//! window is a crash between the `timer.fired` flush and the delivery:
//! that timer is not delivered (at-most-once across a crash, exactly once
//! otherwise).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sieveplate_core::{
    now_ms, parse_port, DurableTimer, Envelope, Metrics, Port, Route, TimerQueue,
};
use sieveplate_store::EventLog;

const DEFAULT_TICK: Duration = Duration::from_millis(200);

/// Time source for timer firing: a wall clock (persisted deadlines) and a
/// monotonic clock (in-process waiting). Injectable for tests.
pub trait Clock: Send + Sync {
    /// Milliseconds since the Unix epoch (may jump).
    fn wall_ms(&self) -> u128;
    /// Milliseconds on a monotonic clock (never goes back).
    fn mono_ms(&self) -> u128;
}

/// The real clocks: `SystemTime` and `Instant`.
pub struct SystemClock {
    origin: Instant,
}

impl Default for SystemClock {
    fn default() -> Self {
        SystemClock {
            origin: Instant::now(),
        }
    }
}

impl Clock for SystemClock {
    fn wall_ms(&self) -> u128 {
        now_ms()
    }
    fn mono_ms(&self) -> u128 {
        self.origin.elapsed().as_millis()
    }
}

/// Mutable state of the firing loop.
#[derive(Default)]
struct FireState {
    /// timer id → monotonic deadline (armed timers).
    armed: HashMap<String, u128>,
    /// Timer ids with a durable `timer.fired` record (not retracted).
    fired: HashSet<String>,
}

pub struct TimerService {
    host: String,
    queue: Arc<Mutex<TimerQueue>>,
    fabric: Arc<dyn Route>,
    log: Arc<EventLog>,
    metrics: Arc<Metrics>,
    tick: Duration,
    handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    clock: Arc<dyn Clock>,
    /// Fencing epoch of this incarnation (count of `timer.epoch` records).
    epoch: u64,
    state: Mutex<FireState>,
}

/// What the event log says of earlier timers.
#[derive(Default)]
pub(crate) struct TimerFence {
    fired: HashSet<String>,
    epoch: u64,
}

impl TimerFence {
    /// Records in the order they were appended.
    pub fn see(&mut self, r: &sieveplate_store::EventRecord) {
        let id = || r.attrs.iter().find(|(k, _)| k == "timer").map(|(_, v)| v);
        match r.kind.as_str() {
            "timer.epoch" => self.epoch += 1,
            "timer.fired" => self.fired.extend(id().cloned()),
            "timer.unfired" => {
                if let Some(id) = id() {
                    self.fired.remove(id);
                }
            }
            _ => {}
        }
    }
}

impl TimerService {
    pub fn new(
        host: impl Into<String>,
        queue: Arc<Mutex<TimerQueue>>,
        fabric: Arc<dyn Route>,
        log: Arc<EventLog>,
        metrics: Arc<Metrics>,
    ) -> Arc<Self> {
        Self::with_clock(
            host,
            queue,
            fabric,
            log,
            metrics,
            Arc::new(SystemClock::default()),
        )
    }

    /// Construct with an explicit clock. Scans the event log for this
    /// host's fired-timer fence and appends a new `timer.epoch` record.
    pub fn with_clock(
        host: impl Into<String>,
        queue: Arc<Mutex<TimerQueue>>,
        fabric: Arc<dyn Route>,
        log: Arc<EventLog>,
        metrics: Arc<Metrics>,
        clock: Arc<dyn Clock>,
    ) -> Arc<Self> {
        let mut fence = TimerFence::default();
        // Streamed one segment at a time (review N3). Every timer record
        // is appended by this service through the host shard, so that
        // shard's append order is the order these toggles happened in.
        let _ = log.for_each_record_unordered(|r| fence.see(&r));
        Self::with_fence(host, queue, fabric, log, metrics, clock, fence)
    }

    /// Construct with what the event log says of earlier timers at hand.
    pub(crate) fn with_fence(
        host: impl Into<String>,
        queue: Arc<Mutex<TimerQueue>>,
        fabric: Arc<dyn Route>,
        log: Arc<EventLog>,
        metrics: Arc<Metrics>,
        clock: Arc<dyn Clock>,
        fence: TimerFence,
    ) -> Arc<Self> {
        let TimerFence { fired, mut epoch } = fence;
        epoch += 1;
        let _ = log.append("timer.epoch", vec![("epoch".into(), epoch.to_string())]);
        Arc::new(Self {
            host: host.into(),
            queue,
            fabric,
            log,
            metrics,
            tick: DEFAULT_TICK,
            handle: Mutex::new(None),
            clock,
            epoch,
            state: Mutex::new(FireState {
                armed: HashMap::new(),
                fired,
            }),
        })
    }

    /// This incarnation's fencing epoch.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Test/tuning variant with a different firing cadence.
    pub fn with_tick_interval(mut self: Arc<Self>, interval: Duration) -> Arc<Self> {
        let inner = Arc::get_mut(&mut self).expect("timer service not yet shared");
        inner.tick = interval;
        self
    }

    /// Spawn the firing loop, remembering its handle for shutdown (the task
    /// pins the event log flock via its `Arc`s).
    pub fn go(self: &Arc<Self>) {
        let this = Arc::clone(self);
        let joined = tokio::spawn(async move { this.run().await });
        *self.handle.lock().unwrap_or_else(|p| p.into_inner()) = Some(joined);
    }

    /// Stop the firing loop. Aborting mid-tick is safe: an in-flight timer
    /// is either delivered (and re-armed removal happens on next boot's
    /// refire → at-least-once) or still due.
    pub async fn shutdown(&self) {
        let handle = self.handle.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(handle) = handle {
            handle.abort();
            let _ = handle.await;
        }
    }

    pub async fn run(self: Arc<Self>) {
        loop {
            tokio::time::sleep(self.tick).await;
            self.tick().await;
        }
    }

    /// Run one firing pass now (tests drive this with an injected clock).
    pub async fn tick_now(&self) {
        self.tick().await
    }

    /// Select timers to fire: arm newly seen ones on the monotonic clock,
    /// retire ids already fenced as fired, return those whose monotonic
    /// deadline has passed.
    fn select_due(&self) -> Vec<DurableTimer> {
        let wall = self.clock.wall_ms();
        let mono = self.clock.mono_ms();
        let mut queue = self.queue.lock().unwrap_or_else(|p| p.into_inner());
        let all = queue.due(u128::MAX);
        let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let live: HashSet<&str> = all.iter().map(|t| t.id.as_str()).collect();
        st.armed.retain(|id, _| live.contains(id.as_str()));
        let mut due = Vec::new();
        let mut retire = Vec::new();
        for t in &all {
            if st.fired.contains(&t.id) {
                retire.push(t.id.clone());
                continue;
            }
            let at = *st
                .armed
                .entry(t.id.clone())
                .or_insert_with(|| mono + t.deadline_ms.saturating_sub(wall));
            if at <= mono {
                due.push(t.clone());
            }
        }
        for id in retire {
            // Fired by an earlier tick or incarnation that never got to
            // remove it from the queue: fenced — never fire again.
            let _ = queue.remove_fired(&id);
            st.fired.remove(&id);
            self.metrics.count("timer_fenced");
        }
        due
    }

    async fn tick(&self) {
        let due = self.select_due();
        for timer in due {
            let port = match parse_port(&timer.target, &self.host, "core") {
                Ok(port) => port,
                Err(e) => {
                    // A malformed target can never fire — drop the timer
                    // loudly rather than loop on it forever.
                    tracing::error!(timer = %timer.id, error = %e, "timer target unparseable; dropping");
                    let _ = self
                        .queue
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove_fired(&timer.id);
                    self.metrics.count("timer_dropped");
                    continue;
                }
            };
            // Fence first: the durable `timer.fired` record precedes the
            // delivery, so no later incarnation can fire this id again.
            let fenced = self
                .log
                .append(
                    "timer.fired",
                    vec![
                        ("timer".into(), timer.id.clone()),
                        ("target".into(), timer.target.clone()),
                        ("key".into(), timer.idempotency_key.clone()),
                        ("epoch".into(), self.epoch.to_string()),
                    ],
                )
                .and_then(|_| self.log.flush());
            if let Err(e) = fenced {
                tracing::warn!(timer = %timer.id, error = %e, "timer fence not durable; retrying later");
                self.metrics.count("timer_retry");
                continue;
            }
            let env = Envelope::new(port, timer.effective_kind(), timer.payload.clone())
                .with_from(Port::new(&self.host, "", "timer"));
            match self.fabric.deliver(env).await {
                Ok(()) => {
                    self.state
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .fired
                        .insert(timer.id.clone());
                    let removed = self
                        .queue
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove_fired(&timer.id);
                    if removed.is_ok() {
                        let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
                        st.fired.remove(&timer.id);
                        st.armed.remove(&timer.id);
                    }
                    self.metrics.count("timer_fired");
                }
                Err(e) => {
                    // Retract the fence so the timer stays eligible (also
                    // after a restart); the next tick retries.
                    let _ = self.log.append(
                        "timer.unfired",
                        vec![
                            ("timer".into(), timer.id.clone()),
                            ("epoch".into(), self.epoch.to_string()),
                        ],
                    );
                    tracing::debug!(timer = %timer.id, error = %e, "timer delivery failed; stays due");
                    self.metrics.count("timer_retry");
                }
            }
        }
    }

    pub fn pending(&self) -> usize {
        self.queue.lock().unwrap_or_else(|p| p.into_inner()).len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sieveplate_core::{CellError, Continuation, PromiseId};
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Manually driven wall + monotonic clocks.
    #[derive(Default)]
    struct ManualClock {
        wall: AtomicU64,
        mono: AtomicU64,
    }
    impl ManualClock {
        fn at(wall: u64) -> Arc<Self> {
            let c = ManualClock::default();
            c.wall.store(wall, Ordering::SeqCst);
            Arc::new(c)
        }
        /// Real time passes: both clocks advance.
        fn advance(&self, ms: u64) {
            self.wall.fetch_add(ms, Ordering::SeqCst);
            self.mono.fetch_add(ms, Ordering::SeqCst);
        }
        /// Wall clock is stepped; monotonic time does not move.
        fn jump_wall(&self, delta: i64) {
            let w = self.wall.load(Ordering::SeqCst) as i64 + delta;
            self.wall.store(w as u64, Ordering::SeqCst);
        }
    }
    impl Clock for ManualClock {
        fn wall_ms(&self) -> u128 {
            self.wall.load(Ordering::SeqCst) as u128
        }
        fn mono_ms(&self) -> u128 {
            self.mono.load(Ordering::SeqCst) as u128
        }
    }

    #[derive(Default)]
    struct Recorder {
        got: Mutex<Vec<Envelope>>,
        fail: std::sync::atomic::AtomicBool,
    }
    #[async_trait::async_trait]
    impl Route for Recorder {
        async fn deliver(&self, env: Envelope) -> Result<(), CellError> {
            if self.fail.load(Ordering::SeqCst) {
                return Err(CellError::Overloaded { vat: "core".into() });
            }
            self.got.lock().unwrap().push(env);
            Ok(())
        }
        fn pipe_continuation(&self, _: PromiseId, _: Continuation) -> Result<(), CellError> {
            Ok(())
        }
    }
    impl Recorder {
        fn count(&self) -> usize {
            self.got.lock().unwrap().len()
        }
    }

    fn tmpdir(tag: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!(
            "sp-timersvc-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn timer(id: &str, deadline: u128) -> DurableTimer {
        DurableTimer {
            id: id.into(),
            deadline_ms: deadline,
            target: "h/core/c".into(),
            kind: String::new(),
            payload: vec![1],
            idempotency_key: format!("key-{id}"),
            firing_epoch: 0,
        }
    }

    struct Rig {
        svc: Arc<TimerService>,
        route: Arc<Recorder>,
        queue: Arc<Mutex<TimerQueue>>,
        log: Arc<EventLog>,
    }

    fn rig(dir: &std::path::Path, clock: Arc<ManualClock>) -> Rig {
        let queue = Arc::new(Mutex::new(
            TimerQueue::open(dir.join("timers.json")).unwrap(),
        ));
        let log = Arc::new(EventLog::open(dir.join("events.jsonl")).unwrap());
        let route = Arc::new(Recorder::default());
        let svc = TimerService::with_clock(
            "h",
            Arc::clone(&queue),
            route.clone(),
            Arc::clone(&log),
            Arc::new(Metrics::new()),
            clock,
        );
        Rig {
            svc,
            route,
            queue,
            log,
        }
    }

    #[tokio::test]
    async fn wall_jump_forward_does_not_fire_early() {
        let dir = tmpdir("fwd");
        let clock = ManualClock::at(1_000_000);
        let r = rig(&dir, Arc::clone(&clock));
        r.queue
            .lock()
            .unwrap()
            .schedule(timer("t1", 1_010_000))
            .unwrap(); // +10s
        r.svc.tick_now().await; // armed: 10s of monotonic time
        clock.jump_wall(3_600_000); // NTP step +1h
        r.svc.tick_now().await;
        assert_eq!(r.route.count(), 0, "forward wall jump must not fire early");
        clock.advance(9_999);
        r.svc.tick_now().await;
        assert_eq!(r.route.count(), 0);
        clock.advance(1);
        r.svc.tick_now().await;
        assert_eq!(r.route.count(), 1);
        assert_eq!(r.svc.pending(), 0);
    }

    #[tokio::test]
    async fn wall_jump_backward_does_not_stall() {
        let dir = tmpdir("back");
        let clock = ManualClock::at(1_000_000);
        let r = rig(&dir, Arc::clone(&clock));
        r.queue
            .lock()
            .unwrap()
            .schedule(timer("t1", 1_005_000))
            .unwrap(); // +5s
        r.svc.tick_now().await;
        clock.jump_wall(-3_600_000); // step back 1h
        clock.advance(5_000);
        r.svc.tick_now().await;
        assert_eq!(
            r.route.count(),
            1,
            "backward wall jump must not delay the timer by an hour"
        );
    }

    #[tokio::test]
    async fn restart_with_overdue_timer_fires_exactly_once() {
        let dir = tmpdir("restart");
        let clock = ManualClock::at(1_000_000);
        {
            let r = rig(&dir, Arc::clone(&clock));
            assert_eq!(r.svc.epoch(), 1);
            r.queue
                .lock()
                .unwrap()
                .schedule(timer("due", 1_001_000))
                .unwrap();
            r.queue
                .lock()
                .unwrap()
                .schedule(timer("later", 9_000_000))
                .unwrap();
            r.svc.tick_now().await;
            assert_eq!(r.route.count(), 0);
            r.log.flush().unwrap();
        } // "crash": nothing fired yet
        clock.jump_wall(60_000); // a minute later, after the restart
        let r = rig(&dir, Arc::clone(&clock));
        assert_eq!(r.svc.epoch(), 2);
        r.svc.tick_now().await;
        assert_eq!(r.route.count(), 1, "overdue timer fires on the first tick");
        r.svc.tick_now().await;
        r.svc.tick_now().await;
        assert_eq!(r.route.count(), 1, "and only once");
        assert_eq!(r.svc.pending(), 1, "the future timer still waits");
    }

    /// A previous incarnation delivered the timer (fenced with
    /// `timer.fired`) but crashed before removing it from the queue: the
    /// next incarnation must not deliver it again.
    #[tokio::test]
    async fn fence_blocks_double_fire_after_restart() {
        let dir = tmpdir("fence");
        let clock = ManualClock::at(1_000_000);
        {
            let mut q = TimerQueue::open(dir.join("timers.json")).unwrap();
            q.schedule(timer("t1", 900_000)).unwrap();
            let log = EventLog::open(dir.join("events.jsonl")).unwrap();
            log.append("timer.epoch", vec![("epoch".into(), "1".into())])
                .unwrap();
            log.append(
                "timer.fired",
                vec![("timer".into(), "t1".into()), ("epoch".into(), "1".into())],
            )
            .unwrap();
            log.flush().unwrap();
        }
        let r = rig(&dir, Arc::clone(&clock));
        assert_eq!(r.svc.epoch(), 2);
        r.svc.tick_now().await;
        assert_eq!(r.route.count(), 0, "fenced id must not fire again");
        assert_eq!(r.svc.pending(), 0, "fenced id is retired from the queue");
    }

    /// A failed delivery retracts its fence: the timer survives a restart
    /// and fires later.
    #[tokio::test]
    async fn failed_delivery_unfences_and_retries_after_restart() {
        let dir = tmpdir("unfence");
        let clock = ManualClock::at(1_000_000);
        {
            let r = rig(&dir, Arc::clone(&clock));
            r.queue
                .lock()
                .unwrap()
                .schedule(timer("t1", 999_000))
                .unwrap();
            r.route.fail.store(true, Ordering::SeqCst);
            r.svc.tick_now().await;
            assert_eq!(r.svc.pending(), 1);
            r.log.flush().unwrap();
        }
        let r = rig(&dir, Arc::clone(&clock));
        r.svc.tick_now().await;
        assert_eq!(r.route.count(), 1);
        assert_eq!(r.svc.pending(), 0);
    }
}
