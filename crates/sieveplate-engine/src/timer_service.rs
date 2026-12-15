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

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sieveplate_core::{
    now_ms, parse_port, CellError, DurableTimer, Envelope, Metrics, Port, Route, TimerQueue,
};
use sieveplate_store::EventLog;

const DEFAULT_TICK: Duration = Duration::from_millis(200);

pub struct TimerService {
    host: String,
    queue: Arc<Mutex<TimerQueue>>,
    fabric: Arc<dyn Route>,
    log: Arc<EventLog>,
    metrics: Arc<Metrics>,
    tick: Duration,
    handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl TimerService {
    pub fn new(
        host: impl Into<String>,
        queue: Arc<Mutex<TimerQueue>>,
        fabric: Arc<dyn Route>,
        log: Arc<EventLog>,
        metrics: Arc<Metrics>,
    ) -> Arc<Self> {
        Arc::new(Self {
            host: host.into(),
            queue,
            fabric,
            log,
            metrics,
            tick: DEFAULT_TICK,
            handle: Mutex::new(None),
        })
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

    async fn tick(&self) {
        let due: Vec<DurableTimer> = self
            .queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .due(now_ms());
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
            let env = Envelope::new(
                port,
                timer.effective_kind().to_string(),
                timer.payload.clone(),
            )
            .with_from(Port::new(&self.host, "", "timer"));
            match self.fabric.deliver(env).await {
                Ok(()) => {
                    let _ = self.log.append(
                        "timer.fired",
                        vec![
                            ("timer".into(), timer.id.clone()),
                            ("target".into(), timer.target.clone()),
                            ("key".into(), timer.idempotency_key.clone()),
                        ],
                    );
                    let _ = self
                        .queue
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove_fired(&timer.id);
                    self.metrics.count("timer_fired");
                }
                Err(e) => {
                    // Stay due; the next tick retries.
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
