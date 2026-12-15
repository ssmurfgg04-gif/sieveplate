//! Engine glue for the capability-session checklist
//! (`docs/capability-sessions.md`): the wall-clock limit on outstanding
//! promises. Session loss (link death → typed failure of every waiting
//! call) is enforced by the fabric (`Fabric::peer_disconnected_conn`);
//! exactly-once resolution by `peer_gate::base_admit` plus the per-cell
//! owed-reply tables (SA-11); per-session export/question tables by
//! `sieveplate_core::session::CapSession`.

use std::time::Duration;

use sieveplate_core::{Promises, DEFAULT_EXPORT_TTL};

/// The configured wall-clock limit: `SIEVE_PROMISE_TTL_SECS`, default
/// 15 minutes.
pub fn promise_ttl() -> Duration {
    std::env::var("SIEVE_PROMISE_TTL_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_EXPORT_TTL)
}

/// Periodically break promises older than [`promise_ttl`]. Their waiters
/// get an `expired:` error; piped continuations are dropped.
pub fn spawn_promise_reaper(promises: Promises) {
    let ttl = promise_ttl();
    let every = (ttl / 4).clamp(Duration::from_millis(100), Duration::from_secs(30));
    if tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let dead = promises.expire_older_than(ttl);
            if !dead.is_empty() {
                tracing::warn!(n = dead.len(), ?ttl, "promises broken by wall-clock limit");
            }
        }
    });
}
