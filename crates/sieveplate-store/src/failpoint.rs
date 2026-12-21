//! Failpoints: named injection sites for crash/handoff tests.
//!
//! A failpoint is armed either programmatically ([`arm`]) or from the
//! environment: `SIEVE_FAILPOINTS=handoff.upload,handoff.import` arms each
//! listed name (read once, on first use). An armed failpoint makes
//! [`check`] return `Err`, which the call site treats exactly like the
//! real failure it models (an upload error, a crash between steps).
//!
//! Failpoints are compiled in unconditionally: an unarmed check is one
//! uncontended mutex lock on a tiny map, far below any I/O on these paths.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

/// What an armed failpoint does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailAction {
    /// Fail every time until disarmed.
    Always,
    /// Fail the next `n` hits, then disarm.
    Times(u32),
}

fn table() -> &'static Mutex<HashMap<String, FailAction>> {
    static T: OnceLock<Mutex<HashMap<String, FailAction>>> = OnceLock::new();
    T.get_or_init(|| {
        let mut m = HashMap::new();
        if let Ok(v) = std::env::var("SIEVE_FAILPOINTS") {
            for name in v.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                m.insert(name.to_string(), FailAction::Always);
            }
        }
        Mutex::new(m)
    })
}

/// Arm a failpoint.
pub fn arm(name: &str, action: FailAction) {
    table()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(name.to_string(), action);
}

/// Disarm one failpoint.
pub fn disarm(name: &str) {
    table()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(name);
}

/// Disarm every failpoint.
pub fn disarm_all() {
    table().lock().unwrap_or_else(|e| e.into_inner()).clear();
}

/// `Err("failpoint <name>")` when armed, else `Ok(())`.
pub fn check(name: &str) -> Result<(), String> {
    let mut t = table().lock().unwrap_or_else(|e| e.into_inner());
    match t.get_mut(name) {
        None => Ok(()),
        Some(FailAction::Always) => Err(format!("failpoint {name}")),
        Some(FailAction::Times(n)) => {
            *n -= 1;
            if *n == 0 {
                t.remove(name);
            }
            Err(format!("failpoint {name}"))
        }
    }
}

/// Decrement a test fault counter if it is above zero; true when a fault
/// was consumed (used by the per-instance fault-injection knobs).
pub(crate) fn take_one(n: &std::sync::atomic::AtomicU64) -> bool {
    use std::sync::atomic::Ordering;
    let mut cur = n.load(Ordering::Acquire);
    while cur > 0 {
        match n.compare_exchange_weak(cur, cur - 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(c) => cur = c,
        }
    }
    false
}
