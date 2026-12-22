//! Heap allocations per message hop on the in-memory (`persist_on_turn =
//! false`) turn path — the cost the actor comparison found to dominate
//! (`comparisons/actors/RESULTS.md`, "Where Sieveplate's time goes").
//!
//! A counting global allocator counts every `alloc`/`realloc` in the whole
//! process (vat threads, fabric, tokio) while a token circles a two-cell
//! ring for `HOPS` hops. The cell sends an empty payload and keeps its hop
//! counter outside the message, so it adds no allocation of its own: what
//! is counted is the runtime's cost per hop. The asserted ceilings are the regression
//! gate: raise them only with a measured reason.

use sieveplate_core::{AuditLevel, Cell, CellError, CellFactory, Envelope, Port, Route, TurnCtx};
use sieveplate_engine::{CapSpec, CellSpec, Host, HostConfig, Isolation};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc::{unbounded_channel, UnboundedSender};

struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static A: Counting = Counting;

const HOPS: u64 = 20_000;

static DONE: Mutex<Option<UnboundedSender<()>>> = Mutex::new(None);

/// Ring member: forwards the hop counter (in `count`, set by `start`) to
/// its one peer until it reaches zero. The counter travels as a shared
/// atomic so the payload stays empty and the cell adds no allocation of
/// its own.
static LEFT: AtomicU64 = AtomicU64::new(0);

struct Ring {
    peer: String,
}

#[async_trait::async_trait]
impl Cell for Ring {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        if env.kind == "init" {
            self.peer = String::from_utf8_lossy(&env.payload).into_owned();
            ctx.set_reply(Vec::new());
            return Ok(());
        }
        if LEFT.fetch_sub(1, Ordering::Relaxed) == 1 {
            if let Some(tx) = DONE.lock().unwrap().as_ref() {
                let _ = tx.send(());
            }
            return Ok(());
        }
        ctx.send(&self.peer, "tok", Vec::new())
    }
    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(Vec::new())
    }
    fn restore(&mut self, _: &[u8]) -> Result<(), CellError> {
        Ok(())
    }
}

struct F;
impl CellFactory for F {
    fn build(&self) -> Result<sieveplate_core::BoxedCell, CellError> {
        Ok(Box::new(Ring {
            peer: String::new(),
        }))
    }
    fn descriptor(&self) -> String {
        "alloc-ring/v1".into()
    }
}

/// Allocations per hop for a two-cell ring with the cells on `vats`
/// (same vat when both are equal).
async fn per_hop(vat_a: &str, vat_b: &str, audit: AuditLevel) -> f64 {
    let dir = std::env::temp_dir().join(format!(
        "sp-alloc-{}-{vat_a}{vat_b}-{audit:?}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let mut vats = vec![vat_a.to_string()];
    if vat_b != vat_a {
        vats.push(vat_b.to_string());
    }
    let host = Host::start(
        HostConfig {
            host: "h".into(),
            vats,
            mailbox_capacity: 1024,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        &dir,
    )
    .unwrap();
    host.registry.register("ring", Arc::new(F));
    let a = Port::new("h", vat_a, "a");
    let b = Port::new("h", vat_b, "b");
    for (me, peer) in [(&a, &b), (&b, &a)] {
        host.create_cell(&CellSpec {
            name: me.cell.to_string(),
            vat: me.vat.to_string(),
            template: "ring".into(),
            caps: vec![CapSpec {
                to: peer.to_path(),
                rights: vec!["send".into()],
            }],
            sleep_after_ms: None,
            persist_on_turn: false,
            max_restarts: 0,
            isolation: Isolation::Thread,
            sandbox: Default::default(),
            audit,
        })
        .await
        .unwrap();
        host.fabric
            .call(
                me.clone(),
                "init",
                peer.to_path().into_bytes(),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
    }
    let (tx, mut rx) = unbounded_channel();
    *DONE.lock().unwrap() = Some(tx);
    // Pass 1 warms up (grows every reusable buffer to its working size);
    // pass 2 is counted.
    let mut before = 0;
    for _ in 0..2 {
        LEFT.store(HOPS, Ordering::Relaxed);
        before = ALLOCS.load(Ordering::Relaxed);
        host.fabric
            .deliver(Envelope::new(a.clone(), "tok", Vec::new()))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(60), rx.recv())
            .await
            .unwrap();
    }
    let n = ALLOCS.load(Ordering::Relaxed) - before;
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
    n as f64 / HOPS as f64
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn allocations_per_hop() {
    let rows = [
        ("same vat, audit none", "v0", "v0", AuditLevel::None),
        ("same vat, audit full", "v0", "v0", AuditLevel::Full),
        ("cross vat, audit none", "v0", "v1", AuditLevel::None),
        ("cross vat, audit full", "v0", "v1", AuditLevel::Full),
    ];
    // `ALLOC_ROW=<substring>` measures one row only (for profiling the
    // allocation sites with a heap profiler); the ceilings are then skipped.
    let only = std::env::var("ALLOC_ROW").ok();
    let mut got = Vec::new();
    for (what, va, vb, audit) in rows {
        if only.as_deref().is_some_and(|o| !what.contains(o)) {
            continue;
        }
        let n = per_hop(va, vb, audit).await;
        println!("ALLOC_PER_HOP {what}: {n:.2}");
        got.push((what, n));
    }
    if only.is_some() {
        return;
    }
    let limits = ceilings();
    for ((what, n), max) in got.iter().zip(limits) {
        assert!(
            *n <= max,
            "{what}: {n:.2} allocations per hop, ceiling {max} (a regression on the turn path)"
        );
    }
}

/// Ceilings per row, in the order of `rows` above. Measured Dec 22 2026:
/// 1.00 / 1.04 / 1.00 / 1.06 (down from 19 / 34 / 32 / 47 before the
/// turn-path work). The one allocation left per hop is the boxed future of
/// `Cell::handle` (the `async_trait` cell interface); the fractions are the
/// packed audit chunks and their log record, amortized over many turns.
/// One more allocation per hop anywhere on the path crosses 2.0.
fn ceilings() -> [f64; 4] {
    [2.0, 2.0, 2.0, 2.0]
}
