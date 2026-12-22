//! Load probes (backlog items 14 and 19).
//!
//! Item 14 (fairness): one noisy cell floods its vat with fire-and-forget
//! `add` turns (via `try_deliver`, which sheds with `Overloaded` instead
//! of parking when the mailbox is full) while a neighbour cell in the
//! same vat issues a `call`. The test asserts the neighbour completes
//! within a loose bound and prints the observed latency, flood volume
//! and shed count. The bound is deliberately generous; if the observed
//! latency ever approaches it, that is starvation, not a flake to retry.
//!
//! Item 19 (spawn storms): create + one turn + destroy, sequentially, for
//! jailed process cells and for Wasm cells. CI-small defaults run here;
//! scale versions are `#[ignore]`d and env-sized:
//!
//! ```text
//! SP_PROCESS_STORM_N=200 cargo test -p sieveplate-ctl --test load_probes \
//!   spawn_storm_process_large -- --ignored --nocapture
//! SP_WASM_STORM_N=500 cargo test -p sieveplate-ctl --test load_probes \
//!   spawn_storm_wasm_large -- --ignored --nocapture
//! ```

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sieveplate_core::{Envelope, Port};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};

fn env_n(var: &str, default: usize) -> usize {
    std::env::var(var)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn counter_spec(name: &str, isolation: Isolation) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: "builtin:counter".into(),
        caps: vec![],
        sleep_after_ms: None,
        // Cheap in-memory turns: fairness/spawn probes measure queue and
        // spawn behaviour, not fsync cost (covered by the durable tests).
        persist_on_turn: false,
        max_restarts: 3,
        isolation,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

/// Item 14: a flooding neighbour must not starve this cell's call.
///
/// Setup: mailbox capacity 64 and only 8 blocked senders admitted per vat
/// (`max_blocked_senders_per_vat`), so overload sheds with `Overloaded`
/// rather than parking unbounded tasks. The flood uses `try_deliver` in
/// a tight loop (yielding periodically), i.e. the mailbox stays full and
/// freed slots are contested. The neighbour uses `call` (waiting
/// admission), which is the path whose latency we bound at 15s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fairness_neighbour_completes_under_flood() {
    let root = std::env::temp_dir().join(format!("sp-fair-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let host = Host::start(
        HostConfig {
            host: "fair-host".into(),
            vats: vec!["core".into()],
            mailbox_capacity: 64,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: 8,
        },
        &root,
    )
    .unwrap();
    host.create_cell(&counter_spec("noisy", Isolation::Thread))
        .await
        .unwrap();
    host.create_cell(&counter_spec("neighbour", Isolation::Thread))
        .await
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let flood = {
        let fabric = host.fabric.clone();
        let stop = Arc::clone(&stop);
        tokio::spawn(async move {
            let target = Port::new("fair-host", "core", "noisy");
            let (mut sent, mut shed) = (0u64, 0u64);
            while !stop.load(Ordering::Relaxed) {
                let env = Envelope::new(target.clone(), "add", 1u64.to_le_bytes().to_vec());
                match fabric.try_deliver(env).await {
                    Ok(()) => sent += 1,
                    Err(sieveplate_core::CellError::Overloaded { .. }) => shed += 1,
                    Err(_) => {}
                }
                if (sent + shed) % 64 == 0 {
                    tokio::task::yield_now().await;
                }
            }
            (sent, shed)
        })
    };
    // Let the flood fill the mailbox before timing the neighbour.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let neighbour = Port::new("fair-host", "core", "neighbour");
    let t0 = Instant::now();
    let res = host
        .fabric
        .call(
            neighbour.clone(),
            "add",
            1u64.to_le_bytes().to_vec(),
            Duration::from_secs(30),
        )
        .await;
    let elapsed = t0.elapsed();
    stop.store(true, Ordering::Relaxed);
    let (sent, shed) = flood.await.unwrap();
    eprintln!(
        "fairness neighbour_call_s={:.3} flood_sent={sent} flood_shed={shed} \
         overloaded_total={}",
        elapsed.as_secs_f64(),
        host.fabric.overloaded_total()
    );
    res.expect("neighbour call must complete under flood, not starve");
    assert!(
        elapsed < Duration::from_secs(15),
        "neighbour call took {elapsed:?} under flood (bound 15s); \
         treat as starvation signal, not a flake"
    );
    let v = host
        .fabric
        .call(neighbour, "get", vec![], Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(u64::from_le_bytes(v[..8].try_into().unwrap()), 1);

    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(target_os = "linux")] // process cells and their sandbox need Linux
async fn process_storm(n: usize) {
    let root = std::env::temp_dir().join(format!("sp-storm-proc-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let rt = root.join("runtime");
    std::fs::create_dir_all(&rt).unwrap();
    let host = Host::start(
        HostConfig {
            host: "storm-host".into(),
            vats: vec!["core".into()],
            mailbox_capacity: 1024,
            worker_exe: Some(std::path::PathBuf::from(env!("CARGO_BIN_EXE_sieve"))),
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        &rt,
    )
    .unwrap();
    let (mut create_us, mut turn_us, mut destroy_us) = (0u128, 0u128, 0u128);
    for i in 0..n {
        let name = format!("storm{i}");
        let t = Instant::now();
        host.create_cell(&counter_spec(&name, Isolation::Process))
            .await
            .unwrap();
        create_us += t.elapsed().as_micros();
        let t = Instant::now();
        let v = host
            .fabric
            .call(
                Port::new("storm-host", "core", &name),
                "get",
                vec![],
                Duration::from_secs(30),
            )
            .await
            .unwrap();
        assert_eq!(u64::from_le_bytes(v[..8].try_into().unwrap()), 0);
        turn_us += t.elapsed().as_micros();
        let t = Instant::now();
        host.destroy_cell("core", &name).await.unwrap();
        destroy_us += t.elapsed().as_micros();
    }
    eprintln!(
        "process_spawn_storm n={n} create_us_per_cell={:.1} turn_us_per_cell={:.1} \
         destroy_us_per_cell={:.1}",
        create_us as f64 / n.max(1) as f64,
        turn_us as f64 / n.max(1) as f64,
        destroy_us as f64 / n.max(1) as f64
    );
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(target_os = "linux")] // process cells and their sandbox need Linux
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spawn_storm_process_cells() {
    process_storm(env_n("SP_PROCESS_STORM_N", 4)).await;
}

/// Opt-in scale version: `SP_PROCESS_STORM_N=200 cargo test -p
/// sieveplate-ctl --test load_probes spawn_storm_process_large --
/// --ignored --nocapture`.
#[cfg(target_os = "linux")] // process cells and their sandbox need Linux
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "large spawn storm probe (see load_probes.rs header for exact command)"]
async fn spawn_storm_process_large() {
    process_storm(env_n("SP_PROCESS_STORM_N", 200)).await;
}

async fn wasm_storm(n: usize) {
    let root = std::env::temp_dir().join(format!("sp-storm-wasm-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let host = Host::start(
        HostConfig {
            host: "wasm-storm".into(),
            vats: vec!["core".into()],
            mailbox_capacity: 1024,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        &root,
    )
    .unwrap();
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/cells");
    host.wasms.set_module_dirs(vec![dir]);
    let (mut create_us, mut turn_us, mut destroy_us) = (0u128, 0u128, 0u128);
    for i in 0..n {
        let name = format!("wstorm{i}");
        let spec = CellSpec {
            name: name.clone(),
            vat: "core".into(),
            template: "wasm:counter.wasm".into(),
            caps: vec![],
            sleep_after_ms: None,
            persist_on_turn: true,
            max_restarts: 3,
            isolation: Isolation::Wasm,
            sandbox: Default::default(),
            audit: Default::default(),
        };
        let t = Instant::now();
        host.create_cell(&spec).await.unwrap();
        create_us += t.elapsed().as_micros();
        let t = Instant::now();
        let v = host
            .fabric
            .call(
                Port::new("wasm-storm", "core", &name),
                "get",
                vec![],
                Duration::from_secs(30),
            )
            .await
            .unwrap();
        assert_eq!(u64::from_le_bytes(v[..8].try_into().unwrap()), 0);
        turn_us += t.elapsed().as_micros();
        let t = Instant::now();
        host.destroy_cell("core", &name).await.unwrap();
        destroy_us += t.elapsed().as_micros();
    }
    eprintln!(
        "wasm_spawn_storm n={n} create_us_per_cell={:.1} turn_us_per_cell={:.1} \
         destroy_us_per_cell={:.1}",
        create_us as f64 / n.max(1) as f64,
        turn_us as f64 / n.max(1) as f64,
        destroy_us as f64 / n.max(1) as f64
    );
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn spawn_storm_wasm_cells() {
    wasm_storm(env_n("SP_WASM_STORM_N", 8)).await;
}

/// Opt-in scale version: `SP_WASM_STORM_N=500 cargo test -p
/// sieveplate-ctl --test load_probes spawn_storm_wasm_large --ignored
/// --nocapture`.
#[tokio::test]
#[ignore = "large spawn storm probe (see load_probes.rs header for exact command)"]
async fn spawn_storm_wasm_large() {
    wasm_storm(env_n("SP_WASM_STORM_N", 500)).await;
}
