//! Rehearsal: N seeded fault scenarios (default 1,000) over 2PC, relay
//! dedup, replication, remote tx inquiry and capability sessions.
//!
//! `REHEARSAL_SEEDS=N` sets the count, `REHEARSAL_SEED=S` replays one
//! seed. Every failure prints its seed. This finds protocol LOGIC bugs
//! under message faults; it is not a substitute for power-loss testing.

#[test]
fn rehearsal_seeded_scenarios() {
    let scratch = std::env::temp_dir().join(format!("sp-rehearsal-{}", std::process::id()));
    let seeds: Vec<u64> = match std::env::var("REHEARSAL_SEED") {
        Ok(s) => vec![s.parse().expect("REHEARSAL_SEED must be a u64")],
        Err(_) => {
            let n: u64 = std::env::var("REHEARSAL_SEEDS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1_000);
            (0..n).collect()
        }
    };
    let start = std::time::Instant::now();
    let mut failures = Vec::new();
    for &seed in &seeds {
        if let Err(e) = sieveplate_testkit::rehearse(seed, &scratch) {
            eprintln!(
                "REHEARSAL FAILURE seed={seed}: {e}\n  replay: REHEARSAL_SEED={seed} cargo test -p sieveplate-testkit --test rehearsal"
            );
            failures.push(seed);
        }
    }
    let _ = std::fs::remove_dir_all(&scratch);
    eprintln!(
        "rehearsal: {} seeds x 4 scenarios in {:?}, {} failed",
        seeds.len(),
        start.elapsed(),
        failures.len()
    );
    assert!(failures.is_empty(), "failing seeds: {failures:?}");
}

/// The harness must FAIL on planted protocol bugs, and say which seed.
#[test]
fn rehearsal_catches_planted_bugs() {
    use sieveplate_testkit::Mutation;
    let scratch = std::env::temp_dir().join(format!("sp-rehearsal-mut-{}", std::process::id()));
    for m in [
        Mutation::NoDedup,
        Mutation::NoHashCheck,
        Mutation::PresumeCommit,
        Mutation::NoExactlyOnce,
    ] {
        let caught =
            (0..300u64).find(|&s| sieveplate_testkit::rehearse_with(s, &scratch, m).is_err());
        eprintln!("mutation {m:?}: first failing seed {caught:?}");
        assert!(
            caught.is_some(),
            "planted bug {m:?} not detected in 300 seeds"
        );
    }
    let _ = std::fs::remove_dir_all(&scratch);
}
