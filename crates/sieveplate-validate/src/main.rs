//! sieveplate-validate — executable answers to the engineering backlog.
//! Every subcommand prints machine-readable `RESULT ` lines (JSON) so a
//! report can be generated from raw data.

#[cfg(feature = "cells")]
mod cells;
mod crash;
#[cfg(feature = "cells")]
mod failover;
#[cfg(feature = "cells")]
mod fencing;
#[cfg(feature = "cells")]
mod gaps;
mod gcrace;
#[cfg(feature = "cells")]
mod joining;
#[cfg(feature = "cells")]
mod kvstate;
#[cfg(feature = "cells")]
mod mesh;
#[cfg(feature = "cells")]
mod netns;
mod quorumbench;
#[cfg(feature = "cells")]
mod savina;
mod storebench;
#[cfg(feature = "cells")]
mod vatperf;
#[cfg(feature = "cells")]
mod ycsb;

fn main() -> anyhow::Result<()> {
    // Warnings of the code under test, on stderr (stdout carries results).
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .init();
    let args: Vec<String> = std::env::args().collect();
    let cmd = args.get(1).map(String::as_str).unwrap_or("help");
    let rest = &args[2.min(args.len())..];
    match cmd {
        "store-bench" => storebench::run(rest),
        "evlog-bench" => storebench::evlog(rest),
        "crash" => crash::parent(rest),
        "crash-child" => crash::child(rest),
        "evlog-multiopen" => crash::multiopen(rest),
        "torn-object" => crash::torn_object(rest),
        "audit-ops" => crash::audit_ops(rest),
        "gc-race" => gcrace::run(rest),
        "quorum-ack" => quorumbench::ack_bench(rest),
        #[cfg(feature = "cells")]
        "cells" => cells::run(rest),
        #[cfg(feature = "cells")]
        "vat-perf" => vatperf::run(rest),
        #[cfg(feature = "cells")]
        "takeover" => fencing::takeover(rest),
        #[cfg(feature = "cells")]
        "takeover-holder" => fencing::holder(rest),
        #[cfg(feature = "cells")]
        "failover" => failover::drive(rest),
        #[cfg(feature = "cells")]
        "failover-node" => failover::node(rest),
        #[cfg(feature = "cells")]
        "mesh-scale" => mesh::drive(rest),
        #[cfg(feature = "cells")]
        "mesh-node" => mesh::node(rest),
        #[cfg(feature = "cells")]
        "tier-bench" => fencing::tier_bench(rest),
        #[cfg(feature = "cells")]
        "savina" => savina::run(rest),
        #[cfg(feature = "cells")]
        "ycsb" => ycsb::run(rest),
        #[cfg(feature = "cells")]
        "gaps" => gaps::run(rest),
        #[cfg(feature = "cells")]
        "kv-state" => kvstate::run(rest),
        _ => {
            eprintln!("usage: sieveplate-validate <store-bench|evlog-bench|crash|evlog-multiopen|torn-object|gc-race|cells|vat-perf|takeover|failover|mesh-scale|tier-bench|quorum-ack|savina|ycsb|gaps|kv-state> [args]");
            Ok(())
        }
    }
}

pub fn pct(v: &mut [f64], p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[(((v.len() as f64) * p) as usize).min(v.len() - 1)]
}

/// Deterministic pseudo-random bytes (incompressible, unique per seed).
pub fn blob(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E3779B97F4A7C15) | 1;
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.extend_from_slice(&x.to_le_bytes());
    }
    out.truncate(len);
    out
}

pub fn rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
        })
        .unwrap_or(0)
}
