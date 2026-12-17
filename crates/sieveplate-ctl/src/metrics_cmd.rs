//! `sieve metrics export` — operator snapshot of host metrics.
//!
//! Honest scope: counters and latency series live in memory in the host
//! process and reset on restart. There is no metrics server, IPC channel,
//! or persisted metrics file, so a separate `sieve run` process cannot be
//! scraped by this command. What this command does instead: boot the host
//! described by `--file` inside this CLI process (the same boot path as
//! `sieve run`), snapshot `Host::metrics_snapshot`, tear the host down,
//! and print/write the snapshot. That makes boot/recovery counters and
//! any turn activity during the brief boot window exportable, and gives
//! operators a file a Prometheus scraper can pick up with `textfile`
//! style collection. For live counters from a long-running host, embed
//! `metrics_snapshot()` in that host's own process (see
//! `docs/observability.md`).
//!
//! Tracing: `sieve` initializes `tracing-subscriber` in fmt-to-stderr
//! form only. No OTLP exporter, collector endpoint, or span pipeline is
//! wired in this crate, and none is claimed here. Adding one needs an
//! OpenTelemetry exporter dependency and a configured endpoint; until
//! then, logs go to stderr and metrics export is pull-by-command.

use anyhow::{anyhow, Context, Result};
use sieveplate_core::MetricsSnapshot;

use crate::run;

/// Render a metrics snapshot in `prometheus` text exposition format or
/// the existing JSON snapshot shape (`{"counters": ..., "series": ...}`).
pub fn render(snapshot: &MetricsSnapshot, format: &str) -> Result<String> {
    match format {
        "prometheus" => Ok(snapshot.to_prometheus_text()),
        "json" => {
            let v = serde_json::to_value(snapshot)
                .map_err(|e| anyhow!("metrics snapshot serialisation failed: {e}"))?;
            let mut s = serde_json::to_string_pretty(&v)
                .map_err(|e| anyhow!("metrics snapshot serialisation failed: {e}"))?;
            s.push('\n');
            Ok(s)
        }
        other => Err(anyhow!(
            "unknown metrics format '{other}' (expected prometheus or json)"
        )),
    }
}

/// Boot the spec's host, snapshot its metrics, tear it down, and emit.
/// Output goes to stdout, or to `--out FILE` when given.
pub async fn export(file: &str, root: &str, format: &str, out: Option<&str>) -> Result<()> {
    // Validate the format before paying for a boot.
    let _ = render(&MetricsSnapshot::default(), format)?;

    let src = std::fs::read_to_string(file)
        .with_context(|| format!("cannot read spec '{file}'"))?;
    let spec = sieveplate_sysdef::SystemSpec::from_toml(&src)
        .map_err(|e| anyhow!("spec error: {e}"))?;

    let booted = run::boot_from_spec(&spec, root).await?;
    let snapshot = booted.host.metrics_snapshot();
    run::teardown(booted).await;

    let text = render(&snapshot, format)?;
    match out {
        Some(path) => {
            std::fs::write(path, &text)
                .with_context(|| format!("cannot write metrics to '{path}'"))?;
            eprintln!("metrics written to {path} ({format})");
        }
        None => print!("{text}"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sieveplate_core::Metrics;

    #[test]
    fn renders_prometheus_and_json() {
        let m = Metrics::new();
        m.bump("tx_committed", 3);
        m.record_us("turn", 200);
        let snap = m.snapshot();

        let prom = render(&snap, "prometheus").unwrap();
        assert!(prom.contains("sieveplate_tx_committed_total 3\n"), "{prom}");
        assert!(prom.contains("sieveplate_turn_p50_us 200\n"), "{prom}");

        let json = render(&snap, "json").unwrap();
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["counters"]["tx_committed"], 3);
        assert_eq!(v["series"]["turn"]["p50_us"], 200);

        // Plumbing: Host exposes the same type; this snapshot is what
        // `Host::metrics_snapshot` returns and `export` renders.
        let snap2 = m.snapshot();
        assert_eq!(render(&snap2, "prometheus").unwrap(), prom);
    }

    #[test]
    fn rejects_unknown_format() {
        let snap = MetricsSnapshot::default();
        let err = render(&snap, "otlp").unwrap_err();
        assert!(err.to_string().contains("unknown metrics format"), "{err}");
    }
}
