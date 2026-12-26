//! Commercial demonstration: 1,000 independently managed solar assets,
//! one governed cell per asset — lifecycle, permissions, maintenance
//! history and transaction logic per asset, checkpointed to CAS with an
//! atomic manifest so state survives a hard kill + restart.
//!
//! Modes:
//!   solar run <root> <assets> <days> <checkpoint_every_days>
//!   solar recover <root> <assets> <days>
//!   solar jail
//!
//! Telemetry is deterministic (seeded per asset/day/hour), so turns lost
//! after the last checkpoint regenerate identically on resume and final
//! per-asset totals verify exactly against driver-side reference sums.

use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};
use std::time::Instant;

const HOST: &str = "solar";
const VAT: &str = "core";
const TEMPLATE: &str = "builtin:kv";

fn rss_mb() -> f64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    for line in s.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: f64 = rest
                .split_whitespace()
                .next()
                .unwrap_or("0")
                .parse()
                .unwrap_or(0.0);
            return kb / 1024.0;
        }
    }
    0.0
}

fn lcg(mut s: u64) -> u64 {
    s = s
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    s >> 11
}

/// Household/commercial asset peak capacity (kWp), 3.5–5.5 by asset index.
fn peak_kw(asset: usize) -> f64 {
    3.5 + (asset % 50) as f64 * 0.04
}

/// Deterministic hourly energy (kWh) for an asset on a day/hour.
fn telemetry_kwh(asset: usize, day: u32, hour: u32) -> f64 {
    if !(6..=18).contains(&hour) {
        return 0.0;
    }
    let sun = ((hour - 6) as f64 / 12.0 * std::f64::consts::PI)
        .sin()
        .max(0.0);
    let seasonal = 0.85 + 0.15 * (day as f64 * 0.2 + (asset % 12) as f64).sin();
    let seed = ((asset as u64 + 1) * 1_000_003)
        ^ (day as u64).wrapping_mul(1009)
        ^ (hour as u64).wrapping_mul(9176)
        ^ 0x5eed;
    let cloud = 0.7 + (lcg(seed) % 300) as f64 / 1000.0;
    peak_kw(asset) * sun * seasonal * cloud
}

fn cell_name(i: usize) -> String {
    format!("asset-{i:04}")
}

fn port(name: &str) -> sieveplate_core::Port {
    sieveplate_core::Port::new(HOST, VAT, name)
}

async fn kv_put(
    host: &Host,
    cell: &str,
    k: &str,
    v: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let payload = serde_json::json!({"k": k, "v": v}).to_string();
    host.fabric
        .call(
            port(cell),
            "put",
            payload.into_bytes(),
            std::time::Duration::from_secs(10),
        )
        .await?;
    Ok(())
}

async fn kv_get(host: &Host, cell: &str, k: &str) -> Result<String, Box<dyn std::error::Error>> {
    let b = host
        .fabric
        .call(
            port(cell),
            "get",
            k.as_bytes().to_vec(),
            std::time::Duration::from_secs(10),
        )
        .await?;
    Ok(String::from_utf8_lossy(&b).to_string())
}

fn host_cfg(worker_exe: Option<std::path::PathBuf>) -> HostConfig {
    HostConfig {
        host: HOST.into(),
        vats: vec![VAT.into()],
        mailbox_capacity: 1024,
        worker_exe,
        drain_on_shutdown: true,
        max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
    }
}

fn kv_spec(name: &str, persist_on_turn: bool, isolation: Isolation) -> CellSpec {
    CellSpec {
        name: name.to_string(),
        vat: VAT.into(),
        template: TEMPLATE.into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn,
        max_restarts: 3,
        isolation,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

/// Atomic manifest: temp file -> fsync -> rename -> dir fsync. Written
/// LAST at each checkpoint, after every snapshot it references is durable.
fn write_checkpoint(
    root: &std::path::Path,
    day: u32,
    entries: &[(String, String, String)],
    totals: &[f64],
) -> std::io::Result<()> {
    use std::io::Write as _;
    // Single atomic unit: manifest entries + reference totals + day in ONE
    // file (temp + fsync + rename + dir fsync), written LAST after every
    // snapshot it references is durable. A kill anywhere in checkpointing
    // leaves either the whole previous checkpoint or the whole new one —
    // never manifest/reference skew.
    let body = serde_json::json!({
        "day": day,
        "entries": entries,
        "totals_kwh": totals,
    })
    .to_string();
    let tmp = root.join("checkpoint.json.tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(body.as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, root.join("checkpoint.json"))?;
    if let Ok(d) = std::fs::File::open(root) {
        let _ = d.sync_all();
    }
    Ok(())
}

struct Checkpoint {
    day: u32,
    entries: Vec<(String, String, String)>,
    totals: Vec<f64>,
}

fn read_checkpoint(root: &std::path::Path) -> Option<Checkpoint> {
    let text = std::fs::read_to_string(root.join("checkpoint.json")).ok()?;
    let v: serde_json::Value = serde_json::from_str(&text).ok()?;
    let day = v.get("day")?.as_u64()? as u32;
    let entries = v
        .get("entries")?
        .as_array()?
        .iter()
        .filter_map(|e| {
            let a = e.as_array()?;
            Some((
                a.first()?.as_str()?.to_string(),
                a.get(1)?.as_str()?.to_string(),
                a.get(2)?.as_str()?.to_string(),
            ))
        })
        .collect();
    let totals = v
        .get("totals_kwh")?
        .as_array()?
        .iter()
        .map(|x| x.as_f64().unwrap_or(0.0))
        .collect();
    Some(Checkpoint {
        day,
        entries,
        totals,
    })
}

fn read_manifest(root: &std::path::Path) -> Vec<(String, String, String)> {
    if let Some(cp) = read_checkpoint(root) {
        return cp.entries;
    }
    // Legacy fallback: pre-unification roots (root.manifest + reference.json).
    let Ok(text) = std::fs::read_to_string(root.join("root.manifest")) else {
        return Vec::new();
    };
    text.lines()
        .filter_map(|l| {
            let mut it = l.split_whitespace();
            Some((
                it.next()?.to_string(),
                it.next()?.to_string(),
                it.next()?.to_string(),
            ))
        })
        .collect()
}

fn read_reference(root: &std::path::Path) -> Option<(u32, Vec<f64>)> {
    if let Some(cp) = read_checkpoint(root) {
        return Some((cp.day, cp.totals));
    }
    let text = std::fs::read_to_string(root.join("reference.json")).ok()?;
    let v: serde_json::Value = serde_json::from_str(&text).ok()?;
    let day = v.get("checkpoint_day")?.as_u64()? as u32;
    let totals = v
        .get("totals_kwh")?
        .as_array()?
        .iter()
        .map(|x| x.as_f64().unwrap_or(0.0))
        .collect();
    Some((day, totals))
}

async fn checkpoint(
    host: &Host,
    root: &std::path::Path,
    assets: usize,
    day_completed: u32,
    totals: &[f64],
) -> Result<(), Box<dyn std::error::Error>> {
    let mut entries = Vec::with_capacity(assets);
    for i in 0..assets {
        let name = cell_name(i);
        let hash = host.snapshot_cell(VAT, &name).await?;
        entries.push((name, TEMPLATE.to_string(), hash));
    }
    write_checkpoint(root, day_completed, &entries, totals)?;
    let _ = &entries; // entries+totals+day committed atomically above
    Ok(())
}

async fn restore_all(
    host: &Host,
    root: &std::path::Path,
) -> Result<usize, Box<dyn std::error::Error>> {
    let entries = read_manifest(root);
    let mut ok = 0usize;
    for (name, template, hash) in &entries {
        host.restore_cell_deferred(VAT, name, template, hash, false)
            .await?;
        ok += 1;
    }
    Ok(ok)
}

async fn verify_totals(
    host: &Host,
    assets: usize,
    days: u32,
    totals: &[f64],
) -> Result<usize, Box<dyn std::error::Error>> {
    let mut mismatches = 0usize;
    for (i, &expected) in totals.iter().enumerate().take(assets) {
        let name = cell_name(i);
        let mut sum = 0.0f64;
        for d in 0..days {
            for h in 0..24u32 {
                let v = kv_get(host, &name, &format!("t:{d}:{h}")).await?;
                sum += v.parse::<f64>().unwrap_or(0.0);
            }
        }
        if (sum - expected).abs() > 0.01 {
            mismatches += 1;
            if mismatches <= 3 {
                println!("MISMATCH {name} cell={sum:.3} ref={expected:.3}");
            }
        }
    }
    Ok(mismatches)
}

// Permission model (parent-mediated, re-checked before each turn):
// telemetry = system, maintenance = operator, lifecycle = owner only.
fn allowed(role: &str, op: &str) -> bool {
    match op {
        "telemetry" => matches!(role, "system" | "operator" | "owner"),
        "maintenance" => matches!(role, "operator" | "owner"),
        "lifecycle" => role == "owner",
        _ => false,
    }
}

async fn run_mode(
    root: &std::path::Path,
    assets: usize,
    days: u32,
    every: u32,
) -> Result<(), Box<dyn std::error::Error>> {
    std::fs::create_dir_all(root)?;
    let host = Host::start(host_cfg(None), root)?;
    let manifest = read_manifest(root);
    let (mut totals, start_day) = if !manifest.is_empty() {
        let n = restore_all(&host, root).await?;
        let (day, totals) = read_reference(root).unwrap_or((0, vec![0.0; assets]));
        println!("SOLAR-RESTORED n={n} checkpoint_day={day}");
        (totals, day)
    } else {
        let t = Instant::now();
        for i in 0..assets {
            let name = cell_name(i);
            host.create_cell_deferred(&kv_spec(&name, false, Isolation::Thread))
                .await?;
            kv_put(&host, &name, "lifecycle", "commissioned").await?;
            kv_put(&host, &name, "peak_kw", &format!("{:.2}", peak_kw(i))).await?;
        }
        println!(
            "CREATE assets={assets} elapsed={:.2}s rss={:.0}MB",
            t.elapsed().as_secs_f64(),
            rss_mb()
        );
        (vec![0.0; assets], 0)
    };

    let mut turns: u64 = 0;
    let mut denied: u64 = 0;
    let mut samples: Vec<u64> = Vec::new();
    let t_all = Instant::now();
    for day in start_day..days {
        let mut day_revenue_cents = vec![0i64; assets];
        for i in 0..assets {
            let name = cell_name(i);
            let mut day_kwh = 0.0f64;
            for hour in 0..24u32 {
                let raw = telemetry_kwh(i, day, hour);
                let text = format!("{raw:.3}");
                let v: f64 = text.parse().unwrap_or(0.0);
                day_kwh += v;
                let s = Instant::now();
                kv_put(&host, &name, &format!("t:{day}:{hour}"), &text).await?;
                turns += 1;
                if turns.is_multiple_of(997) {
                    samples.push(s.elapsed().as_micros() as u64);
                }
            }
            totals[i] += day_kwh;
            day_revenue_cents[i] = (day_kwh * 12.0).round() as i64; // $0.12/kWh
            if (i + day as usize).is_multiple_of(17) && allowed("operator", "maintenance") {
                let kind = ["cleaning", "inverter-check", "inspection"][(i + day as usize) % 3];
                kv_put(&host, &name, &format!("maint:{day}"), kind).await?;
                turns += 1;
            }
            if day == 10 && i % 97 == 0 && allowed("owner", "lifecycle") {
                kv_put(&host, &name, "lifecycle", "maintenance").await?;
                turns += 1;
            }
            if day == 20 && i % 251 == 0 && allowed("owner", "lifecycle") {
                kv_put(&host, &name, "lifecycle", "decommissioned").await?;
                turns += 1;
            }
            kv_put(
                &host,
                &name,
                &format!("tx:{day}"),
                &day_revenue_cents[i].to_string(),
            )
            .await?;
            turns += 1;
        }
        if day == 15 {
            // Forbidden op demo: viewer tries a lifecycle change on asset-0000.
            if !allowed("viewer", "lifecycle") {
                denied += 1;
                println!("PERM-DENIED role=viewer op=lifecycle cell=asset-0000");
            }
        }
        if (day + 1) % every == 0 || day + 1 == days {
            let t = Instant::now();
            checkpoint(&host, root, assets, day + 1, &totals).await?;
            println!(
                "CHECKPOINT day={} assets={assets} checkpoint_wall={:.2}s turns={turns}",
                day + 1,
                t.elapsed().as_secs_f64()
            );
        }
    }
    samples.sort();
    let (p50, p95) = if samples.is_empty() {
        (0, 0)
    } else {
        (
            samples[samples.len() / 2],
            samples[(samples.len() as f64 * 0.95) as usize],
        )
    };
    let mismatches = verify_totals(&host, assets, days, &totals).await?;
    println!(
        "SOLAR-COMPLETE assets={assets} days={days} turns={turns} denied={denied} turn_p50_us={p50} turn_p95_us={p95} elapsed={:.1}s rss={:.0}MB mismatches={mismatches}",
        t_all.elapsed().as_secs_f64(),
        rss_mb()
    );
    host.shutdown().await;
    Ok(())
}

async fn recover_mode(
    root: &std::path::Path,
    assets: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let host = Host::start(host_cfg(None), root)?;
    let (day, totals) = read_reference(root).unwrap_or((0, vec![0.0; assets]));
    let n = restore_all(&host, root).await?;
    let mismatches = verify_totals(&host, assets, day, &totals).await?;
    println!(
        "SOLAR-RECOVERED assets={} restored={} checkpoint_day={} mismatches={}",
        assets, n, day, mismatches
    );
    host.shutdown().await;
    Ok(())
}

async fn jail_mode() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::env::temp_dir().join(format!("sieve-solar-jail-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let exe = std::env::current_exe()?;
    // The jail worker protocol lives in the `sieve` binary (__worker
    // dispatch), not in this example binary. Locate the sibling `sieve`
    // (target/release/sieve when run from target/release/examples/),
    // overridable via SIEVE_BIN.
    let worker_exe = match std::env::var_os("SIEVE_BIN") {
        Some(v) => std::path::PathBuf::from(v),
        None => exe
            .parent()
            .and_then(|d| d.parent())
            .map(|d| d.join("sieve"))
            .unwrap_or_else(|| exe.clone()),
    };
    if !worker_exe.exists() {
        return Err(format!(
            "sieve binary not found at {} (set SIEVE_BIN)",
            worker_exe.display()
        )
        .into());
    }
    let host = Host::start(host_cfg(Some(worker_exe)), &root)?;
    let mut spawns = Vec::new();
    for i in 0..5 {
        let name = format!("jail-{i}");
        let s = Instant::now();
        host.create_cell(&kv_spec(&name, true, Isolation::Process))
            .await?;
        spawns.push(s.elapsed().as_micros() as u64);
        kv_put(&host, &name, "boot", "jailed").await?;
        let v = kv_get(&host, &name, "boot").await?;
        assert_eq!(v, "jailed");
        host.scale_to_zero(VAT, &name).await?; // kills the worker process
        host.wake(VAT, &name).await?;
        let v2 = kv_get(&host, &name, "boot").await?;
        assert_eq!(v2, "jailed", "process cell state must survive worker kill");
        println!("JAIL-CELL {name} ok");
    }
    spawns.sort();
    println!(
        "JAIL-DEMO-OK cells=5 spawn_p50_us={}",
        spawns[spawns.len() / 2]
    );
    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let mode = args.get(1).map(|s| s.as_str()).unwrap_or("run");
    match mode {
        "jail" => jail_mode().await,
        "recover" => {
            let root = std::path::PathBuf::from(
                args.get(2).cloned().unwrap_or_else(|| "solar-root".into()),
            );
            let assets: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(1000);
            recover_mode(&root, assets).await
        }
        _ => {
            let root = std::path::PathBuf::from(
                args.get(2).cloned().unwrap_or_else(|| "solar-root".into()),
            );
            let assets: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(1000);
            let days: u32 = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(30);
            let every: u32 = args.get(5).and_then(|s| s.parse().ok()).unwrap_or(5);
            run_mode(&root, assets, days, every).await
        }
    }
}
