//! Multi-host simulation helpers shared by the cluster harnesses: node
//! addresses, a per-node command prefix (network namespaces) and the
//! partition hook. See `scripts/netns-cluster.sh`.

use std::process::Command;

use anyhow::{anyhow, Context};

/// `SIEVE_NODE_ADDRS`: one IP per node (default 127.0.0.1 for all).
pub fn node_ips(n: usize) -> Vec<String> {
    match std::env::var("SIEVE_NODE_ADDRS") {
        Ok(v) if !v.trim().is_empty() => v.split(',').map(|s| s.trim().to_string()).collect(),
        _ => vec!["127.0.0.1".to_string(); n],
    }
}

/// With `SIEVE_REQUIRE_NETNS=1`, refuse to run unless every node gets its
/// own network (`SIEVE_NODE_WRAP` and `SIEVE_NODE_ADDRS` set): a CI run
/// whose settings were dropped must fail, not quietly measure loopback.
pub fn require_netns() -> anyhow::Result<()> {
    if std::env::var("SIEVE_REQUIRE_NETNS").is_ok_and(|v| v == "1") {
        for k in ["SIEVE_NODE_WRAP", "SIEVE_NODE_ADDRS"] {
            if std::env::var(k)
                .map(|v| v.trim().is_empty())
                .unwrap_or(true)
            {
                return Err(anyhow!("SIEVE_REQUIRE_NETNS=1 but {k} is not set"));
            }
        }
    }
    Ok(())
}

/// True when nodes run in their own network namespaces.
pub fn wrapped() -> bool {
    std::env::var("SIEVE_NODE_WRAP").is_ok_and(|v| !v.trim().is_empty())
}

/// `SIEVE_NODE_WRAP`: command prefix for node `{i}`, e.g.
/// `ip netns exec sv{i}`.
pub fn wrap_cmd(i: usize) -> Vec<String> {
    std::env::var("SIEVE_NODE_WRAP")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(|w| {
            w.replace("{i}", &i.to_string())
                .split_whitespace()
                .map(String::from)
                .collect()
        })
        .unwrap_or_default()
}

/// `SIEVE_PARTITION_CMD` with `{action}` (`cut` | `cutbucket` | `heal`)
/// and `{i}` (node index).
pub fn partition(action: &str, i: usize) -> anyhow::Result<()> {
    let cmd = std::env::var("SIEVE_PARTITION_CMD").context("SIEVE_PARTITION_CMD not set")?;
    let cmd = cmd
        .replace("{action}", action)
        .replace("{i}", &i.to_string());
    let st = Command::new("sh").args(["-c", &cmd]).status()?;
    if !st.success() {
        return Err(anyhow!("partition command failed: {cmd}"));
    }
    Ok(())
}
