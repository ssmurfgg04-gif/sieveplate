//! `sieve exec` sandbox regressions (review C2). Each test runs the real
//! `sieve` binary. On a kernel without Landlock, `sieve exec` refuses to
//! run (that is part of the fix), so those tests skip.

// `sieve exec` refuses outside Linux (see macos.yml); its sandbox needs
// Landlock and seccomp.
#![cfg(target_os = "linux")]

use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

fn sieve() -> Command {
    Command::new(env!("CARGO_BIN_EXE_sieve"))
}

fn exec_json(args: &[&str], cmd: &[&str]) -> Option<serde_json::Value> {
    let out = sieve()
        .arg("exec")
        .arg("--json")
        .args(args)
        .arg("--")
        .args(cmd)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    if stderr.contains("does not enforce Landlock") {
        eprintln!("kernel without Landlock: skipping");
        return None;
    }
    Some(serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "bad json ({e}): stdout={} stderr={stderr}",
            String::from_utf8_lossy(&out.stdout)
        )
    }))
}

fn tmp(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("sp-exec-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn have(bin: &str) -> bool {
    Command::new("sh")
        .args(["-c", &format!("command -v {bin}")])
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

/// The original bug: inside `sieve exec`, Python opened a TCP connection
/// and read the reply. Now `socket()` fails with EPERM.
#[test]
fn network_is_blocked_by_default_and_allowed_with_net() {
    if !have("python3") {
        eprintln!("no python3: skipping");
        return;
    }
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let probe = format!(
        "import socket\ns=socket.create_connection(('127.0.0.1',{port}),timeout=2)\nprint('connected')"
    );
    let Some(v) = exec_json(&["--timeout", "10"], &["python3", "-c", &probe]) else {
        return;
    };
    assert_ne!(v["exit_code"], 0, "network reachable from the sandbox: {v}");
    assert!(
        v["stderr"]
            .as_str()
            .unwrap()
            .contains("Operation not permitted"),
        "{v}"
    );
    assert_eq!(v["network"], false);
    // explicit opt-in
    let v = exec_json(&["--timeout", "10", "--net"], &["python3", "-c", &probe]).unwrap();
    assert_eq!(v["exit_code"], 0, "{v}");
    assert_eq!(v["stdout"].as_str().unwrap().trim(), "connected");
}

/// The original bug: a forked child that called `setsid` kept running
/// after the timeout. Now nothing the command started outlives it.
#[test]
fn no_process_survives_the_timeout_even_after_setsid() {
    let dir = tmp("setsid");
    let marker = dir.join("still-alive");
    let script = format!(
        "setsid sh -c 'sleep 2; touch {}' & sleep 60",
        marker.display()
    );
    let rw = dir.display().to_string();
    let Some(v) = exec_json(&["--timeout", "1", "--rw", &rw], &["sh", "-c", &script]) else {
        return;
    };
    assert_eq!(v["timed_out"], true, "{v}");
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        !marker.exists(),
        "a process started by the sandboxed command survived the timeout"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Background processes left behind by a command that exits normally are
/// killed too.
#[test]
fn background_processes_are_killed_when_the_command_exits() {
    let dir = tmp("bg");
    let marker = dir.join("still-alive");
    let script = format!(
        "setsid sh -c 'sleep 2; touch {}' & echo done",
        marker.display()
    );
    let rw = dir.display().to_string();
    let Some(v) = exec_json(&["--rw", &rw], &["sh", "-c", &script]) else {
        return;
    };
    assert_eq!(v["exit_code"], 0, "{v}");
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        !marker.exists(),
        "a background process outlived `sieve exec`"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The original bug: output over the 64 KiB pipe buffer blocked the
/// command and came back as `timed_out: true` after the timeout.
#[test]
fn large_output_is_not_a_timeout_and_is_capped() {
    let Some(v) = exec_json(&["--timeout", "10"], &["sh", "-c", "yes | head -c 200000"]) else {
        return;
    };
    assert_eq!(v["timed_out"], false, "{v}");
    assert_eq!(v["exit_code"], 0);
    assert_eq!(v["stdout"].as_str().unwrap().len(), 200_000);
    assert_eq!(v["truncated"], false);
    let v = exec_json(
        &["--timeout", "10", "--max-output", "1000"],
        &["sh", "-c", "yes | head -c 200000"],
    )
    .unwrap();
    assert_eq!(v["truncated"], true);
    assert_eq!(v["stdout"].as_str().unwrap().len(), 1000);
    assert_eq!(v["timed_out"], false);
}

/// Writes outside `--rw` are denied; writes inside are allowed.
#[test]
fn filesystem_writes_only_under_rw() {
    let dir = tmp("fs");
    let outside = std::env::temp_dir().join(format!("sp-exec-escape-{}", std::process::id()));
    let script = format!(
        "echo a > {}; echo b > {}/inside",
        outside.display(),
        dir.display()
    );
    let rw = dir.display().to_string();
    let Some(v) = exec_json(&["--rw", &rw], &["sh", "-c", &script]) else {
        return;
    };
    assert!(!outside.exists(), "wrote outside --rw: {v}");
    assert!(
        dir.join("inside").exists(),
        "could not write inside --rw: {v}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// stdin is /dev/null: the command cannot read the caller's terminal.
#[test]
fn stdin_is_empty() {
    let Some(v) = exec_json(&[], &["sh", "-c", "wc -c"]) else {
        return;
    };
    assert_eq!(v["stdout"].as_str().unwrap().trim(), "0");
}
