//! Ephemeral sandboxed command execution (`sieve exec`), designed for
//! AI agent tool calls and untrusted one-off scripts.

use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, Context};
use landlock::{
    Access, AccessFs, PathBeneath, PathFd, Ruleset, RulesetAttr, RulesetCreatedAttr, ABI,
};
use serde::Serialize;

#[derive(Serialize)]
struct ExecResult {
    exit_code: Option<i32>,
    timed_out: bool,
    duration_ms: u64,
    stdout: String,
    stderr: String,
}

pub fn run(
    cmd: Vec<String>,
    timeout_secs: u64,
    mem_mb: Option<u64>,
    ro_paths: Vec<PathBuf>,
    rw_paths: Vec<PathBuf>,
    json: bool,
) -> anyhow::Result<()> {
    let (program, args) = cmd
        .split_first()
        .ok_or_else(|| anyhow::anyhow!("no command provided after --"))?;

    let mut command = Command::new(program);
    command
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    // Default read-only system paths so standard binaries/interpreters work.
    let mut all_ro: Vec<PathBuf> = ["/usr", "/lib", "/lib64", "/bin", "/etc"]
        .into_iter()
        .map(PathBuf::from)
        .filter(|p| p.exists())
        .collect();
    all_ro.extend(ro_paths);

    // SAFETY: pre_exec runs in the forked child before execve; only async-signal-safe
    // or simple syscall wrappers (prctl, setrlimit, landlock) are invoked.
    unsafe {
        command.pre_exec(move || {
            if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            if let Some(mb) = mem_mb {
                let bytes = mb.saturating_mul(1024 * 1024);
                let rl = libc::rlimit {
                    rlim_cur: bytes,
                    rlim_max: bytes,
                };
                if libc::setrlimit(libc::RLIMIT_AS, &rl) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            apply_landlock(&all_ro, &rw_paths).map_err(std::io::Error::other)?;
            Ok(())
        });
    }

    let start = Instant::now();
    let mut child = command
        .spawn()
        .with_context(|| format!("failed to spawn `{program}`"))?;

    let deadline = Duration::from_secs(timeout_secs);
    let mut timed_out = false;

    loop {
        if let Some(_status) = child.try_wait()? {
            break;
        }
        if start.elapsed() >= deadline {
            timed_out = true;
            let _ = child.kill();
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    let output = child.wait_with_output()?;
    let duration_ms = start.elapsed().as_millis() as u64;
    let exit_code = if timed_out {
        None
    } else {
        output.status.code()
    };
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();

    if json {
        let res = ExecResult {
            exit_code,
            timed_out,
            duration_ms,
            stdout,
            stderr,
        };
        println!("{}", serde_json::to_string_pretty(&res)?);
    } else {
        if !stdout.is_empty() {
            print!("{stdout}");
        }
        if !stderr.is_empty() {
            eprint!("{stderr}");
        }
        if timed_out {
            bail!("sandboxed command timed out after {timeout_secs}s");
        }
    }

    if let Some(code) = exit_code {
        if code != 0 && !json {
            std::process::exit(code);
        }
    }
    Ok(())
}

fn apply_landlock(ro_paths: &[PathBuf], rw_paths: &[PathBuf]) -> Result<(), String> {
    let abi = ABI::V3;
    let mut ruleset = Ruleset::default()
        .handle_access(AccessFs::from_all(abi))
        .map_err(|e| format!("landlock handle_access: {e}"))?
        .create()
        .map_err(|e| format!("landlock create: {e}"))?;

    for path in ro_paths {
        if let Ok(fd) = PathFd::new(path) {
            ruleset = ruleset
                .add_rule(PathBeneath::new(fd, AccessFs::from_read(abi)))
                .map_err(|e| format!("landlock ro rule: {e}"))?;
        }
    }
    for path in rw_paths {
        if let Ok(fd) = PathFd::new(path) {
            ruleset = ruleset
                .add_rule(PathBeneath::new(fd, AccessFs::from_all(abi)))
                .map_err(|e| format!("landlock rw rule: {e}"))?;
        }
    }

    ruleset
        .restrict_self()
        .map_err(|e| format!("landlock restrict_self: {e}"))?;
    Ok(())
}
