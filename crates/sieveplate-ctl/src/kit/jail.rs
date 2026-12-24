//! `sieve __kit-jail`: lock this process down, then become the worker.
//!
//! Cell handlers of a language kit run in a Node or Python process. That
//! process gets no ambient authority: no network, no writes anywhere, and
//! reads only of the system, the language runtime and the app's own folder.
//!
//! - **Linux:** Landlock (files, and TCP on ABI 4+) plus a seccomp filter
//!   that fails `socket()`, io_uring, `ptrace`/`process_vm_*`, and signals
//!   to other processes.
//! - **macOS:** `sandbox-exec` with a profile that denies network, file
//!   writes, signals to others, and reads of the home folder outside the app.
//!
//! The limits survive `execve`, so the locked-down process simply execs the
//! real worker. It runs before the Tokio runtime starts (see `main`): the
//! process has one thread and no other state.

use std::ffi::OsString;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::Command;

use anyhow::{anyhow, bail, Result};

/// Exit code when the platform cannot enforce the limits.
pub const EXIT_UNSUPPORTED: i32 = 78;

/// `[--ro PATH]... -- CMD ARG...`
pub fn main(rest: &[OsString]) -> Result<()> {
    let mut ro: Vec<PathBuf> = Vec::new();
    let mut it = rest.iter();
    let mut cmd: Vec<OsString> = Vec::new();
    while let Some(a) = it.next() {
        if a == "--ro" {
            ro.push(
                it.next()
                    .ok_or_else(|| anyhow!("--ro needs a path"))?
                    .into(),
            );
        } else if a == "--" {
            cmd.extend(it.by_ref().cloned());
        } else {
            bail!("unexpected argument {a:?}");
        }
    }
    if cmd.is_empty() {
        bail!("no command after --");
    }
    let ro: Vec<PathBuf> = ro.iter().filter_map(|p| p.canonicalize().ok()).collect();
    let mut command = match locked(&ro, &cmd) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("sieve: {e}");
            std::process::exit(EXIT_UNSUPPORTED);
        }
    };
    // Only returns on failure.
    let e = command.exec();
    bail!("cannot start {:?}: {e}", cmd[0])
}

#[cfg(target_os = "linux")]
fn locked(ro: &[PathBuf], cmd: &[OsString]) -> Result<Command> {
    let mut all: Vec<PathBuf> = ["/usr", "/lib", "/lib64", "/bin", "/etc"]
        .iter()
        .chain(&["/dev/urandom", "/dev/random", "/nix/store"])
        .map(PathBuf::from)
        .filter(|p| p.exists())
        .collect();
    all.extend(ro.iter().cloned());
    crate::exec_cmd::lock_down_self(&all, &[PathBuf::from("/dev/null")])?;
    let mut c = Command::new(&cmd[0]);
    c.args(&cmd[1..]);
    Ok(c)
}

#[cfg(target_os = "macos")]
fn locked(ro: &[PathBuf], cmd: &[OsString]) -> Result<Command> {
    const TOOL: &str = "/usr/bin/sandbox-exec";
    if !std::path::Path::new(TOOL).exists() {
        bail!("{TOOL} is missing, so cell code cannot be locked down");
    }
    let mut c = Command::new(TOOL);
    c.arg("-p").arg(macos_profile(ro)).args(cmd);
    Ok(c)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn locked(_: &[PathBuf], _: &[OsString]) -> Result<Command> {
    bail!("cell code can only be locked down on Linux and macOS")
}

/// The Seatbelt profile (later rules win).
#[cfg(any(target_os = "macos", test))]
fn macos_profile(ro: &[PathBuf]) -> String {
    let q = |p: &std::path::Path| {
        format!(
            "\"{}\"",
            p.to_string_lossy()
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
        )
    };
    let mut s = String::from(
        "(version 1)\n(allow default)\n(deny network*)\n(deny file-write*)\n\
         (deny signal)\n(allow signal (target self))\n\
         (allow file-write* (literal \"/dev/null\") (literal \"/dev/dtracehelper\"))\n\
         (deny file-read-data (subpath \"/Users\") (subpath \"/private/var/root\") \
         (subpath \"/Volumes\") (subpath \"/private/tmp\") (subpath \"/private/var/folders\"))\n",
    );
    for p in ro {
        s.push_str(&format!("(allow file-read-data (subpath {}))\n", q(p)));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_quotes_paths() {
        let p = macos_profile(&[PathBuf::from("/Users/a\"b\\c/app")]);
        assert!(p.contains(r#"(subpath "/Users/a\"b\\c/app")"#), "{p}");
        assert!(p.contains("(deny network*)"));
    }
}
