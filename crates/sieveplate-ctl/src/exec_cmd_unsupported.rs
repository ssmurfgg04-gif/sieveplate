//! `sieve exec` on platforms other than Linux: refused.
//!
//! The sandbox is built from Linux kernel features (Landlock, seccomp,
//! `PR_SET_CHILD_SUBREAPER`, `RLIMIT_NPROC`). Running the command without
//! them would be running it unsandboxed, so `sieve exec` says so and stops.

use std::path::PathBuf;

/// Default cap per output stream (same as on Linux).
pub const DEFAULT_MAX_OUTPUT: usize = 16 * 1024 * 1024;

/// Everything `sieve exec` was asked to do.
#[allow(dead_code)]
pub struct ExecOpts {
    pub cmd: Vec<String>,
    pub timeout_secs: u64,
    pub mem_mb: Option<u64>,
    pub max_procs: Option<u64>,
    pub max_output: usize,
    pub ro_paths: Vec<PathBuf>,
    pub rw_paths: Vec<PathBuf>,
    pub allow_net: bool,
    pub allow_unsandboxed: bool,
    pub json: bool,
}

pub fn run(_opts: ExecOpts) -> anyhow::Result<()> {
    anyhow::bail!(
        "sieve exec needs Linux: its sandbox uses Landlock and seccomp, \
         which {} does not have",
        std::env::consts::OS
    )
}
