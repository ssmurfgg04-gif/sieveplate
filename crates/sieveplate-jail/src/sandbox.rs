//! Kernel-enforced sandboxing for process cells.
//!
//! Two complementary mechanisms, applied to the worker process *before any
//! cell code runs*:
//!
//! 1. **seccomp (default-deny syscall allowlist)** — the worker may only
//!    call the syscalls a stateless compute loop needs (read/write on its
//!    stdio pipes, memory management, clock, futex, exit). `socket`,
//!    `open`, `clone`, `execve`, `fork` are all denied with `EPERM`.
//!    This works on any Linux ≥ 3.17 unprivileged (via `NO_NEW_PRIVS`) —
//!    it is the enforced-in-this-process guarantee.
//! 2. **Landlock (filesystem restriction, best-effort)** — on kernels
//!    ≥ 5.13 the worker's filesystem view is narrowed to read-only access
//!    on explicitly granted paths. On older kernels the crate reports the
//!    restriction as *unsupported* rather than silently claiming it.
//!
//! The honest report returned by [`apply_self`] is what the runtime surfaces
//! in status output: `seccomp: enforced` always (or init failure), and
//! `landlock: enforced | unsupported (kernel < 5.13) | disabled`.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SandboxPolicy {
    /// Apply the default-deny seccomp allowlist (recommended; the only way
    /// to actually enforce on kernels < 5.13).
    #[serde(default = "default_true")]
    pub seccomp: bool,
    /// Apply Landlock filesystem confinement (kernel ≥ 5.13; best-effort
    /// otherwise — the report says which happened).
    #[serde(default = "default_true")]
    pub landlock: bool,
    /// Paths the worker may READ via Landlock (advisory on old kernels —
    /// seccomp denies `open` regardless, so file access is blocked twice).
    #[serde(default)]
    pub readonly_paths: Vec<PathBuf>,
    /// Address-space cap in MiB (rlimit), on top of what the worker has
    /// mapped when it starts. 0 = unlimited.
    #[serde(default = "default_mem")]
    pub max_mem_mib: u64,
    /// SA-15: run the worker in fresh user+mount+pid+net+ipc namespaces
    /// when unprivileged user namespaces are available (else the report
    /// carries the fallback reason).
    #[serde(default = "default_true")]
    pub namespaces: bool,
    /// Filled in by the parent at spawn time (not user configuration):
    /// what was requested and the parent's own namespace ids, so the
    /// worker can verify and report what it actually entered.
    #[serde(default)]
    pub ns_plan: NsPlan,
}

/// SA-15: the namespaces kinds a worker is placed in.
pub const NAMESPACE_KINDS: &[&str] = &["user", "mnt", "pid", "net", "ipc"];

/// Parent → worker namespace plan (see [`SandboxPolicy::ns_plan`]).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct NsPlan {
    /// Parent's `/proc/self/ns/<kind>` link targets.
    #[serde(default)]
    pub parent_ids: std::collections::BTreeMap<String, String>,
    /// Why namespaces were not used (None = the worker was wrapped).
    #[serde(default)]
    pub fallback: Option<String>,
}

/// Read this process's namespace ids (`/proc/self/ns/<kind>` targets).
pub fn namespace_ids() -> std::collections::BTreeMap<String, String> {
    NAMESPACE_KINDS
        .iter()
        .filter_map(|k| {
            std::fs::read_link(format!("/proc/self/ns/{k}"))
                .ok()
                .map(|t| (k.to_string(), t.display().to_string()))
        })
        .collect()
}

fn default_true() -> bool {
    true
}
fn default_mem() -> u64 {
    512
}

impl Default for SandboxPolicy {
    fn default() -> Self {
        SandboxPolicy {
            seccomp: true,
            landlock: true,
            readonly_paths: Vec::new(),
            max_mem_mib: 512,
            namespaces: true,
            ns_plan: NsPlan::default(),
        }
    }
}

/// What the kernel actually enforced.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SandboxReport {
    /// true = a default-deny seccomp filter is live in this process.
    pub seccomp_enforced: bool,
    pub landlock: LandlockStatus,
    /// Human note (e.g. why landlock is unsupported).
    pub note: String,
    /// SA-15: namespaces the worker runs in that differ from the
    /// parent's (verified in the worker by comparing namespace ids).
    #[serde(default)]
    pub namespaces: Vec<String>,
    /// SA-15: why namespaces are absent (disabled, unavailable, …).
    #[serde(default)]
    pub namespace_note: String,
    /// SA-15: syscalls allowed only with restricted arguments.
    #[serde(default)]
    pub seccomp_arg_filters: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum LandlockStatus {
    /// FS confinement active.
    Enforced,
    /// Kernel lacks Landlock (ABI reported unsupported by the ruleset).
    Unsupported,
    /// Policy disabled it.
    Disabled,
}

#[derive(Debug, thiserror::Error)]
pub enum SandboxError {
    #[error("seccomp: {0}")]
    Seccomp(String),
    #[error("landlock: {0}")]
    Landlock(String),
    #[error("rlimit: {0}")]
    Rlimit(String),
    #[error("prctl: {0}")]
    Prctl(String),
    #[error("{0}")]
    Unsupported(String),
}

/// Syscalls the worker is allowed to call. Deliberately minimal: no
/// `open`/`openat` (file access denied outright), no socket family, no
/// process family (`clone`/`fork`/`execve`), no `prctl` (further filter
/// manipulation impossible once running).
#[cfg(target_os = "linux")]
const WORKER_ALLOWLIST: &[i64] = &[
    // I/O on inherited fds (stdin/stdout pipes)
    libc::SYS_read,
    libc::SYS_write,
    libc::SYS_writev,
    libc::SYS_readv,
    libc::SYS_lseek,
    libc::SYS_pread64,
    libc::SYS_pwrite64,
    libc::SYS_close,
    libc::SYS_fstat,
    libc::SYS_statx,
    libc::SYS_flock,
    // memory management (mmap/mprotect: see ARG_FILTERED)
    libc::SYS_munmap,
    libc::SYS_madvise,
    libc::SYS_mremap,
    libc::SYS_brk,
    // synchronization / time
    libc::SYS_futex,
    libc::SYS_clock_gettime,
    libc::SYS_clock_getres,
    libc::SYS_clock_nanosleep,
    libc::SYS_nanosleep,
    libc::SYS_gettimeofday,
    // process info (read-only)
    libc::SYS_getpid,
    libc::SYS_gettid,
    libc::SYS_getppid,
    libc::SYS_getuid,
    libc::SYS_geteuid,
    libc::SYS_getgid,
    libc::SYS_getegid,
    libc::SYS_sched_getaffinity,
    libc::SYS_getrandom,
    libc::SYS_getcwd,
    libc::SYS_uname,
    // thread-local / stack setup performed by std at startup
    libc::SYS_set_robust_list,
    libc::SYS_set_tid_address,
    libc::SYS_rseq,
    libc::SYS_sigaltstack,
    libc::SYS_rt_sigprocmask,
    libc::SYS_rt_sigaction,
    libc::SYS_rt_sigreturn,
    // exit
    libc::SYS_exit,
    libc::SYS_exit_group,
];

/// SA-15: syscalls allowed only with restricted arguments (reported).
/// `clone`/`clone3`/`fork`/`execve`/`ioctl`/`unshare`/`setns` are not on
/// the allowlist at all, so they need no argument rules.
pub const ARG_FILTERED: &[&str] = &[
    "mmap: PROT_EXEC denied",
    "mprotect: PROT_EXEC denied",
    "fcntl: only F_GETFD/F_SETFD/F_GETFL/F_SETFL",
];

#[cfg(target_os = "linux")]
/// Argument-filtered rules for [`ARG_FILTERED`].
fn arg_rules() -> Result<Vec<(i64, Vec<seccompiler::SeccompRule>)>, SandboxError> {
    use seccompiler::{SeccompCmpArgLen as Len, SeccompCmpOp as Op, SeccompCondition as Cond};
    let err = |e: seccompiler::BackendError| SandboxError::Seccomp(e.to_string());
    let rule = |c: Vec<Cond>| seccompiler::SeccompRule::new(c).map_err(err);
    let no_exec = |idx: u8| -> Result<Vec<seccompiler::SeccompRule>, SandboxError> {
        Ok(vec![rule(vec![Cond::new(
            idx,
            Len::Dword,
            Op::MaskedEq(libc::PROT_EXEC as u64),
            0,
        )
        .map_err(err)?])?])
    };
    let mut fcntl = Vec::new();
    for cmd in [libc::F_GETFD, libc::F_SETFD, libc::F_GETFL, libc::F_SETFL] {
        fcntl.push(rule(vec![
            Cond::new(1, Len::Dword, Op::Eq, cmd as u64).map_err(err)?
        ])?);
    }
    Ok(vec![
        (libc::SYS_mmap, no_exec(2)?),
        (libc::SYS_mprotect, no_exec(2)?),
        (libc::SYS_fcntl, fcntl),
    ])
}

/// Process cells need Linux (seccomp, Landlock, namespaces). Elsewhere
/// the sandbox cannot be applied, so a jailed worker refuses to start
/// rather than run unconfined.
#[cfg(not(target_os = "linux"))]
pub fn apply_self(_policy: &SandboxPolicy) -> Result<SandboxReport, SandboxError> {
    Err(SandboxError::Unsupported(format!(
        "process cells need Linux (seccomp + Landlock); this is {}",
        std::env::consts::OS
    )))
}

/// Address space of this process, in bytes. 0 if it cannot be read.
#[cfg(target_os = "linux")]
fn mapped_bytes() -> u64 {
    let pages = std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| s.split(' ').next()?.parse::<u64>().ok())
        .unwrap_or(0);
    // SAFETY: no arguments to get wrong.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    pages.saturating_mul(u64::try_from(page).unwrap_or(4096))
}

/// Apply the sandbox to the CURRENT process. Order matters:
/// rlimits → Landlock (may set NO_NEW_PRIVS itself) → explicit
/// `PR_SET_NO_NEW_PRIVS` → seccomp (last: cannot be undone).
#[cfg(target_os = "linux")]
pub fn apply_self(policy: &SandboxPolicy) -> Result<SandboxReport, SandboxError> {
    // 1. Address-space cap.
    if policy.max_mem_mib > 0 {
        // What the process holds already counts towards the limit: its code
        // and what its allocator set aside (mimalloc: 1 GiB unless told
        // otherwise). With a limit below that, every mapping after this
        // fails, and the worker dies the first time it needs one.
        let limit = policy
            .max_mem_mib
            .saturating_mul(1024 * 1024)
            .saturating_add(mapped_bytes());
        let rl = libc::rlimit {
            rlim_cur: limit,
            rlim_max: limit,
        };
        // SAFETY: `rl` is a live, initialized rlimit struct.
        let rc = unsafe { libc::setrlimit(libc::RLIMIT_AS, &rl) };
        if rc != 0 {
            return Err(SandboxError::Rlimit(
                std::io::Error::last_os_error().to_string(),
            ));
        }
    }

    // 2. Landlock filesystem confinement (best-effort).
    let mut report = SandboxReport {
        seccomp_enforced: false,
        landlock: LandlockStatus::Disabled,
        note: String::new(),
        namespaces: Vec::new(),
        namespace_note: String::new(),
        seccomp_arg_filters: Vec::new(),
    };
    // 1b. Namespaces (SA-15): verify what the parent's wrapper gave us.
    if !policy.namespaces {
        report.namespace_note = "disabled by policy".into();
    } else if let Some(why) = &policy.ns_plan.fallback {
        report.namespace_note = format!("fallback (shared host namespaces): {why}");
    } else {
        let mine = namespace_ids();
        report.namespaces = NAMESPACE_KINDS
            .iter()
            .filter(|k| {
                matches!((mine.get(**k), policy.ns_plan.parent_ids.get(**k)),
                    (Some(a), Some(b)) if a != b)
            })
            .map(|k| k.to_string())
            .collect();
        if report.namespaces.len() != NAMESPACE_KINDS.len() {
            report.namespace_note = format!(
                "partial: entered {:?} of {:?}",
                report.namespaces, NAMESPACE_KINDS
            );
        }
    }
    if policy.landlock {
        match apply_landlock(&policy.readonly_paths) {
            Ok(true) => report.landlock = LandlockStatus::Enforced,
            Ok(false) => {
                report.landlock = LandlockStatus::Unsupported;
                report
                    .note
                    .push_str("landlock unsupported on this kernel (needs >= 5.13); ");
            }
            Err(e) => {
                report.landlock = LandlockStatus::Unsupported;
                report
                    .note
                    .push_str(&format!("landlock setup failed: {e}; "));
            }
        }
    }

    // 3. NO_NEW_PRIVS — required for unprivileged seccomp.
    // SAFETY: PR_SET_NO_NEW_PRIVS takes only integer arguments.
    let rc = unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) };
    if rc != 0 {
        return Err(SandboxError::Prctl(
            std::io::Error::last_os_error().to_string(),
        ));
    }

    // 4. seccomp default-deny allowlist.
    if policy.seccomp {
        apply_seccomp()?;
        report.seccomp_enforced = true;
        report.seccomp_arg_filters = ARG_FILTERED.iter().map(|s| s.to_string()).collect();
    }
    Ok(report)
}

#[cfg(target_os = "linux")]
fn apply_landlock(readonly_paths: &[PathBuf]) -> Result<bool, SandboxError> {
    use landlock::{
        Access, AccessFs, Compatible, PathBeneath, PathFd, Ruleset, RulesetAttr, RulesetCreatedAttr,
    };
    let abi = landlock::ABI::V1;
    let mut ruleset = Ruleset::default()
        .set_compatibility(landlock::CompatLevel::BestEffort)
        .handle_access(AccessFs::from_all(abi))
        .map_err(|e| SandboxError::Landlock(e.to_string()))?
        .create()
        .map_err(|e| SandboxError::Landlock(e.to_string()))?;
    for p in readonly_paths {
        ruleset = ruleset
            .add_rule(PathBeneath::new(
                PathFd::new(p).map_err(|e| SandboxError::Landlock(e.to_string()))?,
                AccessFs::from_read(abi),
            ))
            .map_err(|e| SandboxError::Landlock(e.to_string()))?;
    }
    let status = ruleset
        .no_new_privs(true)
        .restrict_self()
        .map_err(|e| SandboxError::Landlock(e.to_string()))?;
    // Best-effort mode degrades silently: inspect the status to know.
    Ok(!matches!(
        status.ruleset,
        landlock::RulesetStatus::NotEnforced
    ))
}

#[cfg(target_os = "linux")]
fn apply_seccomp() -> Result<(), SandboxError> {
    use seccompiler::{apply_filter, BpfProgram, SeccompAction, SeccompFilter, TargetArch};
    let arch = match std::env::consts::ARCH {
        "x86_64" => TargetArch::x86_64,
        "aarch64" => TargetArch::aarch64,
        other => {
            return Err(SandboxError::Seccomp(format!("unsupported arch {other}")));
        }
    };
    let mut rules: std::collections::BTreeMap<i64, Vec<seccompiler::SeccompRule>> =
        WORKER_ALLOWLIST
            .iter()
            .map(|&nr| (nr, Vec::new()))
            .collect();
    rules.extend(arg_rules()?);
    let filter: SeccompFilter = SeccompFilter::new(
        rules,
        // Denied syscalls fail observably with EPERM rather than killing
        // the worker (still default-deny: anything not listed is denied).
        SeccompAction::Errno(libc::EPERM as u32),
        SeccompAction::Allow,
        arch,
    )
    .map_err(|e: seccompiler::BackendError| SandboxError::Seccomp(e.to_string()))?;
    let program: BpfProgram = filter
        .try_into()
        .map_err(|e: seccompiler::BackendError| SandboxError::Seccomp(e.to_string()))?;
    apply_filter(&program).map_err(|e: seccompiler::Error| SandboxError::Seccomp(e.to_string()))
}

/// Is the seccomp filter really live? A process can check itself: attempt a
/// forbidden syscall and expect EPERM.
#[cfg(target_os = "linux")]
pub fn self_check_seccomp() -> bool {
    // socket() is forbidden for workers: must fail with EPERM when the
    // filter is live.
    // SAFETY: socket() takes only integers; a returned fd is closed below.
    let rc = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0) };
    if rc == -1 {
        return std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM);
    }
    // SAFETY: `rc` is the fd we just created and own.
    unsafe { libc::close(rc) };
    false
}

/// No seccomp outside Linux.
#[cfg(not(target_os = "linux"))]
pub fn self_check_seccomp() -> bool {
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_serde_roundtrip() {
        let p = SandboxPolicy::default();
        let j = serde_json::to_string(&p).unwrap();
        let back: SandboxPolicy = serde_json::from_str(&j).unwrap();
        assert!(back.seccomp);
        assert_eq!(back.max_mem_mib, 512);
        assert!(back.namespaces);
        // old policies (no namespace fields) still parse
        let old: SandboxPolicy = serde_json::from_str(r#"{"seccomp":true}"#).unwrap();
        assert!(old.namespaces && old.ns_plan.fallback.is_none());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn arg_filtered_syscalls_not_blanket_allowed() {
        for nr in [libc::SYS_mmap, libc::SYS_mprotect, libc::SYS_fcntl] {
            assert!(!WORKER_ALLOWLIST.contains(&nr));
        }
        assert_eq!(arg_rules().unwrap().len(), ARG_FILTERED.len());
    }

    // NOTE: apply_self() is exercised for real by the worker subprocess in
    // sieveplate-ctl integration tests (applying a filter inside the test
    // harness process would kill the harness).
}
