//! Ephemeral sandboxed command execution (`sieve exec`), designed for
//! AI agent tool calls and untrusted one-off scripts.
//!
//! What the sandbox enforces (review C2):
//!
//! - **Filesystem:** Landlock. Read-only system paths plus `--ro`, read-write
//!   only under `--rw`. If the kernel cannot enforce Landlock the command is
//!   refused, unless `--allow-unsandboxed` is passed explicitly.
//! - **Network:** off. A seccomp filter fails `socket()` with `EPERM` for
//!   every address family (local `socketpair()` still works), and the
//!   io_uring syscalls (which can open sockets on their own) are denied.
//!   On kernels with Landlock ABI 4+, TCP bind/connect are also denied by
//!   Landlock. `--net` lifts both, explicitly.
//! - **Processes:** the command runs in its own process group with `sieve`
//!   as child subreaper. On timeout, and again when the command exits, the
//!   whole group is killed and every remaining descendant (also ones that
//!   called `setsid` to leave the group) is found, killed and reaped. Nothing
//!   the command started outlives `sieve exec`. `--max-procs` caps forks
//!   (`RLIMIT_NPROC`, counted per user by the kernel).
//! - **Other:** no new privileges, no `ptrace`/`process_vm_*`, stdin is
//!   `/dev/null`, optional address-space limit (`--mem-mb`).
//! - **Output:** stdout and stderr are read while the command runs (so a
//!   chatty command can never block on a full pipe and look like a timeout),
//!   each capped at `--max-output` bytes; the rest is drained and dropped and
//!   reported as `truncated`.
//!
//! This runs before the Tokio runtime starts (see `main`), so the process
//! is single-threaded when it forks and the `pre_exec` hook may allocate.

use std::io::Read;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, Context};
use landlock::{
    Access, AccessFs, AccessNet, PathBeneath, PathFd, Ruleset, RulesetAttr, RulesetCreatedAttr,
    RulesetStatus, ABI,
};
use serde::Serialize;

/// Default cap per output stream.
pub const DEFAULT_MAX_OUTPUT: usize = 16 * 1024 * 1024;

/// Everything `sieve exec` was asked to do.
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

#[derive(Serialize, Debug)]
pub struct ExecResult {
    pub exit_code: Option<i32>,
    /// Signal that ended the command, when it did not exit normally.
    pub signal: Option<i32>,
    pub timed_out: bool,
    pub duration_ms: u64,
    pub stdout: String,
    pub stderr: String,
    /// An output stream went over `--max-output` and was cut.
    pub truncated: bool,
    /// Landlock ABI the kernel offers (0 = none).
    pub landlock_abi: i32,
    /// Filesystem rules enforced (false only with --allow-unsandboxed).
    pub fs_sandboxed: bool,
    /// Network allowed (`--net`).
    pub network: bool,
    /// Descendant processes still running when the command finished, which
    /// were killed so nothing outlives the sandbox.
    pub killed_leftovers: usize,
}

pub fn run(opts: ExecOpts) -> anyhow::Result<()> {
    let json = opts.json;
    let timeout_secs = opts.timeout_secs;
    let res = execute(opts)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&res)?);
        return Ok(());
    }
    if !res.stdout.is_empty() {
        print!("{}", res.stdout);
    }
    if !res.stderr.is_empty() {
        eprint!("{}", res.stderr);
    }
    if res.truncated {
        eprintln!("sieve exec: output truncated at the --max-output cap");
    }
    if res.timed_out {
        bail!("sandboxed command timed out after {timeout_secs}s");
    }
    match (res.exit_code, res.signal) {
        (Some(0), _) => Ok(()),
        (Some(code), _) => std::process::exit(code),
        (None, Some(sig)) => std::process::exit(128 + sig),
        (None, None) => Ok(()),
    }
}

/// Landlock ABI version the running kernel supports (0 when unavailable).
fn landlock_abi_version() -> i32 {
    const LANDLOCK_CREATE_RULESET_VERSION: libc::c_uint = 1;
    // SAFETY: landlock_create_ruleset(NULL, 0, VERSION) only returns an
    // integer; no memory is passed to the kernel.
    let r = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            std::ptr::null::<libc::c_void>(),
            0usize,
            LANDLOCK_CREATE_RULESET_VERSION,
        )
    };
    if r < 0 {
        0
    } else {
        r as i32
    }
}

/// The seccomp filter for the command (built before fork).
///
/// `only_signal`: signals may go to this process only.
fn build_seccomp(
    allow_net: bool,
    only_signal: Option<u32>,
) -> anyhow::Result<seccompiler::BpfProgram> {
    use seccompiler::{
        SeccompAction, SeccompCmpArgLen, SeccompCmpOp, SeccompCondition, SeccompFilter,
        SeccompRule, TargetArch,
    };
    let mut deny: Vec<i64> = vec![
        libc::SYS_ptrace,
        libc::SYS_process_vm_readv,
        libc::SYS_process_vm_writev,
    ];
    if !allow_net {
        deny.extend([
            libc::SYS_socket,
            libc::SYS_io_uring_setup,
            libc::SYS_io_uring_enter,
            libc::SYS_io_uring_register,
        ]);
    }
    if only_signal.is_some() {
        deny.extend([
            libc::SYS_tkill,
            libc::SYS_rt_sigqueueinfo,
            libc::SYS_rt_tgsigqueueinfo,
            libc::SYS_pidfd_send_signal,
        ]);
    }
    let mut rules: std::collections::BTreeMap<i64, Vec<SeccompRule>> =
        deny.into_iter().map(|nr| (nr, Vec::new())).collect();
    if let Some(pid) = only_signal {
        for nr in [libc::SYS_kill, libc::SYS_tgkill] {
            let other =
                SeccompCondition::new(0, SeccompCmpArgLen::Dword, SeccompCmpOp::Ne, u64::from(pid))
                    .and_then(|c| SeccompRule::new(vec![c]))
                    .map_err(|e| anyhow::anyhow!("seccomp rule: {e}"))?;
            rules.insert(nr, vec![other]);
        }
    }
    let arch = if cfg!(target_arch = "x86_64") {
        TargetArch::x86_64
    } else if cfg!(target_arch = "aarch64") {
        TargetArch::aarch64
    } else {
        bail!("sieve exec: seccomp filter not supported on this architecture")
    };
    let filter = SeccompFilter::new(
        rules,
        SeccompAction::Allow,
        SeccompAction::Errno(libc::EPERM as u32),
        arch,
    )
    .map_err(|e| anyhow::anyhow!("seccomp filter: {e}"))?;
    filter
        .try_into()
        .map_err(|e: seccompiler::BackendError| anyhow::anyhow!("seccomp compile: {e}"))
}

pub fn execute(opts: ExecOpts) -> anyhow::Result<ExecResult> {
    let (program, args) = opts
        .cmd
        .split_first()
        .ok_or_else(|| anyhow::anyhow!("no command provided after --"))?;

    let abi = landlock_abi_version();
    if abi < 1 && !opts.allow_unsandboxed {
        bail!(
            "sieve exec: this kernel does not enforce Landlock, so the command would run \
             with no filesystem limits. Refusing. Pass --allow-unsandboxed to run it anyway."
        );
    }

    let mut command = Command::new(program);
    command
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // own process group: the timeout kills the group, not one pid
        .process_group(0);

    // Default read-only system paths so standard binaries/interpreters work.
    let mut all_ro: Vec<PathBuf> = ["/usr", "/lib", "/lib64", "/bin", "/etc"]
        .into_iter()
        .map(PathBuf::from)
        .filter(|p| p.exists())
        .collect();
    all_ro.extend(opts.ro_paths.iter().cloned());
    let rw_paths = opts.rw_paths.clone();
    let seccomp = build_seccomp(opts.allow_net, None)?;
    let mem_mb = opts.mem_mb;
    let max_procs = opts.max_procs;
    let allow_net = opts.allow_net;
    let allow_unsandboxed = opts.allow_unsandboxed;

    // Become the subreaper: descendants orphaned by the command (double
    // fork, setsid) are re-parented to us, so we can find and kill them.
    // SAFETY: prctl with integer arguments only.
    unsafe {
        libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0);
    }

    // SAFETY: pre_exec runs in the forked child before execve. `sieve exec`
    // dispatches before any thread is started (see `main`), so the child is
    // a copy of a single-threaded process and may allocate.
    unsafe {
        command.pre_exec(move || {
            // die with the parent: a killed `sieve exec` takes the command along
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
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
            if let Some(n) = max_procs {
                let rl = libc::rlimit {
                    rlim_cur: n,
                    rlim_max: n,
                };
                if libc::setrlimit(libc::RLIMIT_NPROC, &rl) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            if abi >= 1 {
                match apply_landlock(&all_ro, &rw_paths, abi, allow_net) {
                    Ok(RulesetStatus::NotEnforced) if !allow_unsandboxed => {
                        return Err(std::io::Error::other(
                            "Landlock rules were not enforced; refusing to run \
                             (pass --allow-unsandboxed to run anyway)",
                        ));
                    }
                    Ok(_) => {}
                    Err(e) => return Err(std::io::Error::other(e)),
                }
            }
            // last: nothing above needs a denied syscall
            seccompiler::apply_filter(&seccomp).map_err(std::io::Error::other)?;
            Ok(())
        });
    }

    let start = Instant::now();
    let mut child = command
        .spawn()
        .with_context(|| format!("failed to spawn `{program}`"))?;
    let pgid = child.id() as i32;

    let cap = opts.max_output;
    let out_t = reader(child.stdout.take().expect("piped stdout"), cap);
    let err_t = reader(child.stderr.take().expect("piped stderr"), cap);

    let deadline = Duration::from_secs(opts.timeout_secs);
    let mut timed_out = false;
    let status = loop {
        if let Some(st) = child.try_wait()? {
            break Some(st);
        }
        if start.elapsed() >= deadline {
            timed_out = true;
            break None;
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    // Kill everything the command left behind (and the command itself on
    // timeout), then reap it all. This also closes every copy of the
    // output pipes, so the reader threads reach EOF.
    let killed_leftovers = kill_tree(pgid, &mut child, status.is_none());
    let status = match status {
        Some(s) => s,
        None => child.wait()?,
    };
    let duration_ms = start.elapsed().as_millis() as u64;
    let (stdout, t1) = out_t.join().unwrap_or_default();
    let (stderr, t2) = err_t.join().unwrap_or_default();

    Ok(ExecResult {
        exit_code: if timed_out { None } else { status.code() },
        signal: if timed_out { None } else { status.signal() },
        timed_out,
        duration_ms,
        stdout: String::from_utf8_lossy(&stdout).into_owned(),
        stderr: String::from_utf8_lossy(&stderr).into_owned(),
        truncated: t1 || t2,
        landlock_abi: abi,
        fs_sandboxed: abi >= 1,
        network: allow_net,
        killed_leftovers,
    })
}

/// Read a pipe to EOF on its own thread, keeping at most `cap` bytes
/// (the rest is read and dropped so the writer never blocks).
fn reader<R: Read + Send + 'static>(
    mut r: R,
    cap: usize,
) -> std::thread::JoinHandle<(Vec<u8>, bool)> {
    std::thread::spawn(move || {
        let mut kept = Vec::new();
        let mut truncated = false;
        let mut buf = [0u8; 64 * 1024];
        loop {
            match r.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    let room = cap.saturating_sub(kept.len());
                    if n > room {
                        truncated = true;
                    }
                    kept.extend_from_slice(&buf[..n.min(room)]);
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        (kept, truncated)
    })
}

/// Pids whose parent is `ppid` (from /proc).
fn children_of(ppid: i32) -> Vec<i32> {
    let Ok(rd) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for e in rd.flatten() {
        let Some(pid) = e.file_name().to_str().and_then(|s| s.parse::<i32>().ok()) else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        // "pid (comm) state ppid ...": comm may hold spaces and ')'
        let Some(rest) = stat.rfind(')').map(|i| &stat[i + 1..]) else {
            continue;
        };
        let mut f = rest.split_whitespace();
        let _state = f.next();
        if f.next().and_then(|p| p.parse::<i32>().ok()) == Some(ppid) {
            out.push(pid);
        }
    }
    out
}

/// Kill the command's process group (and the command when `kill_main`),
/// then every remaining descendant: as subreaper we inherit orphans, so we
/// kill and reap our children until none but the command itself is left.
/// Returns how many leftover processes (besides the command) were killed.
fn kill_tree(pgid: i32, child: &mut Child, kill_main: bool) -> usize {
    // SAFETY: kill(2) with a negative pid signals the whole process group.
    unsafe {
        libc::kill(-pgid, libc::SIGKILL);
    }
    if kill_main {
        let _ = child.kill();
    }
    let me = std::process::id() as i32;
    let main_pid = child.id() as i32;
    let mut killed = std::collections::HashSet::new();
    for _ in 0..1000 {
        let kids: Vec<i32> = children_of(me)
            .into_iter()
            .filter(|p| *p != main_pid)
            .collect();
        if kids.is_empty() {
            break;
        }
        for k in kids {
            // SAFETY: SIGKILL then reap our own (re-parented) child.
            unsafe {
                libc::kill(k, libc::SIGKILL);
                let mut st = 0;
                libc::waitpid(k, &mut st, 0);
            }
            killed.insert(k);
        }
    }
    killed.len()
}

/// Lock the calling process down for good: read-only access to `ro`,
/// read-write to `rw`, no network, no `ptrace`, no signals to others. Survives `execve`. Used by
/// the language kits' worker (`sieve __kit-jail`), which is single-threaded.
/// Fails if the kernel cannot enforce it.
pub fn lock_down_self(ro: &[PathBuf], rw: &[PathBuf]) -> anyhow::Result<()> {
    let abi = landlock_abi_version();
    if abi < 1 {
        bail!("this Linux kernel does not offer Landlock (needs 5.13 or newer), so cell code cannot be locked down");
    }
    let seccomp = build_seccomp(false, Some(std::process::id()))?;
    // SAFETY: prctl with integer arguments only.
    if unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    match apply_landlock(ro, rw, abi, false) {
        Ok(RulesetStatus::NotEnforced) => bail!("Landlock rules were not enforced"),
        Ok(_) => {}
        Err(e) => bail!(e),
    }
    seccompiler::apply_filter(&seccomp).map_err(|e| anyhow::anyhow!("seccomp: {e}"))
}

fn apply_landlock(
    ro_paths: &[PathBuf],
    rw_paths: &[PathBuf],
    kernel_abi: i32,
    allow_net: bool,
) -> Result<RulesetStatus, String> {
    let abi = ABI::V3;
    let mut base = Ruleset::default()
        .handle_access(AccessFs::from_all(abi))
        .map_err(|e| format!("landlock handle_access: {e}"))?;
    if !allow_net && kernel_abi >= 4 {
        // Second layer behind seccomp: no TCP bind/connect at all.
        base = base
            .handle_access(AccessNet::from_all(ABI::V4))
            .map_err(|e| format!("landlock handle_access net: {e}"))?;
    }
    let mut ruleset = base.create().map_err(|e| format!("landlock create: {e}"))?;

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

    let st = ruleset
        .restrict_self()
        .map_err(|e| format!("landlock restrict_self: {e}"))?;
    Ok(st.ruleset)
}
