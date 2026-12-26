//! SA-15 regression tests (harness = false: the binary re-executes itself).
//!
//! * `__probe --sandbox <json>`: apply the sandbox, then attempt risky
//!   syscalls and print one JSON line with the errno of each.
//! * `__worker --sandbox <json>`: a real jailed worker (builtin cells).
//! * no args: the test driver.
//!
//! Set `SIEVE_REQUIRE_USERNS=1` to fail (instead of checking the fallback
//! report) when unprivileged user namespaces are unavailable.

// The sandbox is Linux-only (seccomp, Landlock, namespaces).
#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("sandbox_enforced: skipped, process-cell sandboxing needs Linux");
}

#[cfg(target_os = "linux")]
fn main() {
    imp::main()
}

#[cfg(target_os = "linux")]
mod imp {
    use std::collections::BTreeMap;

    use sieveplate_jail::parent::{jailed_command, namespace_support, spawn_worker};
    use sieveplate_jail::sandbox::{self, SandboxPolicy, SandboxReport, NAMESPACE_KINDS};

    /// Raw syscall returning `Ok(ret)` or `Err(errno)`.
    fn sys(nr: i64, a: [usize; 6]) -> Result<i64, i32> {
        // SAFETY: test-only probe. Every call below passes integer arguments
        // or NULL/an fd we own; the syscalls that could touch memory (mmap,
        // mprotect, munmap) only operate on a fresh anonymous mapping.
        let rc = unsafe { libc::syscall(nr, a[0], a[1], a[2], a[3], a[4], a[5]) };
        if rc == -1 {
            Err(std::io::Error::last_os_error().raw_os_error().unwrap_or(0))
        } else {
            Ok(rc)
        }
    }

    fn probe(policy: &SandboxPolicy) {
        let anon = (libc::MAP_PRIVATE | libc::MAP_ANONYMOUS) as usize;
        let rw = (libc::PROT_READ | libc::PROT_WRITE) as usize;
        // As an allocator does that sets address space aside at start.
        let aside = anon | libc::MAP_NORESERVE as usize;
        sys(libc::SYS_mmap, [0, 1 << 30, rw, aside, usize::MAX, 0]).expect("1 GiB set aside");
        let report = sandbox::apply_self(policy).expect("apply_self");
        let rx = (libc::PROT_READ | libc::PROT_EXEC) as usize;
        let mut r: BTreeMap<&str, Result<i64, i32>> = BTreeMap::new();
        let page = sys(libc::SYS_mmap, [0, 4096, rw, anon, usize::MAX, 0]);
        r.insert("mmap_rw", page.map(|_| 0));
        r.insert(
            "mmap_exec",
            sys(libc::SYS_mmap, [0, 4096, rx, anon, usize::MAX, 0]).map(|_| 0),
        );
        if let Ok(addr) = page {
            r.insert(
                "mprotect_exec",
                sys(libc::SYS_mprotect, [addr as usize, 4096, rx, 0, 0, 0]),
            );
            r.insert(
                "mprotect_none",
                sys(libc::SYS_mprotect, [addr as usize, 4096, 0, 0, 0, 0]),
            );
        }
        let cap = (policy.max_mem_mib as usize) << 20;
        for (what, len) in [("mmap_half_cap", cap / 2), ("mmap_over_cap", cap)] {
            let got = sys(libc::SYS_mmap, [0, len, rw, aside, usize::MAX, 0]);
            r.insert(what, got.map(|_| 0));
        }
        r.insert(
            "fcntl_getfd",
            sys(libc::SYS_fcntl, [1, libc::F_GETFD as usize, 0, 0, 0, 0]).map(|_| 0),
        );
        r.insert(
            "fcntl_dupfd",
            sys(libc::SYS_fcntl, [1, libc::F_DUPFD as usize, 10, 0, 0, 0]),
        );
        r.insert(
            "ioctl",
            sys(libc::SYS_ioctl, [1, libc::TIOCGWINSZ as usize, 0, 0, 0, 0]),
        );
        r.insert(
            "clone_newuser",
            sys(
                libc::SYS_clone,
                [libc::CLONE_NEWUSER as usize, 0, 0, 0, 0, 0],
            ),
        );
        r.insert(
            "unshare",
            sys(
                libc::SYS_unshare,
                [libc::CLONE_NEWNET as usize, 0, 0, 0, 0, 0],
            ),
        );
        r.insert(
            "socket",
            sys(
                libc::SYS_socket,
                [
                    libc::AF_INET as usize,
                    libc::SOCK_STREAM as usize,
                    0,
                    0,
                    0,
                    0,
                ],
            ),
        );
        let out = serde_json::json!({ "report": report, "results": r });
        println!("{out}");
    }

    fn policy_arg(args: &[String]) -> SandboxPolicy {
        let i = args
            .iter()
            .position(|a| a == "--sandbox")
            .expect("--sandbox");
        serde_json::from_str(&args[i + 1]).expect("policy json")
    }

    fn run_probe(policy: &SandboxPolicy) -> (SandboxReport, BTreeMap<String, Result<i64, i32>>) {
        let exe = std::env::current_exe().unwrap();
        let (mut cmd, policy) = jailed_command(&exe, &["__probe"], policy);
        let out = cmd
            .args(["--sandbox", &serde_json::to_string(&policy).unwrap()])
            .env_clear()
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success(),
            "probe failed: {stdout} {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let v: serde_json::Value = serde_json::from_str(stdout.lines().last().unwrap()).unwrap();
        (
            serde_json::from_value(v["report"].clone()).unwrap(),
            serde_json::from_value(v["results"].clone()).unwrap(),
        )
    }

    fn check(name: &str, ok: bool, detail: impl std::fmt::Debug) -> bool {
        println!("test {name} ... {}", if ok { "ok" } else { "FAILED" });
        if !ok {
            println!("  detail: {detail:?}");
        }
        ok
    }

    fn driver() {
        let require = std::env::var("SIEVE_REQUIRE_USERNS").is_ok_and(|v| v == "1");
        let support = namespace_support();
        println!("namespace support: {support:?}");
        let mut all = true;

        // 1. denied calls are denied, needed calls still work.
        let (report, r) = run_probe(&SandboxPolicy::default());
        let eperm = Err(libc::EPERM);
        for k in [
            "mmap_exec",
            "mprotect_exec",
            "fcntl_dupfd",
            "ioctl",
            "clone_newuser",
            "unshare",
            "socket",
        ] {
            all &= check(
                &format!("sa15_denied_{k}"),
                r.get(k) == Some(&eperm),
                r.get(k),
            );
        }
        all &= check(
            "memory_cap_holds",
            r.get("mmap_over_cap") == Some(&Err(libc::ENOMEM)),
            r.get("mmap_over_cap"),
        );
        // (The second: whatever was set aside before the cap was put on.)
        for k in ["mmap_rw", "mmap_half_cap", "mprotect_none", "fcntl_getfd"] {
            all &= check(
                &format!("sa15_allowed_{k}"),
                matches!(r.get(k), Some(Ok(_))),
                r.get(k),
            );
        }
        all &= check(
            "sa15_report_lists_arg_filters",
            report.seccomp_enforced && report.seccomp_arg_filters.len() == 3,
            &report,
        );

        // 2. the report lists namespaces (or the fallback reason).
        let want: Vec<String> = NAMESPACE_KINDS.iter().map(|s| s.to_string()).collect();
        match &support {
            Ok(_) => {
                all &= check(
                    "sa15_report_lists_namespaces",
                    report.namespaces == want && report.namespace_note.is_empty(),
                    &report,
                )
            }
            Err(why) => {
                all &= check("sa15_userns_required", !require, why);
                all &= check(
                    "sa15_fallback_reason_reported",
                    report.namespaces.is_empty()
                        && report.namespace_note.starts_with("fallback")
                        && report.namespace_note.contains(why.as_str()),
                    &report,
                );
            }
        }
        let off = SandboxPolicy {
            namespaces: false,
            ..SandboxPolicy::default()
        };
        let (rep_off, _) = run_probe(&off);
        all &= check(
            "sa15_namespaces_disabled_reported",
            rep_off.namespaces.is_empty() && rep_off.namespace_note == "disabled by policy",
            &rep_off,
        );

        // 3. a real worker through the production spawn path runs a cell.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let exe = std::env::current_exe().unwrap();
        let res = rt.block_on(async {
            let (h, _rx) = spawn_worker(
                &exe,
                "builtin:counter",
                None,
                vec![],
                &SandboxPolicy::default(),
            )
            .await?;
            let rep: SandboxReport = serde_json::from_str(&h.sandbox_report).unwrap();
            h.kill();
            Ok::<_, sieveplate_core::CellError>(rep)
        });
        all &= check(
            "sa15_worker_spawn_path_reports_namespaces",
            matches!(&res, Ok(rep) if rep.seccomp_enforced
            && (rep.namespaces == want) == support.is_ok()),
            &res,
        );

        if !all {
            std::process::exit(1);
        }
        println!("test result: ok");
    }

    pub fn main() {
        let args: Vec<String> = std::env::args().collect();
        // cargo-nextest lists tests with `--list --format terse` and then runs
        // each with `--exact <name>`: report this harness-less binary as one
        // test named `sandbox_enforced` (it has no ignored tests).
        if args.iter().any(|a| a == "--list") {
            if !args.iter().any(|a| a == "--ignored") {
                println!("sandbox_enforced: test");
            }
            return;
        }
        match args.get(1).map(String::as_str) {
            Some("__probe") => probe(&policy_arg(&args)),
            Some("__worker") => {
                let policy = policy_arg(&args);
                let registry = sieveplate_cells::builtin_registry();
                let mut stdin = std::io::stdin();
                if let Err(e) = sieveplate_jail::run_worker(&registry, &policy, &mut stdin) {
                    eprintln!("worker: {e}");
                    std::process::exit(1);
                }
            }
            _ => driver(),
        }
    }
}
