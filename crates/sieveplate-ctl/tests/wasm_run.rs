//! `sieve run` with a WebAssembly cell: the documented example, as is
//! (only its port and its timer are changed, for the test's sake).

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use sieveplate_core::Port;
use sieveplate_engine::{Host, HostConfig};

fn examples() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples")
}

fn dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("sp-wasm-run-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn sieve(args: &[&str], spec: &Path, root: &Path) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_sieve"));
    c.args(args)
        .arg("-f")
        .arg(spec)
        .arg("--root")
        .arg(root)
        .env("SIEVE_WASM_MODULE_DIRS", examples().join("cells"));
    c
}

/// Run the system for a while, stop it with Ctrl-C, and read the counter.
fn run_and_count(spec: &Path, root: &Path) -> u64 {
    let mut child = sieve(&["run"], spec, root)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut out = BufReader::new(child.stdout.take().unwrap()).lines();
    let running = out.any(|l| l.unwrap().contains("Sieveplate running"));
    if !running {
        let o = child.wait_with_output().unwrap();
        panic!("sieve run: {}", String::from_utf8_lossy(&o.stderr));
    }
    std::thread::sleep(Duration::from_millis(1500));
    let stop = Command::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status();
    assert!(stop.unwrap().success());
    let rest: Vec<String> = out.map(Result::unwrap).collect();
    assert!(child.wait().unwrap().success(), "{rest:?}");

    std::env::set_var("SIEVE_WASM_MODULE_DIRS", examples().join("cells"));
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let h = Host::start(
            HostConfig {
                host: "wasm-demo".into(),
                vats: vec!["core".into()],
                mailbox_capacity: 64,
                worker_exe: None,
                drain_on_shutdown: true,
                max_blocked_senders_per_vat: 64,
            },
            root,
        )
        .unwrap();
        let rep = h.recover_cells().await.unwrap();
        let n = h
            .fabric
            .call(
                Port::new("wasm-demo", "core", "counter"),
                "get",
                vec![],
                Duration::from_secs(30),
            )
            .await;
        h.shutdown().await;
        assert!(rep.is_clean(), "{rep:?}");
        u64::from_le_bytes(n.unwrap()[..8].try_into().unwrap())
    })
}

#[test]
fn the_documented_wasm_example_runs_and_keeps_its_state() {
    let d = dir("example");
    let text = std::fs::read_to_string(examples().join("system-wasm.toml"))
        .unwrap()
        .replace("127.0.0.1:7790", "127.0.0.1:0")
        .replace("period_ms = 1000", "period_ms = 50");
    let spec = d.join("system.toml");
    std::fs::write(&spec, text).unwrap();
    let root = d.join("root");
    let first = run_and_count(&spec, &root);
    assert!(first > 0, "the timer's messages never reached the cell");
    let second = run_and_count(&spec, &root);
    assert!(second > first, "{second} after {first}: state lost");
    let _ = std::fs::remove_dir_all(&d);
}

/// The plan's hash covers the module: same file, same plan; other module,
/// other plan; and a module that cannot be found is named.
#[test]
fn the_plan_covers_the_module() {
    let d = dir("plan");
    let root = d.join("root");
    std::fs::create_dir_all(root.join("modules")).unwrap();
    let module = root.join("modules/m.wasm");
    let spec = d.join("system.toml");
    let text = "[system]\nname = \"p\"\n[[cell]]\nname = \"c\"\ntemplate = \"wasm:m.wasm\"\n";
    std::fs::write(&spec, text).unwrap();
    let plan = || {
        let o = sieve(&["plan"], &spec, &root).output().unwrap();
        let (out, err) = (
            String::from_utf8(o.stdout).unwrap(),
            String::from_utf8(o.stderr).unwrap(),
        );
        o.status
            .success()
            .then(|| out.lines().next().unwrap().to_string())
            .ok_or(err)
    };
    let e = plan().unwrap_err();
    assert!(e.contains("core/c") && e.contains("m.wasm"), "{e}");
    std::fs::copy(examples().join("cells/counter.wasm"), &module).unwrap();
    let one = plan().unwrap();
    assert_eq!(one, plan().unwrap());
    std::fs::copy(examples().join("cells/replay-kit.wasm"), &module).unwrap();
    assert_ne!(one, plan().unwrap());

    // A cluster node says at once that it cannot run a cell of its own.
    std::fs::remove_file(&module).unwrap();
    let cluster = format!(
        "{text}isolation = \"wasm\"\n[cluster]\nnode = \"n1\"\nbucket = \"fs:{}\"\n",
        d.join("bucket").display()
    );
    std::fs::write(&spec, cluster).unwrap();
    let o = sieve(&["run"], &spec, &root).output().unwrap();
    let e = String::from_utf8_lossy(&o.stderr).to_string();
    assert!(!o.status.success() && e.contains("m.wasm"), "{e}");
    let _ = std::fs::remove_dir_all(&d);
}
