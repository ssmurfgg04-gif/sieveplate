//! Parent side of the jail: spawn, supervise, and mediate worker processes.
//!
//! [`spawn_worker`] launches a `sieve __worker` child with empty
//! environment and pipes as its only I/O. The pump threads bridge those
//! blocking pipes into async channels:
//! - child → parent envelopes are capability-checked at the *engine*
//!   boundary (the parent owns the CapTable; the OS sandbox bounds the
//!   process itself);
//! - parent → child envelopes ride the same pipe;
//! - child death (crash / seccomp kill / OOM) is observed as pipe EOF and
//!   surfaced through [`JailProc::is_dead`], so in-flight calls FAIL
//!   instead of hanging.

use std::io::Write as _;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;

use crate::proto::{recv_frame, send_frame, ParentToWorker, WorkerToParent};
use crate::sandbox::SandboxPolicy;
use sieveplate_core::CellError;

/// A running jailed worker.
pub struct JailProc {
    pub stdin_tx: mpsc::Sender<ParentToWorker>,
    /// JSON `SandboxReport` from the worker's first `Ready` (empty until
    /// the sandbox-applied handshake completes).
    pub sandbox_report: String,
    child: Arc<Mutex<Option<Child>>>,
    /// Set when the pipe to the worker breaks (worker died).
    dead: Arc<AtomicBool>,
}

impl JailProc {
    pub fn is_dead(&self) -> bool {
        self.dead.load(Ordering::SeqCst)
    }

    /// Kill the child (best effort) — used by scale-to-zero and destroy.
    pub fn kill(&self) {
        if let Some(child) = self
            .child
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Spawn `exe __worker` with the given template + optional restored state.
/// Returns the handle plus a receiver of everything the worker emits.
pub async fn spawn_process_only(
    exe: &std::path::Path,
    policy: &SandboxPolicy,
) -> Result<(JailProc, mpsc::Receiver<WorkerToParent>), CellError> {
    let mut cmd = Command::new(exe);
    cmd.args([
        "__worker",
        "--sandbox",
        serde_json::to_string(policy)
            .map_err(|e| CellError::Other(e.to_string()))?
            .as_str(),
    ])
    .env_clear()
    // The worker gets NO ambient environment: no HOME, no TMPDIR, no PATH.
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|e| CellError::Other(format!("worker spawn failed: {e}")))?;

    let mut stdin: std::process::ChildStdin = child
        .stdin
        .take()
        .ok_or_else(|| CellError::Other("no worker stdin".into()))?;
    let mut stdout: std::process::ChildStdout = child
        .stdout
        .take()
        .ok_or_else(|| CellError::Other("no worker stdout".into()))?;

    // Drain worker stderr on a thread: the pipe is never read otherwise,
    // so a chatty/faulting worker would block on a full 64KiB pipe buffer
    // and hang its caller until timeout. Lines forward to tracing at WARN
    // (stdout remains the protocol channel).
    if let Some(mut stderr) = child.stderr.take() {
        std::thread::spawn(move || {
            use std::io::{BufRead, BufReader};
            let mut reader = BufReader::new(&mut stderr);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => tracing::warn!(target: "worker_stderr", "{}", line.trim_end()),
                }
            }
        });
    }

    let dead = Arc::new(AtomicBool::new(false));

    // Writer thread: tokio channel → blocking pipe writes.
    let (stdin_tx, mut stdin_rx) = mpsc::channel::<ParentToWorker>(256);
    {
        let dead_w = Arc::clone(&dead);
        std::thread::spawn(move || {
            while let Some(msg) = stdin_rx.blocking_recv() {
                let mut buf = Vec::new();
                if send_frame(&mut buf, &msg).is_err() {
                    break;
                }
                if stdin.write_all(&buf).is_err() {
                    break;
                }
            }
            dead_w.store(true, Ordering::SeqCst);
        });
    }

    // Reader thread: blocking pipe reads → tokio channel.
    let (out_tx, mut out_rx) = mpsc::channel::<WorkerToParent>(1024);
    {
        let dead_r = Arc::clone(&dead);
        std::thread::spawn(move || {
            loop {
                match recv_frame(&mut stdout) {
                    Ok(Some(msg)) => {
                        if out_tx.blocking_send(msg).is_err() {
                            break;
                        }
                    }
                    Ok(None) => break, // EOF: worker gone
                    Err(_) => break,
                }
            }
            dead_r.store(true, Ordering::SeqCst);
        });
    }

    let mut handle = JailProc {
        stdin_tx,
        sandbox_report: String::new(),
        child: Arc::new(Mutex::new(Some(child))),
        dead,
    };
    // First Ready: sandbox applied, before any cell code or Init.
    match tokio::time::timeout(std::time::Duration::from_secs(30), out_rx.recv()).await {
        Ok(Some(WorkerToParent::Ready { report })) => {
            tracing::info!(target: "worker_sandbox", report = %report, "worker sandbox enforced");
            handle.sandbox_report = report;
            Ok((handle, out_rx))
        }
        Ok(Some(WorkerToParent::Fault { reason })) => {
            Err(CellError::Other(format!("worker fault at init: {reason}")))
        }
        Ok(Some(_)) => Err(CellError::Other("unexpected frame before Init".into())),
        Ok(None) => Err(CellError::Other("worker EOF at init".into())),
        Err(_) => Err(CellError::Other(
            "worker init timeout (waiting ready #0)".into(),
        )),
    }
}

pub async fn init_worker(
    handle: JailProc,
    mut out_rx: mpsc::Receiver<WorkerToParent>,
    template: &str,
    restore_state: Option<Vec<u8>>,
    caps: Vec<sieveplate_core::Cap>,
) -> Result<(JailProc, mpsc::Receiver<WorkerToParent>), CellError> {
    handle
        .stdin_tx
        .send(ParentToWorker::Init {
            template: template.to_string(),
            restore_state,
            caps,
        })
        .await
        .map_err(|_| CellError::Other("worker died during init".into()))?;
    match tokio::time::timeout(std::time::Duration::from_secs(30), out_rx.recv()).await {
        Ok(Some(WorkerToParent::Ready { .. })) => Ok((handle, out_rx)),
        Ok(Some(WorkerToParent::Fault { reason })) => {
            Err(CellError::Other(format!("worker fault at init: {reason}")))
        }
        Ok(Some(_)) => Err(CellError::Other("unexpected frame during init".into())),
        Ok(None) => Err(CellError::Other("worker EOF at init".into())),
        Err(_) => Err(CellError::Other(
            "worker init timeout (waiting ready #1)".into(),
        )),
    }
}

pub async fn spawn_worker(
    exe: &std::path::Path,
    template: &str,
    restore_state: Option<Vec<u8>>,
    caps: Vec<sieveplate_core::Cap>,
    policy: &SandboxPolicy,
) -> Result<(JailProc, mpsc::Receiver<WorkerToParent>), CellError> {
    let (handle, out_rx) = spawn_process_only(exe, policy).await?;
    init_worker(handle, out_rx, template, restore_state, caps).await
}
