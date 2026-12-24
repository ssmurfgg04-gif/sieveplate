//! Worker processes: start, talk, time out, kill, start again.

use std::collections::HashMap;
use std::ffi::OsString;
use std::os::fd::AsRawFd;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::{mpsc, oneshot, Semaphore};

use super::proto::{Code, FromWorker, KitError, Manifest, ToWorker, VERSION};

/// The descriptor a worker finds its socket on.
const WORKER_FD: i32 = 3;
/// Longest line a worker may send (a cell's whole state is one line).
const MAX_LINE: usize = 32 << 20;
/// Environment a cell worker keeps. No secrets: everything else is dropped.
const KEEP_ENV: &[&str] = &[
    "PATH",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TZ",
    "PYTHONPATH",
    "VIRTUAL_ENV",
    "NODE_PATH",
    "SYSTEMROOT",
    "__CF_USER_TEXT_ENCODING",
];

const NO_JAIL: &str = "cell code cannot be locked down on this machine (reason above). \
    --no-sandbox runs it anyway, with your own access to files and the network";

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Runs handlers. Locked down.
    Cells,
    /// Runs outside functions, with the app's normal rights.
    Outside,
}

/// How to start this app's workers.
pub struct Launch {
    pub cmd: Vec<OsString>,
    /// Folders cell code may read.
    pub ro: Vec<PathBuf>,
    pub sandbox: bool,
    pub start_timeout: Duration,
}

type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<FromWorker>>>>;

/// One running worker.
pub struct Proc {
    tx: mpsc::UnboundedSender<Vec<u8>>,
    pending: Pending,
    dead: Arc<AtomicBool>,
    pid: i32,
}

impl Drop for Proc {
    fn drop(&mut self) {
        self.kill();
    }
}

fn crashed(m: impl Into<String>) -> KitError {
    KitError::new(Code::Crashed, m)
}

impl Proc {
    pub fn is_dead(&self) -> bool {
        self.dead.load(Ordering::SeqCst)
    }

    /// Kill the worker and everything it started.
    pub fn kill(&self) {
        if !self.dead.swap(true, Ordering::SeqCst) {
            // SAFETY: the worker leads its own process group (see `start`);
            // it is reaped only after `dead` is set by the waiter task.
            unsafe {
                libc::kill(-self.pid, libc::SIGKILL);
            }
        }
    }

    pub async fn start(l: &Launch, role: Role) -> Result<(Proc, Manifest), KitError> {
        let (ours, theirs) = std::os::unix::net::UnixStream::pair()
            .map_err(|e| crashed(format!("cannot create a socket: {e}")))?;
        let mut c = match (role, l.sandbox) {
            (Role::Cells, true) => {
                let exe = std::env::current_exe()
                    .map_err(|e| crashed(format!("cannot find the sieve program: {e}")))?;
                let mut c = tokio::process::Command::new(exe);
                c.arg("__kit-jail");
                for p in &l.ro {
                    c.arg("--ro").arg(p);
                }
                c.arg("--").args(&l.cmd);
                c
            }
            _ => {
                let mut c = tokio::process::Command::new(&l.cmd[0]);
                c.args(&l.cmd[1..]);
                c
            }
        };
        if role == Role::Cells {
            c.env_clear();
            for k in KEEP_ENV {
                if let Some(v) = std::env::var_os(k) {
                    c.env(k, v);
                }
            }
            c.env("PYTHONDONTWRITEBYTECODE", "1");
        } else {
            // The API token opens every cell; outside code gets it only by
            // being given it on purpose.
            c.env_remove(super::TOKEN_ENV);
        }
        c.env(
            "SIEVEPLATE_ROLE",
            match role {
                Role::Cells => "cells",
                Role::Outside => "outside",
            },
        );
        c.stdin(Stdio::null()).process_group(0).kill_on_drop(true);
        let fd = theirs.as_raw_fd();
        // SAFETY: only async-signal-safe calls between fork and exec.
        unsafe {
            c.pre_exec(move || {
                #[cfg(target_os = "linux")]
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0);
                let ok = if fd == WORKER_FD {
                    libc::fcntl(fd, libc::F_SETFD, 0)
                } else {
                    libc::dup2(fd, WORKER_FD)
                };
                // The host's own stdout stays clean: app prints go to stderr.
                if ok < 0 || libc::dup2(2, 1) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = c
            .spawn()
            .map_err(|e| crashed(format!("cannot start {}: {e}", l.cmd[0].to_string_lossy())))?;
        drop(theirs);
        let pid = child.id().unwrap_or(0) as i32;
        let sock = ours
            .set_nonblocking(true)
            .and_then(|()| UnixStream::from_std(ours))
            .map_err(|e| crashed(format!("worker socket: {e}")))?;
        let (rd, wr) = sock.into_split();
        let (tx, rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let (app_tx, app_rx) = oneshot::channel();
        let p = Proc {
            tx,
            pending: Arc::default(),
            dead: Arc::new(AtomicBool::new(false)),
            pid,
        };
        tokio::spawn(write_loop(wr, rx));
        tokio::spawn(read_loop(rd, p.pending.clone(), p.dead.clone(), app_tx));
        // Reaps the worker; its exit status explains a failed start.
        let status = tokio::spawn(async move {
            let s = child.wait().await.ok();
            // Anything it left behind goes too.
            // SAFETY: signals the worker's own process group.
            unsafe {
                libc::kill(-pid, libc::SIGKILL);
            }
            s
        });
        let hello = match tokio::time::timeout(l.start_timeout, app_rx).await {
            Ok(Ok(m)) => m,
            Ok(Err(_)) => {
                let s = tokio::time::timeout(Duration::from_secs(2), status).await;
                let s = s.ok().and_then(|r| r.ok()).flatten();
                if s.and_then(|c| c.code()) == Some(super::jail::EXIT_UNSUPPORTED) {
                    return Err(KitError::new(Code::Unavailable, NO_JAIL));
                }
                return Err(crashed(match s {
                    Some(c) => format!("the app stopped while loading ({c})"),
                    None => "the app stopped while loading".into(),
                }));
            }
            Err(_) => {
                return Err(crashed(format!(
                    "the app did not finish loading in {} s",
                    l.start_timeout.as_secs()
                )))
            }
        };
        match hello {
            FromWorker::App { v, app } if v == VERSION => {
                app.check().map_err(|e| KitError::new(Code::Invalid, e))?;
                Ok((p, app))
            }
            FromWorker::App { v, .. } => Err(KitError::new(
                Code::Invalid,
                format!(
                    "this kit speaks protocol {v}, this sieve speaks {VERSION}: \
                     update both to the same release"
                ),
            )),
            _ => Err(crashed("the app answered before introducing itself")),
        }
    }

    /// Send a request and wait for its answer. A worker that does not
    /// answer in time is killed when `kill` is set.
    pub async fn ask(
        &self,
        id: u64,
        msg: &ToWorker<'_>,
        timeout: Duration,
        kill: bool,
    ) -> Result<FromWorker, KitError> {
        let mut line = serde_json::to_vec(msg)
            .map_err(|e| KitError::new(Code::Failed, format!("encoding the message: {e}")))?;
        line.push(b'\n');
        let (tx, rx) = oneshot::channel();
        lock(&self.pending).insert(id, tx);
        // Checked after the insert: the reader empties `pending` once dead.
        if self.is_dead() || self.tx.send(line).is_err() {
            lock(&self.pending).remove(&id);
            return Err(crashed("the app's worker process stopped"));
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(m)) => Ok(m),
            Ok(Err(_)) => Err(crashed("the app's worker process stopped")),
            Err(_) => {
                lock(&self.pending).remove(&id);
                if kill {
                    self.kill();
                }
                Err(KitError::new(
                    if kill { Code::Crashed } else { Code::Timeout },
                    format!("no answer after {} ms", timeout.as_millis()),
                ))
            }
        }
    }
}

pub fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

async fn write_loop(
    mut wr: tokio::net::unix::OwnedWriteHalf,
    mut rx: mpsc::UnboundedReceiver<Vec<u8>>,
) {
    while let Some(l) = rx.recv().await {
        if wr.write_all(&l).await.is_err() {
            break;
        }
    }
}

async fn read_loop(
    mut rd: tokio::net::unix::OwnedReadHalf,
    pending: Pending,
    dead: Arc<AtomicBool>,
    app: oneshot::Sender<FromWorker>,
) {
    let mut app = Some(app);
    let mut buf: Vec<u8> = Vec::with_capacity(16 << 10);
    let mut seen = 0;
    'read: loop {
        match rd.read_buf(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        while let Some(i) = buf[seen..].iter().position(|b| *b == b'\n') {
            let end = seen + i;
            let msg = serde_json::from_slice::<FromWorker>(&buf[..end]);
            buf.drain(..=end);
            seen = 0;
            let msg = match msg {
                Ok(m) => m,
                Err(e) => {
                    tracing::error!(error = %e, "the app's worker sent a line that is not the kit protocol");
                    break 'read;
                }
            };
            let id = match &msg {
                FromWorker::App { .. } => {
                    if let Some(a) = app.take() {
                        let _ = a.send(msg);
                    }
                    continue;
                }
                FromWorker::Ok { id, .. } | FromWorker::Err { id, .. } => *id,
            };
            if let Some(tx) = lock(&pending).remove(&id) {
                let _ = tx.send(msg);
            }
        }
        seen = buf.len();
        if seen > MAX_LINE {
            tracing::error!("the app's worker sent a line over {MAX_LINE} bytes");
            break;
        }
    }
    dead.store(true, Ordering::SeqCst);
    // Dropping the senders fails everyone who waits.
    lock(&pending).clear();
}

/// The cell workers: each runs one message at a time.
pub struct CellPool {
    launch: Arc<Launch>,
    app: Manifest,
    slots: Vec<Mutex<Option<Arc<Proc>>>>,
    free: Mutex<Vec<usize>>,
    permits: Semaphore,
    ids: AtomicU64,
    turn_timeout: Duration,
}

impl CellPool {
    pub async fn start(
        launch: Arc<Launch>,
        n: usize,
        turn_timeout: Duration,
    ) -> Result<CellPool, KitError> {
        let (first, app) = Proc::start(&launch, Role::Cells).await?;
        let mut slots: Vec<Mutex<Option<Arc<Proc>>>> = vec![Mutex::new(Some(Arc::new(first)))];
        slots.resize_with(n.max(1), || Mutex::new(None));
        Ok(CellPool {
            launch,
            app,
            free: Mutex::new((0..slots.len()).rev().collect()),
            permits: Semaphore::new(slots.len()),
            slots,
            ids: AtomicU64::new(1),
            turn_timeout,
        })
    }

    pub fn app(&self) -> &Manifest {
        &self.app
    }

    pub fn turn_timeout(&self) -> Duration {
        self.turn_timeout
    }

    pub async fn turn<'a>(
        &self,
        make: impl FnOnce(u64) -> ToWorker<'a>,
    ) -> Result<FromWorker, KitError> {
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| KitError::new(Code::Unavailable, "shutting down"))?;
        let i = lock(&self.free).pop().expect("a permit means a free slot");
        let _back = PutBack(&self.free, i);
        let live = lock(&self.slots[i]).clone().filter(|p| !p.is_dead());
        let p = match live {
            Some(p) => p,
            None => {
                let (p, app) = Proc::start(&self.launch, Role::Cells).await?;
                if app != self.app {
                    return Err(crashed(
                        "the app's code changed while it was running: stop it and run it again",
                    ));
                }
                let p = Arc::new(p);
                *lock(&self.slots[i]) = Some(p.clone());
                p
            }
        };
        let id = self.ids.fetch_add(1, Ordering::Relaxed);
        p.ask(id, &make(id), self.turn_timeout, true).await
    }

    pub fn stop(&self) {
        self.permits.close();
        for s in &self.slots {
            lock(s).take();
        }
    }
}

struct PutBack<'a>(&'a Mutex<Vec<usize>>, usize);
impl Drop for PutBack<'_> {
    fn drop(&mut self) {
        lock(self.0).push(self.1);
    }
}

/// The one process that runs outside functions, many at a time.
pub struct Outside {
    launch: Arc<Launch>,
    app: Manifest,
    proc_: tokio::sync::Mutex<Option<Arc<Proc>>>,
    ids: AtomicU64,
    limit: Semaphore,
}

/// Outside calls running at once.
const OUTSIDE_LIMIT: usize = 64;

impl Outside {
    pub async fn start(launch: Arc<Launch>, app: Manifest) -> Result<Outside, KitError> {
        let o = Outside {
            launch,
            app,
            proc_: tokio::sync::Mutex::new(None),
            ids: AtomicU64::new(1),
            limit: Semaphore::new(OUTSIDE_LIMIT),
        };
        if !o.app.outside.is_empty() {
            o.live().await?;
        }
        Ok(o)
    }

    async fn live(&self) -> Result<Arc<Proc>, KitError> {
        let mut g = self.proc_.lock().await;
        if let Some(p) = g.as_ref().filter(|p| !p.is_dead()) {
            return Ok(p.clone());
        }
        let (p, app) = Proc::start(&self.launch, Role::Outside).await?;
        if app != self.app {
            return Err(KitError::new(
                Code::Invalid,
                "the app declares different cells or functions when it runs outside the \
                 sandbox: its declarations must not depend on the environment",
            ));
        }
        let p = Arc::new(p);
        *g = Some(p.clone());
        Ok(p)
    }

    pub async fn run(
        &self,
        func: &str,
        args: &serde_json::value::RawValue,
        call_id: &str,
    ) -> Result<Box<serde_json::value::RawValue>, KitError> {
        let f =
            self.app.outside.get(func).ok_or_else(|| {
                KitError::new(Code::Unknown, format!("no outside function {func}"))
            })?;
        let _p = self
            .limit
            .acquire()
            .await
            .map_err(|_| KitError::new(Code::Unavailable, "shutting down"))?;
        let p = self.live().await?;
        let id = self.ids.fetch_add(1, Ordering::Relaxed);
        let msg = ToWorker::Run {
            id,
            func,
            args,
            call_id,
        };
        match p
            .ask(id, &msg, Duration::from_millis(f.timeout_ms), false)
            .await?
        {
            FromWorker::Ok { result, .. } => Ok(result.unwrap_or_else(super::proto::null)),
            FromWorker::Err { error, code, .. } => Err(KitError::new(code.into(), error)),
            FromWorker::App { .. } => Err(crashed("the app introduced itself twice")),
        }
    }

    pub async fn stop(&self) {
        self.limit.close();
        self.proc_.lock().await.take();
    }
}
