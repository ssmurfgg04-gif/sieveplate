//! Pre-warmed pool of sandboxed [`JailProc`] workers.
//!
//! Spawning a worker (`fork + exec + seccomp + Landlock`) takes ~1.14ms.
//! [`JailPool`] keeps a bounded set of already-sandboxed, pre-`Init`
//! workers ready so callers can acquire one and immediately run
//! [`crate::parent::init_worker`].

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use sieveplate_core::CellError;
use tokio::sync::mpsc;

use crate::parent::{spawn_process_only, JailProc};
use crate::proto::WorkerToParent;
use crate::sandbox::SandboxPolicy;

/// A pre-warmed pool of [`JailProc`] workers sharing a [`SandboxPolicy`]
/// and worker binary path.
pub struct JailPool {
    size: usize,
    policy: SandboxPolicy,
    worker_bin: PathBuf,
    idle: Arc<Mutex<Vec<(JailProc, mpsc::Receiver<WorkerToParent>)>>>,
}

impl JailPool {
    /// Create a new pool with capacity `size` for `policy` and `worker_bin`.
    pub fn new(size: usize, policy: SandboxPolicy, worker_bin: impl Into<PathBuf>) -> Self {
        Self {
            size,
            policy,
            worker_bin: worker_bin.into(),
            idle: Arc::new(Mutex::new(Vec::with_capacity(size))),
        }
    }

    /// Spawn enough workers to fill the pool up to `size`.
    pub async fn prewarm(&self) -> Result<(), CellError> {
        let needed = {
            let mut guard = self.idle.lock().unwrap_or_else(|p| p.into_inner());
            guard.retain(|(proc, _)| !proc.is_dead());
            self.size.saturating_sub(guard.len())
        };

        for _ in 0..needed {
            let pair = spawn_process_only(&self.worker_bin, &self.policy).await?;
            let mut guard = self.idle.lock().unwrap_or_else(|p| p.into_inner());
            if guard.len() < self.size {
                guard.push(pair);
            } else {
                pair.0.kill();
            }
        }
        Ok(())
    }

    /// Acquire a live, pre-sandboxed worker from the pool, or spawn a fresh
    /// one if the pool is empty.
    pub async fn acquire(&self) -> Result<(JailProc, mpsc::Receiver<WorkerToParent>), CellError> {
        loop {
            let popped = {
                let mut guard = self.idle.lock().unwrap_or_else(|p| p.into_inner());
                guard.pop()
            };
            match popped {
                Some((proc, rx)) if !proc.is_dead() => return Ok((proc, rx)),
                Some((proc, _)) => proc.kill(),
                None => return spawn_process_only(&self.worker_bin, &self.policy).await,
            }
        }
    }

    /// Return a worker to the pool if it is still alive and the pool is below
    /// capacity; otherwise kill it.
    pub fn release(&self, proc: JailProc, rx: mpsc::Receiver<WorkerToParent>) {
        if proc.is_dead() {
            proc.kill();
            return;
        }
        let mut guard = self.idle.lock().unwrap_or_else(|p| p.into_inner());
        if guard.len() < self.size {
            guard.push((proc, rx));
        } else {
            proc.kill();
        }
    }

    /// Number of idle workers currently in the pool.
    pub fn available(&self) -> usize {
        self.idle
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .len()
    }
}
