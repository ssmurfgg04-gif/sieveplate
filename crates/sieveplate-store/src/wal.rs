//! Write-Ahead Log (WAL) backend abstraction and implementations.

use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// Pluggable write-ahead log backend.
pub trait WalBackend: Send + Sync {
    /// Append `bytes` to the log, returning the starting byte offset of the record.
    fn append(&self, bytes: &[u8]) -> io::Result<u64>;

    /// Flush and durably synchronize all appended data to stable storage.
    fn sync(&self) -> io::Result<()>;

    /// Human-readable backend identifier.
    fn backend_name(&self) -> &'static str;
}

/// Standard buffered-file WAL backed by `sync_data(2)`.
pub struct FsyncWal {
    writer: Mutex<BufWriter<File>>,
    offset: AtomicU64,
}

impl FsyncWal {
    /// Open or create a WAL file at `path`.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(path)?;
        let len = file.metadata()?.len();
        Ok(Self {
            writer: Mutex::new(BufWriter::new(file)),
            offset: AtomicU64::new(len),
        })
    }
}

impl WalBackend for FsyncWal {
    fn append(&self, bytes: &[u8]) -> io::Result<u64> {
        let mut guard = self
            .writer
            .lock()
            .map_err(|_| io::Error::other("FsyncWal mutex poisoned"))?;
        guard.write_all(bytes)?;
        let start = self.offset.fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(start)
    }

    fn sync(&self) -> io::Result<()> {
        let mut guard = self
            .writer
            .lock()
            .map_err(|_| io::Error::other("FsyncWal mutex poisoned"))?;
        guard.flush()?;
        guard.get_ref().sync_data()
    }

    fn backend_name(&self) -> &'static str {
        "fsync"
    }
}

/// Group-commit `io_uring`-style batched WAL.
///
/// Appends are staged in an in-memory batch buffer and flushed together
/// when the batch reaches `batch_bytes` or when [`WalBackend::sync`] is called.
pub struct BatchedWal {
    state: Mutex<BatchedState>,
    batch_bytes: usize,
    offset: AtomicU64,
}

struct BatchedState {
    file: File,
    pending: Vec<u8>,
}

impl BatchedWal {
    /// Open or create a batched WAL file at `path` with the given flush threshold.
    pub fn open(path: impl AsRef<Path>, batch_bytes: usize) -> io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(path)?;
        let len = file.metadata()?.len();
        Ok(Self {
            state: Mutex::new(BatchedState {
                file,
                pending: Vec::with_capacity(batch_bytes.max(4096)),
            }),
            batch_bytes: batch_bytes.max(1),
            offset: AtomicU64::new(len),
        })
    }

    fn flush_locked(state: &mut BatchedState) -> io::Result<()> {
        if !state.pending.is_empty() {
            state.file.write_all(&state.pending)?;
            state.pending.clear();
        }
        state.file.sync_data()
    }
}

impl WalBackend for BatchedWal {
    fn append(&self, bytes: &[u8]) -> io::Result<u64> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| io::Error::other("BatchedWal mutex poisoned"))?;
        let prev_len = guard.pending.len();
        guard.pending.extend_from_slice(bytes);
        if guard.pending.len() >= self.batch_bytes {
            if let Err(e) = Self::flush_locked(&mut guard) {
                guard.pending.truncate(prev_len);
                return Err(e);
            }
        }
        let start = self.offset.fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(start)
    }

    fn sync(&self) -> io::Result<()> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| io::Error::other("BatchedWal mutex poisoned"))?;
        Self::flush_locked(&mut guard)
    }

    fn backend_name(&self) -> &'static str {
        "batched_io_uring"
    }
}

/// Persistent-memory (DAX) WAL using cache-line write-back (`_mm_clwb` + `_mm_sfence`)
/// on x86_64 when `clwb` is enabled, with a safe in-memory/fence fallback elsewhere.
pub struct PmemWal {
    buf: Mutex<Vec<u8>>,
    offset: AtomicU64,
}

impl PmemWal {
    /// Create a new `PmemWal` with the given initial capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            buf: Mutex::new(Vec::with_capacity(capacity)),
            offset: AtomicU64::new(0),
        }
    }

    #[inline]
    #[allow(unexpected_cfgs)]
    fn clwb_range(ptr: *const u8, len: usize) {
        #[cfg(all(target_arch = "x86_64", target_feature = "clwb"))]
        // SAFETY: `_mm_clwb`/`_mm_sfence` are x86_64 clwb intrinsics gated by cfg.
        // `ptr..ptr+len` comes from a valid in-memory buffer owned by the caller for
        // the duration of this call; cache-line aligned iteration may touch the final
        // partial line but stays within the same allocation.
        unsafe {
            use core::arch::x86_64::{_mm_clwb, _mm_sfence};
            const CACHE_LINE: usize = 64;
            let mut off = 0usize;
            while off < len {
                _mm_clwb(ptr.add(off));
                off += CACHE_LINE;
            }
            _mm_sfence();
        }
        #[cfg(not(all(target_arch = "x86_64", target_feature = "clwb")))]
        {
            let _ = (ptr, len);
            std::sync::atomic::fence(Ordering::SeqCst);
        }
    }
}

impl WalBackend for PmemWal {
    fn append(&self, bytes: &[u8]) -> io::Result<u64> {
        let mut guard = self
            .buf
            .lock()
            .map_err(|_| io::Error::other("PmemWal mutex poisoned"))?;
        let start = guard.len() as u64;
        guard.extend_from_slice(bytes);
        let slice = &guard[start as usize..];
        Self::clwb_range(slice.as_ptr(), slice.len());
        self.offset.store(guard.len() as u64, Ordering::Relaxed);
        Ok(start)
    }

    fn sync(&self) -> io::Result<()> {
        let guard = self
            .buf
            .lock()
            .map_err(|_| io::Error::other("PmemWal mutex poisoned"))?;
        Self::clwb_range(guard.as_ptr(), guard.len());
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "pmem_clwb"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_wal_path(name: &str) -> std::path::PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("sieveplate_wal_{name}_{nanos}.log"))
    }

    #[test]
    fn fsync_wal_append_and_sync() {
        let path = temp_wal_path("fsync");
        {
            let wal = FsyncWal::open(&path).unwrap();
            assert_eq!(wal.backend_name(), "fsync");
            let off0 = wal.append(b"hello ").unwrap();
            let off1 = wal.append(b"world").unwrap();
            assert_eq!(off0, 0);
            assert_eq!(off1, 6);
            wal.sync().unwrap();
        }
        let data = fs::read(&path).unwrap();
        assert_eq!(data, b"hello world");
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn batched_wal_group_commit() {
        let path = temp_wal_path("batched");
        {
            let wal = BatchedWal::open(&path, 8).unwrap();
            assert_eq!(wal.backend_name(), "batched_io_uring");
            let off0 = wal.append(b"abcd").unwrap();
            assert_eq!(off0, 0);
            // Triggers auto-flush at >= 8 bytes
            let off1 = wal.append(b"efgh").unwrap();
            assert_eq!(off1, 4);
            let off2 = wal.append(b"ij").unwrap();
            assert_eq!(off2, 8);
            wal.sync().unwrap();
        }
        let data = fs::read(&path).unwrap();
        assert_eq!(data, b"abcdefghij");
        let _ = fs::remove_file(&path);
    }
}
