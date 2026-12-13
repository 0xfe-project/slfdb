use std::fmt::Debug;
use std::io;
use std::sync::{Arc, Mutex};

use redb::{BackendError, StorageBackend};

/// Public storage backend trait decoupled from `redb` types.
pub trait RawStorageBackend: Debug + Send + Sync + 'static {
    fn len(&self) -> io::Result<u64>;
    fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()>;
    fn set_len(&self, len: u64) -> io::Result<()>;
    fn sync_data(&self) -> io::Result<()>;
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()>;
    fn close(&self) -> io::Result<()> {
        Ok(())
    }
}

impl<B: RawStorageBackend> RawStorageBackend for Arc<B> {
    fn len(&self) -> io::Result<u64> { (**self).len() }
    fn is_empty(&self) -> io::Result<bool> { (**self).is_empty() }
    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> { (**self).read(offset, out) }
    fn set_len(&self, len: u64) -> io::Result<()> { (**self).set_len(len) }
    fn sync_data(&self) -> io::Result<()> { (**self).sync_data() }
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> { (**self).write(offset, data) }
    fn close(&self) -> io::Result<()> { (**self).close() }
}

#[derive(Debug)]
pub(crate) struct RedbBackendAdapter<B: RawStorageBackend>(pub(crate) B);

impl<B: RawStorageBackend> StorageBackend for RedbBackendAdapter<B> {
    fn len(&self) -> Result<u64, BackendError> {
        self.0.len().map_err(BackendError::Io)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.0.read(offset, out).map_err(BackendError::Io)
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.0.set_len(len).map_err(BackendError::Io)
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        self.0.sync_data().map_err(BackendError::Io)
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.0.write(offset, data).map_err(BackendError::Io)
    }

    fn close(&self) -> Result<(), BackendError> {
        self.0.close().map_err(BackendError::Io)
    }
}

#[derive(Debug, Default)]
struct QuotaState {
    data: Vec<u8>,
    remaining_quota: Option<u64>,
    written_since_arm: u64,
    full: bool,
}

/// Deterministic in-memory storage backend with dynamic write-quota (ENOSPC) injection.
///
/// Cloning the backend shares the exact same underlying storage buffer so tests can
/// simulate node restarts and reopen the database after ENOSPC.
#[derive(Debug, Clone)]
pub struct QuotaStorageBackend {
    inner: Arc<Mutex<QuotaState>>,
}

impl Default for QuotaStorageBackend {
    fn default() -> Self {
        Self::new_unlimited()
    }
}

impl QuotaStorageBackend {
    pub fn new_unlimited() -> Self {
        Self {
            inner: Arc::new(Mutex::new(QuotaState::default())),
        }
    }

    pub fn with_quota(quota_bytes: u64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(QuotaState {
                data: Vec::new(),
                remaining_quota: Some(quota_bytes),
                written_since_arm: 0,
                full: false,
            })),
        }
    }

    /// Arm a remaining-space quota after database initialization (e.g. D2 10MB or D3 10KB).
    pub fn arm_remaining_quota(&self, remaining_bytes: u64) {
        let mut g = self.inner.lock().expect("QuotaStorageBackend mutex poisoned");
        g.remaining_quota = Some(remaining_bytes);
        g.written_since_arm = 0;
        g.full = remaining_bytes == 0;
    }

    /// Expand or remove the quota to simulate freeing disk space.
    pub fn expand_quota(&self, new_remaining_bytes: Option<u64>) {
        let mut g = self.inner.lock().expect("QuotaStorageBackend mutex poisoned");
        g.remaining_quota = new_remaining_bytes;
        g.written_since_arm = 0;
        g.full = matches!(new_remaining_bytes, Some(0));
    }

    pub fn is_full(&self) -> bool {
        let g = self.inner.lock().expect("QuotaStorageBackend mutex poisoned");
        g.full
    }

    pub fn written_since_arm(&self) -> u64 {
        let g = self.inner.lock().expect("QuotaStorageBackend mutex poisoned");
        g.written_since_arm
    }

    pub fn file_len(&self) -> u64 {
        let g = self.inner.lock().expect("QuotaStorageBackend mutex poisoned");
        g.data.len() as u64
    }

    fn enospc() -> io::Error {
        io::Error::new(io::ErrorKind::StorageFull, "ENOSPC: simulated disk quota exceeded")
    }
}

impl RawStorageBackend for QuotaStorageBackend {
    fn len(&self) -> io::Result<u64> {
        let g = self.inner.lock().expect("QuotaStorageBackend mutex poisoned");
        Ok(g.data.len() as u64)
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        let g = self.inner.lock().expect("QuotaStorageBackend mutex poisoned");
        let start = offset as usize;
        let end = start.checked_add(out.len()).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "read offset overflow")
        })?;
        if end > g.data.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "read past end of storage",
            ));
        }
        out.copy_from_slice(&g.data[start..end]);
        Ok(())
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut g = self.inner.lock().expect("QuotaStorageBackend mutex poisoned");
        let new_len = len as usize;
        if new_len > g.data.len() {
            let growth = (new_len - g.data.len()) as u64;
            if let Some(limit) = g.remaining_quota {
                if g.full || g.written_since_arm.saturating_add(growth) > limit {
                    g.full = true;
                    return Err(Self::enospc());
                }
                g.written_since_arm = g.written_since_arm.saturating_add(growth);
            }
        }
        g.data.resize(new_len, 0);
        Ok(())
    }

    fn sync_data(&self) -> io::Result<()> {
        // fsync on already-allocated blocks succeeds; ENOSPC is enforced on write/set_len.
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        let mut g = self.inner.lock().expect("QuotaStorageBackend mutex poisoned");
        let start = offset as usize;
        let end = start.checked_add(data.len()).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "write offset overflow")
        })?;
        // Allow tiny in-place header/superblock overwrites (offset < 4096, <= 512B within existing file)
        // so redb can cleanly reopen an existing DB file after an ENOSPC rollback, matching real OS
        // filesystems where overwriting an already-allocated header block does not allocate new blocks.
        let is_inplace_header_touch = offset < 4096 && data.len() <= 512 && end <= g.data.len();
        if !is_inplace_header_touch {
            if let Some(limit) = g.remaining_quota {
                let cost = data.len() as u64;
                if g.full || g.written_since_arm.saturating_add(cost) > limit {
                    g.full = true;
                    return Err(Self::enospc());
                }
                g.written_since_arm = g.written_since_arm.saturating_add(cost);
            }
        }
        if end > g.data.len() {
            g.data.resize(end, 0);
        }
        g.data[start..end].copy_from_slice(data);
        Ok(())
    }
}
