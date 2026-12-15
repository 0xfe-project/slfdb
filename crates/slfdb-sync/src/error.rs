use slfdb_core::{CodecError, CoreError, KeyError, PeerIdDecodeError};
use slfdb_store::StoreError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum SyncError {
    #[error(transparent)]
    Core(#[from] CoreError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Key(#[from] KeyError),
    #[error(transparent)]
    PeerId(#[from] PeerIdDecodeError),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("transport error: {0}")]
    Transport(String),
    #[error("peer disconnected: {0}")]
    Disconnected(String),
    #[error("operation timed out: {0}")]
    Timeout(String),
    #[error("online quorum not reached: needed {needed}, got {granted} of {online_total}")]
    NoQuorum {
        needed: usize,
        granted: usize,
        online_total: usize,
    },
    #[error("pessimistic lock contention on prefix '{prefix}': {reason}")]
    LockContention { prefix: String, reason: String },
    #[error("pessimistic lock expired before commit")]
    LockExpired,
    #[error("node is in CatchingUp state and cannot participate in pessimistic locks")]
    CatchingUp,
    #[error("storage full (ENOSPC) during sync: {0}")]
    StorageFull(String),
    #[error("invalid or corrupt wire frame: {0}")]
    InvalidFrame(String),
}

impl SyncError {
    pub fn is_storage_full(&self) -> bool {
        matches!(self, SyncError::StorageFull(_))
            || matches!(self, SyncError::Store(e) if e.is_storage_full())
    }
}
