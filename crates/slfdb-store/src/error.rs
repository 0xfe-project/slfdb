use slfdb_core::{ClockError, CodecError, CoreError, KeyError, PeerIdDecodeError};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error(transparent)]
    Core(#[from] CoreError),
    #[error(transparent)]
    Key(#[from] KeyError),
    #[error(transparent)]
    PeerId(#[from] PeerIdDecodeError),
    #[error(transparent)]
    Clock(#[from] ClockError),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("transaction mode mismatch: cannot write key '{key}' (prefix '{prefix}') in {txn_mode} transaction")]
    TxnModeMismatch {
        key: String,
        prefix: String,
        txn_mode: &'static str,
    },
    #[error("key '{key}' is outside pessimistic lock prefix '{prefix}'")]
    KeyOutsideLockPrefix { key: String, prefix: String },
    #[error("cannot apply non-synced key '{0}' from remote peer")]
    NonSyncedRemoteKey(String),
    #[error("fencing token {provided} is stale; current token is {current}")]
    StaleFencingToken { provided: u64, current: u64 },
    #[error("pessimistic divergence detected on key '{key}' at fencing token {token}")]
    PessimisticDivergence { key: String, token: u64 },
    #[error("storage full (ENOSPC): {0}")]
    StorageFull(String),
    #[error("storage backend error: {0}")]
    Storage(String),
    #[error("single-writer actor closed")]
    ActorClosed,
    #[error("unsupported database schema version {found} (max supported: {supported})")]
    SchemaVersionMismatch { found: u32, supported: u32 },
    #[error("{kind} limit exceeded: {actual} > {limit}")]
    LimitExceeded {
        kind: &'static str,
        actual: usize,
        limit: usize,
    },
}

impl StoreError {
    pub fn is_storage_full(&self) -> bool {
        matches!(self, StoreError::StorageFull(_))
    }
}

pub(crate) fn classify_redb_io(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::StorageFull
        || err.raw_os_error() == Some(28)
        || err.to_string().contains("ENOSPC")
        || err.to_string().contains("StorageFull")
}

pub(crate) fn map_storage_error(err: redb::StorageError) -> StoreError {
    match &err {
        redb::StorageError::Io(io_err) if classify_redb_io(io_err) => {
            StoreError::StorageFull(io_err.to_string())
        }
        _ => {
            let msg = err.to_string();
            if msg.contains("ENOSPC") || msg.contains("StorageFull") || msg.contains("storage full") || msg.contains("Allocation failed") || msg.contains("OutOfSpace") {
                StoreError::StorageFull(msg)
            } else {
                StoreError::Storage(msg)
            }
        }
    }
}

pub(crate) fn map_commit_error(err: redb::CommitError) -> StoreError {
    match err {
        redb::CommitError::Storage(se) => map_storage_error(se),
        other => {
            let msg = other.to_string();
            if msg.contains("ENOSPC") || msg.contains("StorageFull") || msg.contains("storage full") {
                StoreError::StorageFull(msg)
            } else {
                StoreError::Storage(msg)
            }
        }
    }
}

pub(crate) fn map_txn_error(err: redb::TransactionError) -> StoreError {
    match err {
        redb::TransactionError::Storage(se) => map_storage_error(se),
        other => StoreError::Storage(other.to_string()),
    }
}

pub(crate) fn map_table_error(err: redb::TableError) -> StoreError {
    match err {
        redb::TableError::Storage(se) => map_storage_error(se),
        other => StoreError::Storage(other.to_string()),
    }
}

pub(crate) fn map_db_error(err: redb::DatabaseError) -> StoreError {
    match err {
        redb::DatabaseError::Storage(se) => map_storage_error(se),
        other => StoreError::Storage(other.to_string()),
    }
}
