use slfdb_core::{CodecError, CoreError, KeyError};
use slfdb_store::StoreError;
use slfdb_sync::SyncError;
use thiserror::Error;

pub const SYNC_OFFLINE_HINT: &str = "当前表为默认 SYNC 表，离线写入需在建表时指定 WITH (type = 'CRDT')";

#[derive(Debug, Error)]
pub enum SqlError {
    #[error(transparent)]
    Core(#[from] CoreError),
    #[error(transparent)]
    Key(#[from] KeyError),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("store error: {0}")]
    Store(StoreError),
    #[error("sync error: {0}")]
    Sync(SyncError),
    #[error("datafusion error: {0}")]
    DataFusion(String),
    #[error("sql parse error: {0}")]
    SqlParse(String),
    #[error("invalid DDL: {0}")]
    InvalidDdl(String),
    #[error("table already exists: {0}")]
    TableAlreadyExists(String),
    #[error("table not found: {0}")]
    TableNotFound(String),
    #[error("column not found: {0}")]
    ColumnNotFound(String),
    #[error("duplicate column: {0}")]
    DuplicateColumn(String),
    #[error("constraint violation: {0}")]
    ConstraintViolation(String),
    #[error("type error: {0}")]
    TypeError(String),
    #[error("arithmetic error: {0}")]
    Arithmetic(String),
    #[error("{kind} limit exceeded: {actual} > {limit}")]
    LimitExceeded {
        kind: &'static str,
        actual: usize,
        limit: usize,
    },
    #[error("codec error: {0}")]
    SqlCodec(String),
    #[error("schema conflict: {0}")]
    SchemaConflict(String),
    #[error("schema version too new for table '{table}': requires reader version {required}, current engine supports {current}")]
    SchemaVersionTooNew {
        table: String,
        required: u32,
        current: u32,
    },
    #[error("destructive DDL blocked on synced table '{table}' ({operation}): {reason}. Call SlfdbSqlEngine::set_allow_destructive_ddl(true) or run PRAGMA allow_destructive_ddl = true to opt in.")]
    DestructiveDdlBlocked {
        table: String,
        operation: String,
        reason: String,
    },
    #[error("transaction table type mismatch: active transaction is bound to {expected}, cannot access {found} table '{table}'")]
    TxnTableTypeMismatch {
        expected: String,
        found: String,
        table: String,
    },
    #[error("transaction mode mismatch: {0}")]
    TxnModeMismatch(String),
    #[error("transaction aborted and must be rolled back: {0}")]
    TxnAborted(String),
    #[error("no active transaction: {0}")]
    NoActiveTxn(String),
    #[error("transaction already active: {0}")]
    TxnAlreadyActive(String),
    #[error("DDL statement is not allowed inside an active transaction: {0}")]
    DdlInTxn(String),
    #[error("online quorum not reached: needed {needed}, got {granted} of {online_total}; {hint}")]
    NoQuorum {
        needed: usize,
        granted: usize,
        online_total: usize,
        hint: String,
    },
    #[error("pessimistic lock contention on prefix '{prefix}': {reason}")]
    LockContention { prefix: String, reason: String },
    #[error("pessimistic lock expired before commit")]
    LockExpired,
    #[error("fencing token {provided} is stale; current token is {current}")]
    StaleFencingToken { provided: u64, current: u64 },
    #[error("node is in CatchingUp state and cannot execute SYNC writes")]
    CatchingUp,
    #[error("storage full (ENOSPC): {0}")]
    StorageFull(String),
    #[error("unsupported SQL feature: {0}")]
    Unsupported(String),
    #[error("invalid migration: {0}")]
    InvalidMigration(String),
    #[error("migration checksum mismatch for v{version} ('{name}'): expected {expected}, actual {actual}")]
    MigrationChecksumMismatch {
        version: u64,
        name: String,
        expected: String,
        actual: String,
    },
}

impl SqlError {
    pub fn is_storage_full(&self) -> bool {
        matches!(self, SqlError::StorageFull(_))
            || matches!(self, SqlError::Store(e) if e.is_storage_full())
            || matches!(self, SqlError::Sync(e) if e.is_storage_full())
    }

    pub fn is_limit_exceeded(&self) -> bool {
        matches!(self, SqlError::LimitExceeded { .. })
            || matches!(self, SqlError::Store(StoreError::LimitExceeded { .. }))
    }
}

impl From<StoreError> for SqlError {
    fn from(err: StoreError) -> Self {
        match err {
            StoreError::StorageFull(msg) => SqlError::StorageFull(msg),
            StoreError::LimitExceeded { kind, actual, limit } => {
                SqlError::LimitExceeded { kind, actual, limit }
            }
            StoreError::StaleFencingToken { provided, current } => {
                SqlError::StaleFencingToken { provided, current }
            }
            StoreError::TxnModeMismatch { key, prefix, txn_mode } => {
                SqlError::TxnModeMismatch(format!(
                    "cannot write key '{key}' (prefix '{prefix}') in {txn_mode} transaction"
                ))
            }
            other => SqlError::Store(other),
        }
    }
}

impl From<SyncError> for SqlError {
    fn from(err: SyncError) -> Self {
        match err {
            SyncError::NoQuorum {
                needed,
                granted,
                online_total,
            } => SqlError::NoQuorum {
                needed,
                granted,
                online_total,
                hint: SYNC_OFFLINE_HINT.to_string(),
            },
            SyncError::LockContention { prefix, reason } => {
                SqlError::LockContention { prefix, reason }
            }
            SyncError::LockExpired => SqlError::LockExpired,
            SyncError::CatchingUp => SqlError::CatchingUp,
            SyncError::StorageFull(msg) => SqlError::StorageFull(msg),
            SyncError::Store(se) => SqlError::from(se),
            other => SqlError::Sync(other),
        }
    }
}

impl From<datafusion::error::DataFusionError> for SqlError {
    fn from(err: datafusion::error::DataFusionError) -> Self {
        let msg = err.to_string();
        if msg.contains("codec error:") {
            SqlError::SqlCodec(msg)
        } else if msg.contains("Divide by zero")
            || msg.contains("divide by zero")
            || msg.contains("Overflow")
            || msg.contains("overflow")
        {
            SqlError::Arithmetic(msg)
        } else if msg.contains("Cannot cast") || msg.contains("Cast error") {
            SqlError::TypeError(msg)
        } else {
            SqlError::DataFusion(msg)
        }
    }
}

pub type SqlResult<T> = Result<T, SqlError>;
