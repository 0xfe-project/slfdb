use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum PeerIdDecodeError {
    #[error("invalid canonical peer id length: expected {expected}, got {actual}")]
    InvalidLength { expected: usize, actual: usize },
    #[error("invalid peer id encoding: {0}")]
    InvalidEncoding(String),
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum KeyError {
    #[error("unknown or missing key prefix in '{0}'; expected one of docs:, crdt:, sync:, locl:, memo:")]
    InvalidPrefix(String),
    #[error("key suffix after prefix cannot be empty: '{0}'")]
    EmptySuffix(String),
    #[error("prefix filter '{0}' must start with a valid slfdb prefix")]
    InvalidPrefixFilter(String),
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ClockError {
    #[error("incoming HLC timestamp ({incoming_ms}ms) exceeds local clock ({local_ms}ms) by more than max allowed drift ({max_drift_ms}ms)")]
    FutureDriftExceeded {
        incoming_ms: u64,
        local_ms: u64,
        max_drift_ms: u64,
    },
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CodecError {
    #[error("y-octo codec error: {0}")]
    YOcto(String),
    #[error("serialization error: {0}")]
    Serialization(String),
    #[error("invalid wire frame: {0}")]
    InvalidFrame(String),
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CoreError {
    #[error(transparent)]
    PeerId(#[from] PeerIdDecodeError),
    #[error(transparent)]
    Key(#[from] KeyError),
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
    #[error("storage is full (ENOSPC): {0}")]
    StorageFull(String),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("pessimistic lock error: {0}")]
    Lock(String),
    #[error("fencing token {provided} is stale; current token is {current}")]
    StaleFencingToken { provided: u64, current: u64 },
    #[error("node is catching up and cannot participate in pessimistic lock operations")]
    CatchingUp,
    #[error("pessimistic invariant violation on key '{key}' at fencing token {token}: {detail}")]
    PessimisticDivergence {
        key: String,
        token: u64,
        detail: String,
    },
}
