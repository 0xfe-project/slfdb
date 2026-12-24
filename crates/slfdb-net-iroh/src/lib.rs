//! `iroh`-backed multi-protocol `Transport`, `PeerPresence`, and `TopicBroadcast` adapter for `slfdb`.
//!
//! Isolated in its own crate so `slfdb-core`, `slfdb-store`, `slfdb-sync`, and `slfdb-watch`
//! remain 100% decoupled from `iroh`.

pub mod auth;
pub mod persistence;
pub mod relay;
pub mod transport;

use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use iroh::EndpointId;
use slfdb_core::{PeerId, PeerIdDecodeError};
use thiserror::Error;

pub use auth::{
    Allowlist, INVITE_ALPN, INVITE_TICKET_PREFIX, INVITE_TICKET_VERSION, InviteTicket,
};
pub use iroh_gossip::TopicId;
pub use persistence::{
    CLUSTER_STATE_SCHEMA_VERSION, ClusterStateBackend, ClusterStateStore,
    DEFAULT_CLUSTER_STATE_KEY, PersistedClusterState,
};
pub use relay::{CustomRelayEntry, ETA_OFFICIAL_RELAY_URL, RelaySettings};
pub use transport::{
    DEFAULT_CLUSTER_TOPIC_BYTES, DEFAULT_MAX_CONCURRENT_DIALS, DEFAULT_RECONNECT_DIAL_TIMEOUT,
    DEFAULT_RECONNECT_INITIAL_BACKOFF, DEFAULT_RECONNECT_MAX_BACKOFF, IrohConfig, IrohTransport,
    IrohTransportMetrics, MIN_PEER_LIVENESS_TTL,
};

/// ALPN protocol identifier for slfdb sync over iroh.
pub const SLFDB_ALPN: &[u8] = b"eta-network/slfdb/1";

#[derive(Debug, Error)]
pub enum IrohNetError {
    #[error("iroh bind error: {0}")]
    Bind(String),
    #[error("iroh connect error: {0}")]
    Connect(String),
    #[error("iroh gossip error: {0}")]
    Gossip(String),
    #[error("invalid relay url: {0}")]
    InvalidRelayUrl(String),
    #[error("invalid invite ticket: {0}")]
    InvalidTicket(String),
    #[error("invite ticket rejected: {0}")]
    InviteRejected(String),
    #[error("cluster state persistence error: {0}")]
    Persistence(String),
}

/// Wrapper around `iroh::EndpointId` implementing `slfdb_core::PeerId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IrohPeerId(pub EndpointId);

impl IrohPeerId {
    pub fn inner(&self) -> EndpointId {
        self.0
    }
}

impl From<EndpointId> for IrohPeerId {
    fn from(id: EndpointId) -> Self {
        Self(id)
    }
}

impl PeerId for IrohPeerId {
    fn as_canonical_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    fn from_canonical_bytes(bytes: &[u8]) -> Result<Self, PeerIdDecodeError> {
        let arr: [u8; 32] = bytes.try_into().map_err(|_| PeerIdDecodeError::InvalidLength {
            expected: 32,
            actual: bytes.len(),
        })?;
        let id = EndpointId::from_bytes(&arr)
            .map_err(|e| PeerIdDecodeError::InvalidEncoding(e.to_string()))?;
        Ok(Self(id))
    }
}

pub(crate) fn read_unpoisoned<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|e| e.into_inner())
}

pub(crate) fn write_unpoisoned<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|e| e.into_inner())
}
