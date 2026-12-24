//! Versioned cluster identity & membership persistence in the local `locl:` namespace.
//!
//! Stores the node's Ed25519 `SecretKey`, cluster `TopicId`, allowlist peer IDs, and
//! last-known `EndpointAddr`s in a `KvStore` under `locl:_slfdb/cluster_state` (never synced
//! over the network). Enables 7x24 nodes to restart with the exact same `IrohPeerId` and
//! automatically reconnect to known cluster peers without re-pairing via invite tickets.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use iroh::{EndpointAddr, SecretKey};
use iroh_gossip::TopicId;
use serde::{Deserialize, Serialize};
use slfdb_core::{Key, PeerId};
use slfdb_store::KvStore;

use crate::{IrohConfig, IrohNetError, IrohPeerId};

/// Default `locl:` key storing serialized `PersistedClusterState`.
pub const DEFAULT_CLUSTER_STATE_KEY: &str = "locl:_slfdb/cluster_state";

/// Current schema version for `PersistedClusterState`.
pub const CLUSTER_STATE_SCHEMA_VERSION: u16 = 1;

/// Maximum serialized size accepted for a persisted cluster state record (1 MiB).
const MAX_PERSISTED_CLUSTER_STATE_BYTES: usize = 1024 * 1024;

/// Versioned snapshot of a node's persistent cluster identity and membership.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedClusterState {
    pub schema_version: u16,
    pub secret_key: [u8; 32],
    pub topic_id: [u8; 32],
    /// Sorted canonical 32-byte remote `EndpointId`s on the cluster allowlist.
    pub allowlist: Vec<[u8; 32]>,
    /// Sorted last-known `EndpointAddr`s for allowlisted peers.
    pub known_addrs: Vec<EndpointAddr>,
}

impl PersistedClusterState {
    /// Construct a normalized `PersistedClusterState` snapshot.
    pub fn new(
        secret_key: &SecretKey,
        topic_id: TopicId,
        allowlist: impl IntoIterator<Item = IrohPeerId>,
        known_addrs: impl IntoIterator<Item = EndpointAddr>,
    ) -> Self {
        let local_id = secret_key.public();
        let mut allowed_set: BTreeSet<[u8; 32]> = BTreeSet::new();
        for peer in allowlist {
            if peer.0 != local_id {
                allowed_set.insert(*peer.0.as_bytes());
            }
        }

        let mut addr_map: BTreeMap<[u8; 32], EndpointAddr> = BTreeMap::new();
        for addr in known_addrs {
            if addr.id == local_id {
                continue;
            }
            let bytes = *addr.id.as_bytes();
            if allowed_set.contains(&bytes) {
                addr_map.insert(bytes, addr);
            }
        }

        Self {
            schema_version: CLUSTER_STATE_SCHEMA_VERSION,
            secret_key: secret_key.to_bytes(),
            topic_id: *topic_id.as_bytes(),
            allowlist: allowed_set.into_iter().collect(),
            known_addrs: addr_map.into_values().collect(),
        }
    }

    pub fn secret_key(&self) -> SecretKey {
        SecretKey::from_bytes(&self.secret_key)
    }

    pub fn local_peer(&self) -> IrohPeerId {
        IrohPeerId(self.secret_key().public())
    }

    pub fn topic_id(&self) -> TopicId {
        TopicId::from_bytes(self.topic_id)
    }

    /// Decode all valid allowlisted `IrohPeerId`s.
    pub fn allowlist_peers(&self) -> Result<Vec<IrohPeerId>, IrohNetError> {
        let local = self.local_peer();
        let mut peers = Vec::with_capacity(self.allowlist.len());
        for raw in &self.allowlist {
            let peer = IrohPeerId::from_canonical_bytes(raw)
                .map_err(|e| IrohNetError::Persistence(format!("invalid allowlist peer id: {e}")))?;
            if peer != local {
                peers.push(peer);
            }
        }
        Ok(peers)
    }

    /// Apply this persisted identity & membership onto an `IrohConfig`.
    pub fn apply_to_config(&self, config: IrohConfig) -> Result<IrohConfig, IrohNetError> {
        let peers = self.allowlist_peers()?;
        let allowed_set: BTreeSet<IrohPeerId> = peers.iter().copied().collect();
        let bootstrap: Vec<EndpointAddr> = self
            .known_addrs
            .iter()
            .filter(|a| allowed_set.contains(&IrohPeerId(a.id)))
            .cloned()
            .collect();
        Ok(config
            .with_secret_key(self.secret_key())
            .with_topic_id(self.topic_id())
            .with_allowlist(peers)
            .with_bootstrap_addrs(bootstrap))
    }

    /// Encode this state into compact versioned bytes.
    pub fn encode(&self) -> Result<Vec<u8>, IrohNetError> {
        postcard::to_allocvec(self)
            .map_err(|e| IrohNetError::Persistence(format!("encode cluster state failed: {e}")))
    }

    /// Decode and validate a versioned `PersistedClusterState` blob.
    pub fn decode(bytes: &[u8]) -> Result<Self, IrohNetError> {
        if bytes.len() > MAX_PERSISTED_CLUSTER_STATE_BYTES {
            return Err(IrohNetError::Persistence(format!(
                "cluster state payload exceeds max size ({} > {})",
                bytes.len(),
                MAX_PERSISTED_CLUSTER_STATE_BYTES
            )));
        }
        let state: Self = postcard::from_bytes(bytes)
            .map_err(|e| IrohNetError::Persistence(format!("decode cluster state failed: {e}")))?;
        if state.schema_version != CLUSTER_STATE_SCHEMA_VERSION {
            return Err(IrohNetError::Persistence(format!(
                "unsupported cluster state schema_version {} (expected {})",
                state.schema_version, CLUSTER_STATE_SCHEMA_VERSION
            )));
        }
        // Validate every allowlist entry decodes cleanly.
        let _ = state.allowlist_peers()?;
        Ok(state)
    }
}

/// Abstract persistence backend for storing `PersistedClusterState` atomically.
pub trait ClusterStateBackend: Send + Sync + fmt::Debug + 'static {
    fn load_state(&self) -> Result<Option<PersistedClusterState>, IrohNetError>;

    fn save_state<'a>(
        &'a self,
        state: PersistedClusterState,
    ) -> Pin<Box<dyn Future<Output = Result<(), IrohNetError>> + Send + 'a>>;
}

/// `KvStore`-backed cluster state persistence writing atomically into the `locl:` namespace.
pub struct ClusterStateStore<P: PeerId> {
    store: KvStore<P>,
    key: Key,
}

impl<P: PeerId> Clone for ClusterStateStore<P> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            key: self.key.clone(),
        }
    }
}

impl<P: PeerId> fmt::Debug for ClusterStateStore<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterStateStore")
            .field("key", &self.key.as_str())
            .finish()
    }
}

impl<P: PeerId> ClusterStateStore<P> {
    /// Open a `ClusterStateStore` using the default key `locl:_slfdb/cluster_state`.
    pub fn new(store: KvStore<P>) -> Self {
        let key = Key::parse(DEFAULT_CLUSTER_STATE_KEY)
            .expect("DEFAULT_CLUSTER_STATE_KEY is a valid locl: key");
        Self { store, key }
    }

    /// Open a `ClusterStateStore` using a custom `locl:` key.
    pub fn with_key(store: KvStore<P>, key: Key) -> Result<Self, IrohNetError> {
        if key.prefix() != slfdb_core::KeyPrefix::Locl {
            return Err(IrohNetError::Persistence(format!(
                "cluster state key must use locl: prefix, got {}",
                key.as_str()
            )));
        }
        Ok(Self { store, key })
    }

    pub fn key(&self) -> &Key {
        &self.key
    }

    /// Load persisted cluster state from `locl:`, returning `None` if not initialized yet.
    pub fn load(&self) -> Result<Option<PersistedClusterState>, IrohNetError> {
        let read = self
            .store
            .begin_read()
            .map_err(|e| IrohNetError::Persistence(e.to_string()))?;
        let Some(bytes) = read
            .get_live_value(&self.key)
            .map_err(|e| IrohNetError::Persistence(e.to_string()))?
        else {
            return Ok(None);
        };
        Ok(Some(PersistedClusterState::decode(&bytes)?))
    }

    /// Atomically persist `PersistedClusterState` into `locl:` via an optimistic transaction.
    pub async fn save(&self, state: &PersistedClusterState) -> Result<(), IrohNetError> {
        let encoded = state.encode()?;
        let mut txn = self.store.begin_optimistic();
        txn.put(self.key.clone(), encoded)
            .map_err(|e| IrohNetError::Persistence(e.to_string()))?;
        txn.commit()
            .await
            .map_err(|e| IrohNetError::Persistence(e.to_string()))?;
        Ok(())
    }

    /// Delete the persisted cluster state from `locl:`.
    pub async fn clear(&self) -> Result<(), IrohNetError> {
        let mut txn = self.store.begin_optimistic();
        txn.delete(self.key.clone())
            .map_err(|e| IrohNetError::Persistence(e.to_string()))?;
        txn.commit()
            .await
            .map_err(|e| IrohNetError::Persistence(e.to_string()))?;
        Ok(())
    }

    /// Load existing `PersistedClusterState` (if present) and overlay it onto `base_config`,
    /// also attaching this store as `state_store` for automatic persistence on membership/address changes.
    pub fn load_into_config(&self, base_config: IrohConfig) -> Result<IrohConfig, IrohNetError> {
        let cfg = if let Some(state) = self.load()? {
            state.apply_to_config(base_config)?
        } else {
            base_config
        };
        Ok(cfg.with_state_backend(Arc::new(self.clone())))
    }

    /// Convenience helper: read an existing `SecretKey` from `locl:` if present, or generate
    /// and return a fresh one. Useful when opening `KvStore` with an `HlcClock<IrohPeerId>`
    /// before binding `IrohTransport`.
    pub fn load_or_generate_secret_key(&self) -> Result<SecretKey, IrohNetError> {
        Ok(match self.load()? {
            Some(state) => state.secret_key(),
            None => SecretKey::generate(),
        })
    }
}

impl<P: PeerId> ClusterStateBackend for ClusterStateStore<P> {
    fn load_state(&self) -> Result<Option<PersistedClusterState>, IrohNetError> {
        self.load()
    }

    fn save_state<'a>(
        &'a self,
        state: PersistedClusterState,
    ) -> Pin<Box<dyn Future<Output = Result<(), IrohNetError>> + Send + 'a>> {
        Box::pin(async move { self.save(&state).await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use iroh::TransportAddr;
    use slfdb_core::{HlcClock, SystemTimeSource};

    #[tokio::test]
    async fn persisted_cluster_state_roundtrip_and_filtering() {
        let sk_local = SecretKey::generate();
        let sk_b = SecretKey::generate();
        let sk_c = SecretKey::generate();
        let topic = IrohConfig::random_topic_id();

        let peer_local = IrohPeerId(sk_local.public());
        let peer_b = IrohPeerId(sk_b.public());
        let peer_c = IrohPeerId(sk_c.public());

        let mut addrs_b = BTreeSet::new();
        addrs_b.insert(TransportAddr::Ip(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            4444,
        )));
        let ep_b = EndpointAddr {
            id: sk_b.public(),
            addrs: addrs_b,
        };
        let ep_c = EndpointAddr::from(sk_c.public());

        // peer_local should be excluded; ep_c is not in allowlist so should be filtered out.
        let state = PersistedClusterState::new(
            &sk_local,
            topic,
            vec![peer_local, peer_b],
            vec![ep_b.clone(), ep_c],
        );
        assert_eq!(state.schema_version, CLUSTER_STATE_SCHEMA_VERSION);
        assert_eq!(state.local_peer(), peer_local);
        assert_eq!(state.topic_id(), topic);
        assert_eq!(state.allowlist_peers().unwrap(), vec![peer_b]);
        assert_eq!(state.known_addrs, vec![ep_b.clone()]);
        assert!(!state.allowlist_peers().unwrap().contains(&peer_c));

        let store = KvStore::open_in_memory(Arc::new(HlcClock::new(
            peer_local,
            Arc::new(SystemTimeSource),
        )))
        .unwrap();
        let cs = ClusterStateStore::new(store.clone());
        assert!(cs.load().unwrap().is_none());

        cs.save(&state).await.unwrap();
        let loaded = cs.load().unwrap().unwrap();
        assert_eq!(loaded, state);

        // Must live in locl: and never appear in synced records.
        assert!(store.all_synced_records().unwrap().is_empty());

        let restored_cfg = cs.load_into_config(IrohConfig::offline_local()).unwrap();
        assert_eq!(
            restored_cfg.secret_key.as_ref().unwrap().to_bytes(),
            sk_local.to_bytes()
        );
        assert_eq!(restored_cfg.topic_id, topic);
        assert_eq!(restored_cfg.allowlist, vec![peer_b]);
        assert_eq!(restored_cfg.bootstrap_addrs, vec![ep_b]);
    }

    #[test]
    fn persisted_cluster_state_rejects_bad_version_and_non_locl_key() {
        let sk = SecretKey::generate();
        let mut state = PersistedClusterState::new(&sk, IrohConfig::random_topic_id(), [], []);
        state.schema_version = 99;
        let bytes = state.encode().unwrap();
        assert!(matches!(
            PersistedClusterState::decode(&bytes),
            Err(IrohNetError::Persistence(_))
        ));

        let store = KvStore::open_in_memory(Arc::new(HlcClock::new(
            IrohPeerId(sk.public()),
            Arc::new(SystemTimeSource),
        )))
        .unwrap();
        assert!(matches!(
            ClusterStateStore::with_key(store, Key::parse("crdt:bad").unwrap()),
            Err(IrohNetError::Persistence(_))
        ));
    }
}
