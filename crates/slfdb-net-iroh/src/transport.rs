//! Multi-protocol iroh transport (`Router` + `iroh-gossip` + `SLFDB_ALPN` + `INVITE_ALPN`).
//!
//! Designed for 7x24 unattended operation:
//! - Background reconnect driver with per-peer exponential backoff + jitter, dial timeout,
//!   in-flight deduplication, and bounded dial concurrency.
//! - Gossip receiver supervisor that automatically re-subscribes on unexpected stream
//!   termination or errors until shutdown.
//! - Heartbeat / activity liveness TTL that evicts stale gossip-only peers without an active
//!   direct connection, eliminating false-online presence.
//! - Local `EndpointAddr` watcher that promptly resets backoff and broadcasts updated addresses
//!   across network switches or sleep/wake transitions.
//! - Optional versioned `locl:` cluster state persistence with deduplication and throttling.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::StreamExt;
use iroh::Watcher;
use iroh::address_lookup::memory::MemoryLookup;
use iroh::endpoint::{Connection, ConnectionError, presets};
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use iroh::{Endpoint, EndpointAddr, EndpointId, SecretKey};
use iroh_gossip::{Event as GossipEvent, Gossip, GossipReceiver, GossipSender, TopicId};
use iroh_mdns_address_lookup::MdnsAddressLookup;
use serde::{Deserialize, Serialize};
use slfdb_core::{PeerId, WireFrame};
use slfdb_store::KvStore;
use slfdb_sync::{PeerPresence, SyncError, TopicBroadcast, Transport};
use tokio::sync::{Mutex, Notify, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::auth::{
    ALLOWLIST_CLOSE_REJECTED, AdmittedPeer, Allowlist, AllowlistHook, INVITE_ALPN,
    INVITE_CLOSE_ACCEPTED, INVITE_CLOSE_REJECTED, InviteProtocolHandler, InviteRedeemRequest,
    InviteTicket,
};
use crate::persistence::{ClusterStateBackend, ClusterStateStore, PersistedClusterState};
use crate::relay::RelaySettings;
use crate::{IrohNetError, IrohPeerId, SLFDB_ALPN, read_unpoisoned, write_unpoisoned};

const MAX_WIRE_FRAME_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_GOSSIP_MAX_MESSAGE_SIZE: usize = 64 * 1024;
const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
const DEFAULT_PERSIST_MIN_INTERVAL: Duration = Duration::from_millis(250);

/// Default initial exponential backoff for background peer reconnection.
pub const DEFAULT_RECONNECT_INITIAL_BACKOFF: Duration = Duration::from_secs(1);
/// Default maximum exponential backoff cap for background peer reconnection.
pub const DEFAULT_RECONNECT_MAX_BACKOFF: Duration = Duration::from_secs(30);
/// Default per-attempt dial timeout when reconnecting to a peer.
pub const DEFAULT_RECONNECT_DIAL_TIMEOUT: Duration = Duration::from_secs(10);
/// Default maximum concurrent outbound reconnection dials.
pub const DEFAULT_MAX_CONCURRENT_DIALS: usize = 4;
/// Minimum lower-bound guardrail for `peer_liveness_ttl` to avoid flapping under jitter.
pub const MIN_PEER_LIVENESS_TTL: Duration = Duration::from_millis(150);

/// Default cluster topic ID used when none is explicitly configured.
pub const DEFAULT_CLUSTER_TOPIC_BYTES: [u8; 32] = [
    0x53, 0x4c, 0x46, 0x44, 0x42, 0x2d, 0x45, 0x54, 0x41, 0x2d, 0x4e, 0x45, 0x54, 0x57, 0x4f, 0x52,
    0x4b, 0x2d, 0x43, 0x4c, 0x55, 0x53, 0x54, 0x45, 0x52, 0x2d, 0x56, 0x31, 0x00, 0x00, 0x00, 0x01,
];

/// Configuration for binding an `IrohTransport`.
#[derive(Debug, Clone)]
pub struct IrohConfig {
    /// Optional persistent Ed25519 secret key. When `None`, a fresh random key is generated.
    pub secret_key: Option<SecretKey>,
    /// Cluster gossip topic identifier.
    pub topic_id: TopicId,
    /// Independent relay switches (eta official + iroh official + custom relays).
    pub relay: RelaySettings,
    /// Enable LAN mDNS address discovery (default `true`). External DNS/Pkarr is never enabled.
    pub enable_mdns: bool,
    /// Interval for broadcasting cluster heartbeats & `EndpointAddr` over gossip.
    pub heartbeat_interval: Duration,
    /// Maximum gossip message size in bytes.
    pub gossip_max_message_size: usize,
    /// Initial allowlisted remote peers.
    pub allowlist: Vec<IrohPeerId>,
    /// Initial bootstrap peer addresses (also added to allowlist and address lookup).
    pub bootstrap_addrs: Vec<EndpointAddr>,
    /// Initial backoff before retrying a disconnected peer (default 1s).
    pub reconnect_initial_backoff: Duration,
    /// Maximum backoff cap between reconnect attempts for a peer (default 30s).
    pub reconnect_max_backoff: Duration,
    /// Timeout for a single outbound reconnect dial attempt (default 10s).
    pub reconnect_dial_timeout: Duration,
    /// Liveness TTL for gossip-only peers without an active direct connection.
    /// When `None`, defaults to `max(3 * heartbeat_interval, MIN_PEER_LIVENESS_TTL)`.
    pub peer_liveness_ttl: Option<Duration>,
    /// Maximum concurrent outbound reconnect dials (default 4).
    pub max_concurrent_dials: usize,
    /// Optional persistence backend for automatic `locl:` cluster state saving.
    pub state_backend: Option<Arc<dyn ClusterStateBackend>>,
    /// Minimum interval between automatic heartbeat-triggered state persistence writes
    /// (membership changes such as `register_peer`, `remove_peer`, `join_via_ticket`, and
    /// `AdmittedPeer` persist immediately).
    pub persist_min_interval: Duration,
}

impl Default for IrohConfig {
    fn default() -> Self {
        Self {
            secret_key: None,
            topic_id: TopicId::from_bytes(DEFAULT_CLUSTER_TOPIC_BYTES),
            relay: RelaySettings::default(),
            enable_mdns: true,
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL,
            gossip_max_message_size: DEFAULT_GOSSIP_MAX_MESSAGE_SIZE,
            allowlist: Vec::new(),
            bootstrap_addrs: Vec::new(),
            reconnect_initial_backoff: DEFAULT_RECONNECT_INITIAL_BACKOFF,
            reconnect_max_backoff: DEFAULT_RECONNECT_MAX_BACKOFF,
            reconnect_dial_timeout: DEFAULT_RECONNECT_DIAL_TIMEOUT,
            peer_liveness_ttl: None,
            max_concurrent_dials: DEFAULT_MAX_CONCURRENT_DIALS,
            state_backend: None,
            persist_min_interval: DEFAULT_PERSIST_MIN_INTERVAL,
        }
    }
}

impl IrohConfig {
    /// Offline / pure-LAN configuration with `RelayMode::Disabled` and mDNS enabled.
    pub fn offline_local() -> Self {
        Self {
            relay: RelaySettings::disabled(),
            ..Self::default()
        }
    }

    /// Generate a random 32-byte gossip `TopicId`.
    pub fn random_topic_id() -> TopicId {
        TopicId::from_bytes(rand::random::<[u8; 32]>())
    }

    pub fn with_secret_key(mut self, secret_key: SecretKey) -> Self {
        self.secret_key = Some(secret_key);
        self
    }

    pub fn with_topic_id(mut self, topic_id: TopicId) -> Self {
        self.topic_id = topic_id;
        self
    }

    pub fn with_relay(mut self, relay: RelaySettings) -> Self {
        self.relay = relay;
        self
    }

    pub fn with_mdns(mut self, enable_mdns: bool) -> Self {
        self.enable_mdns = enable_mdns;
        self
    }

    pub fn with_heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = interval;
        self
    }

    pub fn with_gossip_max_message_size(mut self, size: usize) -> Self {
        self.gossip_max_message_size = size;
        self
    }

    pub fn with_allowlist(mut self, peers: impl IntoIterator<Item = IrohPeerId>) -> Self {
        self.allowlist = peers.into_iter().collect();
        self
    }

    pub fn with_bootstrap_addrs(mut self, addrs: impl IntoIterator<Item = EndpointAddr>) -> Self {
        self.bootstrap_addrs = addrs.into_iter().collect();
        self
    }

    pub fn with_reconnect_initial_backoff(mut self, backoff: Duration) -> Self {
        self.reconnect_initial_backoff = backoff;
        self
    }

    pub fn with_reconnect_max_backoff(mut self, backoff: Duration) -> Self {
        self.reconnect_max_backoff = backoff;
        self
    }

    pub fn with_reconnect_dial_timeout(mut self, timeout: Duration) -> Self {
        self.reconnect_dial_timeout = timeout;
        self
    }

    pub fn with_peer_liveness_ttl(mut self, ttl: Duration) -> Self {
        self.peer_liveness_ttl = Some(ttl);
        self
    }

    pub fn with_max_concurrent_dials(mut self, max_concurrent_dials: usize) -> Self {
        self.max_concurrent_dials = max_concurrent_dials;
        self
    }

    pub fn with_state_backend(mut self, backend: Arc<dyn ClusterStateBackend>) -> Self {
        self.state_backend = Some(backend);
        self
    }

    pub fn with_persist_min_interval(mut self, interval: Duration) -> Self {
        self.persist_min_interval = interval;
        self
    }

    /// Compute the effective liveness TTL with lower-bound protection.
    pub fn effective_peer_liveness_ttl(&self) -> Duration {
        let raw = self
            .peer_liveness_ttl
            .unwrap_or_else(|| self.heartbeat_interval.saturating_mul(3));
        raw.max(MIN_PEER_LIVENESS_TTL)
    }

    /// Compute effective normalized initial backoff (>= 10ms).
    pub fn effective_reconnect_initial_backoff(&self) -> Duration {
        self.reconnect_initial_backoff.max(Duration::from_millis(10))
    }

    /// Compute effective normalized max backoff (>= initial backoff).
    pub fn effective_reconnect_max_backoff(&self) -> Duration {
        let initial = self.effective_reconnect_initial_backoff();
        self.reconnect_max_backoff.max(initial)
    }

    /// Compute effective dial timeout (>= 50ms).
    pub fn effective_reconnect_dial_timeout(&self) -> Duration {
        self.reconnect_dial_timeout.max(Duration::from_millis(50))
    }

    /// Compute effective max concurrent dials (>= 1).
    pub fn effective_max_concurrent_dials(&self) -> usize {
        self.max_concurrent_dials.max(1)
    }
}

/// Counters for observing multi-protocol traffic, allowlist enforcement, and 7x24 self-healing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IrohTransportMetrics {
    pub direct_frames_sent: u64,
    pub direct_frames_received: u64,
    pub gossip_frames_sent: u64,
    pub gossip_frames_received: u64,
    pub heartbeats_received: u64,
    pub rejected_connections: u64,
    pub reconnect_attempts: u64,
    pub reconnect_successes: u64,
    pub gossip_resubscribes: u64,
    pub liveness_expirations: u64,
}

#[derive(Debug, Default)]
struct TransportMetricsAtomic {
    direct_frames_sent: AtomicU64,
    direct_frames_received: AtomicU64,
    gossip_frames_sent: AtomicU64,
    gossip_frames_received: AtomicU64,
    heartbeats_received: AtomicU64,
    reconnect_attempts: AtomicU64,
    reconnect_successes: AtomicU64,
    gossip_resubscribes: AtomicU64,
    liveness_expirations: AtomicU64,
}

#[derive(Debug, Clone, Copy)]
struct PeerLiveness {
    last_seen: Instant,
    last_direct_seen: Option<Instant>,
    last_gossip_seen: Option<Instant>,
}

impl PeerLiveness {
    fn new_direct(now: Instant) -> Self {
        Self {
            last_seen: now,
            last_direct_seen: Some(now),
            last_gossip_seen: None,
        }
    }

    fn new_gossip(now: Instant) -> Self {
        Self {
            last_seen: now,
            last_direct_seen: None,
            last_gossip_seen: Some(now),
        }
    }

    fn touch_direct(&mut self, now: Instant) {
        self.last_seen = now;
        self.last_direct_seen = Some(now);
    }

    fn touch_gossip(&mut self, now: Instant) {
        self.last_seen = now;
        self.last_gossip_seen = Some(now);
    }
}

#[derive(Debug, Clone, Copy)]
struct PeerBackoffState {
    consecutive_failures: u32,
    next_attempt_at: Instant,
}

#[derive(Debug)]
struct PersistenceRuntime {
    backend: Arc<dyn ClusterStateBackend>,
    last_persisted: Mutex<Option<(PersistedClusterState, Instant)>>,
    min_interval: Duration,
    notify: Notify,
    dirty_immediate: AtomicU64,
    dirty_throttled: AtomicU64,
}

impl PersistenceRuntime {
    fn new(backend: Arc<dyn ClusterStateBackend>, min_interval: Duration) -> Self {
        Self {
            backend,
            last_persisted: Mutex::new(None),
            min_interval,
            notify: Notify::new(),
            dirty_immediate: AtomicU64::new(0),
            dirty_throttled: AtomicU64::new(0),
        }
    }

    fn request_immediate(&self) {
        self.dirty_immediate.fetch_add(1, Ordering::SeqCst);
        self.notify.notify_one();
    }

    fn request_throttled(&self) {
        self.dirty_throttled.fetch_add(1, Ordering::SeqCst);
        self.notify.notify_one();
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum GossipEnvelope {
    WireFrame {
        sender: [u8; 32],
        nonce: u64,
        frame: WireFrame,
    },
    Heartbeat {
        sender: [u8; 32],
        addr: EndpointAddr,
        nonce: u64,
    },
}

/// Compute exponential backoff duration with symmetric jitter in `[0.75x, 1.25x]` (clamped to max).
pub(crate) fn compute_backoff_with_jitter(
    initial: Duration,
    max_backoff: Duration,
    failures: u32,
) -> Duration {
    let shift = failures.min(20);
    let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    let base = initial.saturating_mul(factor).min(max_backoff);
    // Apply +/- 25% jitter using rand::random_range without exceeding max_backoff.
    let jitter_pct: u32 = rand::random_range(75..=125);
    let base_ms = base.as_millis().max(1);
    let jittered_ms = ((base_ms.saturating_mul(u128::from(jitter_pct))) / 100).max(1);
    let capped_ms = jittered_ms.min(max_backoff.as_millis().max(1));
    Duration::from_millis(capped_ms.min(u128::from(u64::MAX)) as u64)
}

fn record_direct_liveness(liveness: &RwLock<HashMap<IrohPeerId, PeerLiveness>>, peer: IrohPeerId) {
    let now = Instant::now();
    let mut map = write_unpoisoned(liveness);
    map.entry(peer)
        .and_modify(|entry| entry.touch_direct(now))
        .or_insert_with(|| PeerLiveness::new_direct(now));
}

fn record_gossip_liveness(liveness: &RwLock<HashMap<IrohPeerId, PeerLiveness>>, peer: IrohPeerId) {
    let now = Instant::now();
    let mut map = write_unpoisoned(liveness);
    map.entry(peer)
        .and_modify(|entry| entry.touch_gossip(now))
        .or_insert_with(|| PeerLiveness::new_gossip(now));
}

#[derive(Debug, Clone)]
struct SlfdbProtocolHandler {
    allowlist: Allowlist,
    connections: Arc<Mutex<HashMap<IrohPeerId, Connection>>>,
    direct_peers: Arc<RwLock<HashSet<IrohPeerId>>>,
    gossip_neighbors: Arc<RwLock<HashSet<IrohPeerId>>>,
    online_peers: Arc<RwLock<HashSet<IrohPeerId>>>,
    peer_liveness: Arc<RwLock<HashMap<IrohPeerId, PeerLiveness>>>,
    backoff_states: Arc<RwLock<HashMap<IrohPeerId, PeerBackoffState>>>,
    reconnect_wake: Arc<Notify>,
    initial_backoff: Duration,
    max_backoff: Duration,
    inbox_tx: mpsc::Sender<(IrohPeerId, WireFrame)>,
    metrics: Arc<TransportMetricsAtomic>,
}

impl ProtocolHandler for SlfdbProtocolHandler {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let peer = IrohPeerId(connection.remote_id());
        if !self.allowlist.is_allowed(&peer) {
            self.allowlist.record_rejection();
            connection.close(ALLOWLIST_CLOSE_REJECTED.into(), b"peer not in allowlist");
            return Ok(());
        }
        register_and_serve_connection(
            peer,
            connection,
            self.allowlist.clone(),
            Arc::clone(&self.connections),
            Arc::clone(&self.direct_peers),
            Arc::clone(&self.gossip_neighbors),
            Arc::clone(&self.online_peers),
            Arc::clone(&self.peer_liveness),
            Arc::clone(&self.backoff_states),
            Arc::clone(&self.reconnect_wake),
            self.initial_backoff,
            self.max_backoff,
            self.inbox_tx.clone(),
            Arc::clone(&self.metrics),
        )
        .await;
        Ok(())
    }
}

fn sync_online_peer(
    peer: IrohPeerId,
    allowlist: &Allowlist,
    direct_peers: &RwLock<HashSet<IrohPeerId>>,
    gossip_neighbors: &RwLock<HashSet<IrohPeerId>>,
    online_peers: &RwLock<HashSet<IrohPeerId>>,
) {
    let is_active = allowlist.is_allowed(&peer)
        && (read_unpoisoned(direct_peers).contains(&peer)
            || read_unpoisoned(gossip_neighbors).contains(&peer));
    let mut online = write_unpoisoned(online_peers);
    if is_active {
        online.insert(peer);
    } else {
        online.remove(&peer);
    }
}

#[allow(clippy::too_many_arguments)]
async fn register_and_serve_connection(
    peer: IrohPeerId,
    conn: Connection,
    allowlist: Allowlist,
    connections: Arc<Mutex<HashMap<IrohPeerId, Connection>>>,
    direct_peers: Arc<RwLock<HashSet<IrohPeerId>>>,
    gossip_neighbors: Arc<RwLock<HashSet<IrohPeerId>>>,
    online_peers: Arc<RwLock<HashSet<IrohPeerId>>>,
    peer_liveness: Arc<RwLock<HashMap<IrohPeerId, PeerLiveness>>>,
    backoff_states: Arc<RwLock<HashMap<IrohPeerId, PeerBackoffState>>>,
    reconnect_wake: Arc<Notify>,
    initial_backoff: Duration,
    max_backoff: Duration,
    inbox_tx: mpsc::Sender<(IrohPeerId, WireFrame)>,
    metrics: Arc<TransportMetricsAtomic>,
) {
    let conn_id = conn.stable_id();
    connections.lock().await.insert(peer, conn.clone());
    write_unpoisoned(&direct_peers).insert(peer);
    record_direct_liveness(&peer_liveness, peer);
    write_unpoisoned(&backoff_states).remove(&peer);
    sync_online_peer(peer, &allowlist, &direct_peers, &gossip_neighbors, &online_peers);

    loop {
        match conn.accept_uni().await {
            Ok(mut recv) => {
                if !allowlist.is_allowed(&peer) {
                    allowlist.record_rejection();
                    conn.close(ALLOWLIST_CLOSE_REJECTED.into(), b"peer removed from allowlist");
                    break;
                }
                match recv.read_to_end(MAX_WIRE_FRAME_BYTES).await {
                    Ok(bytes) => match postcard::from_bytes::<WireFrame>(&bytes) {
                        Ok(frame) => {
                            record_direct_liveness(&peer_liveness, peer);
                            metrics.direct_frames_received.fetch_add(1, Ordering::Relaxed);
                            if inbox_tx.send((peer, frame)).await.is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            debug!(?peer, error = %e, "dropping malformed SLFDB_ALPN frame");
                        }
                    },
                    Err(e) => {
                        debug!(?peer, error = %e, "failed reading SLFDB_ALPN uni stream");
                    }
                }
            }
            Err(_) => break,
        }
    }

    let mut conns = connections.lock().await;
    let is_same = conns
        .get(&peer)
        .map(|existing| existing.stable_id() == conn_id)
        .unwrap_or(false);
    if is_same {
        conns.remove(&peer);
        write_unpoisoned(&direct_peers).remove(&peer);
    }
    drop(conns);
    sync_online_peer(peer, &allowlist, &direct_peers, &gossip_neighbors, &online_peers);
    if is_same && allowlist.is_allowed(&peer) {
        // Schedule first reconnect after initial jittered backoff to avoid symmetric reconnect storms.
        let delay = compute_backoff_with_jitter(initial_backoff, max_backoff, 0);
        write_unpoisoned(&backoff_states).insert(
            peer,
            PeerBackoffState {
                consecutive_failures: 0,
                next_attempt_at: Instant::now() + delay,
            },
        );
        reconnect_wake.notify_one();
    }
}

/// Multi-protocol `iroh` adapter implementing `Transport`, `PeerPresence`, and `TopicBroadcast`.
pub struct IrohTransport {
    endpoint: Endpoint,
    router: Router,
    gossip: Gossip,
    gossip_sender: Arc<tokio::sync::RwLock<GossipSender>>,
    gossip_task_cancel: Arc<RwLock<CancellationToken>>,
    memory_lookup: MemoryLookup,
    secret_key: SecretKey,
    local_peer: IrohPeerId,
    topic_id: Arc<RwLock<TopicId>>,
    allowlist: Allowlist,
    invite_secrets: Arc<RwLock<HashSet<[u8; 32]>>>,
    known_addrs: Arc<RwLock<HashMap<IrohPeerId, EndpointAddr>>>,
    connections: Arc<Mutex<HashMap<IrohPeerId, Connection>>>,
    direct_peers: Arc<RwLock<HashSet<IrohPeerId>>>,
    gossip_neighbors: Arc<RwLock<HashSet<IrohPeerId>>>,
    online_peers: Arc<RwLock<HashSet<IrohPeerId>>>,
    peer_liveness: Arc<RwLock<HashMap<IrohPeerId, PeerLiveness>>>,
    backoff_states: Arc<RwLock<HashMap<IrohPeerId, PeerBackoffState>>>,
    in_flight_dials: Arc<RwLock<HashSet<IrohPeerId>>>,
    dial_semaphore: Arc<Semaphore>,
    reconnect_wake: Arc<Notify>,
    gossip_fault_notify: Arc<Notify>,
    inbox_tx: mpsc::Sender<(IrohPeerId, WireFrame)>,
    inbox_rx: Mutex<mpsc::Receiver<(IrohPeerId, WireFrame)>>,
    broadcast_inbox_tx: mpsc::Sender<(IrohPeerId, WireFrame)>,
    broadcast_inbox_rx: Mutex<mpsc::Receiver<(IrohPeerId, WireFrame)>>,
    nonce: AtomicU64,
    metrics: Arc<TransportMetricsAtomic>,
    shutdown_token: CancellationToken,
    heartbeat_interval: Duration,
    peer_liveness_ttl: Duration,
    reconnect_initial_backoff: Duration,
    reconnect_max_backoff: Duration,
    reconnect_dial_timeout: Duration,
    persistence: Option<Arc<PersistenceRuntime>>,
    background_tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl IrohTransport {
    /// Bind an offline/local-only iroh transport (`RelayMode::Disabled`, mDNS disabled for
    /// minimal loopback tests).
    pub async fn bind_minimal() -> Result<Arc<Self>, IrohNetError> {
        Self::bind(IrohConfig::offline_local().with_mdns(false)).await
    }

    /// Bind an `IrohTransport` backed by persistent cluster state in `store` (`locl:_slfdb/cluster_state`).
    ///
    /// If persisted state already exists in `store`, the node's `SecretKey`, `TopicId`, `allowlist`,
    /// and `known_addrs` are automatically restored and overlaid onto `base_config`. Otherwise a new
    /// identity is generated (or taken from `base_config.secret_key`) and immediately persisted.
    pub async fn bind_with_store<P: PeerId>(
        base_config: IrohConfig,
        store: KvStore<P>,
    ) -> Result<Arc<Self>, IrohNetError> {
        let cs = ClusterStateStore::new(store);
        let config = cs.load_into_config(base_config)?;
        Self::bind(config).await
    }

    /// Bind a full multi-protocol `IrohTransport` with `Router`, `iroh-gossip`, `SLFDB_ALPN`,
    /// `INVITE_ALPN`, configurable `RelayMode`, optional mDNS discovery, allowlist hooks,
    /// background reconnect driver, gossip self-healing supervisor, and liveness TTL eviction.
    pub async fn bind(config: IrohConfig) -> Result<Arc<Self>, IrohNetError> {
        let relay_mode = config.relay.build_relay_mode()?;
        let secret_key = config.secret_key.clone().unwrap_or_else(SecretKey::generate);
        let local_peer = IrohPeerId(secret_key.public());
        let peer_liveness_ttl = config.effective_peer_liveness_ttl();
        let reconnect_initial_backoff = config.effective_reconnect_initial_backoff();
        let reconnect_max_backoff = config.effective_reconnect_max_backoff();
        let reconnect_dial_timeout = config.effective_reconnect_dial_timeout();
        let max_concurrent_dials = config.effective_max_concurrent_dials();

        let allowlist = Allowlist::new(local_peer);
        for peer in &config.allowlist {
            allowlist.allow(*peer);
        }

        let memory_lookup = MemoryLookup::new();
        let known_addrs = Arc::new(RwLock::new(HashMap::new()));
        let mut bootstrap_ids = Vec::new();
        for addr in &config.bootstrap_addrs {
            let peer = IrohPeerId(addr.id);
            if peer != local_peer {
                allowlist.allow(peer);
                write_unpoisoned(&known_addrs).insert(peer, addr.clone());
                memory_lookup.add_endpoint_info(addr.clone());
                bootstrap_ids.push(addr.id);
            }
        }
        for peer in allowlist.peers() {
            if !bootstrap_ids.contains(&peer.0) {
                bootstrap_ids.push(peer.0);
            }
        }

        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(secret_key.clone())
            .clear_address_lookup()
            .address_lookup(memory_lookup.clone())
            .relay_mode(relay_mode)
            .proxy_from_env()
            .hooks(AllowlistHook::new(allowlist.clone()))
            .bind()
            .await
            .map_err(|e| IrohNetError::Bind(e.to_string()))?;

        if config.enable_mdns {
            match MdnsAddressLookup::builder().build(endpoint.id()) {
                Ok(mdns) => {
                    if let Ok(lookup_services) = endpoint.address_lookup() {
                        lookup_services.add(mdns);
                    }
                }
                Err(e) => {
                    warn!(error = %e, "failed to initialize LAN mDNS address lookup; continuing without mDNS");
                }
            }
        }

        let gossip = Gossip::builder()
            .max_message_size(config.gossip_max_message_size)
            .spawn(endpoint.clone());

        let topic_id = Arc::new(RwLock::new(config.topic_id));
        let invite_secrets = Arc::new(RwLock::new(HashSet::new()));
        let connections = Arc::new(Mutex::new(HashMap::new()));
        let direct_peers = Arc::new(RwLock::new(HashSet::new()));
        let gossip_neighbors = Arc::new(RwLock::new(HashSet::new()));
        let online_peers = Arc::new(RwLock::new(HashSet::new()));
        let peer_liveness = Arc::new(RwLock::new(HashMap::new()));
        let backoff_states = Arc::new(RwLock::new(HashMap::new()));
        let in_flight_dials = Arc::new(RwLock::new(HashSet::new()));
        let dial_semaphore = Arc::new(Semaphore::new(max_concurrent_dials));
        let reconnect_wake = Arc::new(Notify::new());
        let gossip_fault_notify = Arc::new(Notify::new());
        let (inbox_tx, inbox_rx) = mpsc::channel(2048);
        let (broadcast_inbox_tx, broadcast_inbox_rx) = mpsc::channel(2048);
        let metrics = Arc::new(TransportMetricsAtomic::default());
        let (admitted_tx, mut admitted_rx) = mpsc::channel::<AdmittedPeer>(128);

        let slfdb_handler = SlfdbProtocolHandler {
            allowlist: allowlist.clone(),
            connections: Arc::clone(&connections),
            direct_peers: Arc::clone(&direct_peers),
            gossip_neighbors: Arc::clone(&gossip_neighbors),
            online_peers: Arc::clone(&online_peers),
            peer_liveness: Arc::clone(&peer_liveness),
            backoff_states: Arc::clone(&backoff_states),
            reconnect_wake: Arc::clone(&reconnect_wake),
            initial_backoff: reconnect_initial_backoff,
            max_backoff: reconnect_max_backoff,
            inbox_tx: inbox_tx.clone(),
            metrics: Arc::clone(&metrics),
        };

        let invite_handler = InviteProtocolHandler::new(
            Arc::clone(&topic_id),
            Arc::clone(&invite_secrets),
            allowlist.clone(),
            memory_lookup.clone(),
            Arc::clone(&known_addrs),
            admitted_tx,
        );

        let router = Router::builder(endpoint.clone())
            .accept(iroh_gossip::ALPN, gossip.clone())
            .accept(SLFDB_ALPN, slfdb_handler)
            .accept(INVITE_ALPN, invite_handler)
            .spawn();

        let topic = gossip
            .subscribe(config.topic_id, bootstrap_ids)
            .await
            .map_err(|e| IrohNetError::Gossip(e.to_string()))?;
        let (sender, receiver) = topic.split();
        let gossip_sender = Arc::new(tokio::sync::RwLock::new(sender));
        let shutdown_token = CancellationToken::new();
        let gossip_task_cancel = Arc::new(RwLock::new(shutdown_token.child_token()));
        let persistence = config
            .state_backend
            .map(|b| Arc::new(PersistenceRuntime::new(b, config.persist_min_interval)));

        let transport = Arc::new(Self {
            endpoint,
            router,
            gossip,
            gossip_sender,
            gossip_task_cancel,
            memory_lookup,
            secret_key,
            local_peer,
            topic_id,
            allowlist,
            invite_secrets,
            known_addrs,
            connections,
            direct_peers,
            gossip_neighbors,
            online_peers,
            peer_liveness,
            backoff_states,
            in_flight_dials,
            dial_semaphore,
            reconnect_wake,
            gossip_fault_notify,
            inbox_tx,
            inbox_rx: Mutex::new(inbox_rx),
            broadcast_inbox_tx,
            broadcast_inbox_rx: Mutex::new(broadcast_inbox_rx),
            nonce: AtomicU64::new(1),
            metrics,
            shutdown_token,
            heartbeat_interval: config.heartbeat_interval.max(Duration::from_millis(20)),
            peer_liveness_ttl,
            reconnect_initial_backoff,
            reconnect_max_backoff,
            reconnect_dial_timeout,
            persistence,
            background_tasks: Mutex::new(Vec::new()),
        });

        // Persist initial identity & membership snapshot synchronously if a persistence backend is configured.
        if transport.persistence.is_some() {
            transport.persist_cluster_state_now().await?;
        }

        transport.spawn_gossip_receiver(receiver).await;
        transport.spawn_heartbeat_and_liveness_loop().await;
        transport.spawn_reconnect_driver().await;
        transport.spawn_addr_watcher().await;
        if transport.persistence.is_some() {
            transport.spawn_persistence_worker().await;
        }

        // Forward newly admitted invite peers into the active gossip swarm and persist membership.
        let admitted_transport = Arc::clone(&transport);
        let admitted_cancel = transport.shutdown_token.clone();
        let admitted_handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = admitted_cancel.cancelled() => break,
                    Some(admitted) = admitted_rx.recv() => {
                        admitted_transport.reset_peer_backoff(&admitted.peer);
                        admitted_transport.schedule_persist_immediate();
                        let sender = admitted_transport.gossip_sender.read().await.clone();
                        let _ = sender.join_peers(vec![admitted.peer.0]).await;
                        admitted_transport.broadcast_heartbeat().await;
                        admitted_transport.reconnect_wake.notify_one();
                    }
                    else => break,
                }
            }
        });
        transport.track_task(admitted_handle).await;

        // If allowlisted peers were configured at startup, wake the reconnect driver immediately.
        if !transport.allowlist.is_empty() {
            transport.reconnect_wake.notify_one();
        }

        Ok(transport)
    }

    /// Convenience constructor that binds with `ticket.topic_id()` and immediately redeems the ticket.
    pub async fn bind_and_join_ticket(
        config: IrohConfig,
        ticket: &InviteTicket,
    ) -> Result<Arc<Self>, IrohNetError> {
        let transport = Self::bind(config.with_topic_id(ticket.topic_id())).await?;
        transport.join_via_ticket(ticket).await?;
        Ok(transport)
    }

    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    pub fn router(&self) -> &Router {
        &self.router
    }

    pub fn gossip(&self) -> &Gossip {
        &self.gossip
    }

    pub fn addr(&self) -> EndpointAddr {
        self.endpoint.addr()
    }

    pub fn topic_id(&self) -> TopicId {
        *read_unpoisoned(&self.topic_id)
    }

    pub fn allowlist(&self) -> &Allowlist {
        &self.allowlist
    }

    pub fn peer_liveness_ttl(&self) -> Duration {
        self.peer_liveness_ttl
    }

    /// Build a normalized `PersistedClusterState` snapshot of this transport's current identity
    /// and allowlisted membership.
    pub fn snapshot_cluster_state(&self) -> PersistedClusterState {
        let allowlist = self.allowlist.peers();
        let known_addrs: Vec<EndpointAddr> =
            read_unpoisoned(&self.known_addrs).values().cloned().collect();
        PersistedClusterState::new(&self.secret_key, self.topic_id(), allowlist, known_addrs)
    }

    /// Immediately persist the current cluster state snapshot to the configured backend (if any),
    /// skipping redundant writes when the normalized snapshot has not changed.
    pub async fn persist_cluster_state_now(&self) -> Result<(), IrohNetError> {
        let Some(ref rt) = self.persistence else {
            return Ok(());
        };
        let snapshot = self.snapshot_cluster_state();
        let mut last = rt.last_persisted.lock().await;
        if let Some((ref prev, _)) = *last {
            if *prev == snapshot {
                return Ok(());
            }
        }
        rt.backend.save_state(snapshot.clone()).await?;
        *last = Some((snapshot, Instant::now()));
        Ok(())
    }

    /// Snapshot transport traffic, allowlist enforcement, and 7x24 self-healing counters.
    pub fn metrics(&self) -> IrohTransportMetrics {
        IrohTransportMetrics {
            direct_frames_sent: self.metrics.direct_frames_sent.load(Ordering::Relaxed),
            direct_frames_received: self.metrics.direct_frames_received.load(Ordering::Relaxed),
            gossip_frames_sent: self.metrics.gossip_frames_sent.load(Ordering::Relaxed),
            gossip_frames_received: self.metrics.gossip_frames_received.load(Ordering::Relaxed),
            heartbeats_received: self.metrics.heartbeats_received.load(Ordering::Relaxed),
            rejected_connections: self.allowlist.rejected_count(),
            reconnect_attempts: self.metrics.reconnect_attempts.load(Ordering::Relaxed),
            reconnect_successes: self.metrics.reconnect_successes.load(Ordering::Relaxed),
            gossip_resubscribes: self.metrics.gossip_resubscribes.load(Ordering::Relaxed),
            liveness_expirations: self.metrics.liveness_expirations.load(Ordering::Relaxed),
        }
    }

    /// Add a peer to the allowlist without registering an address.
    pub fn allow_peer(&self, peer: IrohPeerId) -> bool {
        let inserted = self.allowlist.allow(peer);
        if inserted {
            self.reset_peer_backoff(&peer);
            self.schedule_persist_immediate();
            self.reconnect_wake.notify_one();
        }
        inserted
    }

    /// Remove a peer from the allowlist and immediately sever active connections, presence,
    /// backoff state, and liveness state. Persists membership removal immediately when configured.
    pub async fn remove_peer(&self, peer: &IrohPeerId) -> bool {
        let removed = self.allowlist.remove(peer);
        write_unpoisoned(&self.known_addrs).remove(peer);
        self.memory_lookup.remove_endpoint_info(peer.0);
        write_unpoisoned(&self.direct_peers).remove(peer);
        write_unpoisoned(&self.gossip_neighbors).remove(peer);
        write_unpoisoned(&self.online_peers).remove(peer);
        write_unpoisoned(&self.peer_liveness).remove(peer);
        write_unpoisoned(&self.backoff_states).remove(peer);
        write_unpoisoned(&self.in_flight_dials).remove(peer);
        if let Some(conn) = self.connections.lock().await.remove(peer) {
            conn.close(ALLOWLIST_CLOSE_REJECTED.into(), b"removed from allowlist");
        }
        if removed {
            if let Err(e) = self.persist_cluster_state_now().await {
                warn!(error = %e, "failed persisting cluster state after remove_peer");
            }
        }
        removed
    }

    /// Register a trusted peer's addressing info (adds to allowlist, address book, and MemoryLookup).
    pub fn register_peer(&self, addr: EndpointAddr) -> IrohPeerId {
        let peer = IrohPeerId(addr.id);
        if peer != self.local_peer {
            let newly_allowed = self.allowlist.allow(peer);
            let addr_changed = {
                let mut map = write_unpoisoned(&self.known_addrs);
                let changed = map.get(&peer) != Some(&addr);
                map.insert(peer, addr.clone());
                changed
            };
            self.memory_lookup.add_endpoint_info(addr);
            self.reset_peer_backoff(&peer);
            if newly_allowed || addr_changed {
                self.schedule_persist_immediate();
                self.reconnect_wake.notify_one();
            }
        }
        peer
    }

    /// Update a peer's addressing info without modifying allowlist membership.
    pub fn update_peer_addr(&self, addr: EndpointAddr) -> IrohPeerId {
        let peer = IrohPeerId(addr.id);
        if peer != self.local_peer {
            let addr_changed = {
                let mut map = write_unpoisoned(&self.known_addrs);
                let changed = map.get(&peer) != Some(&addr);
                map.insert(peer, addr.clone());
                changed
            };
            self.memory_lookup.add_endpoint_info(addr);
            if addr_changed && self.allowlist.is_allowed(&peer) {
                self.reset_peer_backoff(&peer);
                self.schedule_persist_throttled();
                self.reconnect_wake.notify_one();
            }
        }
        peer
    }

    /// Return the last known `EndpointAddr` for a peer (from tickets, registration, or gossip heartbeats).
    pub fn known_peer_addr(&self, peer: &IrohPeerId) -> Option<EndpointAddr> {
        read_unpoisoned(&self.known_addrs).get(peer).cloned()
    }

    /// Return the last observed liveness timestamp for a peer, if any.
    pub fn peer_last_seen(&self, peer: &IrohPeerId) -> Option<Instant> {
        read_unpoisoned(&self.peer_liveness)
            .get(peer)
            .map(|l| l.last_seen)
    }

    /// Return whether a peer currently has an active direct `SLFDB_ALPN` connection.
    pub fn is_peer_direct(&self, peer: &IrohPeerId) -> bool {
        read_unpoisoned(&self.direct_peers).contains(peer)
    }

    /// Generate an `InviteTicket` authorizing a new member to join this cluster.
    pub fn create_invite_ticket(&self) -> InviteTicket {
        self.create_invite_ticket_with_addrs(vec![self.addr()])
    }

    /// Generate an `InviteTicket` with custom bootstrap `EndpointAddr`s (e.g. relay-only addresses).
    pub fn create_invite_ticket_with_addrs(&self, bootstrap: Vec<EndpointAddr>) -> InviteTicket {
        let secret = rand::random::<[u8; 32]>();
        write_unpoisoned(&self.invite_secrets).insert(secret);
        InviteTicket::new(self.topic_id(), bootstrap, secret)
    }

    /// Revoke all previously issued invite secrets (already admitted peers remain in the allowlist).
    pub fn revoke_all_invites(&self) {
        write_unpoisoned(&self.invite_secrets).clear();
    }

    /// Redeem an `InviteTicket` against its bootstrap peer(s), join the cluster allowlist,
    /// subscribe to the ticket's gossip topic, and establish direct `SLFDB_ALPN` connectivity.
    pub async fn join_via_ticket(
        self: &Arc<Self>,
        ticket: &InviteTicket,
    ) -> Result<Vec<IrohPeerId>, IrohNetError> {
        if ticket.bootstrap.is_empty() {
            return Err(IrohNetError::InvalidTicket(
                "invite ticket contains no bootstrap addresses".into(),
            ));
        }

        let target_topic = ticket.topic_id();
        let mut admitted_bootstrap = Vec::new();
        let mut last_err: Option<IrohNetError> = None;

        for boot_addr in &ticket.bootstrap {
            let boot_peer = IrohPeerId(boot_addr.id);
            if boot_peer == self.local_peer {
                continue;
            }
            self.memory_lookup.add_endpoint_info(boot_addr.clone());

            let conn = match self.endpoint.connect(boot_addr.clone(), INVITE_ALPN).await {
                Ok(c) => c,
                Err(e) => {
                    last_err = Some(IrohNetError::Connect(e.to_string()));
                    continue;
                }
            };

            let req = InviteRedeemRequest {
                topic_id: ticket.topic_id,
                invite_secret: ticket.invite_secret,
                joiner_addr: self.addr(),
            };
            let payload = postcard::to_allocvec(&req)
                .map_err(|e| IrohNetError::InvalidTicket(e.to_string()))?;

            let mut send = match conn.open_uni().await {
                Ok(s) => s,
                Err(e) => {
                    last_err = Some(IrohNetError::Connect(e.to_string()));
                    continue;
                }
            };
            if let Err(e) = send.write_all(&payload).await {
                last_err = Some(IrohNetError::Connect(e.to_string()));
                continue;
            }
            if let Err(e) = send.finish() {
                last_err = Some(IrohNetError::Connect(e.to_string()));
                continue;
            }

            let close_err = conn.closed().await;
            match close_err {
                ConnectionError::ApplicationClosed(ref close)
                    if close.error_code.into_inner() == u64::from(INVITE_CLOSE_ACCEPTED) =>
                {
                    self.register_peer(boot_addr.clone());
                    admitted_bootstrap.push((boot_peer, boot_addr.clone()));
                }
                ConnectionError::ApplicationClosed(ref close)
                    if close.error_code.into_inner() == u64::from(INVITE_CLOSE_REJECTED) =>
                {
                    last_err = Some(IrohNetError::InviteRejected(
                        String::from_utf8_lossy(&close.reason).to_string(),
                    ));
                }
                other => {
                    last_err = Some(IrohNetError::Connect(other.to_string()));
                }
            }
        }

        if admitted_bootstrap.is_empty() {
            return Err(last_err.unwrap_or_else(|| {
                IrohNetError::InviteRejected("no reachable bootstrap peer accepted ticket".into())
            }));
        }

        let bootstrap_ids: Vec<EndpointId> = admitted_bootstrap.iter().map(|(p, _)| p.0).collect();

        if self.topic_id() != target_topic {
            self.resubscribe_topic(target_topic, bootstrap_ids.clone()).await?;
        } else {
            let sender = self.gossip_sender.read().await.clone();
            sender
                .join_peers(bootstrap_ids)
                .await
                .map_err(|e| IrohNetError::Gossip(e.to_string()))?;
        }

        let mut joined_peers = Vec::with_capacity(admitted_bootstrap.len());
        for (peer, addr) in admitted_bootstrap {
            if let Ok(conn) = self.endpoint.connect(addr, SLFDB_ALPN).await {
                self.spawn_connection_task(peer, conn);
            }
            joined_peers.push(peer);
        }

        if let Err(e) = self.persist_cluster_state_now().await {
            warn!(error = %e, "failed persisting cluster state after join_via_ticket");
        }

        self.broadcast_heartbeat().await;
        Ok(joined_peers)
    }

    /// Actively dial and cache a `SLFDB_ALPN` connection to a peer and join it in gossip.
    pub async fn connect_peer(self: &Arc<Self>, addr: EndpointAddr) -> Result<IrohPeerId, IrohNetError> {
        let peer = self.register_peer(addr.clone());
        let conn = self
            .endpoint
            .connect(addr.clone(), SLFDB_ALPN)
            .await
            .map_err(|e| IrohNetError::Connect(e.to_string()))?;
        self.spawn_connection_task(peer, conn);
        let sender = self.gossip_sender.read().await.clone();
        let _ = sender.join_peers(vec![addr.id]).await;
        self.broadcast_heartbeat().await;
        Ok(peer)
    }

    /// Broadcast a cluster heartbeat carrying this node's current `EndpointAddr` over gossip.
    pub async fn broadcast_heartbeat(&self) {
        let env = GossipEnvelope::Heartbeat {
            sender: *self.local_peer.0.as_bytes(),
            addr: self.addr(),
            nonce: self.nonce.fetch_add(1, Ordering::Relaxed),
        };
        if let Ok(bytes) = postcard::to_allocvec(&env) {
            let sender = self.gossip_sender.read().await.clone();
            let _ = sender.broadcast(Bytes::from(bytes)).await;
        }
    }

    /// Drop the cached direct `SLFDB_ALPN` connection to `peer` without altering allowlist or
    /// gossip membership. Used to simulate broken direct paths or test gossip liveness TTL.
    pub async fn disconnect_direct_peer(&self, peer: &IrohPeerId) -> bool {
        let removed = self.connections.lock().await.remove(peer);
        if let Some(conn) = removed {
            conn.close(0u32.into(), b"disconnect_direct_peer");
            write_unpoisoned(&self.direct_peers).remove(peer);
            sync_online_peer(
                *peer,
                &self.allowlist,
                &self.direct_peers,
                &self.gossip_neighbors,
                &self.online_peers,
            );
            true
        } else {
            false
        }
    }

    /// Return the current consecutive reconnect failure count for a peer (0 when online or reset).
    pub fn peer_backoff_failures(&self, peer: &IrohPeerId) -> u32 {
        read_unpoisoned(&self.backoff_states)
            .get(peer)
            .map(|s| s.consecutive_failures)
            .unwrap_or(0)
    }

    /// Trigger an immediate liveness sweep: evict any gossip-only peer that has neither an active
    /// direct `SLFDB_ALPN` connection nor recent liveness activity within `peer_liveness_ttl`.
    /// Returns the list of peers evicted during this sweep.
    pub async fn sweep_stale_peers(&self) -> Vec<IrohPeerId> {
        let now = Instant::now();
        let ttl = self.peer_liveness_ttl;

        // First prune any cached direct connections whose underlying QUIC connection is closed.
        let closed_direct: Vec<IrohPeerId> = {
            let mut conns = self.connections.lock().await;
            let stale: Vec<IrohPeerId> = conns
                .iter()
                .filter_map(|(peer, conn)| conn.close_reason().map(|_| *peer))
                .collect();
            for peer in &stale {
                conns.remove(peer);
            }
            stale
        };
        if !closed_direct.is_empty() {
            let mut direct = write_unpoisoned(&self.direct_peers);
            for peer in &closed_direct {
                direct.remove(peer);
            }
        }

        // Snapshot peers currently holding an active direct connection (close_reason().is_none()).
        let active_direct: HashSet<IrohPeerId> = {
            let conns = self.connections.lock().await;
            conns
                .iter()
                .filter_map(|(peer, conn)| {
                    if conn.close_reason().is_none() {
                        Some(*peer)
                    } else {
                        None
                    }
                })
                .collect()
        };

        let gossip_candidates: Vec<IrohPeerId> = read_unpoisoned(&self.gossip_neighbors)
            .iter()
            .copied()
            .collect();

        let mut expired = Vec::new();
        {
            let liveness = read_unpoisoned(&self.peer_liveness);
            for peer in gossip_candidates {
                if active_direct.contains(&peer) {
                    continue;
                }
                let is_stale = match liveness.get(&peer) {
                    Some(entry) => now.saturating_duration_since(entry.last_seen) >= ttl,
                    None => true,
                };
                if is_stale {
                    expired.push(peer);
                }
            }
        }

        // Also ensure any peer in direct_peers without an open connection is cleaned up.
        let orphan_direct: Vec<IrohPeerId> = read_unpoisoned(&self.direct_peers)
            .iter()
            .copied()
            .filter(|p| !active_direct.contains(p))
            .collect();
        if !orphan_direct.is_empty() {
            let mut direct = write_unpoisoned(&self.direct_peers);
            for peer in &orphan_direct {
                direct.remove(peer);
            }
        }

        if !expired.is_empty() {
            {
                let mut neighbors = write_unpoisoned(&self.gossip_neighbors);
                for peer in &expired {
                    neighbors.remove(peer);
                }
            }
            {
                let mut liveness = write_unpoisoned(&self.peer_liveness);
                for peer in &expired {
                    liveness.remove(peer);
                }
            }
            self.metrics
                .liveness_expirations
                .fetch_add(expired.len() as u64, Ordering::Relaxed);
        }

        let mut affected: HashSet<IrohPeerId> = expired.iter().copied().collect();
        affected.extend(closed_direct);
        affected.extend(orphan_direct);
        for peer in &affected {
            sync_online_peer(
                *peer,
                &self.allowlist,
                &self.direct_peers,
                &self.gossip_neighbors,
                &self.online_peers,
            );
        }

        // Prune liveness & backoff entries for peers no longer on the allowlist.
        {
            let mut liveness = write_unpoisoned(&self.peer_liveness);
            liveness.retain(|peer, _| self.allowlist.is_allowed(peer));
        }
        {
            let mut backoffs = write_unpoisoned(&self.backoff_states);
            backoffs.retain(|peer, _| self.allowlist.is_allowed(peer));
        }

        if !expired.is_empty() {
            for peer in &expired {
                self.record_reconnect_failure(*peer);
            }
        }
        if !affected.is_empty() {
            self.reconnect_wake.notify_one();
        }

        expired
    }

    /// Gracefully shut down gossip, router, all background tasks (reconnect, heartbeat/liveness,
    /// gossip receiver supervisor, addr watcher, persistence worker), and the underlying endpoint.
    pub async fn close(&self) {
        // Flush any pending cluster state update before shutting down tasks.
        if self.persistence.is_some() {
            let _ = self.persist_cluster_state_now().await;
        }

        self.shutdown_token.cancel();
        self.reconnect_wake.notify_waiters();
        self.gossip_fault_notify.notify_waiters();
        if let Some(ref rt) = self.persistence {
            rt.notify.notify_waiters();
        }

        write_unpoisoned(&self.direct_peers).clear();
        write_unpoisoned(&self.gossip_neighbors).clear();
        write_unpoisoned(&self.online_peers).clear();
        write_unpoisoned(&self.peer_liveness).clear();
        write_unpoisoned(&self.backoff_states).clear();
        write_unpoisoned(&self.in_flight_dials).clear();

        {
            let mut conns = self.connections.lock().await;
            for (_, conn) in conns.drain() {
                conn.close(0u32.into(), b"shutdown");
            }
        }

        let _ = self.gossip.shutdown().await;
        let _ = self.router.shutdown().await;
        self.endpoint.close().await;

        let handles: Vec<tokio::task::JoinHandle<()>> = {
            let mut guard = self.background_tasks.lock().await;
            std::mem::take(&mut *guard)
        };
        for handle in handles {
            let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
        }
    }

    async fn track_task(&self, handle: tokio::task::JoinHandle<()>) {
        let mut guard = self.background_tasks.lock().await;
        guard.retain(|h| !h.is_finished());
        guard.push(handle);
    }

    fn reset_peer_backoff(&self, peer: &IrohPeerId) {
        write_unpoisoned(&self.backoff_states).remove(peer);
    }

    fn reset_all_backoffs(&self) {
        write_unpoisoned(&self.backoff_states).clear();
    }

    fn schedule_persist_immediate(&self) {
        if let Some(ref rt) = self.persistence {
            rt.request_immediate();
        }
    }

    fn schedule_persist_throttled(&self) {
        if let Some(ref rt) = self.persistence {
            rt.request_throttled();
        }
    }

    fn allowlist_bootstrap_ids(&self) -> Vec<EndpointId> {
        let mut ids: Vec<EndpointId> = self.allowlist.peers().into_iter().map(|p| p.0).collect();
        for addr in read_unpoisoned(&self.known_addrs).values() {
            if self.allowlist.is_allowed(&IrohPeerId(addr.id)) && !ids.contains(&addr.id) {
                ids.push(addr.id);
            }
        }
        ids
    }

    async fn resubscribe_topic(
        self: &Arc<Self>,
        new_topic: TopicId,
        bootstrap: Vec<EndpointId>,
    ) -> Result<(), IrohNetError> {
        let prev_cancel = {
            let mut guard = write_unpoisoned(&self.gossip_task_cancel);
            std::mem::replace(&mut *guard, self.shutdown_token.child_token())
        };
        prev_cancel.cancel();

        *write_unpoisoned(&self.topic_id) = new_topic;
        write_unpoisoned(&self.gossip_neighbors).clear();
        for peer in self.allowlist.peers() {
            sync_online_peer(
                peer,
                &self.allowlist,
                &self.direct_peers,
                &self.gossip_neighbors,
                &self.online_peers,
            );
        }

        let topic = self
            .gossip
            .subscribe(new_topic, bootstrap)
            .await
            .map_err(|e| IrohNetError::Gossip(e.to_string()))?;
        let (sender, receiver) = topic.split();
        *self.gossip_sender.write().await = sender;
        self.spawn_gossip_receiver(receiver).await;
        Ok(())
    }

    fn spawn_connection_task(self: &Arc<Self>, peer: IrohPeerId, conn: Connection) {
        let allowlist = self.allowlist.clone();
        let connections = Arc::clone(&self.connections);
        let direct_peers = Arc::clone(&self.direct_peers);
        let gossip_neighbors = Arc::clone(&self.gossip_neighbors);
        let online_peers = Arc::clone(&self.online_peers);
        let peer_liveness = Arc::clone(&self.peer_liveness);
        let backoff_states = Arc::clone(&self.backoff_states);
        let reconnect_wake = Arc::clone(&self.reconnect_wake);
        let initial_backoff = self.reconnect_initial_backoff;
        let max_backoff = self.reconnect_max_backoff;
        let inbox_tx = self.inbox_tx.clone();
        let metrics = Arc::clone(&self.metrics);
        // Synchronously mark peer online before task scheduling so callers observe it immediately.
        write_unpoisoned(&direct_peers).insert(peer);
        record_direct_liveness(&peer_liveness, peer);
        write_unpoisoned(&backoff_states).remove(&peer);
        sync_online_peer(peer, &allowlist, &direct_peers, &gossip_neighbors, &online_peers);
        tokio::spawn(async move {
            register_and_serve_connection(
                peer,
                conn,
                allowlist,
                connections,
                direct_peers,
                gossip_neighbors,
                online_peers,
                peer_liveness,
                backoff_states,
                reconnect_wake,
                initial_backoff,
                max_backoff,
                inbox_tx,
                metrics,
            )
            .await;
        });
    }

    /// Spawn the supervised gossip receiver loop.
    ///
    /// If `GossipReceiver` yields an error or ends unexpectedly while neither `shutdown_token`
    /// nor this generation's `gossip_task_cancel` has been cancelled, the supervisor backs off
    /// exponentially with jitter, re-subscribes to the current `topic_id` with all allowlisted
    /// bootstrap peers, swaps in the new `GossipSender`, increments `gossip_resubscribes`,
    /// and resumes receiving.
    async fn spawn_gossip_receiver(self: &Arc<Self>, initial_receiver: GossipReceiver) {
        let this = Arc::clone(self);
        let cancel = read_unpoisoned(&self.gossip_task_cancel).clone();
        let handle = tokio::spawn(async move {
            let mut receiver = initial_receiver;
            let mut resubscribe_failures: u32 = 0;

            loop {
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => return,
                        _ = this.gossip_fault_notify.notified() => {
                            warn!("gossip receiver stream fault triggered; entering self-heal resubscribe");
                            break;
                        }
                        item = receiver.next() => {
                            let Some(res) = item else {
                                break;
                            };
                            match res {
                                Ok(GossipEvent::NeighborUp(endpoint_id)) => {
                                    resubscribe_failures = 0;
                                    let peer = IrohPeerId(endpoint_id);
                                    if !this.allowlist.is_allowed(&peer) {
                                        this.allowlist.record_rejection();
                                        continue;
                                    }
                                    record_gossip_liveness(&this.peer_liveness, peer);
                                    this.reset_peer_backoff(&peer);
                                    write_unpoisoned(&this.gossip_neighbors).insert(peer);
                                    sync_online_peer(
                                        peer,
                                        &this.allowlist,
                                        &this.direct_peers,
                                        &this.gossip_neighbors,
                                        &this.online_peers,
                                    );
                                    this.broadcast_heartbeat().await;
                                }
                                Ok(GossipEvent::NeighborDown(endpoint_id)) => {
                                    let peer = IrohPeerId(endpoint_id);
                                    write_unpoisoned(&this.gossip_neighbors).remove(&peer);
                                    sync_online_peer(
                                        peer,
                                        &this.allowlist,
                                        &this.direct_peers,
                                        &this.gossip_neighbors,
                                        &this.online_peers,
                                    );
                                    if this.allowlist.is_allowed(&peer) {
                                        this.reconnect_wake.notify_one();
                                    }
                                }
                                Ok(GossipEvent::Received(msg)) => {
                                    resubscribe_failures = 0;
                                    let delivered_from = IrohPeerId(msg.delivered_from);
                                    if !this.allowlist.is_allowed(&delivered_from) {
                                        this.allowlist.record_rejection();
                                        continue;
                                    }
                                    record_gossip_liveness(&this.peer_liveness, delivered_from);
                                    let Ok(env) = postcard::from_bytes::<GossipEnvelope>(&msg.content) else {
                                        debug!("dropping malformed gossip envelope");
                                        continue;
                                    };
                                    match env {
                                        GossipEnvelope::WireFrame { sender, frame, .. } => {
                                            let Ok(sender_peer) = IrohPeerId::from_canonical_bytes(&sender) else {
                                                continue;
                                            };
                                            if sender_peer == this.local_peer {
                                                continue;
                                            }
                                            if !this.allowlist.is_allowed(&sender_peer) {
                                                this.allowlist.record_rejection();
                                                continue;
                                            }
                                            record_gossip_liveness(&this.peer_liveness, sender_peer);
                                            this.metrics.gossip_frames_received.fetch_add(1, Ordering::Relaxed);
                                            if this.broadcast_inbox_tx.send((sender_peer, frame)).await.is_err() {
                                                return;
                                            }
                                        }
                                        GossipEnvelope::Heartbeat { sender, addr, .. } => {
                                            let Ok(sender_peer) = IrohPeerId::from_canonical_bytes(&sender) else {
                                                continue;
                                            };
                                            if sender_peer == this.local_peer || addr.id != sender_peer.0 {
                                                continue;
                                            }
                                            if !this.allowlist.is_allowed(&sender_peer) {
                                                this.allowlist.record_rejection();
                                                continue;
                                            }
                                            this.metrics.heartbeats_received.fetch_add(1, Ordering::Relaxed);
                                            record_gossip_liveness(&this.peer_liveness, sender_peer);
                                            this.reset_peer_backoff(&sender_peer);
                                            let addr_changed = {
                                                let mut map = write_unpoisoned(&this.known_addrs);
                                                let changed = map.get(&sender_peer) != Some(&addr);
                                                map.insert(sender_peer, addr.clone());
                                                changed
                                            };
                                            this.memory_lookup.add_endpoint_info(addr);
                                            write_unpoisoned(&this.gossip_neighbors).insert(sender_peer);
                                            sync_online_peer(
                                                sender_peer,
                                                &this.allowlist,
                                                &this.direct_peers,
                                                &this.gossip_neighbors,
                                                &this.online_peers,
                                            );
                                            if addr_changed {
                                                this.schedule_persist_throttled();
                                            }
                                        }
                                    }
                                }
                                Ok(GossipEvent::Lagged) => {
                                    warn!("gossip receiver lagged; broadcasting heartbeat to refresh mesh");
                                    this.broadcast_heartbeat().await;
                                }
                                Ok(_) => {}
                                Err(e) => {
                                    warn!(error = %e, "gossip receiver stream error; scheduling self-heal resubscribe");
                                    break;
                                }
                            }
                        }
                    }
                }

                if cancel.is_cancelled() || this.shutdown_token.is_cancelled() {
                    return;
                }

                // Unexpected stream termination: backoff with jitter and re-subscribe.
                loop {
                    let delay = compute_backoff_with_jitter(
                        this.reconnect_initial_backoff,
                        this.reconnect_max_backoff,
                        resubscribe_failures,
                    );
                    tokio::select! {
                        _ = cancel.cancelled() => return,
                        _ = this.shutdown_token.cancelled() => return,
                        _ = tokio::time::sleep(delay) => {}
                    }

                    if cancel.is_cancelled() || this.shutdown_token.is_cancelled() {
                        return;
                    }

                    let current_topic = this.topic_id();
                    let bootstrap = this.allowlist_bootstrap_ids();
                    match this.gossip.subscribe(current_topic, bootstrap).await {
                        Ok(topic) => {
                            let (new_sender, new_receiver) = topic.split();
                            *this.gossip_sender.write().await = new_sender;
                            this.metrics
                                .gossip_resubscribes
                                .fetch_add(1, Ordering::Relaxed);
                            resubscribe_failures = 0;
                            receiver = new_receiver;
                            this.broadcast_heartbeat().await;
                            this.reconnect_wake.notify_one();
                            break;
                        }
                        Err(e) => {
                            warn!(
                                error = %e,
                                failures = resubscribe_failures,
                                "gossip self-heal resubscribe failed; retrying with backoff"
                            );
                            resubscribe_failures = resubscribe_failures.saturating_add(1);
                        }
                    }
                }
            }
        });
        self.track_task(handle).await;
    }

    /// Inject a simulated gossip stream termination into the active receiver supervisor so it
    /// exercises its real backoff + re-subscription self-healing loop (used for fault testing).
    pub fn simulate_gossip_stream_failure(&self) {
        self.gossip_fault_notify.notify_one();
    }

    /// Manually trigger a gossip topic self-heal resubscription using the current topic and
    /// allowlisted peers, incrementing `gossip_resubscribes`.
    ///
    /// Useful when recovering from externally detected network resets or testing gossip recovery.
    pub async fn heal_gossip_subscription(self: &Arc<Self>) -> Result<(), IrohNetError> {
        if self.shutdown_token.is_cancelled() {
            return Ok(());
        }
        let topic = self.topic_id();
        let bootstrap = self.allowlist_bootstrap_ids();
        self.resubscribe_topic(topic, bootstrap).await?;
        self.metrics
            .gossip_resubscribes
            .fetch_add(1, Ordering::Relaxed);
        self.broadcast_heartbeat().await;
        self.reconnect_wake.notify_one();
        Ok(())
    }

    async fn spawn_heartbeat_and_liveness_loop(self: &Arc<Self>) {
        let this = Arc::clone(self);
        let cancel = self.shutdown_token.clone();
        // Run sweeps at least twice per liveness TTL or every heartbeat_interval, whichever is shorter.
        let sweep_interval = self
            .heartbeat_interval
            .min(self.peer_liveness_ttl / 2)
            .max(Duration::from_millis(20));
        let heartbeat_interval = self.heartbeat_interval;

        let handle = tokio::spawn(async move {
            let mut hb_ticker = tokio::time::interval(heartbeat_interval);
            hb_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut sweep_ticker = tokio::time::interval(sweep_interval);
            sweep_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = hb_ticker.tick() => {
                        this.broadcast_heartbeat().await;
                    }
                    _ = sweep_ticker.tick() => {
                        let _ = this.sweep_stale_peers().await;
                    }
                }
            }
        });
        self.track_task(handle).await;
    }

    async fn spawn_addr_watcher(self: &Arc<Self>) {
        let this = Arc::clone(self);
        let cancel = self.shutdown_token.clone();
        let handle = tokio::spawn(async move {
            let mut watcher = this.endpoint.watch_addr();
            let mut last_addr = this.endpoint.addr();
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    res = watcher.updated() => {
                        let Ok(new_addr) = res else { break; };
                        if new_addr != last_addr {
                            debug!(?new_addr, "local EndpointAddr changed; resetting peer backoffs and broadcasting heartbeat");
                            last_addr = new_addr;
                            this.reset_all_backoffs();
                            this.broadcast_heartbeat().await;
                            this.reconnect_wake.notify_one();
                        }
                    }
                }
            }
        });
        self.track_task(handle).await;
    }

    async fn spawn_persistence_worker(self: &Arc<Self>) {
        let Some(rt) = self.persistence.clone() else {
            return;
        };
        let this = Arc::clone(self);
        let cancel = self.shutdown_token.clone();
        let handle = tokio::spawn(async move {
            let mut seen_immediate: u64 = 0;
            let mut seen_throttled: u64 = 0;
            loop {
                let cur_imm = rt.dirty_immediate.load(Ordering::SeqCst);
                let cur_thr = rt.dirty_throttled.load(Ordering::SeqCst);
                let has_imm = cur_imm != seen_immediate;
                let has_thr = cur_thr != seen_throttled;

                if !has_imm && !has_thr {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = rt.notify.notified() => continue,
                    }
                }

                if !has_imm && has_thr {
                    let wait_dur = {
                        let last = rt.last_persisted.lock().await;
                        last.as_ref().and_then(|(_, at)| {
                            let elapsed = at.elapsed();
                            rt.min_interval.checked_sub(elapsed)
                        })
                    };
                    if let Some(delay) = wait_dur {
                        tokio::select! {
                            _ = cancel.cancelled() => break,
                            _ = tokio::time::sleep(delay) => {}
                            _ = rt.notify.notified() => {
                                // Immediate request may have arrived; re-check before sleeping further.
                                if rt.dirty_immediate.load(Ordering::SeqCst) == seen_immediate {
                                    continue;
                                }
                            }
                        }
                    }
                }

                if cancel.is_cancelled() {
                    break;
                }

                seen_immediate = rt.dirty_immediate.load(Ordering::SeqCst);
                seen_throttled = rt.dirty_throttled.load(Ordering::SeqCst);
                if let Err(e) = this.persist_cluster_state_now().await {
                    warn!(error = %e, "background cluster state persistence failed");
                }
            }
        });
        self.track_task(handle).await;
    }

    async fn spawn_reconnect_driver(self: &Arc<Self>) {
        let this = Arc::clone(self);
        let cancel = self.shutdown_token.clone();
        let scan_interval = (self.reconnect_initial_backoff / 2)
            .max(Duration::from_millis(25))
            .min(Duration::from_secs(1));

        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(scan_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = this.reconnect_wake.notified() => {}
                    _ = ticker.tick() => {}
                }

                if cancel.is_cancelled() {
                    break;
                }

                this.drive_reconnect_pass().await;
            }
        });
        self.track_task(handle).await;
    }

    async fn drive_reconnect_pass(self: &Arc<Self>) {
        let now = Instant::now();
        let allowed = self.allowlist.peers();
        if allowed.is_empty() {
            return;
        }

        let online_snapshot: HashSet<IrohPeerId> =
            read_unpoisoned(&self.online_peers).iter().copied().collect();

        // Keep backoff map bounded to currently allowlisted offline peers.
        {
            let mut backoffs = write_unpoisoned(&self.backoff_states);
            backoffs.retain(|peer, _| {
                self.allowlist.is_allowed(peer) && !online_snapshot.contains(peer)
            });
        }

        let mut due_peers = Vec::new();
        for peer in allowed {
            if online_snapshot.contains(&peer) {
                continue;
            }
            if read_unpoisoned(&self.in_flight_dials).contains(&peer) {
                continue;
            }
            let due = read_unpoisoned(&self.backoff_states)
                .get(&peer)
                .map(|s| now >= s.next_attempt_at)
                .unwrap_or(true);
            if due {
                due_peers.push(peer);
            }
        }

        for peer in due_peers {
            if self.shutdown_token.is_cancelled() {
                break;
            }
            let Ok(permit) = Arc::clone(&self.dial_semaphore).try_acquire_owned() else {
                // Reached max_concurrent_dials; remaining peers will be picked up next pass.
                break;
            };
            {
                let mut inflight = write_unpoisoned(&self.in_flight_dials);
                if !inflight.insert(peer) {
                    drop(permit);
                    continue;
                }
            }

            let this = Arc::clone(self);
            let cancel = self.shutdown_token.clone();
            tokio::spawn(async move {
                let _permit = permit;
                this.attempt_reconnect_peer(peer, cancel).await;
                write_unpoisoned(&this.in_flight_dials).remove(&peer);
            });
        }
    }

    async fn attempt_reconnect_peer(self: &Arc<Self>, peer: IrohPeerId, cancel: CancellationToken) {
        if cancel.is_cancelled() || !self.allowlist.is_allowed(&peer) {
            return;
        }

        self.metrics
            .reconnect_attempts
            .fetch_add(1, Ordering::Relaxed);

        let known_addr = read_unpoisoned(&self.known_addrs).get(&peer).cloned();
        let dial_addr = if let Some(addr) = known_addr {
            self.memory_lookup.add_endpoint_info(addr.clone());
            addr
        } else {
            EndpointAddr::from(peer.0)
        };

        // Re-join gossip topology with this peer (idempotent).
        {
            let sender = self.gossip_sender.read().await.clone();
            let _ = tokio::select! {
                _ = cancel.cancelled() => return,
                res = tokio::time::timeout(self.reconnect_dial_timeout, sender.join_peers(vec![peer.0])) => res,
            };
        }

        // If peer already became online via inbound connection or gossip NeighborUp while joining, count success.
        if self.is_peer_online(&peer) {
            self.reset_peer_backoff(&peer);
            self.metrics
                .reconnect_successes
                .fetch_add(1, Ordering::Relaxed);
            self.broadcast_heartbeat().await;
            return;
        }

        // Actively dial SLFDB_ALPN with dial timeout so direct transport & presence recover rapidly.
        let dial_res = tokio::select! {
            _ = cancel.cancelled() => return,
            res = tokio::time::timeout(
                self.reconnect_dial_timeout,
                self.endpoint.connect(dial_addr, SLFDB_ALPN),
            ) => res,
        };

        match dial_res {
            Ok(Ok(conn)) => {
                if !self.allowlist.is_allowed(&peer) || cancel.is_cancelled() {
                    conn.close(ALLOWLIST_CLOSE_REJECTED.into(), b"peer removed or shutdown");
                    return;
                }
                self.spawn_connection_task(peer, conn);
                self.reset_peer_backoff(&peer);
                self.metrics
                    .reconnect_successes
                    .fetch_add(1, Ordering::Relaxed);
                let sender = self.gossip_sender.read().await.clone();
                let _ = sender.join_peers(vec![peer.0]).await;
                self.broadcast_heartbeat().await;
            }
            Ok(Err(e)) => {
                debug!(?peer, error = %e, "background reconnect dial failed");
                self.record_reconnect_failure(peer);
            }
            Err(_) => {
                debug!(?peer, timeout = ?self.reconnect_dial_timeout, "background reconnect dial timed out");
                self.record_reconnect_failure(peer);
            }
        }
    }

    fn record_reconnect_failure(&self, peer: IrohPeerId) {
        if !self.allowlist.is_allowed(&peer) || self.is_peer_online(&peer) {
            return;
        }
        let mut backoffs = write_unpoisoned(&self.backoff_states);
        let prev_failures = backoffs
            .get(&peer)
            .map(|s| s.consecutive_failures)
            .unwrap_or(0);
        let delay = compute_backoff_with_jitter(
            self.reconnect_initial_backoff,
            self.reconnect_max_backoff,
            prev_failures,
        );
        backoffs.insert(
            peer,
            PeerBackoffState {
                consecutive_failures: prev_failures.saturating_add(1),
                next_attempt_at: Instant::now() + delay,
            },
        );
    }

    async fn write_frame_on_conn(conn: &Connection, payload: &[u8]) -> Result<(), SyncError> {
        let mut send = conn
            .open_uni()
            .await
            .map_err(|e| SyncError::Transport(e.to_string()))?;
        send.write_all(payload)
            .await
            .map_err(|e| SyncError::Transport(e.to_string()))?;
        send.finish()
            .map_err(|e| SyncError::Transport(e.to_string()))?;
        Ok(())
    }
}

impl Transport<IrohPeerId> for IrohTransport {
    fn local_peer(&self) -> &IrohPeerId {
        &self.local_peer
    }

    async fn send_frame(&self, to: &IrohPeerId, frame: WireFrame) -> Result<(), SyncError> {
        if !self.allowlist.is_allowed(to) {
            self.allowlist.record_rejection();
            return Err(SyncError::Disconnected(format!(
                "peer {to:?} is not in allowlist"
            )));
        }
        let payload = postcard::to_allocvec(&frame)
            .map_err(|e| SyncError::InvalidFrame(e.to_string()))?;

        // Check cached connection first; reconnect once on stale connection.
        let cached = {
            let mut conns = self.connections.lock().await;
            match conns.get(to) {
                Some(c) if c.close_reason().is_none() => Some(c.clone()),
                Some(_) => {
                    conns.remove(to);
                    None
                }
                None => None,
            }
        };

        if let Some(conn) = cached {
            if Self::write_frame_on_conn(&conn, &payload).await.is_ok() {
                record_direct_liveness(&self.peer_liveness, *to);
                self.metrics.direct_frames_sent.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            self.connections.lock().await.remove(to);
            write_unpoisoned(&self.direct_peers).remove(to);
            sync_online_peer(
                *to,
                &self.allowlist,
                &self.direct_peers,
                &self.gossip_neighbors,
                &self.online_peers,
            );
        }

        let addr = read_unpoisoned(&self.known_addrs)
            .get(to)
            .cloned()
            .unwrap_or_else(|| EndpointAddr::from(to.0));
        let conn = tokio::time::timeout(
            self.reconnect_dial_timeout,
            self.endpoint.connect(addr, SLFDB_ALPN),
        )
        .await
        .map_err(|_| SyncError::Timeout("SLFDB_ALPN connect timed out".into()))?
        .map_err(|e| SyncError::Transport(e.to_string()))?;

        // Register incoming stream reader for the newly dialed connection.
        let allowlist = self.allowlist.clone();
        let connections = Arc::clone(&self.connections);
        let direct_peers = Arc::clone(&self.direct_peers);
        let gossip_neighbors = Arc::clone(&self.gossip_neighbors);
        let online_peers = Arc::clone(&self.online_peers);
        let peer_liveness = Arc::clone(&self.peer_liveness);
        let backoff_states = Arc::clone(&self.backoff_states);
        let reconnect_wake = Arc::clone(&self.reconnect_wake);
        let initial_backoff = self.reconnect_initial_backoff;
        let max_backoff = self.reconnect_max_backoff;
        let inbox_tx = self.inbox_tx.clone();
        let metrics = Arc::clone(&self.metrics);
        let peer = *to;
        let conn_for_task = conn.clone();
        write_unpoisoned(&direct_peers).insert(peer);
        record_direct_liveness(&peer_liveness, peer);
        write_unpoisoned(&backoff_states).remove(&peer);
        sync_online_peer(peer, &allowlist, &direct_peers, &gossip_neighbors, &online_peers);
        tokio::spawn(async move {
            register_and_serve_connection(
                peer,
                conn_for_task,
                allowlist,
                connections,
                direct_peers,
                gossip_neighbors,
                online_peers,
                peer_liveness,
                backoff_states,
                reconnect_wake,
                initial_backoff,
                max_backoff,
                inbox_tx,
                metrics,
            )
            .await;
        });

        Self::write_frame_on_conn(&conn, &payload).await?;
        self.metrics.direct_frames_sent.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn recv_frame(&self) -> Option<(IrohPeerId, WireFrame)> {
        let mut rx = self.inbox_rx.lock().await;
        tokio::select! {
            _ = self.shutdown_token.cancelled() => None,
            item = rx.recv() => item,
        }
    }
}

impl PeerPresence<IrohPeerId> for IrohTransport {
    fn online_peers(&self) -> Vec<IrohPeerId> {
        read_unpoisoned(&self.online_peers).iter().copied().collect()
    }

    fn is_peer_online(&self, peer: &IrohPeerId) -> bool {
        read_unpoisoned(&self.online_peers).contains(peer)
    }
}

impl TopicBroadcast<IrohPeerId> for IrohTransport {
    async fn broadcast_frame(&self, frame: WireFrame) -> Result<(), SyncError> {
        let env = GossipEnvelope::WireFrame {
            sender: *self.local_peer.0.as_bytes(),
            nonce: self.nonce.fetch_add(1, Ordering::Relaxed),
            frame,
        };
        let payload = postcard::to_allocvec(&env)
            .map_err(|e| SyncError::InvalidFrame(e.to_string()))?;
        let sender = self.gossip_sender.read().await.clone();
        sender
            .broadcast(Bytes::from(payload))
            .await
            .map_err(|e| SyncError::Transport(e.to_string()))?;
        self.metrics.gossip_frames_sent.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn recv_broadcast(&self) -> Option<(IrohPeerId, WireFrame)> {
        let mut rx = self.broadcast_inbox_rx.lock().await;
        tokio::select! {
            _ = self.shutdown_token.cancelled() => None,
            item = rx.recv() => item,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_exponentially_with_jitter_and_cap() {
        let init = Duration::from_millis(100);
        let cap = Duration::from_millis(500);
        for _ in 0..32 {
            let d0 = compute_backoff_with_jitter(init, cap, 0);
            assert!(d0 >= Duration::from_millis(75) && d0 <= Duration::from_millis(125));
            let d1 = compute_backoff_with_jitter(init, cap, 1);
            assert!(d1 >= Duration::from_millis(150) && d1 <= Duration::from_millis(250));
            let d10 = compute_backoff_with_jitter(init, cap, 10);
            assert!(d10 >= Duration::from_millis(375) && d10 <= cap);
        }
    }

    #[test]
    fn config_liveness_ttl_respects_default_and_lower_bound() {
        let cfg = IrohConfig::default().with_heartbeat_interval(Duration::from_secs(5));
        assert_eq!(cfg.effective_peer_liveness_ttl(), Duration::from_secs(15));

        let tiny = IrohConfig::default()
            .with_heartbeat_interval(Duration::from_millis(10))
            .with_peer_liveness_ttl(Duration::from_millis(5));
        assert_eq!(tiny.effective_peer_liveness_ttl(), MIN_PEER_LIVENESS_TTL);
    }
}
