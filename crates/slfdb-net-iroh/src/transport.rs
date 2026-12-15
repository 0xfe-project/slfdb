//! Multi-protocol iroh transport (`Router` + `iroh-gossip` + `SLFDB_ALPN` + `INVITE_ALPN`).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use iroh::address_lookup::memory::MemoryLookup;
use iroh::endpoint::{Connection, ConnectionError, presets};
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use iroh::{Endpoint, EndpointAddr, EndpointId, SecretKey};
use iroh_gossip::{Event as GossipEvent, Gossip, GossipReceiver, GossipSender, TopicId};
use iroh_mdns_address_lookup::MdnsAddressLookup;
use serde::{Deserialize, Serialize};
use slfdb_core::{PeerId, WireFrame};
use slfdb_sync::{PeerPresence, SyncError, TopicBroadcast, Transport};
use tokio::sync::{Mutex, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::auth::{
    ALLOWLIST_CLOSE_REJECTED, AdmittedPeer, Allowlist, AllowlistHook, INVITE_ALPN,
    INVITE_CLOSE_ACCEPTED, INVITE_CLOSE_REJECTED, InviteProtocolHandler, InviteRedeemRequest,
    InviteTicket,
};
use crate::relay::RelaySettings;
use crate::{IrohNetError, IrohPeerId, SLFDB_ALPN, read_unpoisoned, write_unpoisoned};

const MAX_WIRE_FRAME_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_GOSSIP_MAX_MESSAGE_SIZE: usize = 64 * 1024;
const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);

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
}

/// Counters for observing multi-protocol traffic and allowlist enforcement.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IrohTransportMetrics {
    pub direct_frames_sent: u64,
    pub direct_frames_received: u64,
    pub gossip_frames_sent: u64,
    pub gossip_frames_received: u64,
    pub heartbeats_received: u64,
    pub rejected_connections: u64,
}

#[derive(Debug, Default)]
struct TransportMetricsAtomic {
    direct_frames_sent: AtomicU64,
    direct_frames_received: AtomicU64,
    gossip_frames_sent: AtomicU64,
    gossip_frames_received: AtomicU64,
    heartbeats_received: AtomicU64,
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

#[derive(Debug, Clone)]
struct SlfdbProtocolHandler {
    allowlist: Allowlist,
    connections: Arc<Mutex<HashMap<IrohPeerId, Connection>>>,
    direct_peers: Arc<RwLock<HashSet<IrohPeerId>>>,
    gossip_neighbors: Arc<RwLock<HashSet<IrohPeerId>>>,
    online_peers: Arc<RwLock<HashSet<IrohPeerId>>>,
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
    inbox_tx: mpsc::Sender<(IrohPeerId, WireFrame)>,
    metrics: Arc<TransportMetricsAtomic>,
) {
    let conn_id = conn.stable_id();
    connections.lock().await.insert(peer, conn.clone());
    write_unpoisoned(&direct_peers).insert(peer);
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
}

/// Multi-protocol `iroh` adapter implementing `Transport`, `PeerPresence`, and `TopicBroadcast`.
pub struct IrohTransport {
    endpoint: Endpoint,
    router: Router,
    gossip: Gossip,
    gossip_sender: Arc<tokio::sync::RwLock<GossipSender>>,
    gossip_task_cancel: Arc<RwLock<CancellationToken>>,
    memory_lookup: MemoryLookup,
    local_peer: IrohPeerId,
    topic_id: Arc<RwLock<TopicId>>,
    allowlist: Allowlist,
    invite_secrets: Arc<RwLock<HashSet<[u8; 32]>>>,
    known_addrs: Arc<RwLock<HashMap<IrohPeerId, EndpointAddr>>>,
    connections: Arc<Mutex<HashMap<IrohPeerId, Connection>>>,
    direct_peers: Arc<RwLock<HashSet<IrohPeerId>>>,
    gossip_neighbors: Arc<RwLock<HashSet<IrohPeerId>>>,
    online_peers: Arc<RwLock<HashSet<IrohPeerId>>>,
    inbox_tx: mpsc::Sender<(IrohPeerId, WireFrame)>,
    inbox_rx: Mutex<mpsc::Receiver<(IrohPeerId, WireFrame)>>,
    broadcast_inbox_tx: mpsc::Sender<(IrohPeerId, WireFrame)>,
    broadcast_inbox_rx: Mutex<mpsc::Receiver<(IrohPeerId, WireFrame)>>,
    nonce: AtomicU64,
    metrics: Arc<TransportMetricsAtomic>,
    shutdown_token: CancellationToken,
    heartbeat_interval: Duration,
}

impl IrohTransport {
    /// Bind an offline/local-only iroh transport (`RelayMode::Disabled`, mDNS disabled for
    /// minimal loopback tests).
    pub async fn bind_minimal() -> Result<Arc<Self>, IrohNetError> {
        Self::bind(IrohConfig::offline_local().with_mdns(false)).await
    }

    /// Bind a full multi-protocol `IrohTransport` with `Router`, `iroh-gossip`, `SLFDB_ALPN`,
    /// `INVITE_ALPN`, configurable `RelayMode`, optional mDNS discovery, and allowlist hooks.
    pub async fn bind(config: IrohConfig) -> Result<Arc<Self>, IrohNetError> {
        let relay_mode = config.relay.build_relay_mode()?;
        let secret_key = config.secret_key.unwrap_or_else(SecretKey::generate);
        let local_peer = IrohPeerId(secret_key.public());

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

        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(secret_key)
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

        let transport = Arc::new(Self {
            endpoint,
            router,
            gossip,
            gossip_sender,
            gossip_task_cancel,
            memory_lookup,
            local_peer,
            topic_id,
            allowlist,
            invite_secrets,
            known_addrs,
            connections,
            direct_peers,
            gossip_neighbors,
            online_peers,
            inbox_tx,
            inbox_rx: Mutex::new(inbox_rx),
            broadcast_inbox_tx,
            broadcast_inbox_rx: Mutex::new(broadcast_inbox_rx),
            nonce: AtomicU64::new(1),
            metrics,
            shutdown_token,
            heartbeat_interval: config.heartbeat_interval,
        });

        transport.spawn_gossip_receiver(receiver);
        transport.spawn_heartbeat_loop();

        // Forward newly admitted invite peers into the active gossip swarm.
        let admitted_transport = Arc::clone(&transport);
        let admitted_cancel = transport.shutdown_token.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = admitted_cancel.cancelled() => break,
                    Some(admitted) = admitted_rx.recv() => {
                        let sender = admitted_transport.gossip_sender.read().await.clone();
                        let _ = sender.join_peers(vec![admitted.peer.0]).await;
                        admitted_transport.broadcast_heartbeat().await;
                    }
                    else => break,
                }
            }
        });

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

    /// Snapshot transport traffic & allowlist enforcement counters.
    pub fn metrics(&self) -> IrohTransportMetrics {
        IrohTransportMetrics {
            direct_frames_sent: self.metrics.direct_frames_sent.load(Ordering::Relaxed),
            direct_frames_received: self.metrics.direct_frames_received.load(Ordering::Relaxed),
            gossip_frames_sent: self.metrics.gossip_frames_sent.load(Ordering::Relaxed),
            gossip_frames_received: self.metrics.gossip_frames_received.load(Ordering::Relaxed),
            heartbeats_received: self.metrics.heartbeats_received.load(Ordering::Relaxed),
            rejected_connections: self.allowlist.rejected_count(),
        }
    }

    /// Add a peer to the allowlist without registering an address.
    pub fn allow_peer(&self, peer: IrohPeerId) -> bool {
        self.allowlist.allow(peer)
    }

    /// Remove a peer from the allowlist and immediately sever active connections & presence.
    pub async fn remove_peer(&self, peer: &IrohPeerId) -> bool {
        let removed = self.allowlist.remove(peer);
        write_unpoisoned(&self.known_addrs).remove(peer);
        self.memory_lookup.remove_endpoint_info(peer.0);
        write_unpoisoned(&self.direct_peers).remove(peer);
        write_unpoisoned(&self.gossip_neighbors).remove(peer);
        write_unpoisoned(&self.online_peers).remove(peer);
        if let Some(conn) = self.connections.lock().await.remove(peer) {
            conn.close(ALLOWLIST_CLOSE_REJECTED.into(), b"removed from allowlist");
        }
        removed
    }

    /// Register a trusted peer's addressing info (adds to allowlist, address book, and MemoryLookup).
    pub fn register_peer(&self, addr: EndpointAddr) -> IrohPeerId {
        let peer = IrohPeerId(addr.id);
        if peer != self.local_peer {
            self.allowlist.allow(peer);
            write_unpoisoned(&self.known_addrs).insert(peer, addr.clone());
            self.memory_lookup.add_endpoint_info(addr);
        }
        peer
    }

    /// Update a peer's addressing info without modifying allowlist membership.
    pub fn update_peer_addr(&self, addr: EndpointAddr) -> IrohPeerId {
        let peer = IrohPeerId(addr.id);
        if peer != self.local_peer {
            write_unpoisoned(&self.known_addrs).insert(peer, addr.clone());
            self.memory_lookup.add_endpoint_info(addr);
        }
        peer
    }

    /// Return the last known `EndpointAddr` for a peer (from tickets, registration, or gossip heartbeats).
    pub fn known_peer_addr(&self, peer: &IrohPeerId) -> Option<EndpointAddr> {
        read_unpoisoned(&self.known_addrs).get(peer).cloned()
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

    /// Gracefully shut down gossip, router, background tasks, and the underlying endpoint.
    pub async fn close(&self) {
        self.shutdown_token.cancel();
        write_unpoisoned(&self.direct_peers).clear();
        write_unpoisoned(&self.gossip_neighbors).clear();
        write_unpoisoned(&self.online_peers).clear();
        {
            let mut conns = self.connections.lock().await;
            for (_, conn) in conns.drain() {
                conn.close(0u32.into(), b"shutdown");
            }
        }
        let _ = self.gossip.shutdown().await;
        let _ = self.router.shutdown().await;
        self.endpoint.close().await;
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

        let topic = self
            .gossip
            .subscribe(new_topic, bootstrap)
            .await
            .map_err(|e| IrohNetError::Gossip(e.to_string()))?;
        let (sender, receiver) = topic.split();
        *self.gossip_sender.write().await = sender;
        self.spawn_gossip_receiver(receiver);
        Ok(())
    }

    fn spawn_connection_task(self: &Arc<Self>, peer: IrohPeerId, conn: Connection) {
        let allowlist = self.allowlist.clone();
        let connections = Arc::clone(&self.connections);
        let direct_peers = Arc::clone(&self.direct_peers);
        let gossip_neighbors = Arc::clone(&self.gossip_neighbors);
        let online_peers = Arc::clone(&self.online_peers);
        let inbox_tx = self.inbox_tx.clone();
        let metrics = Arc::clone(&self.metrics);
        // Synchronously mark peer online before task scheduling so callers observe it immediately.
        write_unpoisoned(&direct_peers).insert(peer);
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
                inbox_tx,
                metrics,
            )
            .await;
        });
    }

    fn spawn_gossip_receiver(self: &Arc<Self>, mut receiver: GossipReceiver) {
        let this = Arc::clone(self);
        let cancel = read_unpoisoned(&self.gossip_task_cancel).clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    item = receiver.next() => {
                        let Some(res) = item else { break; };
                        match res {
                            Ok(GossipEvent::NeighborUp(endpoint_id)) => {
                                let peer = IrohPeerId(endpoint_id);
                                if !this.allowlist.is_allowed(&peer) {
                                    this.allowlist.record_rejection();
                                    continue;
                                }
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
                            }
                            Ok(GossipEvent::Received(msg)) => {
                                let delivered_from = IrohPeerId(msg.delivered_from);
                                if !this.allowlist.is_allowed(&delivered_from) {
                                    this.allowlist.record_rejection();
                                    continue;
                                }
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
                                        this.metrics.gossip_frames_received.fetch_add(1, Ordering::Relaxed);
                                        if this.broadcast_inbox_tx.send((sender_peer, frame)).await.is_err() {
                                            break;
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
                                        write_unpoisoned(&this.known_addrs).insert(sender_peer, addr.clone());
                                        this.memory_lookup.add_endpoint_info(addr);
                                        write_unpoisoned(&this.gossip_neighbors).insert(sender_peer);
                                        sync_online_peer(
                                            sender_peer,
                                            &this.allowlist,
                                            &this.direct_peers,
                                            &this.gossip_neighbors,
                                            &this.online_peers,
                                        );
                                    }
                                }
                            }
                            Ok(_) => {}
                            Err(e) => {
                                debug!(error = %e, "gossip receiver error");
                                break;
                            }
                        }
                    }
                }
            }
        });
    }

    fn spawn_heartbeat_loop(self: &Arc<Self>) {
        let this = Arc::clone(self);
        let cancel = self.shutdown_token.clone();
        let interval_dur = self.heartbeat_interval;
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval_dur);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        this.broadcast_heartbeat().await;
                    }
                }
            }
        });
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
                self.metrics.direct_frames_sent.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
            self.connections.lock().await.remove(to);
        }

        let addr = read_unpoisoned(&self.known_addrs)
            .get(to)
            .cloned()
            .unwrap_or_else(|| EndpointAddr::from(to.0));
        let conn = self
            .endpoint
            .connect(addr, SLFDB_ALPN)
            .await
            .map_err(|e| SyncError::Transport(e.to_string()))?;

        // Register incoming stream reader for the newly dialed connection.
        let allowlist = self.allowlist.clone();
        let connections = Arc::clone(&self.connections);
        let direct_peers = Arc::clone(&self.direct_peers);
        let gossip_neighbors = Arc::clone(&self.gossip_neighbors);
        let online_peers = Arc::clone(&self.online_peers);
        let inbox_tx = self.inbox_tx.clone();
        let metrics = Arc::clone(&self.metrics);
        let peer = *to;
        let conn_for_task = conn.clone();
        write_unpoisoned(&direct_peers).insert(peer);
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
        rx.recv().await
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
