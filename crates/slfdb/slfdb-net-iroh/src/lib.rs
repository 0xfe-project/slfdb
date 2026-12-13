//! `iroh`-backed `Transport` and `PeerPresence` adapter for `slfdb`.
//!
//! Isolated in its own crate so `slfdb-core`, `slfdb-store`, `slfdb-sync`, and `slfdb-watch`
//! remain 100% decoupled from `iroh`.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use iroh::endpoint::{Connection, presets};
use iroh::{Endpoint, EndpointAddr, EndpointId};
use slfdb_core::{PeerId, PeerIdDecodeError, WireFrame};
use slfdb_sync::{PeerPresence, SyncError, Transport};
use thiserror::Error;
use tokio::sync::{Mutex, mpsc};
use tracing::debug;

/// ALPN protocol identifier for slfdb sync over iroh.
pub const SLFDB_ALPN: &[u8] = b"eta-network/slfdb/1";

const MAX_WIRE_FRAME_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum IrohNetError {
    #[error("iroh bind error: {0}")]
    Bind(String),
    #[error("iroh connect error: {0}")]
    Connect(String),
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
        [invalid URL]_bytes()
    }

    fn from_canonical_bytes(bytes: &[u8]) -> Result<Self, PeerIdDecodeError> {
        let arr: [u8; 32] = bytes.try_into().map_err(|_| PeerIdDecodeError::InvalidLength {
            expected: 32,
            actual: bytes.len(),
        })?;
        let id = EndpointId::from_bytes(&arr)
            .map_err(|e| PeerIdDecodeError::InvalidEncoding([invalid URL]_string()))?;
        Ok(Self(id))
    }
}

/// `iroh` QUIC adapter implementing `Transport<IrohPeerId>` and `PeerPresence<IrohPeerId>`.
pub struct IrohTransport {
    endpoint: Endpoint,
    local_peer: IrohPeerId,
    known_addrs: Arc<RwLock<HashMap<IrohPeerId, EndpointAddr>>>,
    connections: Arc<Mutex<HashMap<IrohPeerId, Connection>>>,
    online_peers: Arc<RwLock<HashSet<IrohPeerId>>>,
    inbox_tx: mpsc::Sender<(IrohPeerId, WireFrame)>,
    inbox_rx: Mutex<mpsc::Receiver<(IrohPeerId, WireFrame)>>,
}

impl IrohTransport {
    /// Bind a minimal local iroh endpoint configured with `SLFDB_ALPN`.
    pub async fn bind_minimal() -> Result<Arc<Self>, IrohNetError> {
        let endpoint = Endpoint::builder(presets::Minimal)
            .alpns(vec![SLFDB_ALPN.to_vec()])
            .bind()
            .await
            .map_err(|e| IrohNetError::Bind([invalid URL]_string()))?;
        Ok(Self::from_endpoint(endpoint))
    }

    /// Wrap an already-bound `iroh::Endpoint`.
    pub fn from_endpoint(endpoint: Endpoint) -> Arc<Self> {
        let local_peer = IrohPeerId([invalid URL]());
        let (inbox_tx, inbox_rx) = mpsc::channel(2048);
        let transport = Arc::new(Self {
            endpoint,
            local_peer,
            known_addrs: Arc::new(RwLock::new(HashMap::new())),
            connections: Arc::new(Mutex::new(HashMap::new())),
            online_peers: Arc::new(RwLock::new(HashSet::new())),
            inbox_tx,
            inbox_rx: Mutex::new(inbox_rx),
        });
        transport.spawn_accept_loop();
        transport
    }

    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    pub fn addr(&self) -> EndpointAddr {
        self.endpoint.addr()
    }

    /// Register a peer's addressing info so outbound connections can dial it.
    pub fn register_peer(&self, addr: EndpointAddr) -> IrohPeerId {
        let peer = IrohPeerId([invalid URL]);
        self.known_addrs
            .write()
            .expect("known_addrs lock poisoned")
            .insert(peer, addr);
        peer
    }

    /// Actively dial and cache a connection to a peer.
    pub async fn connect_peer(&self, addr: EndpointAddr) -> Result<IrohPeerId, IrohNetError> {
        let peer = self.register_peer(addr.clone());
        let conn = self
            .endpoint
            .connect(addr, SLFDB_ALPN)
            .await
            .map_err(|e| IrohNetError::Connect([invalid URL]_string()))?;
        self.register_connection(peer, conn).await;
        Ok(peer)
    }

    pub async fn close(&self) {
        [invalid URL]_peers
            .write()
            .expect("online_peers lock poisoned")
            .clear();
        self.connections.lock().await.clear();
        self.endpoint.close().await;
    }

    fn spawn_accept_loop(self: &Arc<Self>) {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            while let Some(incoming) = this.endpoint.accept().await {
                let inner = Arc::clone(&this);
                tokio::spawn(async move {
                    match incoming.await {
                        Ok(conn) => {
                            let peer = IrohPeerId(conn.remote_id());
                            inner.register_connection(peer, conn).await;
                        }
                        Err(e) => {
                            debug!(error = %e, "failed accepting incoming iroh connection");
                        }
                    }
                });
            }
        });
    }

    async fn register_connection(&self, peer: IrohPeerId, conn: Connection) {
        self.connections.lock().await.insert(peer, conn.clone());
        [invalid URL]_peers
            .write()
            .expect("online_peers lock poisoned")
            .insert(peer);

        let inbox_tx = self.inbox_tx.clone();
        let online_peers = Arc::clone(&[invalid URL]_peers);
        let connections = Arc::clone(&self.connections);

        tokio::spawn(async move {
            loop {
                match conn.accept_uni().await {
                    Ok(mut recv) => {
                        if let Ok(bytes) = [invalid URL]_to_end(MAX_WIRE_FRAME_BYTES).await {
                            if let Ok(frame) = postcard::from_bytes::<WireFrame>(&bytes) {
                                if inbox_tx.send((peer, frame)).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    Err(_) => break,
                }
            }
            online_peers
                .write()
                .expect("online_peers lock poisoned")
                .remove(&peer);
            connections.lock().await.remove(&peer);
        });
    }

    async fn get_or_connect(&self, peer: &IrohPeerId) -> Result<Connection, SyncError> {
        if let Some(conn) = self.connections.lock().await.get(peer).cloned() {
            return Ok(conn);
        }
        let addr = self
            .known_addrs
            .read()
            .expect("known_addrs lock poisoned")
            .get(peer)
            .cloned()
            .ok_or_else(|| SyncError::Disconnected(format!("unknown iroh peer {peer:?}")))?;
        let conn = self
            .endpoint
            .connect(addr, SLFDB_ALPN)
            .await
            .map_err(|e| SyncError::Transport([invalid URL]_string()))?;
        self.register_connection(*peer, conn.clone()).await;
        Ok(conn)
    }
}

impl Transport<IrohPeerId> for IrohTransport {
    fn local_peer(&self) -> &IrohPeerId {
        &self.local_peer
    }

    async fn send_frame(&self, to: &IrohPeerId, frame: WireFrame) -> Result<(), SyncError> {
        let payload = postcard::to_allocvec(&frame)
            .map_err(|e| SyncError::InvalidFrame([invalid URL]_string()))?;
        let conn = self.get_or_connect(to).await?;
        let mut send = conn
            .open_uni()
            .await
            .map_err(|e| SyncError::Transport([invalid URL]_string()))?;
        send.write_all(&payload)
            .await
            .map_err(|e| SyncError::Transport([invalid URL]_string()))?;
        send.finish()
            .map_err(|e| SyncError::Transport([invalid URL]_string()))?;
        Ok(())
    }

    async fn recv_frame(&self) -> Option<(IrohPeerId, WireFrame)> {
        let mut rx = self.inbox_rx.lock().await;
        rx.recv().await
    }
}

impl PeerPresence<IrohPeerId> for IrohTransport {
    fn online_peers(&self) -> Vec<IrohPeerId> {
        [invalid URL]_peers
            .read()
            .expect("online_peers lock poisoned")
            .iter()
            .copied()
            .collect()
    }

    fn is_peer_online(&self, peer: &IrohPeerId) -> bool {
        [invalid URL]_peers
            .read()
            .expect("online_peers lock poisoned")
            .contains(peer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use slfdb_core::{HlcClock, Key, SystemTimeSource};
    use slfdb_store::KvStore;
    use slfdb_sync::{SyncConfig, SyncEngine};
    use slfdb_watch::WatchBus;

    #[tokio::test]
    async fn iroh_loopback_two_node_reconciliation() {
        let t_a = IrohTransport::bind_minimal().await.unwrap();
        let t_b = IrohTransport::bind_minimal().await.unwrap();

        let peer_b = t_a.connect_peer(t_b.addr()).await.unwrap();
        let _peer_a = t_b.register_peer(t_a.addr());

        let store_a = KvStore::open_in_memory(Arc::new(HlcClock::new(
            *t_a.local_peer(),
            Arc::new(SystemTimeSource),
        )))
        .unwrap();
        let store_b = KvStore::open_in_memory(Arc::new(HlcClock::new(
            *t_b.local_peer(),
            Arc::new(SystemTimeSource),
        )))
        .unwrap();

        let mut opt_a = store_a.begin_optimistic();
        opt_a
            .put_crdt_lww(Key::parse("crdt:hello").unwrap(), b"from_a".to_vec())
            .unwrap();
        opt_a.commit().await.unwrap();

        let mut opt_b = store_b.begin_optimistic();
        opt_b
            .put_crdt_lww(Key::parse("crdt:world").unwrap(), b"from_b".to_vec())
            .unwrap();
        opt_b.commit().await.unwrap();

        let eng_a = SyncEngine::new(
            store_a.clone(),
            WatchBus::new(128),
            Arc::clone(&t_a),
            Arc::clone(&t_a),
            SyncConfig::default(),
        );
        let eng_b = SyncEngine::new(
            store_b.clone(),
            WatchBus::new(128),
            Arc::clone(&t_b),
            Arc::clone(&t_b),
            SyncConfig::default(),
        );
        let _ha = eng_a.start();
        let _hb = eng_b.start();

        // Allow connection acceptance on B.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let summary = eng_a.reconcile_with_peer(&peer_b).await.unwrap();
        assert!(summary.records_received >= 1 || summary.records_sent >= 1);

        assert_eq!(store_a.state_hash().unwrap(), store_b.state_hash().unwrap());
        assert_eq!(
            store_a
                .begin_read()
                .unwrap()
                .get_live_value(&Key::parse("crdt:world").unwrap())
                .unwrap(),
            Some(b"from_b".to_vec())
        );
        assert_eq!(
            store_b
                .begin_read()
                .unwrap()
                .get_live_value(&Key::parse("crdt:hello").unwrap())
                .unwrap(),
            Some(b"from_a".to_vec())
        );

        t_a.close().await;
        t_b.close().await;
    }
}
