use std::future::Future;

use serde::{Deserialize, Serialize};
use slfdb_core::{PeerId, WireFrame};

use crate::error::SyncError;

/// Participation state of a node in the P2P cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PeerStatus {
    /// Not reachable on the network.
    Offline,
    /// Reconnected and still catching up; excluded from pessimistic lock quorum and cannot acquire/approve locks.
    CatchingUp,
    /// Fully synchronized and eligible to participate in pessimistic lock voting.
    Online,
}

/// Network transport trait completely decoupled from iroh or any concrete transport.
pub trait Transport<P: PeerId>: Send + Sync + 'static {
    fn local_peer(&self) -> &P;

    fn send_frame(
        &self,
        to: &P,
        frame: WireFrame,
    ) -> impl Future<Output = Result<(), SyncError>> + Send;

    fn recv_frame(&self) -> impl Future<Output = Option<(P, WireFrame)>> + Send;
}

/// Online peer membership tracker.
pub trait PeerPresence<P: PeerId>: Send + Sync + 'static {
    /// Currently connected remote peers (excluding local peer).
    fn online_peers(&self) -> Vec<P>;

    fn is_peer_online(&self, peer: &P) -> bool;
}

/// Optional topic/broadcast channel abstraction (e.g. gossip mesh).
///
/// Used for small crdt:/docs: delta pushes, oversized-update lightweight hints
/// (state_hash + keys), and periodic heartbeats. Pessimistic sync: lock voting,
/// changeset commits, and persistence Acks remain strictly on point-to-point Transport.
pub trait TopicBroadcast<P: PeerId>: Send + Sync + 'static {
    fn broadcast_frame(
        &self,
        frame: WireFrame,
    ) -> impl Future<Output = Result<(), SyncError>> + Send;

    fn recv_broadcast(&self) -> impl Future<Output = Option<(P, WireFrame)>> + Send;
}

/// Default no-op broadcast implementation used when SyncEngine::new is constructed
/// without a TopicBroadcast channel.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopBroadcast;

impl<P: PeerId> TopicBroadcast<P> for NoopBroadcast {
    async fn broadcast_frame(&self, _frame: WireFrame) -> Result<(), SyncError> {
        Ok(())
    }

    async fn recv_broadcast(&self) -> Option<(P, WireFrame)> {
        None
    }
}
