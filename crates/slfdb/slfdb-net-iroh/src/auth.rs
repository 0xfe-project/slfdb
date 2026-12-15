//! Invite Ticket encoding/decoding and cluster allowlist authentication.
//!
//! Designed for small trusted clusters (2-20 nodes): peers join via an Invite Ticket
//! containing the cluster `TopicId`, bootstrap `EndpointAddr`s, and a redemption secret.
//! Once admitted to the allowlist, a peer is trusted; non-allowlist peers are rejected
//! at the QUIC handshake (`EndpointHooks`) and protocol handler layers.

use std::collections::HashSet;
use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use data_encoding::BASE64URL_NOPAD;
use iroh::address_lookup::memory::MemoryLookup;
use iroh::endpoint::{
    AfterHandshakeOutcome, BeforeConnectOutcome, Connection, EndpointHooks,
};
use iroh::protocol::{AcceptError, ProtocolHandler};
use iroh::{EndpointAddr, EndpointId};
use iroh_gossip::TopicId;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::{IrohNetError, IrohPeerId, read_unpoisoned, write_unpoisoned};

/// ALPN protocol used exclusively to redeem an `InviteTicket` and join the cluster allowlist.
pub const INVITE_ALPN: &[u8] = b"eta-network/slfdb-invite/1";

/// Human-readable prefix for encoded invite tickets.
pub const INVITE_TICKET_PREFIX: &str = "slfdb1:";

/// Current wire version for `InviteTicket`.
pub const INVITE_TICKET_VERSION: u16 = 1;

/// Maximum serialized size for an invite redemption payload (16 KiB).
const MAX_INVITE_REQUEST_BYTES: usize = 16 * 1024;

/// Connection close code when an invite redemption succeeds.
pub(crate) const INVITE_CLOSE_ACCEPTED: u32 = 1;

/// Connection close code when an invite redemption is rejected.
pub(crate) const INVITE_CLOSE_REJECTED: u32 = 403;

/// Connection close code when an unauthorized peer is rejected by the allowlist hook.
pub(crate) const ALLOWLIST_CLOSE_REJECTED: u32 = 403;

/// Self-contained cluster invitation ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InviteTicket {
    pub version: u16,
    pub topic_id: [u8; 32],
    pub bootstrap: Vec<EndpointAddr>,
    pub invite_secret: [u8; 32],
}

impl InviteTicket {
    pub fn new(topic_id: TopicId, bootstrap: Vec<EndpointAddr>, invite_secret: [u8; 32]) -> Self {
        Self {
            version: INVITE_TICKET_VERSION,
            topic_id: *topic_id.as_bytes(),
            bootstrap,
            invite_secret,
        }
    }

    pub fn topic_id(&self) -> TopicId {
        TopicId::from_bytes(self.topic_id)
    }

    /// Encode this ticket into a compact, copy-pasteable string (`slfdb1:<base64url>`).
    pub fn encode(&self) -> Result<String, IrohNetError> {
        if self.bootstrap.is_empty() {
            return Err(IrohNetError::InvalidTicket(
                "invite ticket must contain at least one bootstrap address".into(),
            ));
        }
        let bytes = postcard::to_allocvec(self)
            .map_err(|e| IrohNetError::InvalidTicket(e.to_string()))?;
        Ok(format!("{INVITE_TICKET_PREFIX}{}", BASE64URL_NOPAD.encode(&bytes)))
    }

    /// Decode an invite ticket string produced by `InviteTicket::encode`.
    pub fn decode(raw: &str) -> Result<Self, IrohNetError> {
        let trimmed = raw.trim();
        let payload = trimmed.strip_prefix(INVITE_TICKET_PREFIX).ok_or_else(|| {
            IrohNetError::InvalidTicket(format!(
                "missing expected prefix '{INVITE_TICKET_PREFIX}'"
            ))
        })?;
        let bytes = BASE64URL_NOPAD
            .decode(payload.as_bytes())
            .map_err(|e| IrohNetError::InvalidTicket(format!("invalid base64url: {e}")))?;
        let ticket: Self = postcard::from_bytes(&bytes)
            .map_err(|e| IrohNetError::InvalidTicket(format!("invalid payload: {e}")))?;
        if ticket.version != INVITE_TICKET_VERSION {
            return Err(IrohNetError::InvalidTicket(format!(
                "unsupported ticket version {}",
                ticket.version
            )));
        }
        if ticket.bootstrap.is_empty() {
            return Err(IrohNetError::InvalidTicket(
                "invite ticket contains no bootstrap addresses".into(),
            ));
        }
        Ok(ticket)
    }
}

impl fmt::Display for InviteTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.encode() {
            Ok(s) => f.write_str(&s),
            Err(_) => f.write_str("<invalid-invite-ticket>"),
        }
    }
}

impl FromStr for InviteTicket {
    type Err = IrohNetError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::decode(s)
    }
}

/// Payload sent over `INVITE_ALPN` by a joining node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct InviteRedeemRequest {
    pub topic_id: [u8; 32],
    pub invite_secret: [u8; 32],
    pub joiner_addr: EndpointAddr,
}

/// Thread-safe allowlist of trusted cluster members.
#[derive(Debug, Clone)]
pub struct Allowlist {
    local_peer: IrohPeerId,
    peers: Arc<RwLock<HashSet<IrohPeerId>>>,
    rejected_count: Arc<AtomicU64>,
}

impl Allowlist {
    pub fn new(local_peer: IrohPeerId) -> Self {
        Self {
            local_peer,
            peers: Arc::new(RwLock::new(HashSet::new())),
            rejected_count: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Add a peer to the allowlist. Returns `true` if newly inserted.
    pub fn allow(&self, peer: IrohPeerId) -> bool {
        if peer == self.local_peer {
            return false;
        }
        write_unpoisoned(&self.peers).insert(peer)
    }

    /// Remove a peer from the allowlist. Returns `true` if it was present.
    pub fn remove(&self, peer: &IrohPeerId) -> bool {
        write_unpoisoned(&self.peers).remove(peer)
    }

    /// Check whether a peer is authorized to communicate on cluster protocols.
    pub fn is_allowed(&self, peer: &IrohPeerId) -> bool {
        if *peer == self.local_peer {
            return true;
        }
        read_unpoisoned(&self.peers).contains(peer)
    }

    /// Return all currently allowed remote peers.
    pub fn peers(&self) -> Vec<IrohPeerId> {
        read_unpoisoned(&self.peers).iter().copied().collect()
    }

    pub fn len(&self) -> usize {
        read_unpoisoned(&self.peers).len()
    }

    pub fn is_empty(&self) -> bool {
        read_unpoisoned(&self.peers).is_empty()
    }

    pub fn record_rejection(&self) {
        self.rejected_count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn rejected_count(&self) -> u64 {
        self.rejected_count.load(Ordering::Relaxed)
    }
}

/// `iroh::endpoint::EndpointHooks` enforcing allowlist membership across both
/// `SLFDB_ALPN` and `iroh-gossip` connections while permitting `INVITE_ALPN`.
#[derive(Debug, Clone)]
pub(crate) struct AllowlistHook {
    allowlist: Allowlist,
}

impl AllowlistHook {
    pub(crate) fn new(allowlist: Allowlist) -> Self {
        Self { allowlist }
    }
}

impl EndpointHooks for AllowlistHook {
    async fn before_connect<'a>(
        &'a self,
        remote_addr: &'a EndpointAddr,
        alpn: &'a [u8],
    ) -> BeforeConnectOutcome {
        if alpn == INVITE_ALPN {
            return BeforeConnectOutcome::Accept;
        }
        let peer = IrohPeerId(remote_addr.id);
        if self.allowlist.is_allowed(&peer) {
            BeforeConnectOutcome::Accept
        } else {
            debug!(?peer, alpn = ?String::from_utf8_lossy(alpn), "blocking outbound connect to non-allowlisted peer");
            self.allowlist.record_rejection();
            BeforeConnectOutcome::Reject
        }
    }

    async fn after_handshake<'a>(&'a self, conn: &'a Connection) -> AfterHandshakeOutcome {
        if conn.alpn() == INVITE_ALPN {
            return AfterHandshakeOutcome::Accept;
        }
        let peer = IrohPeerId(conn.remote_id());
        if self.allowlist.is_allowed(&peer) {
            AfterHandshakeOutcome::Accept
        } else {
            warn!(?peer, alpn = ?String::from_utf8_lossy(conn.alpn()), "rejecting connection from non-allowlisted peer");
            self.allowlist.record_rejection();
            AfterHandshakeOutcome::Reject {
                error_code: ALLOWLIST_CLOSE_REJECTED.into(),
                reason: b"peer not in allowlist".to_vec(),
            }
        }
    }
}

/// Event emitted when a remote peer successfully redeems an invite ticket.
#[derive(Debug, Clone)]
pub(crate) struct AdmittedPeer {
    pub peer: IrohPeerId,
}

/// `ProtocolHandler` for `INVITE_ALPN` that validates ticket secrets and admits peers.
#[derive(Debug, Clone)]
pub(crate) struct InviteProtocolHandler {
    topic_id: Arc<RwLock<TopicId>>,
    invite_secrets: Arc<RwLock<HashSet<[u8; 32]>>>,
    allowlist: Allowlist,
    memory_lookup: MemoryLookup,
    known_addrs: Arc<RwLock<std::collections::HashMap<IrohPeerId, EndpointAddr>>>,
    admitted_tx: mpsc::Sender<AdmittedPeer>,
}

impl InviteProtocolHandler {
    pub(crate) fn new(
        topic_id: Arc<RwLock<TopicId>>,
        invite_secrets: Arc<RwLock<HashSet<[u8; 32]>>>,
        allowlist: Allowlist,
        memory_lookup: MemoryLookup,
        known_addrs: Arc<RwLock<std::collections::HashMap<IrohPeerId, EndpointAddr>>>,
        admitted_tx: mpsc::Sender<AdmittedPeer>,
    ) -> Self {
        Self {
            topic_id,
            invite_secrets,
            allowlist,
            memory_lookup,
            known_addrs,
            admitted_tx,
        }
    }
}

impl ProtocolHandler for InviteProtocolHandler {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let remote_id: EndpointId = connection.remote_id();
        let mut recv = connection.accept_uni().await?;
        let bytes = match recv.read_to_end(MAX_INVITE_REQUEST_BYTES).await {
            Ok(b) => b,
            Err(e) => {
                debug!(error = %e, "failed reading invite redeem request");
                connection.close(INVITE_CLOSE_REJECTED.into(), b"invalid invite request");
                return Ok(());
            }
        };

        let req: InviteRedeemRequest = match postcard::from_bytes(&bytes) {
            Ok(r) => r,
            Err(e) => {
                debug!(error = %e, "failed decoding invite redeem request");
                self.allowlist.record_rejection();
                connection.close(INVITE_CLOSE_REJECTED.into(), b"malformed invite request");
                return Ok(());
            }
        };

        let expected_topic = *read_unpoisoned(&self.topic_id).as_bytes();
        let secret_valid = read_unpoisoned(&self.invite_secrets).contains(&req.invite_secret);

        if req.topic_id != expected_topic || !secret_valid || req.joiner_addr.id != remote_id {
            warn!(%remote_id, "rejecting invalid invite ticket redemption");
            self.allowlist.record_rejection();
            connection.close(INVITE_CLOSE_REJECTED.into(), b"invalid invite ticket");
            return Ok(());
        }

        let peer = IrohPeerId(remote_id);
        self.allowlist.allow(peer);
        write_unpoisoned(&self.known_addrs).insert(peer, req.joiner_addr.clone());
        self.memory_lookup.add_endpoint_info(req.joiner_addr.clone());
        let _ = self.admitted_tx.try_send(AdmittedPeer { peer });

        connection.close(INVITE_CLOSE_ACCEPTED.into(), b"welcome");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use iroh::{RelayUrl, SecretKey, TransportAddr};

    #[test]
    fn invite_ticket_roundtrip_encode_decode() {
        let sk = SecretKey::generate();
        let mut addrs = BTreeSet::new();
        addrs.insert(TransportAddr::Ip(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
            12345,
        )));
        addrs.insert(TransportAddr::Relay(
            RelayUrl::from_str("https://relay.eta.0xfe.tech").unwrap(),
        ));
        let ep_addr = EndpointAddr {
            id: sk.public(),
            addrs,
        };
        let topic = TopicId::from_bytes([0xAB; 32]);
        let secret = [0xCD; 32];
        let ticket = InviteTicket::new(topic, vec![ep_addr], secret);

        let encoded = ticket.encode().unwrap();
        assert!(encoded.starts_with(INVITE_TICKET_PREFIX));
        assert_eq!(ticket.to_string(), encoded);

        let decoded = InviteTicket::decode(&encoded).unwrap();
        assert_eq!(decoded, ticket);
        assert_eq!(decoded.topic_id(), topic);

        let parsed: InviteTicket = encoded.parse().unwrap();
        assert_eq!(parsed, ticket);
    }

    #[test]
    fn invite_ticket_rejects_invalid_inputs() {
        assert!(matches!(
            InviteTicket::decode("wrongprefix:abc"),
            Err(IrohNetError::InvalidTicket(_))
        ));
        assert!(matches!(
            InviteTicket::decode("slfdb1:!!!not-base64!!!"),
            Err(IrohNetError::InvalidTicket(_))
        ));

        let empty = InviteTicket::new(TopicId::from_bytes([1; 32]), vec![], [2; 32]);
        assert!(matches!(empty.encode(), Err(IrohNetError::InvalidTicket(_))));

        // Unsupported version
        let mut bad_ver = InviteTicket::new(
            TopicId::from_bytes([1; 32]),
            vec![EndpointAddr::from(SecretKey::generate().public())],
            [3; 32],
        );
        bad_ver.version = 99;
        let raw = format!(
            "{INVITE_TICKET_PREFIX}{}",
            BASE64URL_NOPAD.encode(&postcard::to_allocvec(&bad_ver).unwrap())
        );
        assert!(matches!(
            InviteTicket::decode(&raw),
            Err(IrohNetError::InvalidTicket(_))
        ));
    }
}
