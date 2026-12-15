use serde::{Deserialize, Serialize};

use crate::clock::HlcTimestamp;
use crate::key::{Key, KeyPrefixFilter};
use crate::peer::PeerId;

/// Pessimistic prefix lock proposal broadcast during `begin lock <prefix> <ttl>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LockProposal<P: PeerId> {
    pub lock_id: u64,
    pub prefix: KeyPrefixFilter,
    pub proposer: P,
    pub fencing_token: u64,
    pub ttl_ms: u64,
    pub request_hash: [u8; 32],
}

impl<P: PeerId> LockProposal<P> {
    pub fn new(
        lock_id: u64,
        prefix: KeyPrefixFilter,
        proposer: P,
        fencing_token: u64,
        ttl_ms: u64,
    ) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(prefix.as_str().as_bytes());
        hasher.update(&[0]);
        hasher.update(proposer.as_canonical_bytes());
        hasher.update(&lock_id.to_be_bytes());
        hasher.update(&fencing_token.to_be_bytes());
        let request_hash = *hasher.finalize().as_bytes();
        Self {
            lock_id,
            prefix,
            proposer,
            fencing_token,
            ttl_ms,
            request_hash,
        }
    }
}

/// Single mutation inside a pessimistic `Changeset`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ChangesetOp {
    Set { key: Key, value: Vec<u8> },
    Delete { key: Key },
}

impl ChangesetOp {
    pub fn key(&self) -> &Key {
        match self {
            ChangesetOp::Set { key, .. } | ChangesetOp::Delete { key } => key,
        }
    }
}

/// Atomic changeset broadcast on `end` of a pessimistic transaction.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Changeset<P: PeerId> {
    pub lock_id: u64,
    pub prefix: KeyPrefixFilter,
    pub proposer: P,
    pub fencing_token: u64,
    pub hlc: HlcTimestamp,
    pub ops: Vec<ChangesetOp>,
}

/// Current protocol version for framed wire messages.
pub const WIRE_PROTOCOL_VERSION: u16 = 1;

/// Frame header sent separately from payload chunks so N4 non-header packet drop can be tested.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FrameHeader {
    pub msg_id: u64,
    pub version: u16,
    pub msg_kind: u8,
    pub total_chunks: u32,
    pub payload_len: u32,
    pub checksum: [u8; 32],
}

/// One payload chunk belonging to a framed message.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FramePayload {
    pub msg_id: u64,
    pub chunk_index: u32,
    pub total_chunks: u32,
    pub data: Vec<u8>,
}

/// Wire-level frame distinguishing header packets from payload packets.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum WireFrame {
    Header(FrameHeader),
    Payload(FramePayload),
}

impl WireFrame {
    pub fn is_header(&self) -> bool {
        matches!(self, WireFrame::Header(_))
    }

    pub fn msg_id(&self) -> u64 {
        match self {
            WireFrame::Header(h) => h.msg_id,
            WireFrame::Payload(p) => p.msg_id,
        }
    }
}
