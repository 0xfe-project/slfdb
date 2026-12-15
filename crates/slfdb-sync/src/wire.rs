use std::collections::{BTreeMap, HashMap};
use std::io::{Cursor, Read};

use serde::{Deserialize, Serialize};
use slfdb_core::{
    Changeset, ChangesetOp, CodecError, FrameHeader, FramePayload, HlcTimestamp, Key,
    KeyPrefixFilter, LockProposal, MvRegisterState, MvSibling, PeerId, RecordMeta, RecordValue,
    StoredRecord, ValueOrTombstone, VersionVector, WIRE_PROTOCOL_VERSION, WireFrame,
};
use slfdb_store::RangeFingerprint;

use crate::error::SyncError;
use crate::net::PeerStatus;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireMvSibling {
    pub value: ValueOrTombstone,
    pub hlc: HlcTimestamp,
    pub author_bytes: Vec<u8>,
    pub version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireMvRegister {
    pub siblings: Vec<WireMvSibling>,
    pub context: VersionVector,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireRecordValue {
    Scalar(ValueOrTombstone),
    MvRegister(WireMvRegister),
    Doc(Vec<u8>),
    DocTombstone,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireRecord {
    pub key: String,
    pub value: WireRecordValue,
    pub hlc: HlcTimestamp,
    pub author_bytes: Vec<u8>,
    pub fencing_token: Option<u64>,
}

impl WireRecord {
    pub fn from_stored<P: PeerId>(rec: &StoredRecord<P>) -> Self {
        let value = match &rec.value {
            RecordValue::Scalar(v) => WireRecordValue::Scalar(v.clone()),
            RecordValue::Doc(b) => WireRecordValue::Doc(b.clone()),
            RecordValue::DocTombstone => WireRecordValue::DocTombstone,
            RecordValue::MvRegister(mv) => WireRecordValue::MvRegister(WireMvRegister {
                siblings: mv
                    .siblings
                    .iter()
                    .map(|s| WireMvSibling {
                        value: s.value.clone(),
                        hlc: s.hlc,
                        author_bytes: s.author_id.as_canonical_bytes().to_vec(),
                        version: s.version,
                    })
                    .collect(),
                context: mv.context.clone(),
            }),
        };
        Self {
            key: rec.key.as_str().to_string(),
            value,
            hlc: rec.meta.hlc,
            author_bytes: rec.meta.author_id.as_canonical_bytes().to_vec(),
            fencing_token: rec.meta.fencing_token,
        }
    }

    pub fn to_stored<P: PeerId>(&self) -> Result<StoredRecord<P>, SyncError> {
        let key = Key::parse(&self.key)?;
        let author_id = P::from_canonical_bytes(&self.author_bytes)?;
        let value = match &self.value {
            WireRecordValue::Scalar(v) => RecordValue::Scalar(v.clone()),
            WireRecordValue::Doc(b) => RecordValue::Doc(b.clone()),
            WireRecordValue::DocTombstone => RecordValue::DocTombstone,
            WireRecordValue::MvRegister(mv) => {
                let mut siblings = Vec::with_capacity(mv.siblings.len());
                for s in &mv.siblings {
                    siblings.push(MvSibling {
                        value: s.value.clone(),
                        hlc: s.hlc,
                        author_id: P::from_canonical_bytes(&s.author_bytes)?,
                        version: s.version,
                    });
                }
                RecordValue::MvRegister(MvRegisterState {
                    siblings,
                    context: mv.context.clone(),
                })
            }
        };
        Ok(StoredRecord {
            key,
            value,
            meta: RecordMeta {
                hlc: self.hlc,
                author_id,
                updated_at_local_ms: 0,
                fencing_token: self.fencing_token,
            },
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireLockProposal {
    pub lock_id: u64,
    pub prefix: String,
    pub proposer_bytes: Vec<u8>,
    pub fencing_token: u64,
    pub ttl_ms: u64,
    pub request_hash: [u8; 32],
}

impl WireLockProposal {
    pub fn from_proposal<P: PeerId>(p: &LockProposal<P>) -> Self {
        Self {
            lock_id: p.lock_id,
            prefix: p.prefix.as_str().to_string(),
            proposer_bytes: p.proposer.as_canonical_bytes().to_vec(),
            fencing_token: p.fencing_token,
            ttl_ms: p.ttl_ms,
            request_hash: p.request_hash,
        }
    }

    pub fn to_proposal<P: PeerId>(&self) -> Result<LockProposal<P>, SyncError> {
        Ok(LockProposal {
            lock_id: self.lock_id,
            prefix: KeyPrefixFilter::parse(&self.prefix)?,
            proposer: P::from_canonical_bytes(&self.proposer_bytes)?,
            fencing_token: self.fencing_token,
            ttl_ms: self.ttl_ms,
            request_hash: self.request_hash,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireChangeset {
    pub lock_id: u64,
    pub prefix: String,
    pub proposer_bytes: Vec<u8>,
    pub fencing_token: u64,
    pub hlc: HlcTimestamp,
    pub ops: Vec<ChangesetOp>,
}

impl WireChangeset {
    pub fn from_changeset<P: PeerId>(cs: &Changeset<P>) -> Self {
        Self {
            lock_id: cs.lock_id,
            prefix: cs.prefix.as_str().to_string(),
            proposer_bytes: cs.proposer.as_canonical_bytes().to_vec(),
            fencing_token: cs.fencing_token,
            hlc: cs.hlc,
            ops: cs.ops.clone(),
        }
    }

    pub fn to_changeset<P: PeerId>(&self) -> Result<Changeset<P>, SyncError> {
        Ok(Changeset {
            lock_id: self.lock_id,
            prefix: KeyPrefixFilter::parse(&self.prefix)?,
            proposer: P::from_canonical_bytes(&self.proposer_bytes)?,
            fencing_token: self.fencing_token,
            hlc: self.hlc,
            ops: self.ops.clone(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeSubFp {
    pub start: Option<String>,
    pub end: Option<String>,
    pub fingerprint: RangeFingerprint,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RangeReplyKind {
    Match,
    Split(Vec<RangeSubFp>),
    Records {
        batch_id: u64,
        cursor: u32,
        total_batches: u32,
        records: Vec<WireRecord>,
    },
}

/// All high-level protocol messages exchanged between slfdb peers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SyncMessage {
    RangeCheckReq {
        req_id: u64,
        start: Option<String>,
        end: Option<String>,
        fingerprint: RangeFingerprint,
        resume_cursor: u32,
    },
    RangeCheckResp {
        req_id: u64,
        start: Option<String>,
        end: Option<String>,
        reply: RangeReplyKind,
    },
    PushBatchReq {
        batch_id: u64,
        cursor: u32,
        total_batches: u32,
        records: Vec<WireRecord>,
    },
    PushBatchAck {
        batch_id: u64,
        cursor: u32,
        ok: bool,
        storage_full: bool,
        error: Option<String>,
    },
    DocStateVectorReq {
        req_id: u64,
        key: String,
        state_vector: Vec<u8>,
    },
    DocDeltaResp {
        req_id: u64,
        key: String,
        delta: Vec<u8>,
        is_tombstone: bool,
        hlc: HlcTimestamp,
        author_bytes: Vec<u8>,
    },
    LockVoteReq {
        req_id: u64,
        proposal: WireLockProposal,
    },
    LockVoteResp {
        req_id: u64,
        lock_id: u64,
        granted: bool,
        current_fencing_token: u64,
        reason: String,
    },
    LockRelease {
        lock_id: u64,
        prefix: String,
        proposer_bytes: Vec<u8>,
        fencing_token: u64,
    },
    ChangesetCommitReq {
        req_id: u64,
        changeset: WireChangeset,
    },
    ChangesetCommitAck {
        req_id: u64,
        lock_id: u64,
        ok: bool,
        storage_full: bool,
        error: Option<String>,
    },
    StatusAnnounce {
        status: PeerStatus,
        max_fencing_token: u64,
    },
    /// Broadcast push of small crdt:/docs: delta records (<= inline threshold)
    /// with piggybacked cluster state hash and max fencing token.
    GossipPush {
        records: Vec<WireRecord>,
        state_hash: [u8; 32],
        max_fencing_token: u64,
    },
    /// Lightweight broadcast hint / heartbeat carrying state_hash, max_fencing_token,
    /// and optional keys for oversized updates that peers should pull via P2P Transport.
    GossipHint {
        state_hash: [u8; 32],
        max_fencing_token: u64,
        keys: Vec<String>,
    },
}

impl SyncMessage {
    pub fn msg_kind(&self) -> u8 {
        match self {
            SyncMessage::RangeCheckReq { .. } => 1,
            SyncMessage::RangeCheckResp { .. } => 2,
            SyncMessage::PushBatchReq { .. } => 3,
            SyncMessage::PushBatchAck { .. } => 4,
            SyncMessage::DocStateVectorReq { .. } => 5,
            SyncMessage::DocDeltaResp { .. } => 6,
            SyncMessage::LockVoteReq { .. } => 7,
            SyncMessage::LockVoteResp { .. } => 8,
            SyncMessage::LockRelease { .. } => 9,
            SyncMessage::ChangesetCommitReq { .. } => 10,
            SyncMessage::ChangesetCommitAck { .. } => 11,
            SyncMessage::StatusAnnounce { .. } => 12,
            SyncMessage::GossipPush { .. } => 13,
            SyncMessage::GossipHint { .. } => 14,
        }
    }
}

/// Serialize a `SyncMessage` with `postcard`, compress with pure-Rust `zstd`,
/// and split into a `FrameHeader` followed by one or more `FramePayload` frames.
pub fn encode_to_frames(
    msg_id: u64,
    msg: &SyncMessage,
    chunk_size: usize,
) -> Result<Vec<WireFrame>, SyncError> {
    let raw = postcard::to_allocvec(msg)
        .map_err(|e| SyncError::Codec(CodecError::Serialization(e.to_string())))?;
    let compressed = zstd::stream::encode_all(Cursor::new(&raw), 1)
        .map_err(|e| SyncError::Codec(CodecError::Serialization(format!("zstd encode: {e}"))))?;
    let checksum = *blake3::hash(&compressed).as_bytes();
    let chunk_sz = chunk_size.max(64);
    let total_chunks = ((compressed.len() + chunk_sz - 1) / chunk_sz).max(1) as u32;

    let mut frames = Vec::with_capacity(1 + total_chunks as usize);
    frames.push(WireFrame::Header(FrameHeader {
        msg_id,
        version: WIRE_PROTOCOL_VERSION,
        msg_kind: msg.msg_kind(),
        total_chunks,
        payload_len: compressed.len() as u32,
        checksum,
    }));

    for (idx, chunk) in compressed.chunks(chunk_sz).enumerate() {
        frames.push(WireFrame::Payload(FramePayload {
            msg_id,
            chunk_index: idx as u32,
            total_chunks,
            data: chunk.to_vec(),
        }));
    }
    Ok(frames)
}

/// Default maximum decompressed frame payload size (32 MiB) to guard against zstd decompression bombs.
pub const DEFAULT_MAX_DECOMPRESSED_BYTES: usize = 32 * 1024 * 1024;

/// Decompress a reassembled `zstd` payload with the default maximum output size guard
/// and deserialize `SyncMessage` via `postcard`.
pub fn decode_from_compressed(compressed: &[u8]) -> Result<SyncMessage, SyncError> {
    decode_from_compressed_with_limit(compressed, DEFAULT_MAX_DECOMPRESSED_BYTES)
}

/// Decompress a reassembled `zstd` payload with an explicit maximum decompressed byte limit,
/// preventing OOM from decompression bombs.
pub fn decode_from_compressed_with_limit(
    compressed: &[u8],
    max_decompressed_bytes: usize,
) -> Result<SyncMessage, SyncError> {
    let decoder = zstd::stream::read::Decoder::new(Cursor::new(compressed))
        .map_err(|e| SyncError::InvalidFrame(format!("zstd decode init: {e}")))?;
    let limit_plus_one = (max_decompressed_bytes as u64).saturating_add(1);
    let mut limited = decoder.take(limit_plus_one);
    let mut raw = Vec::new();
    limited
        .read_to_end(&mut raw)
        .map_err(|e| SyncError::InvalidFrame(format!("zstd decode: {e}")))?;
    if raw.len() > max_decompressed_bytes {
        return Err(SyncError::InvalidFrame(format!(
            "decompressed payload exceeds max limit ({max_decompressed_bytes} bytes)"
        )));
    }
    postcard::from_bytes(&raw)
        .map_err(|e| SyncError::InvalidFrame(format!("postcard decode: {e}")))
}

#[derive(Debug)]
struct PartialMessage {
    header: Option<FrameHeader>,
    chunks: BTreeMap<u32, Vec<u8>>,
    created_at_ms: u64,
    last_activity_ms: u64,
}

/// Reassembles out-of-order `FrameHeader` and `FramePayload` frames and reclaims
/// stale half-packets (critical under N4 drop-after-header).
#[derive(Debug)]
pub struct ReassemblyBuffer<P: PeerId> {
    in_flight: HashMap<(P, u64), PartialMessage>,
    max_entries: usize,
    max_decompressed_bytes: usize,
}

impl<P: PeerId> Default for ReassemblyBuffer<P> {
    fn default() -> Self {
        Self::with_limits(256, DEFAULT_MAX_DECOMPRESSED_BYTES)
    }
}

impl<P: PeerId> ReassemblyBuffer<P> {
    pub fn new(max_entries: usize) -> Self {
        Self::with_limits(max_entries, DEFAULT_MAX_DECOMPRESSED_BYTES)
    }

    pub fn with_limits(max_entries: usize, max_decompressed_bytes: usize) -> Self {
        Self {
            in_flight: HashMap::new(),
            max_entries: max_entries.max(16),
            max_decompressed_bytes: max_decompressed_bytes.max(1024),
        }
    }

    pub fn in_flight_count(&self) -> usize {
        self.in_flight.len()
    }

    /// Reclaim incomplete messages whose last activity is older than `timeout_ms`.
    pub fn reclaim_expired(&mut self, now_ms: u64, timeout_ms: u64) -> usize {
        let before = self.in_flight.len();
        self.in_flight
            .retain(|_, partial| now_ms.saturating_sub(partial.last_activity_ms) < timeout_ms);
        before.saturating_sub(self.in_flight.len())
    }

    /// Drop all in-flight half-packets from a disconnected peer.
    pub fn drop_peer(&mut self, peer: &P) -> usize {
        let before = self.in_flight.len();
        self.in_flight.retain(|(p, _), _| p != peer);
        before.saturating_sub(self.in_flight.len())
    }

    /// Push one incoming frame. Returns `Ok(Some(SyncMessage))` once all chunks + header arrive and verify.
    pub fn push_frame(
        &mut self,
        from: P,
        frame: WireFrame,
        now_ms: u64,
    ) -> Result<Option<SyncMessage>, SyncError> {
        let key = (from, frame.msg_id());
        if !self.in_flight.contains_key(&key) && self.in_flight.len() >= self.max_entries {
            if let Some(oldest_key) = self
                .in_flight
                .iter()
                .min_by_key(|(_, v)| v.created_at_ms)
                .map(|(k, _)| k.clone())
            {
                self.in_flight.remove(&oldest_key);
            }
        }

        let entry = self.in_flight.entry(key.clone()).or_insert_with(|| PartialMessage {
            header: None,
            chunks: BTreeMap::new(),
            created_at_ms: now_ms,
            last_activity_ms: now_ms,
        });
        entry.last_activity_ms = now_ms;

        match frame {
            WireFrame::Header(hdr) => {
                if hdr.version != WIRE_PROTOCOL_VERSION {
                    self.in_flight.remove(&key);
                    return Err(SyncError::InvalidFrame(format!(
                        "unsupported wire version {}",
                        hdr.version
                    )));
                }
                if hdr.payload_len as usize > self.max_decompressed_bytes {
                    self.in_flight.remove(&key);
                    return Err(SyncError::InvalidFrame(format!(
                        "frame payload_len {} exceeds max limit {}",
                        hdr.payload_len, self.max_decompressed_bytes
                    )));
                }
                entry.header = Some(hdr);
            }
            WireFrame::Payload(payload) => {
                if payload.chunk_index >= payload.total_chunks {
                    self.in_flight.remove(&key);
                    return Err(SyncError::InvalidFrame("chunk_index out of bounds".into()));
                }
                entry.chunks.insert(payload.chunk_index, payload.data);
            }
        }

        let is_complete = match &entry.header {
            Some(hdr) => entry.chunks.len() == hdr.total_chunks as usize,
            None => false,
        };

        if !is_complete {
            return Ok(None);
        }

        let partial = self.in_flight.remove(&key).expect("entry must exist");
        let hdr = partial.header.expect("header checked");
        let mut combined = Vec::with_capacity(hdr.payload_len as usize);
        for idx in 0..hdr.total_chunks {
            let Some(chunk) = partial.chunks.get(&idx) else {
                return Err(SyncError::InvalidFrame("missing chunk in reassembly".into()));
            };
            combined.extend_from_slice(chunk);
        }
        if combined.len() != hdr.payload_len as usize {
            return Err(SyncError::InvalidFrame(format!(
                "payload len mismatch: expected {}, got {}",
                hdr.payload_len,
                combined.len()
            )));
        }
        let actual_hash = *blake3::hash(&combined).as_bytes();
        if actual_hash != hdr.checksum {
            return Err(SyncError::InvalidFrame("frame checksum mismatch".into()));
        }

        let msg = decode_from_compressed_with_limit(&combined, self.max_decompressed_bytes)?;
        Ok(Some(msg))
    }
}
