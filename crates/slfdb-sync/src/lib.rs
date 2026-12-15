//! Range-based set reconciliation, resumable compressed batches, `y-octo` delta sync,
//! and pessimistic prefix lock protocol for `slfdb`.

pub mod engine;
pub mod error;
pub mod lock;
pub mod net;
pub mod reconcile;
pub mod wire;

pub use engine::{
    DEFAULT_ANTI_ENTROPY_FANOUT, DEFAULT_ANTI_ENTROPY_INTERVAL, DEFAULT_BROADCAST_DEBOUNCE,
    DEFAULT_GOSSIP_INLINE_MAX_BYTES, DEFAULT_MAX_INBOUND_CONCURRENCY,
    DEFAULT_MAX_RESUME_ENTRIES_PER_PEER, DEFAULT_MAX_RESUME_PEERS, ShutdownReport, SyncConfig,
    SyncEngine, SyncMetrics,
};
pub use error::SyncError;
pub use lock::{
    DEFAULT_COMMITTED_LOCK_TTL_MS, DEFAULT_MAX_COMMITTED_LOCKS, DEFAULT_MAX_PEER_STATUSES,
    DEFAULT_PEER_STATUS_TTL_MS, LockCoordinator, LockLease, VoteDecision,
};
pub use net::{NoopBroadcast, PeerPresence, PeerStatus, TopicBroadcast, Transport};
pub use reconcile::{PeerResumeState, ReconcileSummary, Reconciler};
pub use wire::{
    DEFAULT_MAX_DECOMPRESSED_BYTES, RangeReplyKind, RangeSubFp, ReassemblyBuffer, SyncMessage,
    WireChangeset, WireLockProposal, WireMvRegister, WireMvSibling, WireRecord, WireRecordValue,
    decode_from_compressed, decode_from_compressed_with_limit, encode_to_frames,
};
