//! Range-based set reconciliation, resumable compressed batches, `y-octo` delta sync,
//! and pessimistic prefix lock protocol for `slfdb`.

pub mod engine;
pub mod error;
pub mod lock;
pub mod net;
pub mod reconcile;
pub mod wire;

pub use engine::{SyncConfig, SyncEngine};
pub use error::SyncError;
pub use lock::{LockCoordinator, LockLease, VoteDecision};
pub use net::{PeerPresence, PeerStatus, TopicBroadcast, Transport};
pub use reconcile::{PeerResumeState, ReconcileSummary, Reconciler};
pub use wire::{
    RangeReplyKind, RangeSubFp, ReassemblyBuffer, SyncMessage, WireChangeset, WireLockProposal,
    WireMvRegister, WireMvSibling, WireRecord, WireRecordValue, decode_from_compressed,
    encode_to_frames,
};
