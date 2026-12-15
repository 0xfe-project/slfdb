use std::cmp::Ordering;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::clock::HlcTimestamp;
use crate::error::CodecError;
use crate::key::Key;
use crate::peer::{PeerId, compare_peer_canonical};

/// Default maximum concurrent siblings allowed in an MV-Register.
pub const DEFAULT_MAX_MV_SIBLINGS: usize = 64;
/// Default maximum peer entries allowed in an MV-Register VersionVector.
pub const DEFAULT_MAX_VV_ENTRIES: usize = 4096;

/// Built-in merge policy for `crdt:` keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CrdtPolicy {
    Lww,
    MvRegister,
}

/// Value or tombstone marker stored in KV records.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ValueOrTombstone {
    Value(Vec<u8>),
    Tombstone,
}

impl ValueOrTombstone {
    pub fn is_tombstone(&self) -> bool {
        matches!(self, ValueOrTombstone::Tombstone)
    }

    pub fn as_value(&self) -> Option<&[u8]> {
        match self {
            ValueOrTombstone::Value(v) => Some(v.as_slice()),
            ValueOrTombstone::Tombstone => None,
        }
    }
}

/// Metadata stored alongside every persisted entry.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RecordMeta<P: PeerId> {
    pub hlc: HlcTimestamp,
    pub author_id: P,
    pub updated_at_local_ms: u64,
    pub fencing_token: Option<u64>,
}

/// One concurrent sibling value in an MV-Register.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MvSibling<P: PeerId> {
    pub value: ValueOrTombstone,
    pub hlc: HlcTimestamp,
    pub author_id: P,
    pub version: u64,
}

/// Causal version vector mapping canonical author bytes to highest observed sequence number.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct VersionVector {
    pub clocks: BTreeMap<Vec<u8>, u64>,
}

impl VersionVector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get<P: PeerId>(&self, peer: &P) -> u64 {
        self.clocks.get(peer.as_canonical_bytes()).copied().unwrap_or(0)
    }

    pub fn increment<P: PeerId>(&mut self, peer: &P) -> u64 {
        let key = peer.as_canonical_bytes().to_vec();
        let next = self.clocks.get(&key).copied().unwrap_or(0).saturating_add(1);
        self.clocks.insert(key, next);
        next
    }

    pub fn merge_from(&mut self, other: &VersionVector) {
        for (k, &v) in &other.clocks {
            let entry = self.clocks.entry(k.clone()).or_insert(0);
            if v > *entry {
                *entry = v;
            }
        }
    }

    pub fn dominates_dot<P: PeerId>(&self, peer: &P, version: u64) -> bool {
        self.get(peer) >= version
    }
}

/// Full state of an MV-Register (concurrent siblings + causal context).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MvRegisterState<P: PeerId> {
    pub siblings: Vec<MvSibling<P>>,
    pub context: VersionVector,
}

impl<P: PeerId> MvRegisterState<P> {
    pub fn single_write(
        prev_context: Option<&VersionVector>,
        author_id: P,
        hlc: HlcTimestamp,
        value: ValueOrTombstone,
    ) -> Self {
        let mut context = prev_context.cloned().unwrap_or_default();
        let version = context.increment(&author_id);
        Self {
            siblings: vec![MvSibling {
                value,
                hlc,
                author_id,
                version,
            }],
            context,
        }
    }

    pub fn live_values(&self) -> Vec<&[u8]> {
        self.siblings
            .iter()
            .filter_map(|s| s.value.as_value())
            .collect()
    }

    pub fn canonicalize(&mut self) {
        self.siblings.sort_by(|a, b| {
            a.hlc
                .cmp(&b.hlc)
                .then_with(|| compare_peer_canonical(&a.author_id, &b.author_id))
                .then_with(|| a.version.cmp(&b.version))
        });
        self.siblings.dedup_by(|a, b| {
            a.author_id == b.author_id && a.version == b.version && a.hlc == b.hlc
        });
    }

    /// Validate that sibling count and version vector cardinality do not exceed configured bounds.
    pub fn validate_bounds(
        &self,
        max_siblings: usize,
        max_vv_entries: usize,
    ) -> Result<(), CodecError> {
        if self.siblings.len() > max_siblings {
            return Err(CodecError::InvalidFrame(format!(
                "MV-Register sibling count {} exceeds limit {}",
                self.siblings.len(),
                max_siblings
            )));
        }
        if self.context.clocks.len() > max_vv_entries {
            return Err(CodecError::InvalidFrame(format!(
                "MV-Register version vector entries {} exceeds limit {}",
                self.context.clocks.len(),
                max_vv_entries
            )));
        }
        Ok(())
    }

    /// Deterministically prune excess siblings to at most `max_siblings`, retaining the highest
    /// `(hlc, canonical_author, version)` siblings so all replicas converge identically.
    pub fn enforce_sibling_limit(&mut self, max_siblings: usize) {
        self.canonicalize();
        if max_siblings > 0 && self.siblings.len() > max_siblings {
            let excess = self.siblings.len() - max_siblings;
            self.siblings.drain(0..excess);
        }
    }
}

/// Payload variants stored inside a `StoredRecord<P>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RecordValue<P: PeerId> {
    /// Single value or tombstone (used by LWW `crdt:`, `sync:`, `locl:`, `memo:`).
    Scalar(ValueOrTombstone),
    /// Causal MV-Register state (used by MV-Register `crdt:`).
    MvRegister(MvRegisterState<P>),
    /// Yjs V1 binary document state (used by `docs:`).
    Doc(Vec<u8>),
    /// HLC tombstone for a deleted `docs:` entry.
    DocTombstone,
}

impl<P: PeerId> RecordValue<P> {
    pub fn as_scalar(&self) -> Option<&ValueOrTombstone> {
        match self {
            RecordValue::Scalar(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_doc(&self) -> Option<&[u8]> {
        match self {
            RecordValue::Doc(bytes) => Some(bytes.as_slice()),
            _ => None,
        }
    }

    pub fn is_doc_tombstone(&self) -> bool {
        matches!(self, RecordValue::DocTombstone)
    }

    pub fn is_tombstone(&self) -> bool {
        match self {
            RecordValue::Scalar(v) => v.is_tombstone(),
            RecordValue::MvRegister(mv) => {
                !mv.siblings.is_empty() && mv.siblings.iter().all(|s| s.value.is_tombstone())
            }
            RecordValue::Doc(_) => false,
            RecordValue::DocTombstone => true,
        }
    }

    pub fn as_mv(&self) -> Option<&MvRegisterState<P>> {
        match self {
            RecordValue::MvRegister(mv) => Some(mv),
            _ => None,
        }
    }
}

/// Complete stored record in slfdb.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct StoredRecord<P: PeerId> {
    pub key: Key,
    pub value: RecordValue<P>,
    pub meta: RecordMeta<P>,
}

/// Outcome of merging an incoming record against local state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeDecision<P: PeerId> {
    /// Local state should be updated to this winning/merged record.
    Accept(StoredRecord<P>),
    /// Local state is already equal or strictly newer; do not overwrite or emit watch events.
    KeepLocal,
    /// Incoming timestamp violated the future-clock guard.
    RejectedFutureClock {
        incoming: HlcTimestamp,
        local_now_ms: u64,
    },
}

/// Deterministic total order on `(hlc, author_id.as_canonical_bytes())`.
pub fn compare_lww_order<P: PeerId>(
    hlc_a: HlcTimestamp,
    author_a: &P,
    hlc_b: HlcTimestamp,
    author_b: &P,
) -> Ordering {
    hlc_a
        .cmp(&hlc_b)
        .then_with(|| compare_peer_canonical(author_a, author_b))
}

/// Pure LWW + Tombstone merge function.
pub fn merge_lww<P: PeerId>(
    local: Option<&StoredRecord<P>>,
    incoming: StoredRecord<P>,
) -> MergeDecision<P> {
    match local {
        None => MergeDecision::Accept(incoming),
        Some(cur) => {
            match compare_lww_order(
                incoming.meta.hlc,
                &incoming.meta.author_id,
                cur.meta.hlc,
                &cur.meta.author_id,
            ) {
                Ordering::Greater => MergeDecision::Accept(incoming),
                Ordering::Less | Ordering::Equal => MergeDecision::KeepLocal,
            }
        }
    }
}

/// Pure causal MV-Register merge function. Returns `(merged_state, changed)`.
pub fn merge_mv_register<P: PeerId>(
    local: Option<&MvRegisterState<P>>,
    incoming: &MvRegisterState<P>,
) -> (MvRegisterState<P>, bool) {
    let Some(local) = local else {
        let mut out = incoming.clone();
        out.canonicalize();
        return (out, true);
    };

    let mut merged_siblings = Vec::new();

    // Keep local siblings not dominated by incoming context (or explicitly present in incoming).
    for s in &local.siblings {
        let in_incoming = incoming
            .siblings
            .iter()
            .any(|inc| inc.author_id == s.author_id && inc.version == s.version);
        if in_incoming || !incoming.context.dominates_dot(&s.author_id, s.version) {
            merged_siblings.push(s.clone());
        }
    }

    // Keep incoming siblings not dominated by local context.
    for s in &incoming.siblings {
        if !local.context.dominates_dot(&s.author_id, s.version) {
            merged_siblings.push(s.clone());
        }
    }

    let mut merged_context = local.context.clone();
    merged_context.merge_from(&incoming.context);

    let mut merged = MvRegisterState {
        siblings: merged_siblings,
        context: merged_context,
    };
    merged.canonicalize();

    let mut local_canon = local.clone();
    local_canon.canonicalize();
    let changed = merged != local_canon;
    (merged, changed)
}
