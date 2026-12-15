use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use redb::{CompactionMode, Database, ReadableDatabase, ReadableTable, TableDefinition, TableError};
use serde::{Deserialize, Serialize};
use slfdb_core::{
    Changeset, ChangesetOp, DEFAULT_MAX_MV_SIBLINGS, DEFAULT_MAX_VV_ENTRIES, HlcClock,
    HlcTimestamp, Key, KeyPrefix, KeyPrefixFilter, MergeDecision, MvRegisterState, PeerId,
    RecordMeta, RecordValue, StoredRecord, ValueOrTombstone, compact_doc_snapshot,
    compare_lww_order, merge_doc_updates, merge_lww, merge_mv_register,
};
use tokio::sync::{Notify, mpsc, oneshot};
use tracing::{error, warn};

use crate::backend::{QuotaStorageBackend, RawStorageBackend, RedbBackendAdapter};
use crate::codec::{decode_record, encode_record, record_fingerprint};
use crate::error::{
    StoreError, map_commit_error, map_db_error, map_storage_error, map_table_error, map_txn_error,
};

const RECORDS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("slfdb_records");
const FINGERPRINTS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("slfdb_fingerprints");
const META_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("slfdb_meta");

const MAX_FENCING_KEY: &str = "max_fencing_token";
const SCHEMA_VERSION_KEY: &str = "schema_version";
const LAST_HLC_KEY: &str = "last_hlc";
const TOMBSTONE_GC_WATERMARK_KEY: &str = "tombstone_gc_watermark";

/// Current persistent database schema version.
pub const CURRENT_SCHEMA_VERSION: u32 = 1;

/// Default maximum number of queued write commands coalesced into a single redb commit.
pub const DEFAULT_MAX_BATCH_SIZE: usize = 128;
/// Default capacity of the single-writer command channel.
const WRITER_CHANNEL_CAPACITY: usize = 1024;

/// Default maximum number of `memo:` entries retained in memory before LRU eviction.
pub const DEFAULT_MAX_MEMO_ENTRIES: usize = 10_000;
/// Default maximum byte length of a single key.
pub const DEFAULT_MAX_KEY_BYTES: usize = 1024;
/// Default maximum byte length of a single value or document update (16 MiB).
pub const DEFAULT_MAX_VALUE_BYTES: usize = 16 * 1024 * 1024;
/// Default maximum number of operations in a single transaction.
pub const DEFAULT_MAX_TXN_OPS: usize = 10_000;
/// Default maximum aggregate byte size of a single transaction (64 MiB).
pub const DEFAULT_MAX_TXN_BYTES: usize = 64 * 1024 * 1024;

/// Configuration for `KvStore` durability, memory bounds, and safety guardrails.
#[derive(Debug, Clone)]
pub struct StoreConfig {
    pub max_batch_size: usize,
    pub max_memo_entries: usize,
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
    pub max_txn_ops: usize,
    pub max_txn_bytes: usize,
    pub max_mv_siblings: usize,
    pub max_vv_entries: usize,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            max_batch_size: DEFAULT_MAX_BATCH_SIZE,
            max_memo_entries: DEFAULT_MAX_MEMO_ENTRIES,
            max_key_bytes: DEFAULT_MAX_KEY_BYTES,
            max_value_bytes: DEFAULT_MAX_VALUE_BYTES,
            max_txn_ops: DEFAULT_MAX_TXN_OPS,
            max_txn_bytes: DEFAULT_MAX_TXN_BYTES,
            max_mv_siblings: DEFAULT_MAX_MV_SIBLINGS,
            max_vv_entries: DEFAULT_MAX_VV_ENTRIES,
        }
    }
}

impl StoreConfig {
    fn validate_key_len(&self, key: &Key, metrics: &StoreMetricsInner) -> Result<(), StoreError> {
        let actual = key.as_bytes().len();
        if actual > self.max_key_bytes {
            metrics.limit_rejections.fetch_add(1, Ordering::Relaxed);
            return Err(StoreError::LimitExceeded {
                kind: "key_bytes",
                actual,
                limit: self.max_key_bytes,
            });
        }
        Ok(())
    }

    fn validate_value_len(&self, len: usize, metrics: &StoreMetricsInner) -> Result<(), StoreError> {
        if len > self.max_value_bytes {
            metrics.limit_rejections.fetch_add(1, Ordering::Relaxed);
            return Err(StoreError::LimitExceeded {
                kind: "value_bytes",
                actual: len,
                limit: self.max_value_bytes,
            });
        }
        Ok(())
    }

    fn validate_txn_limits(
        &self,
        op_count: usize,
        total_bytes: usize,
        metrics: &StoreMetricsInner,
    ) -> Result<(), StoreError> {
        if op_count > self.max_txn_ops {
            metrics.limit_rejections.fetch_add(1, Ordering::Relaxed);
            return Err(StoreError::LimitExceeded {
                kind: "txn_ops",
                actual: op_count,
                limit: self.max_txn_ops,
            });
        }
        if total_bytes > self.max_txn_bytes {
            metrics.limit_rejections.fetch_add(1, Ordering::Relaxed);
            return Err(StoreError::LimitExceeded {
                kind: "txn_bytes",
                actual: total_bytes,
                limit: self.max_txn_bytes,
            });
        }
        Ok(())
    }

    fn validate_record_size<P: PeerId>(
        &self,
        rec: &StoredRecord<P>,
        metrics: &StoreMetricsInner,
    ) -> Result<usize, StoreError> {
        self.validate_key_len(&rec.key, metrics)?;
        let val_len = match &rec.value {
            RecordValue::Scalar(ValueOrTombstone::Value(v)) => v.len(),
            RecordValue::Scalar(ValueOrTombstone::Tombstone) => 0,
            RecordValue::Doc(b) => b.len(),
            RecordValue::DocTombstone => 0,
            RecordValue::MvRegister(mv) => {
                if let Err(_) = mv.validate_bounds(self.max_mv_siblings, self.max_vv_entries) {
                    metrics.limit_rejections.fetch_add(1, Ordering::Relaxed);
                    if mv.siblings.len() > self.max_mv_siblings {
                        return Err(StoreError::LimitExceeded {
                            kind: "mv_siblings",
                            actual: mv.siblings.len(),
                            limit: self.max_mv_siblings,
                        });
                    }
                    return Err(StoreError::LimitExceeded {
                        kind: "mv_version_vector",
                        actual: mv.context.clocks.len(),
                        limit: self.max_vv_entries,
                    });
                }
                mv.siblings
                    .iter()
                    .map(|s| s.value.as_value().map_or(0, |v| v.len()))
                    .sum()
            }
        };
        self.validate_value_len(val_len, metrics)?;
        Ok(rec.key.as_bytes().len().saturating_add(val_len))
    }
}

/// Opaque handle returned when registering a change listener, used to unregister it later.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ListenerId(u64);

/// Effective state change emitted strictly after a commit succeeds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreChange<P: PeerId> {
    pub key: Key,
    pub record: StoredRecord<P>,
    pub is_remote: bool,
}

/// Callback notified strictly after committed state changes.
pub type ChangeListener<P> = Arc<dyn Fn(&[StoreChange<P>]) + Send + Sync>;

/// XOR BLAKE3 fingerprint over a key range of synced entries (`docs:`, `crdt:`, `sync:`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct RangeFingerprint {
    pub xor_hash: [u8; 32],
    pub count: u64,
}

impl RangeFingerprint {
    pub fn xor_in(&mut self, hash: [u8; 32]) {
        for i in 0..32 {
            self.xor_hash[i] ^= hash[i];
        }
        self.count += 1;
    }
}

/// Report returned by `apply_remote_records`.
#[derive(Debug, Clone)]
pub struct ApplyReport<P: PeerId> {
    pub changes: Vec<StoreChange<P>>,
    pub rejected_future_clock: usize,
    pub rejected_stale_gc: usize,
    pub kept_local: usize,
}

/// Report returned by `gc_tombstones`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TombstoneGcReport {
    pub scanned: usize,
    pub removed: usize,
    pub cutoff_hlc: HlcTimestamp,
}

/// Report returned by `compact_docs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DocCompactReport {
    pub scanned: usize,
    pub compacted: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
}

/// Report returned by `export_snapshot`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotExportReport {
    pub exported_records: usize,
    pub corrupt_records_skipped: usize,
    pub bytes_written: u64,
}

/// On-disk storage size and tombstone ratio statistics returned by `storage_stats`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageStats {
    pub total_records: usize,
    pub live_records: usize,
    pub tombstone_records: usize,
    pub corrupt_records: usize,
    pub db_bytes: u64,
}

impl StorageStats {
    pub fn tombstone_ratio(&self) -> f64 {
        if self.total_records == 0 {
            0.0
        } else {
            self.tombstone_records as f64 / self.total_records as f64
        }
    }
}

/// Bounded LRU cache for ephemeral `memo:` keys with ordered prefix scanning.
struct MemoCache<P: PeerId> {
    entries: BTreeMap<Key, (StoredRecord<P>, u64)>,
    lru_order: BTreeMap<u64, Key>,
    seq: u64,
    max_entries: usize,
}

impl<P: PeerId> MemoCache<P> {
    fn new(max_entries: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            lru_order: BTreeMap::new(),
            seq: 0,
            max_entries: max_entries.max(1),
        }
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn insert(&mut self, key: Key, record: StoredRecord<P>) {
        self.seq = self.seq.saturating_add(1);
        let new_seq = self.seq;
        if let Some((_, old_seq)) = self.entries.insert(key.clone(), (record, new_seq)) {
            self.lru_order.remove(&old_seq);
        }
        self.lru_order.insert(new_seq, key);
        while self.entries.len() > self.max_entries {
            if let Some((&oldest_seq, oldest_key)) = self.lru_order.iter().next() {
                let k = oldest_key.clone();
                self.lru_order.remove(&oldest_seq);
                self.entries.remove(&k);
            } else {
                break;
            }
        }
    }

    fn get(&self, key: &Key) -> Option<StoredRecord<P>> {
        self.entries.get(key).map(|(rec, _)| rec.clone())
    }

    fn scan_prefix(&self, filter: &KeyPrefixFilter) -> Vec<StoredRecord<P>> {
        let mut out = Vec::new();
        for (k, (rec, _)) in &self.entries {
            if filter.matches(k) {
                out.push(rec.clone());
            }
        }
        out
    }
}

#[derive(Debug, Clone)]
enum OptimisticOp {
    PutCrdtLww { key: Key, value: Vec<u8> },
    DeleteCrdtLww { key: Key },
    PutCrdtMv { key: Key, value: ValueOrTombstone },
    ApplyDocUpdate { key: Key, update: Vec<u8> },
    DeleteDoc { key: Key },
    PutLocal { key: Key, value: Vec<u8> },
    DeleteLocal { key: Key },
    PutMemo { key: Key, value: Vec<u8> },
    DeleteMemo { key: Key },
}

impl OptimisticOp {
    fn key(&self) -> &Key {
        match self {
            OptimisticOp::PutCrdtLww { key, .. }
            | OptimisticOp::DeleteCrdtLww { key }
            | OptimisticOp::PutCrdtMv { key, .. }
            | OptimisticOp::ApplyDocUpdate { key, .. }
            | OptimisticOp::DeleteDoc { key }
            | OptimisticOp::PutLocal { key, .. }
            | OptimisticOp::DeleteLocal { key }
            | OptimisticOp::PutMemo { key, .. }
            | OptimisticOp::DeleteMemo { key } => key,
        }
    }

    fn value_len(&self) -> usize {
        match self {
            OptimisticOp::PutCrdtLww { value, .. }
            | OptimisticOp::PutLocal { value, .. }
            | OptimisticOp::PutMemo { value, .. } => value.len(),
            OptimisticOp::ApplyDocUpdate { update, .. } => update.len(),
            OptimisticOp::PutCrdtMv { value, .. } => value.as_value().map_or(0, |v| v.len()),
            OptimisticOp::DeleteCrdtLww { .. }
            | OptimisticOp::DeleteDoc { .. }
            | OptimisticOp::DeleteLocal { .. }
            | OptimisticOp::DeleteMemo { .. } => 0,
        }
    }
}

enum WriteCmd<P: PeerId> {
    CommitOptimistic {
        ops: Vec<OptimisticOp>,
        reply: oneshot::Sender<Result<Vec<StoreChange<P>>, StoreError>>,
    },
    ApplyRemoteRecords {
        records: Vec<StoredRecord<P>>,
        reply: oneshot::Sender<Result<ApplyReport<P>, StoreError>>,
    },
    ApplyPessimisticChangeset {
        changeset: Changeset<P>,
        reply: oneshot::Sender<Result<Vec<StoreChange<P>>, StoreError>>,
    },
    UpdateMaxFencingToken {
        token: u64,
        reply: oneshot::Sender<Result<u64, StoreError>>,
    },
    GcTombstones {
        cutoff_hlc: HlcTimestamp,
        reply: oneshot::Sender<Result<TombstoneGcReport, StoreError>>,
    },
    CompactDocs {
        reply: oneshot::Sender<Result<DocCompactReport, StoreError>>,
    },
    CompactStorage {
        reply: oneshot::Sender<Result<bool, StoreError>>,
    },
    Flush {
        reply: oneshot::Sender<Result<(), StoreError>>,
    },
}

/// Lock-free snapshot read transaction over persistent `redb` state and zero-clone reference
/// to in-memory `memo:` state.
pub struct ReadTxn<P: PeerId> {
    read_txn: redb::ReadTransaction,
    memo: Arc<RwLock<MemoCache<P>>>,
    metrics: Arc<StoreMetricsInner>,
}

impl<P: PeerId> ReadTxn<P> {
    pub fn get(&self, key: &Key) -> Result<Option<StoredRecord<P>>, StoreError> {
        if key.is_memory_only() {
            let guard = self.memo.read().unwrap_or_else(|e| e.into_inner());
            return Ok(guard.get(key));
        }
        let table = match self.read_txn.open_table(RECORDS_TABLE) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(map_table_error(e)),
        };
        let Some(guard) = table.get(key.as_str()).map_err(map_storage_error)? else {
            return Ok(None);
        };
        Ok(Some(decode_record(key.as_str(), guard.value())?))
    }

    pub fn get_live_value(&self, key: &Key) -> Result<Option<Vec<u8>>, StoreError> {
        let Some(rec) = self.get(key)? else {
            return Ok(None);
        };
        Ok(match rec.value {
            RecordValue::Scalar(ValueOrTombstone::Value(v)) => Some(v),
            RecordValue::Scalar(ValueOrTombstone::Tombstone) => None,
            RecordValue::Doc(b) => Some(b),
            RecordValue::DocTombstone => None,
            RecordValue::MvRegister(mv) => mv.live_values().into_iter().next().map(|s| s.to_vec()),
        })
    }

    /// Scan all non-tombstone records matching `filter` (hides `Scalar(Tombstone)`,
    /// all-tombstone `MvRegister`, and `DocTombstone`).
    pub fn scan_live_prefix(&self, filter: &KeyPrefixFilter) -> Result<Vec<StoredRecord<P>>, StoreError> {
        Ok(self
            .scan_prefix(filter)?
            .into_iter()
            .filter(|rec| !rec.value.is_tombstone())
            .collect())
    }

    pub fn scan_prefix(&self, filter: &KeyPrefixFilter) -> Result<Vec<StoredRecord<P>>, StoreError> {
        if filter.prefix().is_memory_only() {
            let guard = self.memo.read().unwrap_or_else(|e| e.into_inner());
            return Ok(guard.scan_prefix(filter));
        }
        let mut out = Vec::new();
        let table = match self.read_txn.open_table(RECORDS_TABLE) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(out),
            Err(e) => return Err(map_table_error(e)),
        };
        let iter = table.range(filter.as_str()..).map_err(map_storage_error)?;
        for item in iter {
            let (k_guard, v_guard) = item.map_err(map_storage_error)?;
            let k_str = k_guard.value();
            if !k_str.starts_with(filter.as_str()) {
                break;
            }
            match decode_record(k_str, v_guard.value()) {
                Ok(rec) => out.push(rec),
                Err(e) => {
                    self.metrics.corrupt_records_skipped.fetch_add(1, Ordering::Relaxed);
                    warn!(key = k_str, error = %e, "skipping corrupt record during scan_prefix");
                }
            }
        }
        Ok(out)
    }

    pub fn scan_synced_range(
        &self,
        start_inclusive: Option<&str>,
        end_exclusive: Option<&str>,
    ) -> Result<Vec<StoredRecord<P>>, StoreError> {
        let mut out = Vec::new();
        let table = match self.read_txn.open_table(RECORDS_TABLE) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(out),
            Err(e) => return Err(map_table_error(e)),
        };
        let iter = match (start_inclusive, end_exclusive) {
            (Some(s), Some(e)) => table.range(s..e),
            (Some(s), None) => table.range(s..),
            (None, Some(e)) => table.range(..e),
            (None, None) => table.range(..),
        }
        .map_err(map_storage_error)?;

        for item in iter {
            let (k_guard, v_guard) = item.map_err(map_storage_error)?;
            let k_str = k_guard.value();
            match decode_record(k_str, v_guard.value()) {
                Ok(rec) => {
                    if rec.key.is_synced() {
                        out.push(rec);
                    }
                }
                Err(e) => {
                    self.metrics.corrupt_records_skipped.fetch_add(1, Ordering::Relaxed);
                    warn!(key = k_str, error = %e, "skipping corrupt record during scan_synced_range");
                }
            }
        }
        Ok(out)
    }

    /// Compute XOR BLAKE3 range fingerprint using precomputed 32-byte fingerprints
    /// without deserializing full record payloads or reconstructing `y_octo::Doc`.
    pub fn range_fingerprint(
        &self,
        start_inclusive: Option<&str>,
        end_exclusive: Option<&str>,
    ) -> Result<RangeFingerprint, StoreError> {
        match self.read_txn.open_table(FINGERPRINTS_TABLE) {
            Ok(fp_table) => {
                let iter = match (start_inclusive, end_exclusive) {
                    (Some(s), Some(e)) => fp_table.range(s..e),
                    (Some(s), None) => fp_table.range(s..),
                    (None, Some(e)) => fp_table.range(..e),
                    (None, None) => fp_table.range(..),
                }
                .map_err(map_storage_error)?;
                let mut fp = RangeFingerprint::default();
                for item in iter {
                    let (k_guard, v_guard) = item.map_err(map_storage_error)?;
                    let bytes = v_guard.value();
                    if bytes.len() == 32 {
                        let mut arr = [0u8; 32];
                        arr.copy_from_slice(bytes);
                        fp.xor_in(arr);
                    } else {
                        self.metrics.corrupt_records_skipped.fetch_add(1, Ordering::Relaxed);
                        warn!(key = k_guard.value(), len = bytes.len(), "skipping corrupt precomputed fingerprint");
                    }
                }
                Ok(fp)
            }
            Err(TableError::TableDoesNotExist(_)) => {
                // Fallback for legacy databases opened read-only before fingerprint table existed.
                let records = self.scan_synced_range(start_inclusive, end_exclusive)?;
                let mut fp = RangeFingerprint::default();
                for rec in &records {
                    fp.xor_in(record_fingerprint(rec));
                }
                Ok(fp)
            }
            Err(e) => Err(map_table_error(e)),
        }
    }

    pub fn synced_keys_in_range(
        &self,
        start_inclusive: Option<&str>,
        end_exclusive: Option<&str>,
    ) -> Result<Vec<String>, StoreError> {
        match self.read_txn.open_table(FINGERPRINTS_TABLE) {
            Ok(fp_table) => {
                let iter = match (start_inclusive, end_exclusive) {
                    (Some(s), Some(e)) => fp_table.range(s..e),
                    (Some(s), None) => fp_table.range(s..),
                    (None, Some(e)) => fp_table.range(..e),
                    (None, None) => fp_table.range(..),
                }
                .map_err(map_storage_error)?;
                let mut keys = Vec::new();
                for item in iter {
                    let (k_guard, _) = item.map_err(map_storage_error)?;
                    keys.push(k_guard.value().to_string());
                }
                Ok(keys)
            }
            Err(TableError::TableDoesNotExist(_)) => {
                let records = self.scan_synced_range(start_inclusive, end_exclusive)?;
                Ok(records.into_iter().map(|r| r.key.as_str().to_string()).collect())
            }
            Err(e) => Err(map_table_error(e)),
        }
    }

    pub fn all_persistent_records(&self) -> Result<Vec<StoredRecord<P>>, StoreError> {
        let mut out = Vec::new();
        let table = match self.read_txn.open_table(RECORDS_TABLE) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(out),
            Err(e) => return Err(map_table_error(e)),
        };
        for item in table.iter().map_err(map_storage_error)? {
            let (k_guard, v_guard) = item.map_err(map_storage_error)?;
            let k_str = k_guard.value();
            match decode_record(k_str, v_guard.value()) {
                Ok(rec) => out.push(rec),
                Err(e) => {
                    self.metrics.corrupt_records_skipped.fetch_add(1, Ordering::Relaxed);
                    warn!(key = k_str, error = %e, "skipping corrupt record during all_persistent_records");
                }
            }
        }
        Ok(out)
    }

    pub fn max_fencing_token(&self) -> Result<u64, StoreError> {
        read_meta_u64(&self.read_txn, MAX_FENCING_KEY)
    }

    pub fn schema_version(&self) -> Result<Option<u32>, StoreError> {
        read_meta_u32(&self.read_txn, SCHEMA_VERSION_KEY)
    }

    pub fn last_hlc(&self) -> Result<HlcTimestamp, StoreError> {
        Ok(HlcTimestamp {
            ntp64: read_meta_u64(&self.read_txn, LAST_HLC_KEY)?,
        })
    }

    pub fn tombstone_gc_watermark(&self) -> Result<HlcTimestamp, StoreError> {
        Ok(HlcTimestamp {
            ntp64: read_meta_u64(&self.read_txn, TOMBSTONE_GC_WATERMARK_KEY)?,
        })
    }
}

fn read_meta_u64(read_txn: &redb::ReadTransaction, key: &str) -> Result<u64, StoreError> {
    let table = match read_txn.open_table(META_TABLE) {
        Ok(t) => t,
        Err(TableError::TableDoesNotExist(_)) => return Ok(0),
        Err(e) => return Err(map_table_error(e)),
    };
    let Some(guard) = table.get(key).map_err(map_storage_error)? else {
        return Ok(0);
    };
    let bytes = guard.value();
    if bytes.len() == 8 {
        let mut arr = [0u8; 8];
        arr.copy_from_slice(bytes);
        Ok(u64::from_be_bytes(arr))
    } else {
        Ok(0)
    }
}

fn read_meta_u32(read_txn: &redb::ReadTransaction, key: &str) -> Result<Option<u32>, StoreError> {
    let table = match read_txn.open_table(META_TABLE) {
        Ok(t) => t,
        Err(TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(map_table_error(e)),
    };
    let Some(guard) = table.get(key).map_err(map_storage_error)? else {
        return Ok(None);
    };
    let bytes = guard.value();
    if bytes.len() == 4 {
        let mut arr = [0u8; 4];
        arr.copy_from_slice(bytes);
        Ok(Some(u32::from_be_bytes(arr)))
    } else {
        Ok(None)
    }
}

/// Optimistic write transaction for `docs:`, `crdt:`, `locl:`, and `memo:` keys.
/// Rejects `sync:` keys with `StoreError::TxnModeMismatch`.
pub struct OptimisticTxn<P: PeerId> {
    store: KvStore<P>,
    ops: Vec<OptimisticOp>,
    total_bytes: usize,
}

impl<P: PeerId> OptimisticTxn<P> {
    fn push_op(&mut self, op: OptimisticOp) -> Result<&mut Self, StoreError> {
        self.store.config.validate_key_len(op.key(), &self.store.metrics)?;
        self.store.config.validate_value_len(op.value_len(), &self.store.metrics)?;
        let new_count = self.ops.len().saturating_add(1);
        let new_bytes = self
            .total_bytes
            .saturating_add(op.key().as_bytes().len())
            .saturating_add(op.value_len());
        self.store
            .config
            .validate_txn_limits(new_count, new_bytes, &self.store.metrics)?;
        self.ops.push(op);
        self.total_bytes = new_bytes;
        Ok(self)
    }

    pub fn put_crdt_lww(&mut self, key: Key, value: Vec<u8>) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Crdt {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(crdt:)",
            });
        }
        self.push_op(OptimisticOp::PutCrdtLww { key, value })
    }

    pub fn delete_crdt_lww(&mut self, key: Key) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Crdt {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(crdt:)",
            });
        }
        self.push_op(OptimisticOp::DeleteCrdtLww { key })
    }

    pub fn put_crdt_mv(&mut self, key: Key, value: ValueOrTombstone) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Crdt {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(crdt:)",
            });
        }
        self.push_op(OptimisticOp::PutCrdtMv { key, value })
    }

    pub fn apply_doc_update(&mut self, key: Key, update: Vec<u8>) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Docs {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(docs:)",
            });
        }
        self.push_op(OptimisticOp::ApplyDocUpdate { key, update })
    }

    pub fn delete_doc(&mut self, key: Key) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Docs {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(docs:)",
            });
        }
        self.push_op(OptimisticOp::DeleteDoc { key })
    }

    pub fn put_local(&mut self, key: Key, value: Vec<u8>) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Locl {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(locl:)",
            });
        }
        self.push_op(OptimisticOp::PutLocal { key, value })
    }

    pub fn delete_local(&mut self, key: Key) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Locl {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(locl:)",
            });
        }
        self.push_op(OptimisticOp::DeleteLocal { key })
    }

    pub fn put_memo(&mut self, key: Key, value: Vec<u8>) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Memo {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(memo:)",
            });
        }
        self.push_op(OptimisticOp::PutMemo { key, value })
    }

    pub fn delete_memo(&mut self, key: Key) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Memo {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(memo:)",
            });
        }
        self.push_op(OptimisticOp::DeleteMemo { key })
    }

    /// Generic write helper that routes by prefix and explicitly rejects `sync:`.
    pub fn put(&mut self, key: Key, value: Vec<u8>) -> Result<&mut Self, StoreError> {
        match key.prefix() {
            KeyPrefix::Crdt => self.put_crdt_lww(key, value),
            KeyPrefix::Docs => self.apply_doc_update(key, value),
            KeyPrefix::Locl => self.put_local(key, value),
            KeyPrefix::Memo => self.put_memo(key, value),
            KeyPrefix::Sync => Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn",
            }),
        }
    }

    /// Generic delete helper that routes by prefix and explicitly rejects `sync:`.
    pub fn delete(&mut self, key: Key) -> Result<&mut Self, StoreError> {
        match key.prefix() {
            KeyPrefix::Crdt => self.delete_crdt_lww(key),
            KeyPrefix::Docs => self.delete_doc(key),
            KeyPrefix::Locl => self.delete_local(key),
            KeyPrefix::Memo => self.delete_memo(key),
            KeyPrefix::Sync => Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn",
            }),
        }
    }

    pub async fn commit(self) -> Result<Vec<StoreChange<P>>, StoreError> {
        self.store.commit_optimistic(self.ops).await
    }
}

/// Pessimistic write transaction bound to a `sync:` prefix lock and monotonic `fencing_token`.
/// Rejects non-`sync:` keys and keys outside the locked prefix.
pub struct PessimisticTxn<P: PeerId> {
    store: KvStore<P>,
    lock_id: u64,
    prefix: KeyPrefixFilter,
    fencing_token: u64,
    ops: Vec<ChangesetOp>,
    total_bytes: usize,
}

impl<P: PeerId> PessimisticTxn<P> {
    pub fn set(&mut self, key: Key, value: Vec<u8>) -> Result<&mut Self, StoreError> {
        self.validate_key(&key)?;
        self.store.config.validate_value_len(value.len(), &self.store.metrics)?;
        let new_count = self.ops.len().saturating_add(1);
        let new_bytes = self
            .total_bytes
            .saturating_add(key.as_bytes().len())
            .saturating_add(value.len());
        self.store
            .config
            .validate_txn_limits(new_count, new_bytes, &self.store.metrics)?;
        self.ops.push(ChangesetOp::Set { key, value });
        self.total_bytes = new_bytes;
        Ok(self)
    }

    pub fn delete(&mut self, key: Key) -> Result<&mut Self, StoreError> {
        self.validate_key(&key)?;
        let new_count = self.ops.len().saturating_add(1);
        let new_bytes = self.total_bytes.saturating_add(key.as_bytes().len());
        self.store
            .config
            .validate_txn_limits(new_count, new_bytes, &self.store.metrics)?;
        self.ops.push(ChangesetOp::Delete { key });
        self.total_bytes = new_bytes;
        Ok(self)
    }

    fn validate_key(&self, key: &Key) -> Result<(), StoreError> {
        if key.prefix() != KeyPrefix::Sync {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "PessimisticTxn",
            });
        }
        if !self.prefix.matches(key) {
            return Err(StoreError::KeyOutsideLockPrefix {
                key: key.to_string(),
                prefix: self.prefix.as_str().to_string(),
            });
        }
        self.store.config.validate_key_len(key, &self.store.metrics)
    }

    /// Build the atomic `Changeset<P>` for quorum broadcast without committing locally yet.
    pub fn into_changeset(self) -> Changeset<P> {
        let hlc = self.store.clock.now();
        Changeset {
            lock_id: self.lock_id,
            prefix: self.prefix,
            proposer: self.store.clock.peer_id().clone(),
            fencing_token: self.fencing_token,
            hlc,
            ops: self.ops,
        }
    }

    /// Build and directly commit the `Changeset<P>` locally.
    pub async fn commit_local(self) -> Result<(Changeset<P>, Vec<StoreChange<P>>), StoreError> {
        let store = self.store.clone();
        let cs = self.into_changeset();
        let changes = store.apply_pessimistic_changeset(&cs).await?;
        Ok((cs, changes))
    }
}

/// Observability counters for the single-writer actor group-commit batching.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WriterStats {
    pub batches_committed: u64,
    pub commands_committed: u64,
    pub max_batch_size: u64,
}

impl WriterStats {
    pub fn avg_batch_size(&self) -> f64 {
        if self.batches_committed == 0 {
            0.0
        } else {
            self.commands_committed as f64 / self.batches_committed as f64
        }
    }
}

/// 7x24 runtime health and operational metrics snapshot for `KvStore`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoreMetrics {
    pub writer_alive: bool,
    pub write_queue_depth: usize,
    pub in_flight_writes: usize,
    pub batches_committed: u64,
    pub commands_committed: u64,
    pub max_batch_size: u64,
    pub memo_entries: usize,
    pub listener_count: usize,
    pub corrupt_records_skipped: u64,
    pub limit_rejections: u64,
    pub rejected_future_clock: u64,
    pub rejected_stale_gc: u64,
    pub listener_panics: u64,
    pub writer_panics: u64,
}

#[derive(Default)]
struct WriterStatsInner {
    batches_committed: AtomicU64,
    commands_committed: AtomicU64,
    max_batch_size: AtomicU64,
}

impl WriterStatsInner {
    fn record_commit(&self, cmds_in_batch: usize) {
        if cmds_in_batch == 0 {
            return;
        }
        let n = cmds_in_batch as u64;
        self.batches_committed.fetch_add(1, Ordering::Relaxed);
        self.commands_committed.fetch_add(n, Ordering::Relaxed);
        self.max_batch_size.fetch_max(n, Ordering::Relaxed);
    }

    fn snapshot(&self) -> WriterStats {
        WriterStats {
            batches_committed: self.batches_committed.load(Ordering::Relaxed),
            commands_committed: self.commands_committed.load(Ordering::Relaxed),
            max_batch_size: self.max_batch_size.load(Ordering::Relaxed),
        }
    }
}

#[derive(Default)]
struct StoreMetricsInner {
    corrupt_records_skipped: AtomicU64,
    limit_rejections: AtomicU64,
    rejected_future_clock: AtomicU64,
    rejected_stale_gc: AtomicU64,
    listener_panics: AtomicU64,
    writer_panics: AtomicU64,
}

struct WriterHandle<P: PeerId> {
    tx: Option<mpsc::Sender<WriteCmd<P>>>,
    join: Mutex<Option<std::thread::JoinHandle<()>>>,
    exited: Arc<AtomicBool>,
}

impl<P: PeerId> Drop for WriterHandle<P> {
    fn drop(&mut self) {
        // Drop the only sender first so writer_rx.blocking_recv() returns None.
        self.tx.take();
        if let Ok(mut guard) = self.join.lock() {
            if let Some(handle) = guard.take() {
                if handle.thread().id() != std::thread::current().id() {
                    let _ = handle.join();
                }
            }
        }
    }
}

type DbReopener = Arc<dyn Fn() -> Result<Database, StoreError> + Send + Sync>;
type DbSizeFn = Arc<dyn Fn() -> u64 + Send + Sync>;
type ListenerMap<P> = RwLock<BTreeMap<ListenerId, ChangeListener<P>>>;

struct InFlightGuard(Arc<AtomicUsize>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Local-first KV store wrapping redb behind a single-writer Actor + lock-free snapshot reads.
pub struct KvStore<P: PeerId> {
    db: Arc<RwLock<Arc<Database>>>,
    clock: Arc<HlcClock<P>>,
    config: Arc<StoreConfig>,
    memo: Arc<RwLock<MemoCache<P>>>,
    writer: Arc<WriterHandle<P>>,
    listeners: Arc<ListenerMap<P>>,
    next_listener_id: Arc<AtomicU64>,
    stats: Arc<WriterStatsInner>,
    metrics: Arc<StoreMetricsInner>,
    in_flight: Arc<AtomicUsize>,
    write_started: Arc<Notify>,
    db_size_fn: Option<DbSizeFn>,
}

impl<P: PeerId> Clone for KvStore<P> {
    fn clone(&self) -> Self {
        Self {
            db: Arc::clone(&self.db),
            clock: Arc::clone(&self.clock),
            config: Arc::clone(&self.config),
            memo: Arc::clone(&self.memo),
            writer: Arc::clone(&self.writer),
            listeners: Arc::clone(&self.listeners),
            next_listener_id: Arc::clone(&self.next_listener_id),
            stats: Arc::clone(&self.stats),
            metrics: Arc::clone(&self.metrics),
            in_flight: Arc::clone(&self.in_flight),
            write_started: Arc::clone(&self.write_started),
            db_size_fn: self.db_size_fn.as_ref().map(Arc::clone),
        }
    }
}

impl<P: PeerId> KvStore<P> {
    pub fn open_file(path: impl AsRef<Path>, clock: Arc<HlcClock<P>>) -> Result<Self, StoreError> {
        Self::open_file_with_config(path, clock, StoreConfig::default())
    }

    pub fn open_file_with_config(
        path: impl AsRef<Path>,
        clock: Arc<HlcClock<P>>,
        config: StoreConfig,
    ) -> Result<Self, StoreError> {
        let path_buf = path.as_ref().to_path_buf();
        let size_path = path_buf.clone();
        let db = Database::create(&path_buf).map_err(map_db_error)?;
        let reopener: DbReopener = Arc::new(move || Database::create(&path_buf).map_err(map_db_error));
        let db_size_fn: DbSizeFn = Arc::new(move || {
            std::fs::metadata(&size_path).map(|m| m.len()).unwrap_or(0)
        });
        Self::from_database_with_reopener(db, Some(reopener), Some(db_size_fn), clock, config)
    }

    pub fn open_in_memory(clock: Arc<HlcClock<P>>) -> Result<Self, StoreError> {
        Self::open_in_memory_with_config(clock, StoreConfig::default())
    }

    pub fn open_in_memory_with_config(
        clock: Arc<HlcClock<P>>,
        config: StoreConfig,
    ) -> Result<Self, StoreError> {
        Self::open_with_backend_and_config(QuotaStorageBackend::new_unlimited(), clock, config)
    }

    pub fn open_with_backend<B: RawStorageBackend>(
        backend: B,
        clock: Arc<HlcClock<P>>,
    ) -> Result<Self, StoreError> {
        Self::open_with_backend_and_config(backend, clock, StoreConfig::default())
    }

    pub fn open_with_backend_and_config<B: RawStorageBackend>(
        backend: B,
        clock: Arc<HlcClock<P>>,
        config: StoreConfig,
    ) -> Result<Self, StoreError> {
        let shared = Arc::new(backend);
        let shared_for_size = Arc::clone(&shared);
        let db = Database::builder()
            .create_with_backend(RedbBackendAdapter(Arc::clone(&shared)))
            .map_err(map_db_error)?;
        let reopener: DbReopener = Arc::new(move || {
            Database::builder()
                .create_with_backend(RedbBackendAdapter(Arc::clone(&shared)))
                .map_err(map_db_error)
        });
        let db_size_fn: DbSizeFn = Arc::new(move || shared_for_size.len().unwrap_or(0));
        Self::from_database_with_reopener(db, Some(reopener), Some(db_size_fn), clock, config)
    }

    fn from_database_with_reopener(
        db: Database,
        reopener: Option<DbReopener>,
        db_size_fn: Option<DbSizeFn>,
        clock: Arc<HlcClock<P>>,
        config: StoreConfig,
    ) -> Result<Self, StoreError> {
        let max_batch_size = config.max_batch_size.max(1);
        let metrics = Arc::new(StoreMetricsInner::default());

        // Inspect existing tables and metadata without writing first (safe on ENOSPC reopen).
        let (has_records, has_fingerprints, found_schema, persisted_last_hlc) = {
            let rtxn = db.begin_read().map_err(map_txn_error)?;
            let has_records = !matches!(
                rtxn.open_table(RECORDS_TABLE),
                Err(TableError::TableDoesNotExist(_))
            );
            let has_fingerprints = !matches!(
                rtxn.open_table(FINGERPRINTS_TABLE),
                Err(TableError::TableDoesNotExist(_))
            );
            let found_schema = read_meta_u32(&rtxn, SCHEMA_VERSION_KEY)?;
            let persisted_last_hlc = read_meta_u64(&rtxn, LAST_HLC_KEY)?;
            (has_records, has_fingerprints, found_schema, persisted_last_hlc)
        };

        if let Some(ver) = found_schema {
            if ver > CURRENT_SCHEMA_VERSION {
                return Err(StoreError::SchemaVersionMismatch {
                    found: ver,
                    supported: CURRENT_SCHEMA_VERSION,
                });
            }
        }

        if persisted_last_hlc > 0 {
            clock.seed_watermark(HlcTimestamp { ntp64: persisted_last_hlc });
        }

        let needs_bootstrap = !has_records || found_schema.is_none() || !has_fingerprints;
        if needs_bootstrap {
            let init_res: Result<(), StoreError> = (|| {
                let wtxn = db.begin_write().map_err(map_txn_error)?;
                {
                    let records_table = wtxn.open_table(RECORDS_TABLE).map_err(map_table_error)?;
                    let mut fp_table = wtxn.open_table(FINGERPRINTS_TABLE).map_err(map_table_error)?;
                    let mut meta_table = wtxn.open_table(META_TABLE).map_err(map_table_error)?;

                    // Backfill precomputed fingerprints for legacy databases upgraded to schema v1.
                    if has_records && !has_fingerprints {
                        for item in records_table.iter().map_err(map_storage_error)? {
                            let (k_guard, v_guard) = item.map_err(map_storage_error)?;
                            let k_str = k_guard.value();
                            match decode_record::<P>(k_str, v_guard.value()) {
                                Ok(rec) => {
                                    if rec.key.is_synced() {
                                        let fp = record_fingerprint(&rec);
                                        fp_table
                                            .insert(k_str, fp.as_slice())
                                            .map_err(map_storage_error)?;
                                    }
                                    if rec.meta.hlc.ntp64 > 0 {
                                        clock.seed_watermark(rec.meta.hlc);
                                    }
                                }
                                Err(e) => {
                                    metrics.corrupt_records_skipped.fetch_add(1, Ordering::Relaxed);
                                    warn!(key = k_str, error = %e, "skipping corrupt record during fingerprint backfill");
                                }
                            }
                        }
                    }

                    if found_schema.is_none() {
                        meta_table
                            .insert(SCHEMA_VERSION_KEY, CURRENT_SCHEMA_VERSION.to_be_bytes().as_slice())
                            .map_err(map_storage_error)?;
                    }
                }
                wtxn.commit().map_err(map_commit_error)?;
                Ok(())
            })();

            if let Err(err) = init_res {
                // Allow reopening an already-initialized legacy DB even if disk is currently full.
                if !(has_records && err.is_storage_full()) {
                    return Err(err);
                }
                warn!(error = %err, "skipping schema/fingerprint bootstrap on full existing database");
            }
        }

        let config = Arc::new(config);
        let db = Arc::new(RwLock::new(Arc::new(db)));
        let memo = Arc::new(RwLock::new(MemoCache::new(config.max_memo_entries)));
        let listeners: Arc<ListenerMap<P>> = Arc::new(RwLock::new(BTreeMap::new()));
        let next_listener_id = Arc::new(AtomicU64::new(1));
        let stats = Arc::new(WriterStatsInner::default());
        let in_flight = Arc::new(AtomicUsize::new(0));
        let write_started = Arc::new(Notify::new());
        let (writer_tx, mut writer_rx) = mpsc::channel::<WriteCmd<P>>(WRITER_CHANNEL_CAPACITY);

        let actor_db = Arc::clone(&db);
        let actor_clock = Arc::clone(&clock);
        let actor_config = Arc::clone(&config);
        let actor_memo = Arc::clone(&memo);
        let actor_listeners = Arc::clone(&listeners);
        let actor_stats = Arc::clone(&stats);
        let actor_metrics = Arc::clone(&metrics);

        let exited = Arc::new(AtomicBool::new(false));
        let actor_exited = Arc::clone(&exited);

        let join_handle = std::thread::Builder::new()
            .name("slfdb-writer".to_string())
            .spawn(move || {
                struct ThreadExitGuard(Arc<AtomicBool>);
                impl Drop for ThreadExitGuard {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::SeqCst);
                    }
                }
                let _exit_guard = ThreadExitGuard(actor_exited);

                let mut batch = Vec::with_capacity(max_batch_size);
                let mut needs_reopen = false;
                while let Some(first_cmd) = writer_rx.blocking_recv() {
                    batch.clear();
                    batch.push(first_cmd);
                    while batch.len() < max_batch_size {
                        match writer_rx.try_recv() {
                            Ok(cmd) => batch.push(cmd),
                            Err(mpsc::error::TryRecvError::Empty)
                            | Err(mpsc::error::TryRecvError::Disconnected) => break,
                        }
                    }
                    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        execute_batch(
                            &actor_db,
                            reopener.as_ref(),
                            &mut needs_reopen,
                            &actor_clock,
                            &actor_config,
                            &actor_memo,
                            &actor_listeners,
                            &actor_stats,
                            &actor_metrics,
                            &mut batch,
                        );
                    }));
                    if let Err(payload) = res {
                        actor_metrics.writer_panics.fetch_add(1, Ordering::Relaxed);
                        needs_reopen = true;
                        let msg = panic_message(&payload);
                        error!(panic = %msg, "isolated panic inside slfdb-writer batch execution");
                        let err = StoreError::Storage(format!("writer batch panicked: {msg}"));
                        for cmd in batch.drain(..) {
                            fail_cmd_with_storage(cmd, &err);
                        }
                    }
                }
            })
            .map_err(|e| StoreError::Storage(format!("failed to spawn slfdb-writer thread: {e}")))?;

        let writer = Arc::new(WriterHandle {
            tx: Some(writer_tx),
            join: Mutex::new(Some(join_handle)),
            exited,
        });

        Ok(Self {
            db,
            clock,
            config,
            memo,
            writer,
            listeners,
            next_listener_id,
            stats,
            metrics,
            in_flight,
            write_started,
            db_size_fn,
        })
    }

    fn writer_tx(&self) -> Result<&mpsc::Sender<WriteCmd<P>>, StoreError> {
        self.writer.tx.as_ref().ok_or(StoreError::ActorClosed)
    }

    /// Returns true if the background single-writer OS thread is alive.
    pub fn is_writer_alive(&self) -> bool {
        !self.writer.exited.load(Ordering::SeqCst)
    }

    pub fn in_flight_writes(&self) -> usize {
        self.in_flight.load(Ordering::SeqCst)
    }

    pub async fn wait_write_started(&self) {
        self.write_started.notified().await;
    }

    fn track_in_flight(&self) -> InFlightGuard {
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        self.write_started.notify_one();
        InFlightGuard(Arc::clone(&self.in_flight))
    }

    pub fn writer_stats(&self) -> WriterStats {
        self.stats.snapshot()
    }

    /// Snapshot of 7x24 operational and health metrics for this store.
    pub fn metrics(&self) -> StoreMetrics {
        let ws = self.stats.snapshot();
        let write_queue_depth = self
            .writer
            .tx
            .as_ref()
            .map(|tx| WRITER_CHANNEL_CAPACITY.saturating_sub(tx.capacity()))
            .unwrap_or(0);
        let memo_entries = self.memo.read().unwrap_or_else(|e| e.into_inner()).len();
        let listener_count = self.listeners.read().unwrap_or_else(|e| e.into_inner()).len();
        StoreMetrics {
            writer_alive: self.is_writer_alive(),
            write_queue_depth,
            in_flight_writes: self.in_flight.load(Ordering::SeqCst),
            batches_committed: ws.batches_committed,
            commands_committed: ws.commands_committed,
            max_batch_size: ws.max_batch_size,
            memo_entries,
            listener_count,
            corrupt_records_skipped: self.metrics.corrupt_records_skipped.load(Ordering::Relaxed),
            limit_rejections: self.metrics.limit_rejections.load(Ordering::Relaxed),
            rejected_future_clock: self.metrics.rejected_future_clock.load(Ordering::Relaxed),
            rejected_stale_gc: self.metrics.rejected_stale_gc.load(Ordering::Relaxed),
            listener_panics: self.metrics.listener_panics.load(Ordering::Relaxed),
            writer_panics: self.metrics.writer_panics.load(Ordering::Relaxed),
        }
    }

    pub fn config(&self) -> &StoreConfig {
        &self.config
    }

    pub fn memo_len(&self) -> usize {
        self.memo.read().unwrap_or_else(|e| e.into_inner()).len()
    }

    #[cfg(test)]
    pub(crate) fn writer_exited_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.writer.exited)
    }

    pub fn clock(&self) -> &Arc<HlcClock<P>> {
        &self.clock
    }

    pub fn peer_id(&self) -> &P {
        self.clock.peer_id()
    }

    /// Register a change listener and return its `ListenerId` for later removal.
    pub fn add_change_listener(&self, listener: ChangeListener<P>) -> ListenerId {
        let id = ListenerId(self.next_listener_id.fetch_add(1, Ordering::Relaxed));
        self.listeners
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, listener);
        id
    }

    /// Unregister a previously added change listener. Returns `true` if it was present.
    pub fn remove_change_listener(&self, id: ListenerId) -> bool {
        self.listeners
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id)
            .is_some()
    }

    /// Lock-free snapshot read transaction. Does NOT clone the in-memory `memo:` table.
    pub fn begin_read(&self) -> Result<ReadTxn<P>, StoreError> {
        let db = Arc::clone(&self.db.read().unwrap_or_else(|e| e.into_inner()));
        let read_txn = db.begin_read().map_err(map_txn_error)?;
        Ok(ReadTxn {
            read_txn,
            memo: Arc::clone(&self.memo),
            metrics: Arc::clone(&self.metrics),
        })
    }

    pub fn begin_optimistic(&self) -> OptimisticTxn<P> {
        OptimisticTxn {
            store: self.clone(),
            ops: Vec::new(),
            total_bytes: 0,
        }
    }

    pub fn begin_pessimistic(
        &self,
        lock_id: u64,
        prefix: KeyPrefixFilter,
        fencing_token: u64,
    ) -> Result<PessimisticTxn<P>, StoreError> {
        if prefix.prefix() != KeyPrefix::Sync {
            return Err(StoreError::TxnModeMismatch {
                key: prefix.as_str().to_string(),
                prefix: prefix.prefix().to_string(),
                txn_mode: "PessimisticTxn",
            });
        }
        Ok(PessimisticTxn {
            store: self.clone(),
            lock_id,
            prefix,
            fencing_token,
            ops: Vec::new(),
            total_bytes: 0,
        })
    }

    pub fn get(&self, key: &Key) -> Result<Option<StoredRecord<P>>, StoreError> {
        self.begin_read()?.get(key)
    }

    pub fn get_live_value(&self, key: &Key) -> Result<Option<Vec<u8>>, StoreError> {
        self.begin_read()?.get_live_value(key)
    }

    pub fn scan_live_prefix(&self, filter: &KeyPrefixFilter) -> Result<Vec<StoredRecord<P>>, StoreError> {
        self.begin_read()?.scan_live_prefix(filter)
    }

    pub fn put_memo_sync(&self, key: Key, value: Vec<u8>) -> Result<StoreChange<P>, StoreError> {
        if key.prefix() != KeyPrefix::Memo {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "memo",
            });
        }
        self.config.validate_key_len(&key, &self.metrics)?;
        self.config.validate_value_len(value.len(), &self.metrics)?;
        let hlc = self.clock.now();
        let record = StoredRecord {
            key: key.clone(),
            value: RecordValue::Scalar(ValueOrTombstone::Value(value)),
            meta: RecordMeta {
                hlc,
                author_id: self.clock.peer_id().clone(),
                updated_at_local_ms: self.clock.local_now_ms(),
                fencing_token: None,
            },
        };
        self.memo
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key.clone(), record.clone());
        let change = StoreChange {
            key,
            record,
            is_remote: false,
        };
        notify_listeners(&self.listeners, &self.metrics, std::slice::from_ref(&change));
        Ok(change)
    }

    pub fn delete_memo_sync(&self, key: Key) -> Result<StoreChange<P>, StoreError> {
        if key.prefix() != KeyPrefix::Memo {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "memo",
            });
        }
        self.config.validate_key_len(&key, &self.metrics)?;
        let hlc = self.clock.now();
        let record = StoredRecord {
            key: key.clone(),
            value: RecordValue::Scalar(ValueOrTombstone::Tombstone),
            meta: RecordMeta {
                hlc,
                author_id: self.clock.peer_id().clone(),
                updated_at_local_ms: self.clock.local_now_ms(),
                fencing_token: None,
            },
        };
        self.memo
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key.clone(), record.clone());
        let change = StoreChange {
            key,
            record,
            is_remote: false,
        };
        notify_listeners(&self.listeners, &self.metrics, std::slice::from_ref(&change));
        Ok(change)
    }

    async fn commit_optimistic(&self, ops: Vec<OptimisticOp>) -> Result<Vec<StoreChange<P>>, StoreError> {
        // Fast path: pure memo: writes bypass redb completely so disk-full never blocks memo:!
        let all_memo = ops
            .iter()
            .all(|op| matches!(op, OptimisticOp::PutMemo { .. } | OptimisticOp::DeleteMemo { .. }));
        if all_memo {
            let mut changes = Vec::with_capacity(ops.len());
            for op in ops {
                match op {
                    OptimisticOp::PutMemo { key, value } => {
                        changes.push(self.put_memo_sync(key, value)?);
                    }
                    OptimisticOp::DeleteMemo { key } => {
                        changes.push(self.delete_memo_sync(key)?);
                    }
                    _ => unreachable!(),
                }
            }
            return Ok(changes);
        }

        let _guard = self.track_in_flight();
        let (tx, rx) = oneshot::channel();
        self.writer_tx()?
            .send(WriteCmd::CommitOptimistic { ops, reply: tx })
            .await
            .map_err(|_| StoreError::ActorClosed)?;
        rx.await.map_err(|_| StoreError::ActorClosed)?
    }

    pub async fn apply_remote_records(
        &self,
        records: Vec<StoredRecord<P>>,
    ) -> Result<ApplyReport<P>, StoreError> {
        let _guard = self.track_in_flight();
        let (tx, rx) = oneshot::channel();
        self.writer_tx()?
            .send(WriteCmd::ApplyRemoteRecords { records, reply: tx })
            .await
            .map_err(|_| StoreError::ActorClosed)?;
        rx.await.map_err(|_| StoreError::ActorClosed)?
    }

    pub async fn apply_pessimistic_changeset(
        &self,
        changeset: &Changeset<P>,
    ) -> Result<Vec<StoreChange<P>>, StoreError> {
        let _guard = self.track_in_flight();
        let (tx, rx) = oneshot::channel();
        self.writer_tx()?
            .send(WriteCmd::ApplyPessimisticChangeset {
                changeset: changeset.clone(),
                reply: tx,
            })
            .await
            .map_err(|_| StoreError::ActorClosed)?;
        rx.await.map_err(|_| StoreError::ActorClosed)?
    }

    pub async fn advance_max_fencing_token(&self, token: u64) -> Result<u64, StoreError> {
        let _guard = self.track_in_flight();
        let (tx, rx) = oneshot::channel();
        self.writer_tx()?
            .send(WriteCmd::UpdateMaxFencingToken { token, reply: tx })
            .await
            .map_err(|_| StoreError::ActorClosed)?;
        rx.await.map_err(|_| StoreError::ActorClosed)?
    }

    /// Purge `crdt:`, `sync:`, and `docs:` tombstones whose HLC is older than `now - min_age`
    /// and persist the monotonic tombstone GC watermark in `META_TABLE`.
    pub async fn gc_tombstones(&self, min_age: Duration) -> Result<TombstoneGcReport, StoreError> {
        let now_ms = self.clock.local_now_ms();
        let age_ms = min_age.as_millis() as u64;
        let cutoff_ms = now_ms.saturating_sub(age_ms);
        self.gc_tombstones_before(HlcTimestamp::from_unix_ms(cutoff_ms))
            .await
    }

    /// Purge `crdt:`, `sync:`, and `docs:` tombstones with `hlc <= cutoff_hlc` and persist the watermark.
    pub async fn gc_tombstones_before(
        &self,
        cutoff_hlc: HlcTimestamp,
    ) -> Result<TombstoneGcReport, StoreError> {
        let _guard = self.track_in_flight();
        let (tx, rx) = oneshot::channel();
        self.writer_tx()?
            .send(WriteCmd::GcTombstones {
                cutoff_hlc,
                reply: tx,
            })
            .await
            .map_err(|_| StoreError::ActorClosed)?;
        rx.await.map_err(|_| StoreError::ActorClosed)?
    }

    /// Run `y-octo` GC/compaction across all persisted `docs:` entries.
    pub async fn compact_docs(&self) -> Result<DocCompactReport, StoreError> {
        let _guard = self.track_in_flight();
        let (tx, rx) = oneshot::channel();
        self.writer_tx()?
            .send(WriteCmd::CompactDocs { reply: tx })
            .await
            .map_err(|_| StoreError::ActorClosed)?;
        rx.await.map_err(|_| StoreError::ActorClosed)?
    }

    /// Run `redb` storage compaction to reclaim freed pages back to the OS.
    pub async fn compact_storage(&self) -> Result<bool, StoreError> {
        let _guard = self.track_in_flight();
        let (tx, rx) = oneshot::channel();
        self.writer_tx()?
            .send(WriteCmd::CompactStorage { reply: tx })
            .await
            .map_err(|_| StoreError::ActorClosed)?;
        rx.await.map_err(|_| StoreError::ActorClosed)?
    }

    /// Barrier ensuring all previously submitted writes have been committed to disk.
    pub async fn flush(&self) -> Result<(), StoreError> {
        let _guard = self.track_in_flight();
        let (tx, rx) = oneshot::channel();
        self.writer_tx()?
            .send(WriteCmd::Flush { reply: tx })
            .await
            .map_err(|_| StoreError::ActorClosed)?;
        rx.await.map_err(|_| StoreError::ActorClosed)?
    }

    pub fn range_fingerprint(
        &self,
        start_inclusive: Option<&str>,
        end_exclusive: Option<&str>,
    ) -> Result<RangeFingerprint, StoreError> {
        self.begin_read()?.range_fingerprint(start_inclusive, end_exclusive)
    }

    pub fn all_synced_records(&self) -> Result<Vec<StoredRecord<P>>, StoreError> {
        self.begin_read()?.scan_synced_range(None, None)
    }

    pub fn state_hash(&self) -> Result<[u8; 32], StoreError> {
        let rtxn = self.begin_read()?;
        match rtxn.read_txn.open_table(FINGERPRINTS_TABLE) {
            Ok(fp_table) => {
                let mut hasher = blake3::Hasher::new();
                for item in fp_table.iter().map_err(map_storage_error)? {
                    let (_, v_guard) = item.map_err(map_storage_error)?;
                    let bytes = v_guard.value();
                    if bytes.len() == 32 {
                        hasher.update(bytes);
                    }
                }
                Ok(*hasher.finalize().as_bytes())
            }
            Err(TableError::TableDoesNotExist(_)) => {
                let records = rtxn.scan_synced_range(None, None)?;
                let mut hasher = blake3::Hasher::new();
                for rec in &records {
                    hasher.update(&record_fingerprint(rec));
                }
                Ok(*hasher.finalize().as_bytes())
            }
            Err(e) => Err(map_table_error(e)),
        }
    }

    pub fn max_fencing_token(&self) -> Result<u64, StoreError> {
        self.begin_read()?.max_fencing_token()
    }

    pub fn schema_version(&self) -> Result<Option<u32>, StoreError> {
        self.begin_read()?.schema_version()
    }

    pub fn last_hlc(&self) -> Result<HlcTimestamp, StoreError> {
        self.begin_read()?.last_hlc()
    }

    pub fn tombstone_gc_watermark(&self) -> Result<HlcTimestamp, StoreError> {
        self.begin_read()?.tombstone_gc_watermark()
    }

    /// Compute on-disk database size and record / tombstone counts from a lock-free read snapshot.
    pub fn storage_stats(&self) -> Result<StorageStats, StoreError> {
        let db = self.db.read().unwrap_or_else(|e| e.into_inner()).clone();
        let read_txn = db.begin_read().map_err(map_txn_error)?;
        let mut total_records = 0usize;
        let mut live_records = 0usize;
        let mut tombstone_records = 0usize;
        let mut corrupt_records = 0usize;

        match read_txn.open_table(RECORDS_TABLE) {
            Ok(table) => {
                for item in table.iter().map_err(map_storage_error)? {
                    let (k_guard, v_guard) = item.map_err(map_storage_error)?;
                    total_records += 1;
                    match decode_record::<P>(k_guard.value(), v_guard.value()) {
                        Ok(rec) => {
                            let is_tombstone = rec.value.is_tombstone();
                            if is_tombstone {
                                tombstone_records += 1;
                            } else {
                                live_records += 1;
                            }
                        }
                        Err(_) => {
                            corrupt_records += 1;
                        }
                    }
                }
            }
            Err(TableError::TableDoesNotExist(_)) => {}
            Err(e) => return Err(map_table_error(e)),
        }

        let db_bytes = self.db_size_fn.as_ref().map(|f| f()).unwrap_or(0);
        Ok(StorageStats {
            total_records,
            live_records,
            tombstone_records,
            corrupt_records,
            db_bytes,
        })
    }

    /// Export a clean online snapshot of this store to a new redb file at `dest_path`,
    /// skipping any corrupt records (recording them in the report and metrics).
    pub fn export_snapshot(
        &self,
        dest_path: impl AsRef<Path>,
    ) -> Result<SnapshotExportReport, StoreError> {
        let dest_path = dest_path.as_ref();
        let db = self.db.read().unwrap_or_else(|e| e.into_inner()).clone();
        let read_txn = db.begin_read().map_err(map_txn_error)?;

        let mut exported_records = 0usize;
        let mut corrupt_records_skipped = 0usize;

        let dest_db = Database::create(dest_path).map_err(map_db_error)?;
        let write_txn = dest_db.begin_write().map_err(map_txn_error)?;
        {
            let mut dest_records = write_txn.open_table(RECORDS_TABLE).map_err(map_table_error)?;
            let mut dest_fps = write_txn
                .open_table(FINGERPRINTS_TABLE)
                .map_err(map_table_error)?;
            let mut dest_meta = write_txn.open_table(META_TABLE).map_err(map_table_error)?;

            match read_txn.open_table(RECORDS_TABLE) {
                Ok(src_records) => {
                    for item in src_records.iter().map_err(map_storage_error)? {
                        let (k_guard, v_guard) = item.map_err(map_storage_error)?;
                        let k_str = k_guard.value();
                        let raw = v_guard.value();
                        match decode_record::<P>(k_str, raw) {
                            Ok(rec) => {
                                dest_records
                                    .insert(k_str, raw)
                                    .map_err(map_storage_error)?;
                                if rec.key.is_synced() {
                                    let fp = record_fingerprint(&rec);
                                    dest_fps
                                        .insert(k_str, fp.as_slice())
                                        .map_err(map_storage_error)?;
                                }
                                exported_records += 1;
                            }
                            Err(e) => {
                                corrupt_records_skipped += 1;
                                self.metrics
                                    .corrupt_records_skipped
                                    .fetch_add(1, Ordering::Relaxed);
                                warn!(
                                    key = k_str,
                                    error = %e,
                                    "skipping corrupt record during export_snapshot"
                                );
                            }
                        }
                    }
                }
                Err(TableError::TableDoesNotExist(_)) => {}
                Err(e) => return Err(map_table_error(e)),
            }

            match read_txn.open_table(META_TABLE) {
                Ok(src_meta) => {
                    for item in src_meta.iter().map_err(map_storage_error)? {
                        let (k_guard, v_guard) = item.map_err(map_storage_error)?;
                        dest_meta
                            .insert(k_guard.value(), v_guard.value())
                            .map_err(map_storage_error)?;
                    }
                }
                Err(TableError::TableDoesNotExist(_)) => {}
                Err(e) => return Err(map_table_error(e)),
            }
            // Ensure schema_version is present in exported snapshot.
            dest_meta
                .insert(
                    SCHEMA_VERSION_KEY,
                    CURRENT_SCHEMA_VERSION.to_be_bytes().as_slice(),
                )
                .map_err(map_storage_error)?;
        }
        write_txn.commit().map_err(map_commit_error)?;
        drop(dest_db);

        let bytes_written = std::fs::metadata(dest_path).map(|m| m.len()).unwrap_or(0);
        Ok(SnapshotExportReport {
            exported_records,
            corrupt_records_skipped,
            bytes_written,
        })
    }
}

fn panic_message(payload: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

fn notify_listeners<P: PeerId>(
    listeners: &Arc<ListenerMap<P>>,
    metrics: &StoreMetricsInner,
    changes: &[StoreChange<P>],
) {
    if changes.is_empty() {
        return;
    }
    let cbs: Vec<(ListenerId, ChangeListener<P>)> = listeners
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|(&id, cb)| (id, Arc::clone(cb)))
        .collect();
    for (id, cb) in cbs {
        if let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            cb(changes);
        })) {
            metrics.listener_panics.fetch_add(1, Ordering::Relaxed);
            let msg = panic_message(&payload);
            error!(listener_id = id.0, panic = %msg, "isolated panic in ChangeListener callback");
        }
    }
}

fn is_storage_error(err: &StoreError) -> bool {
    matches!(err, StoreError::StorageFull(_) | StoreError::Storage(_))
}

fn clone_storage_error(err: &StoreError) -> StoreError {
    match err {
        StoreError::StorageFull(msg) => StoreError::StorageFull(msg.clone()),
        StoreError::Storage(msg) => StoreError::Storage(msg.clone()),
        other => StoreError::Storage(other.to_string()),
    }
}

fn read_existing_record<P: PeerId>(
    table: &redb::Table<&str, &[u8]>,
    overlay: &BTreeMap<String, StoredRecord<P>>,
    key: &Key,
) -> Result<Option<StoredRecord<P>>, StoreError> {
    if let Some(rec) = overlay.get(key.as_str()) {
        return Ok(Some(rec.clone()));
    }
    let Some(guard) = table.get(key.as_str()).map_err(map_storage_error)? else {
        return Ok(None);
    };
    Ok(Some(decode_record(key.as_str(), guard.value())?))
}

enum StagedReply<P: PeerId> {
    Optimistic {
        reply: oneshot::Sender<Result<Vec<StoreChange<P>>, StoreError>>,
        outcome: Result<(Vec<StoreChange<P>>, Vec<(Key, StoredRecord<P>)>), StoreError>,
    },
    ApplyRemote {
        reply: oneshot::Sender<Result<ApplyReport<P>, StoreError>>,
        outcome: Result<ApplyReport<P>, StoreError>,
    },
    ApplyPessimistic {
        reply: oneshot::Sender<Result<Vec<StoreChange<P>>, StoreError>>,
        outcome: Result<Vec<StoreChange<P>>, StoreError>,
    },
    UpdateFencing {
        reply: oneshot::Sender<Result<u64, StoreError>>,
        outcome: Result<u64, StoreError>,
    },
    GcTombstones {
        reply: oneshot::Sender<Result<TombstoneGcReport, StoreError>>,
        outcome: Result<TombstoneGcReport, StoreError>,
    },
    CompactDocs {
        reply: oneshot::Sender<Result<DocCompactReport, StoreError>>,
        outcome: Result<DocCompactReport, StoreError>,
    },
    Flush {
        reply: oneshot::Sender<Result<(), StoreError>>,
    },
}

impl<P: PeerId> StagedReply<P> {
    fn fail_with_storage(self, err: &StoreError) {
        match self {
            StagedReply::Optimistic { reply, outcome } => {
                let res = match outcome {
                    Ok(_) => Err(clone_storage_error(err)),
                    Err(logic_err) => Err(logic_err),
                };
                let _ = reply.send(res);
            }
            StagedReply::ApplyRemote { reply, outcome } => {
                let res = match outcome {
                    Ok(_) => Err(clone_storage_error(err)),
                    Err(logic_err) => Err(logic_err),
                };
                let _ = reply.send(res);
            }
            StagedReply::ApplyPessimistic { reply, outcome } => {
                let res = match outcome {
                    Ok(_) => Err(clone_storage_error(err)),
                    Err(logic_err) => Err(logic_err),
                };
                let _ = reply.send(res);
            }
            StagedReply::UpdateFencing { reply, outcome } => {
                let res = match outcome {
                    Ok(_) => Err(clone_storage_error(err)),
                    Err(logic_err) => Err(logic_err),
                };
                let _ = reply.send(res);
            }
            StagedReply::GcTombstones { reply, outcome } => {
                let res = match outcome {
                    Ok(_) => Err(clone_storage_error(err)),
                    Err(logic_err) => Err(logic_err),
                };
                let _ = reply.send(res);
            }
            StagedReply::CompactDocs { reply, outcome } => {
                let res = match outcome {
                    Ok(_) => Err(clone_storage_error(err)),
                    Err(logic_err) => Err(logic_err),
                };
                let _ = reply.send(res);
            }
            StagedReply::Flush { reply } => {
                let _ = reply.send(Err(clone_storage_error(err)));
            }
        }
    }
}

fn fail_cmd_with_storage<P: PeerId>(cmd: WriteCmd<P>, err: &StoreError) {
    match cmd {
        WriteCmd::CommitOptimistic { reply, .. } => {
            let _ = reply.send(Err(clone_storage_error(err)));
        }
        WriteCmd::ApplyRemoteRecords { reply, .. } => {
            let _ = reply.send(Err(clone_storage_error(err)));
        }
        WriteCmd::ApplyPessimisticChangeset { reply, .. } => {
            let _ = reply.send(Err(clone_storage_error(err)));
        }
        WriteCmd::UpdateMaxFencingToken { reply, .. } => {
            let _ = reply.send(Err(clone_storage_error(err)));
        }
        WriteCmd::GcTombstones { reply, .. } => {
            let _ = reply.send(Err(clone_storage_error(err)));
        }
        WriteCmd::CompactDocs { reply } => {
            let _ = reply.send(Err(clone_storage_error(err)));
        }
        WriteCmd::CompactStorage { reply } => {
            let _ = reply.send(Err(clone_storage_error(err)));
        }
        WriteCmd::Flush { reply } => {
            let _ = reply.send(Err(clone_storage_error(err)));
        }
    }
}

fn read_meta_table_u64(meta_table: &redb::Table<&str, &[u8]>, key: &str) -> Result<u64, StoreError> {
    match meta_table.get(key).map_err(map_storage_error)? {
        Some(g) if g.value().len() == 8 => {
            let mut arr = [0u8; 8];
            arr.copy_from_slice(g.value());
            Ok(u64::from_be_bytes(arr))
        }
        _ => Ok(0),
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_batch<P: PeerId>(
    db_slot: &Arc<RwLock<Arc<Database>>>,
    reopener: Option<&DbReopener>,
    needs_reopen: &mut bool,
    clock: &HlcClock<P>,
    config: &StoreConfig,
    memo: &Arc<RwLock<MemoCache<P>>>,
    listeners: &Arc<ListenerMap<P>>,
    stats: &WriterStatsInner,
    metrics: &StoreMetricsInner,
    batch: &mut Vec<WriteCmd<P>>,
) {
    if *needs_reopen {
        if let Some(reopen) = reopener {
            match reopen() {
                Ok(fresh) => {
                    *db_slot.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(fresh);
                    *needs_reopen = false;
                }
                Err(storage_err) => {
                    for cmd in batch.drain(..) {
                        fail_cmd_with_storage(cmd, &storage_err);
                    }
                    return;
                }
            }
        }
    }

    // Separate out CompactStorage commands which require exclusive &mut Database outside any WriteTransaction.
    let mut deferred_compacts: Vec<oneshot::Sender<Result<bool, StoreError>>> = Vec::new();
    let mut regular_cmds: Vec<WriteCmd<P>> = Vec::with_capacity(batch.len());
    for cmd in batch.drain(..) {
        match cmd {
            WriteCmd::CompactStorage { reply } => deferred_compacts.push(reply),
            other => regular_cmds.push(other),
        }
    }

    if !regular_cmds.is_empty() {
        let db = Arc::clone(&db_slot.read().unwrap_or_else(|e| e.into_inner()));
        let wtxn = match db.begin_write().map_err(map_txn_error) {
            Ok(t) => t,
            Err(storage_err) => {
                *needs_reopen = true;
                for cmd in regular_cmds {
                    fail_cmd_with_storage(cmd, &storage_err);
                }
                for reply in deferred_compacts {
                    let _ = reply.send(Err(clone_storage_error(&storage_err)));
                }
                return;
            }
        };

        let mut staged_replies: Vec<StagedReply<P>> = Vec::with_capacity(regular_cmds.len());
        let mut any_disk_writes = false;
        let mut persisted_cmd_count: usize = 0;
        let mut batch_storage_err: Option<StoreError> = None;

        'txn: {
            let mut table = match wtxn.open_table(RECORDS_TABLE).map_err(map_table_error) {
                Ok(t) => t,
                Err(err) => {
                    batch_storage_err = Some(err);
                    break 'txn;
                }
            };
            let mut fp_table = match wtxn.open_table(FINGERPRINTS_TABLE).map_err(map_table_error) {
                Ok(t) => t,
                Err(err) => {
                    batch_storage_err = Some(err);
                    break 'txn;
                }
            };
            let mut meta_table = match wtxn.open_table(META_TABLE).map_err(map_table_error) {
                Ok(t) => t,
                Err(err) => {
                    batch_storage_err = Some(err);
                    break 'txn;
                }
            };

            let initial_max_token = match read_meta_table_u64(&meta_table, MAX_FENCING_KEY) {
                Ok(v) => v,
                Err(err) => {
                    batch_storage_err = Some(err);
                    break 'txn;
                }
            };
            let initial_last_hlc = match read_meta_table_u64(&meta_table, LAST_HLC_KEY) {
                Ok(v) => v,
                Err(err) => {
                    batch_storage_err = Some(err);
                    break 'txn;
                }
            };
            let initial_gc_watermark = match read_meta_table_u64(&meta_table, TOMBSTONE_GC_WATERMARK_KEY) {
                Ok(v) => v,
                Err(err) => {
                    batch_storage_err = Some(err);
                    break 'txn;
                }
            };

            let mut batch_max_token = initial_max_token;
            let mut batch_max_hlc = initial_last_hlc;
            let mut batch_gc_watermark = initial_gc_watermark;

            let mut iter = regular_cmds.into_iter();
            while let Some(cmd) = iter.next() {
                match cmd {
                    WriteCmd::CommitOptimistic { ops, reply } => {
                        match stage_optimistic(&table, clock, config, metrics, &ops) {
                            Ok(staged) => {
                                let mut wrote = false;
                                for (k, bytes, fp_opt) in &staged.encoded_writes {
                                    if let Err(se) = table
                                        .insert(k.as_str(), bytes.as_slice())
                                        .map_err(map_storage_error)
                                    {
                                        batch_storage_err = Some(se);
                                        break;
                                    }
                                    if let Some(fp) = fp_opt {
                                        if let Err(se) = fp_table
                                            .insert(k.as_str(), fp.as_slice())
                                            .map_err(map_storage_error)
                                        {
                                            batch_storage_err = Some(se);
                                            break;
                                        }
                                    }
                                    wrote = true;
                                }
                                if let Some(ref se) = batch_storage_err {
                                    let _ = reply.send(Err(clone_storage_error(se)));
                                    for rem in iter {
                                        fail_cmd_with_storage(rem, se);
                                    }
                                    break;
                                }
                                if wrote {
                                    any_disk_writes = true;
                                    persisted_cmd_count += 1;
                                    batch_max_hlc = batch_max_hlc.max(clock.last_hlc().ntp64);
                                }
                                staged_replies.push(StagedReply::Optimistic {
                                    reply,
                                    outcome: Ok((staged.disk_changes, staged.memo_pending)),
                                });
                            }
                            Err(err) if is_storage_error(&err) => {
                                let _ = reply.send(Err(clone_storage_error(&err)));
                                for rem in iter {
                                    fail_cmd_with_storage(rem, &err);
                                }
                                batch_storage_err = Some(err);
                                break;
                            }
                            Err(logic_err) => {
                                staged_replies.push(StagedReply::Optimistic {
                                    reply,
                                    outcome: Err(logic_err),
                                });
                            }
                        }
                    }
                    WriteCmd::ApplyRemoteRecords { records, reply } => {
                        match stage_apply_remote(
                            &table,
                            clock,
                            config,
                            metrics,
                            records,
                            batch_max_token,
                            batch_gc_watermark,
                        ) {
                            Ok(staged) => {
                                let mut wrote = false;
                                for (k, bytes, fp_opt) in &staged.encoded_writes {
                                    if let Err(se) = table
                                        .insert(k.as_str(), bytes.as_slice())
                                        .map_err(map_storage_error)
                                    {
                                        batch_storage_err = Some(se);
                                        break;
                                    }
                                    if let Some(fp) = fp_opt {
                                        if let Err(se) = fp_table
                                            .insert(k.as_str(), fp.as_slice())
                                            .map_err(map_storage_error)
                                        {
                                            batch_storage_err = Some(se);
                                            break;
                                        }
                                    }
                                    wrote = true;
                                }
                                if let Some(ref se) = batch_storage_err {
                                    let _ = reply.send(Err(clone_storage_error(se)));
                                    for rem in iter {
                                        fail_cmd_with_storage(rem, se);
                                    }
                                    break;
                                }
                                if staged.new_max_token > batch_max_token {
                                    batch_max_token = staged.new_max_token;
                                    wrote = true;
                                }
                                if wrote {
                                    any_disk_writes = true;
                                    persisted_cmd_count += 1;
                                    batch_max_hlc = batch_max_hlc.max(clock.last_hlc().ntp64);
                                }
                                staged_replies.push(StagedReply::ApplyRemote {
                                    reply,
                                    outcome: Ok(staged.report),
                                });
                            }
                            Err(err) if is_storage_error(&err) => {
                                let _ = reply.send(Err(clone_storage_error(&err)));
                                for rem in iter {
                                    fail_cmd_with_storage(rem, &err);
                                }
                                batch_storage_err = Some(err);
                                break;
                            }
                            Err(logic_err) => {
                                staged_replies.push(StagedReply::ApplyRemote {
                                    reply,
                                    outcome: Err(logic_err),
                                });
                            }
                        }
                    }
                    WriteCmd::ApplyPessimisticChangeset { changeset, reply } => {
                        match stage_apply_pessimistic(&table, clock, config, metrics, &changeset, batch_max_token) {
                            Ok(staged) => {
                                let mut wrote = false;
                                for (k, bytes, fp_opt) in &staged.encoded_writes {
                                    if let Err(se) = table
                                        .insert(k.as_str(), bytes.as_slice())
                                        .map_err(map_storage_error)
                                    {
                                        batch_storage_err = Some(se);
                                        break;
                                    }
                                    if let Some(fp) = fp_opt {
                                        if let Err(se) = fp_table
                                            .insert(k.as_str(), fp.as_slice())
                                            .map_err(map_storage_error)
                                        {
                                            batch_storage_err = Some(se);
                                            break;
                                        }
                                    }
                                    wrote = true;
                                }
                                if let Some(ref se) = batch_storage_err {
                                    let _ = reply.send(Err(clone_storage_error(se)));
                                    for rem in iter {
                                        fail_cmd_with_storage(rem, se);
                                    }
                                    break;
                                }
                                if staged.new_max_token > batch_max_token {
                                    batch_max_token = staged.new_max_token;
                                    wrote = true;
                                }
                                if wrote {
                                    any_disk_writes = true;
                                    persisted_cmd_count += 1;
                                    batch_max_hlc = batch_max_hlc
                                        .max(clock.last_hlc().ntp64)
                                        .max(changeset.hlc.ntp64);
                                }
                                staged_replies.push(StagedReply::ApplyPessimistic {
                                    reply,
                                    outcome: Ok(staged.changes),
                                });
                            }
                            Err(err) if is_storage_error(&err) => {
                                let _ = reply.send(Err(clone_storage_error(&err)));
                                for rem in iter {
                                    fail_cmd_with_storage(rem, &err);
                                }
                                batch_storage_err = Some(err);
                                break;
                            }
                            Err(logic_err) => {
                                staged_replies.push(StagedReply::ApplyPessimistic {
                                    reply,
                                    outcome: Err(logic_err),
                                });
                            }
                        }
                    }
                    WriteCmd::UpdateMaxFencingToken { token, reply } => {
                        let updated = batch_max_token.max(token);
                        if updated > batch_max_token {
                            batch_max_token = updated;
                            any_disk_writes = true;
                            persisted_cmd_count += 1;
                        }
                        staged_replies.push(StagedReply::UpdateFencing {
                            reply,
                            outcome: Ok(updated),
                        });
                    }
                    WriteCmd::GcTombstones { cutoff_hlc, reply } => {
                        match stage_gc_tombstones::<P>(&table, metrics, cutoff_hlc) {
                            Ok((to_remove, report)) => {
                                for k in &to_remove {
                                    if let Err(se) = table.remove(k.as_str()).map_err(map_storage_error) {
                                        batch_storage_err = Some(se);
                                        break;
                                    }
                                    if let Err(se) = fp_table.remove(k.as_str()).map_err(map_storage_error) {
                                        batch_storage_err = Some(se);
                                        break;
                                    }
                                }
                                if let Some(ref se) = batch_storage_err {
                                    let _ = reply.send(Err(clone_storage_error(se)));
                                    for rem in iter {
                                        fail_cmd_with_storage(rem, se);
                                    }
                                    break;
                                }
                                if !to_remove.is_empty() || cutoff_hlc.ntp64 > batch_gc_watermark {
                                    batch_gc_watermark = batch_gc_watermark.max(cutoff_hlc.ntp64);
                                    any_disk_writes = true;
                                    persisted_cmd_count += 1;
                                }
                                staged_replies.push(StagedReply::GcTombstones {
                                    reply,
                                    outcome: Ok(report),
                                });
                            }
                            Err(err) if is_storage_error(&err) => {
                                let _ = reply.send(Err(clone_storage_error(&err)));
                                for rem in iter {
                                    fail_cmd_with_storage(rem, &err);
                                }
                                batch_storage_err = Some(err);
                                break;
                            }
                            Err(logic_err) => {
                                staged_replies.push(StagedReply::GcTombstones {
                                    reply,
                                    outcome: Err(logic_err),
                                });
                            }
                        }
                    }
                    WriteCmd::CompactDocs { reply } => {
                        match stage_compact_docs::<P>(&table, metrics) {
                            Ok((updates, report)) => {
                                let mut wrote = false;
                                for (k, bytes, fp) in &updates {
                                    if let Err(se) = table
                                        .insert(k.as_str(), bytes.as_slice())
                                        .map_err(map_storage_error)
                                    {
                                        batch_storage_err = Some(se);
                                        break;
                                    }
                                    if let Err(se) = fp_table
                                        .insert(k.as_str(), fp.as_slice())
                                        .map_err(map_storage_error)
                                    {
                                        batch_storage_err = Some(se);
                                        break;
                                    }
                                    wrote = true;
                                }
                                if let Some(ref se) = batch_storage_err {
                                    let _ = reply.send(Err(clone_storage_error(se)));
                                    for rem in iter {
                                        fail_cmd_with_storage(rem, se);
                                    }
                                    break;
                                }
                                if wrote {
                                    any_disk_writes = true;
                                    persisted_cmd_count += 1;
                                }
                                staged_replies.push(StagedReply::CompactDocs {
                                    reply,
                                    outcome: Ok(report),
                                });
                            }
                            Err(err) if is_storage_error(&err) => {
                                let _ = reply.send(Err(clone_storage_error(&err)));
                                for rem in iter {
                                    fail_cmd_with_storage(rem, &err);
                                }
                                batch_storage_err = Some(err);
                                break;
                            }
                            Err(logic_err) => {
                                staged_replies.push(StagedReply::CompactDocs {
                                    reply,
                                    outcome: Err(logic_err),
                                });
                            }
                        }
                    }
                    WriteCmd::Flush { reply } => {
                        staged_replies.push(StagedReply::Flush { reply });
                    }
                    WriteCmd::CompactStorage { .. } => unreachable!(),
                }
            }

            if batch_storage_err.is_none() && batch_max_token > initial_max_token {
                if let Err(se) = meta_table
                    .insert(MAX_FENCING_KEY, batch_max_token.to_be_bytes().as_slice())
                    .map_err(map_storage_error)
                {
                    batch_storage_err = Some(se);
                }
            }
            if batch_storage_err.is_none() && any_disk_writes && batch_max_hlc > initial_last_hlc {
                if let Err(se) = meta_table
                    .insert(LAST_HLC_KEY, batch_max_hlc.to_be_bytes().as_slice())
                    .map_err(map_storage_error)
                {
                    batch_storage_err = Some(se);
                }
            }
            if batch_storage_err.is_none() && batch_gc_watermark > initial_gc_watermark {
                if let Err(se) = meta_table
                    .insert(
                        TOMBSTONE_GC_WATERMARK_KEY,
                        batch_gc_watermark.to_be_bytes().as_slice(),
                    )
                    .map_err(map_storage_error)
                {
                    batch_storage_err = Some(se);
                }
            }
        }

        if let Some(se) = batch_storage_err {
            drop(wtxn);
            *needs_reopen = true;
            for sr in staged_replies {
                sr.fail_with_storage(&se);
            }
            for reply in deferred_compacts {
                let _ = reply.send(Err(clone_storage_error(&se)));
            }
            return;
        }

        if any_disk_writes {
            if let Err(commit_err) = wtxn.commit().map_err(map_commit_error) {
                *needs_reopen = true;
                for sr in staged_replies {
                    sr.fail_with_storage(&commit_err);
                }
                for reply in deferred_compacts {
                    let _ = reply.send(Err(clone_storage_error(&commit_err)));
                }
                return;
            }
            stats.record_commit(persisted_cmd_count);
        } else {
            drop(wtxn);
        }

        // Drop local Arc<Database> before any deferred storage compaction.
        drop(db);

        // Commit succeeded: apply staged memo updates and notify listeners strictly in batch order.
        for sr in staged_replies {
            match sr {
                StagedReply::Optimistic { reply, outcome } => match outcome {
                    Ok((mut changes, memo_pending)) => {
                        if !memo_pending.is_empty() {
                            let mut g = memo.write().unwrap_or_else(|e| e.into_inner());
                            for (k, rec) in memo_pending {
                                g.insert(k.clone(), rec.clone());
                                changes.push(StoreChange {
                                    key: k,
                                    record: rec,
                                    is_remote: false,
                                });
                            }
                        }
                        notify_listeners(listeners, metrics, &changes);
                        let _ = reply.send(Ok(changes));
                    }
                    Err(e) => {
                        let _ = reply.send(Err(e));
                    }
                },
                StagedReply::ApplyRemote { reply, outcome } => {
                    if let Ok(ref report) = outcome {
                        notify_listeners(listeners, metrics, &report.changes);
                    }
                    let _ = reply.send(outcome);
                }
                StagedReply::ApplyPessimistic { reply, outcome } => {
                    if let Ok(ref changes) = outcome {
                        notify_listeners(listeners, metrics, changes);
                    }
                    let _ = reply.send(outcome);
                }
                StagedReply::UpdateFencing { reply, outcome } => {
                    let _ = reply.send(outcome);
                }
                StagedReply::GcTombstones { reply, outcome } => {
                    let _ = reply.send(outcome);
                }
                StagedReply::CompactDocs { reply, outcome } => {
                    let _ = reply.send(outcome);
                }
                StagedReply::Flush { reply } => {
                    let _ = reply.send(Ok(()));
                }
            }
        }
    }

    // Execute any deferred redb::Database::compact() calls under exclusive db_slot write lock.
    if !deferred_compacts.is_empty() {
        let compact_res = {
            let mut db_guard = db_slot.write().unwrap_or_else(|e| e.into_inner());
            if let Some(db_mut) = Arc::get_mut(&mut *db_guard) {
                db_mut.compact(CompactionMode::Maximum).map_err(|e| match e {
                    redb::CompactionError::Storage(se) => map_storage_error(se),
                    other => StoreError::Storage(format!("redb compact failed: {other}")),
                })
            } else {
                Err(StoreError::Storage(
                    "database handle busy during storage compaction".into(),
                ))
            }
        };
        for reply in deferred_compacts {
            let res = match &compact_res {
                Ok(v) => Ok(*v),
                Err(e) => Err(clone_storage_error(e)),
            };
            let _ = reply.send(res);
        }
    }
}

type EncodedWrite = (String, Vec<u8>, Option<[u8; 32]>);

struct StagedOptimistic<P: PeerId> {
    encoded_writes: Vec<EncodedWrite>,
    disk_changes: Vec<StoreChange<P>>,
    memo_pending: Vec<(Key, StoredRecord<P>)>,
}

fn stage_optimistic<P: PeerId>(
    table: &redb::Table<&str, &[u8]>,
    clock: &HlcClock<P>,
    config: &StoreConfig,
    metrics: &StoreMetricsInner,
    ops: &[OptimisticOp],
) -> Result<StagedOptimistic<P>, StoreError> {
    let mut total_bytes = 0usize;
    for op in ops {
        config.validate_key_len(op.key(), metrics)?;
        config.validate_value_len(op.value_len(), metrics)?;
        total_bytes = total_bytes
            .saturating_add(op.key().as_bytes().len())
            .saturating_add(op.value_len());
    }
    config.validate_txn_limits(ops.len(), total_bytes, metrics)?;

    let mut overlay: BTreeMap<String, StoredRecord<P>> = BTreeMap::new();
    let mut encoded_writes: Vec<EncodedWrite> = Vec::new();
    let mut disk_changes: Vec<StoreChange<P>> = Vec::new();
    let mut memo_pending: Vec<(Key, StoredRecord<P>)> = Vec::new();

    for op in ops {
        let local_ms = clock.local_now_ms();
        match op {
            OptimisticOp::PutCrdtLww { key, value } => {
                let hlc = clock.now();
                let rec = StoredRecord {
                    key: key.clone(),
                    value: RecordValue::Scalar(ValueOrTombstone::Value(value.clone())),
                    meta: RecordMeta {
                        hlc,
                        author_id: clock.peer_id().clone(),
                        updated_at_local_ms: local_ms,
                        fencing_token: None,
                    },
                };
                let encoded = encode_record(&rec)?;
                let fp = Some(record_fingerprint(&rec));
                overlay.insert(key.as_str().to_string(), rec.clone());
                encoded_writes.push((key.as_str().to_string(), encoded, fp));
                disk_changes.push(StoreChange {
                    key: key.clone(),
                    record: rec,
                    is_remote: false,
                });
            }
            OptimisticOp::DeleteCrdtLww { key } => {
                let hlc = clock.now();
                let rec = StoredRecord {
                    key: key.clone(),
                    value: RecordValue::Scalar(ValueOrTombstone::Tombstone),
                    meta: RecordMeta {
                        hlc,
                        author_id: clock.peer_id().clone(),
                        updated_at_local_ms: local_ms,
                        fencing_token: None,
                    },
                };
                let encoded = encode_record(&rec)?;
                let fp = Some(record_fingerprint(&rec));
                overlay.insert(key.as_str().to_string(), rec.clone());
                encoded_writes.push((key.as_str().to_string(), encoded, fp));
                disk_changes.push(StoreChange {
                    key: key.clone(),
                    record: rec,
                    is_remote: false,
                });
            }
            OptimisticOp::PutCrdtMv { key, value } => {
                let existing = read_existing_record::<P>(table, &overlay, key)?;
                let prev_ctx = existing.as_ref().and_then(|r| r.value.as_mv().map(|m| &m.context));
                let hlc = clock.now();
                let mv = MvRegisterState::single_write(
                    prev_ctx,
                    clock.peer_id().clone(),
                    hlc,
                    value.clone(),
                );
                if mv.context.clocks.len() > config.max_vv_entries {
                    metrics.limit_rejections.fetch_add(1, Ordering::Relaxed);
                    return Err(StoreError::LimitExceeded {
                        kind: "mv_version_vector",
                        actual: mv.context.clocks.len(),
                        limit: config.max_vv_entries,
                    });
                }
                let rec = StoredRecord {
                    key: key.clone(),
                    value: RecordValue::MvRegister(mv),
                    meta: RecordMeta {
                        hlc,
                        author_id: clock.peer_id().clone(),
                        updated_at_local_ms: local_ms,
                        fencing_token: None,
                    },
                };
                let encoded = encode_record(&rec)?;
                let fp = Some(record_fingerprint(&rec));
                overlay.insert(key.as_str().to_string(), rec.clone());
                encoded_writes.push((key.as_str().to_string(), encoded, fp));
                disk_changes.push(StoreChange {
                    key: key.clone(),
                    record: rec,
                    is_remote: false,
                });
            }
            OptimisticOp::ApplyDocUpdate { key, update } => {
                let existing = read_existing_record::<P>(table, &overlay, key)?;
                let base_doc = existing.as_ref().and_then(|r| r.value.as_doc());
                let (merged, changed) = merge_doc_updates(base_doc, update)?;
                config.validate_value_len(merged.len(), metrics)?;
                if changed {
                    let hlc = clock.now();
                    let rec = StoredRecord {
                        key: key.clone(),
                        value: RecordValue::Doc(merged),
                        meta: RecordMeta {
                            hlc,
                            author_id: clock.peer_id().clone(),
                            updated_at_local_ms: local_ms,
                            fencing_token: None,
                        },
                    };
                    let encoded = encode_record(&rec)?;
                    let fp = Some(record_fingerprint(&rec));
                    overlay.insert(key.as_str().to_string(), rec.clone());
                    encoded_writes.push((key.as_str().to_string(), encoded, fp));
                    disk_changes.push(StoreChange {
                        key: key.clone(),
                        record: rec,
                        is_remote: false,
                    });
                }
            }
            OptimisticOp::DeleteDoc { key } => {
                let hlc = clock.now();
                let rec = StoredRecord {
                    key: key.clone(),
                    value: RecordValue::DocTombstone,
                    meta: RecordMeta {
                        hlc,
                        author_id: clock.peer_id().clone(),
                        updated_at_local_ms: local_ms,
                        fencing_token: None,
                    },
                };
                let encoded = encode_record(&rec)?;
                let fp = Some(record_fingerprint(&rec));
                overlay.insert(key.as_str().to_string(), rec.clone());
                encoded_writes.push((key.as_str().to_string(), encoded, fp));
                disk_changes.push(StoreChange {
                    key: key.clone(),
                    record: rec,
                    is_remote: false,
                });
            }
            OptimisticOp::PutLocal { key, value } => {
                let hlc = clock.now();
                let rec = StoredRecord {
                    key: key.clone(),
                    value: RecordValue::Scalar(ValueOrTombstone::Value(value.clone())),
                    meta: RecordMeta {
                        hlc,
                        author_id: clock.peer_id().clone(),
                        updated_at_local_ms: local_ms,
                        fencing_token: None,
                    },
                };
                let encoded = encode_record(&rec)?;
                overlay.insert(key.as_str().to_string(), rec.clone());
                encoded_writes.push((key.as_str().to_string(), encoded, None));
                disk_changes.push(StoreChange {
                    key: key.clone(),
                    record: rec,
                    is_remote: false,
                });
            }
            OptimisticOp::DeleteLocal { key } => {
                let hlc = clock.now();
                let rec = StoredRecord {
                    key: key.clone(),
                    value: RecordValue::Scalar(ValueOrTombstone::Tombstone),
                    meta: RecordMeta {
                        hlc,
                        author_id: clock.peer_id().clone(),
                        updated_at_local_ms: local_ms,
                        fencing_token: None,
                    },
                };
                let encoded = encode_record(&rec)?;
                overlay.insert(key.as_str().to_string(), rec.clone());
                encoded_writes.push((key.as_str().to_string(), encoded, None));
                disk_changes.push(StoreChange {
                    key: key.clone(),
                    record: rec,
                    is_remote: false,
                });
            }
            OptimisticOp::PutMemo { key, value } => {
                let hlc = clock.now();
                let rec = StoredRecord {
                    key: key.clone(),
                    value: RecordValue::Scalar(ValueOrTombstone::Value(value.clone())),
                    meta: RecordMeta {
                        hlc,
                        author_id: clock.peer_id().clone(),
                        updated_at_local_ms: local_ms,
                        fencing_token: None,
                    },
                };
                memo_pending.push((key.clone(), rec));
            }
            OptimisticOp::DeleteMemo { key } => {
                let hlc = clock.now();
                let rec = StoredRecord {
                    key: key.clone(),
                    value: RecordValue::Scalar(ValueOrTombstone::Tombstone),
                    meta: RecordMeta {
                        hlc,
                        author_id: clock.peer_id().clone(),
                        updated_at_local_ms: local_ms,
                        fencing_token: None,
                    },
                };
                memo_pending.push((key.clone(), rec));
            }
        }
    }

    Ok(StagedOptimistic {
        encoded_writes,
        disk_changes,
        memo_pending,
    })
}

struct StagedRemote<P: PeerId> {
    encoded_writes: Vec<EncodedWrite>,
    new_max_token: u64,
    report: ApplyReport<P>,
}

fn stage_apply_remote<P: PeerId>(
    table: &redb::Table<&str, &[u8]>,
    clock: &HlcClock<P>,
    config: &StoreConfig,
    metrics: &StoreMetricsInner,
    records: Vec<StoredRecord<P>>,
    current_max_token: u64,
    tombstone_gc_watermark: u64,
) -> Result<StagedRemote<P>, StoreError> {
    if records.is_empty() {
        return Ok(StagedRemote {
            encoded_writes: Vec::new(),
            new_max_token: current_max_token,
            report: ApplyReport {
                changes: Vec::new(),
                rejected_future_clock: 0,
                rejected_stale_gc: 0,
                kept_local: 0,
            },
        });
    }

    let mut total_bytes = 0usize;
    for rec in &records {
        total_bytes = total_bytes.saturating_add(config.validate_record_size(rec, metrics)?);
    }
    config.validate_txn_limits(records.len(), total_bytes, metrics)?;

    let mut overlay: BTreeMap<String, StoredRecord<P>> = BTreeMap::new();
    let mut encoded_writes: Vec<EncodedWrite> = Vec::new();
    let mut rejected_future_clock = 0usize;
    let mut rejected_stale_gc = 0usize;
    let mut kept_local = 0usize;
    let mut pending_writes: Vec<(Key, StoredRecord<P>)> = Vec::new();
    let mut max_seen_token = current_max_token;

    for mut incoming in records {
        if !incoming.key.is_synced() {
            return Err(StoreError::NonSyncedRemoteKey(incoming.key.to_string()));
        }

        // Enforce 10-minute future-clock guard for crdt: and docs: records
        if matches!(incoming.key.prefix(), KeyPrefix::Crdt | KeyPrefix::Docs) {
            if clock.update_with_remote(incoming.meta.hlc).is_err() {
                rejected_future_clock += 1;
                metrics.rejected_future_clock.fetch_add(1, Ordering::Relaxed);
                continue;
            }
        }

        incoming.meta.updated_at_local_ms = clock.local_now_ms();
        let existing = read_existing_record::<P>(table, &overlay, &incoming.key)?;

        // Anti-resurrection guard: reject stale remote records at or below the tombstone GC
        // watermark when the key does not exist locally (it may have been deleted and GC'd).
        if tombstone_gc_watermark > 0
            && existing.is_none()
            && matches!(
                incoming.key.prefix(),
                KeyPrefix::Crdt | KeyPrefix::Sync | KeyPrefix::Docs
            )
            && incoming.meta.hlc.ntp64 <= tombstone_gc_watermark
        {
            rejected_stale_gc += 1;
            metrics.rejected_stale_gc.fetch_add(1, Ordering::Relaxed);
            continue;
        }

        match incoming.key.prefix() {
            KeyPrefix::Crdt => match &incoming.value {
                RecordValue::Scalar(_) => match merge_lww(existing.as_ref(), incoming) {
                    MergeDecision::Accept(winner) => {
                        let encoded = encode_record(&winner)?;
                        let fp = Some(record_fingerprint(&winner));
                        overlay.insert(winner.key.as_str().to_string(), winner.clone());
                        encoded_writes.push((winner.key.as_str().to_string(), encoded, fp));
                        pending_writes.push((winner.key.clone(), winner));
                    }
                    MergeDecision::KeepLocal => {
                        kept_local += 1;
                    }
                    MergeDecision::RejectedFutureClock { .. } => {
                        rejected_future_clock += 1;
                        metrics.rejected_future_clock.fetch_add(1, Ordering::Relaxed);
                    }
                },
                RecordValue::MvRegister(inc_mv) => {
                    let local_mv = existing.as_ref().and_then(|r| r.value.as_mv());
                    let (mut merged_mv, changed) = merge_mv_register(local_mv, inc_mv);
                    merged_mv.enforce_sibling_limit(config.max_mv_siblings);
                    if merged_mv.context.clocks.len() > config.max_vv_entries {
                        metrics.limit_rejections.fetch_add(1, Ordering::Relaxed);
                        return Err(StoreError::LimitExceeded {
                            kind: "mv_version_vector",
                            actual: merged_mv.context.clocks.len(),
                            limit: config.max_vv_entries,
                        });
                    }
                    if changed {
                        let merged_rec = StoredRecord {
                            key: incoming.key.clone(),
                            value: RecordValue::MvRegister(merged_mv),
                            meta: incoming.meta,
                        };
                        let encoded = encode_record(&merged_rec)?;
                        let fp = Some(record_fingerprint(&merged_rec));
                        overlay.insert(merged_rec.key.as_str().to_string(), merged_rec.clone());
                        encoded_writes.push((merged_rec.key.as_str().to_string(), encoded, fp));
                        pending_writes.push((merged_rec.key.clone(), merged_rec));
                    } else {
                        kept_local += 1;
                    }
                }
                RecordValue::Doc(_) | RecordValue::DocTombstone => {
                    return Err(StoreError::TxnModeMismatch {
                        key: incoming.key.to_string(),
                        prefix: incoming.key.prefix().to_string(),
                        txn_mode: "remote crdt:",
                    });
                }
            },
            KeyPrefix::Docs => match &incoming.value {
                RecordValue::Doc(inc_bytes) => match existing {
                    None => {
                        let (merged_bytes, _) = merge_doc_updates(None, inc_bytes)?;
                        config.validate_value_len(merged_bytes.len(), metrics)?;
                        let merged_rec = StoredRecord {
                            key: incoming.key.clone(),
                            value: RecordValue::Doc(merged_bytes),
                            meta: incoming.meta,
                        };
                        let encoded = encode_record(&merged_rec)?;
                        let fp = Some(record_fingerprint(&merged_rec));
                        overlay.insert(merged_rec.key.as_str().to_string(), merged_rec.clone());
                        encoded_writes.push((merged_rec.key.as_str().to_string(), encoded, fp));
                        pending_writes.push((merged_rec.key.clone(), merged_rec));
                    }
                    Some(cur) => match &cur.value {
                        RecordValue::Doc(local_bytes) => {
                            let (merged_bytes, changed) = merge_doc_updates(Some(local_bytes), inc_bytes)?;
                            config.validate_value_len(merged_bytes.len(), metrics)?;
                            let inc_newer = matches!(
                                compare_lww_order(
                                    incoming.meta.hlc,
                                    &incoming.meta.author_id,
                                    cur.meta.hlc,
                                    &cur.meta.author_id,
                                ),
                                std::cmp::Ordering::Greater
                            );
                            if changed || inc_newer {
                                let winning_meta = if inc_newer {
                                    incoming.meta
                                } else {
                                    RecordMeta {
                                        hlc: cur.meta.hlc,
                                        author_id: cur.meta.author_id,
                                        updated_at_local_ms: incoming.meta.updated_at_local_ms,
                                        fencing_token: None,
                                    }
                                };
                                let merged_rec = StoredRecord {
                                    key: incoming.key.clone(),
                                    value: RecordValue::Doc(merged_bytes),
                                    meta: winning_meta,
                                };
                                let encoded = encode_record(&merged_rec)?;
                                let fp = Some(record_fingerprint(&merged_rec));
                                overlay.insert(merged_rec.key.as_str().to_string(), merged_rec.clone());
                                encoded_writes.push((merged_rec.key.as_str().to_string(), encoded, fp));
                                pending_writes.push((merged_rec.key.clone(), merged_rec));
                            } else {
                                kept_local += 1;
                            }
                        }
                        RecordValue::DocTombstone => match compare_lww_order(
                            incoming.meta.hlc,
                            &incoming.meta.author_id,
                            cur.meta.hlc,
                            &cur.meta.author_id,
                        ) {
                            std::cmp::Ordering::Greater => {
                                // Clean rebuild from incoming doc with no old Yjs history.
                                let (rebuilt_bytes, _) = merge_doc_updates(None, inc_bytes)?;
                                config.validate_value_len(rebuilt_bytes.len(), metrics)?;
                                let rebuilt_rec = StoredRecord {
                                    key: incoming.key.clone(),
                                    value: RecordValue::Doc(rebuilt_bytes),
                                    meta: incoming.meta,
                                };
                                let encoded = encode_record(&rebuilt_rec)?;
                                let fp = Some(record_fingerprint(&rebuilt_rec));
                                overlay.insert(rebuilt_rec.key.as_str().to_string(), rebuilt_rec.clone());
                                encoded_writes.push((rebuilt_rec.key.as_str().to_string(), encoded, fp));
                                pending_writes.push((rebuilt_rec.key.clone(), rebuilt_rec));
                            }
                            std::cmp::Ordering::Less | std::cmp::Ordering::Equal => {
                                kept_local += 1;
                            }
                        },
                        _ => {
                            return Err(StoreError::TxnModeMismatch {
                                key: incoming.key.to_string(),
                                prefix: incoming.key.prefix().to_string(),
                                txn_mode: "remote docs:",
                            });
                        }
                    },
                },
                RecordValue::DocTombstone => match existing {
                    None => {
                        let encoded = encode_record(&incoming)?;
                        let fp = Some(record_fingerprint(&incoming));
                        overlay.insert(incoming.key.as_str().to_string(), incoming.clone());
                        encoded_writes.push((incoming.key.as_str().to_string(), encoded, fp));
                        pending_writes.push((incoming.key.clone(), incoming));
                    }
                    Some(cur) => match compare_lww_order(
                        incoming.meta.hlc,
                        &incoming.meta.author_id,
                        cur.meta.hlc,
                        &cur.meta.author_id,
                    ) {
                        std::cmp::Ordering::Greater => {
                            let encoded = encode_record(&incoming)?;
                            let fp = Some(record_fingerprint(&incoming));
                            overlay.insert(incoming.key.as_str().to_string(), incoming.clone());
                            encoded_writes.push((incoming.key.as_str().to_string(), encoded, fp));
                            pending_writes.push((incoming.key.clone(), incoming));
                        }
                        std::cmp::Ordering::Less | std::cmp::Ordering::Equal => {
                            kept_local += 1;
                        }
                    },
                },
                _ => {
                    return Err(StoreError::TxnModeMismatch {
                        key: incoming.key.to_string(),
                        prefix: incoming.key.prefix().to_string(),
                        txn_mode: "remote docs:",
                    });
                }
            },
            KeyPrefix::Sync => {
                // Remote reconciliation / symmetric split-brain healing path:
                // Higher fencing_token wins; on equal fencing_token, deterministically
                // tie-break by (HLC, canonical author_id) with no split-brain alert.
                // Local pessimistic commits (stage_apply_pessimistic) retain strict
                // same-token fork rejection.
                let inc_token = incoming.meta.fencing_token.unwrap_or(0);
                if let Some(cur) = existing {
                    let cur_token = cur.meta.fencing_token.unwrap_or(0);
                    if inc_token < cur_token {
                        kept_local += 1;
                        continue;
                    }
                    if inc_token == cur_token {
                        match compare_lww_order(
                            incoming.meta.hlc,
                            &incoming.meta.author_id,
                            cur.meta.hlc,
                            &cur.meta.author_id,
                        ) {
                            std::cmp::Ordering::Greater => {}
                            std::cmp::Ordering::Less | std::cmp::Ordering::Equal => {
                                kept_local += 1;
                                continue;
                            }
                        }
                    }
                }
                if inc_token > max_seen_token {
                    max_seen_token = inc_token;
                }
                let encoded = encode_record(&incoming)?;
                let fp = Some(record_fingerprint(&incoming));
                overlay.insert(incoming.key.as_str().to_string(), incoming.clone());
                encoded_writes.push((incoming.key.as_str().to_string(), encoded, fp));
                pending_writes.push((incoming.key.clone(), incoming));
            }
            KeyPrefix::Locl | KeyPrefix::Memo => {
                return Err(StoreError::NonSyncedRemoteKey(incoming.key.to_string()));
            }
        }
    }

    let changes = pending_writes
        .into_iter()
        .map(|(key, record)| StoreChange {
            key,
            record,
            is_remote: true,
        })
        .collect();

    Ok(StagedRemote {
        encoded_writes,
        new_max_token: max_seen_token,
        report: ApplyReport {
            changes,
            rejected_future_clock,
            rejected_stale_gc,
            kept_local,
        },
    })
}

struct StagedPessimistic<P: PeerId> {
    encoded_writes: Vec<EncodedWrite>,
    new_max_token: u64,
    changes: Vec<StoreChange<P>>,
}

fn stage_apply_pessimistic<P: PeerId>(
    table: &redb::Table<&str, &[u8]>,
    clock: &HlcClock<P>,
    config: &StoreConfig,
    metrics: &StoreMetricsInner,
    changeset: &Changeset<P>,
    current_max_token: u64,
) -> Result<StagedPessimistic<P>, StoreError> {
    if changeset.prefix.prefix() != KeyPrefix::Sync {
        return Err(StoreError::TxnModeMismatch {
            key: changeset.prefix.as_str().to_string(),
            prefix: changeset.prefix.prefix().to_string(),
            txn_mode: "PessimisticChangeset",
        });
    }
    let mut total_bytes = 0usize;
    for op in &changeset.ops {
        let key = op.key();
        if key.prefix() != KeyPrefix::Sync {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "PessimisticChangeset",
            });
        }
        if !changeset.prefix.matches(key) {
            return Err(StoreError::KeyOutsideLockPrefix {
                key: key.to_string(),
                prefix: changeset.prefix.as_str().to_string(),
            });
        }
        config.validate_key_len(key, metrics)?;
        let vlen = match op {
            ChangesetOp::Set { value, .. } => value.len(),
            ChangesetOp::Delete { .. } => 0,
        };
        config.validate_value_len(vlen, metrics)?;
        total_bytes = total_bytes
            .saturating_add(key.as_bytes().len())
            .saturating_add(vlen);
    }
    config.validate_txn_limits(changeset.ops.len(), total_bytes, metrics)?;

    let mut overlay: BTreeMap<String, StoredRecord<P>> = BTreeMap::new();
    let mut encoded_writes: Vec<EncodedWrite> = Vec::new();
    let mut changes = Vec::new();
    let local_ms = clock.local_now_ms();
    let is_remote = &changeset.proposer != clock.peer_id();

    for op in &changeset.ops {
        let key = op.key();
        let new_val = match op {
            ChangesetOp::Set { value, .. } => ValueOrTombstone::Value(value.clone()),
            ChangesetOp::Delete { .. } => ValueOrTombstone::Tombstone,
        };
        if let Some(existing) = read_existing_record::<P>(table, &overlay, key)? {
            let cur_token = existing.meta.fencing_token.unwrap_or(0);
            if changeset.fencing_token < cur_token {
                return Err(StoreError::StaleFencingToken {
                    provided: changeset.fencing_token,
                    current: cur_token,
                });
            }
            if changeset.fencing_token == cur_token {
                if existing.value == RecordValue::Scalar(new_val.clone()) {
                    continue;
                } else {
                    return Err(StoreError::PessimisticDivergence {
                        key: key.to_string(),
                        token: changeset.fencing_token,
                    });
                }
            }
        }
        let rec = StoredRecord {
            key: key.clone(),
            value: RecordValue::Scalar(new_val),
            meta: RecordMeta {
                hlc: changeset.hlc,
                author_id: changeset.proposer.clone(),
                updated_at_local_ms: local_ms,
                fencing_token: Some(changeset.fencing_token),
            },
        };
        let encoded = encode_record(&rec)?;
        let fp = Some(record_fingerprint(&rec));
        overlay.insert(key.as_str().to_string(), rec.clone());
        encoded_writes.push((key.as_str().to_string(), encoded, fp));
        changes.push(StoreChange {
            key: key.clone(),
            record: rec,
            is_remote,
        });
    }

    let new_max_token = current_max_token.max(changeset.fencing_token);
    Ok(StagedPessimistic {
        encoded_writes,
        new_max_token,
        changes,
    })
}

fn stage_gc_tombstones<P: PeerId>(
    table: &redb::Table<&str, &[u8]>,
    metrics: &StoreMetricsInner,
    cutoff_hlc: HlcTimestamp,
) -> Result<(Vec<String>, TombstoneGcReport), StoreError> {
    let mut scanned = 0usize;
    let mut to_remove = Vec::new();
    for item in table.iter().map_err(map_storage_error)? {
        let (k_guard, v_guard) = item.map_err(map_storage_error)?;
        let k_str = k_guard.value();
        let rec = match decode_record::<P>(k_str, v_guard.value()) {
            Ok(r) => r,
            Err(e) => {
                metrics.corrupt_records_skipped.fetch_add(1, Ordering::Relaxed);
                warn!(key = k_str, error = %e, "skipping corrupt record during tombstone GC");
                continue;
            }
        };
        if !matches!(
            rec.key.prefix(),
            KeyPrefix::Crdt | KeyPrefix::Sync | KeyPrefix::Docs
        ) {
            continue;
        }
        scanned += 1;
        let is_expired_tombstone = match &rec.value {
            RecordValue::Scalar(ValueOrTombstone::Tombstone) => rec.meta.hlc <= cutoff_hlc,
            RecordValue::DocTombstone => rec.meta.hlc <= cutoff_hlc,
            RecordValue::MvRegister(mv) => {
                !mv.siblings.is_empty()
                    && mv.siblings.iter().all(|s| s.value.is_tombstone() && s.hlc <= cutoff_hlc)
            }
            RecordValue::Scalar(ValueOrTombstone::Value(_)) | RecordValue::Doc(_) => false,
        };
        if is_expired_tombstone {
            to_remove.push(k_str.to_string());
        }
    }
    let removed = to_remove.len();
    Ok((
        to_remove,
        TombstoneGcReport {
            scanned,
            removed,
            cutoff_hlc,
        },
    ))
}

fn stage_compact_docs<P: PeerId>(
    table: &redb::Table<&str, &[u8]>,
    metrics: &StoreMetricsInner,
) -> Result<(Vec<(String, Vec<u8>, [u8; 32])>, DocCompactReport), StoreError> {
    let mut scanned = 0usize;
    let mut compacted = 0usize;
    let mut bytes_before = 0u64;
    let mut bytes_after = 0u64;
    let mut updates = Vec::new();

    for item in table.range("docs:"..).map_err(map_storage_error)? {
        let (k_guard, v_guard) = item.map_err(map_storage_error)?;
        let k_str = k_guard.value();
        if !k_str.starts_with("docs:") {
            break;
        }
        let mut rec = match decode_record::<P>(k_str, v_guard.value()) {
            Ok(r) => r,
            Err(e) => {
                metrics.corrupt_records_skipped.fetch_add(1, Ordering::Relaxed);
                warn!(key = k_str, error = %e, "skipping corrupt record during compact_docs");
                continue;
            }
        };
        let Some(doc_bytes) = rec.value.as_doc() else {
            continue;
        };
        scanned += 1;
        bytes_before = bytes_before.saturating_add(doc_bytes.len() as u64);
        match compact_doc_snapshot(doc_bytes) {
            Ok(new_bytes) => {
                bytes_after = bytes_after.saturating_add(new_bytes.len() as u64);
                if new_bytes != doc_bytes {
                    rec.value = RecordValue::Doc(new_bytes);
                    let encoded = encode_record(&rec)?;
                    let fp = record_fingerprint(&rec);
                    updates.push((k_str.to_string(), encoded, fp));
                    compacted += 1;
                }
            }
            Err(e) => {
                metrics.corrupt_records_skipped.fetch_add(1, Ordering::Relaxed);
                bytes_after = bytes_after.saturating_add(doc_bytes.len() as u64);
                warn!(key = k_str, error = %e, "skipping corrupt y-octo doc during compact_docs");
            }
        }
    }
    Ok((
        updates,
        DocCompactReport {
            scanned,
            compacted,
            bytes_before,
            bytes_after,
        },
    ))
}

/// Raw diagnostic helper to write arbitrary bytes to `RECORDS_TABLE` for corruption-isolation testing.
#[cfg(test)]
pub(crate) fn inject_corrupt_record_for_test<P: PeerId>(
    store: &KvStore<P>,
    key: &str,
    raw_bytes: &[u8],
) -> Result<(), StoreError> {
    let db = Arc::clone(&store.db.read().unwrap_or_else(|e| e.into_inner()));
    let wtxn = db.begin_write().map_err(map_txn_error)?;
    {
        let mut table = wtxn.open_table(RECORDS_TABLE).map_err(map_table_error)?;
        table.insert(key, raw_bytes).map_err(map_storage_error)?;
    }
    wtxn.commit().map_err(map_commit_error)?;
    Ok(())
}

/// Raw diagnostic helper to overwrite `schema_version` in `META_TABLE` for upgrade-guard testing.
#[cfg(test)]
pub(crate) fn write_schema_version_for_test<P: PeerId>(
    store: &KvStore<P>,
    version: u32,
) -> Result<(), StoreError> {
    let db = Arc::clone(&store.db.read().unwrap_or_else(|e| e.into_inner()));
    let wtxn = db.begin_write().map_err(map_txn_error)?;
    {
        let mut meta = wtxn.open_table(META_TABLE).map_err(map_table_error)?;
        meta.insert(SCHEMA_VERSION_KEY, version.to_be_bytes().as_slice())
            .map_err(map_storage_error)?;
    }
    wtxn.commit().map_err(map_commit_error)?;
    Ok(())
}
