use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value as JsonValue;
use slfdb_core::{
    Changeset, CrdtPolicy, HlcTimestamp, Key, KeyPrefixFilter, PeerId, RecordValue, StoredRecord,
    ValueOrTombstone,
};
use slfdb_store::{KvStore, OptimisticTxn, PessimisticTxn, ReadTxn};
use slfdb_sync::{
    LockCoordinator, LockLease, PeerPresence, PeerStatus, SyncEngine, SyncError, TopicBroadcast,
    Transport,
};

use crate::catalog::{CatalogSnapshot, IndexDef, TableSchema};
use crate::codec::{
    ColumnId, ROW_PRESENCE_CID, ROW_PRESENCE_VALUE, SqlType, SqlValue, TableId, TableType,
    decode_col_value, decode_composite_ord, decode_row_payload, diff_json_to_yjs_update,
    encode_col_value, encode_composite_ord, encode_crdt_col_key, encode_crdt_presence_key,
    encode_index_key, encode_row_key, encode_row_payload, index_prefix, json_to_new_yjs_doc,
    parse_crdt_key, parse_row_key_pk_ord, peer_to_yjs_client_id, sync_row_lock_prefix,
    table_row_prefix, validate_json_str, yjs_doc_to_json,
};
use crate::error::{SqlError, SqlResult};

/// Default TTL for pessimistic locks acquired by SYNC table writes.
pub const DEFAULT_LOCK_TTL: Duration = Duration::from_secs(5);

/// Type-erased coordinator for SYNC table pessimistic locking & majority commit.
#[async_trait]
pub trait SyncCoordinator<P: PeerId>: Send + Sync {
    async fn acquire_lock(
        &self,
        prefix: KeyPrefixFilter,
        ttl: Duration,
    ) -> Result<LockLease<P>, SyncError>;
    async fn release_lock(&self, lease: &LockLease<P>);
    fn release_lock_sync(&self, _lease: &LockLease<P>) {}
    async fn commit_pessimistic(
        &self,
        lease: LockLease<P>,
        txn: PessimisticTxn<P>,
    ) -> Result<Changeset<P>, SyncError>;
    fn now_ms(&self) -> u64;
}

/// Single-node local coordinator used when SlfdbSqlEngine is created directly from a KvStore.
pub struct LocalSyncCoordinator<P: PeerId> {
    store: KvStore<P>,
    lock_coord: Mutex<LockCoordinator<P>>,
    next_lock_id: std::sync::atomic::AtomicU64,
}

impl<P: PeerId> LocalSyncCoordinator<P> {
    pub fn new(store: KvStore<P>) -> Self {
        let initial_token = store.max_fencing_token().unwrap_or(0);
        let peer = store.peer_id().clone();
        Self {
            store,
            lock_coord: Mutex::new(LockCoordinator::new(peer, initial_token)),
            next_lock_id: std::sync::atomic::AtomicU64::new(1),
        }
    }

    pub fn set_status(&self, status: PeerStatus) {
        self.lock_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_local_status(status);
    }

    fn current_ms(&self) -> u64 {
        self.store.clock().local_now_ms()
    }
}

#[async_trait]
impl<P: PeerId> SyncCoordinator<P> for LocalSyncCoordinator<P> {
    async fn acquire_lock(
        &self,
        prefix: KeyPrefixFilter,
        ttl: Duration,
    ) -> Result<LockLease<P>, SyncError> {
        LockCoordinator::<P>::validate_lock_prefix(&prefix)?;
        let now_ms = self.current_ms();
        let ttl_ms = ttl.as_millis().max(1) as u64;
        let mut lc = self.lock_coord.lock().unwrap_or_else(|e| e.into_inner());
        if lc.local_status() != PeerStatus::Online {
            return Err(SyncError::CatchingUp);
        }
        let lock_id = self
            .next_lock_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let token = lc.next_fencing_token();
        let proposal = slfdb_core::LockProposal::new(
            lock_id,
            prefix.clone(),
            self.store.peer_id().clone(),
            token,
            ttl_ms,
        );
        let vote = lc.evaluate_vote(&proposal, now_ms);
        if !vote.granted {
            return Err(SyncError::LockContention {
                prefix: prefix.as_str().to_string(),
                reason: vote.reason,
            });
        }
        Ok(LockLease {
            proposal,
            expires_at_ms: now_ms.saturating_add(ttl_ms),
        })
    }

    async fn release_lock(&self, lease: &LockLease<P>) {
        self.release_lock_sync(lease);
    }

    fn release_lock_sync(&self, lease: &LockLease<P>) {
        self.lock_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .release_lock(lease.proposal.lock_id, &lease.proposal.proposer);
    }

    async fn commit_pessimistic(
        &self,
        lease: LockLease<P>,
        txn: PessimisticTxn<P>,
    ) -> Result<Changeset<P>, SyncError> {
        let now_ms = self.current_ms();
        {
            let mut lc = self.lock_coord.lock().unwrap_or_else(|e| e.into_inner());
            if lc.local_status() != PeerStatus::Online {
                return Err(SyncError::CatchingUp);
            }
            lc.check_local_lease(&lease, now_ms)?;
        }
        let cs = txn.into_changeset();
        self.store.apply_pessimistic_changeset(&cs).await?;
        self.lock_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .mark_committed_at(cs.lock_id, cs.fencing_token, now_ms);
        Ok(cs)
    }

    fn now_ms(&self) -> u64 {
        self.current_ms()
    }
}

/// Adapter wrapping a full distributed SyncEngine<P, T, PR, B>.
pub struct SyncEngineCoordinator<P, T, PR, B>
where
    P: PeerId,
    T: Transport<P>,
    PR: PeerPresence<P>,
    B: TopicBroadcast<P>,
{
    engine: SyncEngine<P, T, PR, B>,
}

impl<P, T, PR, B> SyncEngineCoordinator<P, T, PR, B>
where
    P: PeerId,
    T: Transport<P>,
    PR: PeerPresence<P>,
    B: TopicBroadcast<P>,
{
    pub fn new(engine: SyncEngine<P, T, PR, B>) -> Self {
        Self { engine }
    }
}

#[async_trait]
impl<P, T, PR, B> SyncCoordinator<P> for SyncEngineCoordinator<P, T, PR, B>
where
    P: PeerId,
    T: Transport<P>,
    PR: PeerPresence<P>,
    B: TopicBroadcast<P>,
{
    async fn acquire_lock(
        &self,
        prefix: KeyPrefixFilter,
        ttl: Duration,
    ) -> Result<LockLease<P>, SyncError> {
        self.engine.acquire_pessimistic_lock(prefix, ttl).await
    }

    async fn release_lock(&self, lease: &LockLease<P>) {
        self.engine.release_pessimistic_lock(lease).await;
    }

    async fn commit_pessimistic(
        &self,
        lease: LockLease<P>,
        txn: PessimisticTxn<P>,
    ) -> Result<Changeset<P>, SyncError> {
        self.engine.commit_pessimistic(lease, txn).await
    }

    fn now_ms(&self) -> u64 {
        self.engine.now_ms()
    }
}

/// Intra-node session lock table so concurrent SQL sessions on the same node get deterministic
/// LockContention instead of self-preempting via monotonic local fencing tokens, and Drop
/// immediately releases locks.
#[derive(Debug, Default)]
pub struct LocalSessionLocks {
    entries: Mutex<Vec<LocalLockEntry>>,
}

#[derive(Debug, Clone)]
struct LocalLockEntry {
    session_id: u64,
    prefix: KeyPrefixFilter,
    expires_at_ms: u64,
}

impl LocalSessionLocks {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn try_acquire(
        &self,
        session_id: u64,
        prefix: &KeyPrefixFilter,
        now_ms: u64,
        expires_at_ms: u64,
    ) -> SqlResult<()> {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|e| e.expires_at_ms > now_ms);
        for existing in guard.iter() {
            if existing.session_id != session_id && existing.prefix.overlaps(prefix) {
                return Err(SqlError::LockContention {
                    prefix: prefix.as_str().to_string(),
                    reason: format!(
                        "held by active local session {} on prefix '{}'",
                        existing.session_id,
                        existing.prefix.as_str()
                    ),
                });
            }
        }
        if !guard
            .iter()
            .any(|e| e.session_id == session_id && e.prefix == *prefix)
        {
            guard.push(LocalLockEntry {
                session_id,
                prefix: prefix.clone(),
                expires_at_ms,
            });
        }
        Ok(())
    }

    pub fn release_session(&self, session_id: u64) {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|e| e.session_id != session_id);
    }

    pub fn active_count(&self, now_ms: u64) -> usize {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|e| e.expires_at_ms > now_ms);
        guard.len()
    }
}

/// Materialized row in SQL layer: keyed by pk_ord, holding full column map (cid -> SqlValue).
#[derive(Debug, Clone)]
pub struct MaterializedRow {
    pub pk_ord: String,
    pub cols: BTreeMap<ColumnId, SqlValue>,
    /// Unknown (future-schema) columns preserved from packed row payloads (SYNC / LOCL / MEMO)
    /// so mixed-version rolling upgrades do not silently drop peer columns on UPDATE.
    pub unknown_cols: BTreeMap<ColumnId, SqlValue>,
    /// For DOCS tables, raw Yjs V1 document bytes when loaded.
    pub raw_doc_bytes: Option<Vec<u8>>,
}

/// Per-row staged mutation inside a transaction's RYOW overlay.
#[derive(Debug, Clone)]
pub enum StagedRowOp {
    /// Full row upsert for SYNC / LOCL / MEMO, or CRDT full/partial column writes.
    Upsert {
        /// Full row image for RYOW reads (cid -> SqlValue).
        full_cols: BTreeMap<ColumnId, SqlValue>,
        /// Preserved unknown-schema columns to write back verbatim on packed row commits.
        unknown_cols: BTreeMap<ColumnId, SqlValue>,
        /// For CRDT tables: only the columns actually modified in this transaction
        /// (so concurrent updates to other columns are NOT clobbered!).
        dirty_cids: Vec<ColumnId>,
        /// For CRDT tables: true if this row was freshly inserted (must write c/00000000 + all cols).
        is_insert: bool,
        /// For DOCS tables: incremental Yjs updates to apply on commit, plus latest full doc for RYOW.
        doc_deltas: Vec<Vec<u8>>,
        /// For DOCS tables: latest full Yjs doc bytes (for subsequent RYOW updates/reads).
        doc_full: Option<Vec<u8>>,
        /// For DOCS tables: true if preceded by a delete in the same txn (recreate fresh).
        doc_recreated: bool,
    },
    /// Row deletion.
    Delete,
}

/// Per-table write overlay inside an active transaction.
#[derive(Debug, Clone, Default)]
pub struct TableWriteOverlay {
    pub rows: BTreeMap<String, StagedRowOp>,
}

/// Transaction access mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnMode {
    ReadOnly,
    ReadWrite,
}

/// Snapshot of a SAVEPOINT inside an active transaction.
#[derive(Debug, Clone)]
pub struct SavepointFrame {
    pub name: String,
    pub bound_type: Option<TableType>,
    pub staged: BTreeMap<TableId, TableWriteOverlay>,
}

/// Active explicit transaction state owned by a SlfdbSession.
pub struct ActiveTxn<P: PeerId> {
    pub mode: TxnMode,
    pub bound_type: Option<TableType>,
    pub aborted: bool,
    pub abort_reason: Option<String>,
    pub read_txn: Arc<ReadTxn<P>>,
    /// Snapshot of MEMO entries captured at BEGIN READ ONLY for strict snapshot isolation.
    pub memo_snapshot: Option<Arc<BTreeMap<String, StoredRecord<P>>>>,
    /// Held SYNC pessimistic leases.
    pub sync_leases: Vec<LockLease<P>>,
    /// Staged per-table row mutations for RYOW and atomic commit.
    pub staged: BTreeMap<TableId, TableWriteOverlay>,
    /// Savepoint stack.
    pub savepoints: Vec<SavepointFrame>,
    /// Monotonic counter for deriving distinct Yjs client IDs on recreate if needed.
    pub doc_op_seq: u64,
}

impl<P: PeerId> ActiveTxn<P> {
    pub fn new(store: &KvStore<P>, mode: TxnMode) -> SqlResult<Self> {
        let read_txn = store.begin_read()?;
        let memo_snapshot = if mode == TxnMode::ReadOnly {
            let filter = KeyPrefixFilter::parse("memo:")?;
            let recs = read_txn.scan_live_prefix(&filter)?;
            let mut map = BTreeMap::new();
            for r in recs {
                map.insert(r.key.as_str().to_string(), r);
            }
            Some(Arc::new(map))
        } else {
            None
        };
        Ok(Self {
            mode,
            bound_type: None,
            aborted: false,
            abort_reason: None,
            read_txn: Arc::new(read_txn),
            memo_snapshot,
            sync_leases: Vec::new(),
            staged: BTreeMap::new(),
            savepoints: Vec::new(),
            doc_op_seq: 0,
        })
    }

    pub fn ensure_not_aborted(&self) -> SqlResult<()> {
        if self.aborted {
            return Err(SqlError::TxnAborted(
                self.abort_reason
                    .clone()
                    .unwrap_or_else(|| "previous error aborted transaction".into()),
            ));
        }
        Ok(())
    }

    /// Enforce single-TableType binding for ReadWrite transactions and reject writes in ReadOnly.
    pub fn check_and_bind_table(
        &mut self,
        table: &TableSchema,
        is_write: bool,
    ) -> SqlResult<()> {
        self.ensure_not_aborted()?;
        if self.mode == TxnMode::ReadOnly {
            if is_write {
                return Err(SqlError::TxnModeMismatch(format!(
                    "cannot execute write on {} table '{}' inside a READ ONLY transaction",
                    table.table_type, table.name
                )));
            }
            return Ok(());
        }
        match self.bound_type {
            None => {
                self.bound_type = Some(table.table_type);
                Ok(())
            }
            Some(expected) if expected == table.table_type => Ok(()),
            Some(expected) => {
                let err = SqlError::TxnTableTypeMismatch {
                    expected: expected.as_str().to_string(),
                    found: table.table_type.as_str().to_string(),
                    table: table.name.clone(),
                };
                self.aborted = true;
                self.abort_reason = Some(err.to_string());
                Err(err)
            }
        }
    }

    /// Check if we already hold a SYNC lease covering the given prefix.
    pub fn has_covering_lease(&self, prefix: &KeyPrefixFilter) -> bool {
        self.sync_leases
            .iter()
            .any(|l| prefix.as_str().starts_with(l.proposal.prefix.as_str()))
    }
}

/// Read-only view combining a ReadTxn (plus optional MEMO snapshot and RYOW write overlay).
pub struct RowReader<'a, P: PeerId> {
    pub read_txn: &'a ReadTxn<P>,
    pub memo_snapshot: Option<&'a BTreeMap<String, StoredRecord<P>>>,
    pub overlay: Option<&'a TableWriteOverlay>,
}

impl<'a, P: PeerId> RowReader<'a, P> {
    fn get_record(&self, key: &Key) -> SqlResult<Option<StoredRecord<P>>> {
        if key.is_memory_only() {
            if let Some(snap) = self.memo_snapshot {
                return Ok(snap.get(key.as_str()).cloned());
            }
        }
        Ok(self.read_txn.get(key)?)
    }

    fn scan_prefix_records(&self, filter: &KeyPrefixFilter) -> SqlResult<Vec<StoredRecord<P>>> {
        if filter.prefix().is_memory_only() {
            if let Some(snap) = self.memo_snapshot {
                return Ok(snap
                    .range(filter.as_str().to_string()..)
                    .take_while(|(k, _)| k.starts_with(filter.as_str()))
                    .map(|(_, v)| v.clone())
                    .collect());
            }
        }
        Ok(self.read_txn.scan_prefix(filter)?)
    }

    /// Point lookup of a single row by pk_ord (applying RYOW overlay if present).
    pub fn get_row(
        &self,
        schema: &TableSchema,
        pk_ord: &str,
        decode_docs_json: bool,
    ) -> SqlResult<Option<MaterializedRow>> {
        if let Some(ov) = self.overlay {
            if let Some(op) = ov.rows.get(pk_ord) {
                return match op {
                    StagedRowOp::Delete => Ok(None),
                    StagedRowOp::Upsert {
                        full_cols,
                        unknown_cols,
                        doc_full,
                        ..
                    } => Ok(Some(MaterializedRow {
                        pk_ord: pk_ord.to_string(),
                        cols: full_cols.clone(),
                        unknown_cols: unknown_cols.clone(),
                        raw_doc_bytes: doc_full.clone(),
                    })),
                };
            }
        }

        match schema.table_type {
            TableType::Sync | TableType::Locl | TableType::Memo => {
                let key = encode_row_key(schema.table_type, schema.tid, pk_ord)?;
                let Some(rec) = self.get_record(&key)? else {
                    return Ok(None);
                };
                let Some(bytes) = extract_scalar_live(&rec) else {
                    return Ok(None);
                };
                self.materialize_packed_row(schema, pk_ord, bytes).map(Some)
            }
            TableType::Docs => {
                let key = encode_row_key(TableType::Docs, schema.tid, pk_ord)?;
                let Some(rec) = self.get_record(&key)? else {
                    return Ok(None);
                };
                let Some(doc_bytes) = rec.value.as_doc() else {
                    return Ok(None);
                };
                self.materialize_docs_row(schema, pk_ord, doc_bytes, decode_docs_json)
                    .map(Some)
            }
            TableType::Crdt => {
                let prefix = crate::codec::crdt_row_prefix(schema.tid, pk_ord);
                let recs = self.scan_prefix_records(&prefix)?;
                self.materialize_crdt_row_from_records(schema, pk_ord, &recs)
            }
        }
    }

    /// Scan all live rows of a table (optionally bounded by pk_ord range or exact key set).
    pub fn scan_rows(
        &self,
        schema: &TableSchema,
        pk_filter: Option<&PkScanSpec>,
        decode_docs_json: bool,
    ) -> SqlResult<Vec<MaterializedRow>> {
        if let Some(PkScanSpec::ExactKeys(keys)) = pk_filter {
            let mut out = Vec::with_capacity(keys.len());
            for pk_ord in keys {
                if let Some(row) = self.get_row(schema, pk_ord, decode_docs_json)? {
                    out.push(row);
                }
            }
            return Ok(out);
        }

        let mut rows_by_pk: BTreeMap<String, MaterializedRow> = BTreeMap::new();
        let prefix = table_row_prefix(schema.table_type, schema.tid);
        let records = self.scan_prefix_records(&prefix)?;

        match schema.table_type {
            TableType::Sync | TableType::Locl | TableType::Memo => {
                for rec in records {
                    let Some(bytes) = extract_scalar_live(&rec) else {
                        continue;
                    };
                    let Some(pk_ord) = parse_row_key_pk_ord(&rec.key, schema.tid) else {
                        continue;
                    };
                    if !matches_pk_spec(pk_ord, pk_filter) {
                        continue;
                    }
                    let row = self.materialize_packed_row(schema, pk_ord, bytes)?;
                    rows_by_pk.insert(pk_ord.to_string(), row);
                }
            }
            TableType::Docs => {
                for rec in records {
                    let Some(doc_bytes) = rec.value.as_doc() else {
                        continue;
                    };
                    let Some(pk_ord) = parse_row_key_pk_ord(&rec.key, schema.tid) else {
                        continue;
                    };
                    if !matches_pk_spec(pk_ord, pk_filter) {
                        continue;
                    }
                    let row =
                        self.materialize_docs_row(schema, pk_ord, doc_bytes, decode_docs_json)?;
                    rows_by_pk.insert(pk_ord.to_string(), row);
                }
            }
            TableType::Crdt => {
                let mut grouped: BTreeMap<String, Vec<StoredRecord<P>>> = BTreeMap::new();
                for rec in records {
                    let Some((pk_ord, _cid)) = parse_crdt_key(&rec.key, schema.tid) else {
                        continue;
                    };
                    if !matches_pk_spec(pk_ord, pk_filter) {
                        continue;
                    }
                    grouped.entry(pk_ord.to_string()).or_default().push(rec);
                }
                for (pk_ord, recs) in grouped {
                    if let Some(row) =
                        self.materialize_crdt_row_from_records(schema, &pk_ord, &recs)?
                    {
                        rows_by_pk.insert(pk_ord, row);
                    }
                }
            }
        }

        if let Some(ov) = self.overlay {
            for (pk_ord, op) in &ov.rows {
                if !matches_pk_spec(pk_ord, pk_filter) {
                    continue;
                }
                match op {
                    StagedRowOp::Delete => {
                        rows_by_pk.remove(pk_ord);
                    }
                    StagedRowOp::Upsert {
                        full_cols,
                        unknown_cols,
                        doc_full,
                        ..
                    } => {
                        rows_by_pk.insert(
                            pk_ord.clone(),
                            MaterializedRow {
                                pk_ord: pk_ord.clone(),
                                cols: full_cols.clone(),
                                unknown_cols: unknown_cols.clone(),
                                raw_doc_bytes: doc_full.clone(),
                            },
                        );
                    }
                }
            }
        }

        Ok(rows_by_pk.into_values().collect())
    }

    fn materialize_packed_row(
        &self,
        schema: &TableSchema,
        pk_ord: &str,
        bytes: &[u8],
    ) -> SqlResult<MaterializedRow> {
        let mut cols = decode_pk_map(schema, pk_ord)?;
        let decoded = decode_row_payload(bytes)?;
        let mut stored_map: HashMap<ColumnId, SqlValue> = decoded.into_iter().collect();
        for col in &schema.columns {
            if col.is_pk {
                stored_map.remove(&col.cid);
                continue;
            }
            if let Some(v) = stored_map.remove(&col.cid) {
                validate_decoded_col_value(&schema.name, &col.name, col.cid, col.sql_type, &v)?;
                cols.insert(col.cid, v);
            } else {
                cols.insert(col.cid, schema.eval_default(col)?);
            }
        }
        let mut unknown_cols = BTreeMap::new();
        for (cid, val) in stored_map {
            if !schema.dropped_cids.contains(&cid) {
                unknown_cols.insert(cid, val);
            }
        }
        Ok(MaterializedRow {
            pk_ord: pk_ord.to_string(),
            cols,
            unknown_cols,
            raw_doc_bytes: None,
        })
    }

    fn materialize_docs_row(
        &self,
        schema: &TableSchema,
        pk_ord: &str,
        doc_bytes: &[u8],
        decode_docs_json: bool,
    ) -> SqlResult<MaterializedRow> {
        let mut cols = decode_pk_map(schema, pk_ord)?;
        if let Some(json_col) = schema.docs_json_column() {
            if decode_docs_json {
                let jv = yjs_doc_to_json(doc_bytes)?;
                let val = if jv.is_null() {
                    SqlValue::Null
                } else {
                    SqlValue::Json(jv.to_string())
                };
                cols.insert(json_col.cid, val);
            } else {
                cols.insert(json_col.cid, SqlValue::Null);
            }
        }
        Ok(MaterializedRow {
            pk_ord: pk_ord.to_string(),
            cols,
            unknown_cols: BTreeMap::new(),
            raw_doc_bytes: Some(doc_bytes.to_vec()),
        })
    }

    fn materialize_crdt_row_from_records(
        &self,
        schema: &TableSchema,
        pk_ord: &str,
        recs: &[StoredRecord<P>],
    ) -> SqlResult<Option<MaterializedRow>> {
        let mut presence_live: Option<HlcTimestamp> = None;
        let mut col_recs: HashMap<ColumnId, &StoredRecord<P>> = HashMap::new();

        for rec in recs {
            let Some((_, cid)) = parse_crdt_key(&rec.key, schema.tid) else {
                continue;
            };
            if cid == ROW_PRESENCE_CID {
                if !rec.value.is_tombstone() && extract_crdt_live_bytes(rec).is_some() {
                    presence_live = Some(rec.meta.hlc);
                } else {
                    return Ok(None);
                }
            } else {
                col_recs.insert(cid, rec);
            }
        }

        if presence_live.is_none() {
            return Ok(None);
        }

        let mut cols = decode_pk_map(schema, pk_ord)?;
        for col in &schema.columns {
            if col.is_pk {
                continue;
            }
            if let Some(rec) = col_recs.get(&col.cid) {
                if let Some(bytes) = extract_crdt_live_bytes(rec) {
                    let val = decode_col_value(bytes)?;
                    validate_decoded_col_value(&schema.name, &col.name, col.cid, col.sql_type, &val)?;
                    cols.insert(col.cid, val);
                } else {
                    cols.insert(col.cid, SqlValue::Null);
                }
            } else {
                cols.insert(col.cid, schema.eval_default(col)?);
            }
        }

        Ok(Some(MaterializedRow {
            pk_ord: pk_ord.to_string(),
            cols,
            unknown_cols: BTreeMap::new(),
            raw_doc_bytes: None,
        }))
    }
}

/// Primary-key scan specification derived from pushed-down predicates or secondary index lookups.
#[derive(Debug, Clone)]
pub enum PkScanSpec {
    ExactKeys(Vec<String>),
    Range {
        min: Option<(String, bool)>,
        max: Option<(String, bool)>,
    },
    Prefix(String),
}

fn matches_pk_spec(pk_ord: &str, spec: Option<&PkScanSpec>) -> bool {
    let Some(spec) = spec else {
        return true;
    };
    match spec {
        PkScanSpec::ExactKeys(keys) => keys.iter().any(|k| k == pk_ord),
        PkScanSpec::Prefix(pref) => pk_ord.starts_with(pref.as_str()),
        PkScanSpec::Range { min, max } => {
            if let Some((lo, inc)) = min {
                if *inc {
                    if pk_ord < lo.as_str() {
                        return false;
                    }
                } else if pk_ord <= lo.as_str() {
                    return false;
                }
            }
            if let Some((hi, inc)) = max {
                if *inc {
                    if pk_ord > hi.as_str() {
                        return false;
                    }
                } else if pk_ord >= hi.as_str() {
                    return false;
                }
            }
            true
        }
    }
}

fn validate_decoded_col_value(
    table_name: &str,
    col_name: &str,
    cid: ColumnId,
    expected: SqlType,
    val: &SqlValue,
) -> SqlResult<()> {
    if !val.matches_sql_type(expected) {
        return Err(SqlError::SqlCodec(format!(
            "column type mismatch on '{table_name}.{col_name}' (cid={cid:08x}): expected {expected:?}, decoded {val:?}"
        )));
    }
    Ok(())
}

fn build_packed_payload_cols(
    schema: &TableSchema,
    full_cols: &BTreeMap<ColumnId, SqlValue>,
    unknown_cols: &BTreeMap<ColumnId, SqlValue>,
) -> Vec<(ColumnId, SqlValue)> {
    let mut payload_cols: Vec<(ColumnId, SqlValue)> = full_cols
        .iter()
        .filter(|(cid, _)| !schema.pk_columns.contains(cid))
        .map(|(&cid, v)| (cid, v.clone()))
        .collect();
    for (&cid, val) in unknown_cols {
        if !full_cols.contains_key(&cid)
            && !schema.pk_columns.contains(&cid)
            && !schema.dropped_cids.contains(&cid)
        {
            payload_cols.push((cid, val.clone()));
        }
    }
    payload_cols
}

fn decode_pk_map(schema: &TableSchema, pk_ord: &str) -> SqlResult<BTreeMap<ColumnId, SqlValue>> {
    let pk_types = schema.pk_types();
    let pk_vals = decode_composite_ord(pk_ord, &pk_types)?;
    let mut map = BTreeMap::new();
    for (&cid, val) in schema.pk_columns.iter().zip(pk_vals.into_iter()) {
        map.insert(cid, val);
    }
    Ok(map)
}

fn extract_scalar_live<P: PeerId>(rec: &StoredRecord<P>) -> Option<&[u8]> {
    match &rec.value {
        RecordValue::Scalar(ValueOrTombstone::Value(v)) => Some(v.as_slice()),
        _ => None,
    }
}

/// Extract the deterministic winning live bytes from a CRDT record (LWW or MV-Register).
pub fn extract_crdt_live_bytes<P: PeerId>(rec: &StoredRecord<P>) -> Option<&[u8]> {
    match &rec.value {
        RecordValue::Scalar(ValueOrTombstone::Value(v)) => Some(v.as_slice()),
        RecordValue::Scalar(ValueOrTombstone::Tombstone) => None,
        RecordValue::MvRegister(mv) => {
            let best = mv
                .siblings
                .iter()
                .filter(|s| !s.value.is_tombstone())
                .max_by(|a, b| {
                    a.hlc
                        .cmp(&b.hlc)
                        .then_with(|| {
                            a.author_id
                                .as_canonical_bytes()
                                .cmp(b.author_id.as_canonical_bytes())
                        })
                        .then_with(|| a.version.cmp(&b.version))
                })?;
            best.value.as_value()
        }
        _ => None,
    }
}

/// Extract all concurrent MV-Register sibling SqlValues for a CRDT column.
pub fn extract_crdt_mv_siblings<P: PeerId>(rec: &StoredRecord<P>) -> SqlResult<Vec<SqlValue>> {
    match &rec.value {
        RecordValue::MvRegister(mv) => {
            let mut out = Vec::new();
            for s in &mv.siblings {
                if let Some(b) = s.value.as_value() {
                    out.push(decode_col_value(b)?);
                }
            }
            Ok(out)
        }
        RecordValue::Scalar(ValueOrTombstone::Value(b)) => Ok(vec![decode_col_value(b)?]),
        _ => Ok(Vec::new()),
    }
}

/// Compute index value encoding for a row and IndexDef.
pub fn encode_row_index_val(idx: &IndexDef, cols: &BTreeMap<ColumnId, SqlValue>) -> String {
    let vals: Vec<SqlValue> = idx
        .column_ids
        .iter()
        .map(|cid| cols.get(cid).cloned().unwrap_or(SqlValue::Null))
        .collect();
    encode_composite_ord(&vals)
}

/// Stage a row insert into an ActiveTxn's overlay.
pub fn stage_insert<P: PeerId>(
    peer: &P,
    schema: &TableSchema,
    txn: &mut ActiveTxn<P>,
    pk_ord: String,
    full_cols: BTreeMap<ColumnId, SqlValue>,
) -> SqlResult<()> {
    let was_deleted_in_txn = txn
        .staged
        .get(&schema.tid)
        .and_then(|ov| ov.rows.get(&pk_ord))
        .is_some_and(|op| matches!(op, StagedRowOp::Delete));

    let op = match schema.table_type {
        TableType::Docs => {
            let json_col = schema
                .docs_json_column()
                .ok_or_else(|| SqlError::InvalidDdl("DOCS table missing JSON column".into()))?;
            let json_val = match full_cols.get(&json_col.cid) {
                Some(SqlValue::Json(s)) | Some(SqlValue::Text(s)) => validate_json_str(s)?,
                Some(SqlValue::Null) | None => {
                    if !json_col.nullable {
                        return Err(SqlError::ConstraintViolation(format!(
                            "column '{}' cannot be NULL",
                            json_col.name
                        )));
                    }
                    JsonValue::Null
                }
                other => {
                    return Err(SqlError::TypeError(format!(
                        "DOCS column '{}' expects JSON, got {other:?}",
                        json_col.name
                    )));
                }
            };
            txn.doc_op_seq = txn.doc_op_seq.wrapping_add(1);
            let client_id = peer_to_yjs_client_id(peer, txn.doc_op_seq);
            let doc_bytes = json_to_new_yjs_doc(&json_val, client_id)?;
            StagedRowOp::Upsert {
                full_cols,
                unknown_cols: BTreeMap::new(),
                dirty_cids: vec![json_col.cid],
                is_insert: true,
                doc_deltas: vec![doc_bytes.clone()],
                doc_full: Some(doc_bytes),
                doc_recreated: was_deleted_in_txn,
            }
        }
        TableType::Crdt => {
            let dirty_cids: Vec<ColumnId> = schema
                .columns
                .iter()
                .filter(|c| !c.is_pk)
                .map(|c| c.cid)
                .collect();
            StagedRowOp::Upsert {
                full_cols,
                unknown_cols: BTreeMap::new(),
                dirty_cids,
                is_insert: true,
                doc_deltas: Vec::new(),
                doc_full: None,
                doc_recreated: false,
            }
        }
        TableType::Sync | TableType::Locl | TableType::Memo => {
            let empty_unknown = BTreeMap::new();
            let payload_cols = build_packed_payload_cols(schema, &full_cols, &empty_unknown);
            let _ = encode_row_payload(&payload_cols)?;
            StagedRowOp::Upsert {
                full_cols,
                unknown_cols: empty_unknown,
                dirty_cids: Vec::new(),
                is_insert: true,
                doc_deltas: Vec::new(),
                doc_full: None,
                doc_recreated: false,
            }
        }
    };

    txn.staged
        .entry(schema.tid)
        .or_default()
        .rows
        .insert(pk_ord, op);
    Ok(())
}

/// Stage a row insert preserving unknown future-schema columns (used when UPDATE mutates a PK).
pub fn stage_insert_with_unknown<P: PeerId>(
    peer: &P,
    schema: &TableSchema,
    txn: &mut ActiveTxn<P>,
    pk_ord: String,
    full_cols: BTreeMap<ColumnId, SqlValue>,
    unknown_cols: BTreeMap<ColumnId, SqlValue>,
) -> SqlResult<()> {
    if unknown_cols.is_empty()
        || !matches!(schema.table_type, TableType::Sync | TableType::Locl | TableType::Memo)
    {
        return stage_insert(peer, schema, txn, pk_ord, full_cols);
    }
    let payload_cols = build_packed_payload_cols(schema, &full_cols, &unknown_cols);
    let _ = encode_row_payload(&payload_cols)?;
    let op = StagedRowOp::Upsert {
        full_cols,
        unknown_cols,
        dirty_cids: Vec::new(),
        is_insert: true,
        doc_deltas: Vec::new(),
        doc_full: None,
        doc_recreated: false,
    };
    txn.staged
        .entry(schema.tid)
        .or_default()
        .rows
        .insert(pk_ord, op);
    Ok(())
}

/// Stage a row update into an ActiveTxn's overlay.
pub fn stage_update<P: PeerId>(
    peer: &P,
    schema: &TableSchema,
    txn: &mut ActiveTxn<P>,
    pk_ord: String,
    existing: &MaterializedRow,
    new_cols: BTreeMap<ColumnId, SqlValue>,
    modified_cids: &[ColumnId],
) -> SqlResult<()> {
    let prev_staged = txn
        .staged
        .get(&schema.tid)
        .and_then(|ov| ov.rows.get(&pk_ord))
        .cloned();

    let op = match schema.table_type {
        TableType::Docs => {
            let json_col = schema
                .docs_json_column()
                .ok_or_else(|| SqlError::InvalidDdl("DOCS table missing JSON column".into()))?;
            let json_val = match new_cols.get(&json_col.cid) {
                Some(SqlValue::Json(s)) | Some(SqlValue::Text(s)) => validate_json_str(s)?,
                Some(SqlValue::Null) | None => {
                    if !json_col.nullable {
                        return Err(SqlError::ConstraintViolation(format!(
                            "column '{}' cannot be NULL",
                            json_col.name
                        )));
                    }
                    JsonValue::Null
                }
                other => {
                    return Err(SqlError::TypeError(format!(
                        "DOCS column '{}' expects JSON, got {other:?}",
                        json_col.name
                    )));
                }
            };
            let base_bytes = existing.raw_doc_bytes.as_deref();
            let client_id = peer_to_yjs_client_id(peer, 0);
            let (delta, full) = diff_json_to_yjs_update(base_bytes, &json_val, client_id)?;
            let (mut deltas, doc_recreated) = match prev_staged {
                Some(StagedRowOp::Upsert {
                    doc_deltas,
                    doc_recreated,
                    ..
                }) => (doc_deltas, doc_recreated),
                Some(StagedRowOp::Delete) => (Vec::new(), true),
                None => (Vec::new(), false),
            };
            deltas.push(delta);
            StagedRowOp::Upsert {
                full_cols: new_cols,
                unknown_cols: BTreeMap::new(),
                dirty_cids: vec![json_col.cid],
                is_insert: false,
                doc_deltas: deltas,
                doc_full: Some(full),
                doc_recreated,
            }
        }
        TableType::Crdt => {
            let (mut dirty, is_insert) = match prev_staged {
                Some(StagedRowOp::Upsert {
                    dirty_cids,
                    is_insert,
                    ..
                }) => (dirty_cids, is_insert),
                _ => (Vec::new(), false),
            };
            for &cid in modified_cids {
                if !schema.pk_columns.contains(&cid) && !dirty.contains(&cid) {
                    dirty.push(cid);
                }
            }
            StagedRowOp::Upsert {
                full_cols: new_cols,
                unknown_cols: BTreeMap::new(),
                dirty_cids: dirty,
                is_insert,
                doc_deltas: Vec::new(),
                doc_full: None,
                doc_recreated: false,
            }
        }
        TableType::Sync | TableType::Locl | TableType::Memo => {
            let preserved_unknown = existing.unknown_cols.clone();
            let payload_cols = build_packed_payload_cols(schema, &new_cols, &preserved_unknown);
            let _ = encode_row_payload(&payload_cols)?;
            StagedRowOp::Upsert {
                full_cols: new_cols,
                unknown_cols: preserved_unknown,
                dirty_cids: Vec::new(),
                is_insert: false,
                doc_deltas: Vec::new(),
                doc_full: None,
                doc_recreated: false,
            }
        }
    };

    txn.staged
        .entry(schema.tid)
        .or_default()
        .rows
        .insert(pk_ord, op);
    Ok(())
}

/// Stage a row deletion into an ActiveTxn's overlay.
pub fn stage_delete<P: PeerId>(
    schema: &TableSchema,
    txn: &mut ActiveTxn<P>,
    pk_ord: String,
) {
    txn.staged
        .entry(schema.tid)
        .or_default()
        .rows
        .insert(pk_ord, StagedRowOp::Delete);
}

/// Commit all staged writes in an ActiveTxn atomically to KvStore / SyncCoordinator.
pub async fn commit_active_txn<P: PeerId>(
    store: &KvStore<P>,
    sync_coord: &Arc<dyn SyncCoordinator<P>>,
    catalog: &CatalogSnapshot,
    txn: ActiveTxn<P>,
) -> SqlResult<()> {
    txn.ensure_not_aborted()?;
    if txn.mode == TxnMode::ReadOnly || txn.staged.is_empty() {
        for lease in &txn.sync_leases {
            sync_coord.release_lock(lease).await;
        }
        return Ok(());
    }

    let bound_type = txn.bound_type.unwrap_or(TableType::Sync);

    match bound_type {
        TableType::Sync => commit_sync_txn(store, sync_coord, catalog, txn).await,
        TableType::Crdt | TableType::Docs | TableType::Locl | TableType::Memo => {
            commit_optimistic_txn(store, catalog, bound_type, txn).await
        }
    }
}

async fn commit_sync_txn<P: PeerId>(
    store: &KvStore<P>,
    sync_coord: &Arc<dyn SyncCoordinator<P>>,
    catalog: &CatalogSnapshot,
    txn: ActiveTxn<P>,
) -> SqlResult<()> {
    let mut lease_ops: Vec<(LockLease<P>, Vec<(Key, Option<Vec<u8>>)>)> = txn
        .sync_leases
        .into_iter()
        .map(|l| (l, Vec::new()))
        .collect();

    let mut index_ops: Vec<(Key, Option<Vec<u8>>)> = Vec::new();
    let base_reader = RowReader {
        read_txn: &txn.read_txn,
        memo_snapshot: None,
        overlay: None,
    };

    for (tid, overlay) in &txn.staged {
        let schema = catalog
            .tables_by_tid
            .get(tid)
            .ok_or_else(|| SqlError::TableNotFound(format!("tid={tid:08x}")))?;
        let indexes = catalog.get_indexes(*tid);

        for (pk_ord, op) in &overlay.rows {
            let key = encode_row_key(TableType::Sync, *tid, pk_ord)?;
            let kv_val = match op {
                StagedRowOp::Delete => None,
                StagedRowOp::Upsert {
                    full_cols,
                    unknown_cols,
                    ..
                } => {
                    let payload_cols = build_packed_payload_cols(schema, full_cols, unknown_cols);
                    Some(encode_row_payload(&payload_cols)?)
                }
            };

            let slot = lease_ops
                .iter_mut()
                .find(|(l, _)| l.proposal.prefix.matches(&key));
            if let Some((_, ops)) = slot {
                ops.push((key, kv_val));
            } else {
                for (l, _) in &lease_ops {
                    sync_coord.release_lock(l).await;
                }
                return Err(SqlError::TxnModeMismatch(format!(
                    "missing pessimistic lock covering key '{}'",
                    key
                )));
            }

            if !indexes.is_empty() {
                let old_row = base_reader.get_row(schema, pk_ord, false)?;
                for idx in indexes {
                    if let Some(ref old) = old_row {
                        let old_val_ord = encode_row_index_val(idx, &old.cols);
                        index_ops.push((
                            encode_index_key(*tid, idx.idx_id, &old_val_ord, pk_ord)?,
                            None,
                        ));
                    }
                    if let StagedRowOp::Upsert { full_cols, .. } = op {
                        let new_val_ord = encode_row_index_val(idx, full_cols);
                        index_ops.push((
                            encode_index_key(*tid, idx.idx_id, &new_val_ord, pk_ord)?,
                            Some(Vec::new()),
                        ));
                    }
                }
            }
        }
    }

    let total_ops: usize = lease_ops.iter().map(|(_, o)| o.len()).sum();
    let total_bytes: usize = lease_ops
        .iter()
        .flat_map(|(_, o)| o.iter())
        .map(|(k, v)| k.as_bytes().len() + v.as_ref().map_or(0, |b| b.len()))
        .sum();
    if total_ops > store.config().max_txn_ops {
        for (l, _) in &lease_ops {
            sync_coord.release_lock(l).await;
        }
        return Err(SqlError::LimitExceeded {
            kind: "txn_ops",
            actual: total_ops,
            limit: store.config().max_txn_ops,
        });
    }
    if total_bytes > store.config().max_txn_bytes {
        for (l, _) in &lease_ops {
            sync_coord.release_lock(l).await;
        }
        return Err(SqlError::LimitExceeded {
            kind: "txn_bytes",
            actual: total_bytes,
            limit: store.config().max_txn_bytes,
        });
    }

    let mut remaining_leases: Vec<LockLease<P>> = Vec::new();
    let mut commit_err: Option<SqlError> = None;

    for (lease, ops) in lease_ops {
        if commit_err.is_some() {
            remaining_leases.push(lease);
            continue;
        }
        if ops.is_empty() {
            sync_coord.release_lock(&lease).await;
            continue;
        }
        let mut ptxn = match store.begin_pessimistic(
            lease.proposal.lock_id,
            lease.proposal.prefix.clone(),
            lease.proposal.fencing_token,
        ) {
            Ok(t) => t,
            Err(e) => {
                sync_coord.release_lock(&lease).await;
                commit_err = Some(SqlError::from(e));
                continue;
            }
        };
        let mut build_err = None;
        for (key, val) in ops {
            let r = match val {
                Some(bytes) => ptxn.set(key, bytes),
                None => ptxn.delete(key),
            };
            if let Err(e) = r {
                build_err = Some(SqlError::from(e));
                break;
            }
        }
        if let Some(e) = build_err {
            sync_coord.release_lock(&lease).await;
            commit_err = Some(e);
            continue;
        }
        if let Err(e) = sync_coord.commit_pessimistic(lease, ptxn).await {
            commit_err = Some(SqlError::from(e));
        }
    }

    for lease in remaining_leases {
        sync_coord.release_lock(&lease).await;
    }

    if let Some(e) = commit_err {
        return Err(e);
    }

    if !index_ops.is_empty() {
        let mut idx_txn = store.begin_optimistic();
        for (k, v) in index_ops {
            match v {
                Some(bytes) => {
                    idx_txn.put_local(k, bytes)?;
                }
                None => {
                    idx_txn.delete_local(k)?;
                }
            }
        }
        idx_txn.commit().await?;
    }

    Ok(())
}

async fn commit_optimistic_txn<P: PeerId>(
    store: &KvStore<P>,
    catalog: &CatalogSnapshot,
    table_type: TableType,
    txn: ActiveTxn<P>,
) -> SqlResult<()> {
    let mut opt: OptimisticTxn<P> = store.begin_optimistic();
    let base_reader = RowReader {
        read_txn: &txn.read_txn,
        memo_snapshot: None,
        overlay: None,
    };

    for (tid, overlay) in &txn.staged {
        let schema = catalog
            .tables_by_tid
            .get(tid)
            .ok_or_else(|| SqlError::TableNotFound(format!("tid={tid:08x}")))?;
        let indexes = catalog.get_indexes(*tid);

        for (pk_ord, op) in &overlay.rows {
            if !indexes.is_empty() {
                let old_row = base_reader.get_row(schema, pk_ord, false)?;
                for idx in indexes {
                    if let Some(ref old) = old_row {
                        let old_val_ord = encode_row_index_val(idx, &old.cols);
                        opt.delete_local(encode_index_key(*tid, idx.idx_id, &old_val_ord, pk_ord)?)?;
                    }
                    if let StagedRowOp::Upsert { full_cols, .. } = op {
                        let new_val_ord = encode_row_index_val(idx, full_cols);
                        opt.put_local(
                            encode_index_key(*tid, idx.idx_id, &new_val_ord, pk_ord)?,
                            Vec::new(),
                        )?;
                    }
                }
            }

            match table_type {
                TableType::Crdt => {
                    let policy = schema.crdt_policy_or_default();
                    let presence_key = encode_crdt_presence_key(*tid, pk_ord)?;
                    match op {
                        StagedRowOp::Delete => {
                            write_crdt_delete(&mut opt, policy, presence_key)?;
                            for col in &schema.columns {
                                if !col.is_pk {
                                    let ck = encode_crdt_col_key(*tid, pk_ord, col.cid)?;
                                    write_crdt_delete(&mut opt, policy, ck)?;
                                }
                            }
                        }
                        StagedRowOp::Upsert {
                            full_cols,
                            dirty_cids,
                            is_insert,
                            ..
                        } => {
                            if *is_insert {
                                write_crdt_put(
                                    &mut opt,
                                    policy,
                                    presence_key,
                                    ROW_PRESENCE_VALUE.to_vec(),
                                )?;
                                for col in &schema.columns {
                                    if !col.is_pk {
                                        let val = full_cols
                                            .get(&col.cid)
                                            .cloned()
                                            .unwrap_or(SqlValue::Null);
                                        let ck = encode_crdt_col_key(*tid, pk_ord, col.cid)?;
                                        write_crdt_put(&mut opt, policy, ck, encode_col_value(&val)?)?;
                                    }
                                }
                            } else {
                                for &cid in dirty_cids {
                                    let val = full_cols
                                        .get(&cid)
                                        .cloned()
                                        .unwrap_or(SqlValue::Null);
                                    let ck = encode_crdt_col_key(*tid, pk_ord, cid)?;
                                    write_crdt_put(&mut opt, policy, ck, encode_col_value(&val)?)?;
                                }
                            }
                        }
                    }
                }
                TableType::Docs => {
                    let key = encode_row_key(TableType::Docs, *tid, pk_ord)?;
                    match op {
                        StagedRowOp::Delete => {
                            opt.delete_doc(key)?;
                        }
                        StagedRowOp::Upsert {
                            doc_deltas,
                            doc_recreated,
                            ..
                        } => {
                            if *doc_recreated {
                                opt.delete_doc(key.clone())?;
                            }
                            for delta in doc_deltas {
                                opt.apply_doc_update(key.clone(), delta.clone())?;
                            }
                        }
                    }
                }
                TableType::Locl => {
                    let key = encode_row_key(TableType::Locl, *tid, pk_ord)?;
                    match op {
                        StagedRowOp::Delete => {
                            opt.delete_local(key)?;
                        }
                        StagedRowOp::Upsert {
                            full_cols,
                            unknown_cols,
                            ..
                        } => {
                            let payload_cols =
                                build_packed_payload_cols(schema, full_cols, unknown_cols);
                            opt.put_local(key, encode_row_payload(&payload_cols)?)?;
                        }
                    }
                }
                TableType::Memo => {
                    let key = encode_row_key(TableType::Memo, *tid, pk_ord)?;
                    match op {
                        StagedRowOp::Delete => {
                            opt.delete_memo(key)?;
                        }
                        StagedRowOp::Upsert {
                            full_cols,
                            unknown_cols,
                            ..
                        } => {
                            let payload_cols =
                                build_packed_payload_cols(schema, full_cols, unknown_cols);
                            opt.put_memo(key, encode_row_payload(&payload_cols)?)?;
                        }
                    }
                }
                TableType::Sync => unreachable!(),
            }
        }
    }

    opt.commit().await?;
    Ok(())
}

fn write_crdt_put<P: PeerId>(
    opt: &mut OptimisticTxn<P>,
    policy: CrdtPolicy,
    key: Key,
    val: Vec<u8>,
) -> SqlResult<()> {
    match policy {
        CrdtPolicy::Lww => {
            opt.put_crdt_lww(key, val)?;
        }
        CrdtPolicy::MvRegister => {
            opt.put_crdt_mv(key, ValueOrTombstone::Value(val))?;
        }
    }
    Ok(())
}

fn write_crdt_delete<P: PeerId>(
    opt: &mut OptimisticTxn<P>,
    policy: CrdtPolicy,
    key: Key,
) -> SqlResult<()> {
    match policy {
        CrdtPolicy::Lww => {
            opt.delete_crdt_lww(key)?;
        }
        CrdtPolicy::MvRegister => {
            opt.put_crdt_mv(key, ValueOrTombstone::Tombstone)?;
        }
    }
    Ok(())
}

/// Acquire a SYNC lock on the exact row prefix (or table-wide prefix) for an active transaction.
pub async fn ensure_sync_lock<P: PeerId>(
    sync_coord: &Arc<dyn SyncCoordinator<P>>,
    local_locks: &Arc<LocalSessionLocks>,
    session_id: u64,
    txn: &mut ActiveTxn<P>,
    prefix: KeyPrefixFilter,
    ttl: Duration,
) -> SqlResult<()> {
    if txn.has_covering_lease(&prefix) {
        return Ok(());
    }
    let now_ms = sync_coord.now_ms();
    let ttl_ms = ttl.as_millis().max(1) as u64;
    local_locks.try_acquire(session_id, &prefix, now_ms, now_ms.saturating_add(ttl_ms))?;
    match sync_coord.acquire_lock(prefix.clone(), ttl).await {
        Ok(lease) => {
            txn.sync_leases.push(lease);
            Ok(())
        }
        Err(e) => {
            if txn.sync_leases.is_empty() {
                local_locks.release_session(session_id);
            }
            Err(SqlError::from(e))
        }
    }
}

/// Helper to build a single-row SYNC lock prefix or table-wide SYNC lock prefix.
pub fn sync_lock_prefix_for_row(tid: TableId, pk_ord: &str) -> SqlResult<KeyPrefixFilter> {
    sync_row_lock_prefix(tid, pk_ord)
}

/// Rebuild all local secondary indexes for a table from its current live rows in KvStore.
pub async fn rebuild_table_indexes<P: PeerId>(
    store: &KvStore<P>,
    schema: &TableSchema,
    indexes: &[IndexDef],
) -> SqlResult<()> {
    if indexes.is_empty() {
        return Ok(());
    }
    let read_txn = store.begin_read()?;
    let reader = RowReader {
        read_txn: &read_txn,
        memo_snapshot: None,
        overlay: None,
    };
    let rows = reader.scan_rows(schema, None, false)?;

    let mut opt = store.begin_optimistic();
    for idx in indexes {
        let pref = index_prefix(schema.tid, idx.idx_id);
        for rec in read_txn.scan_live_prefix(&pref)? {
            opt.delete_local(rec.key)?;
        }
        for row in &rows {
            let val_ord = encode_row_index_val(idx, &row.cols);
            let k = encode_index_key(schema.tid, idx.idx_id, &val_ord, &row.pk_ord)?;
            opt.put_local(k, Vec::new())?;
        }
    }
    opt.commit().await?;
    Ok(())
}
