use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::TableReference;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::sqlparser::ast::{
    AlterTableOperation, AssignmentTarget, BinaryOperator, CreateIndex, Delete, Expr as SqlExpr,
    FromTable, Ident, Insert, ObjectName, ObjectType, Query, Statement,
    TableFactor, TableObject, TransactionAccessMode, TransactionMode, Truncate, UnaryOperator,
    Update, Value as SqlParserValue, ValueWithSpan, VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use slfdb_core::{Key, PeerId};
use slfdb_store::{KvStore, ListenerId, ReadTxn, StoreChange};
use slfdb_sync::{PeerPresence, PeerStatus, SyncEngine, TopicBroadcast, Transport};

use crate::catalog::{
    AlterEffect, CatalogSnapshot, HIDDEN_PK_COL_NAME, LocalTableIndexes, SchemaConflictInfo,
    TableSchema, apply_alter_table_op, build_index_def, build_table_schema, normalize_ident,
    normalize_object_name, persist_local_indexes, persist_table_schema, remove_local_indexes,
    remove_table_schema,
};
use crate::codec::{
    ColumnId, SqlValue, TableId, TableType, encode_composite_ord, encode_crdt_col_key,
    encode_crdt_presence_key, encode_row_key, index_prefix, table_all_indexes_prefix,
    table_row_prefix,
};
use crate::error::{SqlError, SqlResult};
use crate::provider::{SlfdbTableProvider, record_batches_to_rows};
use crate::txn::{
    ActiveTxn, DEFAULT_LOCK_TTL, LocalSessionLocks, LocalSyncCoordinator, RowReader,
    SavepointFrame, SyncCoordinator, SyncEngineCoordinator, TxnMode, commit_active_txn,
    ensure_sync_lock, rebuild_table_indexes, stage_delete, stage_insert, stage_insert_with_unknown,
    stage_update, sync_lock_prefix_for_row,
};

const SQL_PARSER_RECURSION_LIMIT: usize = 64;

/// Result of executing a SQL statement.
#[derive(Debug, Clone)]
pub struct QueryResult {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
    pub rows_affected: u64,
}

impl QueryResult {
    pub fn empty(rows_affected: u64) -> Self {
        Self {
            schema: Arc::new(Schema::empty()),
            batches: Vec::new(),
            rows_affected,
        }
    }

    pub fn rows(&self) -> SqlResult<Vec<Vec<SqlValue>>> {
        record_batches_to_rows(&self.batches)
    }

    pub fn row_count(&self) -> usize {
        self.batches.iter().map(|b| b.num_rows()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.row_count() == 0
    }
}

struct EngineInner<P: PeerId> {
    store: KvStore<P>,
    sync_coord: Arc<dyn SyncCoordinator<P>>,
    local_sync_coord: Option<Arc<LocalSyncCoordinator<P>>>,
    local_locks: Arc<LocalSessionLocks>,
    next_session_id: AtomicU64,
    lock_ttl: Duration,
    enable_pushdown: AtomicBool,
    allow_destructive_ddl: AtomicBool,
    dirty_index_tids: Arc<Mutex<HashSet<TableId>>>,
    _listener_id: ListenerId,
}

/// Top-level SQL engine over slfdb, generic over PeerId.
pub struct SlfdbSqlEngine<P: PeerId> {
    inner: Arc<EngineInner<P>>,
}

impl<P: PeerId> Clone for SlfdbSqlEngine<P> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<P: PeerId> SlfdbSqlEngine<P> {
    /// Create a standalone single-node SQL engine backed directly by a KvStore.
    pub fn new(store: KvStore<P>) -> Self {
        let local_coord = Arc::new(LocalSyncCoordinator::new(store.clone()));
        let coord: Arc<dyn SyncCoordinator<P>> = local_coord.clone();
        Self::build(store, coord, Some(local_coord), DEFAULT_LOCK_TTL)
    }

    /// Create a distributed SQL engine wired to a full SyncEngine.
    pub fn with_sync_engine<T, PR, B>(sync_engine: SyncEngine<P, T, PR, B>) -> Self
    where
        T: Transport<P>,
        PR: PeerPresence<P>,
        B: TopicBroadcast<P>,
    {
        let store = sync_engine.store().clone();
        let coord: Arc<dyn SyncCoordinator<P>> = Arc::new(SyncEngineCoordinator::new(sync_engine));
        Self::build(store, coord, None, DEFAULT_LOCK_TTL)
    }

    /// Create a SQL engine with a custom SyncCoordinator.
    pub fn with_coordinator(store: KvStore<P>, coord: Arc<dyn SyncCoordinator<P>>) -> Self {
        Self::build(store, coord, None, DEFAULT_LOCK_TTL)
    }

    fn build(
        store: KvStore<P>,
        sync_coord: Arc<dyn SyncCoordinator<P>>,
        local_sync_coord: Option<Arc<LocalSyncCoordinator<P>>>,
        lock_ttl: Duration,
    ) -> Self {
        let dirty_index_tids = Arc::new(Mutex::new(HashSet::new()));
        let dirty_clone = Arc::clone(&dirty_index_tids);
        let listener_id = store.add_change_listener(Arc::new(move |changes: &[StoreChange<P>]| {
            let mut tids = Vec::new();
            for ch in changes {
                if ch.is_remote {
                    if let Some(tid) = parse_tid_from_synced_data_key(&ch.key) {
                        tids.push(tid);
                    }
                }
            }
            if !tids.is_empty() {
                let mut guard = dirty_clone.lock().unwrap_or_else(|e| e.into_inner());
                for tid in tids {
                    guard.insert(tid);
                }
            }
        }));
        Self {
            inner: Arc::new(EngineInner {
                store,
                sync_coord,
                local_sync_coord,
                local_locks: Arc::new(LocalSessionLocks::new()),
                next_session_id: AtomicU64::new(1),
                lock_ttl,
                enable_pushdown: AtomicBool::new(true),
                allow_destructive_ddl: AtomicBool::new(false),
                dirty_index_tids,
                _listener_id: listener_id,
            }),
        }
    }

    /// Return a new engine handle sharing the same store & coordinator with a custom lock TTL.
    pub fn with_lock_ttl(&self, ttl: Duration) -> Self {
        let eng = Self::build(
            self.inner.store.clone(),
            Arc::clone(&self.inner.sync_coord),
            self.inner.local_sync_coord.clone(),
            ttl,
        );
        eng.set_allow_destructive_ddl(self.allows_destructive_ddl());
        eng.set_pushdown_enabled(self.is_pushdown_enabled());
        eng
    }

    pub fn store(&self) -> &KvStore<P> {
        &self.inner.store
    }

    pub fn set_pushdown_enabled(&self, enabled: bool) {
        self.inner.enable_pushdown.store(enabled, Ordering::SeqCst);
    }

    pub fn is_pushdown_enabled(&self) -> bool {
        self.inner.enable_pushdown.load(Ordering::SeqCst)
    }

    /// Enable or disable destructive DDL (`DROP TABLE`, `DROP COLUMN`, `RENAME COLUMN`,
    /// `RENAME TO`) on synced tables (`SYNC`, `CRDT`, `DOCS`). Disabled by default to
    /// protect offline peers during rolling upgrades. `LOCL` and `MEMO` tables are never restricted.
    pub fn set_allow_destructive_ddl(&self, allow: bool) {
        self.inner
            .allow_destructive_ddl
            .store(allow, Ordering::SeqCst);
    }

    pub fn allows_destructive_ddl(&self) -> bool {
        self.inner.allow_destructive_ddl.load(Ordering::SeqCst)
    }

    /// Inspect all currently unresolved irreconcilable schema conflicts in the catalog.
    pub fn schema_conflicts(&self) -> SqlResult<BTreeMap<String, SchemaConflictInfo>> {
        let rt = self.inner.store.begin_read()?;
        let catalog = CatalogSnapshot::load(&rt)?;
        Ok(catalog.conflicts)
    }

    /// Resolve a catalog schema conflict by persisting `chosen` as the authoritative
    /// TableSchema, collapsing the MV-Register siblings for that table.
    pub async fn resolve_schema_conflict(
        &self,
        table_name: &str,
        chosen: TableSchema,
    ) -> SqlResult<()> {
        let rt = self.inner.store.begin_read()?;
        let catalog = CatalogSnapshot::load(&rt)?;
        drop(rt);
        let Some(conflict) = catalog.conflicts.get(table_name) else {
            return Err(SqlError::TableNotFound(format!(
                "no schema conflict found for table '{table_name}'"
            )));
        };
        if chosen.tid != conflict.tid {
            return Err(SqlError::InvalidDdl(format!(
                "resolved schema tid {:08x} does not match conflicted table '{}' tid {:08x}",
                chosen.tid, table_name, conflict.tid
            )));
        }
        chosen.check_reader_version()?;
        let mut resolved = chosen;
        let max_ver = conflict
            .variants
            .iter()
            .map(|v| v.schema_version)
            .max()
            .unwrap_or(0);
        if resolved.schema_version <= max_ver {
            resolved.schema_version = max_ver.saturating_add(1);
        }
        persist_table_schema(&self.inner.store, &resolved).await?;
        Ok(())
    }

    pub fn set_local_status(&self, status: PeerStatus) {
        if let Some(ref lc) = self.inner.local_sync_coord {
            lc.set_status(status);
        }
    }

    pub fn active_local_lock_count(&self) -> usize {
        self.inner
            .local_locks
            .active_count(self.inner.sync_coord.now_ms())
    }

    /// Open a new stateful SQL session (supports explicit BEGIN/COMMIT/ROLLBACK/SAVEPOINT).
    pub fn session(&self) -> SlfdbSession<P> {
        let session_id = self.inner.next_session_id.fetch_add(1, Ordering::Relaxed);
        SlfdbSession {
            engine: self.clone(),
            session_id,
            active_txn: None,
            pushdown_override: None,
            lock_ttl_override: None,
            allow_destructive_ddl_override: None,
        }
    }

    /// Convenience one-shot autocommit SQL execution.
    pub async fn execute(&self, sql: &str) -> SqlResult<QueryResult> {
        let mut sess = self.session();
        sess.execute(sql).await
    }

    /// Convenience parameterized autocommit SQL execution.
    pub async fn execute_params(&self, sql: &str, params: &[SqlValue]) -> SqlResult<QueryResult> {
        let mut sess = self.session();
        sess.execute_params(sql, params).await
    }

    /// Rebuild all local secondary indexes across all tables (useful after crash recovery).
    pub async fn rebuild_all_indexes(&self) -> SqlResult<()> {
        let catalog = {
            let rt = self.inner.store.begin_read()?;
            CatalogSnapshot::load(&rt)?
        };
        for (tid, schema) in &catalog.tables_by_tid {
            let indexes = catalog.get_indexes(*tid);
            if !indexes.is_empty() {
                rebuild_table_indexes(&self.inner.store, schema, indexes).await?;
            }
        }
        self.inner
            .dirty_index_tids
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        Ok(())
    }

    async fn sync_dirty_indexes(&self) -> bool {
        let dirty: Vec<TableId> = {
            let mut guard = self
                .inner
                .dirty_index_tids
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if guard.is_empty() {
                return true;
            }
            guard.drain().collect()
        };
        let Ok(rt) = self.inner.store.begin_read() else {
            return false;
        };
        let Ok(catalog) = CatalogSnapshot::load(&rt) else {
            return false;
        };
        drop(rt);
        let mut all_ok = true;
        for tid in dirty {
            if let Some(schema) = catalog.tables_by_tid.get(&tid) {
                let indexes = catalog.get_indexes(tid);
                if !indexes.is_empty() {
                    if rebuild_table_indexes(&self.inner.store, schema, indexes)
                        .await
                        .is_err()
                    {
                        self.inner
                            .dirty_index_tids
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(tid);
                        all_ok = false;
                    }
                }
            }
        }
        all_ok
    }
}

fn parse_tid_from_synced_data_key(key: &Key) -> Option<TableId> {
    if !key.is_synced() {
        return None;
    }
    let rest = key.suffix().strip_prefix("t/")?;
    let (tid_hex, _) = rest.split_once('/')?;
    if tid_hex.len() != 8 {
        return None;
    }
    u32::from_str_radix(tid_hex, 16).ok()
}

/// Stateful SQL session managing explicit transactions, savepoints, and RYOW overlays.
pub struct SlfdbSession<P: PeerId> {
    engine: SlfdbSqlEngine<P>,
    session_id: u64,
    active_txn: Option<ActiveTxn<P>>,
    pushdown_override: Option<bool>,
    lock_ttl_override: Option<Duration>,
    allow_destructive_ddl_override: Option<bool>,
}

impl<P: PeerId> Drop for SlfdbSession<P> {
    fn drop(&mut self) {
        self.engine
            .inner
            .local_locks
            .release_session(self.session_id);
        if let Some(txn) = self.active_txn.take() {
            for lease in txn.sync_leases {
                self.engine.inner.sync_coord.release_lock_sync(&lease);
                let coord = Arc::clone(&self.engine.inner.sync_coord);
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move {
                        coord.release_lock(&lease).await;
                    });
                }
            }
        }
    }
}

impl<P: PeerId> SlfdbSession<P> {
    pub fn in_transaction(&self) -> bool {
        self.active_txn.is_some()
    }

    pub fn bound_table_type(&self) -> Option<TableType> {
        self.active_txn.as_ref().and_then(|t| t.bound_type)
    }

    pub fn is_txn_aborted(&self) -> bool {
        self.active_txn.as_ref().is_some_and(|t| t.aborted)
    }

    pub fn set_pushdown_enabled(&mut self, enabled: bool) {
        self.pushdown_override = Some(enabled);
    }

    pub fn set_lock_ttl(&mut self, ttl: Duration) {
        self.lock_ttl_override = Some(ttl);
    }

    pub fn set_allow_destructive_ddl(&mut self, allow: bool) {
        self.allow_destructive_ddl_override = Some(allow);
    }

    fn allows_destructive_ddl(&self) -> bool {
        self.allow_destructive_ddl_override
            .unwrap_or_else(|| self.engine.allows_destructive_ddl())
    }

    fn pushdown_enabled(&self) -> bool {
        self.pushdown_override
            .unwrap_or_else(|| self.engine.is_pushdown_enabled())
    }

    fn lock_ttl(&self) -> Duration {
        self.lock_ttl_override.unwrap_or(self.engine.inner.lock_ttl)
    }

    /// Execute one or more semicolon-separated SQL statements.
    pub async fn execute(&mut self, sql: &str) -> SqlResult<QueryResult> {
        self.execute_params(sql, &[]).await
    }

    /// Execute SQL with safe AST-level parameter binding ($1, $2, ... or ?).
    pub async fn execute_params(
        &mut self,
        sql: &str,
        params: &[SqlValue],
    ) -> SqlResult<QueryResult> {
        let mut remaining = sql.trim();
        let mut last = QueryResult::empty(0);
        // Strip and execute any leading PRAGMA statements directly so unquoted boolean/ON/OFF
        // values work both standalone and in multi-statement scripts.
        while let Some((pragma_stmt, rest)) = split_leading_pragma(remaining) {
            if let Some(res) = self.try_exec_custom_pragma(pragma_stmt)? {
                last = res;
                remaining = rest.trim();
                continue;
            }
            break;
        }
        if remaining.is_empty() {
            return Ok(last);
        }

        let dialect = GenericDialect {};
        let mut stmts = Parser::new(&dialect)
            .with_recursion_limit(SQL_PARSER_RECURSION_LIMIT)
            .try_with_sql(remaining)
            .map_err(|e| SqlError::SqlParse(e.to_string()))?
            .parse_statements()
            .map_err(|e| SqlError::SqlParse(e.to_string()))?;

        if stmts.is_empty() {
            return Ok(last);
        }

        if !params.is_empty() {
            for stmt in &mut stmts {
                bind_params_in_statement(stmt, params)?;
            }
        }

        for stmt in stmts {
            last = self.execute_statement(stmt).await?;
        }
        Ok(last)
    }

    async fn execute_statement(&mut self, stmt: Statement) -> SqlResult<QueryResult> {
        match stmt {
            Statement::StartTransaction { modes, .. } => self.exec_begin(&modes),
            Statement::Commit { .. } => self.exec_commit().await,
            Statement::Rollback { savepoint, .. } => match savepoint {
                None => self.exec_rollback().await,
                Some(sp) => self.exec_rollback_to_savepoint(&sp),
            },
            Statement::Savepoint { name } => self.exec_savepoint(&name),
            Statement::ReleaseSavepoint { name } => self.exec_release_savepoint(&name),
            Statement::CreateTable(ct) => {
                self.reject_ddl_in_txn("CREATE TABLE")?;
                self.exec_create_table(&ct).await
            }
            Statement::Drop {
                object_type,
                if_exists,
                names,
                ..
            } => {
                self.reject_ddl_in_txn("DROP")?;
                self.exec_drop(object_type, if_exists, &names).await
            }
            Statement::AlterTable(at) => {
                self.reject_ddl_in_txn("ALTER TABLE")?;
                self.exec_alter_table(&at.name, &at.operations).await
            }
            Statement::CreateIndex(ci) => {
                self.reject_ddl_in_txn("CREATE INDEX")?;
                self.exec_create_index(&ci).await
            }
            Statement::Truncate(trunc) => self.exec_truncate(&trunc).await,
            Statement::Pragma { name, value, .. } => self.exec_pragma(&name, value.as_ref()),
            Statement::Insert(ins) => self.exec_insert(&ins).await,
            Statement::Update(upd) => self.exec_update(&upd).await,
            Statement::Delete(del) => self.exec_delete(&del).await,
            Statement::Query(query) => self.exec_query(&query).await,
            other => Err(SqlError::Unsupported(format!(
                "unsupported SQL statement: {other}"
            ))),
        }
    }

    fn try_exec_custom_pragma(&mut self, sql: &str) -> SqlResult<Option<QueryResult>> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let mut parts = trimmed.splitn(2, char::is_whitespace);
        let Some(first) = parts.next() else {
            return Ok(None);
        };
        if !first.eq_ignore_ascii_case("PRAGMA") {
            return Ok(None);
        }
        // Only intercept single-statement PRAGMA; multi-statement scripts fall through to parser.
        if trimmed.contains(';') {
            return Ok(None);
        }
        let rest = parts.next().unwrap_or("").trim();
        if rest.is_empty() {
            return Err(SqlError::SqlParse("PRAGMA missing option name".into()));
        }
        let (raw_name, raw_val) = if let Some((k, v)) = rest.split_once('=') {
            (k.trim(), Some(v.trim()))
        } else if let Some(lp) = rest.find('(') {
            if !rest.ends_with(')') {
                return Err(SqlError::SqlParse(format!("invalid PRAGMA syntax: {sql}")));
            }
            (rest[..lp].trim(), Some(rest[lp + 1..rest.len() - 1].trim()))
        } else {
            (rest, None)
        };
        let key = raw_name
            .trim_matches('"')
            .trim_matches('`')
            .to_ascii_lowercase();
        if key == "allow_destructive_ddl" {
            let Some(v) = raw_val else {
                return Err(SqlError::InvalidDdl(
                    "PRAGMA allow_destructive_ddl requires a boolean value (true/false/ON/OFF/1/0)"
                        .into(),
                ));
            };
            let parsed = parse_pragma_bool(v)?;
            self.set_allow_destructive_ddl(parsed);
            return Ok(Some(QueryResult::empty(0)));
        }
        Ok(None)
    }

    fn exec_pragma(
        &mut self,
        name: &ObjectName,
        value: Option<&ValueWithSpan>,
    ) -> SqlResult<QueryResult> {
        let key = normalize_object_name(name)?.to_ascii_lowercase();
        match key.as_str() {
            "allow_destructive_ddl" => {
                let Some(val) = value else {
                    return Err(SqlError::InvalidDdl(
                        "PRAGMA allow_destructive_ddl requires a boolean value (true/false/ON/OFF/1/0)"
                            .into(),
                    ));
                };
                let raw = match &val.value {
                    SqlParserValue::SingleQuotedString(s)
                    | SqlParserValue::DoubleQuotedString(s)
                    | SqlParserValue::Number(s, _) => s.as_str(),
                    SqlParserValue::Boolean(b) => {
                        self.set_allow_destructive_ddl(*b);
                        return Ok(QueryResult::empty(0));
                    }
                    other => {
                        return Err(SqlError::InvalidDdl(format!(
                            "invalid value '{other}' for PRAGMA allow_destructive_ddl"
                        )));
                    }
                };
                let parsed = parse_pragma_bool(raw)?;
                self.set_allow_destructive_ddl(parsed);
                Ok(QueryResult::empty(0))
            }
            other => Err(SqlError::Unsupported(format!(
                "unsupported PRAGMA '{other}'"
            ))),
        }
    }

    fn check_destructive_ddl_allowed(
        &self,
        schema: &TableSchema,
        operation: &str,
        reason: &str,
    ) -> SqlResult<()> {
        if schema.table_type.is_synced() && !self.allows_destructive_ddl() {
            return Err(SqlError::DestructiveDdlBlocked {
                table: schema.name.clone(),
                operation: operation.to_string(),
                reason: reason.to_string(),
            });
        }
        Ok(())
    }

    fn reject_ddl_in_txn(&self, op: &str) -> SqlResult<()> {
        if self.active_txn.is_some() {
            return Err(SqlError::DdlInTxn(op.to_string()));
        }
        Ok(())
    }

    // ------------------------------------------------------------------------
    // Transaction control
    // ------------------------------------------------------------------------

    fn exec_begin(&mut self, modes: &[TransactionMode]) -> SqlResult<QueryResult> {
        if self.active_txn.is_some() {
            return Err(SqlError::TxnAlreadyActive(
                "cannot BEGIN while a transaction is already active".into(),
            ));
        }
        let mode = if modes
            .iter()
            .any(|m| matches!(m, TransactionMode::AccessMode(TransactionAccessMode::ReadOnly)))
        {
            TxnMode::ReadOnly
        } else {
            TxnMode::ReadWrite
        };
        let txn = ActiveTxn::new(&self.engine.inner.store, mode)?;
        self.active_txn = Some(txn);
        Ok(QueryResult::empty(0))
    }

    async fn exec_commit(&mut self) -> SqlResult<QueryResult> {
        let Some(txn_ref) = self.active_txn.as_ref() else {
            return Err(SqlError::NoActiveTxn(
                "COMMIT called without an active transaction".into(),
            ));
        };
        if txn_ref.aborted {
            return Err(SqlError::TxnAborted(
                txn_ref
                    .abort_reason
                    .clone()
                    .unwrap_or_else(|| "transaction was aborted; execute ROLLBACK".into()),
            ));
        }
        let txn = self.active_txn.take().unwrap();
        let catalog = CatalogSnapshot::load(&txn.read_txn)?;
        let res = commit_active_txn(
            &self.engine.inner.store,
            &self.engine.inner.sync_coord,
            &catalog,
            txn,
        )
        .await;
        self.engine
            .inner
            .local_locks
            .release_session(self.session_id);
        res?;
        Ok(QueryResult::empty(0))
    }

    async fn exec_rollback(&mut self) -> SqlResult<QueryResult> {
        let Some(txn) = self.active_txn.take() else {
            return Err(SqlError::NoActiveTxn(
                "ROLLBACK called without an active transaction".into(),
            ));
        };
        for lease in &txn.sync_leases {
            self.engine.inner.sync_coord.release_lock(lease).await;
        }
        self.engine
            .inner
            .local_locks
            .release_session(self.session_id);
        Ok(QueryResult::empty(0))
    }

    fn exec_savepoint(&mut self, name: &Ident) -> SqlResult<QueryResult> {
        let Some(txn) = self.active_txn.as_mut() else {
            return Err(SqlError::NoActiveTxn(
                "SAVEPOINT requires an active transaction".into(),
            ));
        };
        txn.ensure_not_aborted()?;
        let sp_name = normalize_ident(name);
        txn.savepoints.push(SavepointFrame {
            name: sp_name,
            bound_type: txn.bound_type,
            staged: txn.staged.clone(),
        });
        Ok(QueryResult::empty(0))
    }

    fn exec_rollback_to_savepoint(&mut self, name: &Ident) -> SqlResult<QueryResult> {
        let Some(txn) = self.active_txn.as_mut() else {
            return Err(SqlError::NoActiveTxn(
                "ROLLBACK TO SAVEPOINT requires an active transaction".into(),
            ));
        };
        let sp_name = normalize_ident(name);
        let Some(idx) = txn.savepoints.iter().rposition(|sp| sp.name == sp_name) else {
            return Err(SqlError::TxnModeMismatch(format!(
                "savepoint '{sp_name}' does not exist"
            )));
        };
        let frame = txn.savepoints[idx].clone();
        txn.staged = frame.staged;
        txn.bound_type = frame.bound_type;
        txn.aborted = false;
        txn.abort_reason = None;
        txn.savepoints.truncate(idx + 1);
        Ok(QueryResult::empty(0))
    }

    fn exec_release_savepoint(&mut self, name: &Ident) -> SqlResult<QueryResult> {
        let Some(txn) = self.active_txn.as_mut() else {
            return Err(SqlError::NoActiveTxn(
                "RELEASE SAVEPOINT requires an active transaction".into(),
            ));
        };
        txn.ensure_not_aborted()?;
        let sp_name = normalize_ident(name);
        let Some(idx) = txn.savepoints.iter().rposition(|sp| sp.name == sp_name) else {
            return Err(SqlError::TxnModeMismatch(format!(
                "savepoint '{sp_name}' does not exist"
            )));
        };
        txn.savepoints.truncate(idx);
        Ok(QueryResult::empty(0))
    }

    // ------------------------------------------------------------------------
    // DDL statements
    // ------------------------------------------------------------------------

    async fn exec_create_table(
        &mut self,
        ct: &datafusion::sql::sqlparser::ast::CreateTable,
    ) -> SqlResult<QueryResult> {
        let catalog = {
            let rt = self.engine.inner.store.begin_read()?;
            CatalogSnapshot::load(&rt)?
        };
        let table_name = normalize_object_name(&ct.name)?;
        if catalog.tables_by_name.contains_key(&table_name) || catalog.conflicts.contains_key(&table_name) {
            if ct.if_not_exists {
                return Ok(QueryResult::empty(0));
            }
            return Err(SqlError::TableAlreadyExists(table_name));
        }
        let existing_tids: HashSet<TableId> = catalog.tables_by_tid.keys().copied().collect();
        let schema = build_table_schema(ct, &existing_tids)?;
        persist_table_schema(&self.engine.inner.store, &schema).await?;
        Ok(QueryResult::empty(0))
    }

    async fn exec_drop(
        &mut self,
        object_type: ObjectType,
        if_exists: bool,
        names: &[ObjectName],
    ) -> SqlResult<QueryResult> {
        match object_type {
            ObjectType::Table => {
                for obj in names {
                    let name = normalize_object_name(obj)?;
                    let catalog = {
                        let rt = self.engine.inner.store.begin_read()?;
                        CatalogSnapshot::load(&rt)?
                    };
                    let Some(schema) = catalog.tables_by_name.get(&name).cloned() else {
                        if let Some(info) = catalog.conflicts.get(&name) {
                            return Err(SqlError::SchemaConflict(info.reason.clone()));
                        }
                        if if_exists {
                            continue;
                        }
                        return Err(SqlError::TableNotFound(name));
                    };
                    schema.check_reader_version()?;
                    self.check_destructive_ddl_allowed(
                        &schema,
                        "DROP TABLE",
                        "dropping a synced table can discard data or race with offline peers still writing to it",
                    )?;
                    self.purge_table_rows(&schema).await?;
                    self.purge_table_indexes(schema.tid).await?;
                    remove_local_indexes(&self.engine.inner.store, schema.tid).await?;
                    remove_table_schema(&self.engine.inner.store, &schema).await?;
                }
                Ok(QueryResult::empty(0))
            }
            ObjectType::Index => {
                for obj in names {
                    let idx_name = normalize_object_name(obj)?;
                    let catalog = {
                        let rt = self.engine.inner.store.begin_read()?;
                        CatalogSnapshot::load(&rt)?
                    };
                    let mut found = None;
                    for (&tid, meta) in &catalog.indexes_by_tid {
                        if let Some(pos) = meta.indexes.iter().position(|i| i.name == idx_name) {
                            found = Some((tid, meta.clone(), pos));
                            break;
                        }
                    }
                    let Some((tid, mut meta, pos)) = found else {
                        if if_exists {
                            continue;
                        }
                        return Err(SqlError::InvalidDdl(format!(
                            "index '{idx_name}' not found"
                        )));
                    };
                    let removed = meta.indexes.remove(pos);
                    let pref = index_prefix(tid, removed.idx_id);
                    let keys: Vec<Key> = {
                        let rt = self.engine.inner.store.begin_read()?;
                        rt.scan_live_prefix(&pref)?
                            .into_iter()
                            .map(|r| r.key)
                            .collect()
                    };
                    if !keys.is_empty() {
                        let mut opt = self.engine.inner.store.begin_optimistic();
                        for k in keys {
                            opt.delete_local(k)?;
                        }
                        opt.commit().await?;
                    }
                    persist_local_indexes(&self.engine.inner.store, tid, &meta).await?;
                }
                Ok(QueryResult::empty(0))
            }
            other => Err(SqlError::Unsupported(format!("DROP {other} not supported"))),
        }
    }

    async fn exec_alter_table(
        &mut self,
        name: &ObjectName,
        operations: &[AlterTableOperation],
    ) -> SqlResult<QueryResult> {
        let table_name = normalize_object_name(name)?;
        let catalog = {
            let rt = self.engine.inner.store.begin_read()?;
            CatalogSnapshot::load(&rt)?
        };
        let mut schema = catalog.get_table(&table_name)?.clone();
        let mut existing_names: HashSet<String> = catalog.tables_by_name.keys().cloned().collect();
        let mut dropped_cids: Vec<ColumnId> = Vec::new();
        let mut changed = false;

        for op in operations {
            match op {
                AlterTableOperation::DropColumn { .. } => {
                    self.check_destructive_ddl_allowed(
                        &schema,
                        "ALTER TABLE ... DROP COLUMN",
                        "dropping a column on a synced table can break older offline peers expecting that column",
                    )?;
                }
                AlterTableOperation::RenameColumn { .. } => {
                    self.check_destructive_ddl_allowed(
                        &schema,
                        "ALTER TABLE ... RENAME COLUMN",
                        "renaming a column on a synced table can cause schema conflicts and break queries on older peers",
                    )?;
                }
                AlterTableOperation::RenameTable { .. } => {
                    self.check_destructive_ddl_allowed(
                        &schema,
                        "ALTER TABLE ... RENAME TO",
                        "renaming a synced table can cause schema conflicts and break queries on older peers",
                    )?;
                }
                _ => {}
            }
            match apply_alter_table_op(&mut schema, op, &existing_names)? {
                AlterEffect::NoOp => {}
                AlterEffect::Modified => {
                    changed = true;
                    existing_names.insert(schema.name.clone());
                }
                AlterEffect::DroppedColumns(cids) => {
                    changed = true;
                    dropped_cids.extend(cids);
                }
            }
        }

        if changed {
            persist_table_schema(&self.engine.inner.store, &schema).await?;
            if !dropped_cids.is_empty() {
                // Drop any local indexes referencing dropped columns
                if let Some(mut idx_meta) = catalog.indexes_by_tid.get(&schema.tid).cloned() {
                    let mut removed_ids = Vec::new();
                    idx_meta.indexes.retain(|idx| {
                        let references_dropped =
                            idx.column_ids.iter().any(|c| dropped_cids.contains(c));
                        if references_dropped {
                            removed_ids.push(idx.idx_id);
                        }
                        !references_dropped
                    });
                    if !removed_ids.is_empty() {
                        let mut opt = self.engine.inner.store.begin_optimistic();
                        let rt = self.engine.inner.store.begin_read()?;
                        for idx_id in removed_ids {
                            for rec in rt.scan_live_prefix(&index_prefix(schema.tid, idx_id))? {
                                opt.delete_local(rec.key)?;
                            }
                        }
                        opt.commit().await?;
                        persist_local_indexes(&self.engine.inner.store, schema.tid, &idx_meta)
                            .await?;
                    }
                }
            }
        }
        Ok(QueryResult::empty(0))
    }

    async fn exec_create_index(&mut self, ci: &CreateIndex) -> SqlResult<QueryResult> {
        let table_name = normalize_object_name(&ci.table_name)?;
        let catalog = {
            let rt = self.engine.inner.store.begin_read()?;
            CatalogSnapshot::load(&rt)?
        };
        let schema = catalog.get_table(&table_name)?.clone();
        let mut meta = catalog
            .indexes_by_tid
            .get(&schema.tid)
            .cloned()
            .unwrap_or(LocalTableIndexes {
                next_idx_id: 1,
                indexes: Vec::new(),
            });
        let Some(idx_def) = build_index_def(ci, &schema, &meta)? else {
            return Ok(QueryResult::empty(0));
        };
        meta.next_idx_id = idx_def.idx_id.saturating_add(1);
        meta.indexes.push(idx_def);
        persist_local_indexes(&self.engine.inner.store, schema.tid, &meta).await?;
        rebuild_table_indexes(&self.engine.inner.store, &schema, &meta.indexes).await?;
        Ok(QueryResult::empty(0))
    }

    async fn exec_truncate(&mut self, trunc: &Truncate) -> SqlResult<QueryResult> {
        if self.active_txn.is_some() {
            return Err(SqlError::DdlInTxn("TRUNCATE TABLE".into()));
        }
        let catalog = {
            let rt = self.engine.inner.store.begin_read()?;
            CatalogSnapshot::load(&rt)?
        };
        for target in &trunc.table_names {
            let name = normalize_object_name(&target.name)?;
            let schema = catalog.get_table(&name)?.clone();
            self.purge_table_rows(&schema).await?;
            self.purge_table_indexes(schema.tid).await?;
        }
        Ok(QueryResult::empty(0))
    }

    async fn purge_table_rows(&self, schema: &TableSchema) -> SqlResult<()> {
        let prefix = table_row_prefix(schema.table_type, schema.tid);
        match schema.table_type {
            TableType::Sync => {
                let lease = self
                    .engine
                    .inner
                    .sync_coord
                    .acquire_lock(prefix.clone(), self.lock_ttl())
                    .await?;
                let keys: Vec<Key> = {
                    let rt = self.engine.inner.store.begin_read()?;
                    rt.scan_live_prefix(&prefix)?
                        .into_iter()
                        .map(|r| r.key)
                        .collect()
                };
                if keys.is_empty() {
                    self.engine.inner.sync_coord.release_lock(&lease).await;
                    return Ok(());
                }
                let mut ptxn = self.engine.inner.store.begin_pessimistic(
                    lease.proposal.lock_id,
                    prefix,
                    lease.proposal.fencing_token,
                )?;
                for k in keys {
                    ptxn.delete(k)?;
                }
                self.engine
                    .inner
                    .sync_coord
                    .commit_pessimistic(lease, ptxn)
                    .await?;
                Ok(())
            }
            TableType::Crdt => {
                let policy = schema.crdt_policy_or_default();
                let keys: Vec<Key> = {
                    let rt = self.engine.inner.store.begin_read()?;
                    rt.scan_live_prefix(&prefix)?
                        .into_iter()
                        .map(|r| r.key)
                        .collect()
                };
                if keys.is_empty() {
                    return Ok(());
                }
                let mut opt = self.engine.inner.store.begin_optimistic();
                for k in keys {
                    match policy {
                        slfdb_core::CrdtPolicy::Lww => {
                            opt.delete_crdt_lww(k)?;
                        }
                        slfdb_core::CrdtPolicy::MvRegister => {
                            opt.put_crdt_mv(k, slfdb_core::ValueOrTombstone::Tombstone)?;
                        }
                    }
                }
                opt.commit().await?;
                Ok(())
            }
            TableType::Docs => {
                let keys: Vec<Key> = {
                    let rt = self.engine.inner.store.begin_read()?;
                    rt.scan_live_prefix(&prefix)?
                        .into_iter()
                        .map(|r| r.key)
                        .collect()
                };
                if keys.is_empty() {
                    return Ok(());
                }
                let mut opt = self.engine.inner.store.begin_optimistic();
                for k in keys {
                    opt.delete_doc(k)?;
                }
                opt.commit().await?;
                Ok(())
            }
            TableType::Locl => {
                let keys: Vec<Key> = {
                    let rt = self.engine.inner.store.begin_read()?;
                    rt.scan_live_prefix(&prefix)?
                        .into_iter()
                        .map(|r| r.key)
                        .collect()
                };
                if keys.is_empty() {
                    return Ok(());
                }
                let mut opt = self.engine.inner.store.begin_optimistic();
                for k in keys {
                    opt.delete_local(k)?;
                }
                opt.commit().await?;
                Ok(())
            }
            TableType::Memo => {
                let keys: Vec<Key> = {
                    let rt = self.engine.inner.store.begin_read()?;
                    rt.scan_live_prefix(&prefix)?
                        .into_iter()
                        .map(|r| r.key)
                        .collect()
                };
                if keys.is_empty() {
                    return Ok(());
                }
                let mut opt = self.engine.inner.store.begin_optimistic();
                for k in keys {
                    opt.delete_memo(k)?;
                }
                opt.commit().await?;
                Ok(())
            }
        }
    }

    async fn purge_table_indexes(&self, tid: TableId) -> SqlResult<()> {
        let pref = table_all_indexes_prefix(tid);
        let keys: Vec<Key> = {
            let rt = self.engine.inner.store.begin_read()?;
            rt.scan_live_prefix(&pref)?
                .into_iter()
                .map(|r| r.key)
                .collect()
        };
        if !keys.is_empty() {
            let mut opt = self.engine.inner.store.begin_optimistic();
            for k in keys {
                opt.delete_local(k)?;
            }
            opt.commit().await?;
        }
        Ok(())
    }

    // ------------------------------------------------------------------------
    // Query (SELECT) execution via DataFusion
    // ------------------------------------------------------------------------

    async fn exec_query(&mut self, query: &Query) -> SqlResult<QueryResult> {
        let indexes_synced = if self.active_txn.is_none() {
            self.engine.sync_dirty_indexes().await
        } else {
            true
        };

        let mut referenced_tables = Vec::new();
        collect_query_tables(query, &mut referenced_tables);

        let enable_pushdown = self.pushdown_enabled() && indexes_synced;
        let sql_str = query.to_string();

        if let Some(txn) = self.active_txn.as_mut() {
            txn.ensure_not_aborted()?;
            let catalog = CatalogSnapshot::load(&txn.read_txn)?;
            for tname in &referenced_tables {
                if let Some(schema) = catalog.tables_by_name.get(tname) {
                    schema.check_reader_version()?;
                    txn.check_and_bind_table(schema, false)?;
                } else if let Some(info) = catalog.conflicts.get(tname) {
                    return Err(SqlError::SchemaConflict(info.reason.clone()));
                }
            }
            let read_txn_arc = Arc::new(self.engine.inner.store.begin_read()?);
            // Wait: for Snapshot Isolation in ReadOnly or RYOW in ReadWrite, we must read
            // from txn.read_txn! Build providers from txn.read_txn via a snapshot wrapper.
            // Since ReadTxn is not Clone, we can construct a fresh SessionContext using
            // read_txn directly by borrowing? DataFusion TableProvider requires 'static.
            // Let's handle this cleanly: wrap ReadTxn in Arc inside ActiveTxn!
            let _ = read_txn_arc;
            return self.run_df_query_in_txn(&sql_str, enable_pushdown).await;
        }

        let read_txn = Arc::new(self.engine.inner.store.begin_read()?);
        let catalog = CatalogSnapshot::load(&read_txn)?;
        for tname in &referenced_tables {
            if let Some(schema) = catalog.tables_by_name.get(tname) {
                schema.check_reader_version()?;
            } else if let Some(info) = catalog.conflicts.get(tname) {
                return Err(SqlError::SchemaConflict(info.reason.clone()));
            }
        }
        let ctx = build_df_context(
            &catalog,
            read_txn,
            None,
            None,
            enable_pushdown,
            false,
        )?;
        execute_df_sql(&ctx, &sql_str).await
    }

    async fn run_df_query_in_txn(
        &self,
        sql_str: &str,
        enable_pushdown: bool,
    ) -> SqlResult<QueryResult> {
        let txn = self.active_txn.as_ref().expect("active txn");
        let catalog = CatalogSnapshot::load(&txn.read_txn)?;
        let ctx = build_df_context(
            &catalog,
            Arc::clone(&txn.read_txn),
            txn.memo_snapshot.clone(),
            Some(&txn.staged),
            enable_pushdown,
            false,
        )?;
        execute_df_sql(&ctx, sql_str).await
    }

    // ------------------------------------------------------------------------
    // DML: INSERT, UPDATE, DELETE
    // ------------------------------------------------------------------------

    async fn exec_insert(&mut self, ins: &Insert) -> SqlResult<QueryResult> {
        let table_name = match &ins.table {
            TableObject::TableName(n) => normalize_object_name(n)?,
            other => {
                return Err(SqlError::Unsupported(format!(
                    "unsupported INSERT target: {other}"
                )));
            }
        };

        if self.active_txn.is_some() {
            let prev_staged = self.active_txn.as_ref().unwrap().staged.clone();
            let res = self.exec_insert_in_active_txn(&table_name, ins).await;
            if res.is_err() {
                if let Some(txn) = self.active_txn.as_mut() {
                    txn.staged = prev_staged;
                }
            }
            res
        } else {
            let mut temp_txn = ActiveTxn::new(&self.engine.inner.store, TxnMode::ReadWrite)?;
            let res = self
                .exec_insert_on_txn(&table_name, ins, &mut temp_txn)
                .await;
            match res {
                Ok(qr) => {
                    let catalog = CatalogSnapshot::load(&temp_txn.read_txn)?;
                    let commit_res = commit_active_txn(
                        &self.engine.inner.store,
                        &self.engine.inner.sync_coord,
                        &catalog,
                        temp_txn,
                    )
                    .await;
                    self.engine
                        .inner
                        .local_locks
                        .release_session(self.session_id);
                    commit_res?;
                    Ok(qr)
                }
                Err(e) => {
                    for lease in &temp_txn.sync_leases {
                        self.engine.inner.sync_coord.release_lock(lease).await;
                    }
                    self.engine
                        .inner
                        .local_locks
                        .release_session(self.session_id);
                    Err(e)
                }
            }
        }
    }

    async fn exec_insert_in_active_txn(
        &mut self,
        table_name: &str,
        ins: &Insert,
    ) -> SqlResult<QueryResult> {
        let mut txn = self.active_txn.take().unwrap();
        let res = self.exec_insert_on_txn(table_name, ins, &mut txn).await;
        self.active_txn = Some(txn);
        res
    }

    async fn exec_insert_on_txn(
        &self,
        table_name: &str,
        ins: &Insert,
        txn: &mut ActiveTxn<P>,
    ) -> SqlResult<QueryResult> {
        let catalog = CatalogSnapshot::load(&txn.read_txn)?;
        let schema = catalog.get_table(table_name)?.clone();
        txn.check_and_bind_table(&schema, true)?;

        // Resolve target columns
        let target_cols: Vec<ColumnId> = if ins.columns.is_empty() {
            schema.visible_columns().map(|c| c.cid).collect()
        } else {
            let mut cids = Vec::with_capacity(ins.columns.len());
            let mut seen = HashSet::new();
            for obj in &ins.columns {
                let cname = normalize_object_name(obj)?;
                let col = schema
                    .column_by_name(&cname)
                    .ok_or_else(|| SqlError::ColumnNotFound(cname.clone()))?;
                if !seen.insert(col.cid) {
                    return Err(SqlError::DuplicateColumn(cname));
                }
                cids.push(col.cid);
            }
            cids
        };

        let Some(ref source_query) = ins.source else {
            return Err(SqlError::Unsupported(
                "INSERT without VALUES/SELECT source is not supported".into(),
            ));
        };

        // Evaluate source query via DataFusion against current transaction snapshot + RYOW
        let ctx = build_df_context(
            &catalog,
            Arc::clone(&txn.read_txn),
            txn.memo_snapshot.clone(),
            Some(&txn.staged),
            self.pushdown_enabled(),
            false,
        )?;
        let qr = execute_df_sql(&ctx, &source_query.to_string()).await?;
        let input_rows = qr.rows()?;

        if schema.table_type == TableType::Sync && input_rows.len() > 32 {
            ensure_sync_lock(
                &self.engine.inner.sync_coord,
                &self.engine.inner.local_locks,
                self.session_id,
                txn,
                table_row_prefix(TableType::Sync, schema.tid),
                self.lock_ttl(),
            )
            .await?;
        }

        let mut batch_seen_pks: HashSet<String> = HashSet::with_capacity(input_rows.len());
        let mut prepared: Vec<(String, BTreeMap<ColumnId, SqlValue>)> = Vec::with_capacity(input_rows.len());

        for raw_row in input_rows {
            if raw_row.len() != target_cols.len() {
                return Err(SqlError::ConstraintViolation(format!(
                    "INSERT expected {} values, got {}",
                    target_cols.len(),
                    raw_row.len()
                )));
            }
            let mut col_map: BTreeMap<ColumnId, SqlValue> = BTreeMap::new();
            for (&cid, val) in target_cols.iter().zip(raw_row.into_iter()) {
                let col = schema.column_by_cid(cid).unwrap();
                let coerced = val.cast_to(col.sql_type)?;
                col_map.insert(cid, coerced);
            }
            for col in &schema.columns {
                if !col_map.contains_key(&col.cid) {
                    if col.hidden && col.name == HIDDEN_PK_COL_NAME {
                        col_map.insert(
                            col.cid,
                            SqlValue::Uuid(*uuid::Uuid::new_v4().as_bytes()),
                        );
                    } else {
                        col_map.insert(col.cid, schema.eval_default(col)?);
                    }
                }
                let v = col_map.get(&col.cid).unwrap();
                if !col.nullable && v.is_null() {
                    return Err(SqlError::ConstraintViolation(format!(
                        "NOT NULL constraint failed: {}.{}",
                        schema.name, col.name
                    )));
                }
            }

            let pk_vals: Vec<SqlValue> = schema
                .pk_columns
                .iter()
                .map(|cid| col_map.get(cid).cloned().unwrap_or(SqlValue::Null))
                .collect();
            let pk_ord = encode_composite_ord(&pk_vals);

            // Validate key length limit upfront
            match schema.table_type {
                TableType::Crdt => {
                    encode_crdt_presence_key(schema.tid, &pk_ord)?;
                    for col in &schema.columns {
                        if !col.is_pk {
                            encode_crdt_col_key(schema.tid, &pk_ord, col.cid)?;
                        }
                    }
                }
                other => {
                    encode_row_key(other, schema.tid, &pk_ord)?;
                }
            }

            if !batch_seen_pks.insert(pk_ord.clone()) {
                return Err(SqlError::ConstraintViolation(format!(
                    "duplicate primary key in INSERT on table '{}'",
                    schema.name
                )));
            }
            prepared.push((pk_ord, col_map));
        }

        // Acquire SYNC row-level locks (if not already covered by table lock) and check uniqueness
        for (pk_ord, _) in &prepared {
            if schema.table_type == TableType::Sync {
                let lock_pref = sync_lock_prefix_for_row(schema.tid, pk_ord)?;
                ensure_sync_lock(
                    &self.engine.inner.sync_coord,
                    &self.engine.inner.local_locks,
                    self.session_id,
                    txn,
                    lock_pref,
                    self.lock_ttl(),
                )
                .await?;
            }
            let reader = RowReader {
                read_txn: &txn.read_txn,
                memo_snapshot: txn.memo_snapshot.as_deref(),
                overlay: txn.staged.get(&schema.tid),
            };
            if reader.get_row(&schema, pk_ord, false)?.is_some() {
                return Err(SqlError::ConstraintViolation(format!(
                    "UNIQUE/PRIMARY KEY constraint failed on table '{}'",
                    schema.name
                )));
            }
        }

        let peer = self.engine.inner.store.peer_id().clone();
        let count = prepared.len() as u64;
        for (pk_ord, col_map) in prepared {
            stage_insert(&peer, &schema, txn, pk_ord, col_map)?;
        }
        Ok(QueryResult::empty(count))
    }

    async fn exec_delete(&mut self, del: &Delete) -> SqlResult<QueryResult> {
        let table_name = extract_delete_table_name(del)?;
        if self.active_txn.is_some() {
            let prev_staged = self.active_txn.as_ref().unwrap().staged.clone();
            let res = self.exec_delete_in_active_txn(&table_name, del).await;
            if res.is_err() {
                if let Some(txn) = self.active_txn.as_mut() {
                    txn.staged = prev_staged;
                }
            }
            res
        } else {
            let mut temp_txn = ActiveTxn::new(&self.engine.inner.store, TxnMode::ReadWrite)?;
            let res = self
                .exec_delete_on_txn(&table_name, del, &mut temp_txn)
                .await;
            match res {
                Ok(qr) => {
                    let catalog = CatalogSnapshot::load(&temp_txn.read_txn)?;
                    let commit_res = commit_active_txn(
                        &self.engine.inner.store,
                        &self.engine.inner.sync_coord,
                        &catalog,
                        temp_txn,
                    )
                    .await;
                    self.engine
                        .inner
                        .local_locks
                        .release_session(self.session_id);
                    commit_res?;
                    Ok(qr)
                }
                Err(e) => {
                    for lease in &temp_txn.sync_leases {
                        self.engine.inner.sync_coord.release_lock(lease).await;
                    }
                    self.engine
                        .inner
                        .local_locks
                        .release_session(self.session_id);
                    Err(e)
                }
            }
        }
    }

    async fn exec_delete_in_active_txn(
        &mut self,
        table_name: &str,
        del: &Delete,
    ) -> SqlResult<QueryResult> {
        let mut txn = self.active_txn.take().unwrap();
        let res = self.exec_delete_on_txn(table_name, del, &mut txn).await;
        self.active_txn = Some(txn);
        res
    }

    async fn exec_delete_on_txn(
        &self,
        table_name: &str,
        del: &Delete,
        txn: &mut ActiveTxn<P>,
    ) -> SqlResult<QueryResult> {
        let catalog = CatalogSnapshot::load(&txn.read_txn)?;
        let schema = catalog.get_table(table_name)?.clone();
        txn.check_and_bind_table(&schema, true)?;

        let pins_pk = del
            .selection
            .as_ref()
            .is_some_and(|w| where_pins_pk(&schema, w));
        if schema.table_type == TableType::Sync && !pins_pk {
            ensure_sync_lock(
                &self.engine.inner.sync_coord,
                &self.engine.inner.local_locks,
                self.session_id,
                txn,
                table_row_prefix(TableType::Sync, schema.tid),
                self.lock_ttl(),
            )
            .await?;
        }

        let pk_select_list: String = schema
            .pk_columns
            .iter()
            .map(|cid| quote_ident(&schema.column_by_cid(*cid).unwrap().name))
            .collect::<Vec<_>>()
            .join(", ");
        let mut select_sql = format!("SELECT {pk_select_list} FROM {}", quote_ident(&schema.name));
        if let Some(ref pred) = del.selection {
            select_sql.push_str(&format!(" WHERE {pred}"));
        }

        let ctx = build_df_context(
            &catalog,
            Arc::clone(&txn.read_txn),
            txn.memo_snapshot.clone(),
            Some(&txn.staged),
            self.pushdown_enabled(),
            schema.has_hidden_pk,
        )?;
        let qr = execute_df_sql(&ctx, &select_sql).await?;
        let pk_rows = qr.rows()?;

        let mut pks_to_delete = Vec::with_capacity(pk_rows.len());
        for row in pk_rows {
            let mut typed_pks = Vec::with_capacity(schema.pk_columns.len());
            for (&cid, v) in schema.pk_columns.iter().zip(row.into_iter()) {
                let col = schema.column_by_cid(cid).unwrap();
                typed_pks.push(v.cast_to(col.sql_type)?);
            }
            pks_to_delete.push(encode_composite_ord(&typed_pks));
        }

        if schema.table_type == TableType::Sync {
            for pk_ord in &pks_to_delete {
                let pref = sync_lock_prefix_for_row(schema.tid, pk_ord)?;
                ensure_sync_lock(
                    &self.engine.inner.sync_coord,
                    &self.engine.inner.local_locks,
                    self.session_id,
                    txn,
                    pref,
                    self.lock_ttl(),
                )
                .await?;
            }
        }

        let count = pks_to_delete.len() as u64;
        for pk_ord in pks_to_delete {
            stage_delete(&schema, txn, pk_ord);
        }
        Ok(QueryResult::empty(count))
    }

    async fn exec_update(&mut self, upd: &Update) -> SqlResult<QueryResult> {
        let table_name = extract_update_table_name(upd)?;
        if self.active_txn.is_some() {
            let prev_staged = self.active_txn.as_ref().unwrap().staged.clone();
            let res = self.exec_update_in_active_txn(&table_name, upd).await;
            if res.is_err() {
                if let Some(txn) = self.active_txn.as_mut() {
                    txn.staged = prev_staged;
                }
            }
            res
        } else {
            let mut temp_txn = ActiveTxn::new(&self.engine.inner.store, TxnMode::ReadWrite)?;
            let res = self
                .exec_update_on_txn(&table_name, upd, &mut temp_txn)
                .await;
            match res {
                Ok(qr) => {
                    let catalog = CatalogSnapshot::load(&temp_txn.read_txn)?;
                    let commit_res = commit_active_txn(
                        &self.engine.inner.store,
                        &self.engine.inner.sync_coord,
                        &catalog,
                        temp_txn,
                    )
                    .await;
                    self.engine
                        .inner
                        .local_locks
                        .release_session(self.session_id);
                    commit_res?;
                    Ok(qr)
                }
                Err(e) => {
                    for lease in &temp_txn.sync_leases {
                        self.engine.inner.sync_coord.release_lock(lease).await;
                    }
                    self.engine
                        .inner
                        .local_locks
                        .release_session(self.session_id);
                    Err(e)
                }
            }
        }
    }

    async fn exec_update_in_active_txn(
        &mut self,
        table_name: &str,
        upd: &Update,
    ) -> SqlResult<QueryResult> {
        let mut txn = self.active_txn.take().unwrap();
        let res = self.exec_update_on_txn(table_name, upd, &mut txn).await;
        self.active_txn = Some(txn);
        res
    }

    async fn exec_update_on_txn(
        &self,
        table_name: &str,
        upd: &Update,
        txn: &mut ActiveTxn<P>,
    ) -> SqlResult<QueryResult> {
        let catalog = CatalogSnapshot::load(&txn.read_txn)?;
        let schema = catalog.get_table(table_name)?.clone();
        txn.check_and_bind_table(&schema, true)?;

        // Map assignments to ColumnId -> Expr string
        let mut assign_map: HashMap<ColumnId, String> = HashMap::new();
        let mut modified_cids: Vec<ColumnId> = Vec::new();
        for assign in &upd.assignments {
            let col_name = match &assign.target {
                AssignmentTarget::ColumnName(obj) => normalize_object_name(obj)?,
                other => {
                    return Err(SqlError::Unsupported(format!(
                        "unsupported UPDATE target: {other}"
                    )));
                }
            };
            let col = schema
                .column_by_name(&col_name)
                .ok_or_else(|| SqlError::ColumnNotFound(col_name))?;
            assign_map.insert(col.cid, assign.value.to_string());
            if !modified_cids.contains(&col.cid) {
                modified_cids.push(col.cid);
            }
        }

        let pins_pk = upd
            .selection
            .as_ref()
            .is_some_and(|w| where_pins_pk(&schema, w));
        let mutates_pk = modified_cids.iter().any(|c| schema.pk_columns.contains(c));

        // Acquire table-level lock on SYNC if WHERE does not pin PK or if PK itself is mutated
        if schema.table_type == TableType::Sync && (!pins_pk || mutates_pk) {
            ensure_sync_lock(
                &self.engine.inner.sync_coord,
                &self.engine.inner.local_locks,
                self.session_id,
                txn,
                table_row_prefix(TableType::Sync, schema.tid),
                self.lock_ttl(),
            )
            .await?;
        }

        // Build Halloween-safe snapshot SELECT evaluating all old PKs + new column expressions
        let mut proj_items = Vec::new();
        for (i, &cid) in schema.pk_columns.iter().enumerate() {
            let col = schema.column_by_cid(cid).unwrap();
            proj_items.push(format!("{} AS __old_pk_{i}", quote_ident(&col.name)));
        }
        for (i, col) in schema.columns.iter().enumerate() {
            if let Some(expr_str) = assign_map.get(&col.cid) {
                proj_items.push(format!("({expr_str}) AS __new_col_{i}"));
            } else {
                proj_items.push(format!("{} AS __new_col_{i}", quote_ident(&col.name)));
            }
        }
        let mut select_sql = format!(
            "SELECT {} FROM {}",
            proj_items.join(", "),
            quote_ident(&schema.name)
        );
        if let Some(ref pred) = upd.selection {
            select_sql.push_str(&format!(" WHERE {pred}"));
        }

        let ctx = build_df_context(
            &catalog,
            Arc::clone(&txn.read_txn),
            txn.memo_snapshot.clone(),
            Some(&txn.staged),
            self.pushdown_enabled(),
            schema.has_hidden_pk,
        )?;
        let qr = execute_df_sql(&ctx, &select_sql).await?;
        let eval_rows = qr.rows()?;

        let pk_len = schema.pk_columns.len();
        let mut old_pk_set: HashSet<String> = HashSet::with_capacity(eval_rows.len());
        let mut new_pk_set: HashSet<String> = HashSet::with_capacity(eval_rows.len());
        let mut updates: Vec<(String, String, BTreeMap<ColumnId, SqlValue>)> =
            Vec::with_capacity(eval_rows.len());

        for row in eval_rows {
            let mut old_pk_vals = Vec::with_capacity(pk_len);
            for (i, &cid) in schema.pk_columns.iter().enumerate() {
                let col = schema.column_by_cid(cid).unwrap();
                old_pk_vals.push(row[i].cast_to(col.sql_type)?);
            }
            let old_pk_ord = encode_composite_ord(&old_pk_vals);
            old_pk_set.insert(old_pk_ord.clone());

            let mut new_cols = BTreeMap::new();
            for (i, col) in schema.columns.iter().enumerate() {
                let raw_val = &row[pk_len + i];
                let coerced = raw_val.cast_to(col.sql_type)?;
                if !col.nullable && coerced.is_null() {
                    return Err(SqlError::ConstraintViolation(format!(
                        "NOT NULL constraint failed: {}.{}",
                        schema.name, col.name
                    )));
                }
                new_cols.insert(col.cid, coerced);
            }

            let new_pk_vals: Vec<SqlValue> = schema
                .pk_columns
                .iter()
                .map(|cid| new_cols.get(cid).cloned().unwrap_or(SqlValue::Null))
                .collect();
            let new_pk_ord = encode_composite_ord(&new_pk_vals);

            // Validate key length limit
            match schema.table_type {
                TableType::Crdt => {
                    encode_crdt_presence_key(schema.tid, &new_pk_ord)?;
                    for col in &schema.columns {
                        if !col.is_pk {
                            encode_crdt_col_key(schema.tid, &new_pk_ord, col.cid)?;
                        }
                    }
                }
                other => {
                    encode_row_key(other, schema.tid, &new_pk_ord)?;
                }
            }

            if !new_pk_set.insert(new_pk_ord.clone()) {
                return Err(SqlError::ConstraintViolation(format!(
                    "duplicate primary key in UPDATE on table '{}'",
                    schema.name
                )));
            }
            updates.push((old_pk_ord, new_pk_ord, new_cols));
        }

        // Acquire row-level locks on SYNC for matched rows when WHERE pinned PK
        if schema.table_type == TableType::Sync {
            for (old_pk, new_pk, _) in &updates {
                for pk in [old_pk, new_pk] {
                    let pref = sync_lock_prefix_for_row(schema.tid, pk)?;
                    ensure_sync_lock(
                        &self.engine.inner.sync_coord,
                        &self.engine.inner.local_locks,
                        self.session_id,
                        txn,
                        pref,
                        self.lock_ttl(),
                    )
                    .await?;
                }
            }
        }

        // Check for collisions with existing rows outside the migration set
        let existing_rows: Vec<Option<crate::txn::MaterializedRow>> = {
            let reader = RowReader {
                read_txn: &txn.read_txn,
                memo_snapshot: txn.memo_snapshot.as_deref(),
                overlay: txn.staged.get(&schema.tid),
            };
            for (old_pk, new_pk, _) in &updates {
                if new_pk != old_pk && !old_pk_set.contains(new_pk) {
                    if reader.get_row(&schema, new_pk, false)?.is_some() {
                        return Err(SqlError::ConstraintViolation(format!(
                            "PRIMARY KEY collision during UPDATE on table '{}'",
                            schema.name
                        )));
                    }
                }
            }
            let need_doc = schema.table_type == TableType::Docs;
            let mut rows = Vec::with_capacity(updates.len());
            for (old_pk, _, _) in &updates {
                rows.push(reader.get_row(&schema, old_pk, need_doc)?);
            }
            rows
        };

        let peer = self.engine.inner.store.peer_id().clone();
        let count = updates.len() as u64;

        // Phase 1: delete moved old PKs first
        for (old_pk, new_pk, _) in &updates {
            if old_pk != new_pk {
                stage_delete(&schema, txn, old_pk.clone());
            }
        }

        // Phase 2: apply updates or moved inserts
        for ((old_pk, new_pk, new_cols), existing_opt) in
            updates.into_iter().zip(existing_rows.into_iter())
        {
            if old_pk != new_pk {
                let unknown = existing_opt
                    .map(|e| e.unknown_cols)
                    .unwrap_or_default();
                stage_insert_with_unknown(&peer, &schema, txn, new_pk, new_cols, unknown)?;
            } else if let Some(existing) = existing_opt {
                stage_update(
                    &peer,
                    &schema,
                    txn,
                    old_pk,
                    &existing,
                    new_cols,
                    &modified_cids,
                )?;
            }
        }

        Ok(QueryResult::empty(count))
    }
}

// ============================================================================
// Helpers: DataFusion context building, SQL AST utilities, parameter binding
// ============================================================================

fn build_df_context<P: PeerId>(
    catalog: &CatalogSnapshot,
    read_txn: Arc<ReadTxn<P>>,
    memo_snapshot: Option<Arc<BTreeMap<String, slfdb_core::StoredRecord<P>>>>,
    staged: Option<&BTreeMap<TableId, crate::txn::TableWriteOverlay>>,
    enable_pushdown: bool,
    include_hidden_pk: bool,
) -> SqlResult<SessionContext> {
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_information_schema(false);
    let state = datafusion::execution::session_state::SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_physical_optimizer_rule(Arc::new(CheckedArithmeticRule))
        .build();
    let ctx = SessionContext::new_with_state(state);
    for schema in catalog.tables_by_name.values() {
        let indexes = catalog.get_indexes(schema.tid).to_vec();
        let overlay = staged
            .and_then(|m| m.get(&schema.tid))
            .map(|ov| Arc::new(ov.clone()));
        let mut provider = SlfdbTableProvider::new(
            schema.clone(),
            indexes,
            Arc::clone(&read_txn),
            memo_snapshot.clone(),
            overlay,
            enable_pushdown,
        );
        if include_hidden_pk {
            provider = provider.with_hidden_pk();
        }
        ctx.register_table(TableReference::bare(schema.name.clone()), Arc::new(provider))?;
    }
    Ok(ctx)
}

async fn execute_df_sql(ctx: &SessionContext, sql: &str) -> SqlResult<QueryResult> {
    let df = ctx.sql(sql).await?;
    let schema = Arc::new(df.schema().as_arrow().clone());
    let batches = df.collect().await?;
    Ok(QueryResult {
        schema,
        batches,
        rows_affected: 0,
    })
}

fn split_leading_pragma(sql: &str) -> Option<(&str, &str)> {
    let trimmed = sql.trim_start();
    if trimmed.len() < 6 || !trimmed[..6].eq_ignore_ascii_case("PRAGMA") {
        return None;
    }
    if trimmed.len() > 6 && !trimmed.as_bytes()[6].is_ascii_whitespace() {
        return None;
    }
    // Find first semicolon outside single/double quotes.
    let mut in_single = false;
    let mut in_double = false;
    for (idx, ch) in trimmed.char_indices() {
        match ch {
            '\'' if !in_double => in_single = !in_single,
            '"' if !in_single => in_double = !in_double,
            ';' if !in_single && !in_double => {
                return Some((&trimmed[..idx], &trimmed[idx + 1..]));
            }
            _ => {}
        }
    }
    Some((trimmed, ""))
}

fn parse_pragma_bool(raw: &str) -> SqlResult<bool> {
    let cleaned = raw
        .trim()
        .trim_matches('\'')
        .trim_matches('"')
        .trim();
    match cleaned.to_ascii_lowercase().as_str() {
        "true" | "on" | "1" | "yes" => Ok(true),
        "false" | "off" | "0" | "no" => Ok(false),
        other => Err(SqlError::InvalidDdl(format!(
            "invalid boolean value '{other}' for PRAGMA allow_destructive_ddl; expected true/false/ON/OFF/1/0"
        ))),
    }
}

fn quote_ident(name: &str) -> String {
    format!(r#""{}""#, name.replace('"', r#""""#))
}

fn extract_delete_table_name(del: &Delete) -> SqlResult<String> {
    let tables = match &del.from {
        FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
    };
    let first = tables
        .first()
        .ok_or_else(|| SqlError::SqlParse("DELETE missing target table".into()))?;
    match &first.relation {
        TableFactor::Table { name, .. } => normalize_object_name(name),
        other => Err(SqlError::Unsupported(format!(
            "unsupported DELETE target: {other}"
        ))),
    }
}

fn extract_update_table_name(upd: &Update) -> SqlResult<String> {
    match &upd.table.relation {
        TableFactor::Table { name, .. } => normalize_object_name(name),
        other => Err(SqlError::Unsupported(format!(
            "unsupported UPDATE target: {other}"
        ))),
    }
}

/// Check whether a WHERE expression constrains every PK column via equality or IN.
fn where_pins_pk(schema: &TableSchema, expr: &SqlExpr) -> bool {
    if schema.has_hidden_pk || schema.pk_columns.is_empty() {
        return false;
    }
    let mut pinned: HashSet<String> = HashSet::new();
    collect_pinned_columns(expr, &mut pinned);
    schema
        .pk_columns
        .iter()
        .all(|cid| schema.column_by_cid(*cid).is_some_and(|c| pinned.contains(&c.name)))
}

fn collect_pinned_columns(expr: &SqlExpr, pinned: &mut HashSet<String>) {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            collect_pinned_columns(left, pinned);
            collect_pinned_columns(right, pinned);
        }
        SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            if let Some(col) = expr_as_col_name(left) {
                if is_simple_literal(right) {
                    pinned.insert(col);
                }
            } else if let Some(col) = expr_as_col_name(right) {
                if is_simple_literal(left) {
                    pinned.insert(col);
                }
            }
        }
        SqlExpr::InList {
            expr,
            list,
            negated: false,
        } => {
            if let Some(col) = expr_as_col_name(expr) {
                if !list.is_empty() && list.iter().all(is_simple_literal) {
                    pinned.insert(col);
                }
            }
        }
        SqlExpr::Nested(inner) => collect_pinned_columns(inner, pinned),
        _ => {}
    }
}

fn expr_as_col_name(expr: &SqlExpr) -> Option<String> {
    match expr {
        SqlExpr::Identifier(id) => Some(normalize_ident(id)),
        SqlExpr::CompoundIdentifier(ids) => ids.last().map(normalize_ident),
        _ => None,
    }
}

fn is_simple_literal(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Value(_) => true,
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus | UnaryOperator::Plus,
            expr,
        } => matches!(expr.as_ref(), SqlExpr::Value(_)),
        _ => false,
    }
}

/// Collect all referenced table names from a Query AST (for ReadWrite transaction binding).
fn collect_query_tables(query: &Query, out: &mut Vec<String>) {
    struct TableCollector<'a> {
        out: &'a mut Vec<String>,
    }
    impl<'a> datafusion::sql::sqlparser::ast::Visitor for TableCollector<'a> {
        type Break = ();
        fn pre_visit_relation(&mut self, relation: &ObjectName) -> std::ops::ControlFlow<()> {
            if let Ok(name) = normalize_object_name(relation) {
                if !self.out.contains(&name) {
                    self.out.push(name);
                }
            }
            std::ops::ControlFlow::Continue(())
        }
    }
    use datafusion::sql::sqlparser::ast::Visit;
    let mut collector = TableCollector { out };
    let _ = query.visit(&mut collector);
}

/// Safe AST-level parameter binding ($1, $2, ... or ?) replacing placeholders with typed literals.
fn bind_params_in_statement(stmt: &mut Statement, params: &[SqlValue]) -> SqlResult<()> {
    struct ParamBinder<'a> {
        params: &'a [SqlValue],
        next_qmark: usize,
        err: Option<SqlError>,
    }
    impl<'a> VisitorMut for ParamBinder<'a> {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> std::ops::ControlFlow<()> {
            if let SqlExpr::Value(ValueWithSpan {
                value: SqlParserValue::Placeholder(ph),
                ..
            }) = expr
            {
                let idx = if ph == "?" {
                    let i = self.next_qmark;
                    self.next_qmark += 1;
                    i
                } else if let Some(num_str) = ph.strip_prefix('$') {
                    match num_str.parse::<usize>() {
                        Ok(n) if n >= 1 => n - 1,
                        _ => {
                            self.err = Some(SqlError::SqlParse(format!(
                                "invalid placeholder '{ph}'"
                            )));
                            return std::ops::ControlFlow::Break(());
                        }
                    }
                } else {
                    self.err = Some(SqlError::SqlParse(format!(
                        "unsupported placeholder '{ph}'"
                    )));
                    return std::ops::ControlFlow::Break(());
                };
                let Some(val) = self.params.get(idx) else {
                    self.err = Some(SqlError::SqlParse(format!(
                        "missing parameter for placeholder '{ph}' (index {idx})"
                    )));
                    return std::ops::ControlFlow::Break(());
                };
                *expr = sql_value_to_ast_expr(val);
            }
            std::ops::ControlFlow::Continue(())
        }
    }
    let mut binder = ParamBinder {
        params,
        next_qmark: 0,
        err: None,
    };
    let _ = stmt.visit(&mut binder);
    if let Some(e) = binder.err {
        return Err(e);
    }
    Ok(())
}

fn sql_value_to_ast_expr(val: &SqlValue) -> SqlExpr {
    let wrap = |v: SqlParserValue| SqlExpr::Value(ValueWithSpan::from(v));
    match val {
        SqlValue::Null => wrap(SqlParserValue::Null),
        SqlValue::Bool(b) => wrap(SqlParserValue::Boolean(*b)),
        SqlValue::Int8(v) => signed_int_ast(*v as i64),
        SqlValue::Int16(v) => signed_int_ast(*v as i64),
        SqlValue::Int32(v) => signed_int_ast(*v as i64),
        SqlValue::Int64(v) => signed_int_ast(*v),
        SqlValue::UInt8(v) => wrap(SqlParserValue::Number(v.to_string(), false)),
        SqlValue::UInt16(v) => wrap(SqlParserValue::Number(v.to_string(), false)),
        SqlValue::UInt32(v) => wrap(SqlParserValue::Number(v.to_string(), false)),
        SqlValue::UInt64(v) => wrap(SqlParserValue::Number(v.to_string(), false)),
        SqlValue::Float32(v) => wrap(SqlParserValue::Number(v.to_string(), false)),
        SqlValue::Float64(v) => wrap(SqlParserValue::Number(v.to_string(), false)),
        SqlValue::Date32(v) => {
            let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
            let d = epoch + chrono::Duration::days(*v as i64);
            wrap(SqlParserValue::SingleQuotedString(d.format("%Y-%m-%d").to_string()))
        }
        SqlValue::TimestampMicros(v) => {
            let dt = chrono::DateTime::from_timestamp_micros(*v)
                .map(|d| d.naive_utc().format("%Y-%m-%d %H:%M:%S%.6f").to_string())
                .unwrap_or_default();
            wrap(SqlParserValue::SingleQuotedString(dt))
        }
        SqlValue::Uuid(b) => {
            wrap(SqlParserValue::SingleQuotedString(uuid::Uuid::from_bytes(*b).to_string()))
        }
        SqlValue::Text(s) | SqlValue::Json(s) => wrap(SqlParserValue::SingleQuotedString(s.clone())),
        SqlValue::Binary(b) => {
            let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
            wrap(SqlParserValue::HexStringLiteral(hex))
        }
    }
}

fn signed_int_ast(v: i64) -> SqlExpr {
    if v < 0 {
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: Box::new(SqlExpr::Value(ValueWithSpan::from(
                SqlParserValue::Number(v.unsigned_abs().to_string(), false),
            ))),
        }
    } else {
        SqlExpr::Value(ValueWithSpan::from(SqlParserValue::Number(
            v.to_string(),
            false,
        )))
    }
}

#[derive(Debug)]
struct CheckedArithmeticRule;

fn enable_checked_overflow(
    expr: Arc<dyn datafusion::physical_expr::PhysicalExpr>,
) -> datafusion::common::Result<Arc<dyn datafusion::physical_expr::PhysicalExpr>> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::BinaryExpr;

    let res = expr.transform_up(|node| {
        let any_ref: &dyn std::any::Any = node.as_ref();
        if let Some(bin) = any_ref.downcast_ref::<BinaryExpr>() {
            if matches!(bin.op(), Operator::Plus | Operator::Minus | Operator::Multiply) {
                let checked = BinaryExpr::new(
                    Arc::clone(bin.left()),
                    *bin.op(),
                    Arc::clone(bin.right()),
                )
                .with_fail_on_overflow(true);
                return Ok(Transformed::yes(Arc::new(checked)));
            }
        }
        Ok(Transformed::no(node))
    })?;
    Ok(res.data)
}

impl datafusion::physical_optimizer::PhysicalOptimizerRule for CheckedArithmeticRule {
    fn optimize(
        &self,
        plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        _config: &datafusion::config::ConfigOptions,
    ) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        use datafusion::common::tree_node::{Transformed, TreeNode};
        use datafusion::physical_plan::ExecutionPlan;
        use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
        use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};

        let transformed = plan.transform_up(|node| {
            let any_ref: &dyn std::any::Any = node.as_ref();
            if let Some(proj) = any_ref.downcast_ref::<ProjectionExec>() {
                let new_exprs: Vec<ProjectionExpr> = proj
                    .expr()
                    .iter()
                    .map(|pe| {
                        Ok(ProjectionExpr {
                            expr: enable_checked_overflow(Arc::clone(&pe.expr))?,
                            alias: pe.alias.clone(),
                        })
                    })
                    .collect::<datafusion::common::Result<_>>()?;
                let new_proj = ProjectionExec::try_new(new_exprs, Arc::clone(proj.input()))?;
                return Ok(Transformed::yes(Arc::new(new_proj)));
            }
            if let Some(filter) = any_ref.downcast_ref::<FilterExec>() {
                let new_pred = enable_checked_overflow(Arc::clone(filter.predicate()))?;
                let mut builder = FilterExecBuilder::new(new_pred, Arc::clone(filter.input()))
                    .with_batch_size(filter.batch_size())
                    .with_default_selectivity(filter.default_selectivity())
                    .with_fetch(filter.fetch());
                if let Some(proj) = filter.projection() {
                    builder = builder.apply_projection_by_ref(Some(proj))?;
                }
                return Ok(Transformed::yes(Arc::new(builder.build()?)));
            }
            Ok(Transformed::no(node))
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &str {
        "slfdb_checked_arithmetic"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
