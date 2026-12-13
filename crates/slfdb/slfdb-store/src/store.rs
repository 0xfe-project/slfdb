use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, TableError};
use serde::{Deserialize, Serialize};
use slfdb_core::{
    Changeset, ChangesetOp, HlcClock, Key, KeyPrefix, KeyPrefixFilter, MergeDecision,
    MvRegisterState, PeerId, RecordMeta, RecordValue, StoredRecord, ValueOrTombstone,
    merge_doc_updates, merge_lww, merge_mv_register,
};
use tokio::sync::{Notify, mpsc, oneshot};

use crate::backend::{QuotaStorageBackend, RawStorageBackend, RedbBackendAdapter};
use crate::codec::{decode_record, encode_record, record_fingerprint};
use crate::error::{
    StoreError, map_commit_error, map_db_error, map_storage_error, map_table_error, map_txn_error,
};

const RECORDS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("slfdb_records");
const META_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("slfdb_meta");
const MAX_FENCING_KEY: &str = "max_fencing_token";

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
    pub kept_local: usize,
}

#[derive(Debug, Clone)]
enum OptimisticOp {
    PutCrdtLww { key: Key, value: Vec<u8> },
    DeleteCrdtLww { key: Key },
    PutCrdtMv { key: Key, value: ValueOrTombstone },
    ApplyDocUpdate { key: Key, update: Vec<u8> },
    PutLocal { key: Key, value: Vec<u8> },
    DeleteLocal { key: Key },
    PutMemo { key: Key, value: Vec<u8> },
    DeleteMemo { key: Key },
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
}

/// Lock-free snapshot read transaction over both persistent `redb` state and in-memory `memo:` state.
pub struct ReadTxn<P: PeerId> {
    read_txn: redb::ReadTransaction,
    memo_snapshot: BTreeMap<Key, StoredRecord<P>>,
}

impl<P: PeerId> ReadTxn<P> {
    pub fn get(&self, key: &Key) -> Result<Option<StoredRecord<P>>, StoreError> {
        if key.is_memory_only() {
            return Ok(self.memo_snapshot.get(key).cloned());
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
            RecordValue::MvRegister(mv) => mv.live_values().into_iter().next().map(|s| s.to_vec()),
        })
    }

    pub fn scan_prefix(&self, filter: &KeyPrefixFilter) -> Result<Vec<StoredRecord<P>>, StoreError> {
        let mut out = Vec::new();
        if filter.prefix().is_memory_only() {
            for (k, v) in &self.memo_snapshot {
                if filter.matches(k) {
                    out.push(v.clone());
                }
            }
            return Ok(out);
        }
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
            out.push(decode_record(k_str, v_guard.value())?);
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
            let rec = decode_record(k_str, v_guard.value())?;
            if rec.key.is_synced() {
                out.push(rec);
            }
        }
        Ok(out)
    }

    pub fn range_fingerprint(
        &self,
        start_inclusive: Option<&str>,
        end_exclusive: Option<&str>,
    ) -> Result<RangeFingerprint, StoreError> {
        let records = self.scan_synced_range(start_inclusive, end_exclusive)?;
        let mut fp = RangeFingerprint::default();
        for rec in &records {
            fp.xor_in(record_fingerprint(rec));
        }
        Ok(fp)
    }

    pub fn synced_keys_in_range(
        &self,
        start_inclusive: Option<&str>,
        end_exclusive: Option<&str>,
    ) -> Result<Vec<String>, StoreError> {
        let records = self.scan_synced_range(start_inclusive, end_exclusive)?;
        Ok(records.into_iter().map(|r| r.key.as_str().to_string()).collect())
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
            out.push(decode_record(k_guard.value(), v_guard.value())?);
        }
        Ok(out)
    }

    pub fn max_fencing_token(&self) -> Result<u64, StoreError> {
        let table = match self.read_txn.open_table(META_TABLE) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(0),
            Err(e) => return Err(map_table_error(e)),
        };
        let Some(guard) = table.get(MAX_FENCING_KEY).map_err(map_storage_error)? else {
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
}

/// Optimistic write transaction for `docs:`, `crdt:`, `locl:`, and `memo:` keys.
/// Rejects `sync:` keys with `StoreError::TxnModeMismatch`.
pub struct OptimisticTxn<P: PeerId> {
    store: KvStore<P>,
    ops: Vec<OptimisticOp>,
}

impl<P: PeerId> OptimisticTxn<P> {
    pub fn put_crdt_lww(&mut self, key: Key, value: Vec<u8>) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Crdt {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(crdt:)",
            });
        }
        self.ops.push(OptimisticOp::PutCrdtLww { key, value });
        Ok(self)
    }

    pub fn delete_crdt_lww(&mut self, key: Key) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Crdt {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(crdt:)",
            });
        }
        self.ops.push(OptimisticOp::DeleteCrdtLww { key });
        Ok(self)
    }

    pub fn put_crdt_mv(&mut self, key: Key, value: ValueOrTombstone) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Crdt {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(crdt:)",
            });
        }
        self.ops.push(OptimisticOp::PutCrdtMv { key, value });
        Ok(self)
    }

    pub fn apply_doc_update(&mut self, key: Key, update: Vec<u8>) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Docs {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(docs:)",
            });
        }
        self.ops.push(OptimisticOp::ApplyDocUpdate { key, update });
        Ok(self)
    }

    pub fn put_local(&mut self, key: Key, value: Vec<u8>) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Locl {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(locl:)",
            });
        }
        self.ops.push(OptimisticOp::PutLocal { key, value });
        Ok(self)
    }

    pub fn delete_local(&mut self, key: Key) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Locl {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(locl:)",
            });
        }
        self.ops.push(OptimisticOp::DeleteLocal { key });
        Ok(self)
    }

    pub fn put_memo(&mut self, key: Key, value: Vec<u8>) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Memo {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(memo:)",
            });
        }
        self.ops.push(OptimisticOp::PutMemo { key, value });
        Ok(self)
    }

    pub fn delete_memo(&mut self, key: Key) -> Result<&mut Self, StoreError> {
        if key.prefix() != KeyPrefix::Memo {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "OptimisticTxn(memo:)",
            });
        }
        self.ops.push(OptimisticOp::DeleteMemo { key });
        Ok(self)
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
}

impl<P: PeerId> PessimisticTxn<P> {
    pub fn set(&mut self, key: Key, value: Vec<u8>) -> Result<&mut Self, StoreError> {
        self.validate_key(&key)?;
        self.ops.push(ChangesetOp::Set { key, value });
        Ok(self)
    }

    pub fn delete(&mut self, key: Key) -> Result<&mut Self, StoreError> {
        self.validate_key(&key)?;
        self.ops.push(ChangesetOp::Delete { key });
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
        Ok(())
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

/// Default maximum number of queued write commands coalesced into a single redb commit.
pub const DEFAULT_MAX_BATCH_SIZE: usize = 128;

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

struct WriterHandle<P: PeerId> {
    tx: Option<mpsc::Sender<WriteCmd<P>>>,
    join: Mutex<Option<std::thread::JoinHandle<()>>>,
    #[cfg(test)]
    exited: Arc<std::sync::atomic::AtomicBool>,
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
    memo: Arc<RwLock<BTreeMap<Key, StoredRecord<P>>>>,
    writer: Arc<WriterHandle<P>>,
    listeners: Arc<RwLock<Vec<ChangeListener<P>>>>,
    stats: Arc<WriterStatsInner>,
    in_flight: Arc<AtomicUsize>,
    write_started: Arc<Notify>,
}

impl<P: PeerId> Clone for KvStore<P> {
    fn clone(&self) -> Self {
        Self {
            db: Arc::clone(&self.db),
            clock: Arc::clone(&self.clock),
            memo: Arc::clone(&self.memo),
            writer: Arc::clone(&self.writer),
            listeners: Arc::clone(&self.listeners),
            stats: Arc::clone(&self.stats),
            in_flight: Arc::clone(&self.in_flight),
            write_started: Arc::clone(&self.write_started),
        }
    }
}

impl<P: PeerId> KvStore<P> {
    pub fn open_file(path: impl AsRef<Path>, clock: Arc<HlcClock<P>>) -> Result<Self, StoreError> {
        let path_buf = path.as_ref().to_path_buf();
        let db = Database::create(&path_buf).map_err(map_db_error)?;
        let reopener: DbReopener = Arc::new(move || Database::create(&path_buf).map_err(map_db_error));
        Self::from_database_with_reopener(db, Some(reopener), clock, DEFAULT_MAX_BATCH_SIZE)
    }

    pub fn open_in_memory(clock: Arc<HlcClock<P>>) -> Result<Self, StoreError> {
        Self::open_with_backend(QuotaStorageBackend::new_unlimited(), clock)
    }

    pub fn open_with_backend<B: RawStorageBackend>(
        backend: B,
        clock: Arc<HlcClock<P>>,
    ) -> Result<Self, StoreError> {
        let shared = Arc::new(backend);
        let db = Database::builder()
            .create_with_backend(RedbBackendAdapter(Arc::clone(&shared)))
            .map_err(map_db_error)?;
        let reopener: DbReopener = Arc::new(move || {
            Database::builder()
                .create_with_backend(RedbBackendAdapter(Arc::clone(&shared)))
                .map_err(map_db_error)
        });
        Self::from_database_with_reopener(db, Some(reopener), clock, DEFAULT_MAX_BATCH_SIZE)
    }

    fn from_database_with_reopener(
        db: Database,
        reopener: Option<DbReopener>,
        clock: Arc<HlcClock<P>>,
        max_batch_size: usize,
    ) -> Result<Self, StoreError> {
        let max_batch_size = max_batch_size.max(1);
        // Only initialize tables if they do not exist yet, so reopening a full (ENOSPC) DB succeeds.
        let needs_init = {
            let rtxn = db.begin_read().map_err(map_txn_error)?;
            matches!(rtxn.open_table(RECORDS_TABLE), Err(TableError::TableDoesNotExist(_)))
        };
        if needs_init {
            let wtxn = db.begin_write().map_err(map_txn_error)?;
            {
                let _ = wtxn.open_table(RECORDS_TABLE).map_err(map_table_error)?;
                let _ = wtxn.open_table(META_TABLE).map_err(map_table_error)?;
            }
            wtxn.commit().map_err(map_commit_error)?;
        }

        let db = Arc::new(RwLock::new(Arc::new(db)));
        let memo = Arc::new(RwLock::new(BTreeMap::new()));
        let listeners: Arc<RwLock<Vec<ChangeListener<P>>>> = Arc::new(RwLock::new(Vec::new()));
        let stats = Arc::new(WriterStatsInner::default());
        let in_flight = Arc::new(AtomicUsize::new(0));
        let write_started = Arc::new(Notify::new());
        let (writer_tx, mut writer_rx) = mpsc::channel::<WriteCmd<P>>(1024);

        let actor_db = Arc::clone(&db);
        let actor_clock = Arc::clone(&clock);
        let actor_memo = Arc::clone(&memo);
        let actor_listeners = Arc::clone(&listeners);
        let actor_stats = Arc::clone(&stats);

        #[cfg(test)]
        let exited = Arc::new(std::sync::atomic::AtomicBool::new(false));
        #[cfg(test)]
        let actor_exited = Arc::clone(&exited);

        let join_handle = std::thread::Builder::new()
            .name("slfdb-writer".to_string())
            .spawn(move || {
                #[cfg(test)]
                struct ThreadExitGuard(Arc<std::sync::atomic::AtomicBool>);
                #[cfg(test)]
                impl Drop for ThreadExitGuard {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::SeqCst);
                    }
                }
                #[cfg(test)]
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
                    execute_batch(
                        &actor_db,
                        reopener.as_ref(),
                        &mut needs_reopen,
                        &actor_clock,
                        &actor_memo,
                        &actor_listeners,
                        &actor_stats,
                        &mut batch,
                    );
                }
            })
            .map_err(|e| StoreError::Storage(format!("failed to spawn slfdb-writer thread: {e}")))?;

        let writer = Arc::new(WriterHandle {
            tx: Some(writer_tx),
            join: Mutex::new(Some(join_handle)),
            #[cfg(test)]
            exited,
        });

        Ok(Self {
            db,
            clock,
            memo,
            writer,
            listeners,
            stats,
            in_flight,
            write_started,
        })
    }

    fn writer_tx(&self) -> Result<&mpsc::Sender<WriteCmd<P>>, StoreError> {
        self.writer.tx.as_ref().ok_or(StoreError::ActorClosed)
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

    #[cfg(test)]
    pub(crate) fn writer_exited_flag(&self) -> Arc<std::sync::atomic::AtomicBool> {
        Arc::clone(&self.writer.exited)
    }

    pub fn clock(&self) -> &Arc<HlcClock<P>> {
        &self.clock
    }

    pub fn peer_id(&self) -> &P {
        self.clock.peer_id()
    }

    pub fn add_change_listener(&self, listener: ChangeListener<P>) {
        self.listeners
            .write()
            .expect("listeners lock poisoned")
            .push(listener);
    }

    /// Lock-free snapshot read transaction.
    pub fn begin_read(&self) -> Result<ReadTxn<P>, StoreError> {
        let db = Arc::clone(&self.db.read().expect("db lock poisoned"));
        let read_txn = db.begin_read().map_err(map_txn_error)?;
        let memo_snapshot = self.memo.read().expect("memo lock poisoned").clone();
        Ok(ReadTxn { read_txn, memo_snapshot })
    }

    pub fn begin_optimistic(&self) -> OptimisticTxn<P> {
        OptimisticTxn {
            store: self.clone(),
            ops: Vec::new(),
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
        })
    }

    pub fn get(&self, key: &Key) -> Result<Option<StoredRecord<P>>, StoreError> {
        self.begin_read()?.get(key)
    }

    pub fn put_memo_sync(&self, key: Key, value: Vec<u8>) -> Result<StoreChange<P>, StoreError> {
        if key.prefix() != KeyPrefix::Memo {
            return Err(StoreError::TxnModeMismatch {
                key: key.to_string(),
                prefix: key.prefix().to_string(),
                txn_mode: "memo",
            });
        }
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
            .expect("memo lock poisoned")
            .insert(key.clone(), record.clone());
        let change = StoreChange {
            key,
            record,
            is_remote: false,
        };
        notify_listeners(&self.listeners, std::slice::from_ref(&change));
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
            .expect("memo lock poisoned")
            .insert(key.clone(), record.clone());
        let change = StoreChange {
            key,
            record,
            is_remote: false,
        };
        notify_listeners(&self.listeners, std::slice::from_ref(&change));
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
        let records = self.all_synced_records()?;
        let mut hasher = blake3::Hasher::new();
        for rec in &records {
            hasher.update(&record_fingerprint(rec));
        }
        Ok(*hasher.finalize().as_bytes())
    }

    pub fn max_fencing_token(&self) -> Result<u64, StoreError> {
        self.begin_read()?.max_fencing_token()
    }
}

fn notify_listeners<P: PeerId>(
    listeners: &Arc<RwLock<Vec<ChangeListener<P>>>>,
    changes: &[StoreChange<P>],
) {
    if changes.is_empty() {
        return;
    }
    let cbs = listeners.read().expect("listeners lock poisoned").clone();
    for cb in cbs {
        cb(changes);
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
    }
}

fn execute_batch<P: PeerId>(
    db_slot: &Arc<RwLock<Arc<Database>>>,
    reopener: Option<&DbReopener>,
    needs_reopen: &mut bool,
    clock: &HlcClock<P>,
    memo: &Arc<RwLock<BTreeMap<Key, StoredRecord<P>>>>,
    listeners: &Arc<RwLock<Vec<ChangeListener<P>>>>,
    stats: &WriterStatsInner,
    batch: &mut Vec<WriteCmd<P>>,
) {
    if *needs_reopen {
        if let Some(reopen) = reopener {
            match reopen() {
                Ok(fresh) => {
                    *db_slot.write().expect("db lock poisoned") = Arc::new(fresh);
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
    let db = Arc::clone(&db_slot.read().expect("db lock poisoned"));
    let wtxn = match db.begin_write().map_err(map_txn_error) {
        Ok(t) => t,
        Err(storage_err) => {
            *needs_reopen = true;
            for cmd in batch.drain(..) {
                fail_cmd_with_storage(cmd, &storage_err);
            }
            return;
        }
    };

    let mut staged_replies: Vec<StagedReply<P>> = Vec::with_capacity(batch.len());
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
        let mut meta_table = match wtxn.open_table(META_TABLE).map_err(map_table_error) {
            Ok(t) => t,
            Err(err) => {
                batch_storage_err = Some(err);
                break 'txn;
            }
        };

        let initial_max_token = match meta_table.get(MAX_FENCING_KEY).map_err(map_storage_error) {
            Ok(Some(g)) if g.value().len() == 8 => {
                let mut arr = [0u8; 8];
                arr.copy_from_slice(g.value());
                u64::from_be_bytes(arr)
            }
            Ok(_) => 0,
            Err(err) => {
                batch_storage_err = Some(err);
                break 'txn;
            }
        };
        let mut batch_max_token = initial_max_token;

        let mut iter = batch.drain(..);
        while let Some(cmd) = iter.next() {
            match cmd {
                WriteCmd::CommitOptimistic { ops, reply } => {
                    match stage_optimistic(&table, clock, &ops) {
                        Ok(staged) => {
                            let mut wrote = false;
                            for (k, bytes) in &staged.encoded_writes {
                                if let Err(se) = table
                                    .insert(k.as_str(), bytes.as_slice())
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
                    match stage_apply_remote(&table, clock, records, batch_max_token) {
                        Ok(staged) => {
                            let mut wrote = false;
                            for (k, bytes) in &staged.encoded_writes {
                                if let Err(se) = table
                                    .insert(k.as_str(), bytes.as_slice())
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
                            if staged.new_max_token > batch_max_token {
                                batch_max_token = staged.new_max_token;
                                wrote = true;
                            }
                            if wrote {
                                any_disk_writes = true;
                                persisted_cmd_count += 1;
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
                    match stage_apply_pessimistic(&table, clock, &changeset, batch_max_token) {
                        Ok(staged) => {
                            let mut wrote = false;
                            for (k, bytes) in &staged.encoded_writes {
                                if let Err(se) = table
                                    .insert(k.as_str(), bytes.as_slice())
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
                            if staged.new_max_token > batch_max_token {
                                batch_max_token = staged.new_max_token;
                                wrote = true;
                            }
                            if wrote {
                                any_disk_writes = true;
                                persisted_cmd_count += 1;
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
    }

    if let Some(se) = batch_storage_err {
        // Drop wtxn without committing => full atomic rollback, no memo updates, no listeners.
        drop(wtxn);
        *needs_reopen = true;
        for cmd in batch.drain(..) {
            fail_cmd_with_storage(cmd, &se);
        }
        for sr in staged_replies {
            sr.fail_with_storage(&se);
        }
        return;
    }

    if any_disk_writes {
        if let Err(commit_err) = wtxn.commit().map_err(map_commit_error) {
            // Full rollback on commit error (e.g. ENOSPC): no memo updates, no listeners.
            *needs_reopen = true;
            for sr in staged_replies {
                sr.fail_with_storage(&commit_err);
            }
            return;
        }
        stats.record_commit(persisted_cmd_count);
    } else {
        drop(wtxn);
    }

    // Commit succeeded: apply staged memo updates and notify listeners strictly in batch order.
    for sr in staged_replies {
        match sr {
            StagedReply::Optimistic { reply, outcome } => match outcome {
                Ok((mut changes, memo_pending)) => {
                    if !memo_pending.is_empty() {
                        let mut g = memo.write().expect("memo lock poisoned");
                        for (k, rec) in memo_pending {
                            g.insert(k.clone(), rec.clone());
                            changes.push(StoreChange {
                                key: k,
                                record: rec,
                                is_remote: false,
                            });
                        }
                    }
                    notify_listeners(listeners, &changes);
                    let _ = reply.send(Ok(changes));
                }
                Err(e) => {
                    let _ = reply.send(Err(e));
                }
            },
            StagedReply::ApplyRemote { reply, outcome } => {
                if let Ok(ref report) = outcome {
                    notify_listeners(listeners, &report.changes);
                }
                let _ = reply.send(outcome);
            }
            StagedReply::ApplyPessimistic { reply, outcome } => {
                if let Ok(ref changes) = outcome {
                    notify_listeners(listeners, changes);
                }
                let _ = reply.send(outcome);
            }
            StagedReply::UpdateFencing { reply, outcome } => {
                let _ = reply.send(outcome);
            }
        }
    }
}

struct StagedOptimistic<P: PeerId> {
    encoded_writes: Vec<(String, Vec<u8>)>,
    disk_changes: Vec<StoreChange<P>>,
    memo_pending: Vec<(Key, StoredRecord<P>)>,
}

fn stage_optimistic<P: PeerId>(
    table: &redb::Table<&str, &[u8]>,
    clock: &HlcClock<P>,
    ops: &[OptimisticOp],
) -> Result<StagedOptimistic<P>, StoreError> {
    let mut overlay: BTreeMap<String, StoredRecord<P>> = BTreeMap::new();
    let mut encoded_writes: Vec<(String, Vec<u8>)> = Vec::new();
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
                overlay.insert(key.as_str().to_string(), rec.clone());
                encoded_writes.push((key.as_str().to_string(), encoded));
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
                overlay.insert(key.as_str().to_string(), rec.clone());
                encoded_writes.push((key.as_str().to_string(), encoded));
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
                overlay.insert(key.as_str().to_string(), rec.clone());
                encoded_writes.push((key.as_str().to_string(), encoded));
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
                    overlay.insert(key.as_str().to_string(), rec.clone());
                    encoded_writes.push((key.as_str().to_string(), encoded));
                    disk_changes.push(StoreChange {
                        key: key.clone(),
                        record: rec,
                        is_remote: false,
                    });
                }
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
                encoded_writes.push((key.as_str().to_string(), encoded));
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
                encoded_writes.push((key.as_str().to_string(), encoded));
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
    encoded_writes: Vec<(String, Vec<u8>)>,
    new_max_token: u64,
    report: ApplyReport<P>,
}

fn stage_apply_remote<P: PeerId>(
    table: &redb::Table<&str, &[u8]>,
    clock: &HlcClock<P>,
    records: Vec<StoredRecord<P>>,
    current_max_token: u64,
) -> Result<StagedRemote<P>, StoreError> {
    if records.is_empty() {
        return Ok(StagedRemote {
            encoded_writes: Vec::new(),
            new_max_token: current_max_token,
            report: ApplyReport {
                changes: Vec::new(),
                rejected_future_clock: 0,
                kept_local: 0,
            },
        });
    }

    let mut overlay: BTreeMap<String, StoredRecord<P>> = BTreeMap::new();
    let mut encoded_writes: Vec<(String, Vec<u8>)> = Vec::new();
    let mut rejected_future_clock = 0usize;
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
                continue;
            }
        }

        incoming.meta.updated_at_local_ms = clock.local_now_ms();
        let existing = read_existing_record::<P>(table, &overlay, &incoming.key)?;

        match incoming.key.prefix() {
            KeyPrefix::Crdt => match &incoming.value {
                RecordValue::Scalar(_) => match merge_lww(existing.as_ref(), incoming) {
                    MergeDecision::Accept(winner) => {
                        let encoded = encode_record(&winner)?;
                        overlay.insert(winner.key.as_str().to_string(), winner.clone());
                        encoded_writes.push((winner.key.as_str().to_string(), encoded));
                        pending_writes.push((winner.key.clone(), winner));
                    }
                    MergeDecision::KeepLocal => {
                        kept_local += 1;
                    }
                    MergeDecision::RejectedFutureClock { .. } => {
                        rejected_future_clock += 1;
                    }
                },
                RecordValue::MvRegister(inc_mv) => {
                    let local_mv = existing.as_ref().and_then(|r| r.value.as_mv());
                    let (merged_mv, changed) = merge_mv_register(local_mv, inc_mv);
                    if changed {
                        let merged_rec = StoredRecord {
                            key: incoming.key.clone(),
                            value: RecordValue::MvRegister(merged_mv),
                            meta: incoming.meta,
                        };
                        let encoded = encode_record(&merged_rec)?;
                        overlay.insert(merged_rec.key.as_str().to_string(), merged_rec.clone());
                        encoded_writes.push((merged_rec.key.as_str().to_string(), encoded));
                        pending_writes.push((merged_rec.key.clone(), merged_rec));
                    } else {
                        kept_local += 1;
                    }
                }
                RecordValue::Doc(_) => {
                    return Err(StoreError::TxnModeMismatch {
                        key: incoming.key.to_string(),
                        prefix: incoming.key.prefix().to_string(),
                        txn_mode: "remote crdt:",
                    });
                }
            },
            KeyPrefix::Docs => {
                let Some(inc_bytes) = incoming.value.as_doc() else {
                    return Err(StoreError::TxnModeMismatch {
                        key: incoming.key.to_string(),
                        prefix: incoming.key.prefix().to_string(),
                        txn_mode: "remote docs:",
                    });
                };
                let base_doc = existing.as_ref().and_then(|r| r.value.as_doc());
                let (merged_bytes, changed) = merge_doc_updates(base_doc, inc_bytes)?;
                if changed {
                    let merged_rec = StoredRecord {
                        key: incoming.key.clone(),
                        value: RecordValue::Doc(merged_bytes),
                        meta: incoming.meta,
                    };
                    let encoded = encode_record(&merged_rec)?;
                    overlay.insert(merged_rec.key.as_str().to_string(), merged_rec.clone());
                    encoded_writes.push((merged_rec.key.as_str().to_string(), encoded));
                    pending_writes.push((merged_rec.key.clone(), merged_rec));
                } else {
                    kept_local += 1;
                }
            }
            KeyPrefix::Sync => {
                // Pessimistic path: NEVER CRDT-merge! Strictly order by fencing_token.
                let inc_token = incoming.meta.fencing_token.unwrap_or(0);
                if let Some(cur) = existing {
                    let cur_token = cur.meta.fencing_token.unwrap_or(0);
                    if inc_token < cur_token {
                        kept_local += 1;
                        continue;
                    }
                    if inc_token == cur_token {
                        if cur.value == incoming.value {
                            kept_local += 1;
                            continue;
                        } else {
                            return Err(StoreError::PessimisticDivergence {
                                key: incoming.key.to_string(),
                                token: inc_token,
                            });
                        }
                    }
                }
                if inc_token > max_seen_token {
                    max_seen_token = inc_token;
                }
                let encoded = encode_record(&incoming)?;
                overlay.insert(incoming.key.as_str().to_string(), incoming.clone());
                encoded_writes.push((incoming.key.as_str().to_string(), encoded));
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
            kept_local,
        },
    })
}

struct StagedPessimistic<P: PeerId> {
    encoded_writes: Vec<(String, Vec<u8>)>,
    new_max_token: u64,
    changes: Vec<StoreChange<P>>,
}

fn stage_apply_pessimistic<P: PeerId>(
    table: &redb::Table<&str, &[u8]>,
    clock: &HlcClock<P>,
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
    }

    let mut overlay: BTreeMap<String, StoredRecord<P>> = BTreeMap::new();
    let mut encoded_writes: Vec<(String, Vec<u8>)> = Vec::new();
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
                    // Idempotent replay of exact same changeset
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
        overlay.insert(key.as_str().to_string(), rec.clone());
        encoded_writes.push((key.as_str().to_string(), encoded));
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
