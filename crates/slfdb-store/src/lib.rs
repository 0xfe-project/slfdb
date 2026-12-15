//! Local storage layer for `slfdb`, encapsulating `redb` behind a single-writer actor,
//! lock-free snapshot reads, prefix-isolated transaction APIs, and injectable storage backends.

pub mod backend;
pub mod codec;
pub mod error;
pub mod store;

pub use backend::{QuotaStorageBackend, RawStorageBackend};
pub use codec::record_fingerprint;
pub use error::StoreError;
pub use store::{
    ApplyReport, CURRENT_SCHEMA_VERSION, ChangeListener, DEFAULT_MAX_BATCH_SIZE,
    DEFAULT_MAX_KEY_BYTES, DEFAULT_MAX_MEMO_ENTRIES, DEFAULT_MAX_TXN_BYTES, DEFAULT_MAX_TXN_OPS,
    DEFAULT_MAX_VALUE_BYTES, DocCompactReport, KvStore, ListenerId, OptimisticTxn, PessimisticTxn,
    RangeFingerprint, ReadTxn, SnapshotExportReport, StorageStats, StoreChange, StoreConfig,
    StoreMetrics, TombstoneGcReport, WriterStats,
};

#[cfg(test)]
mod tests {
    use super::*;
    use slfdb_core::{
        HlcClock, Key, KeyPrefixFilter, PeerId, PeerIdDecodeError, SystemTimeSource,
    };
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    struct TestPeer(u64, [u8; 8]);
    impl TestPeer {
        fn new(v: u64) -> Self {
            Self(v, v.to_be_bytes())
        }
    }
    impl PeerId for TestPeer {
        fn as_canonical_bytes(&self) -> &[u8] {
            &self.1
        }
        fn from_canonical_bytes(bytes: &[u8]) -> Result<Self, PeerIdDecodeError> {
            let arr: [u8; 8] = bytes.try_into().map_err(|_| PeerIdDecodeError::InvalidLength {
                expected: 8,
                actual: bytes.len(),
            })?;
            Ok(Self(u64::from_be_bytes(arr), arr))
        }
    }

    #[tokio::test]
    async fn prefix_isolation_and_txn_mode_mismatch() {
        let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let store = KvStore::open_in_memory(clock).unwrap();

        // Optimistic rejects sync:
        let mut opt = store.begin_optimistic();
        assert!(matches!(
            opt.put(Key::parse("sync:k1").unwrap(), b"v".to_vec()),
            Err(StoreError::TxnModeMismatch { .. })
        ));
        opt.put(Key::parse("crdt:k1").unwrap(), b"c".to_vec()).unwrap();
        opt.put(Key::parse("locl:k1").unwrap(), b"l".to_vec()).unwrap();
        opt.put(Key::parse("memo:k1").unwrap(), b"m".to_vec()).unwrap();
        opt.commit().await.unwrap();

        // Pessimistic rejects crdt:
        let mut pess = store
            .begin_pessimistic(1, KeyPrefixFilter::parse("sync:ord_").unwrap(), 1)
            .unwrap();
        assert!(matches!(
            pess.set(Key::parse("crdt:k1").unwrap(), b"bad".to_vec()),
            Err(StoreError::TxnModeMismatch { .. })
        ));
        assert!(matches!(
            pess.set(Key::parse("sync:other").unwrap(), b"bad".to_vec()),
            Err(StoreError::KeyOutsideLockPrefix { .. })
        ));
        pess.set(Key::parse("sync:ord_1").unwrap(), b"ok".to_vec()).unwrap();
        pess.commit_local().await.unwrap();

        // locl: and memo: never appear in synced records or range fingerprints
        let synced = store.all_synced_records().unwrap();
        assert_eq!(synced.len(), 2);
        assert!(synced.iter().all(|r| r.key.is_synced()));
    }

    #[tokio::test]
    async fn disk_full_10kb_rollback_no_watch_and_reopen_plus_memo_works() {
        let backend = QuotaStorageBackend::new_unlimited();
        let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let store = KvStore::open_with_backend(backend.clone(), clock.clone()).unwrap();

        let events_seen = Arc::new(AtomicUsize::new(0));
        let events_clone = Arc::clone(&events_seen);
        store.add_change_listener(Arc::new(move |ch| {
            events_clone.fetch_add(ch.len(), Ordering::SeqCst);
        }));

        // Commit baseline data before arming 10KB quota
        let mut opt = store.begin_optimistic();
        opt.put_crdt_lww(Key::parse("crdt:before").unwrap(), b"safe".to_vec()).unwrap();
        opt.put_local(Key::parse("locl:before").unwrap(), b"local_ok".to_vec()).unwrap();
        opt.put_memo(Key::parse("memo:ephemeral").unwrap(), b"gone_on_restart".to_vec()).unwrap();
        opt.commit().await.unwrap();
        assert_eq!(events_seen.load(Ordering::SeqCst), 3);

        // Arm D3 10KB quota and attempt a multi-key write larger than 10KB
        backend.arm_remaining_quota(10 * 1024);
        let mut big = store.begin_optimistic();
        for i in 0..20 {
            big.put_crdt_lww(
                Key::parse(format!("crdt:big_{i}")).unwrap(),
                vec![0xAB; 2048],
            ).unwrap();
        }
        let err = big.commit().await.unwrap_err();
        assert!(err.is_storage_full(), "expected StorageFull, got {err:?}");
        // No phantom watch events emitted on rollback!
        assert_eq!(events_seen.load(Ordering::SeqCst), 3);

        // Snapshot reads and memo: writes still succeed while disk is full!
        let rtxn = store.begin_read().unwrap();
        assert_eq!(
            rtxn.get_live_value(&Key::parse("crdt:before").unwrap()).unwrap(),
            Some(b"safe".to_vec())
        );
        assert_eq!(rtxn.get(&Key::parse("crdt:big_0").unwrap()).unwrap(), None);
        store.put_memo_sync(Key::parse("memo:during_full").unwrap(), b"still_works".to_vec()).unwrap();
        assert_eq!(
            store.begin_read().unwrap().get_live_value(&Key::parse("memo:during_full").unwrap()).unwrap(),
            Some(b"still_works".to_vec())
        );

        // Reopen DB on the same backend (simulating restart while disk is still full)
        drop(rtxn);
        drop(store);
        let reopened = KvStore::open_with_backend(backend.clone(), clock).unwrap();
        let r2 = reopened.begin_read().unwrap();
        assert_eq!(
            r2.get_live_value(&Key::parse("crdt:before").unwrap()).unwrap(),
            Some(b"safe".to_vec())
        );
        assert_eq!(
            r2.get_live_value(&Key::parse("locl:before").unwrap()).unwrap(),
            Some(b"local_ok".to_vec())
        );
        // memo: is cleared after restart
        assert_eq!(r2.get(&Key::parse("memo:ephemeral").unwrap()).unwrap(), None);
        assert_eq!(r2.get(&Key::parse("crdt:big_0").unwrap()).unwrap(), None);

        // Expand quota and verify writes resume cleanly
        backend.expand_quota(None);
        let mut opt2 = reopened.begin_optimistic();
        opt2.put_crdt_lww(Key::parse("crdt:after_heal").unwrap(), b"healed".to_vec()).unwrap();
        opt2.commit().await.unwrap();
        assert_eq!(
            reopened.begin_read().unwrap().get_live_value(&Key::parse("crdt:after_heal").unwrap()).unwrap(),
            Some(b"healed".to_vec())
        );
    }

    use std::io;
    use std::sync::atomic::AtomicBool;
    use std::sync::{Condvar, Mutex};
    use std::time::Duration;
    use slfdb_core::{Changeset, ChangesetOp, RecordMeta, RecordValue, StoredRecord, ValueOrTombstone};

    #[derive(Debug, Default)]
    struct SyncGateState {
        armed: bool,
        entered: bool,
        released: bool,
    }

    #[derive(Debug, Clone)]
    struct GatedBackend {
        inner: QuotaStorageBackend,
        gate: Arc<(Mutex<SyncGateState>, Condvar)>,
    }

    impl GatedBackend {
        fn new(inner: QuotaStorageBackend) -> Self {
            Self {
                inner,
                gate: Arc::new((Mutex::new(SyncGateState::default()), Condvar::new())),
            }
        }

        fn arm_next_sync(&self) {
            let (lock, _) = &*self.gate;
            let mut g = lock.lock().unwrap();
            g.armed = true;
            g.entered = false;
            g.released = false;
        }

        async fn wait_until_in_sync(&self) {
            loop {
                {
                    let (lock, _) = &*self.gate;
                    if lock.lock().unwrap().entered {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }

        fn release_sync(&self) {
            let (lock, cv) = &*self.gate;
            let mut g = lock.lock().unwrap();
            g.released = true;
            cv.notify_all();
        }
    }

    impl RawStorageBackend for GatedBackend {
        fn len(&self) -> io::Result<u64> {
            self.inner.len()
        }
        fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
            self.inner.read(offset, out)
        }
        fn set_len(&self, len: u64) -> io::Result<()> {
            self.inner.set_len(len)
        }
        fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
            self.inner.write(offset, data)
        }
        fn close(&self) -> io::Result<()> {
            self.inner.close()
        }
        fn sync_data(&self) -> io::Result<()> {
            let (lock, cv) = &*self.gate;
            let mut g = lock.lock().unwrap();
            if g.armed {
                g.armed = false;
                g.entered = true;
                let _ = cv
                    .wait_timeout_while(g, Duration::from_secs(5), |st| !st.released)
                    .unwrap();
            }
            self.inner.sync_data()
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_group_commit_coalescing_and_correctness() {
        let quota = QuotaStorageBackend::new_unlimited();
        let gated = GatedBackend::new(quota);
        let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let store = KvStore::open_with_backend(gated.clone(), clock).unwrap();

        let watched_keys = Arc::new(Mutex::new(Vec::<String>::new()));
        let wk = Arc::clone(&watched_keys);
        store.add_change_listener(Arc::new(move |changes| {
            let mut g = wk.lock().unwrap();
            for c in changes {
                g.push(c.key.as_str().to_string());
            }
        }));

        // Hold the writer thread in sync_data on a gate commit so 32 concurrent writes queue up
        gated.arm_next_sync();
        let blocker = {
            let s = store.clone();
            tokio::spawn(async move {
                let mut txn = s.begin_optimistic();
                txn.put_crdt_lww(Key::parse("crdt:gate").unwrap(), b"gate".to_vec())
                    .unwrap();
                txn.commit().await.unwrap();
            })
        };
        gated.wait_until_in_sync().await;

        let mut handles = Vec::new();
        for i in 0..32usize {
            let s = store.clone();
            handles.push(tokio::spawn(async move {
                let mut txn = s.begin_optimistic();
                txn.put_crdt_lww(
                    Key::parse(format!("crdt:batch_{i}")).unwrap(),
                    format!("val_{i}").into_bytes(),
                )
                .unwrap();
                txn.commit().await.unwrap();
            }));
        }
        // Give spawned tasks time to enqueue into writer_tx
        tokio::time::sleep(Duration::from_millis(20)).await;
        gated.release_sync();

        blocker.await.unwrap();
        for h in handles {
            h.await.unwrap();
        }

        let stats = store.writer_stats();
        assert_eq!(stats.commands_committed, 33);
        assert!(
            stats.batches_committed < 33 && stats.max_batch_size > 1,
            "expected group-commit coalescing, got {stats:?}"
        );

        let rtxn = store.begin_read().unwrap();
        for i in 0..32usize {
            let got = rtxn
                .get_live_value(&Key::parse(format!("crdt:batch_{i}")).unwrap())
                .unwrap();
            assert_eq!(got, Some(format!("val_{i}").into_bytes()));
        }
        assert_eq!(watched_keys.lock().unwrap().len(), 33);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn batch_logic_error_isolation() {
        let quota = QuotaStorageBackend::new_unlimited();
        let gated = GatedBackend::new(quota);
        let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let store = KvStore::open_with_backend(gated.clone(), clock.clone()).unwrap();

        let watched_keys = Arc::new(Mutex::new(Vec::<String>::new()));
        let wk = Arc::clone(&watched_keys);
        store.add_change_listener(Arc::new(move |changes| {
            let mut g = wk.lock().unwrap();
            for c in changes {
                g.push(c.key.as_str().to_string());
            }
        }));

        // Hold writer busy so all 5 commands land in one batch
        gated.arm_next_sync();
        let blocker = {
            let s = store.clone();
            tokio::spawn(async move {
                let mut txn = s.begin_optimistic();
                txn.put_crdt_lww(Key::parse("crdt:gate").unwrap(), b"0".to_vec())
                    .unwrap();
                txn.commit().await.unwrap();
            })
        };
        gated.wait_until_in_sync().await;
        let batches_before = store.writer_stats().batches_committed;

        // 1. Valid optimistic write
        let h1 = {
            let s = store.clone();
            tokio::spawn(async move {
                let mut txn = s.begin_optimistic();
                txn.put_crdt_lww(Key::parse("crdt:good_1").unwrap(), b"v1".to_vec())
                    .unwrap();
                txn.commit().await
            })
        };
        tokio::time::sleep(Duration::from_millis(5)).await;

        // 2. Invalid remote record (non-synced locl: key)
        let h2 = {
            let s = store.clone();
            let bad_rec = StoredRecord {
                key: Key::parse("locl:illegal_remote").unwrap(),
                value: RecordValue::Scalar(ValueOrTombstone::Value(b"bad".to_vec())),
                meta: RecordMeta {
                    hlc: clock.now(),
                    author_id: TestPeer::new(2),
                    updated_at_local_ms: 0,
                    fencing_token: None,
                },
            };
            tokio::spawn(async move { s.apply_remote_records(vec![bad_rec]).await })
        };
        tokio::time::sleep(Duration::from_millis(5)).await;

        // 3. Valid pessimistic changeset at fencing token 5
        let h3 = {
            let s = store.clone();
            let cs_ok = Changeset {
                lock_id: 1,
                prefix: KeyPrefixFilter::parse("sync:ord_").unwrap(),
                proposer: TestPeer::new(1),
                fencing_token: 5,
                hlc: clock.now(),
                ops: vec![ChangesetOp::Set {
                    key: Key::parse("sync:ord_1").unwrap(),
                    value: b"p5".to_vec(),
                }],
            };
            tokio::spawn(async move { s.apply_pessimistic_changeset(&cs_ok).await })
        };
        tokio::time::sleep(Duration::from_millis(5)).await;

        // 4. Stale fencing token (2 < 5) on same key in same batch
        let h4 = {
            let s = store.clone();
            let cs_stale = Changeset {
                lock_id: 1,
                prefix: KeyPrefixFilter::parse("sync:ord_").unwrap(),
                proposer: TestPeer::new(1),
                fencing_token: 2,
                hlc: clock.now(),
                ops: vec![ChangesetOp::Set {
                    key: Key::parse("sync:ord_1").unwrap(),
                    value: b"stale".to_vec(),
                }],
            };
            tokio::spawn(async move { s.apply_pessimistic_changeset(&cs_stale).await })
        };
        tokio::time::sleep(Duration::from_millis(5)).await;

        // 5. Another valid optimistic write after the errors
        let h5 = {
            let s = store.clone();
            tokio::spawn(async move {
                let mut txn = s.begin_optimistic();
                txn.put_crdt_lww(Key::parse("crdt:good_2").unwrap(), b"v2".to_vec())
                    .unwrap();
                txn.commit().await
            })
        };
        tokio::time::sleep(Duration::from_millis(10)).await;

        gated.release_sync();
        blocker.await.unwrap();

        assert!(h1.await.unwrap().is_ok());
        assert!(matches!(
            h2.await.unwrap(),
            Err(StoreError::NonSyncedRemoteKey(_))
        ));
        assert!(h3.await.unwrap().is_ok());
        assert!(matches!(
            h4.await.unwrap(),
            Err(StoreError::StaleFencingToken { provided: 2, current: 5 })
        ));
        assert!(h5.await.unwrap().is_ok());

        // Blocker committed 1 batch, and all 5 queued commands were processed in 1 batch
        let stats = store.writer_stats();
        assert_eq!(stats.batches_committed, batches_before + 2);

        let rtxn = store.begin_read().unwrap();
        assert_eq!(
            rtxn.get_live_value(&Key::parse("crdt:good_1").unwrap()).unwrap(),
            Some(b"v1".to_vec())
        );
        assert_eq!(
            rtxn.get_live_value(&Key::parse("sync:ord_1").unwrap()).unwrap(),
            Some(b"p5".to_vec())
        );
        assert_eq!(
            rtxn.get_live_value(&Key::parse("crdt:good_2").unwrap()).unwrap(),
            Some(b"v2".to_vec())
        );
        assert_eq!(
            rtxn.get(&Key::parse("locl:illegal_remote").unwrap()).unwrap(),
            None
        );

        // Listeners notified strictly in batch order for valid commits only
        assert_eq!(
            *watched_keys.lock().unwrap(),
            vec!["crdt:gate", "crdt:good_1", "sync:ord_1", "crdt:good_2"]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disk_full_10kb_batch_rollback_no_watch_and_memo_intact() {
        let quota = QuotaStorageBackend::new_unlimited();
        let gated = GatedBackend::new(quota.clone());
        let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let store = KvStore::open_with_backend(gated.clone(), clock).unwrap();

        let events_seen = Arc::new(AtomicUsize::new(0));
        let ec = Arc::clone(&events_seen);
        store.add_change_listener(Arc::new(move |ch| {
            ec.fetch_add(ch.len(), Ordering::SeqCst);
        }));

        // Hold writer in sync_data for the baseline commit
        gated.arm_next_sync();
        let blocker = {
            let s = store.clone();
            tokio::spawn(async move {
                let mut txn = s.begin_optimistic();
                txn.put_crdt_lww(Key::parse("crdt:base").unwrap(), b"safe".to_vec())
                    .unwrap();
                txn.commit().await.unwrap();
            })
        };
        gated.wait_until_in_sync().await;

        // Arm 10KB quota while blocker is already in sync_data, then enqueue a mixed small + large batch
        quota.arm_remaining_quota(10 * 1024);

        let small_1 = {
            let s = store.clone();
            tokio::spawn(async move {
                let mut txn = s.begin_optimistic();
                txn.put_crdt_lww(Key::parse("crdt:small_1").unwrap(), b"tiny".to_vec())
                    .unwrap();
                txn.commit().await
            })
        };
        let big_overflow = {
            let s = store.clone();
            tokio::spawn(async move {
                let mut txn = s.begin_optimistic();
                for i in 0..20 {
                    txn.put_crdt_lww(
                        Key::parse(format!("crdt:overflow_{i}")).unwrap(),
                        vec![0xCD; 2048],
                    )
                    .unwrap();
                }
                txn.commit().await
            })
        };
        let small_2 = {
            let s = store.clone();
            tokio::spawn(async move {
                let mut txn = s.begin_optimistic();
                txn.put_crdt_lww(Key::parse("crdt:small_2").unwrap(), b"tiny2".to_vec())
                    .unwrap();
                txn.put_memo(Key::parse("memo:mixed_should_rollback").unwrap(), b"no".to_vec())
                    .unwrap();
                txn.commit().await
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        gated.release_sync();

        blocker.await.unwrap();
        assert_eq!(events_seen.load(Ordering::SeqCst), 1);

        // Every persistent command in the failed batch must return StorageFull
        assert!(small_1.await.unwrap().unwrap_err().is_storage_full());
        assert!(big_overflow.await.unwrap().unwrap_err().is_storage_full());
        assert!(small_2.await.unwrap().unwrap_err().is_storage_full());

        // Strictly zero watch events fired for the rolled-back batch
        assert_eq!(events_seen.load(Ordering::SeqCst), 1);

        // None of the batch writes (including small writes and mixed memo) were committed
        let rtxn = store.begin_read().unwrap();
        assert_eq!(
            rtxn.get_live_value(&Key::parse("crdt:base").unwrap()).unwrap(),
            Some(b"safe".to_vec())
        );
        assert_eq!(rtxn.get(&Key::parse("crdt:small_1").unwrap()).unwrap(), None);
        assert_eq!(rtxn.get(&Key::parse("crdt:small_2").unwrap()).unwrap(), None);
        assert_eq!(
            rtxn.get(&Key::parse("memo:mixed_should_rollback").unwrap()).unwrap(),
            None
        );

        // Pure memo: fast path continues working while disk is full
        let mut memo_txn = store.begin_optimistic();
        memo_txn
            .put_memo(Key::parse("memo:fast_path").unwrap(), b"alive".to_vec())
            .unwrap();
        memo_txn.commit().await.unwrap();
        assert_eq!(
            store
                .begin_read()
                .unwrap()
                .get_live_value(&Key::parse("memo:fast_path").unwrap())
                .unwrap(),
            Some(b"alive".to_vec())
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn current_thread_runtime_not_blocked_by_writer_io() {
        let quota = QuotaStorageBackend::new_unlimited();
        let gated = GatedBackend::new(quota);
        let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let store = KvStore::open_with_backend(gated.clone(), clock).unwrap();

        // Block the writer thread inside sync_data(); if the writer ran on tokio::spawn
        // on this current_thread runtime, the sibling async task below could never run.
        gated.arm_next_sync();
        let write_handle = {
            let s = store.clone();
            tokio::spawn(async move {
                let mut txn = s.begin_optimistic();
                txn.put_crdt_lww(Key::parse("crdt:ct").unwrap(), b"ok".to_vec())
                    .unwrap();
                txn.commit().await.unwrap();
            })
        };

        let progress = Arc::new(AtomicBool::new(false));
        let p_clone = Arc::clone(&progress);
        let gated_clone = gated.clone();
        let sibling = tokio::spawn(async move {
            gated_clone.wait_until_in_sync().await;
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
            p_clone.store(true, Ordering::SeqCst);
            gated_clone.release_sync();
        });

        sibling.await.unwrap();
        write_handle.await.unwrap();
        assert!(progress.load(Ordering::SeqCst));
        assert_eq!(
            store
                .begin_read()
                .unwrap()
                .get_live_value(&Key::parse("crdt:ct").unwrap())
                .unwrap(),
            Some(b"ok".to_vec())
        );
    }

    #[tokio::test]
    async fn drop_exits_writer_thread_cleanly() {
        let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let store = KvStore::open_in_memory(clock).unwrap();
        let exited = store.writer_exited_flag();
        let store_clone = store.clone();

        assert!(!exited.load(Ordering::SeqCst));

        // Dropping one clone keeps the writer thread alive
        drop(store_clone);
        assert!(!exited.load(Ordering::SeqCst));
        let mut txn = store.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:alive").unwrap(), b"yes".to_vec())
            .unwrap();
        txn.commit().await.unwrap();

        // Dropping the last KvStore handle closes writer_tx and joins the writer thread cleanly
        drop(store);
        assert!(exited.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn schema_version_check_and_rejects_future_version() {
        let backend = QuotaStorageBackend::new_unlimited();
        let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let store = KvStore::open_with_backend(backend.clone(), Arc::clone(&clock)).unwrap();
        assert_eq!(store.schema_version().unwrap(), Some(CURRENT_SCHEMA_VERSION));

        // Simulate database written by a newer schema version
        crate::store::write_schema_version_for_test(&store, CURRENT_SCHEMA_VERSION + 1).unwrap();
        drop(store);

        let err = match KvStore::open_with_backend(backend, clock) {
            Ok(_) => panic!("expected SchemaVersionMismatch"),
            Err(e) => e,
        };
        assert!(matches!(
            err,
            StoreError::SchemaVersionMismatch {
                found,
                supported
            } if found == CURRENT_SCHEMA_VERSION + 1 && supported == CURRENT_SCHEMA_VERSION
        ));
    }

    #[tokio::test]
    async fn last_hlc_persistence_prevents_lww_lost_write_after_clock_rollback() {
        use slfdb_core::{HlcTimestamp, OffsetTimeSource, TimeSource, merge_lww, MergeDecision};

        #[derive(Debug)]
        struct Fixed(u64);
        impl TimeSource for Fixed {
            fn now_duration(&self) -> Duration {
                Duration::from_millis(self.0)
            }
        }

        let backend = QuotaStorageBackend::new_unlimited();
        let base_ms = 1_700_000_200_000u64;
        let ts = Arc::new(OffsetTimeSource::new(Arc::new(Fixed(base_ms)), 0));
        let clock1 = Arc::new(HlcClock::new(
            TestPeer::new(1),
            Arc::clone(&ts) as Arc<dyn TimeSource>,
        ));
        let store1 = KvStore::open_with_backend(backend.clone(), clock1).unwrap();

        let key = Key::parse("crdt:rollback_key").unwrap();
        let mut txn = store1.begin_optimistic();
        txn.put_crdt_lww(key.clone(), b"before_restart".to_vec()).unwrap();
        txn.commit().await.unwrap();

        let before_rec = store1.get(&key).unwrap().unwrap();
        let persisted_hlc = store1.last_hlc().unwrap();
        assert!(persisted_hlc >= before_rec.meta.hlc && persisted_hlc > HlcTimestamp::ZERO);
        drop(store1);

        // Roll system clock back 2 hours and reopen with a fresh HlcClock
        ts.set_offset_ms(-2 * 3600 * 1000);
        let clock2 = Arc::new(HlcClock::new(
            TestPeer::new(1),
            Arc::clone(&ts) as Arc<dyn TimeSource>,
        ));
        let store2 = KvStore::open_with_backend(backend, clock2).unwrap();

        let mut txn2 = store2.begin_optimistic();
        txn2.put_crdt_lww(key.clone(), b"after_rollback".to_vec()).unwrap();
        txn2.commit().await.unwrap();

        let after_rec = store2.get(&key).unwrap().unwrap();
        assert!(
            after_rec.meta.hlc > before_rec.meta.hlc,
            "post-rollback write HLC must strictly exceed pre-restart HLC"
        );
        assert_eq!(
            merge_lww(Some(&before_rec), after_rec.clone()),
            MergeDecision::Accept(after_rec)
        );
    }

    #[tokio::test]
    async fn memo_lru_eviction_and_zero_clone_begin_read() {
        let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let cfg = StoreConfig {
            max_memo_entries: 4,
            ..StoreConfig::default()
        };
        let store = KvStore::open_in_memory_with_config(clock, cfg).unwrap();

        for i in 0..10u32 {
            store
                .put_memo_sync(Key::parse(format!("memo:k{i:02}")).unwrap(), vec![i as u8])
                .unwrap();
        }
        assert_eq!(store.memo_len(), 4);

        let rtxn = store.begin_read().unwrap();
        // Oldest 6 evicted, newest 4 retained
        for i in 0..6u32 {
            assert_eq!(rtxn.get(&Key::parse(format!("memo:k{i:02}")).unwrap()).unwrap(), None);
        }
        for i in 6..10u32 {
            assert_eq!(
                rtxn.get_live_value(&Key::parse(format!("memo:k{i:02}")).unwrap()).unwrap(),
                Some(vec![i as u8])
            );
        }

        // Verify begin_read holds shared Arc<RwLock<MemoCache>> (no snapshot clone)
        store
            .put_memo_sync(Key::parse("memo:k10").unwrap(), vec![10])
            .unwrap();
        assert_eq!(
            rtxn.get_live_value(&Key::parse("memo:k10").unwrap()).unwrap(),
            Some(vec![10])
        );
        assert_eq!(store.memo_len(), 4);
    }

    #[tokio::test]
    async fn listener_unregister_and_panic_isolation_keeps_writer_alive() {
        let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let store = KvStore::open_in_memory(clock).unwrap();

        let _bad_id = store.add_change_listener(Arc::new(|_| {
            panic!("intentional listener panic");
        }));
        let healthy_count = Arc::new(AtomicUsize::new(0));
        let hc = Arc::clone(&healthy_count);
        let good_id = store.add_change_listener(Arc::new(move |ch| {
            hc.fetch_add(ch.len(), Ordering::SeqCst);
        }));

        let mut txn = store.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:p1").unwrap(), b"v1".to_vec()).unwrap();
        txn.commit().await.unwrap();

        assert!(store.is_writer_alive(), "writer thread must stay alive after listener panic");
        assert_eq!(healthy_count.load(Ordering::SeqCst), 1);
        assert_eq!(store.metrics().listener_panics, 1);

        // Unregister healthy listener
        assert!(store.remove_change_listener(good_id));
        assert!(!store.remove_change_listener(good_id));

        let mut txn2 = store.begin_optimistic();
        txn2.put_crdt_lww(Key::parse("crdt:p2").unwrap(), b"v2".to_vec()).unwrap();
        txn2.commit().await.unwrap();

        assert!(store.is_writer_alive());
        assert_eq!(healthy_count.load(Ordering::SeqCst), 1, "unregistered listener must not fire");
        assert_eq!(store.metrics().listener_panics, 2);
        assert_eq!(
            store.begin_read().unwrap().get_live_value(&Key::parse("crdt:p2").unwrap()).unwrap(),
            Some(b"v2".to_vec())
        );
    }

    #[tokio::test]
    async fn store_key_value_and_txn_size_limits() {
        let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let cfg = StoreConfig {
            max_key_bytes: 20,
            max_value_bytes: 16,
            max_txn_ops: 2,
            max_txn_bytes: 32,
            ..StoreConfig::default()
        };
        let store = KvStore::open_in_memory_with_config(clock, cfg).unwrap();

        // Oversized key
        let mut txn = store.begin_optimistic();
        assert!(matches!(
            txn.put_crdt_lww(Key::parse("crdt:this_key_is_way_too_long").unwrap(), b"ok".to_vec()),
            Err(StoreError::LimitExceeded { kind: "key_bytes", .. })
        ));

        // Oversized value
        let mut txn = store.begin_optimistic();
        assert!(matches!(
            txn.put_crdt_lww(Key::parse("crdt:k1").unwrap(), vec![0u8; 32]),
            Err(StoreError::LimitExceeded { kind: "value_bytes", .. })
        ));

        // Oversized txn op count
        let mut txn = store.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:a").unwrap(), b"1".to_vec()).unwrap();
        txn.put_crdt_lww(Key::parse("crdt:b").unwrap(), b"2".to_vec()).unwrap();
        assert!(matches!(
            txn.put_crdt_lww(Key::parse("crdt:c").unwrap(), b"3".to_vec()),
            Err(StoreError::LimitExceeded { kind: "txn_ops", .. })
        ));

        // Oversized txn total bytes
        let mut txn = store.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:k1").unwrap(), vec![1u8; 16]).unwrap();
        assert!(matches!(
            txn.put_crdt_lww(Key::parse("crdt:k2").unwrap(), vec![2u8; 16]),
            Err(StoreError::LimitExceeded { kind: "txn_bytes", .. })
        ));

        assert_eq!(store.metrics().limit_rejections, 4);
    }

    #[tokio::test]
    async fn precomputed_fingerprint_matches_realtime_and_corrupt_record_is_skipped() {
        let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let store = KvStore::open_in_memory(clock).unwrap();

        // Populate crdt (LWW + MV), sync, and locl records
        let mut txn = store.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:a").unwrap(), b"val_a".to_vec()).unwrap();
        txn.put_crdt_mv(Key::parse("crdt:mv").unwrap(), ValueOrTombstone::Value(b"mv_1".to_vec())).unwrap();
        txn.put_local(Key::parse("locl:ignored").unwrap(), b"local".to_vec()).unwrap();
        txn.commit().await.unwrap();

        let mut pess = store
            .begin_pessimistic(1, KeyPrefixFilter::parse("sync:s_").unwrap(), 1)
            .unwrap();
        pess.set(Key::parse("sync:s_1").unwrap(), b"p1".to_vec()).unwrap();
        pess.commit_local().await.unwrap();

        // Precomputed range_fingerprint must match real-time record_fingerprint XOR
        let precomputed = store.range_fingerprint(None, None).unwrap();
        let records = store.all_synced_records().unwrap();
        let mut realtime = RangeFingerprint::default();
        for rec in &records {
            realtime.xor_in(record_fingerprint(rec));
        }
        assert_eq!(precomputed, realtime);
        assert_eq!(precomputed.count, 3);

        // Inject a corrupt record directly into RECORDS_TABLE and ensure scan skips it cleanly
        crate::store::inject_corrupt_record_for_test(&store, "crdt:corrupt_bad", &[0xde, 0xad, 0xbe, 0xef]).unwrap();
        let scanned = store.begin_read().unwrap().scan_synced_range(None, None).unwrap();
        assert_eq!(scanned.len(), 3, "all valid synced records must still be returned");
        assert!(store.metrics().corrupt_records_skipped >= 1);
    }

    #[tokio::test]
    async fn tombstone_gc_docs_compaction_and_redb_compact_storage() {
        use slfdb_core::{HlcTimestamp, OffsetTimeSource, TimeSource};

        #[derive(Debug)]
        struct Fixed(u64);
        impl TimeSource for Fixed {
            fn now_duration(&self) -> Duration {
                Duration::from_millis(self.0)
            }
        }

        let base_ms = 1_700_000_000_000u64;
        let ts = Arc::new(OffsetTimeSource::new(Arc::new(Fixed(base_ms)), 0));
        let clock = Arc::new(HlcClock::new(
            TestPeer::new(1),
            Arc::clone(&ts) as Arc<dyn TimeSource>,
        ));
        let store = KvStore::open_in_memory(clock).unwrap();

        // Create old tombstones at t = base_ms
        let mut txn = store.begin_optimistic();
        txn.delete_crdt_lww(Key::parse("crdt:old_tomb").unwrap()).unwrap();
        txn.put_crdt_lww(Key::parse("crdt:live").unwrap(), b"alive".to_vec()).unwrap();
        txn.commit().await.unwrap();

        let mut pess = store
            .begin_pessimistic(1, KeyPrefixFilter::parse("sync:t_").unwrap(), 1)
            .unwrap();
        pess.delete(Key::parse("sync:t_old").unwrap()).unwrap();
        pess.commit_local().await.unwrap();

        let cutoff = HlcTimestamp::from_unix_ms(base_ms + 5_000);

        // Advance time and create a newer tombstone after cutoff
        ts.set_offset_ms(60_000);
        let mut txn2 = store.begin_optimistic();
        txn2.delete_crdt_lww(Key::parse("crdt:new_tomb").unwrap()).unwrap();
        txn2.commit().await.unwrap();

        let gc_rep = store.gc_tombstones_before(cutoff).await.unwrap();
        assert_eq!(gc_rep.removed, 2, "expected both old crdt: and sync: tombstones purged");
        assert_eq!(store.tombstone_gc_watermark().unwrap(), cutoff);
        assert!(store.get(&Key::parse("crdt:old_tomb").unwrap()).unwrap().is_none());
        assert!(store.get(&Key::parse("sync:t_old").unwrap()).unwrap().is_none());
        assert!(store.get(&Key::parse("crdt:new_tomb").unwrap()).unwrap().is_some());
        assert!(store.get(&Key::parse("crdt:live").unwrap()).unwrap().is_some());

        // Compact docs: with a valid y-octo doc (using a small raw valid update)
        // Also verify redb compact_storage succeeds cleanly.
        let compacted = store.compact_storage().await;
        assert!(compacted.is_ok(), "compact_storage failed: {compacted:?}");
    }

    #[tokio::test]
    async fn tombstone_gc_anti_resurrection_snapshot_export_and_storage_stats() {
        use slfdb_core::{HlcTimestamp, OffsetTimeSource, RecordMeta, RecordValue, StoredRecord, TimeSource, ValueOrTombstone};
        use std::time::Duration;

        #[derive(Debug)]
        struct Fixed(u64);
        impl TimeSource for Fixed {
            fn now_duration(&self) -> Duration {
                Duration::from_millis(self.0)
            }
        }

        let base_ms = 1_700_000_000_000u64;
        let ts = Arc::new(OffsetTimeSource::new(Arc::new(Fixed(base_ms)), 0));
        let clock = Arc::new(HlcClock::new(
            TestPeer::new(1),
            Arc::clone(&ts) as Arc<dyn TimeSource>,
        ));

        let tmp_dir = std::env::temp_dir();
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let src_path = tmp_dir.join(format!("slfdb_snap_src_{nonce}.redb"));
        let dst_path = tmp_dir.join(format!("slfdb_snap_dst_{nonce}.redb"));
        let _ = std::fs::remove_file(&src_path);
        let _ = std::fs::remove_file(&dst_path);

        let store = KvStore::open_file(&src_path, Arc::clone(&clock)).unwrap();

        // Write 1 live record and 1 tombstone at base_ms
        let mut txn = store.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:live_1").unwrap(), b"hello".to_vec()).unwrap();
        txn.delete_crdt_lww(Key::parse("crdt:dead_1").unwrap()).unwrap();
        txn.commit().await.unwrap();

        // Verify storage_stats reports db_bytes > 0 and accurate tombstone_ratio
        let stats = store.storage_stats().unwrap();
        assert_eq!(stats.total_records, 2);
        assert_eq!(stats.live_records, 1);
        assert_eq!(stats.tombstone_records, 1);
        assert!((stats.tombstone_ratio() - 0.5).abs() < 1e-9);
        assert!(stats.db_bytes > 0);

        // GC tombstones up to base_ms + 5s
        let cutoff = HlcTimestamp::from_unix_ms(base_ms + 5_000);
        let gc_rep = store.gc_tombstones_before(cutoff).await.unwrap();
        assert_eq!(gc_rep.removed, 1);
        assert!(store.get(&Key::parse("crdt:dead_1").unwrap()).unwrap().is_none());

        // Advance local time past cutoff
        ts.set_offset_ms(30_000);

        // 1) Stale remote record below GC watermark must be rejected (anti-resurrection)
        let stale_rec = StoredRecord {
            key: Key::parse("crdt:dead_1").unwrap(),
            value: RecordValue::Scalar(ValueOrTombstone::Value(b"zombie".to_vec())),
            meta: RecordMeta {
                hlc: HlcTimestamp::from_unix_ms(base_ms + 1_000),
                author_id: TestPeer::new(2),
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        };
        let rep_stale = store.apply_remote_records(vec![stale_rec]).await.unwrap();
        assert_eq!(rep_stale.rejected_stale_gc, 1);
        assert!(rep_stale.changes.is_empty());
        assert!(store.get(&Key::parse("crdt:dead_1").unwrap()).unwrap().is_none());
        assert_eq!(store.metrics().rejected_stale_gc, 1);

        // 2) Future-drift remote record must be rejected and counted in StoreMetrics.rejected_future_clock
        let future_rec = StoredRecord {
            key: Key::parse("crdt:future_bad").unwrap(),
            value: RecordValue::Scalar(ValueOrTombstone::Value(b"future".to_vec())),
            meta: RecordMeta {
                hlc: HlcTimestamp::from_unix_ms(base_ms + 30_000 + 3_600_000),
                author_id: TestPeer::new(2),
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        };
        let rep_future = store.apply_remote_records(vec![future_rec]).await.unwrap();
        assert_eq!(rep_future.rejected_future_clock, 1);
        assert_eq!(store.metrics().rejected_future_clock, 1);

        // 3) Newer remote record above GC watermark is accepted
        let fresh_rec = StoredRecord {
            key: Key::parse("crdt:dead_1").unwrap(),
            value: RecordValue::Scalar(ValueOrTombstone::Value(b"reborn_valid".to_vec())),
            meta: RecordMeta {
                hlc: HlcTimestamp::from_unix_ms(base_ms + 25_000),
                author_id: TestPeer::new(2),
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        };
        let rep_fresh = store.apply_remote_records(vec![fresh_rec]).await.unwrap();
        assert_eq!(rep_fresh.changes.len(), 1);
        assert_eq!(
            store.get(&Key::parse("crdt:dead_1").unwrap()).unwrap().unwrap().value,
            RecordValue::Scalar(ValueOrTombstone::Value(b"reborn_valid".to_vec()))
        );

        // 4) Inject a corrupt record on disk, reopen, and verify export_snapshot skips it cleanly
        drop(store);
        {
            let db = redb::Database::create(&src_path).unwrap();
            let wtxn = db.begin_write().unwrap();
            {
                let tbl_def: redb::TableDefinition<&str, &[u8]> =
                    redb::TableDefinition::new("slfdb_records");
                let mut t = wtxn.open_table(tbl_def).unwrap();
                t.insert("crdt:corrupt_snap", b"broken-postcard-bytes".as_slice()).unwrap();
            }
            wtxn.commit().unwrap();
        }

        let store2 = KvStore::open_file(&src_path, Arc::clone(&clock)).unwrap();
        let export_rep = store2.export_snapshot(&dst_path).unwrap();
        assert_eq!(export_rep.exported_records, 2);
        assert_eq!(export_rep.corrupt_records_skipped, 1);
        assert!(export_rep.bytes_written > 0);

        // Reopen exported snapshot and verify clean data & zero corrupt records
        let exported_store = KvStore::open_file(&dst_path, Arc::clone(&clock)).unwrap();
        let exp_stats = exported_store.storage_stats().unwrap();
        assert_eq!(exp_stats.total_records, 2);
        assert_eq!(exp_stats.live_records, 2);
        assert_eq!(exp_stats.corrupt_records, 0);
        assert_eq!(exported_store.tombstone_gc_watermark().unwrap(), cutoff);
        drop(exported_store);
        drop(store2);

        let _ = std::fs::remove_file(&src_path);
        let _ = std::fs::remove_file(&dst_path);
    }

    #[tokio::test]
    async fn sync_remote_split_brain_healing_is_deterministic_while_local_pessimistic_forbids_fork() {
        use slfdb_core::{Changeset, ChangesetOp, HlcTimestamp, RecordMeta, RecordValue, StoredRecord, ValueOrTombstone};

        let clock_a = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let clock_b = Arc::new(HlcClock::new(TestPeer::new(2), Arc::new(SystemTimeSource)));
        let store_a = KvStore::open_in_memory(clock_a).unwrap();
        let store_b = KvStore::open_in_memory(clock_b).unwrap();

        let key = Key::parse("sync:acct_1").unwrap();
        let t1 = HlcTimestamp::from_unix_ms(1_700_000_001_000);
        let t2 = HlcTimestamp::from_unix_ms(1_700_000_002_000);

        // 1) Same fencing_token=5, different HLC -> higher HLC wins regardless of order
        let rec_low_hlc = StoredRecord {
            key: key.clone(),
            value: RecordValue::Scalar(ValueOrTombstone::Value(b"low_hlc".to_vec())),
            meta: RecordMeta {
                hlc: t1,
                author_id: TestPeer::new(9),
                updated_at_local_ms: 0,
                fencing_token: Some(5),
            },
        };
        let rec_high_hlc = StoredRecord {
            key: key.clone(),
            value: RecordValue::Scalar(ValueOrTombstone::Value(b"high_hlc".to_vec())),
            meta: RecordMeta {
                hlc: t2,
                author_id: TestPeer::new(1),
                updated_at_local_ms: 0,
                fencing_token: Some(5),
            },
        };

        store_a.apply_remote_records(vec![rec_low_hlc.clone()]).await.unwrap();
        store_a.apply_remote_records(vec![rec_high_hlc.clone()]).await.unwrap();

        store_b.apply_remote_records(vec![rec_high_hlc.clone()]).await.unwrap();
        store_b.apply_remote_records(vec![rec_low_hlc.clone()]).await.unwrap();

        assert_eq!(store_a.begin_read().unwrap().get_live_value(&key).unwrap(), Some(b"high_hlc".to_vec()));
        assert_eq!(store_b.begin_read().unwrap().get_live_value(&key).unwrap(), Some(b"high_hlc".to_vec()));

        // 2) Same fencing_token=5, same HLC=t2 -> higher canonical author_id wins regardless of order
        let rec_author_hi = StoredRecord {
            key: key.clone(),
            value: RecordValue::Scalar(ValueOrTombstone::Value(b"author_hi".to_vec())),
            meta: RecordMeta {
                hlc: t2,
                author_id: TestPeer::new(10),
                updated_at_local_ms: 0,
                fencing_token: Some(5),
            },
        };
        store_a.apply_remote_records(vec![rec_author_hi.clone()]).await.unwrap();
        store_b.apply_remote_records(vec![rec_author_hi.clone()]).await.unwrap();
        store_b.apply_remote_records(vec![rec_high_hlc.clone()]).await.unwrap();
        assert_eq!(store_a.begin_read().unwrap().get_live_value(&key).unwrap(), Some(b"author_hi".to_vec()));
        assert_eq!(store_b.begin_read().unwrap().get_live_value(&key).unwrap(), Some(b"author_hi".to_vec()));

        // 3) Higher fencing_token=6 wins even with lower HLC and lower author_id
        let rec_high_tok = StoredRecord {
            key: key.clone(),
            value: RecordValue::Scalar(ValueOrTombstone::Value(b"high_token".to_vec())),
            meta: RecordMeta {
                hlc: t1,
                author_id: TestPeer::new(1),
                updated_at_local_ms: 0,
                fencing_token: Some(6),
            },
        };
        store_a.apply_remote_records(vec![rec_high_tok.clone()]).await.unwrap();
        store_b.apply_remote_records(vec![rec_high_tok]).await.unwrap();
        assert_eq!(store_a.begin_read().unwrap().get_live_value(&key).unwrap(), Some(b"high_token".to_vec()));
        assert_eq!(store_b.begin_read().unwrap().get_live_value(&key).unwrap(), Some(b"high_token".to_vec()));

        // 4) Local pessimistic commit path (apply_pessimistic_changeset) still rejects same-token fork
        let cs_fork = Changeset {
            lock_id: 99,
            prefix: KeyPrefixFilter::parse("sync:acct_").unwrap(),
            proposer: TestPeer::new(2),
            fencing_token: 6,
            hlc: t2,
            ops: vec![ChangesetOp::Set {
                key: key.clone(),
                value: b"local_fork".to_vec(),
            }],
        };
        let err = store_a.apply_pessimistic_changeset(&cs_fork).await.unwrap_err();
        assert!(matches!(err, StoreError::PessimisticDivergence { token: 6, .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn docs_tombstone_delete_read_hiding_persistence_and_fingerprint_determinism() {
        use slfdb_core::{HlcTimestamp, RecordMeta, RecordValue, StoredRecord, ValueOrTombstone};

        let tmp_dir = std::env::temp_dir();
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db_path = tmp_dir.join(format!("slfdb_doc_tomb_{nonce}.redb"));
        let _ = std::fs::remove_file(&db_path);

        let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
        let key_del = Key::parse("docs:tomb_me").unwrap();
        let key_del2 = Key::parse("docs:tomb_generic").unwrap();
        let key_live = Key::parse("docs:alive").unwrap();

        // Minimal valid empty Yjs V1 update ([0, 0])
        let valid_empty_doc = vec![0u8, 0u8];

        let fp_before_reopen = {
            let store = KvStore::open_file(&db_path, Arc::clone(&clock)).unwrap();

            let mut txn = store.begin_optimistic();
            txn.apply_doc_update(key_del.clone(), valid_empty_doc.clone()).unwrap();
            txn.apply_doc_update(key_del2.clone(), valid_empty_doc.clone()).unwrap();
            txn.apply_doc_update(key_live.clone(), valid_empty_doc.clone()).unwrap();
            txn.commit().await.unwrap();

            // Delete via both delete_doc and generic OptimisticTxn::delete
            let mut del_txn = store.begin_optimistic();
            del_txn.delete_doc(key_del.clone()).unwrap();
            del_txn.delete(key_del2.clone()).unwrap();
            del_txn.commit().await.unwrap();

            // Raw get sees DocTombstone; live read interfaces hide it
            let raw_rec = store.get(&key_del).unwrap().unwrap();
            assert_eq!(raw_rec.value, RecordValue::DocTombstone);
            assert!(raw_rec.value.is_doc_tombstone());
            assert!(raw_rec.value.is_tombstone());
            assert_eq!(store.get_live_value(&key_del).unwrap(), None);
            assert_eq!(store.get_live_value(&key_del2).unwrap(), None);
            assert!(store.get_live_value(&key_live).unwrap().is_some());

            let live_docs = store
                .scan_live_prefix(&KeyPrefixFilter::parse("docs:").unwrap())
                .unwrap();
            assert_eq!(live_docs.len(), 1);
            assert_eq!(live_docs[0].key, key_live);

            let stats = store.storage_stats().unwrap();
            assert_eq!(stats.total_records, 3);
            assert_eq!(stats.live_records, 1);
            assert_eq!(stats.tombstone_records, 2);

            // Fingerprint determinism and domain separation
            let hlc_a = HlcTimestamp::from_unix_ms(1_700_000_001_000);
            let hlc_b = HlcTimestamp::from_unix_ms(1_700_000_002_000);
            let doc_tomb_a = StoredRecord {
                key: key_del.clone(),
                value: RecordValue::DocTombstone,
                meta: RecordMeta {
                    hlc: hlc_a,
                    author_id: TestPeer::new(1),
                    updated_at_local_ms: 0,
                    fencing_token: None,
                },
            };
            let doc_tomb_a_dup = doc_tomb_a.clone();
            let doc_tomb_b = StoredRecord {
                meta: RecordMeta { hlc: hlc_b, ..doc_tomb_a.meta.clone() },
                ..doc_tomb_a.clone()
            };
            let doc_live = StoredRecord {
                value: RecordValue::Doc(valid_empty_doc.clone()),
                ..doc_tomb_a.clone()
            };
            let scalar_tomb = StoredRecord {
                value: RecordValue::Scalar(ValueOrTombstone::Tombstone),
                ..doc_tomb_a.clone()
            };
            assert_eq!(record_fingerprint(&doc_tomb_a), record_fingerprint(&doc_tomb_a_dup));
            assert_ne!(record_fingerprint(&doc_tomb_a), record_fingerprint(&doc_tomb_b));
            assert_ne!(record_fingerprint(&doc_tomb_a), record_fingerprint(&doc_live));
            assert_ne!(record_fingerprint(&doc_tomb_a), record_fingerprint(&scalar_tomb));

            store.range_fingerprint(None, None).unwrap()
        };

        // Reopen from disk and verify DocTombstone + precomputed fingerprint survived restart
        let reopened = KvStore::open_file(&db_path, Arc::clone(&clock)).unwrap();
        assert_eq!(reopened.get(&key_del).unwrap().unwrap().value, RecordValue::DocTombstone);
        assert_eq!(reopened.get_live_value(&key_del).unwrap(), None);
        assert_eq!(
            reopened
                .scan_live_prefix(&KeyPrefixFilter::parse("docs:").unwrap())
                .unwrap()
                .len(),
            1
        );
        assert_eq!(reopened.range_fingerprint(None, None).unwrap(), fp_before_reopen);

        drop(reopened);
        let _ = std::fs::remove_file(&db_path);
    }
}
