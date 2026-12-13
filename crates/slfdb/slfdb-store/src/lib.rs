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
    ApplyReport, ChangeListener, DEFAULT_MAX_BATCH_SIZE, KvStore, OptimisticTxn, PessimisticTxn,
    RangeFingerprint, ReadTxn, StoreChange, WriterStats,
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
}
