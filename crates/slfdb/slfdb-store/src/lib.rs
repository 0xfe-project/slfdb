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
    ApplyReport, ChangeListener, KvStore, OptimisticTxn, PessimisticTxn, RangeFingerprint,
    ReadTxn, StoreChange,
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
}
