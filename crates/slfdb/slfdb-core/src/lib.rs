//! Core types, key prefixes, generic `PeerId` trait, HLC wrapper, CRDT merge primitives,
//! `y-octo` document codec, and wire protocol definitions for `slfdb`.

pub mod clock;
pub mod crdt;
pub mod doc;
pub mod error;
pub mod key;
pub mod peer;
pub mod protocol;

pub use clock::{
    DEFAULT_MAX_FUTURE_DRIFT, HlcClock, HlcTimestamp, OffsetTimeSource, SystemTimeSource,
    TimeSource,
};
pub use crdt::{
    CrdtPolicy, DEFAULT_MAX_MV_SIBLINGS, DEFAULT_MAX_VV_ENTRIES, MergeDecision, MvRegisterState,
    MvSibling, RecordMeta, RecordValue, StoredRecord, ValueOrTombstone, VersionVector,
    compare_lww_order, merge_lww, merge_mv_register,
};
pub use doc::{
    compact_doc_snapshot, diff_doc_update, doc_canonical_fingerprint, encode_doc_state_vector,
    merge_doc_updates, validate_doc_update,
};
pub use error::{ClockError, CodecError, CoreError, KeyError, PeerIdDecodeError};
pub use key::{Key, KeyPrefix, KeyPrefixFilter};
pub use peer::{PeerId, compare_peer_canonical, peer_to_uhlc_id};
pub use protocol::{
    Changeset, ChangesetOp, FrameHeader, FramePayload, LockProposal, WIRE_PROTOCOL_VERSION,
    WireFrame,
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    struct PeerU64(u64, [u8; 8]);

    impl PeerU64 {
        fn new(v: u64) -> Self {
            Self(v, v.to_be_bytes())
        }
    }

    impl PeerId for PeerU64 {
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

    #[derive(Debug)]
    struct FixedTime(u64);
    impl TimeSource for FixedTime {
        fn now_duration(&self) -> Duration {
            Duration::from_millis(self.0)
        }
    }

    #[test]
    fn key_prefix_validation_and_overlap() {
        assert_eq!(Key::parse("docs:note1").unwrap().prefix(), KeyPrefix::Docs);
        assert_eq!(Key::parse("crdt:k1").unwrap().prefix(), KeyPrefix::Crdt);
        assert_eq!(Key::parse("sync:order_1").unwrap().prefix(), KeyPrefix::Sync);
        assert_eq!(Key::parse("locl:cache").unwrap().prefix(), KeyPrefix::Locl);
        assert_eq!(Key::parse("memo:tmp").unwrap().prefix(), KeyPrefix::Memo);

        assert!(Key::parse("unknown:a").is_err());
        assert!(Key::parse("docs:").is_err());
        assert!(Key::parse("plainkey").is_err());

        let f1 = KeyPrefixFilter::parse("sync:abc_").unwrap();
        let f2 = KeyPrefixFilter::parse("sync:abc_1").unwrap();
        let f3 = KeyPrefixFilter::parse("sync:xyz_").unwrap();
        assert!(f1.overlaps(&f2));
        assert!(f2.overlaps(&f1));
        assert!(!f1.overlaps(&f3));
    }

    #[test]
    fn lww_tiebreak_and_tombstone_no_resurrection() {
        let ts = HlcTimestamp::from_parts(1_700_000_000_000, 3);
        let p1 = PeerU64::new(1);
        let p2 = PeerU64::new(2);
        let key = Key::parse("crdt:profile").unwrap();

        let r1 = StoredRecord {
            key: key.clone(),
            value: RecordValue::Scalar(ValueOrTombstone::Value(b"v1".to_vec())),
            meta: RecordMeta {
                hlc: ts,
                author_id: p1.clone(),
                updated_at_local_ms: 100,
                fencing_token: None,
            },
        };
        let r2 = StoredRecord {
            key: key.clone(),
            value: RecordValue::Scalar(ValueOrTombstone::Value(b"v2".to_vec())),
            meta: RecordMeta {
                hlc: ts,
                author_id: p2.clone(),
                updated_at_local_ms: 100,
                fencing_token: None,
            },
        };

        // Higher canonical author bytes wins exact HLC tie
        assert_eq!(merge_lww(Some(&r1), r2.clone()), MergeDecision::Accept(r2.clone()));
        assert_eq!(merge_lww(Some(&r2), r1.clone()), MergeDecision::KeepLocal);
        // Duplicate is KeepLocal
        assert_eq!(merge_lww(Some(&r2), r2.clone()), MergeDecision::KeepLocal);

        // Newer tombstone prevents resurrection by older Put
        let tomb = StoredRecord {
            key,
            value: RecordValue::Scalar(ValueOrTombstone::Tombstone),
            meta: RecordMeta {
                hlc: HlcTimestamp::from_parts(1_700_000_005_000, 0),
                author_id: p1,
                updated_at_local_ms: 200,
                fencing_token: None,
            },
        };
        assert_eq!(merge_lww(Some(&tomb), r2), MergeDecision::KeepLocal);
    }

    #[test]
    fn mv_register_concurrent_siblings_and_convergence() {
        let p1 = PeerU64::new(1);
        let p2 = PeerU64::new(2);
        let ts1 = HlcTimestamp::from_unix_ms(1_700_000_001_000);
        let ts2 = HlcTimestamp::from_unix_ms(1_700_000_002_000);

        let s1 = MvRegisterState::single_write(None, p1.clone(), ts1, ValueOrTombstone::Value(b"a".to_vec()));
        let s2 = MvRegisterState::single_write(None, p2.clone(), ts2, ValueOrTombstone::Value(b"b".to_vec()));

        let (merged, changed) = merge_mv_register(Some(&s1), &s2);
        assert!(changed);
        assert_eq!(merged.siblings.len(), 2);

        // Causal overwrite observing merged context converges to 1 sibling
        let ts3 = HlcTimestamp::from_unix_ms(1_700_000_003_000);
        let s3 = MvRegisterState::single_write(Some(&merged.context), p1, ts3, ValueOrTombstone::Value(b"resolved".to_vec()));
        let (final_state, changed2) = merge_mv_register(Some(&merged), &s3);
        assert!(changed2);
        assert_eq!(final_state.siblings.len(), 1);
        assert_eq!(final_state.live_values(), vec![b"resolved".as_slice()]);
    }

    #[test]
    fn future_clock_guard_rejects_over_10_minutes() {
        let now_ms = 1_700_000_000_000u64;
        let clock = HlcClock::new(PeerU64::new(1), Arc::new(FixedTime(now_ms)));

        let ok_ts = HlcTimestamp::from_unix_ms(now_ms + 9 * 60 * 1000);
        assert!(clock.update_with_remote(ok_ts).is_ok());

        let bad_11m = HlcTimestamp::from_unix_ms(now_ms + 11 * 60 * 1000);
        assert!(matches!(clock.update_with_remote(bad_11m), Err(ClockError::FutureDriftExceeded { .. })));

        let bad_5y = HlcTimestamp::from_unix_ms(now_ms + 5 * 365 * 24 * 3600 * 1000);
        assert!(matches!(clock.update_with_remote(bad_5y), Err(ClockError::FutureDriftExceeded { .. })));
    }

    #[test]
    fn y_octo_doc_merge_diff_compact_and_malformed_guard() {
        let d1 = y_octo::Doc::with_client(1);
        {
            let mut t = d1.get_or_create_text("body").unwrap();
            t.insert(0, "hello").unwrap();
        }
        let u1 = d1.encode_update_v1().unwrap();

        let d2 = y_octo::Doc::with_client(2);
        {
            let mut t = d2.get_or_create_text("body").unwrap();
            t.insert(0, "world").unwrap();
        }
        let u2 = d2.encode_update_v1().unwrap();

        let (m1, changed1) = merge_doc_updates(Some(&u1), &u2).unwrap();
        assert!(changed1);
        let (m2, changed2) = merge_doc_updates(Some(&u2), &u1).unwrap();
        assert!(changed2);

        let doc_a = y_octo::Doc::try_from_binary_v1(&m1).unwrap();
        let doc_b = y_octo::Doc::try_from_binary_v1(&m2).unwrap();
        assert_eq!(
            doc_a.get_or_create_text("body").unwrap().to_string(),
            doc_b.get_or_create_text("body").unwrap().to_string()
        );

        let sv = encode_doc_state_vector(&u1).unwrap();
        let delta = diff_doc_update(&m1, &sv).unwrap();
        assert!(validate_doc_update(&delta).is_ok());

        let compacted = compact_doc_snapshot(&m1).unwrap();
        assert!(validate_doc_update(&compacted).is_ok());

        // Malformed / truncated bytes rejected without panic
        assert!(merge_doc_updates(Some(&m1), &[]).is_err());
        assert!(merge_doc_updates(Some(&m1), &[0xff, 0xff, 0xff]).is_err());
    }

    #[test]
    fn doc_canonical_fingerprint_is_deterministic_across_orders_and_deletes() {
        let d1 = y_octo::Doc::with_client(10);
        {
            let mut t = d1.get_or_create_text("body").unwrap();
            t.insert(0, "hello world").unwrap();
            t.remove(5, 6).unwrap();
        }
        let u1 = d1.encode_update_v1().unwrap();

        let d2 = y_octo::Doc::with_client(20);
        {
            let mut t = d2.get_or_create_text("body").unwrap();
            t.insert(0, "rustacean").unwrap();
            t.remove(0, 4).unwrap();
        }
        let u2 = d2.encode_update_v1().unwrap();

        let (m_ab, _) = merge_doc_updates(Some(&u1), &u2).unwrap();
        let (m_ba, _) = merge_doc_updates(Some(&u2), &u1).unwrap();

        let fp_ab = doc_canonical_fingerprint(&m_ab);
        let fp_ba = doc_canonical_fingerprint(&m_ba);
        assert_eq!(fp_ab, fp_ba, "merged doc fingerprints must match regardless of arrival order");
        assert_ne!(fp_ab, doc_canonical_fingerprint(&u1));
        assert_ne!(fp_ab, doc_canonical_fingerprint(&u2));
    }

    #[test]
    fn hlc_clock_seeded_watermark_survives_clock_rollback() {
        let base_ms = 1_700_000_500_000u64;
        let ts_src = Arc::new(OffsetTimeSource::new(Arc::new(FixedTime(base_ms)), 0));
        let clock = HlcClock::new(PeerU64::new(1), Arc::clone(&ts_src) as Arc<dyn TimeSource>);
        let t1 = clock.now();

        // Simulate restart with system clock rolled back 1 hour
        ts_src.set_offset_ms(-3_600_000);
        let restarted = HlcClock::with_initial_hlc(
            PeerU64::new(1),
            Arc::clone(&ts_src) as Arc<dyn TimeSource>,
            DEFAULT_MAX_FUTURE_DRIFT,
            t1,
        );
        let t2 = restarted.now();
        assert!(t2 > t1, "restarted clock must remain strictly monotonic above seeded watermark");
        assert_eq!(restarted.last_hlc(), t2);
    }

    #[test]
    fn mv_register_bounds_and_deterministic_pruning() {
        let mut state = MvRegisterState::<PeerU64> { siblings: Vec::new(), context: VersionVector::new() };
        for i in 1..=10u64 {
            let s = MvRegisterState::single_write(
                None,
                PeerU64::new(i),
                HlcTimestamp::from_unix_ms(1_700_000_000_000 + i * 1000),
                ValueOrTombstone::Value(vec![i as u8]),
            );
            let (merged, _) = merge_mv_register(Some(&state), &s);
            state = merged;
        }
        assert_eq!(state.siblings.len(), 10);
        assert!(state.validate_bounds(4, 100).is_err());
        assert!(state.validate_bounds(100, 5).is_err());
        assert!(state.validate_bounds(10, 10).is_ok());

        state.enforce_sibling_limit(3);
        assert_eq!(state.siblings.len(), 3);
        // Retained the 3 newest siblings (peers 8, 9, 10)
        let kept: Vec<u64> = state.siblings.iter().map(|s| s.author_id.0).collect();
        assert_eq!(kept, vec![8, 9, 10]);
    }
}
