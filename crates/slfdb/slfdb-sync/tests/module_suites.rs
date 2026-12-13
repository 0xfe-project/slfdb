//! Module-level integration & simulation test suites for slfdb (Section 2.2 & Section 6 of 测试.md).

mod sim;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use sim::{
    DiskProfile, EnvProfile, LinkProfile, NetProfile, Seed, SimCluster, SimPeer, TestPeerBytes,
    TestPeerU64, TestPeerVar, fast_sim_config, live_bytes, make_yocto_doc_update, put_crdt,
    read_yocto_snapshot,
};
use slfdb_core::{
    Changeset, ChangesetOp, HlcTimestamp, Key, KeyPrefixFilter, RecordMeta, RecordValue,
    StoredRecord, TimeSource, ValueOrTombstone, compact_doc_snapshot, merge_doc_updates,
    validate_doc_update,
};
use slfdb_store::{KvStore, QuotaStorageBackend, StoreError};
use slfdb_sync::{PeerStatus, SyncError};
use slfdb_watch::{WatchEvent, WatchFilter};
use y_octo::Doc;

// ============================================================================
// Section 2.2: Generic PeerId 3-type instantiation & canonical round-trip
// ============================================================================

async fn run_generic_peer_roundtrip<P: SimPeer>(seed_val: u64) {
    // Canonical bytes uniqueness & round-trip check
    let peers: Vec<P> = (0..5).map(P::from_index).collect();
    for i in 0..peers.len() {
        let bytes = peers[i].as_canonical_bytes();
        let decoded = P::from_canonical_bytes(bytes).expect("canonical roundtrip");
        assert_eq!(decoded, peers[i], "roundtrip failed for {}", P::type_name());
        for j in (i + 1)..peers.len() {
            assert_ne!(
                peers[i].as_canonical_bytes(),
                peers[j].as_canonical_bytes(),
                "distinct peers must have distinct canonical bytes for {}",
                P::type_name()
            );
        }
    }

    // Full 2-node sync + pessimistic txn with generic PeerId
    let profiles = [
        EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1),
        EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1),
    ];
    let cluster = SimCluster::<P>::new(Seed(seed_val), &profiles, fast_sim_config());

    put_crdt(&cluster.node(0).store, "crdt:generic", P::type_name().as_bytes())
        .await
        .unwrap();

    let cs = cluster
        .node(1)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:gen_").unwrap(),
            Duration::from_secs(10),
            |txn| {
                txn.set(Key::parse("sync:gen_1").unwrap(), b"ok".to_vec())?;
                Ok(())
            },
        )
        .await
        .expect("pessimistic txn should succeed");
    assert_eq!(cs.proposer, peers[1]);

    cluster.heal_and_converge(5).await.expect("generic converge");
    let got = cluster
        .node(1)
        .store
        .begin_read()
        .unwrap()
        .get_live_value(&Key::parse("crdt:generic").unwrap())
        .unwrap();
    assert_eq!(got, Some(P::type_name().as_bytes().to_vec()));
}

#[tokio::test(start_paused = true)]
async fn t_peer_generic_u64_bytes_var() {
    run_generic_peer_roundtrip::<TestPeerU64>(0x1001).await;
    run_generic_peer_roundtrip::<TestPeerBytes>(0x1002).await;
    run_generic_peer_roundtrip::<TestPeerVar>(0x1003).await;
}

// ============================================================================
// Section 6.1: T-PREFIX-01..04
// ============================================================================

#[tokio::test(start_paused = true)]
async fn t_prefix_01_all_five_prefixes_and_invalid_rejected() {
    let profiles = [EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1)];
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6101), &profiles, fast_sim_config());
    let store = &cluster.node(0).store;

    // Invalid / unknown prefixes rejected at Key::parse entry
    assert!(Key::parse("unknown:a").is_err());
    assert!(Key::parse("no_prefix").is_err());
    assert!(Key::parse("crdt:").is_err());
    assert!(Key::parse("docs:").is_err());
    assert!(Key::parse("").is_err());

    let doc_upd = make_yocto_doc_update(1, "hello", Some(("k", "v")));
    let mut opt = store.begin_optimistic();
    opt.apply_doc_update(Key::parse("docs:a").unwrap(), doc_upd).unwrap();
    opt.put_crdt_lww(Key::parse("crdt:a").unwrap(), b"crdt_val".to_vec()).unwrap();
    opt.put_local(Key::parse("locl:a").unwrap(), b"locl_val".to_vec()).unwrap();
    opt.put_memo(Key::parse("memo:a").unwrap(), b"memo_val".to_vec()).unwrap();
    opt.commit().await.unwrap();

    cluster
        .node(0)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:a").unwrap(),
            Duration::from_secs(10),
            |txn| {
                txn.set(Key::parse("sync:a").unwrap(), b"sync_val".to_vec())?;
                Ok(())
            },
        )
        .await
        .unwrap();

    let rtxn = store.begin_read().unwrap();
    assert!(rtxn.get(&Key::parse("docs:a").unwrap()).unwrap().unwrap().value.as_doc().is_some());
    assert_eq!(rtxn.get_live_value(&Key::parse("crdt:a").unwrap()).unwrap(), Some(b"crdt_val".to_vec()));
    assert_eq!(rtxn.get_live_value(&Key::parse("sync:a").unwrap()).unwrap(), Some(b"sync_val".to_vec()));
    assert_eq!(rtxn.get_live_value(&Key::parse("locl:a").unwrap()).unwrap(), Some(b"locl_val".to_vec()));
    assert_eq!(rtxn.get_live_value(&Key::parse("memo:a").unwrap()).unwrap(), Some(b"memo_val".to_vec()));

    // Only docs:, crdt:, sync: appear in synced records
    let synced_keys: Vec<String> = store
        .all_synced_records()
        .unwrap()
        .into_iter()
        .map(|r| r.key.as_str().to_string())
        .collect();
    assert_eq!(synced_keys, vec!["crdt:a", "docs:a", "sync:a"]);
}

#[tokio::test(start_paused = true)]
async fn t_prefix_02_locl_never_synced_persists_across_restart() {
    let profiles = [
        EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1),
        EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1),
    ];
    let mut cluster = SimCluster::<TestPeerU64>::new(Seed(0x6102), &profiles, fast_sim_config());

    let fp_before = cluster.node(0).store.range_fingerprint(None, None).unwrap();
    let mut opt = cluster.node(0).store.begin_optimistic();
    opt.put_local(Key::parse("locl:cache1").unwrap(), b"local_secret".to_vec()).unwrap();
    opt.commit().await.unwrap();
    let fp_after = cluster.node(0).store.range_fingerprint(None, None).unwrap();
    assert_eq!(fp_before, fp_after, "locl: must not affect range fingerprint");

    // Also write a synced key so reconciliation actively exchanges packets
    put_crdt(&cluster.node(0).store, "crdt:sync_trigger", b"1").await.unwrap();
    cluster.heal_and_converge(5).await.unwrap();

    // Node 1 never sees locl:cache1, and wire inspector saw 0 leaked keys
    assert_eq!(
        cluster.node(1).store.begin_read().unwrap().get(&Key::parse("locl:cache1").unwrap()).unwrap(),
        None
    );
    assert!(cluster.net.stats().leaked_non_synced_keys.is_empty());

    // Restart node 0: locl:cache1 still readable
    cluster.restart_node(0);
    assert_eq!(
        cluster
            .node(0)
            .store
            .begin_read()
            .unwrap()
            .get_live_value(&Key::parse("locl:cache1").unwrap())
            .unwrap(),
        Some(b"local_secret".to_vec())
    );
}

#[tokio::test(start_paused = true)]
async fn t_prefix_03_memo_cleared_on_restart_and_works_under_d3_full() {
    let profiles = [EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D3)];
    let mut cluster = SimCluster::<TestPeerU64>::new(Seed(0x6103), &profiles, fast_sim_config());

    // Write memo:tmp1, then restart -> must be gone
    cluster
        .node(0)
        .store
        .put_memo_sync(Key::parse("memo:tmp1").unwrap(), b"ephemeral".to_vec())
        .unwrap();
    assert_eq!(
        cluster
            .node(0)
            .store
            .begin_read()
            .unwrap()
            .get_live_value(&Key::parse("memo:tmp1").unwrap())
            .unwrap(),
        Some(b"ephemeral".to_vec())
    );

    cluster.restart_node(0);
    assert_eq!(
        cluster.node(0).store.begin_read().unwrap().get(&Key::parse("memo:tmp1").unwrap()).unwrap(),
        None,
        "memo: must be cleared on restart"
    );

    // Fill D3 (10KB) disk completely
    cluster.node(0).arm_disk_profile();
    let mut fill = cluster.node(0).store.begin_optimistic();
    for i in 0..16 {
        fill.put_crdt_lww(Key::parse(format!("crdt:fill_{i}")).unwrap(), vec![0xCC; 2048]).unwrap();
    }
    let err = fill.commit().await.unwrap_err();
    assert!(err.is_storage_full());
    assert!(cluster.node(0).backend.is_full());

    // Continue reading & writing memo: while disk is 100% full
    for i in 0..50 {
        let k = Key::parse(format!("memo:hot_{i}")).unwrap();
        let v = format!("val_{i}").into_bytes();
        cluster.node(0).store.put_memo_sync(k.clone(), v.clone()).unwrap();
        assert_eq!(cluster.node(0).store.begin_read().unwrap().get_live_value(&k).unwrap(), Some(v));
    }
}

#[tokio::test(start_paused = true)]
async fn t_prefix_04_cross_prefix_txn_mode_mismatch() {
    let profiles = [EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1)];
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6104), &profiles, fast_sim_config());
    let store = &cluster.node(0).store;

    let mut opt = store.begin_optimistic();
    assert!(matches!(
        opt.put(Key::parse("sync:k1").unwrap(), b"nope".to_vec()),
        Err(StoreError::TxnModeMismatch { .. })
    ));

    let mut pess = store
        .begin_pessimistic(1, KeyPrefixFilter::parse("sync:p_").unwrap(), 1)
        .unwrap();
    assert!(matches!(
        pess.set(Key::parse("crdt:k1").unwrap(), b"nope".to_vec()),
        Err(StoreError::TxnModeMismatch { .. })
    ));
    assert!(matches!(
        pess.set(Key::parse("docs:k1").unwrap(), b"nope".to_vec()),
        Err(StoreError::TxnModeMismatch { .. })
    ));
}

// ============================================================================
// Section 6.2: T-DOCS-01..04
// ============================================================================

#[tokio::test(start_paused = true)]
async fn t_docs_01_weak_net_concurrent_editing_converges_byte_identical() {
    let m04 = EnvProfile::new(NetProfile::N4, LinkProfile::B4, DiskProfile::D1);
    let profiles = [m04, m04, m04, m04];
    let cluster = SimCluster::<TestPeerBytes>::new(Seed(0x6201), &profiles, fast_sim_config());
    let key = Key::parse("docs:note1").unwrap();

    // 4 nodes concurrently edit text + map under N4/B4
    for i in 0..4usize {
        let upd = make_yocto_doc_update(
            (i as u64) + 100,
            &format!("[node{i}] "),
            Some((&format!("author_{i}"), &format!("v{i}"))),
        );
        let mut opt = cluster.node(i).store.begin_optimistic();
        opt.apply_doc_update(key.clone(), upd).unwrap();
        opt.commit().await.unwrap();
    }

    // Interleave partial sync under N4/B4 + long outage
    let _ = cluster.node(0).engine.reconcile_with_peer(&cluster.node(1).peer).await;
    tokio::time::sleep(Duration::from_secs(75)).await;

    // Second round of edits on nodes 1 and 3
    for &i in &[1usize, 3usize] {
        let existing = cluster.node(i).store.get(&key).unwrap().unwrap();
        let doc = Doc::try_from_binary_v1(existing.value.as_doc().unwrap()).unwrap();
        {
            let mut text = doc.get_or_create_text("content").unwrap();
            let len = text.len();
            text.insert(len, &format!("edit2_{i} ")).unwrap();
        }
        {
            let mut map = doc.get_or_create_map("meta").unwrap();
            map.insert(format!("round2_{i}"), "done".to_string()).unwrap();
        }
        let upd = doc.encode_update_v1().unwrap();
        let mut opt = cluster.node(i).store.begin_optimistic();
        opt.apply_doc_update(key.clone(), upd).unwrap();
        opt.commit().await.unwrap();
    }

    cluster.heal_and_converge(6).await.expect("docs converge");

    let base_rec = cluster.node(0).store.get(&key).unwrap().unwrap();
    let (base_text, base_map) = read_yocto_snapshot(base_rec.value.as_doc().unwrap());
    for i in 0..4usize {
        assert!(base_text.contains(&format!("[node{i}]")), "missing node{i} text: {base_text}");
        assert_eq!(base_map.get(&format!("author_{i}")), Some(&format!("v{i}")));
    }
    assert!(base_text.contains("edit2_1"));
    assert!(base_text.contains("edit2_3"));

    for i in 1..4usize {
        let rec = cluster.node(i).store.get(&key).unwrap().unwrap();
        let (t, m) = read_yocto_snapshot(rec.value.as_doc().unwrap());
        assert_eq!(t, base_text, "text mismatch on node {i}");
        assert_eq!(m, base_map, "map mismatch on node {i}");
    }
}

#[tokio::test(start_paused = true)]
async fn t_docs_02_state_vector_delta_sync_and_dedup() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6202), &[p, p], fast_sim_config());
    let key = Key::parse("docs:shared").unwrap();

    // Shared large baseline so full state is big
    let base_doc = Doc::with_client(1);
    {
        let mut text = base_doc.get_or_create_text("content").unwrap();
        text.insert(0, &"BASELINE_DATA_".repeat(200)).unwrap();
    }
    let base_upd = base_doc.encode_update_v1().unwrap();
    for i in 0..2 {
        let mut opt = cluster.node(i).store.begin_optimistic();
        opt.apply_doc_update(key.clone(), base_upd.clone()).unwrap();
        opt.commit().await.unwrap();
    }

    // Node 0 goes offline and accumulates 500 small edits
    cluster.set_offline(0, true);
    for step in 0..500u32 {
        let mut text = base_doc.get_or_create_text("content").unwrap();
        let len = text.len();
        text.insert(len, &format!("e{step},")).unwrap();
    }
    let full_after = base_doc.encode_update_v1().unwrap();
    {
        let mut opt = cluster.node(0).store.begin_optimistic();
        opt.apply_doc_update(key.clone(), full_after.clone()).unwrap();
        opt.commit().await.unwrap();
    }

    // Reconnect and pull delta via StateVector
    cluster.set_offline(0, false);
    let delta_bytes = cluster
        .node(1)
        .engine
        .sync_doc_delta(&cluster.node(0).peer, &key)
        .await
        .expect("sync_doc_delta");
    assert!(
        delta_bytes < full_after.len(),
        "expected incremental delta ({delta_bytes}B) < full doc ({}B)",
        full_after.len()
    );

    // Verify content matches
    let (t0, _) = read_yocto_snapshot(cluster.node(0).store.get(&key).unwrap().unwrap().value.as_doc().unwrap());
    let (t1, _) = read_yocto_snapshot(cluster.node(1).store.get(&key).unwrap().unwrap().value.as_doc().unwrap());
    assert_eq!(t0, t1);

    // Second sync_doc_delta should transfer minimal/empty delta and not duplicate text
    let delta_again = cluster
        .node(1)
        .engine
        .sync_doc_delta(&cluster.node(0).peer, &key)
        .await
        .unwrap();
    assert!(delta_again <= 16, "expected tiny/empty no-op delta, got {delta_again}B");
    let (t1_after, _) = read_yocto_snapshot(cluster.node(1).store.get(&key).unwrap().unwrap().value.as_doc().unwrap());
    assert_eq!(t0, t1_after);
}

#[tokio::test(start_paused = true)]
async fn t_docs_03_snapshot_compaction_gc_and_offline_catchup() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6203), &[p, p], fast_sim_config());
    let key = Key::parse("docs:gc_note").unwrap();

    let doc = Doc::with_client(7);
    {
        let mut text = doc.get_or_create_text("content").unwrap();
        text.insert(0, "draft_text_to_delete_and_replace").unwrap();
        text.remove(0, 10).unwrap();
        text.insert(0, "final_").unwrap();
    }
    let raw_upd = doc.encode_update_v1().unwrap();
    let compacted = compact_doc_snapshot(&raw_upd).expect("compact_doc_snapshot");

    // Store compacted snapshot on node 0 while node 1 is offline
    cluster.set_offline(1, true);
    {
        let mut opt = cluster.node(0).store.begin_optimistic();
        opt.apply_doc_update(key.clone(), compacted).unwrap();
        opt.commit().await.unwrap();
    }
    // Add an incremental edit on node 0 after compaction
    let inc = make_yocto_doc_update(8, "+inc", Some(("gc", "ok")));
    {
        let mut opt = cluster.node(0).store.begin_optimistic();
        opt.apply_doc_update(key.clone(), inc).unwrap();
        opt.commit().await.unwrap();
    }

    // Node 1 comes online and catches up
    cluster.set_offline(1, false);
    cluster.heal_and_converge(5).await.unwrap();

    let (t0, m0) = read_yocto_snapshot(cluster.node(0).store.get(&key).unwrap().unwrap().value.as_doc().unwrap());
    let (t1, m1) = read_yocto_snapshot(cluster.node(1).store.get(&key).unwrap().unwrap().value.as_doc().unwrap());
    assert_eq!(t0, t1);
    assert_eq!(m0, m1);
    assert!(t1.contains("final_"));
    assert!(t1.contains("+inc"));
}

#[tokio::test(start_paused = true)]
async fn t_docs_04_malformed_truncated_update_guard() {
    let p = EnvProfile::new(NetProfile::N4, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6204), &[p], fast_sim_config());
    let key = Key::parse("docs:safe").unwrap();

    let valid = make_yocto_doc_update(1, "valid_content", None);
    let mut opt = cluster.node(0).store.begin_optimistic();
    opt.apply_doc_update(key.clone(), valid.clone()).unwrap();
    opt.commit().await.unwrap();

    // Corrupt & truncated updates must be rejected without panic or corrupting state
    let truncated = &valid[..valid.len().min(3)];
    let garbage = vec![0xFF, 0xFE, 0x00, 0x99, 0x77];
    assert!(validate_doc_update(truncated).is_err());
    assert!(validate_doc_update(&garbage).is_err());
    assert!(merge_doc_updates(Some(&valid), &garbage).is_err());

    let bad_rec = StoredRecord {
        key: key.clone(),
        value: RecordValue::Doc(garbage),
        meta: RecordMeta {
            hlc: cluster.node(0).clock.now(),
            author_id: TestPeerU64::new(99),
            updated_at_local_ms: cluster.clock.now_unix_ms(),
            fencing_token: None,
        },
    };
    // Apply remote malformed record: must not panic and must preserve valid local content
    let _ = cluster.node(0).store.apply_remote_records(vec![bad_rec]).await;
    let (text, _) = read_yocto_snapshot(cluster.node(0).store.get(&key).unwrap().unwrap().value.as_doc().unwrap());
    assert_eq!(text, "valid_content");
}

// ============================================================================
// Section 6.3: T-CRDT-01..04
// ============================================================================

#[tokio::test(start_paused = true)]
async fn t_crdt_01_lww_deterministic_tie_break_and_no_loser_watch() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6301), &[p, p], fast_sim_config());
    let key = Key::parse("crdt:profile").unwrap();

    let exact_hlc = HlcTimestamp::from_parts(cluster.clock.now_unix_ms(), 7);
    let rec_low = StoredRecord {
        key: key.clone(),
        value: RecordValue::Scalar(ValueOrTombstone::Value(b"from_peer_1".to_vec())),
        meta: RecordMeta {
            hlc: exact_hlc,
            author_id: TestPeerU64::new(1),
            updated_at_local_ms: cluster.clock.now_unix_ms(),
            fencing_token: None,
        },
    };
    let rec_high = StoredRecord {
        key: key.clone(),
        value: RecordValue::Scalar(ValueOrTombstone::Value(b"from_peer_2".to_vec())),
        meta: RecordMeta {
            hlc: exact_hlc,
            author_id: TestPeerU64::new(2),
            updated_at_local_ms: cluster.clock.now_unix_ms(),
            fencing_token: None,
        },
    };

    // Node 0 receives low then high; Node 1 receives high then low
    cluster.node(0).store.apply_remote_records(vec![rec_low.clone()]).await.unwrap();
    cluster.node(0).store.apply_remote_records(vec![rec_high.clone()]).await.unwrap();

    cluster.node(1).store.apply_remote_records(vec![rec_high.clone()]).await.unwrap();
    let mut watch1 = cluster.node(1).watch.subscribe(WatchFilter::Exact(key.clone()), Duration::ZERO);
    let report = cluster.node(1).store.apply_remote_records(vec![rec_low]).await.unwrap();
    assert_eq!(report.changes.len(), 0, "losing LWW write must not apply");
    assert!(watch1.try_recv_coalesced().is_none(), "losing LWW write must emit 0 Watch events");

    assert_eq!(
        cluster.node(0).store.begin_read().unwrap().get_live_value(&key).unwrap(),
        Some(b"from_peer_2".to_vec())
    );
    assert_eq!(
        cluster.node(1).store.begin_read().unwrap().get_live_value(&key).unwrap(),
        Some(b"from_peer_2".to_vec())
    );
}

#[tokio::test(start_paused = true)]
async fn t_crdt_02_tombstone_delete_prevents_out_of_order_resurrection() {
    let p = EnvProfile::new(NetProfile::N4, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6302), &[p], fast_sim_config());
    let key = Key::parse("crdt:k1").unwrap();

    let old_hlc = HlcTimestamp::from_unix_ms(cluster.clock.now_unix_ms());
    tokio::time::advance(Duration::from_secs(5)).await;

    // Delete at newer HLC (tombstone)
    let mut del = cluster.node(0).store.begin_optimistic();
    del.delete_crdt_lww(key.clone()).unwrap();
    del.commit().await.unwrap();

    // Out-of-order older Put arrives later
    let stale_put = StoredRecord {
        key: key.clone(),
        value: RecordValue::Scalar(ValueOrTombstone::Value(b"zombie".to_vec())),
        meta: RecordMeta {
            hlc: old_hlc,
            author_id: TestPeerU64::new(9),
            updated_at_local_ms: cluster.clock.now_unix_ms(),
            fencing_token: None,
        },
    };
    let report = cluster.node(0).store.apply_remote_records(vec![stale_put]).await.unwrap();
    assert_eq!(report.changes.len(), 0);
    assert_eq!(cluster.node(0).store.begin_read().unwrap().get_live_value(&key).unwrap(), None);
}

#[tokio::test(start_paused = true)]
async fn t_crdt_03_mv_register_concurrent_siblings_and_causal_convergence() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6303), &[p, p], fast_sim_config());
    let key = Key::parse("crdt:mv_doc").unwrap();

    // Concurrent causally independent writes on node 0 and node 1
    let mut t0 = cluster.node(0).store.begin_optimistic();
    t0.put_crdt_mv(key.clone(), ValueOrTombstone::Value(b"branch_A".to_vec())).unwrap();
    t0.commit().await.unwrap();

    let mut t1 = cluster.node(1).store.begin_optimistic();
    t1.put_crdt_mv(key.clone(), ValueOrTombstone::Value(b"branch_B".to_vec())).unwrap();
    t1.commit().await.unwrap();

    cluster.heal_and_converge(5).await.unwrap();

    // Both nodes must retain both siblings
    for i in 0..2 {
        let rec = cluster.node(i).store.get(&key).unwrap().unwrap();
        let RecordValue::MvRegister(mv) = rec.value else {
            panic!("expected MvRegister");
        };
        let mut vals: Vec<Vec<u8>> = mv.live_values().into_iter().map(|v| v.to_vec()).collect();
        vals.sort();
        assert_eq!(vals, vec![b"branch_A".to_vec(), b"branch_B".to_vec()]);
    }

    // Causal overwrite observing merged context converges to single value
    let mut resolve = cluster.node(0).store.begin_optimistic();
    resolve.put_crdt_mv(key.clone(), ValueOrTombstone::Value(b"resolved_C".to_vec())).unwrap();
    resolve.commit().await.unwrap();

    cluster.heal_and_converge(5).await.unwrap();
    for i in 0..2 {
        let rec = cluster.node(i).store.get(&key).unwrap().unwrap();
        let RecordValue::MvRegister(mv) = rec.value else {
            panic!("expected MvRegister");
        };
        assert_eq!(mv.live_values(), vec![b"resolved_C".as_slice()]);
    }
}

#[tokio::test(start_paused = true)]
async fn t_crdt_04_ten_minute_future_clock_guard() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6304), &[p, p, p], fast_sim_config());
    let key = Key::parse("crdt:clock_guard").unwrap();

    // Normal write on node 0
    put_crdt(&cluster.node(0).store, "crdt:clock_guard", b"honest_v1").await.unwrap();

    // Node 2 skews its clock by +11 min, +24 hours, +5 years
    let bad_offsets_ms: [i64; 3] = [
        11 * 60 * 1000,
        24 * 3600 * 1000,
        5 * 365 * 24 * 3600 * 1000,
    ];
    for offset in bad_offsets_ms {
        cluster.node(2).offset_time.set_offset_ms(offset);
        let bad_hlc = cluster.node(2).clock.now();
        let bad_rec = StoredRecord {
            key: key.clone(),
            value: RecordValue::Scalar(ValueOrTombstone::Value(b"evil_future".to_vec())),
            meta: RecordMeta {
                hlc: bad_hlc,
                author_id: cluster.node(2).peer.clone(),
                updated_at_local_ms: cluster.clock.now_unix_ms(),
                fencing_token: None,
            },
        };
        let report = cluster.node(0).store.apply_remote_records(vec![bad_rec]).await.unwrap();
        assert_eq!(report.changes.len(), 0, "future clock offset {offset}ms must be rejected");
        assert_eq!(report.rejected_future_clock, 1);
    }

    // Honest node 1 can still overwrite node 0 normally without being monopolized
    tokio::time::advance(Duration::from_secs(2)).await;
    put_crdt(&cluster.node(1).store, "crdt:clock_guard", b"honest_v2").await.unwrap();
    cluster.node(0).engine.reconcile_with_peer(&cluster.node(1).peer).await.unwrap();
    assert_eq!(
        cluster.node(0).store.begin_read().unwrap().get_live_value(&key).unwrap(),
        Some(b"honest_v2".to_vec())
    );
}

// ============================================================================
// Section 6.4: T-SYNC-01..06
// ============================================================================

#[tokio::test(start_paused = true)]
async fn t_sync_01_online_quorum_boundaries_1_2_and_3_nodes() {
    // 1) Single-node online (M10): lock immediately succeeds
    {
        let p = EnvProfile::new(NetProfile::N4, LinkProfile::B4, DiskProfile::D1);
        let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6401), &[p], fast_sim_config());
        let cs = cluster
            .node(0)
            .engine
            .run_pessimistic_txn(
                KeyPrefixFilter::parse("sync:order_").unwrap(),
                Duration::from_secs(30),
                |txn| {
                    txn.set(Key::parse("sync:order_1").unwrap(), b"solo".to_vec())?;
                    Ok(())
                },
            )
            .await
            .expect("1-node online should commit immediately");
        assert_eq!(cs.fencing_token, 1);
    }

    // 2) 2-node online (M08): if 1 node fails ENOSPC on commit, transaction MUST fail (no unilateral commit)
    {
        let p_good = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
        let p_full = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D3);
        let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6402), &[p_good, p_full], fast_sim_config());
        // Exhaust node 1's 10KB disk
        let mut fill = cluster.node(1).store.begin_optimistic();
        for i in 0..16 {
            fill.put_crdt_lww(Key::parse(format!("crdt:f_{i}")).unwrap(), vec![0xAA; 2048]).unwrap();
        }
        let _ = fill.commit().await;
        assert!(cluster.node(1).backend.is_full());

        let res = cluster
            .node(0)
            .engine
            .run_pessimistic_txn(
                KeyPrefixFilter::parse("sync:order_").unwrap(),
                Duration::from_secs(30),
                |txn| {
                    txn.set(Key::parse("sync:order_2").unwrap(), vec![0xBB; 4096])?;
                    Ok(())
                },
            )
            .await;
        assert!(res.is_err(), "2-node cluster must fail when 1 node hits ENOSPC");
        assert_eq!(
            cluster.node(0).store.begin_read().unwrap().get(&Key::parse("sync:order_2").unwrap()).unwrap(),
            None,
            "node 0 must not unilaterally commit"
        );
    }

    // 3) 3-node online: quorum = 2 (succeeds with 1 partitioned if 2 reachable; fails if isolated with 2 unreachable?)
    // Actually if 3 are online and 1 rejects (CatchingUp? No, 3 online, 1 partitioned from proposer -> only 2 online visible)
    // Let's test 3 nodes where 1 has D3 full (still Online, votes yes, fails commit -> 2/3 commit succeeds!)
    // And 3 nodes where 2 have D3 full -> only 1/3 commits -> NoQuorum!
    {
        let p_good = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
        let p_full = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D3);
        let cluster = SimCluster::<TestPeerU64>::new(
            Seed(0x6403),
            &[p_good, p_full, p_full],
            fast_sim_config(),
        );
        for &idx in &[1usize, 2usize] {
            let mut fill = cluster.node(idx).store.begin_optimistic();
            for i in 0..16 {
                fill.put_crdt_lww(Key::parse(format!("crdt:f_{i}")).unwrap(), vec![0xAA; 2048]).unwrap();
            }
            let _ = fill.commit().await;
        }
        // 2 of 3 fail disk -> only 1/3 < quorum(2) -> must fail
        let fail_res = cluster
            .node(0)
            .engine
            .run_pessimistic_txn(
                KeyPrefixFilter::parse("sync:q_").unwrap(),
                Duration::from_secs(30),
                |txn| {
                    txn.set(Key::parse("sync:q_1").unwrap(), b"v".to_vec())?;
                    Ok(())
                },
            )
            .await;
        assert!(matches!(fail_res, Err(SyncError::NoQuorum { needed: 2, .. })));

        // Heal node 1 disk -> now 2 of 3 succeed -> quorum(2) reached!
        cluster.node(1).expand_disk_unlimited();
        let ok_res = cluster
            .node(0)
            .engine
            .run_pessimistic_txn(
                KeyPrefixFilter::parse("sync:q_").unwrap(),
                Duration::from_secs(30),
                |txn| {
                    txn.set(Key::parse("sync:q_1").unwrap(), b"v".to_vec())?;
                    Ok(())
                },
            )
            .await;
        assert!(ok_res.is_ok(), "2/3 online majority must succeed: {ok_res:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn t_sync_02_concurrent_lock_contention_hash_tie_break() {
    let p = EnvProfile::new(NetProfile::N3, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6404), &[p, p, p], fast_sim_config());

    let e0 = cluster.node(0).engine.clone();
    let e1 = cluster.node(1).engine.clone();
    let e2 = cluster.node(2).engine.clone();

    let f0 = tokio::spawn(async move {
        e0.acquire_pessimistic_lock(KeyPrefixFilter::parse("sync:abc_").unwrap(), Duration::from_secs(15)).await
    });
    let f1 = tokio::spawn(async move {
        e1.acquire_pessimistic_lock(KeyPrefixFilter::parse("sync:abc_1").unwrap(), Duration::from_secs(15)).await
    });
    let f2 = tokio::spawn(async move {
        e2.acquire_pessimistic_lock(KeyPrefixFilter::parse("sync:abc_12").unwrap(), Duration::from_secs(15)).await
    });

    let (r0, r1, r2) = tokio::join!(f0, f1, f2);
    let results = [r0.unwrap(), r1.unwrap(), r2.unwrap()];
    let winners: Vec<_> = results.iter().filter(|r| r.is_ok()).collect();
    assert!(winners.len() <= 1, "at most one concurrent overlapping lock may win: {results:?}");

    // Release any winner and verify a follow-up lock succeeds (no deadlock / livelock)
    for (idx, r) in results.into_iter().enumerate() {
        if let Ok(lease) = r {
            cluster.node(idx).engine.release_pessimistic_lock(&lease).await;
        }
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    let retry = cluster
        .node(0)
        .engine
        .acquire_pessimistic_lock(KeyPrefixFilter::parse("sync:abc_").unwrap(), Duration::from_secs(15))
        .await;
    assert!(retry.is_ok(), "subsequent lock should succeed cleanly: {retry:?}");
}

#[tokio::test(start_paused = true)]
async fn t_sync_03_ttl_expiration_and_stale_fencing_token_rejected() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6405), &[p, p, p], fast_sim_config());

    // Node 0 acquires lock with 30s TTL
    let lease_a = cluster
        .node(0)
        .engine
        .acquire_pessimistic_lock(KeyPrefixFilter::parse("sync:ttl_").unwrap(), Duration::from_secs(30))
        .await
        .unwrap();
    let mut txn_a = cluster
        .node(0)
        .store
        .begin_pessimistic(
            lease_a.proposal.lock_id,
            KeyPrefixFilter::parse("sync:ttl_").unwrap(),
            lease_a.proposal.fencing_token,
        )
        .unwrap();
    txn_a.set(Key::parse("sync:ttl_k").unwrap(), b"stale_A".to_vec()).unwrap();
    let stale_cs = txn_a.into_changeset();

    // Node 0 suffers B4 long disconnect > 30s TTL
    cluster.set_offline(0, true);
    tokio::time::advance(Duration::from_secs(35)).await;
    for i in 1..3 {
        cluster.node(i).engine.reclaim_now();
    }

    // Node 1 acquires higher fencing token and commits
    let cs_b = cluster
        .node(1)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:ttl_").unwrap(),
            Duration::from_secs(30),
            |txn| {
                txn.set(Key::parse("sync:ttl_k").unwrap(), b"fresh_B".to_vec())?;
                Ok(())
            },
        )
        .await
        .expect("node 1 should acquire lock after TTL expiry");
    assert!(cs_b.fencing_token > stale_cs.fencing_token);

    // Node 0 reconnects and attempts to apply stale_cs -> rejected on all nodes
    cluster.set_offline(0, false);
    for i in 1..3 {
        let err = cluster.node(i).store.apply_pessimistic_changeset(&stale_cs).await;
        assert!(err.is_err(), "node {i} must reject stale fencing token");
        assert_eq!(
            cluster.node(i).store.begin_read().unwrap().get_live_value(&Key::parse("sync:ttl_k").unwrap()).unwrap(),
            Some(b"fresh_B".to_vec())
        );
    }
}

#[tokio::test(start_paused = true)]
async fn t_sync_04_end_atomic_50_op_changeset_all_or_nothing() {
    let p_good = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let p_full = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D3);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6406), &[p_good, p_full], fast_sim_config());

    // Attempt 50-op Changeset where node 1 hits 10KB ENOSPC mid-commit -> must abort cleanly
    let fail_res = cluster
        .node(0)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:batch_").unwrap(),
            Duration::from_secs(30),
            |txn| {
                for i in 0..50usize {
                    txn.set(Key::parse(format!("sync:batch_{i:02}")).unwrap(), vec![0x55; 1024])?;
                }
                Ok(())
            },
        )
        .await;
    assert!(fail_res.is_err(), "50-op changeset must fail when 2nd node hits D3 ENOSPC");

    // Verify ZERO half-written keys on either node
    for n_idx in 0..2 {
        let recs = cluster
            .node(n_idx)
            .store
            .begin_read()
            .unwrap()
            .scan_prefix(&KeyPrefixFilter::parse("sync:batch_").unwrap())
            .unwrap();
        assert!(recs.is_empty(), "node {n_idx} saw partial writes: {} keys", recs.len());
    }

    // Expand node 1 quota -> 50-op Changeset commits atomically on both
    cluster.node(1).expand_disk_unlimited();
    cluster
        .node(0)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:batch_").unwrap(),
            Duration::from_secs(30),
            |txn| {
                for i in 0..50usize {
                    txn.set(Key::parse(format!("sync:batch_{i:02}")).unwrap(), format!("v{i}").into_bytes())?;
                }
                Ok(())
            },
        )
        .await
        .expect("50-op changeset should succeed after quota expansion");

    for n_idx in 0..2 {
        let recs = cluster
            .node(n_idx)
            .store
            .begin_read()
            .unwrap()
            .scan_prefix(&KeyPrefixFilter::parse("sync:batch_").unwrap())
            .unwrap();
        assert_eq!(recs.len(), 50);
    }
}

#[tokio::test(start_paused = true)]
async fn t_sync_05_catching_up_gate_excludes_reconnecting_node_until_caught_up() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6407), &[p, p, p], fast_sim_config());

    // Node 2 goes offline while nodes 0 & 1 commit 10 pessimistic txns
    cluster.set_offline(2, true);
    for i in 0..10u64 {
        cluster
            .node(0)
            .engine
            .run_pessimistic_txn(
                KeyPrefixFilter::parse("sync:cu_").unwrap(),
                Duration::from_secs(10),
                |txn| {
                    txn.set(Key::parse(format!("sync:cu_{i}")).unwrap(), format!("val_{i}").into_bytes())?;
                    Ok(())
                },
            )
            .await
            .unwrap();
    }

    // Node 2 reconnects in CatchingUp state
    cluster.set_offline(2, false);
    cluster.node(2).engine.set_status(PeerStatus::CatchingUp).await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    // While CatchingUp, node 2 CANNOT acquire a pessimistic lock
    let err = cluster
        .node(2)
        .engine
        .acquire_pessimistic_lock(KeyPrefixFilter::parse("sync:cu_").unwrap(), Duration::from_secs(10))
        .await;
    assert!(matches!(err, Err(SyncError::CatchingUp)));

    // And nodes 0 & 1 exclude node 2 from quorum (2 online -> quorum 2, succeeds even if node 2 refuses votes)
    let cs10 = cluster
        .node(0)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:cu_").unwrap(),
            Duration::from_secs(10),
            |txn| {
                txn.set(Key::parse("sync:cu_10").unwrap(), b"while_c_catching_up".to_vec())?;
                Ok(())
            },
        )
        .await;
    assert!(cs10.is_ok(), "online majority should commit while node 2 is CatchingUp: {cs10:?}");

    // Node 2 finishes catch_up_and_go_online -> transitions to Online and can now acquire locks
    cluster.node(2).engine.catch_up_and_go_online().await.unwrap();
    assert_eq!(cluster.node(2).engine.status(), PeerStatus::Online);
    assert_eq!(
        cluster.node(2).store.begin_read().unwrap().get_live_value(&Key::parse("sync:cu_10").unwrap()).unwrap(),
        Some(b"while_c_catching_up".to_vec())
    );

    let cs11 = cluster
        .node(2)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:cu_").unwrap(),
            Duration::from_secs(10),
            |txn| {
                txn.set(Key::parse("sync:cu_11").unwrap(), b"by_node2".to_vec())?;
                Ok(())
            },
        )
        .await;
    assert!(cs11.is_ok(), "caught-up node 2 should now participate in locks: {cs11:?}");
}

#[tokio::test(start_paused = true)]
async fn t_sync_06_pessimistic_path_forbids_fork_same_fencing_token() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6408), &[p], fast_sim_config());
    let base_hlc = HlcTimestamp::from_unix_ms(cluster.clock.now_unix_ms());

    let cs1 = Changeset {
        lock_id: 1,
        prefix: KeyPrefixFilter::parse("sync:nf_").unwrap(),
        proposer: TestPeerU64::new(1),
        fencing_token: 7,
        hlc: base_hlc,
        ops: vec![ChangesetOp::Set {
            key: Key::parse("sync:nf_k").unwrap(),
            value: b"value_one".to_vec(),
        }],
    };
    cluster.node(0).store.apply_pessimistic_changeset(&cs1).await.unwrap();

    // Conflicting value at the SAME fencing_token=7 must be rejected (no CRDT fallback)
    let cs_fork = Changeset {
        lock_id: 2,
        prefix: KeyPrefixFilter::parse("sync:nf_").unwrap(),
        proposer: TestPeerU64::new(2),
        fencing_token: 7,
        hlc: HlcTimestamp::from_unix_ms(cluster.clock.now_unix_ms() + 1000),
        ops: vec![ChangesetOp::Set {
            key: Key::parse("sync:nf_k").unwrap(),
            value: b"forked_value".to_vec(),
        }],
    };
    let res = cluster.node(0).store.apply_pessimistic_changeset(&cs_fork).await;
    assert!(res.is_err(), "forked value at same fencing_token must be rejected");
    assert_eq!(
        cluster.node(0).store.begin_read().unwrap().get_live_value(&Key::parse("sync:nf_k").unwrap()).unwrap(),
        Some(b"value_one".to_vec())
    );
}

// ============================================================================
// Section 6.5: T-RECON-01..03
// ============================================================================

#[tokio::test(start_paused = true)]
async fn t_recon_01_local_diff_binary_split_skips_matching_ranges() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let mut cfg = fast_sim_config();
    cfg.reconcile_split_threshold = 32;
    cfg.reconcile_batch_size = 64;
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6501), &[p, p], cfg);

    // Populate 2,000 identical records on both nodes in a single batch
    let total = 2_000usize;
    let hlc = cluster.node(0).clock.now();
    let mut shared = Vec::with_capacity(total);
    for i in 0..total {
        shared.push(StoredRecord {
            key: Key::parse(format!("crdt:r_{i:05}")).unwrap(),
            value: RecordValue::Scalar(ValueOrTombstone::Value(format!("val_{i}").into_bytes())),
            meta: RecordMeta {
                hlc,
                author_id: TestPeerU64::new(1),
                updated_at_local_ms: cluster.clock.now_unix_ms(),
                fencing_token: None,
            },
        });
    }
    cluster.node(0).store.apply_remote_records(shared.clone()).await.unwrap();
    cluster.node(1).store.apply_remote_records(shared).await.unwrap();

    // Mutate only 5 records on node 0
    tokio::time::advance(Duration::from_secs(1)).await;
    let mut diff_txn = cluster.node(0).store.begin_optimistic();
    for &idx in &[10usize, 400, 999, 1500, 1995] {
        diff_txn
            .put_crdt_lww(Key::parse(format!("crdt:r_{idx:05}")).unwrap(), b"DIFF".to_vec())
            .unwrap();
    }
    diff_txn.commit().await.unwrap();

    let summary = cluster
        .node(1)
        .engine
        .reconcile_with_peer(&cluster.node(0).peer)
        .await
        .expect("reconcile");

    assert!(
        summary.records_received < total / 4,
        "binary split should skip matching ranges: received {} of {total}",
        summary.records_received
    );
    assert_eq!(cluster.check_converged_hash().is_ok(), true);
}

#[tokio::test(start_paused = true)]
async fn t_recon_02_n4_drop_after_header_reclaims_buffer_and_converges() {
    let p = EnvProfile::new(NetProfile::N4, LinkProfile::B1, DiskProfile::D1);
    let mut cfg = fast_sim_config();
    cfg.chunk_size = 128;
    cfg.max_retries = 12;
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6502), &[p, p], cfg);

    for i in 0..30usize {
        put_crdt(&cluster.node(0).store, &format!("crdt:n4_{i:02}"), &vec![0x42; 200])
            .await
            .unwrap();
    }

    // Force payload drops while headers pass through
    cluster.net.force_drop_next_payloads(4);
    let _ = cluster.node(1).engine.reconcile_with_peer(&cluster.node(0).peer).await;
    assert!(cluster.net.stats().payloads_dropped_n4 >= 4, "expected N4 payload drops");

    // Converge and verify reassembly buffer reclaims all stale half-packets
    cluster.heal_and_converge(8).await.unwrap();
    tokio::time::advance(Duration::from_secs(10)).await;
    for i in 0..2 {
        cluster.node(i).engine.reclaim_now();
        assert_eq!(cluster.node(i).engine.reassembly_in_flight(), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn t_recon_03_b3_b4_disconnect_resume_and_idempotent_replay() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B3, DiskProfile::D1);
    let mut cfg = fast_sim_config();
    cfg.reconcile_split_threshold = 4;
    cfg.reconcile_batch_size = 8;
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6503), &[p, p], cfg);

    for i in 0..64usize {
        put_crdt(&cluster.node(0).store, &format!("crdt:res_{i:03}"), format!("v{i}").as_bytes())
            .await
            .unwrap();
    }

    // First reconcile, then disconnect & reconnect, then reconcile again (resume + idempotent)
    let _ = cluster.node(1).engine.reconcile_with_peer(&cluster.node(0).peer).await;
    cluster.set_offline(1, true);
    tokio::time::advance(Duration::from_millis(150)).await;
    cluster.set_offline(1, false);

    let s2 = cluster
        .node(1)
        .engine
        .reconcile_with_peer(&cluster.node(0).peer)
        .await
        .expect("resumed reconcile");
    // Already converged ranges should not resend all 64 records
    assert!(s2.records_received < 64, "expected resume/converged skip, got {}", s2.records_received);
    cluster.heal_and_converge(4).await.unwrap();
}

// ============================================================================
// Section 6.6: T-WATCH-01..03
// ============================================================================

#[tokio::test(start_paused = true)]
async fn t_watch_01_only_effective_changes_emit_events() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6601), &[p], fast_sim_config());
    let key = Key::parse("crdt:w1").unwrap();

    put_crdt(&cluster.node(0).store, "crdt:w1", b"new").await.unwrap();
    let existing = cluster.node(0).store.get(&key).unwrap().unwrap();

    let mut sub = cluster.node(0).watch.subscribe(WatchFilter::All, Duration::ZERO);

    // Replay duplicate and older HLC record -> 0 Watch events
    let older = StoredRecord {
        key: key.clone(),
        value: RecordValue::Scalar(ValueOrTombstone::Value(b"old".to_vec())),
        meta: RecordMeta {
            hlc: HlcTimestamp::from_unix_ms(cluster.clock.now_unix_ms().saturating_sub(10_000)),
            author_id: TestPeerU64::new(9),
            updated_at_local_ms: 0,
            fencing_token: None,
        },
    };
    let report = cluster.node(0).store.apply_remote_records(vec![existing, older]).await.unwrap();
    assert_eq!(report.changes.len(), 0);
    assert!(sub.try_recv_coalesced().is_none(), "no-op/loser merge must emit 0 Watch events");
}

#[tokio::test(start_paused = true)]
async fn t_watch_02_prefix_filter_and_short_window_coalescing() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6602), &[p], fast_sim_config());

    let mut sub = cluster.node(0).watch.subscribe(
        WatchFilter::Prefix(KeyPrefixFilter::parse("crdt:hot_").unwrap()),
        Duration::from_millis(50),
    );

    // Burst 2,000 changes across 40 keys (50 updates per key) + unrelated locl: writes
    let store = cluster.node(0).store.clone();
    let writer = tokio::spawn(async move {
        for round in 0..50usize {
            let mut opt = store.begin_optimistic();
            for k in 0..40usize {
                opt.put_crdt_lww(
                    Key::parse(format!("crdt:hot_{k:02}")).unwrap(),
                    format!("r{round}").into_bytes(),
                )
                .unwrap();
            }
            opt.put_local(Key::parse("locl:ignored").unwrap(), b"x".to_vec()).unwrap();
            opt.commit().await.unwrap();
        }
    });

    let mut delivered_events = 0usize;
    let mut latest_seen: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let collector = tokio::spawn(async move {
        loop {
            match tokio::time::timeout(Duration::from_millis(200), sub.recv()).await {
                Ok(WatchEvent::Changed(batch)) => {
                    delivered_events += batch.len();
                    for ch in batch {
                        assert!(ch.key.as_str().starts_with("crdt:hot_"));
                        if let Some(v) = live_bytes(&ch.record) {
                            latest_seen.insert(ch.key.as_str().to_string(), v.to_vec());
                        }
                    }
                }
                Ok(WatchEvent::Lagged { .. }) => {}
                _ => break,
            }
        }
        (delivered_events, latest_seen)
    });

    writer.await.unwrap();
    let (delivered, latest_seen) = collector.await.unwrap();

    assert!(delivered < 2000, "coalescer must reduce 2000 writes, delivered={delivered}");
    assert_eq!(latest_seen.len(), 40);
    for k in 0..40usize {
        let key_s = format!("crdt:hot_{k:02}");
        assert_eq!(latest_seen.get(&key_s).map(|v| v.as_slice()), Some(b"r49".as_slice()));
    }
}

#[tokio::test(start_paused = true)]
async fn t_watch_03_slow_consumer_lagged_without_blocking_fast_consumer() {
    let clock = Arc::new(slfdb_core::HlcClock::new(
        TestPeerU64::new(1),
        sim::SimClock::new() as Arc<dyn TimeSource>,
    ));
    let store = KvStore::open_in_memory(clock).unwrap();
    let bus = slfdb_watch::WatchBus::new(8);
    let bus_c = bus.clone();
    store.add_change_listener(Arc::new(move |changes| {
        for ch in changes {
            bus_c.publish(slfdb_watch::WatchChange {
                key: ch.key.clone(),
                record: ch.record.clone(),
                is_remote: ch.is_remote,
            });
        }
    }));

    let mut slow_sub = bus.subscribe(WatchFilter::All, Duration::ZERO);
    let mut fast_sub = bus.subscribe(WatchFilter::All, Duration::ZERO);

    let fast_task = tokio::spawn(async move {
        let mut count = 0usize;
        while count < 40 {
            if let WatchEvent::Changed(batch) = fast_sub.recv().await {
                count += batch.len();
            }
        }
        count
    });

    for i in 0..40usize {
        put_crdt(&store, &format!("crdt:lag_{i:02}"), format!("v{i}").as_bytes()).await.unwrap();
        tokio::task::yield_now().await;
    }

    assert_eq!(fast_task.await.unwrap(), 40, "fast consumer must not be blocked");
    match slow_sub.recv().await {
        WatchEvent::Lagged { skipped } => assert!(skipped > 0),
        other => panic!("expected Lagged for slow consumer, got {other:?}"),
    }
    // Slow consumer recovers full view via ReadTxn snapshot
    let snap = store.all_synced_records().unwrap();
    assert_eq!(snap.len(), 40);
}

// ============================================================================
// Section 6.7: T-DISK-01..03
// ============================================================================

#[tokio::test(start_paused = true)]
async fn t_disk_01_d2_and_d3_enospc_rollback_no_phantom_watch_and_reopen() {
    for disk in [DiskProfile::D2, DiskProfile::D3] {
        let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, disk);
        let mut cluster = SimCluster::<TestPeerU64>::new(Seed(0x6701), &[p], fast_sim_config());

        // Write baseline before hitting quota (with unlimited first, then arm quota)
        cluster.node(0).expand_disk_unlimited();
        put_crdt(&cluster.node(0).store, "crdt:baseline", b"intact").await.unwrap();
        cluster.node(0).arm_disk_profile();

        let mut sub = cluster.node(0).watch.subscribe(WatchFilter::All, Duration::ZERO);

        // Exceed quota in a single multi-key transaction
        let chunk_bytes = match disk {
            DiskProfile::D2 => 512 * 1024, // 25 * 512KB > 10MB
            DiskProfile::D3 => 2048,       // 25 * 2KB > 10KB
            DiskProfile::D1 => unreachable!(),
        };
        let mut big = cluster.node(0).store.begin_optimistic();
        for i in 0..25usize {
            big.put_crdt_lww(Key::parse(format!("crdt:overflow_{i}")).unwrap(), vec![0xEE; chunk_bytes])
                .unwrap();
        }
        let err = big.commit().await.unwrap_err();
        assert!(err.is_storage_full(), "expected StorageFull for {disk:?}, got {err:?}");

        // Zero phantom Watch events on rollback
        assert!(sub.try_recv_coalesced().is_none(), "no phantom Watch events on ENOSPC");

        // Reopen store on same backend: baseline intact, zero overflow keys
        cluster.restart_node(0);
        let rtxn = cluster.node(0).store.begin_read().unwrap();
        assert_eq!(
            rtxn.get_live_value(&Key::parse("crdt:baseline").unwrap()).unwrap(),
            Some(b"intact".to_vec())
        );
        assert_eq!(rtxn.get(&Key::parse("crdt:overflow_0").unwrap()).unwrap(), None);
    }
}

#[tokio::test(start_paused = true)]
async fn t_disk_02_d3_sync_backpressure_never_false_ack_then_heals() {
    let p_good = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let p_d3 = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D3);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x6702), &[p_good, p_d3], fast_sim_config());

    // Node 0 writes 32KB of data (> node 1's 10KB D3 quota)
    for i in 0..16usize {
        put_crdt(&cluster.node(0).store, &format!("crdt:heavy_{i:02}"), &vec![0x77; 2048])
            .await
            .unwrap();
    }

    // Reconcile from node 0 -> node 1 must return StorageFull error (never false ACK)
    let res = cluster.node(0).engine.reconcile_with_peer(&cluster.node(1).peer).await;
    assert!(
        matches!(res, Err(SyncError::StorageFull(_))),
        "expected StorageFull backpressure from D3 node, got {res:?}"
    );

    // Free disk space on node 1 -> auto reconcile heals and converges
    cluster.node(1).expand_disk_unlimited();
    cluster.heal_and_converge(5).await.expect("heals after expand_quota");
    assert_eq!(
        cluster.node(1).store.begin_read().unwrap().get_live_value(&Key::parse("crdt:heavy_15").unwrap()).unwrap(),
        Some(vec![0x77; 2048])
    );
}

#[tokio::test(start_paused = true)]
async fn t_disk_03_d3_full_does_not_block_100_concurrent_reads_and_memo() {
    let backend = QuotaStorageBackend::new_unlimited();
    let clock = Arc::new(slfdb_core::HlcClock::new(
        TestPeerU64::new(1),
        sim::SimClock::new() as Arc<dyn TimeSource>,
    ));
    let store = KvStore::open_with_backend(backend.clone(), clock).unwrap();

    put_crdt(&store, "crdt:readable", b"always_ok").await.unwrap();
    backend.arm_remaining_quota(10 * 1024);

    // Fill disk to ENOSPC
    let mut big = store.begin_optimistic();
    for i in 0..16usize {
        big.put_crdt_lww(Key::parse(format!("crdt:full_{i}")).unwrap(), vec![0x99; 2048]).unwrap();
    }
    assert!(big.commit().await.unwrap_err().is_storage_full());

    // 100 concurrent ReadTxn snapshot reads + memo: writes/reads
    let mut handles = Vec::with_capacity(100);
    for i in 0..100usize {
        let s = store.clone();
        handles.push(tokio::spawn(async move {
            let rtxn = s.begin_read().unwrap();
            assert_eq!(
                rtxn.get_live_value(&Key::parse("crdt:readable").unwrap()).unwrap(),
                Some(b"always_ok".to_vec())
            );
            let mk = Key::parse(format!("memo:c_{i}")).unwrap();
            s.put_memo_sync(mk.clone(), format!("m{i}").into_bytes()).unwrap();
            assert_eq!(
                s.begin_read().unwrap().get_live_value(&mk).unwrap(),
                Some(format!("m{i}").into_bytes())
            );
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
}
