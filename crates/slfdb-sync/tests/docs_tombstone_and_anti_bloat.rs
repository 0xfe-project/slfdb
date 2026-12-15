mod sim;

use std::sync::Arc;
use std::time::Duration;

use sim::{
    DiskProfile, EnvProfile, LinkProfile, NetProfile, Seed, SimCluster, SimPeer, TestPeerU64,
    fast_sim_config,
};
use slfdb_core::{
    HlcClock, HlcTimestamp, Key, KeyPrefixFilter, OffsetTimeSource, RecordMeta, RecordValue,
    StoredRecord, TimeSource,
};
use slfdb_store::KvStore;

#[derive(Debug)]
struct FixedTime(u64);

impl TimeSource for FixedTime {
    fn now_duration(&self) -> Duration {
        Duration::from_millis(self.0)
    }
}

fn make_doc_with_text(client_id: u64, field: &str, text: &str) -> Vec<u8> {
    let doc = y_octo::Doc::with_client(client_id);
    {
        let mut t = doc.get_or_create_text(field).unwrap();
        t.insert(0, text).unwrap();
    }
    doc.encode_update_v1().unwrap()
}

fn read_doc_text(bytes: &[u8], field: &str) -> String {
    let doc = y_octo::Doc::try_from_binary_v1(bytes).unwrap();
    doc.get_or_create_text(field).unwrap().to_string()
}

#[tokio::test]
async fn docs_hlc_conflict_resolution_all_branches_and_gc_anti_resurrection() {
    let base_ms = 1_700_000_000_000u64;
    let ts = Arc::new(OffsetTimeSource::new(Arc::new(FixedTime(base_ms)), 0));
    let peer_a = TestPeerU64::from_index(1);
    let peer_b = TestPeerU64::from_index(2);
    let clock = Arc::new(HlcClock::new(peer_a.clone(), Arc::clone(&ts) as Arc<dyn TimeSource>));
    let store = KvStore::open_in_memory(clock).unwrap();

    let key = Key::parse("docs:hlc_rules").unwrap();

    // 1. Doc vs Doc: merge Yjs content and preserve greater (hlc, author_id)
    let u_a = make_doc_with_text(10, "body", "alpha ");
    let u_b = make_doc_with_text(20, "body", "beta");
    let hlc_10 = HlcTimestamp::from_unix_ms(base_ms + 1_000);
    let hlc_20 = HlcTimestamp::from_unix_ms(base_ms + 2_000);

    store
        .apply_remote_records(vec![StoredRecord {
            key: key.clone(),
            value: RecordValue::Doc(u_a),
            meta: RecordMeta {
                hlc: hlc_20,
                author_id: peer_a.clone(),
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        }])
        .await
        .unwrap();

    // Incoming Doc with older HLC still merges Yjs content, but keeps higher HLC (hlc_20)
    store
        .apply_remote_records(vec![StoredRecord {
            key: key.clone(),
            value: RecordValue::Doc(u_b),
            meta: RecordMeta {
                hlc: hlc_10,
                author_id: peer_b.clone(),
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        }])
        .await
        .unwrap();

    let merged_rec = store.get(&key).unwrap().unwrap();
    assert_eq!(merged_rec.meta.hlc, hlc_20);
    let merged_text = read_doc_text(merged_rec.value.as_doc().unwrap(), "body");
    assert!(merged_text.contains("alpha ") && merged_text.contains("beta"));

    // 2. Doc vs DocTombstone: older/equal tombstone keeps local Doc
    let stale_tomb_rep = store
        .apply_remote_records(vec![StoredRecord {
            key: key.clone(),
            value: RecordValue::DocTombstone,
            meta: RecordMeta {
                hlc: hlc_10,
                author_id: peer_b.clone(),
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        }])
        .await
        .unwrap();
    assert_eq!(stale_tomb_rep.changes.len(), 0);
    assert_eq!(stale_tomb_rep.kept_local, 1);
    assert!(store.get_live_value(&key).unwrap().is_some());

    // 3. Doc vs DocTombstone: strictly newer tombstone overwrites and frees Yjs bytes
    let hlc_30 = HlcTimestamp::from_unix_ms(base_ms + 3_000);
    let newer_tomb_rep = store
        .apply_remote_records(vec![StoredRecord {
            key: key.clone(),
            value: RecordValue::DocTombstone,
            meta: RecordMeta {
                hlc: hlc_30,
                author_id: peer_b.clone(),
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        }])
        .await
        .unwrap();
    assert_eq!(newer_tomb_rep.changes.len(), 1);
    assert_eq!(store.get(&key).unwrap().unwrap().value, RecordValue::DocTombstone);
    assert_eq!(store.get_live_value(&key).unwrap(), None);

    // 4. DocTombstone vs Doc: out-of-order older/equal Doc cannot resurrect deleted doc
    let stale_doc = make_doc_with_text(30, "body", "zombie");
    let stale_doc_rep = store
        .apply_remote_records(vec![StoredRecord {
            key: key.clone(),
            value: RecordValue::Doc(stale_doc),
            meta: RecordMeta {
                hlc: hlc_30,
                author_id: peer_a.clone(), // peer_a < peer_b at same HLC
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        }])
        .await
        .unwrap();
    assert_eq!(stale_doc_rep.changes.len(), 0);
    assert_eq!(stale_doc_rep.kept_local, 1);
    assert_eq!(store.get(&key).unwrap().unwrap().value, RecordValue::DocTombstone);

    // 5. DocTombstone vs DocTombstone: retains newer tombstone HLC
    let hlc_40 = HlcTimestamp::from_unix_ms(base_ms + 4_000);
    let newer_tomb2_rep = store
        .apply_remote_records(vec![StoredRecord {
            key: key.clone(),
            value: RecordValue::DocTombstone,
            meta: RecordMeta {
                hlc: hlc_40,
                author_id: peer_a.clone(),
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        }])
        .await
        .unwrap();
    assert_eq!(newer_tomb2_rep.changes.len(), 1);
    assert_eq!(store.get(&key).unwrap().unwrap().meta.hlc, hlc_40);

    // 6. DocTombstone vs Doc: strictly newer Doc cleanly rebuilds with NO old Yjs history
    let hlc_50 = HlcTimestamp::from_unix_ms(base_ms + 5_000);
    let fresh_doc = make_doc_with_text(40, "body", "fresh_reborn");
    let rebuild_rep = store
        .apply_remote_records(vec![StoredRecord {
            key: key.clone(),
            value: RecordValue::Doc(fresh_doc),
            meta: RecordMeta {
                hlc: hlc_50,
                author_id: peer_b.clone(),
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        }])
        .await
        .unwrap();
    assert_eq!(rebuild_rep.changes.len(), 1);
    let reborn_bytes = store.get_live_value(&key).unwrap().unwrap();
    assert_eq!(read_doc_text(&reborn_bytes, "body"), "fresh_reborn");

    // 7. Local delete + local rebuild via put/apply_doc_update cleanly rebuilds with no old history
    ts.set_offset_ms(10_000);
    let mut del_txn = store.begin_optimistic();
    del_txn.delete(key.clone()).unwrap();
    del_txn.commit().await.unwrap();
    assert_eq!(store.get_live_value(&key).unwrap(), None);

    ts.set_offset_ms(11_000);
    let mut put_txn = store.begin_optimistic();
    put_txn
        .put(key.clone(), make_doc_with_text(50, "body", "local_clean"))
        .unwrap();
    put_txn.commit().await.unwrap();
    let local_bytes = store.get_live_value(&key).unwrap().unwrap();
    assert_eq!(read_doc_text(&local_bytes, "body"), "local_clean");

    // 8. Delete + GC tombstone -> stale remote Doc at or below GC watermark rejected
    ts.set_offset_ms(12_000);
    let mut del_txn2 = store.begin_optimistic();
    del_txn2.delete_doc(key.clone()).unwrap();
    del_txn2.commit().await.unwrap();

    let cutoff = HlcTimestamp::from_unix_ms(base_ms + 15_000);
    let gc_rep = store.gc_tombstones_before(cutoff).await.unwrap();
    assert_eq!(gc_rep.removed, 1);
    assert!(store.get(&key).unwrap().is_none());

    let ghost_after_gc = store
        .apply_remote_records(vec![StoredRecord {
            key: key.clone(),
            value: RecordValue::Doc(make_doc_with_text(60, "body", "ghost_after_gc")),
            meta: RecordMeta {
                hlc: HlcTimestamp::from_unix_ms(base_ms + 14_000),
                author_id: peer_b.clone(),
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        }])
        .await
        .unwrap();
    assert_eq!(ghost_after_gc.changes.len(), 0);
    assert_eq!(ghost_after_gc.rejected_stale_gc, 1);
    assert!(store.get(&key).unwrap().is_none());
}

#[tokio::test]
async fn docs_tombstone_concurrent_edit_and_delete_converge_regardless_of_order() {
    let base_ms = 1_700_000_000_000u64;
    let peer_a = TestPeerU64::from_index(1);
    let peer_b = TestPeerU64::from_index(2);
    let key = Key::parse("docs:concurrent_race").unwrap();

    let store_a = KvStore::open_in_memory(Arc::new(HlcClock::new(
        peer_a.clone(),
        Arc::new(FixedTime(base_ms)),
    )))
    .unwrap();
    let store_b = KvStore::open_in_memory(Arc::new(HlcClock::new(
        peer_b.clone(),
        Arc::new(FixedTime(base_ms)),
    )))
    .unwrap();

    // Shared initial doc
    let init_rec = StoredRecord {
        key: key.clone(),
        value: RecordValue::Doc(make_doc_with_text(1, "body", "init")),
        meta: RecordMeta {
            hlc: HlcTimestamp::from_unix_ms(base_ms + 1_000),
            author_id: peer_a.clone(),
            updated_at_local_ms: 0,
            fencing_token: None,
        },
    };
    store_a.apply_remote_records(vec![init_rec.clone()]).await.unwrap();
    store_b.apply_remote_records(vec![init_rec]).await.unwrap();

    // Concurrent edit by peer_a and delete by peer_b at the EXACT same HLC (peer_b > peer_a wins)
    let same_hlc = HlcTimestamp::from_unix_ms(base_ms + 2_000);
    let edit_a = StoredRecord {
        key: key.clone(),
        value: RecordValue::Doc(make_doc_with_text(2, "body", " + concurrent_edit")),
        meta: RecordMeta {
            hlc: same_hlc,
            author_id: peer_a.clone(),
            updated_at_local_ms: 0,
            fencing_token: None,
        },
    };
    let del_b = StoredRecord {
        key: key.clone(),
        value: RecordValue::DocTombstone,
        meta: RecordMeta {
            hlc: same_hlc,
            author_id: peer_b.clone(),
            updated_at_local_ms: 0,
            fencing_token: None,
        },
    };

    // Apply in opposite orders on A and B
    store_a.apply_remote_records(vec![edit_a.clone(), del_b.clone()]).await.unwrap();
    store_b.apply_remote_records(vec![del_b, edit_a]).await.unwrap();

    assert_eq!(store_a.get(&key).unwrap().unwrap().value, RecordValue::DocTombstone);
    assert_eq!(store_b.get(&key).unwrap().unwrap().value, RecordValue::DocTombstone);
    assert_eq!(
        store_a.range_fingerprint(None, None).unwrap(),
        store_b.range_fingerprint(None, None).unwrap()
    );
}

#[tokio::test(start_paused = true)]
async fn docs_tombstone_multi_node_sync_anti_entropy_and_state_vector() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x1601), &[p, p, p], fast_sim_config());
    let key = Key::parse("docs:shared_note").unwrap();

    // Node 0 creates doc and converges to all 3 nodes
    let mut txn0 = cluster.node(0).store.begin_optimistic();
    txn0.apply_doc_update(key.clone(), make_doc_with_text(1, "body", "v1-original"))
        .unwrap();
    txn0.commit().await.unwrap();
    cluster.heal_and_converge(6).await.expect("initial docs converge");

    for i in 0..3 {
        let bytes = cluster.node(i).store.get_live_value(&key).unwrap().unwrap();
        assert_eq!(read_doc_text(&bytes, "body"), "v1-original");
    }

    // Isolate Node 0 so it keeps the stale Doc while Node 1 deletes it
    cluster.set_offline(0, true);
    tokio::time::sleep(Duration::from_millis(20)).await;

    let mut del_txn = cluster.node(1).store.begin_optimistic();
    del_txn.delete(key.clone()).unwrap();
    del_txn.commit().await.unwrap();
    assert_eq!(cluster.node(1).store.get_live_value(&key).unwrap(), None);

    // Node 2 pulls via DocStateVectorReq (sync_doc_delta) from Node 1 -> receives DocTombstone cleanly
    let delta_bytes = cluster
        .node(2)
        .engine
        .sync_doc_delta(&cluster.node(1).peer, &key)
        .await
        .expect("sync_doc_delta against DocTombstone must succeed");
    assert_eq!(delta_bytes, 0);
    assert_eq!(
        cluster.node(2).store.get(&key).unwrap().unwrap().value,
        RecordValue::DocTombstone
    );
    assert_eq!(cluster.node(2).store.get_live_value(&key).unwrap(), None);

    // Bring Node 0 back online; Node 2 pulling from still-stale Node 0 must NOT resurrect deleted doc
    cluster.set_offline(0, false);
    let _ = cluster
        .node(2)
        .engine
        .sync_doc_delta(&cluster.node(0).peer, &key)
        .await
        .expect("sync_doc_delta from stale peer must succeed");
    assert_eq!(
        cluster.node(2).store.get(&key).unwrap().unwrap().value,
        RecordValue::DocTombstone
    );
    assert_eq!(cluster.node(2).store.get_live_value(&key).unwrap(), None);

    // Anti-entropy heal_and_converge propagates DocTombstone to Node 0 and converges all 3 nodes
    cluster.heal_and_converge(6).await.expect("tombstone converge");
    let expected_hash = cluster.node(0).store.state_hash().unwrap();
    for i in 0..3 {
        assert_eq!(
            cluster.node(i).store.get(&key).unwrap().unwrap().value,
            RecordValue::DocTombstone
        );
        assert_eq!(cluster.node(i).store.get_live_value(&key).unwrap(), None);
        assert!(cluster
            .node(i)
            .store
            .scan_live_prefix(&KeyPrefixFilter::parse("docs:").unwrap())
            .unwrap()
            .is_empty());
        assert_eq!(cluster.node(i).store.state_hash().unwrap(), expected_hash);
    }
    cluster.verify_global_invariants().await.expect("invariants after delete");

    // Recreate same key on Node 0 -> all 3 nodes converge cleanly with zero old Yjs history
    tokio::time::sleep(Duration::from_millis(20)).await;
    let mut recreate = cluster.node(0).store.begin_optimistic();
    recreate
        .put(key.clone(), make_doc_with_text(99, "body", "v2-clean-rebuild"))
        .unwrap();
    recreate.commit().await.unwrap();
    cluster.heal_and_converge(6).await.expect("rebuild converge");

    for i in 0..3 {
        let bytes = cluster.node(i).store.get_live_value(&key).unwrap().unwrap();
        assert_eq!(read_doc_text(&bytes, "body"), "v2-clean-rebuild");
    }
    cluster.verify_global_invariants().await.expect("invariants after rebuild");
}

#[tokio::test]
async fn docs_7x24_anti_bloat_gc_compaction_and_bounded_storage() {
    let base_ms = 1_700_000_000_000u64;
    let ts = Arc::new(OffsetTimeSource::new(Arc::new(FixedTime(base_ms)), 0));
    let clock = Arc::new(HlcClock::new(
        TestPeerU64::from_index(1),
        Arc::clone(&ts) as Arc<dyn TimeSource>,
    ));

    let tmp_dir = std::env::temp_dir();
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let db_path = tmp_dir.join(format!("slfdb_7x24_anti_bloat_{nonce}.redb"));
    let _ = std::fs::remove_file(&db_path);

    let store = KvStore::open_file(&db_path, Arc::clone(&clock)).unwrap();

    let active_count = 4usize;
    let ephemeral_per_round = 20usize;
    let rounds = 12usize;

    let mut active_docs: Vec<(Key, y_octo::Doc)> = (0..active_count)
        .map(|i| {
            let key = Key::parse(format!("docs:active_{i}")).unwrap();
            let doc = y_octo::Doc::with_client(100 + i as u64);
            (key, doc)
        })
        .collect();

    let mut round_db_bytes = Vec::with_capacity(rounds);
    let mut round_active_doc_bytes = Vec::with_capacity(rounds);

    for round in 0..rounds {
        let t_round = (round as u64 + 1) * 100_000;
        ts.set_offset_ms(t_round as i64);

        // 1. High-frequency edits + deletions on persistent active docs
        let mut active_txn = store.begin_optimistic();
        for (idx, (key, doc)) in active_docs.iter_mut().enumerate() {
            {
                let mut txt = doc.get_or_create_text("body").unwrap();
                for step in 0..10 {
                    let chunk = format!("r{round}_d{idx}_s{step}_payload_0123456789abcdef|");
                    txt.insert(0, &chunk).unwrap();
                }
                let len = txt.len();
                if len > 128 {
                    txt.remove(128, len - 128).unwrap();
                }
            }
            let update = doc.encode_update_v1().unwrap();
            active_txn.apply_doc_update(key.clone(), update).unwrap();
        }
        active_txn.commit().await.unwrap();

        // 2. Create, heavily edit, and delete ephemeral docs in this round
        let mut ephem_keys = Vec::with_capacity(ephemeral_per_round);
        let mut create_txn = store.begin_optimistic();
        for j in 0..ephemeral_per_round {
            let key = Key::parse(format!("docs:ephem_r{round}_{j}")).unwrap();
            let doc = y_octo::Doc::with_client(10_000 + (round * 100 + j) as u64);
            {
                let mut txt = doc.get_or_create_text("body").unwrap();
                for s in 0..6 {
                    txt.insert(0, &format!("ephem_r{round}_j{j}_s{s}_xxxxxxxxxxxxxxxxxxxxxxxxxxxx"))
                        .unwrap();
                }
            }
            create_txn
                .apply_doc_update(key.clone(), doc.encode_update_v1().unwrap())
                .unwrap();
            ephem_keys.push(key);
        }
        create_txn.commit().await.unwrap();

        // Delete all ephemeral docs created in this round
        ts.set_offset_ms((t_round + 5_000) as i64);
        let mut del_txn = store.begin_optimistic();
        for key in &ephem_keys {
            del_txn.delete_doc(key.clone()).unwrap();
        }
        del_txn.commit().await.unwrap();

        // Run compact_docs BEFORE tombstone GC to prove DocTombstone is cleanly skipped
        // (never counted as corrupt_records_skipped)
        let pre_gc_compact = store.compact_docs().await.unwrap();
        assert_eq!(pre_gc_compact.scanned, active_count);
        assert_eq!(store.metrics().corrupt_records_skipped, 0);

        // Advance past tombstone retention window and run full 7x24 maintenance pipeline
        ts.set_offset_ms((t_round + 60_000) as i64);
        let gc_rep = store.gc_tombstones(Duration::from_secs(30)).await.unwrap();
        assert_eq!(
            gc_rep.removed,
            ephemeral_per_round,
            "round {round}: all expired docs: tombstones must be purged"
        );

        let compact_rep = store.compact_docs().await.unwrap();
        assert_eq!(compact_rep.scanned, active_count);
        assert!(compact_rep.bytes_after <= compact_rep.bytes_before);
        assert_eq!(store.metrics().corrupt_records_skipped, 0);

        // Reclaim freed pages in redb
        let _ = store.compact_storage().await.unwrap();

        let stats = store.storage_stats().unwrap();
        assert_eq!(stats.tombstone_records, 0, "round {round}: no tombstone residue");
        assert_eq!(stats.total_records, active_count);
        assert_eq!(stats.live_records, active_count);
        assert_eq!(stats.corrupt_records, 0);

        round_db_bytes.push(stats.db_bytes);
        round_active_doc_bytes.push(compact_rep.bytes_after);
    }

    // Verify all active docs kept exact expected text after 12 rounds of churn + Yjs GC
    for (key, doc) in &active_docs {
        let expected = doc.get_or_create_text("body").unwrap().to_string();
        let stored_bytes = store.get_live_value(key).unwrap().unwrap();
        assert_eq!(read_doc_text(&stored_bytes, "body"), expected);
    }

    // Verify redb file size stays bounded across rounds (no linear growth over 12 churn rounds)
    let baseline_db = round_db_bytes[2].max(1);
    let final_db = *round_db_bytes.last().unwrap();
    assert!(
        final_db <= baseline_db.saturating_mul(2),
        "redb disk size must stay bounded across 7x24 churn rounds: round_db_bytes={round_db_bytes:?}"
    );

    // Verify compacted active doc bytes stay bounded rather than growing unboundedly
    let baseline_doc_bytes = round_active_doc_bytes[2].max(1);
    let final_doc_bytes = *round_active_doc_bytes.last().unwrap();
    assert!(
        final_doc_bytes <= baseline_doc_bytes.saturating_mul(3),
        "active doc bytes after Yjs GC should stay bounded: round_active_doc_bytes={round_active_doc_bytes:?}"
    );

    drop(store);
    let _ = std::fs::remove_file(&db_path);
}
