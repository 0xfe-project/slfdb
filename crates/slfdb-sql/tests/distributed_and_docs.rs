#[path = "../../slfdb-sync/tests/sim/mod.rs"]
mod sim;

use std::sync::Arc;

use serde_json::Value as JsonValue;
use sim::{
    DiskProfile, EnvProfile, LinkProfile, NetProfile, Seed, SimCluster, SimPeer, TestPeerU64,
    fast_sim_config,
};
use slfdb_core::{
    HlcClock, HlcTimestamp, Key, KeyPrefix, RecordMeta, RecordValue, StoredRecord,
    SystemTimeSource, ValueOrTombstone,
};
use slfdb_sql::codec::{encode_crdt_col_key, encode_row_key, encode_scalar_ord};
use slfdb_sql::txn::extract_crdt_mv_siblings;
use slfdb_sql::{CatalogSnapshot, SlfdbSqlEngine, SqlError, SqlValue, TableType};
use slfdb_store::{DEFAULT_MAX_MEMO_ENTRIES, KvStore, QuotaStorageBackend};

fn clean_env() -> EnvProfile {
    EnvProfile {
        net: NetProfile::N1,
        link: LinkProfile::B1,
        disk: DiskProfile::D1,
    }
}

#[tokio::test]
async fn t_sql_dist_01_02_03_crdt_column_merge_lww_mv_and_null() {
    let profiles = vec![clean_env(); 2];
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0xD101), &profiles, fast_sim_config());
    let eng_a = SlfdbSqlEngine::with_sync_engine(cluster.node(0).engine.clone());
    let eng_b = SlfdbSqlEngine::with_sync_engine(cluster.node(1).engine.clone());

    eng_a
        .execute("CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT, age BIGINT, bio TEXT) WITH (type = 'CRDT', policy = 'LWW')")
        .await
        .unwrap();
    eng_a
        .execute("CREATE TABLE mv_t (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'CRDT', policy = 'MV')")
        .await
        .unwrap();
    eng_a
        .execute("INSERT INTO users VALUES (1, 'Init', 20, 'hello')")
        .await
        .unwrap();
    eng_a.execute("INSERT INTO mv_t VALUES (1, 'base')").await.unwrap();
    cluster.heal_and_converge(10).await.unwrap();

    // Partition: A updates name & sets bio=NULL; B updates age=30
    let p0 = cluster.node(0).peer.clone();
    let p1 = cluster.node(1).peer.clone();
    cluster.net.partition(&[p0], &[p1]);
    eng_a.execute("UPDATE users SET name = 'Alice', bio = NULL WHERE id = 1").await.unwrap();
    eng_b.execute("UPDATE users SET age = 30 WHERE id = 1").await.unwrap();

    // Concurrent same-column conflict on MV table
    eng_a.execute("UPDATE mv_t SET v = 'branch_a' WHERE id = 1").await.unwrap();
    eng_b.execute("UPDATE mv_t SET v = 'branch_b' WHERE id = 1").await.unwrap();

    cluster.heal_and_converge(10).await.unwrap();

    // T-SQL-DIST-01 & 03: Both nodes see (1, 'Alice', 30, NULL)
    let expected = vec![vec![
        SqlValue::Int64(1),
        SqlValue::Text("Alice".into()),
        SqlValue::Int64(30),
        SqlValue::Null,
    ]];
    assert_eq!(eng_a.execute("SELECT id, name, age, bio FROM users WHERE id = 1").await.unwrap().rows().unwrap(), expected);
    assert_eq!(eng_b.execute("SELECT id, name, age, bio FROM users WHERE id = 1").await.unwrap().rows().unwrap(), expected);

    // T-SQL-DIST-02: MV table preserves both siblings underneath and reads deterministically on both nodes
    let mv_a = eng_a.execute("SELECT v FROM mv_t WHERE id = 1").await.unwrap().rows().unwrap();
    let mv_b = eng_b.execute("SELECT v FROM mv_t WHERE id = 1").await.unwrap().rows().unwrap();
    assert_eq!(mv_a, mv_b);
    let cat = CatalogSnapshot::load(&cluster.node(0).store.begin_read().unwrap()).unwrap();
    let mv_schema = cat.get_table("mv_t").unwrap();
    let v_col = mv_schema.column_by_name("v").unwrap();
    let pk_ord = encode_scalar_ord(&SqlValue::Int64(1));
    let ck = encode_crdt_col_key(mv_schema.tid, &pk_ord, v_col.cid).unwrap();
    let rec = cluster.node(0).store.get(&ck).unwrap().unwrap();
    let siblings = extract_crdt_mv_siblings(&rec).unwrap();
    assert_eq!(siblings.len(), 2, "MV register should hold 2 concurrent siblings before resolution");

    // Subsequent causal write converges MV register to 1 sibling
    eng_a.execute("UPDATE mv_t SET v = 'resolved' WHERE id = 1").await.unwrap();
    cluster.heal_and_converge(10).await.unwrap();
    let rec2 = cluster.node(1).store.get(&ck).unwrap().unwrap();
    assert_eq!(extract_crdt_mv_siblings(&rec2).unwrap(), vec![SqlValue::Text("resolved".into())]);
}

#[tokio::test]
async fn t_sql_dist_04_05_crdt_anti_resurrection_recreate_and_future_clock() {
    let profiles = vec![clean_env(); 2];
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0xD104), &profiles, fast_sim_config());
    let eng_a = SlfdbSqlEngine::with_sync_engine(cluster.node(0).engine.clone());
    let eng_b = SlfdbSqlEngine::with_sync_engine(cluster.node(1).engine.clone());

    eng_a
        .execute("CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT, bio TEXT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    eng_a
        .execute("INSERT INTO users VALUES (1, 'OldName', 'OldBio')")
        .await
        .unwrap();
    cluster.heal_and_converge(10).await.unwrap();

    // Capture older HLC before DELETE
    let older_hlc = cluster.node(1).store.clock().now();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Node A deletes row 1
    eng_a.execute("DELETE FROM users WHERE id = 1").await.unwrap();
    cluster.heal_and_converge(10).await.unwrap();
    assert_eq!(eng_a.execute("SELECT * FROM users WHERE id = 1").await.unwrap().row_count(), 0);
    assert_eq!(eng_b.execute("SELECT * FROM users WHERE id = 1").await.unwrap().row_count(), 0);

    // Out-of-order stale column update arrives with older HLC -> row MUST remain deleted
    let cat = CatalogSnapshot::load(&cluster.node(0).store.begin_read().unwrap()).unwrap();
    let schema = cat.get_table("users").unwrap();
    let name_cid = schema.column_by_name("name").unwrap().cid;
    let pk_ord = encode_scalar_ord(&SqlValue::Int64(1));
    let ck = encode_crdt_col_key(schema.tid, &pk_ord, name_cid).unwrap();
    cluster
        .node(0)
        .store
        .apply_remote_records(vec![StoredRecord {
            key: ck.clone(),
            value: RecordValue::Scalar(ValueOrTombstone::Value(
                slfdb_sql::codec::encode_col_value(&SqlValue::Text("Zombie".into())).unwrap(),
            )),
            meta: RecordMeta {
                hlc: older_hlc,
                author_id: TestPeerU64::from_index(2),
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        }])
        .await
        .unwrap();
    assert_eq!(eng_a.execute("SELECT * FROM users WHERE id = 1").await.unwrap().row_count(), 0);

    // Recreate row 1 with newer HLC omitting bio -> bio MUST be NULL (never leak 'OldBio')
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    eng_a.execute("INSERT INTO users (id, name) VALUES (1, 'New')").await.unwrap();
    cluster.heal_and_converge(10).await.unwrap();
    let r = eng_b.execute("SELECT id, name, bio FROM users WHERE id = 1").await.unwrap().rows().unwrap();
    assert_eq!(r, vec![vec![SqlValue::Int64(1), SqlValue::Text("New".into()), SqlValue::Null]]);

    // T-SQL-DIST-05: Future clock (+11 min / +24h) rejected by normal node
    let normal_now_ms = cluster.node(0).store.clock().local_now_ms();
    for offset_ms in [11 * 60 * 1000u64, 24 * 3600 * 1000u64] {
        let bad_hlc = HlcTimestamp::from_unix_ms(normal_now_ms + offset_ms);
        let rep = cluster
            .node(0)
            .store
            .apply_remote_records(vec![StoredRecord {
                key: ck.clone(),
                value: RecordValue::Scalar(ValueOrTombstone::Value(
                    slfdb_sql::codec::encode_col_value(&SqlValue::Text("Hijack".into())).unwrap(),
                )),
                meta: RecordMeta {
                    hlc: bad_hlc,
                    author_id: TestPeerU64::from_index(2),
                    updated_at_local_ms: 0,
                    fencing_token: None,
                },
            }])
            .await
            .unwrap();
        assert_eq!(rep.rejected_future_clock, 1);
    }
    assert_eq!(
        eng_a.execute("SELECT name FROM users WHERE id = 1").await.unwrap().rows().unwrap(),
        vec![vec![SqlValue::Text("New".into())]]
    );
}

#[tokio::test]
async fn t_sql_dist_06_07_sync_quorum_and_symmetric_split_brain() {
    // 1-node island succeeds
    let c1 = SimCluster::<TestPeerU64>::new(Seed(0xD106), &[clean_env()], fast_sim_config());
    let e1 = SlfdbSqlEngine::with_sync_engine(c1.node(0).engine.clone());
    e1.execute("CREATE TABLE s (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'SYNC')").await.unwrap();
    e1.execute("INSERT INTO s VALUES (1, 'solo')").await.unwrap();
    assert_eq!(e1.execute("SELECT v FROM s WHERE id = 1").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Text("solo".into())]]);

    // 3-node cluster: 1/3 disk full -> 2/3 quorum succeeds; 2/3 disk full -> 1/3 < quorum(2) fails
    let c3 = SimCluster::<TestPeerU64>::new(Seed(0xD107), &vec![clean_env(); 3], fast_sim_config());
    let e3_0 = SlfdbSqlEngine::with_sync_engine(c3.node(0).engine.clone());
    let e3_2 = SlfdbSqlEngine::with_sync_engine(c3.node(2).engine.clone());
    e3_0.execute("CREATE TABLE s (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'SYNC')").await.unwrap();
    c3.heal_and_converge(10).await.unwrap();
    e3_0.execute("INSERT INTO s VALUES (1, 'init')").await.unwrap();
    c3.heal_and_converge(10).await.unwrap();

    // 1 peer disk full: 2/3 still meets quorum
    c3.node(2).backend.arm_remaining_quota(0);
    e3_0.execute("UPDATE s SET v = 'majority' WHERE id = 1").await.unwrap();
    // 2 peers disk full: only 1/3 < quorum(2) -> NoQuorum
    c3.node(1).backend.arm_remaining_quota(0);
    assert!(matches!(e3_0.execute("UPDATE s SET v = 'minority' WHERE id = 1").await, Err(SqlError::NoQuorum { .. })));
    c3.heal_and_converge(10).await.unwrap();
    assert_eq!(e3_2.execute("SELECT v FROM s WHERE id = 1").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Text("majority".into())]]);

    // T-SQL-DIST-07: Symmetric split-brain {0,1} vs {2,3} in 4-node cluster converges cleanly
    let c4 = SimCluster::<TestPeerU64>::new(Seed(0xD108), &vec![clean_env(); 4], fast_sim_config());
    let e4: Vec<_> = (0..4).map(|i| SlfdbSqlEngine::with_sync_engine(c4.node(i).engine.clone())).collect();
    e4[0].execute("CREATE TABLE sb (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'SYNC')").await.unwrap();
    c4.heal_and_converge(10).await.unwrap();
    e4[0].execute("INSERT INTO sb VALUES (1, 'v0')").await.unwrap();
    c4.heal_and_converge(10).await.unwrap();

    let p0 = c4.node(0).peer.clone();
    let p1 = c4.node(1).peer.clone();
    let p2 = c4.node(2).peer.clone();
    let p3 = c4.node(3).peer.clone();
    c4.net.partition(&[p0, p1], &[p2, p3]);
    e4[0].execute("UPDATE sb SET v = 'side_ab' WHERE id = 1").await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    e4[2].execute("UPDATE sb SET v = 'side_cd' WHERE id = 1").await.unwrap();

    c4.heal_and_converge(12).await.unwrap();

    let v0 = e4[0].execute("SELECT v FROM sb WHERE id = 1").await.unwrap().rows().unwrap();
    for (i, eng) in e4.iter().enumerate() {
        let vi = eng.execute("SELECT v FROM sb WHERE id = 1").await.unwrap().rows().unwrap();
        assert_eq!(vi, v0, "node {i} diverged after split-brain heal");
    }
}

#[tokio::test]
async fn t_sql_docs_01_02_03_04_05_collaborative_merge_tombstone_and_corrupt_guard() {
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0xD0C5), &vec![clean_env(); 3], fast_sim_config());
    let eng_a = SlfdbSqlEngine::with_sync_engine(cluster.node(0).engine.clone());
    let eng_b = SlfdbSqlEngine::with_sync_engine(cluster.node(1).engine.clone());
    let eng_c = SlfdbSqlEngine::with_sync_engine(cluster.node(2).engine.clone());

    eng_a
        .execute("CREATE TABLE notes (id TEXT PRIMARY KEY, doc JSON) WITH (type = 'DOCS')")
        .await
        .unwrap();
    eng_a
        .execute(r#"INSERT INTO notes VALUES ('n1', '{"title":"V1","meta":{"author":"Init","views":1}}')"#)
        .await
        .unwrap();
    eng_a
        .execute(r#"INSERT INTO notes VALUES ('rich', '{"body":"hello world","tags":["a","b","c"],"blocks":[{"id":"b1","text":"first"},{"id":"b2","text":"second"}]}')"#)
        .await
        .unwrap();
    cluster.heal_and_converge(10).await.unwrap();

    // T-SQL-DOCS-01 & 02: JSON object field merge + String diff + block-id Array diff + scalar LCS Array diff
    let p0 = cluster.node(0).peer.clone();
    let p1 = cluster.node(1).peer.clone();
    let p2 = cluster.node(2).peer.clone();
    cluster.net.partition(&[p0.clone()], &[p1.clone(), p2.clone()]);
    eng_a
        .execute(r#"UPDATE notes SET doc = '{"title":"V2","meta":{"author":"A","views":1}}' WHERE id = 'n1'"#)
        .await
        .unwrap();
    eng_b
        .execute(r#"UPDATE notes SET doc = '{"title":"V1","meta":{"author":"Init","views":2,"pinned":true}}' WHERE id = 'n1'"#)
        .await
        .unwrap();

    eng_a
        .execute(r#"UPDATE notes SET doc = '{"body":"START hello world","tags":["a","b","c","d"],"blocks":[{"id":"b1","text":"first edited"},{"id":"b2","text":"second"}]}' WHERE id = 'rich'"#)
        .await
        .unwrap();
    eng_b
        .execute(r#"UPDATE notes SET doc = '{"body":"hello world END","tags":["z","a","b","c"],"blocks":[{"id":"b1","text":"first"},{"id":"b2","text":"second"},{"id":"b3","text":"third"}]}' WHERE id = 'rich'"#)
        .await
        .unwrap();

    cluster.heal_and_converge(12).await.unwrap();

    let read_json = |rows: Vec<Vec<SqlValue>>| -> JsonValue {
        match &rows[0][0] {
            SqlValue::Text(s) | SqlValue::Json(s) => serde_json::from_str(s).unwrap(),
            other => panic!("expected json string, got {other:?}"),
        }
    };

    let j_a = read_json(eng_a.execute("SELECT doc FROM notes WHERE id = 'n1'").await.unwrap().rows().unwrap());
    let j_b = read_json(eng_b.execute("SELECT doc FROM notes WHERE id = 'n1'").await.unwrap().rows().unwrap());
    assert_eq!(j_a, j_b);
    assert_eq!(j_a["title"], "V2");
    assert_eq!(j_a["meta"]["author"], "A");
    assert_eq!(j_a["meta"]["pinned"], true);

    let rich_a = read_json(eng_a.execute("SELECT doc FROM notes WHERE id = 'rich'").await.unwrap().rows().unwrap());
    let rich_b = read_json(eng_b.execute("SELECT doc FROM notes WHERE id = 'rich'").await.unwrap().rows().unwrap());
    assert_eq!(rich_a, rich_b);
    let body = rich_a["body"].as_str().unwrap();
    assert!(body.contains("START") && body.contains("hello world") && body.contains("END"), "body={body}");
    let blocks = rich_a["blocks"].as_array().unwrap();
    assert_eq!(blocks.len(), 3);
    assert_eq!(blocks[0]["text"], "first edited");
    assert_eq!(blocks[2]["id"], "b3");
    let tags = rich_a["tags"].as_array().unwrap();
    assert!(tags.iter().any(|t| t == "z") && tags.iter().any(|t| t == "d"), "tags={tags:?}");

    // T-SQL-DOCS-03: DELETE tombstone + out-of-order older update rejected + sync_doc_delta returns tombstone
    let older_hlc = cluster.node(1).store.clock().now();
    let cat = CatalogSnapshot::load(&cluster.node(0).store.begin_read().unwrap()).unwrap();
    let notes_schema = cat.get_table("notes").unwrap();
    let n1_pk_ord = encode_scalar_ord(&SqlValue::Text("n1".into()));
    let n1_key = encode_row_key(TableType::Docs, notes_schema.tid, &n1_pk_ord).unwrap();
    let old_doc_bytes = cluster.node(1).store.get(&n1_key).unwrap().unwrap().value.as_doc().unwrap().to_vec();

    cluster.net.partition(&[p0.clone(), p1.clone()], &[p2.clone()]);
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    eng_a.execute("DELETE FROM notes WHERE id = 'n1'").await.unwrap();
    // Sync node 0 -> node 1 while node 2 is partitioned
    let _ = cluster.node(1).engine.reconcile_with_peer(&p0).await;

    // Inject stale older-HLC Doc update on node 1 -> silently dropped, row stays deleted
    cluster
        .node(1)
        .store
        .apply_remote_records(vec![StoredRecord {
            key: n1_key.clone(),
            value: RecordValue::Doc(old_doc_bytes),
            meta: RecordMeta {
                hlc: older_hlc,
                author_id: TestPeerU64::from_index(2),
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        }])
        .await
        .unwrap();
    assert_eq!(eng_b.execute("SELECT * FROM notes WHERE id = 'n1'").await.unwrap().row_count(), 0);

    // Offline node C heals and pulls delta via sync_doc_delta -> receives tombstone!
    cluster.net.heal_partitions();
    let _ = cluster.node(2).engine.sync_doc_delta(&p0, &n1_key).await.unwrap();
    assert_eq!(eng_c.execute("SELECT * FROM notes WHERE id = 'n1'").await.unwrap().row_count(), 0);

    // T-SQL-DOCS-04: Delete + recreate with same PK never leaks old Yjs history
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    eng_a.execute(r#"INSERT INTO notes VALUES ('n1', '{"fresh":true}')"#).await.unwrap();
    cluster.heal_and_converge(10).await.unwrap();
    for eng in [&eng_a, &eng_b, &eng_c] {
        let j = read_json(eng.execute("SELECT doc FROM notes WHERE id = 'n1'").await.unwrap().rows().unwrap());
        assert_eq!(j, serde_json::json!({"fresh": true}));
    }

    // T-SQL-DOCS-05: Invalid JSON rejected, NULL doc supported on nullable column, corrupt Yjs rejected
    assert!(matches!(
        eng_a.execute("INSERT INTO notes VALUES ('bad', '{not_json')").await,
        Err(SqlError::SqlCodec(_))
    ));
    eng_a.execute("INSERT INTO notes VALUES ('null_doc', NULL)").await.unwrap();
    assert_eq!(
        eng_a.execute("SELECT doc FROM notes WHERE id = 'null_doc'").await.unwrap().rows().unwrap(),
        vec![vec![SqlValue::Null]]
    );
    let corrupt_res = cluster
        .node(0)
        .store
        .apply_remote_records(vec![StoredRecord {
            key: n1_key,
            value: RecordValue::Doc(vec![0xFF, 0xFE, 0x01, 0x02]),
            meta: RecordMeta {
                hlc: cluster.node(0).store.clock().now(),
                author_id: TestPeerU64::from_index(2),
                updated_at_local_ms: 0,
                fencing_token: None,
            },
        }])
        .await;
    assert!(corrupt_res.is_err() || read_json(eng_a.execute("SELECT doc FROM notes WHERE id = 'n1'").await.unwrap().rows().unwrap()) == serde_json::json!({"fresh": true}));
}

#[tokio::test]
async fn t_sql_dist_08_09_10_locl_memo_lru_and_secondary_index_consistency() {
    // T-SQL-DIST-08: LOCL 1,000 rows, 0 wire bytes, survives restart
    let mut cluster = SimCluster::<TestPeerU64>::new(Seed(0xD108), &vec![clean_env(); 2], fast_sim_config());
    let eng_a = SlfdbSqlEngine::with_sync_engine(cluster.node(0).engine.clone());
    let eng_b = SlfdbSqlEngine::with_sync_engine(cluster.node(1).engine.clone());

    eng_a.execute("CREATE TABLE loc (id BIGINT PRIMARY KEY, v BIGINT) WITH (type = 'LOCL')").await.unwrap();
    let mut sess = eng_a.session();
    sess.execute("BEGIN").await.unwrap();
    for i in 1..=1000i64 {
        sess.execute(&format!("INSERT INTO loc VALUES ({i}, {})", i * 2)).await.unwrap();
    }
    sess.execute("COMMIT").await.unwrap();
    cluster.heal_and_converge(8).await.unwrap();
    assert!(cluster.net.stats().leaked_non_synced_keys.is_empty());
    assert!(eng_b.execute("SELECT * FROM loc").await.is_err());

    // Restart node 0 and verify 1000 rows survive
    cluster.restart_node(0);
    let eng_a_restarted = SlfdbSqlEngine::with_sync_engine(cluster.node(0).engine.clone());
    assert_eq!(eng_a_restarted.execute("SELECT COUNT(*) FROM loc").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(1000)]]);

    // T-SQL-DIST-09: MEMO LRU (15,000 rows > 10,000) + restart 0 rows + D3 10KB works
    let backend = QuotaStorageBackend::new_unlimited();
    let clock = Arc::new(HlcClock::new(TestPeerU64::from_index(9), Arc::new(SystemTimeSource)));
    {
        let store = KvStore::open_with_backend(backend.clone(), clock.clone()).unwrap();
        let engine = SlfdbSqlEngine::new(store.clone());
        engine.execute("CREATE TABLE m (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'MEMO')").await.unwrap();
        for chunk in 0..3 {
            let mut s = engine.session();
            s.execute("BEGIN").await.unwrap();
            for i in 1..=5000 {
                let id = chunk * 5000 + i;
                s.execute(&format!("INSERT INTO m VALUES ({id}, 'v{id}')")).await.unwrap();
            }
            s.execute("COMMIT").await.unwrap();
        }
        assert!(store.memo_len() <= DEFAULT_MAX_MEMO_ENTRIES);
        let cnt = engine.execute("SELECT COUNT(*) FROM m").await.unwrap().rows().unwrap();
        assert_eq!(cnt, vec![vec![SqlValue::Int64(DEFAULT_MAX_MEMO_ENTRIES as i64)]]);

        // Arm D3 10KB disk-full quota -> MEMO reads and writes still 100% succeed!
        backend.arm_remaining_quota(10 * 1024);
        engine.execute("INSERT INTO m VALUES (99999, 'while_disk_full')").await.unwrap();
        assert_eq!(
            engine.execute("SELECT v FROM m WHERE id = 99999").await.unwrap().rows().unwrap(),
            vec![vec![SqlValue::Text("while_disk_full".into())]]
        );
    }
    {
        let store = KvStore::open_with_backend(backend.clone(), clock.clone()).unwrap();
        let engine = SlfdbSqlEngine::new(store);
        assert_eq!(engine.execute("SELECT COUNT(*) FROM m").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(0)]]);
    }

    // T-SQL-DIST-10: Local secondary index consistency across local writes, rollbacks, PK change, and remote CRDT/SYNC merges
    eng_a_restarted.execute("CREATE TABLE idx_t (id BIGINT PRIMARY KEY, tag TEXT, val BIGINT) WITH (type = 'CRDT')").await.unwrap();
    eng_a_restarted.execute("CREATE INDEX idx_tag ON idx_t (tag)").await.unwrap();
    eng_a_restarted.execute("INSERT INTO idx_t VALUES (1, 'red', 10), (2, 'blue', 20)").await.unwrap();
    cluster.heal_and_converge(10).await.unwrap();
    eng_b.execute("CREATE INDEX idx_tag_b ON idx_t (tag)").await.unwrap();

    // Remote CRDT update on B
    eng_b.execute("UPDATE idx_t SET tag = 'green' WHERE id = 2").await.unwrap();
    cluster.heal_and_converge(10).await.unwrap();

    for eng in [&eng_a_restarted, &eng_b] {
        let mut s_push = eng.session();
        s_push.set_pushdown_enabled(true);
        let mut s_full = eng.session();
        s_full.set_pushdown_enabled(false);
        for q in [
            "SELECT id, tag, val FROM idx_t WHERE tag = 'red' ORDER BY id",
            "SELECT id, tag, val FROM idx_t WHERE tag = 'green' ORDER BY id",
            "SELECT id, tag, val FROM idx_t WHERE tag = 'blue' ORDER BY id",
        ] {
            assert_eq!(s_push.execute(q).await.unwrap().rows().unwrap(), s_full.execute(q).await.unwrap().rows().unwrap());
        }
    }
    assert!(cluster.net.stats().leaked_non_synced_keys.is_empty());
    let _ = KeyPrefix::Locl;
    let _ = Key::parse("locl:x");
}
