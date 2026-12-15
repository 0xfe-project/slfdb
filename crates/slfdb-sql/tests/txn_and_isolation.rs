#[path = "../../slfdb-sync/tests/sim/mod.rs"]
mod sim;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sim::{
    DiskProfile, EnvProfile, LinkProfile, NetProfile, Seed, SimCluster, SimPeer, TestPeerU64,
    fast_sim_config,
};
use slfdb_core::{HlcClock, SystemTimeSource};
use slfdb_sql::{SYNC_OFFLINE_HINT, SlfdbSqlEngine, SqlError, SqlValue, TableType};
use slfdb_store::{KvStore, StoreConfig};
use slfdb_sync::PeerStatus;

fn make_engine() -> (KvStore<TestPeerU64>, SlfdbSqlEngine<TestPeerU64>) {
    let clock = Arc::new(HlcClock::new(
        TestPeerU64::from_index(1),
        Arc::new(SystemTimeSource),
    ));
    let store = KvStore::open_in_memory(clock).unwrap();
    let engine = SlfdbSqlEngine::new(store.clone());
    (store, engine)
}

async fn create_all_five_tables(engine: &SlfdbSqlEngine<TestPeerU64>) {
    engine.execute("CREATE TABLE t_sync (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'SYNC')").await.unwrap();
    engine.execute("CREATE TABLE t_crdt (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'CRDT')").await.unwrap();
    engine.execute("CREATE TABLE t_docs (id BIGINT PRIMARY KEY, d JSON) WITH (type = 'DOCS')").await.unwrap();
    engine.execute("CREATE TABLE t_locl (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'LOCL')").await.unwrap();
    engine.execute("CREATE TABLE t_memo (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'MEMO')").await.unwrap();
}

fn insert_sql_for(ty: TableType, id: i64, tag: &str) -> String {
    match ty {
        TableType::Sync => format!("INSERT INTO t_sync VALUES ({id}, '{tag}')"),
        TableType::Crdt => format!("INSERT INTO t_crdt VALUES ({id}, '{tag}')"),
        TableType::Docs => format!(r#"INSERT INTO t_docs VALUES ({id}, '{{"tag":"{tag}"}}')"#),
        TableType::Locl => format!("INSERT INTO t_locl VALUES ({id}, '{tag}')"),
        TableType::Memo => format!("INSERT INTO t_memo VALUES ({id}, '{tag}')"),
    }
}

fn table_name_for(ty: TableType) -> &'static str {
    match ty {
        TableType::Sync => "t_sync",
        TableType::Crdt => "t_crdt",
        TableType::Docs => "t_docs",
        TableType::Locl => "t_locl",
        TableType::Memo => "t_memo",
    }
}

#[tokio::test]
async fn t_sql_txn_matrix_5x5_all_20_cross_type_pairs_strict_error() {
    let (store, engine) = make_engine();
    create_all_five_tables(&engine).await;

    let events = Arc::new(AtomicUsize::new(0));
    let events_c = Arc::clone(&events);
    store.add_change_listener(Arc::new(move |ch| {
        events_c.fetch_add(ch.len(), Ordering::SeqCst);
    }));

    let mut pair_count = 0usize;
    let mut next_id = 1i64;
    for &first in &TableType::ALL {
        for &second in &TableType::ALL {
            if first == second {
                continue;
            }
            pair_count += 1;
            let id = next_id;
            next_id += 1;

            let before_events = events.load(Ordering::SeqCst);
            let mut sess = engine.session();
            sess.execute("BEGIN").await.unwrap();
            sess.execute(&insert_sql_for(first, id, "first")).await.unwrap();

            let err = sess.execute(&insert_sql_for(second, id, "second")).await.unwrap_err();
            assert!(
                matches!(err, SqlError::TxnTableTypeMismatch { .. }),
                "pair ({first} -> {second}) expected TxnTableTypeMismatch, got {err:?}"
            );
            assert!(sess.is_txn_aborted());

            let commit_err = sess.execute("COMMIT").await.unwrap_err();
            assert!(
                matches!(commit_err, SqlError::TxnAborted(_)),
                "pair ({first} -> {second}) COMMIT after mismatch must fail, got {commit_err:?}"
            );

            sess.execute("ROLLBACK").await.unwrap();
            assert_eq!(engine.active_local_lock_count(), 0);
            assert_eq!(events.load(Ordering::SeqCst), before_events, "no watch events emitted");

            let c1 = engine
                .execute(&format!("SELECT COUNT(*) FROM {}", table_name_for(first)))
                .await
                .unwrap()
                .rows()
                .unwrap();
            let c2 = engine
                .execute(&format!("SELECT COUNT(*) FROM {}", table_name_for(second)))
                .await
                .unwrap()
                .rows()
                .unwrap();
            assert_eq!(c1, vec![vec![SqlValue::Int64(0)]]);
            assert_eq!(c2, vec![vec![SqlValue::Int64(0)]]);
        }
    }
    assert_eq!(pair_count, 20);
}

#[tokio::test]
async fn t_sql_txn_same_type_multi_table_atomic_and_read_only_cross_join() {
    let (_store, engine) = make_engine();
    create_all_five_tables(&engine).await;
    engine.execute("CREATE TABLE t_sync2 (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'SYNC')").await.unwrap();
    engine.execute("CREATE TABLE t_crdt2 (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'CRDT')").await.unwrap();
    engine.execute("CREATE TABLE t_docs2 (id BIGINT PRIMARY KEY, d JSON) WITH (type = 'DOCS')").await.unwrap();

    let mut sess = engine.session();
    sess.execute("BEGIN").await.unwrap();
    sess.execute("INSERT INTO t_sync VALUES (1, 's1')").await.unwrap();
    sess.execute("INSERT INTO t_sync2 VALUES (1, 's2')").await.unwrap();
    sess.execute("COMMIT").await.unwrap();

    sess.execute("BEGIN").await.unwrap();
    sess.execute("INSERT INTO t_crdt VALUES (1, 'c1')").await.unwrap();
    sess.execute("INSERT INTO t_crdt2 VALUES (1, 'c2')").await.unwrap();
    sess.execute("COMMIT").await.unwrap();

    sess.execute("BEGIN").await.unwrap();
    sess.execute(r#"INSERT INTO t_docs VALUES (1, '{"k":1}')"#).await.unwrap();
    sess.execute(r#"INSERT INTO t_docs2 VALUES (1, '{"k":2}')"#).await.unwrap();
    sess.execute("COMMIT").await.unwrap();

    engine.execute("INSERT INTO t_locl VALUES (1, 'l1')").await.unwrap();
    engine.execute("INSERT INTO t_memo VALUES (1, 'm1')").await.unwrap();

    sess.execute("BEGIN READ ONLY").await.unwrap();
    let joined = sess
        .execute(
            "SELECT s.v, c.v, d.d, l.v, m.v FROM t_sync s 
             JOIN t_crdt c ON s.id = c.id 
             JOIN t_docs d ON s.id = d.id 
             JOIN t_locl l ON s.id = l.id 
             JOIN t_memo m ON s.id = m.id",
        )
        .await
        .unwrap();
    assert_eq!(joined.row_count(), 1);

    for ty in TableType::ALL {
        let err = sess.execute(&insert_sql_for(ty, 99, "nope")).await.unwrap_err();
        assert!(matches!(err, SqlError::TxnModeMismatch(_)), "expected TxnModeMismatch for {ty}, got {err:?}");
    }
    sess.execute("COMMIT").await.unwrap();
}

#[tokio::test]
async fn t_sql_txn_01_autocommit_batch_atomicity() {
    let (_store, engine) = make_engine();
    engine.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT NOT NULL) WITH (type = 'CRDT')").await.unwrap();
    engine.execute("INSERT INTO t VALUES (50, 'existing')").await.unwrap();

    let values: Vec<String> = (1..=100).map(|i| format!("({i}, 'v{i}')")).collect();
    let sql = format!("INSERT INTO t VALUES {}", values.join(", "));
    assert!(engine.execute(&sql).await.is_err());

    let cnt = engine.execute("SELECT COUNT(*) FROM t").await.unwrap().rows().unwrap();
    assert_eq!(cnt, vec![vec![SqlValue::Int64(1)]]);

    engine.execute("CREATE TABLE d (id BIGINT PRIMARY KEY, doc JSON) WITH (type = 'DOCS')").await.unwrap();
    let err = engine
        .execute(r#"INSERT INTO d VALUES (1, '{"ok":1}'), (2, '{bad json')"#)
        .await
        .unwrap_err();
    assert!(matches!(err, SqlError::SqlCodec(_)));
    assert_eq!(engine.execute("SELECT COUNT(*) FROM d").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(0)]]);
}

#[tokio::test]
async fn t_sql_txn_02_ryow_and_isolation_including_docs() {
    let (_store, engine) = make_engine();
    engine.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'CRDT')").await.unwrap();
    engine.execute("CREATE TABLE d (id TEXT PRIMARY KEY, doc JSON) WITH (type = 'DOCS')").await.unwrap();

    let mut s1 = engine.session();
    let mut s2 = engine.session();

    s1.execute("BEGIN").await.unwrap();
    s1.execute("INSERT INTO t VALUES (1, 'a')").await.unwrap();
    assert_eq!(s1.execute("SELECT v FROM t WHERE id = 1").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Text("a".into())]]);
    assert_eq!(s2.execute("SELECT COUNT(*) FROM t").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(0)]]);

    s1.execute("UPDATE t SET v = 'b' WHERE id = 1").await.unwrap();
    assert_eq!(s1.execute("SELECT v FROM t WHERE id = 1").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Text("b".into())]]);

    s1.execute("DELETE FROM t WHERE id = 1").await.unwrap();
    assert_eq!(s1.execute("SELECT COUNT(*) FROM t").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(0)]]);

    s1.execute("INSERT INTO t VALUES (1, 'c')").await.unwrap();
    assert_eq!(s1.execute("SELECT v FROM t WHERE id = 1").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Text("c".into())]]);
    assert_eq!(s2.execute("SELECT COUNT(*) FROM t").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(0)]]);
    s1.execute("COMMIT").await.unwrap();
    assert_eq!(s2.execute("SELECT v FROM t WHERE id = 1").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Text("c".into())]]);

    s1.execute("BEGIN").await.unwrap();
    s1.execute(r#"INSERT INTO d VALUES ('n1', '{"v":1}')"#).await.unwrap();
    s1.execute(r#"UPDATE d SET doc = '{"v":2,"k":"x"}' WHERE id = 'n1'"#).await.unwrap();
    assert_eq!(s1.execute("SELECT id FROM d").await.unwrap().row_count(), 1);
    assert_eq!(s2.execute("SELECT id FROM d").await.unwrap().row_count(), 0);
    s1.execute("DELETE FROM d WHERE id = 'n1'").await.unwrap();
    assert_eq!(s1.execute("SELECT id FROM d").await.unwrap().row_count(), 0);
    s1.execute(r#"INSERT INTO d VALUES ('n1', '{"fresh":true}')"#).await.unwrap();
    s1.execute("COMMIT").await.unwrap();
    let doc_row = s2.execute("SELECT doc FROM d WHERE id = 'n1'").await.unwrap().rows().unwrap();
    assert_eq!(doc_row, vec![vec![SqlValue::Text(r#"{"fresh":true}"#.into())]]);
}

#[tokio::test]
async fn t_sql_txn_03_rollback_thoroughness_all_5_types() {
    let (store, engine) = make_engine();
    create_all_five_tables(&engine).await;
    engine.execute("CREATE INDEX idx_crdt_v ON t_crdt (v)").await.unwrap();
    engine.execute("CREATE INDEX idx_sync_v ON t_sync (v)").await.unwrap();

    let events = Arc::new(AtomicUsize::new(0));
    let events_c = Arc::clone(&events);
    store.add_change_listener(Arc::new(move |ch| {
        events_c.fetch_add(ch.len(), Ordering::SeqCst);
    }));

    for ty in TableType::ALL {
        let tname = table_name_for(ty);
        let mut sess = engine.session();
        sess.execute("BEGIN").await.unwrap();
        sess.execute(&insert_sql_for(ty, 1, "a")).await.unwrap();
        sess.execute(&insert_sql_for(ty, 2, "b")).await.unwrap();
        if ty == TableType::Docs {
            sess.execute(r#"UPDATE t_docs SET d = '{"tag":"updated"}' WHERE id = 1"#).await.unwrap();
        } else {
            sess.execute(&format!("UPDATE {tname} SET v = 'updated' WHERE id = 1")).await.unwrap();
        }
        sess.execute(&format!("DELETE FROM {tname} WHERE id = 2")).await.unwrap();
        sess.execute("ROLLBACK").await.unwrap();

        assert_eq!(engine.execute(&format!("SELECT COUNT(*) FROM {tname}")).await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(0)]]);
    }
    assert_eq!(events.load(Ordering::SeqCst), 0, "0 watch events on rollback");
}

#[tokio::test]
async fn t_sql_txn_04_05_06_07_control_empty_drop_ddl() {
    let (_store, engine) = make_engine();
    create_all_five_tables(&engine).await;

    let mut sess = engine.session();
    assert!(matches!(sess.execute("COMMIT").await, Err(SqlError::NoActiveTxn(_))));
    assert!(matches!(sess.execute("ROLLBACK").await, Err(SqlError::NoActiveTxn(_))));
    sess.execute("BEGIN").await.unwrap();
    sess.execute("INSERT INTO t_crdt VALUES (1, 'keep')").await.unwrap();
    assert!(matches!(sess.execute("BEGIN").await, Err(SqlError::TxnAlreadyActive(_))));
    sess.execute("COMMIT").await.unwrap();
    assert_eq!(sess.execute("SELECT v FROM t_crdt WHERE id = 1").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Text("keep".into())]]);

    sess.execute("BEGIN").await.unwrap();
    sess.execute("COMMIT").await.unwrap();
    sess.execute("BEGIN").await.unwrap();
    sess.execute("ROLLBACK").await.unwrap();

    sess.execute("BEGIN").await.unwrap();
    let _ = sess.execute("SELECT * FROM t_sync").await.unwrap();
    sess.execute("INSERT INTO t_sync VALUES (1, 'ok')").await.unwrap();
    sess.execute("COMMIT").await.unwrap();

    sess.execute("BEGIN").await.unwrap();
    let _ = sess.execute("SELECT * FROM t_crdt").await.unwrap();
    assert!(matches!(sess.execute("INSERT INTO t_sync VALUES (2, 'bad')").await, Err(SqlError::TxnTableTypeMismatch { .. })));
    sess.execute("ROLLBACK").await.unwrap();

    {
        let mut doomed = engine.session();
        doomed.execute("BEGIN").await.unwrap();
        doomed.execute("UPDATE t_sync SET v = 'uncommitted' WHERE id = 1").await.unwrap();
        assert!(engine.active_local_lock_count() > 0);
    }
    assert_eq!(engine.active_local_lock_count(), 0);
    assert_eq!(engine.execute("SELECT v FROM t_sync WHERE id = 1").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Text("ok".into())]]);
    engine.execute("UPDATE t_sync SET v = 'after_drop' WHERE id = 1").await.unwrap();
    assert_eq!(engine.execute("SELECT v FROM t_sync WHERE id = 1").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Text("after_drop".into())]]);

    sess.execute("BEGIN").await.unwrap();
    sess.execute("INSERT INTO t_crdt VALUES (2, 'in_txn')").await.unwrap();
    assert!(matches!(sess.execute("CREATE TABLE t_bad (id INT PRIMARY KEY)").await, Err(SqlError::DdlInTxn(_))));
    assert!(matches!(sess.execute("DROP TABLE t_crdt").await, Err(SqlError::DdlInTxn(_))));
    assert!(matches!(sess.execute("ALTER TABLE t_crdt ADD COLUMN x INT").await, Err(SqlError::DdlInTxn(_))));
    sess.execute("ROLLBACK").await.unwrap();
    assert_eq!(sess.execute("SELECT COUNT(*) FROM t_crdt WHERE id = 2").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(0)]]);
}

#[tokio::test]
async fn t_sql_txn_08_sync_row_lock_concurrency_and_table_lock_degradation() {
    let (_store, engine) = make_engine();
    engine.execute("CREATE TABLE acc (id BIGINT PRIMARY KEY, bal BIGINT) WITH (type = 'SYNC')").await.unwrap();
    engine.execute("INSERT INTO acc VALUES (1, 100), (2, 200)").await.unwrap();

    let mut s1 = engine.session();
    let mut s2 = engine.session();
    s1.execute("BEGIN").await.unwrap();
    s2.execute("BEGIN").await.unwrap();
    s1.execute("UPDATE acc SET bal = 110 WHERE id = 1").await.unwrap();
    s2.execute("UPDATE acc SET bal = 220 WHERE id = 2").await.unwrap();
    s1.execute("COMMIT").await.unwrap();
    s2.execute("COMMIT").await.unwrap();
    assert_eq!(
        engine.execute("SELECT id, bal FROM acc ORDER BY id").await.unwrap().rows().unwrap(),
        vec![
            vec![SqlValue::Int64(1), SqlValue::Int64(110)],
            vec![SqlValue::Int64(2), SqlValue::Int64(220)],
        ]
    );

    s1.execute("BEGIN").await.unwrap();
    s2.execute("BEGIN").await.unwrap();
    s1.execute("UPDATE acc SET bal = 150 WHERE id = 1").await.unwrap();
    let err = s2.execute("UPDATE acc SET bal = 160 WHERE id = 1").await.unwrap_err();
    assert!(matches!(err, SqlError::LockContention { .. }), "expected LockContention, got {err:?}");
    s2.execute("ROLLBACK").await.unwrap();
    s1.execute("COMMIT").await.unwrap();

    s1.execute("BEGIN").await.unwrap();
    s2.execute("BEGIN").await.unwrap();
    s1.execute("UPDATE acc SET bal = bal + 1 WHERE bal > 0").await.unwrap();
    let err2 = s2.execute("UPDATE acc SET bal = 999 WHERE id = 2").await.unwrap_err();
    assert!(matches!(err2, SqlError::LockContention { .. }), "expected table-level LockContention, got {err2:?}");
    s2.execute("ROLLBACK").await.unwrap();
    s1.execute("COMMIT").await.unwrap();
}

#[tokio::test]
async fn t_sql_txn_09_10_11_lock_expiry_no_quorum_hint_and_catching_up() {
    let profiles = vec![EnvProfile {
        net: NetProfile::N1,
        link: LinkProfile::B1,
        disk: DiskProfile::D1,
    }; 2];
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0x9010), &profiles, fast_sim_config());

    let eng_a = SlfdbSqlEngine::with_sync_engine(cluster.node(0).engine.clone());
    let eng_b = SlfdbSqlEngine::with_sync_engine(cluster.node(1).engine.clone());

    eng_a.execute("CREATE TABLE s (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'SYNC')").await.unwrap();
    cluster.heal_and_converge(10).await.unwrap();
    eng_a.execute("INSERT INTO s VALUES (1, 'init')").await.unwrap();
    cluster.heal_and_converge(10).await.unwrap();

    // T-SQL-TXN-09: Lock TTL expiry -> another node acquires higher fencing token & commits -> original COMMIT rejected
    let mut sa = eng_a.session();
    sa.set_lock_ttl(Duration::from_millis(120));
    sa.execute("BEGIN").await.unwrap();
    sa.execute("UPDATE s SET v = 'stale_a' WHERE id = 1").await.unwrap();

    tokio::time::sleep(Duration::from_millis(250)).await;

    eng_b.execute("UPDATE s SET v = 'winner_b' WHERE id = 1").await.unwrap();

    let err = sa.execute("COMMIT").await.unwrap_err();
    assert!(
        matches!(err, SqlError::LockExpired | SqlError::StaleFencingToken { .. }),
        "expected LockExpired/StaleFencingToken, got {err:?}"
    );
    assert_eq!(
        eng_b.execute("SELECT v FROM s WHERE id = 1").await.unwrap().rows().unwrap(),
        vec![vec![SqlValue::Text("winner_b".into())]]
    );

    // T-SQL-TXN-10: 2-node cluster where peer 1 cannot commit (disk full) -> 1/2 < quorum(2) -> NoQuorum + SYNC_OFFLINE_HINT
    cluster.node(1).backend.arm_remaining_quota(0);
    let qerr = eng_a.execute("UPDATE s SET v = 'offline' WHERE id = 1").await.unwrap_err();
    assert!(matches!(qerr, SqlError::NoQuorum { .. }), "expected NoQuorum, got {qerr:?}");
    assert!(
        qerr.to_string().contains(SYNC_OFFLINE_HINT),
        "NoQuorum error must contain SYNC_OFFLINE_HINT, got: {qerr}"
    );
    cluster.node(1).expand_disk_unlimited();

    // T-SQL-TXN-11: CatchingUp blocks SYNC writes, Online allows
    cluster.node(0).engine.set_status(PeerStatus::CatchingUp).await;
    let cerr = eng_a.execute("UPDATE s SET v = 'while_catching' WHERE id = 1").await.unwrap_err();
    assert!(matches!(cerr, SqlError::CatchingUp), "expected CatchingUp, got {cerr:?}");
    cluster.node(0).engine.set_status(PeerStatus::Online).await;
    eng_a.execute("UPDATE s SET v = 'back_online' WHERE id = 1").await.unwrap();
    assert_eq!(
        eng_a.execute("SELECT v FROM s WHERE id = 1").await.unwrap().rows().unwrap(),
        vec![vec![SqlValue::Text("back_online".into())]]
    );
}

#[tokio::test]
async fn t_sql_txn_12_snapshot_isolation_read_only() {
    let (_store, engine) = make_engine();
    engine.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'CRDT')").await.unwrap();
    engine.execute("INSERT INTO t VALUES (1, 'v1')").await.unwrap();

    let mut s1 = engine.session();
    let mut s2 = engine.session();

    s1.execute("BEGIN READ ONLY").await.unwrap();
    assert_eq!(
        s1.execute("SELECT v FROM t WHERE id = 1").await.unwrap().rows().unwrap(),
        vec![vec![SqlValue::Text("v1".into())]]
    );

    s2.execute("UPDATE t SET v = 'v2' WHERE id = 1").await.unwrap();
    s2.execute("INSERT INTO t VALUES (2, 'phantom')").await.unwrap();

    assert_eq!(
        s1.execute("SELECT id, v FROM t ORDER BY id").await.unwrap().rows().unwrap(),
        vec![vec![SqlValue::Int64(1), SqlValue::Text("v1".into())]]
    );
    s1.execute("COMMIT").await.unwrap();

    assert_eq!(s1.execute("SELECT COUNT(*) FROM t").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(2)]]);
}

#[tokio::test]
async fn t_sql_txn_13_txn_size_limits() {
    let clock = Arc::new(HlcClock::new(TestPeerU64::from_index(1), Arc::new(SystemTimeSource)));
    let cfg = StoreConfig {
        max_txn_ops: 20,
        max_txn_bytes: 16 * 1024,
        ..StoreConfig::default()
    };
    let store = KvStore::open_in_memory_with_config(clock, cfg).unwrap();
    let engine = SlfdbSqlEngine::new(store);
    engine.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'LOCL')").await.unwrap();

    let mut sess = engine.session();
    sess.execute("BEGIN").await.unwrap();
    for i in 1..=25 {
        sess.execute(&format!("INSERT INTO t VALUES ({i}, 'x')")).await.unwrap();
    }
    let err = sess.execute("COMMIT").await.unwrap_err();
    assert!(err.is_limit_exceeded(), "expected LimitExceeded, got {err:?}");
    assert_eq!(engine.execute("SELECT COUNT(*) FROM t").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(0)]]);

    let big = "a".repeat(4096);
    let mut sess2 = engine.session();
    sess2.execute("BEGIN").await.unwrap();
    for i in 1..=6 {
        sess2.execute(&format!("INSERT INTO t VALUES ({i}, '{big}')")).await.unwrap();
    }
    let err2 = sess2.execute("COMMIT").await.unwrap_err();
    assert!(err2.is_limit_exceeded(), "expected LimitExceeded for txn_bytes, got {err2:?}");
    assert_eq!(engine.execute("SELECT COUNT(*) FROM t").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(0)]]);
}

#[tokio::test]
async fn t_sql_txn_14_savepoint_nested_and_partial_rollback() {
    let (_store, engine) = make_engine();
    engine.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'CRDT')").await.unwrap();

    let mut sess = engine.session();
    sess.execute("BEGIN").await.unwrap();
    sess.execute("INSERT INTO t VALUES (1, 'a')").await.unwrap();
    sess.execute("SAVEPOINT sp1").await.unwrap();
    sess.execute("INSERT INTO t VALUES (2, 'b')").await.unwrap();
    sess.execute("SAVEPOINT sp2").await.unwrap();
    sess.execute("INSERT INTO t VALUES (3, 'c')").await.unwrap();
    sess.execute("SAVEPOINT sp2").await.unwrap();
    sess.execute("INSERT INTO t VALUES (4, 'd')").await.unwrap();

    sess.execute("ROLLBACK TO SAVEPOINT sp2").await.unwrap();
    assert_eq!(sess.execute("SELECT COUNT(*) FROM t").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(3)]]);

    sess.execute("ROLLBACK TO SAVEPOINT sp1").await.unwrap();
    assert_eq!(sess.execute("SELECT COUNT(*) FROM t").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(1)]]);

    sess.execute("RELEASE SAVEPOINT sp1").await.unwrap();
    sess.execute("INSERT INTO t VALUES (5, 'e')").await.unwrap();
    sess.execute("COMMIT").await.unwrap();

    assert_eq!(
        engine.execute("SELECT id, v FROM t ORDER BY id").await.unwrap().rows().unwrap(),
        vec![
            vec![SqlValue::Int64(1), SqlValue::Text("a".into())],
            vec![SqlValue::Int64(5), SqlValue::Text("e".into())],
        ]
    );
}
