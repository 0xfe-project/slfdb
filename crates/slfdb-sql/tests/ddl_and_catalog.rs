#[path = "../../slfdb-sync/tests/sim/mod.rs"]
mod sim;

use std::sync::Arc;

use sim::{
    DiskProfile, EnvProfile, LinkProfile, NetProfile, Seed, SimCluster, SimPeer, TestPeerU64,
    fast_sim_config,
};
use slfdb_core::{CrdtPolicy, HlcClock, KeyPrefix, SystemTimeSource};
use slfdb_sql::{CatalogSnapshot, SlfdbSqlEngine, SqlError, SqlValue, TableType};
use slfdb_store::{KvStore, QuotaStorageBackend};

fn make_engine() -> (KvStore<TestPeerU64>, SlfdbSqlEngine<TestPeerU64>) {
    let clock = Arc::new(HlcClock::new(
        TestPeerU64::from_index(1),
        Arc::new(SystemTimeSource),
    ));
    let store = KvStore::open_in_memory(clock).unwrap();
    let engine = SlfdbSqlEngine::new(store.clone());
    (store, engine)
}

fn clean_env() -> EnvProfile {
    EnvProfile {
        net: NetProfile::N1,
        link: LinkProfile::B1,
        disk: DiskProfile::D1,
    }
}

#[tokio::test]
async fn t_sql_ddl_01_with_syntax_and_defaults() {
    let (store, engine) = make_engine();

    engine
        .execute("CREATE TABLE t_default (id BIGINT PRIMARY KEY, v TEXT)")
        .await
        .unwrap();
    engine
        .execute("CREATE TABLE t_sync (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'SYNC')")
        .await
        .unwrap();
    engine
        .execute("CREATE TABLE t_crdt_lww (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'crdt', policy = 'LWW')")
        .await
        .unwrap();
    engine
        .execute("CREATE TABLE t_crdt_mv (id BIGINT PRIMARY KEY, v TEXT) WITH (TYPE = 'CRDT', POLICY = 'mv')")
        .await
        .unwrap();
    engine
        .execute("CREATE TABLE t_docs (id TEXT PRIMARY KEY, doc JSON) WITH (TYPE = 'Docs')")
        .await
        .unwrap();
    engine
        .execute("CREATE TABLE t_locl (id BIGINT PRIMARY KEY, v TEXT) WITH (TYPE = 'Locl')")
        .await
        .unwrap();
    engine
        .execute("CREATE TABLE t_memo (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'MEMO')")
        .await
        .unwrap();

    let cat = CatalogSnapshot::load(&store.begin_read().unwrap()).unwrap();
    assert_eq!(cat.get_table("t_default").unwrap().table_type, TableType::Sync);
    assert_eq!(cat.get_table("t_sync").unwrap().table_type, TableType::Sync);
    assert_eq!(cat.get_table("t_crdt_lww").unwrap().table_type, TableType::Crdt);
    assert_eq!(cat.get_table("t_crdt_lww").unwrap().crdt_policy, Some(CrdtPolicy::Lww));
    assert_eq!(cat.get_table("t_crdt_mv").unwrap().table_type, TableType::Crdt);
    assert_eq!(cat.get_table("t_crdt_mv").unwrap().crdt_policy, Some(CrdtPolicy::MvRegister));
    assert_eq!(cat.get_table("t_docs").unwrap().table_type, TableType::Docs);
    assert_eq!(cat.get_table("t_locl").unwrap().table_type, TableType::Locl);
    assert_eq!(cat.get_table("t_memo").unwrap().table_type, TableType::Memo);

    for sql in [
        "CREATE TABLE bad_sync (id BIGINT PRIMARY KEY) WITH (type = 'SYNC', policy = 'LWW')",
        "CREATE TABLE bad_docs (id BIGINT PRIMARY KEY, d JSON) WITH (type = 'DOCS', policy = 'LWW')",
        "CREATE TABLE bad_locl (id BIGINT PRIMARY KEY) WITH (type = 'LOCL', policy = 'MV')",
        "CREATE TABLE bad_memo (id BIGINT PRIMARY KEY) WITH (type = 'MEMO', policy = 'LWW')",
    ] {
        assert!(matches!(engine.execute(sql).await, Err(SqlError::InvalidDdl(_))), "expected error for: {sql}");
    }
}

#[tokio::test]
async fn t_sql_ddl_02_invalid_options_and_docs_constraints() {
    let (store, engine) = make_engine();

    let invalid_ddls = [
        "CREATE TABLE b1 (id BIGINT PRIMARY KEY) WITH (type = 'INVALID')",
        "CREATE TABLE b2 (id BIGINT PRIMARY KEY) WITH (foo = 'bar')",
        "CREATE TABLE b3 (id BIGINT PRIMARY KEY) WITH (type = 'SYNC', type = 'CRDT')",
        "CREATE TABLE b4 (id BIGINT PRIMARY KEY) WITH (type = '')",
        "CREATE TABLE d1 (doc JSON) WITH (type = 'DOCS')",
        "CREATE TABLE d2 (id TEXT PRIMARY KEY) WITH (type = 'DOCS')",
        "CREATE TABLE d3 (id TEXT PRIMARY KEY, doc JSON, extra TEXT) WITH (type = 'DOCS')",
        "CREATE TABLE d4 (id TEXT PRIMARY KEY, doc TEXT) WITH (type = 'DOCS')",
        "CREATE TABLE d5 (id TEXT PRIMARY KEY, doc BIGINT) WITH (type = 'DOCS')",
        "CREATE TABLE d6 (id TEXT PRIMARY KEY, doc BYTEA) WITH (type = 'DOCS')",
    ];

    for sql in invalid_ddls {
        assert!(
            matches!(engine.execute(sql).await, Err(SqlError::InvalidDdl(_))),
            "expected InvalidDdl for: {sql}"
        );
    }

    let cat = CatalogSnapshot::load(&store.begin_read().unwrap()).unwrap();
    assert!(cat.tables_by_name.is_empty(), "no dirty metadata allowed");
}

#[tokio::test]
async fn t_sql_ddl_03_pk_constraints_and_hidden_rowid() {
    let (_store, engine) = make_engine();

    engine
        .execute("CREATE TABLE orders (tenant TEXT, seq BIGINT, status TEXT NOT NULL DEFAULT 'open', PRIMARY KEY (tenant, seq)) WITH (type = 'CRDT')")
        .await
        .unwrap();
    engine
        .execute("INSERT INTO orders (tenant, seq) VALUES ('t1', 1)")
        .await
        .unwrap();
    let r = engine
        .execute("SELECT tenant, seq, status FROM orders")
        .await
        .unwrap();
    assert_eq!(
        r.rows().unwrap(),
        vec![vec![
            SqlValue::Text("t1".into()),
            SqlValue::Int64(1),
            SqlValue::Text("open".into()),
        ]]
    );

    assert!(matches!(
        engine.execute("CREATE TABLE dup_c (a INT PRIMARY KEY, a TEXT)").await,
        Err(SqlError::DuplicateColumn(_))
    ));
    assert!(matches!(
        engine.execute("CREATE TABLE dup_pk (a INT PRIMARY KEY, b INT PRIMARY KEY)").await,
        Err(SqlError::InvalidDdl(_))
    ));
    assert!(matches!(
        engine.execute("CREATE TABLE dup_pk2 (a INT PRIMARY KEY, b INT, PRIMARY KEY (b))").await,
        Err(SqlError::InvalidDdl(_))
    ));

    engine
        .execute("CREATE TABLE logs (msg TEXT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    engine
        .execute("INSERT INTO logs (msg) VALUES ('a'), ('a')")
        .await
        .unwrap();
    let cnt = engine.execute("SELECT COUNT(*) FROM logs").await.unwrap();
    assert_eq!(cnt.rows().unwrap(), vec![vec![SqlValue::Int64(2)]]);
}

#[tokio::test]
async fn t_sql_ddl_04_lifecycle_and_schema_evolution() {
    let (_store, engine) = make_engine();

    engine
        .execute("CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    engine
        .execute("CREATE TABLE IF NOT EXISTS users (id BIGINT PRIMARY KEY, name TEXT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    assert!(matches!(
        engine.execute("CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT) WITH (type = 'CRDT')").await,
        Err(SqlError::TableAlreadyExists(_))
    ));

    engine
        .execute("INSERT INTO users (id, name) VALUES (1, 'Alice'), (2, 'Bob')")
        .await
        .unwrap();

    engine
        .execute("ALTER TABLE users ADD COLUMN role TEXT DEFAULT 'member'")
        .await
        .unwrap();
    engine
        .execute("ALTER TABLE users ADD COLUMN bio TEXT")
        .await
        .unwrap();
    let r = engine
        .execute("SELECT id, name, role, bio FROM users ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        r.rows().unwrap(),
        vec![
            vec![SqlValue::Int64(1), SqlValue::Text("Alice".into()), SqlValue::Text("member".into()), SqlValue::Null],
            vec![SqlValue::Int64(2), SqlValue::Text("Bob".into()), SqlValue::Text("member".into()), SqlValue::Null],
        ]
    );

    engine.execute("UPDATE users SET bio = 'secret' WHERE id = 1").await.unwrap();

    // Synced table blocks destructive DDL by default.
    assert!(matches!(
        engine.execute("ALTER TABLE users DROP COLUMN bio").await,
        Err(SqlError::DestructiveDdlBlocked { .. })
    ));
    assert!(matches!(
        engine.execute("ALTER TABLE users RENAME COLUMN name TO full_name").await,
        Err(SqlError::DestructiveDdlBlocked { .. })
    ));
    assert!(matches!(
        engine.execute("ALTER TABLE users RENAME TO people").await,
        Err(SqlError::DestructiveDdlBlocked { .. })
    ));
    assert!(matches!(
        engine.execute("DROP TABLE users").await,
        Err(SqlError::DestructiveDdlBlocked { .. })
    ));

    // Explicitly opt in to destructive DDL and verify full lifecycle + non-reusable cid isolation.
    engine.set_allow_destructive_ddl(true);

    engine.execute("ALTER TABLE users DROP COLUMN bio").await.unwrap();
    engine.execute("ALTER TABLE users ADD COLUMN bio TEXT").await.unwrap();
    let r2 = engine.execute("SELECT bio FROM users WHERE id = 1").await.unwrap();
    assert_eq!(r2.rows().unwrap(), vec![vec![SqlValue::Null]]);

    engine.execute("ALTER TABLE users RENAME COLUMN name TO full_name").await.unwrap();
    engine.execute("ALTER TABLE users RENAME TO people").await.unwrap();
    let r3 = engine.execute("SELECT id, full_name FROM people ORDER BY id").await.unwrap();
    assert_eq!(
        r3.rows().unwrap(),
        vec![
            vec![SqlValue::Int64(1), SqlValue::Text("Alice".into())],
            vec![SqlValue::Int64(2), SqlValue::Text("Bob".into())],
        ]
    );

    engine.execute("TRUNCATE TABLE people").await.unwrap();
    assert_eq!(engine.execute("SELECT COUNT(*) FROM people").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(0)]]);
    engine.execute("INSERT INTO people (id, full_name) VALUES (3, 'Carol')").await.unwrap();
    assert_eq!(engine.execute("SELECT COUNT(*) FROM people").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(1)]]);

    engine
        .execute("CREATE TABLE notes (id TEXT PRIMARY KEY, doc JSON) WITH (type = 'DOCS')")
        .await
        .unwrap();
    engine
        .execute(r#"INSERT INTO notes (id, doc) VALUES ('n1', '{"a":1}')"#)
        .await
        .unwrap();
    assert!(matches!(
        engine.execute("ALTER TABLE notes ADD COLUMN extra TEXT").await,
        Err(SqlError::InvalidDdl(_))
    ));
    assert!(matches!(
        engine.execute("ALTER TABLE notes DROP COLUMN doc").await,
        Err(SqlError::InvalidDdl(_))
    ));
    engine.execute("ALTER TABLE notes RENAME COLUMN doc TO content").await.unwrap();
    engine.execute("ALTER TABLE notes RENAME TO articles").await.unwrap();
    let dr = engine.execute("SELECT id, content FROM articles").await.unwrap();
    assert_eq!(dr.row_count(), 1);

    engine.execute("DROP TABLE people").await.unwrap();
    engine.execute("DROP TABLE IF EXISTS people").await.unwrap();
    assert!(matches!(
        engine.execute("DROP TABLE people").await,
        Err(SqlError::TableNotFound(_))
    ));
}

#[tokio::test]
async fn t_sql_ddl_05_catalog_persistence_sync_isolation_and_conflict() {
    let backend = QuotaStorageBackend::new_unlimited();
    let clock = Arc::new(HlcClock::new(TestPeerU64::from_index(1), Arc::new(SystemTimeSource)));
    {
        let store = KvStore::open_with_backend(backend.clone(), clock.clone()).unwrap();
        let engine = SlfdbSqlEngine::new(store);
        engine.execute("CREATE TABLE ts (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'SYNC')").await.unwrap();
        engine.execute("CREATE TABLE tc (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'CRDT')").await.unwrap();
        engine.execute("CREATE TABLE td (id TEXT PRIMARY KEY, d JSON) WITH (type = 'DOCS')").await.unwrap();
        engine.execute("CREATE TABLE tl (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'LOCL')").await.unwrap();
        engine.execute("CREATE TABLE tm (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'MEMO')").await.unwrap();

        engine.execute("INSERT INTO ts VALUES (1, 's')").await.unwrap();
        engine.execute("INSERT INTO tc VALUES (1, 'c')").await.unwrap();
        engine.execute(r#"INSERT INTO td VALUES ('1', '{"k":"d"}')"#).await.unwrap();
        engine.execute("INSERT INTO tl VALUES (1, 'l')").await.unwrap();
        engine.execute("INSERT INTO tm VALUES (1, 'm')").await.unwrap();
    }
    {
        let store = KvStore::open_with_backend(backend.clone(), clock.clone()).unwrap();
        let engine = SlfdbSqlEngine::new(store);
        assert_eq!(engine.execute("SELECT v FROM ts").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Text("s".into())]]);
        assert_eq!(engine.execute("SELECT v FROM tc").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Text("c".into())]]);
        assert_eq!(engine.execute("SELECT id FROM td").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Text("1".into())]]);
        assert_eq!(engine.execute("SELECT v FROM tl").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Text("l".into())]]);
        assert_eq!(engine.execute("SELECT COUNT(*) FROM tm").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(0)]]);
    }

    let profiles = vec![clean_env(); 2];
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0xD001), &profiles, fast_sim_config());

    let eng_a = SlfdbSqlEngine::with_sync_engine(cluster.node(0).engine.clone());
    let eng_b = SlfdbSqlEngine::with_sync_engine(cluster.node(1).engine.clone());

    eng_a.execute("CREATE TABLE shared_c (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'CRDT')").await.unwrap();
    eng_a.execute("INSERT INTO shared_c VALUES (1, 'from_a')").await.unwrap();
    eng_a.execute("CREATE TABLE shared_d (id TEXT PRIMARY KEY, d JSON) WITH (type = 'DOCS')").await.unwrap();
    eng_a.execute(r#"INSERT INTO shared_d VALUES ('k1', '{"x":1}')"#).await.unwrap();
    eng_a.execute("CREATE TABLE priv_l (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'LOCL')").await.unwrap();
    eng_a.execute("INSERT INTO priv_l VALUES (1, 'local_only')").await.unwrap();
    eng_a.execute("CREATE TABLE priv_m (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'MEMO')").await.unwrap();
    eng_a.execute("INSERT INTO priv_m VALUES (1, 'memo_only')").await.unwrap();

    cluster.heal_and_converge(10).await.unwrap();

    assert_eq!(
        eng_b.execute("SELECT v FROM shared_c WHERE id = 1").await.unwrap().rows().unwrap(),
        vec![vec![SqlValue::Text("from_a".into())]]
    );
    assert_eq!(eng_b.execute("SELECT id FROM shared_d").await.unwrap().row_count(), 1);

    assert!(matches!(eng_b.execute("SELECT * FROM priv_l").await, Err(SqlError::DataFusion(_)) | Err(SqlError::TableNotFound(_))));
    assert!(matches!(eng_b.execute("SELECT * FROM priv_m").await, Err(SqlError::DataFusion(_)) | Err(SqlError::TableNotFound(_))));
    let leaked = cluster.net.stats().leaked_non_synced_keys;
    assert!(leaked.is_empty(), "wire leaked non-synced keys: {leaked:?}");

    let p0 = cluster.node(0).peer.clone();
    let p1 = cluster.node(1).peer.clone();
    cluster.net.partition(&[p0], &[p1]);
    eng_a.execute("CREATE TABLE same_t (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'CRDT')").await.unwrap();
    eng_b.execute("CREATE TABLE same_t (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'CRDT')").await.unwrap();
    eng_a.execute("CREATE TABLE clash_t (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'CRDT')").await.unwrap();
    eng_b.execute("CREATE TABLE clash_t (id BIGINT PRIMARY KEY, v BIGINT) WITH (type = 'SYNC')").await.unwrap();

    cluster.heal_and_converge(10).await.unwrap();

    eng_a.execute("INSERT INTO same_t VALUES (1, 'ok')").await.unwrap();
    cluster.heal_and_converge(10).await.unwrap();
    assert_eq!(
        eng_b.execute("SELECT v FROM same_t WHERE id = 1").await.unwrap().rows().unwrap(),
        vec![vec![SqlValue::Text("ok".into())]]
    );

    assert!(matches!(eng_a.execute("SELECT * FROM clash_t").await, Err(SqlError::SchemaConflict(_))));
    assert!(matches!(eng_b.execute("SELECT * FROM clash_t").await, Err(SqlError::SchemaConflict(_))));

    let _ = KeyPrefix::Crdt;
}
