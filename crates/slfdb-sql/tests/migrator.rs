#[path = "../../slfdb-sync/tests/sim/mod.rs"]
mod sim;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use sim::{
    DiskProfile, EnvProfile, LinkProfile, NetProfile, Seed, SimCluster, SimPeer, TestPeerU64,
    fast_sim_config,
};
use slfdb_core::{HlcClock, SystemTimeSource};
use slfdb_sql::{
    CatalogSnapshot, LOCAL_MIGRATIONS_PREFIX, Migration, MigrationReport, SYNC_OFFLINE_HINT,
    SlfdbMigrator, SlfdbSqlEngine, SqlError, SqlValue,
};
use slfdb_store::KvStore;
use slfdb_sync::PeerStatus;

fn clean_env() -> EnvProfile {
    EnvProfile {
        net: NetProfile::N1,
        link: LinkProfile::B1,
        disk: DiskProfile::D1,
    }
}

fn make_in_memory_engine() -> (KvStore<TestPeerU64>, SlfdbSqlEngine<TestPeerU64>) {
    let clock = Arc::new(HlcClock::new(
        TestPeerU64::from_index(1),
        Arc::new(SystemTimeSource),
    ));
    let store = KvStore::open_in_memory(clock).unwrap();
    let engine = SlfdbSqlEngine::new(store.clone());
    (store, engine)
}

fn build_v1_migrator() -> SlfdbMigrator<TestPeerU64> {
    SlfdbMigrator::new().add(
        Migration::new(1, "init_users")
            .ddl(
                "CREATE TABLE IF NOT EXISTS users (                    id BIGINT PRIMARY KEY,                     name TEXT NOT NULL                ) WITH (type = 'CRDT')",
            )
            .local_ddl("CREATE INDEX IF NOT EXISTS idx_users_name ON users (name)")
            .local_ddl(
                "CREATE TABLE IF NOT EXISTS local_prefs (                    k TEXT PRIMARY KEY,                     v TEXT                ) WITH (type = 'LOCL')",
            ),
    )
}

fn build_v2_migrator() -> SlfdbMigrator<TestPeerU64> {
    build_v1_migrator().add(
        Migration::new(2, "add_user_bio")
            .ddl("ALTER TABLE users ADD COLUMN IF NOT EXISTS bio TEXT DEFAULT 'empty'")
            .local_ddl("CREATE INDEX IF NOT EXISTS idx_users_bio ON users (bio)"),
    )
}

fn build_v3_migrator() -> SlfdbMigrator<TestPeerU64> {
    build_v2_migrator().add(
        Migration::new(3, "add_user_score_and_backfill")
            .ddl("ALTER TABLE users ADD COLUMN IF NOT EXISTS score BIGINT DEFAULT 0")
            .local_ddl("CREATE INDEX IF NOT EXISTS idx_users_score ON users (score)")
            .backfill_fn(|eng| {
                Box::pin(async move {
                    // Idempotent data transition: set score = 100 for rows still at default 0.
                    eng.execute("UPDATE users SET score = 100 WHERE score = 0")
                        .await?;
                    Ok(())
                })
            }),
    )
}

/// 1. Single-node end-to-end migration sequence (v1 -> v2 -> v3), re-running migrator.run()
///    is a clean no-op (applied.is_empty()), and state persists across redb store reopen/restart.
#[tokio::test]
async fn t_sql_mig_01_single_node_lifecycle_idempotency_and_reopen_persistence() {
    let tmp_dir = tempfile::tempdir().unwrap();
    let db_path: PathBuf = tmp_dir.path().join("migrator_persist.redb");

    // First boot: run v1 -> v2 -> v3 incrementally.
    {
        let clock = Arc::new(HlcClock::new(
            TestPeerU64::from_index(1),
            Arc::new(SystemTimeSource),
        ));
        let store = KvStore::open_file(&db_path, clock).unwrap();
        let engine = SlfdbSqlEngine::new(store.clone());

        let r1 = build_v1_migrator().run(&engine).await.unwrap();
        assert_eq!(
            r1,
            MigrationReport {
                applied: vec![1],
                skipped: vec![],
                current_version: 1,
            }
        );

        engine
            .execute("INSERT INTO users (id, name) VALUES (1, 'Alice'), (2, 'Bob')")
            .await
            .unwrap();
        engine
            .execute("INSERT INTO local_prefs (k, v) VALUES ('theme', 'dark')")
            .await
            .unwrap();

        let r2 = build_v2_migrator().run(&engine).await.unwrap();
        assert_eq!(
            r2,
            MigrationReport {
                applied: vec![2],
                skipped: vec![1],
                current_version: 2,
            }
        );

        let r3 = build_v3_migrator().run(&engine).await.unwrap();
        assert_eq!(
            r3,
            MigrationReport {
                applied: vec![3],
                skipped: vec![1, 2],
                current_version: 3,
            }
        );

        // Verify backfill executed and data + local table are intact.
        let rows = engine
            .execute("SELECT id, name, bio, score FROM users ORDER BY id")
            .await
            .unwrap()
            .rows()
            .unwrap();
        assert_eq!(
            rows,
            vec![
                vec![
                    SqlValue::Int64(1),
                    SqlValue::Text("Alice".into()),
                    SqlValue::Text("empty".into()),
                    SqlValue::Int64(100),
                ],
                vec![
                    SqlValue::Int64(2),
                    SqlValue::Text("Bob".into()),
                    SqlValue::Text("empty".into()),
                    SqlValue::Int64(100),
                ],
            ]
        );

        // Re-running v3 is a pure no-op.
        let r3_again = build_v3_migrator().run(&engine).await.unwrap();
        assert!(r3_again.applied.is_empty());
        assert_eq!(r3_again.skipped, vec![1, 2, 3]);
        assert_eq!(r3_again.current_version, 3);

        // Verify status() returns all 3 applied migrations in ascending version order.
        let status = build_v3_migrator().status(&engine).unwrap();
        assert_eq!(status.len(), 3);
        assert_eq!(
            status.iter().map(|m| m.version).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(status[0].name, "init_users");
        assert_eq!(status[1].name, "add_user_bio");
        assert_eq!(status[2].name, "add_user_score_and_backfill");

        // Verify ledger keys live strictly under locl:sql/migrations/ and never in synced records.
        let synced_keys: Vec<String> = store
            .all_synced_records()
            .unwrap()
            .into_iter()
            .map(|r| r.key.as_str().to_string())
            .collect();
        assert!(
            synced_keys
                .iter()
                .all(|k| !k.contains("sql/migrations") && !k.starts_with(LOCAL_MIGRATIONS_PREFIX)),
            "migration ledger leaked into synced records: {synced_keys:?}"
        );
    }

    // Reopen the redb file on a fresh engine instance: ledger and schema persist cleanly.
    {
        let clock = Arc::new(HlcClock::new(
            TestPeerU64::from_index(1),
            Arc::new(SystemTimeSource),
        ));
        let store = KvStore::open_file(&db_path, clock).unwrap();
        let engine = SlfdbSqlEngine::new(store);

        let backfill_calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&backfill_calls);
        let migrator_reopened = build_v2_migrator().add(
            Migration::new(3, "add_user_score_and_backfill")
                .ddl("ALTER TABLE users ADD COLUMN IF NOT EXISTS score BIGINT DEFAULT 0")
                .local_ddl("CREATE INDEX IF NOT EXISTS idx_users_score ON users (score)")
                .backfill_fn(move |eng| {
                    let c = Arc::clone(&calls_clone);
                    Box::pin(async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        eng.execute("UPDATE users SET score = 100 WHERE score = 0")
                            .await?;
                        Ok(())
                    })
                }),
        );

        let r_after_reopen = migrator_reopened.run(&engine).await.unwrap();
        assert!(r_after_reopen.applied.is_empty());
        assert_eq!(r_after_reopen.skipped, vec![1, 2, 3]);
        assert_eq!(r_after_reopen.current_version, 3);
        assert_eq!(
            backfill_calls.load(Ordering::SeqCst),
            0,
            "already-applied backfill must not re-run after restart"
        );

        let prefs = engine
            .execute("SELECT v FROM local_prefs WHERE k = 'theme'")
            .await
            .unwrap()
            .rows()
            .unwrap();
        assert_eq!(prefs, vec![vec![SqlValue::Text("dark".into())]]);
    }
}

/// 2. Static validation rejects non-idempotent synced DDL, destructive DDL without allow_destructive,
///    DML in ddl/local_ddl, misplaced local/synced targets, zero/duplicate/non-increasing versions,
///    and restores destructive DDL setting after an explicit allow_destructive(true) migration.
#[tokio::test]
async fn t_sql_mig_02_static_validation_rules_and_destructive_opt_in() {
    let (_store, engine) = make_in_memory_engine();

    // Version 0 rejected
    let zero_ver: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new().add(
        Migration::new(0, "zero")
            .ddl("CREATE TABLE IF NOT EXISTS t (id BIGINT PRIMARY KEY) WITH (type = 'CRDT')"),
    );
    assert!(matches!(
        zero_ver.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    // Duplicate version rejected
    let dup_ver: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new()
        .add(
            Migration::new(1, "first")
                .ddl("CREATE TABLE IF NOT EXISTS t1 (id BIGINT PRIMARY KEY) WITH (type = 'CRDT')"),
        )
        .add(
            Migration::new(1, "dup")
                .ddl("CREATE TABLE IF NOT EXISTS t2 (id BIGINT PRIMARY KEY) WITH (type = 'CRDT')"),
        );
    assert!(matches!(
        dup_ver.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    // Unsorted / decreasing version rejected
    let unsorted_ver: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new()
        .add(
            Migration::new(2, "second")
                .ddl("CREATE TABLE IF NOT EXISTS t2 (id BIGINT PRIMARY KEY) WITH (type = 'CRDT')"),
        )
        .add(
            Migration::new(1, "first")
                .ddl("CREATE TABLE IF NOT EXISTS t1 (id BIGINT PRIMARY KEY) WITH (type = 'CRDT')"),
        );
    assert!(matches!(
        unsorted_ver.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    // CREATE TABLE without IF NOT EXISTS rejected
    let non_idemp_ct: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new().add(
        Migration::new(1, "bad_ct")
            .ddl("CREATE TABLE t (id BIGINT PRIMARY KEY) WITH (type = 'CRDT')"),
    );
    assert!(matches!(
        non_idemp_ct.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    // ALTER TABLE ADD COLUMN without IF NOT EXISTS rejected
    let non_idemp_add: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new().add(
        Migration::new(1, "bad_add").ddl("ALTER TABLE t ADD COLUMN bio TEXT"),
    );
    assert!(matches!(
        non_idemp_add.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    // ALTER TABLE ADD COLUMN NOT NULL without DEFAULT rejected
    let not_null_no_default: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new().add(
        Migration::new(1, "bad_not_null")
            .ddl("ALTER TABLE t ADD COLUMN IF NOT EXISTS req TEXT NOT NULL"),
    );
    assert!(matches!(
        not_null_no_default.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    // Destructive DDL without allow_destructive(true) rejected (DROP TABLE, DROP COLUMN, RENAME)
    let drop_table_blocked: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new().add(
        Migration::new(1, "drop_tbl").ddl("DROP TABLE IF EXISTS legacy"),
    );
    assert!(matches!(
        drop_table_blocked.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    let drop_col_blocked: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new().add(
        Migration::new(1, "drop_col").ddl("ALTER TABLE users DROP COLUMN IF EXISTS old_col"),
    );
    assert!(matches!(
        drop_col_blocked.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    // DML in ddl rejected
    let dml_in_ddl: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new().add(
        Migration::new(1, "dml").ddl("INSERT INTO users (id, name) VALUES (1, 'Alice')"),
    );
    assert!(matches!(
        dml_in_ddl.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    // DML in local_ddl rejected
    let dml_in_local: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new().add(
        Migration::new(1, "dml_local").local_ddl("DELETE FROM local_prefs"),
    );
    assert!(matches!(
        dml_in_local.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    // Local index accidentally placed in ddl rejected
    let idx_in_ddl: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new().add(
        Migration::new(1, "idx_in_ddl")
            .ddl("CREATE INDEX IF NOT EXISTS idx_u ON users (name)"),
    );
    assert!(matches!(
        idx_in_ddl.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    // Synced table accidentally placed in local_ddl rejected
    let synced_in_local: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new().add(
        Migration::new(1, "synced_in_local")
            .local_ddl("CREATE TABLE IF NOT EXISTS shared (id BIGINT PRIMARY KEY) WITH (type = 'CRDT')"),
    );
    assert!(matches!(
        synced_in_local.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    // LOCL table accidentally placed in synced ddl rejected
    let local_in_ddl: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new().add(
        Migration::new(1, "local_in_ddl")
            .ddl("CREATE TABLE IF NOT EXISTS cache (id BIGINT PRIMARY KEY) WITH (type = 'LOCL')"),
    );
    assert!(matches!(
        local_in_ddl.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    // CREATE INDEX without IF NOT EXISTS in local_ddl rejected
    let bad_idx: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new().add(
        Migration::new(1, "bad_idx").local_ddl("CREATE INDEX idx_u ON users (name)"),
    );
    assert!(matches!(
        bad_idx.validate(),
        Err(SqlError::InvalidMigration(_))
    ));

    // Explicit allow_destructive(true) succeeds and does NOT leave destructive DDL enabled on engine.
    assert!(!engine.allows_destructive_ddl());
    let destructive_ok: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new()
        .migration(
            1,
            Migration::new(0, "create_tmp").ddl(
                "CREATE TABLE IF NOT EXISTS legacy_tbl (id BIGINT PRIMARY KEY, old_col TEXT) WITH (type = 'CRDT')",
            ),
        )
        .add(
            Migration::new(2, "drop_old_col")
                .ddl("ALTER TABLE legacy_tbl DROP COLUMN IF EXISTS old_col")
                .allow_destructive(true),
        );
    let rep = destructive_ok.run(&engine).await.unwrap();
    assert_eq!(rep.applied, vec![1, 2]);
    assert!(
        !engine.allows_destructive_ddl(),
        "engine.allows_destructive_ddl() must remain false after allow_destructive migration"
    );
    let blocked = engine.execute("DROP TABLE legacy_tbl").await.unwrap_err();
    assert!(matches!(blocked, SqlError::DestructiveDdlBlocked { .. }));
}

/// 3. Checksum mismatch detection: modifying an already-applied migration's DDL returns
///    SqlError::MigrationChecksumMismatch and blocks subsequent migrations from running.
#[tokio::test]
async fn t_sql_mig_03_checksum_tamper_protection_blocks_subsequent_migrations() {
    let (_store, engine) = make_in_memory_engine();

    let v1_orig = build_v1_migrator();
    let rep1 = v1_orig.run(&engine).await.unwrap();
    assert_eq!(rep1.applied, vec![1]);

    // Tamper with v1's DDL while also appending a brand-new v2 migration.
    let tampered: SlfdbMigrator<TestPeerU64> = SlfdbMigrator::new()
        .add(
            Migration::new(1, "init_users")
                .ddl(
                    "CREATE TABLE IF NOT EXISTS users (                        id BIGINT PRIMARY KEY,                         name TEXT NOT NULL,                         tampered_col TEXT                    ) WITH (type = 'CRDT')",
                )
                .local_ddl("CREATE INDEX IF NOT EXISTS idx_users_name ON users (name)")
                .local_ddl(
                    "CREATE TABLE IF NOT EXISTS local_prefs (                        k TEXT PRIMARY KEY,                         v TEXT                    ) WITH (type = 'LOCL')",
                ),
        )
        .add(
            Migration::new(2, "add_bio")
                .ddl("ALTER TABLE users ADD COLUMN IF NOT EXISTS bio TEXT"),
        );

    let err = tampered.run(&engine).await.unwrap_err();
    match err {
        SqlError::MigrationChecksumMismatch {
            version,
            name,
            expected,
            actual,
        } => {
            assert_eq!(version, 1);
            assert_eq!(name, "init_users");
            assert_ne!(expected, actual);
            assert_eq!(expected.len(), 64);
            assert_eq!(actual.len(), 64);
        }
        other => panic!("expected MigrationChecksumMismatch, got {other:?}"),
    }

    // Confirm v2 was NOT applied and 'bio' column does NOT exist.
    let status = v1_orig.status(&engine).unwrap();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].version, 1);
    let schema = CatalogSnapshot::load(&engine.store().begin_read().unwrap())
        .unwrap()
        .get_table("users")
        .unwrap()
        .clone();
    assert!(schema.column_by_name("bio").is_none());
}

/// 4. Multi-node rolling upgrade:
///    - Node A and Node B both start on v1.
///    - Node A upgrades to v2 (adds 'bio' column + local index 'idx_users_bio') and syncs to Node B (still on v1).
///    - Node B later upgrades to v2 and runs SlfdbMigrator -> succeeds idempotently without
///      TableAlreadyExists / DuplicateColumn, creates Node B's own local secondary index 'idx_users_bio',
///      and locl:sql/migrations never leaks over the wire.
#[tokio::test]
async fn t_sql_mig_04_multi_node_rolling_upgrade_and_zero_ledger_leak() {
    let profiles = vec![clean_env(); 2];
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0xA104), &profiles, fast_sim_config());
    let eng_a = SlfdbSqlEngine::with_sync_engine(cluster.node(0).engine.clone());
    let eng_b = SlfdbSqlEngine::with_sync_engine(cluster.node(1).engine.clone());

    // Both nodes initialize on v1.
    let ra1 = build_v1_migrator().run(&eng_a).await.unwrap();
    assert_eq!(ra1.applied, vec![1]);
    cluster.heal_and_converge(10).await.unwrap();

    // Node B runs v1 even after Node A's synced catalog already arrived via sync.
    let rb1 = build_v1_migrator().run(&eng_b).await.unwrap();
    assert_eq!(rb1.applied, vec![1]);

    eng_a
        .execute("INSERT INTO users (id, name) VALUES (1, 'Alice'), (2, 'Bob')")
        .await
        .unwrap();
    cluster.heal_and_converge(10).await.unwrap();

    // Node A upgrades to v2 and writes bio data; syncs to Node B (which is still on v1).
    let ra2 = build_v2_migrator().run(&eng_a).await.unwrap();
    assert_eq!(ra2.applied, vec![2]);
    assert_eq!(ra2.skipped, vec![1]);
    eng_a
        .execute("UPDATE users SET bio = 'rustacean' WHERE id = 1")
        .await
        .unwrap();
    cluster.heal_and_converge(10).await.unwrap();

    // Before Node B runs v2 migrator: Node B already sees the synced 'bio' column from A,
    // but Node B does NOT yet have local index 'idx_users_bio' or ledger entry v2!
    let snap_b_before = CatalogSnapshot::load(&eng_b.store().begin_read().unwrap()).unwrap();
    let users_b_before = snap_b_before.get_table("users").unwrap();
    assert!(users_b_before.column_by_name("bio").is_some());
    assert!(
        !snap_b_before
            .get_indexes(users_b_before.tid)
            .iter()
            .any(|idx| idx.name == "idx_users_bio"),
        "Node B must not have Node A's local index before running v2 migration locally"
    );
    assert_eq!(
        build_v2_migrator().status(&eng_b).unwrap().len(),
        1,
        "Node B's local migration ledger must still be at v1"
    );

    // Node B now upgrades to v2 and runs SlfdbMigrator.
    let rb2 = build_v2_migrator().run(&eng_b).await.unwrap();
    assert_eq!(rb2.applied, vec![2]);
    assert_eq!(rb2.skipped, vec![1]);
    assert_eq!(rb2.current_version, 2);

    // Verify Node B now has its own local secondary index and indexed query returns exact result.
    let snap_b_after = CatalogSnapshot::load(&eng_b.store().begin_read().unwrap()).unwrap();
    let users_b_after = snap_b_after.get_table("users").unwrap();
    assert!(
        snap_b_after
            .get_indexes(users_b_after.tid)
            .iter()
            .any(|idx| idx.name == "idx_users_bio"),
        "Node B must have created local secondary index idx_users_bio"
    );
    let rows_b = eng_b
        .execute("SELECT id, name, bio FROM users WHERE bio = 'rustacean'")
        .await
        .unwrap()
        .rows()
        .unwrap();
    assert_eq!(
        rows_b,
        vec![vec![
            SqlValue::Int64(1),
            SqlValue::Text("Alice".into()),
            SqlValue::Text("rustacean".into()),
        ]]
    );

    // Verify zero SchemaConflict and zero leaked non-synced keys (locl:sql/migrations never crossed wire).
    assert!(eng_a.schema_conflicts().unwrap().is_empty());
    assert!(eng_b.schema_conflicts().unwrap().is_empty());
    assert!(
        cluster.net.stats().leaked_non_synced_keys.is_empty(),
        "leaked non-synced keys over wire: {:?}",
        cluster.net.stats().leaked_non_synced_keys
    );
}

/// 5. Partitioned offline dual-upgrade:
///    - Node A and Node B both start on v1 and converge.
///    - Partition A and B.
///    - Offline: Node A upgrades to v2 and writes data; Node B upgrades to v3 (v2 + v3) and writes data.
///    - Heal & converge -> schemas and data converge with zero SchemaConflict.
///    - Node A then upgrades to v3 -> completes cleanly, builds v3 local index, and sees converged data.
#[tokio::test]
async fn t_sql_mig_05_partitioned_offline_dual_upgrade_and_convergence() {
    let profiles = vec![clean_env(); 2];
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0xA105), &profiles, fast_sim_config());
    let eng_a = SlfdbSqlEngine::with_sync_engine(cluster.node(0).engine.clone());
    let eng_b = SlfdbSqlEngine::with_sync_engine(cluster.node(1).engine.clone());

    build_v1_migrator().run(&eng_a).await.unwrap();
    cluster.heal_and_converge(10).await.unwrap();
    build_v1_migrator().run(&eng_b).await.unwrap();

    eng_a
        .execute("INSERT INTO users (id, name) VALUES (1, 'Alice')")
        .await
        .unwrap();
    cluster.heal_and_converge(10).await.unwrap();

    // Partition Node A and Node B.
    let p0 = cluster.node(0).peer.clone();
    let p1 = cluster.node(1).peer.clone();
    cluster.net.partition(&[p0], &[p1]);

    // Node A upgrades offline to v2 and writes row 2 + updates Alice's bio.
    let ra2 = build_v2_migrator().run(&eng_a).await.unwrap();
    assert_eq!(ra2.applied, vec![2]);
    eng_a
        .execute("INSERT INTO users (id, name, bio) VALUES (2, 'Bob', 'from_a_v2')")
        .await
        .unwrap();

    // Node B upgrades offline directly to v3 (runs v2 + v3 + backfill) and writes row 3.
    let rb3 = build_v3_migrator().run(&eng_b).await.unwrap();
    assert_eq!(rb3.applied, vec![2, 3]);
    assert_eq!(rb3.current_version, 3);
    eng_b
        .execute("INSERT INTO users (id, name, bio, score) VALUES (3, 'Carol', 'from_b_v3', 250)")
        .await
        .unwrap();

    // Heal & converge!
    cluster.heal_and_converge(12).await.unwrap();

    // Zero schema conflicts on either node after dual offline upgrade.
    assert!(
        eng_a.schema_conflicts().unwrap().is_empty(),
        "unexpected conflicts on A: {:?}",
        eng_a.schema_conflicts().unwrap()
    );
    assert!(
        eng_b.schema_conflicts().unwrap().is_empty(),
        "unexpected conflicts on B: {:?}",
        eng_b.schema_conflicts().unwrap()
    );

    // Now Node A upgrades to v3 (sync already brought 'score' column; A runs backfill for Bob & creates local index).
    let ra3 = build_v3_migrator().run(&eng_a).await.unwrap();
    assert_eq!(ra3.applied, vec![3]);
    assert_eq!(ra3.skipped, vec![1, 2]);
    assert_eq!(ra3.current_version, 3);

    cluster.heal_and_converge(10).await.unwrap();

    let expected = vec![
        vec![
            SqlValue::Int64(1),
            SqlValue::Text("Alice".into()),
            SqlValue::Text("empty".into()),
            SqlValue::Int64(100),
        ],
        vec![
            SqlValue::Int64(2),
            SqlValue::Text("Bob".into()),
            SqlValue::Text("from_a_v2".into()),
            SqlValue::Int64(100),
        ],
        vec![
            SqlValue::Int64(3),
            SqlValue::Text("Carol".into()),
            SqlValue::Text("from_b_v3".into()),
            SqlValue::Int64(250),
        ],
    ];
    let rows_a = eng_a
        .execute("SELECT id, name, bio, score FROM users ORDER BY id")
        .await
        .unwrap()
        .rows()
        .unwrap();
    let rows_b = eng_b
        .execute("SELECT id, name, bio, score FROM users ORDER BY id")
        .await
        .unwrap()
        .rows()
        .unwrap();
    assert_eq!(rows_a, expected);
    assert_eq!(rows_b, expected);

    // Node A created its local index for score as part of v3.
    let snap_a = CatalogSnapshot::load(&eng_a.store().begin_read().unwrap()).unwrap();
    let users_a = snap_a.get_table("users").unwrap();
    assert!(
        snap_a
            .get_indexes(users_a.tid)
            .iter()
            .any(|idx| idx.name == "idx_users_score")
    );
    assert!(cluster.net.stats().leaked_non_synced_keys.is_empty());
}

/// 6. Offline SYNC backfill retry:
///    - 3-node cluster with a SYNC table `accounts`.
///    - When quorum cannot be met (2 peers unreachable / unable to commit -> 1/3 < quorum(2)),
///      running migration v2 with a SYNC table backfill fails with SqlError::NoQuorum and MUST NOT
///      mark v2 as applied in the locl: ledger.
///    - Also verifies CatchingUp fails cleanly without marking v2 applied.
///    - Once healed / back online, retrying migrator.run() completes v2 cleanly without double-applying v1.
#[tokio::test]
async fn t_sql_mig_06_offline_sync_backfill_retry_no_quorum_and_catching_up() {
    let profiles = vec![clean_env(); 3];
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0xA106), &profiles, fast_sim_config());
    let eng_0 = SlfdbSqlEngine::with_sync_engine(cluster.node(0).engine.clone());
    let eng_1 = SlfdbSqlEngine::with_sync_engine(cluster.node(1).engine.clone());
    let eng_2 = SlfdbSqlEngine::with_sync_engine(cluster.node(2).engine.clone());

    let v1_calls = Arc::new(AtomicUsize::new(0));
    let v1_calls_c = Arc::clone(&v1_calls);
    let make_v1 = move || {
        let calls = Arc::clone(&v1_calls_c);
        SlfdbMigrator::<TestPeerU64>::new().add(
            Migration::new(1, "init_accounts")
                .ddl(
                    "CREATE TABLE IF NOT EXISTS accounts (                        id BIGINT PRIMARY KEY,                         owner TEXT NOT NULL                    ) WITH (type = 'SYNC')",
                )
                .local_ddl("CREATE INDEX IF NOT EXISTS idx_accounts_owner ON accounts (owner)")
                .backfill_fn(move |_eng| {
                    let c = Arc::clone(&calls);
                    Box::pin(async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    })
                }),
        )
    };

    let make_v2 = || {
        make_v1().add(
            Migration::new(2, "add_tier_and_backfill_sync")
                .ddl("ALTER TABLE accounts ADD COLUMN IF NOT EXISTS tier TEXT DEFAULT 'free'")
                .local_ddl("CREATE INDEX IF NOT EXISTS idx_accounts_tier ON accounts (tier)")
                .backfill_fn(|eng| {
                    Box::pin(async move {
                        eng.execute("UPDATE accounts SET tier = 'standard' WHERE tier = 'free'")
                            .await?;
                        Ok(())
                    })
                }),
        )
    };

    // Apply v1 across cluster and seed SYNC table while healthy.
    let r1 = make_v1().run(&eng_0).await.unwrap();
    assert_eq!(r1.applied, vec![1]);
    assert_eq!(v1_calls.load(Ordering::SeqCst), 1);
    cluster.heal_and_converge(10).await.unwrap();

    eng_0
        .execute("INSERT INTO accounts (id, owner) VALUES (1, 'Alice'), (2, 'Bob')")
        .await
        .unwrap();
    cluster.heal_and_converge(10).await.unwrap();

    // Case A: Trigger NoQuorum on SYNC backfill (2 of 3 peers unable to commit -> 1/3 < quorum(2)).
    cluster.node(1).backend.arm_remaining_quota(0);
    cluster.node(2).backend.arm_remaining_quota(0);

    let err_quorum = make_v2().run(&eng_0).await.unwrap_err();
    assert!(
        matches!(err_quorum, SqlError::NoQuorum { .. }),
        "expected NoQuorum during offline SYNC backfill, got {err_quorum:?}"
    );
    assert!(
        err_quorum.to_string().contains(SYNC_OFFLINE_HINT),
        "NoQuorum error should preserve SYNC_OFFLINE_HINT: {err_quorum}"
    );

    // v2 MUST NOT be marked applied, and v1 MUST NOT have been re-executed.
    let st_after_fail = make_v2().status(&eng_0).unwrap();
    assert_eq!(
        st_after_fail.iter().map(|m| m.version).collect::<Vec<_>>(),
        vec![1]
    );
    assert_eq!(v1_calls.load(Ordering::SeqCst), 1);

    // Restore peers' disk quotas, then test Case B: CatchingUp blocks SYNC backfill too.
    cluster.node(1).expand_disk_unlimited();
    cluster.node(2).expand_disk_unlimited();
    cluster.node(0).engine.set_status(PeerStatus::CatchingUp).await;

    let err_catching = make_v2().run(&eng_0).await.unwrap_err();
    assert!(
        matches!(err_catching, SqlError::CatchingUp),
        "expected CatchingUp during SYNC backfill, got {err_catching:?}"
    );
    assert_eq!(
        make_v2()
            .status(&eng_0)
            .unwrap()
            .iter()
            .map(|m| m.version)
            .collect::<Vec<_>>(),
        vec![1]
    );
    assert_eq!(v1_calls.load(Ordering::SeqCst), 1);

    // Return Node 0 to Online and retry migrator.run() -> completes cleanly!
    cluster.node(0).engine.set_status(PeerStatus::Online).await;
    let r2_retry = make_v2().run(&eng_0).await.unwrap();
    assert_eq!(r2_retry.applied, vec![2]);
    assert_eq!(r2_retry.skipped, vec![1]);
    assert_eq!(r2_retry.current_version, 2);
    assert_eq!(
        v1_calls.load(Ordering::SeqCst),
        1,
        "v1 must never be double-applied on v2 retry"
    );

    cluster.heal_and_converge(10).await.unwrap();

    // Verify all 3 nodes see the backfilled SYNC rows!
    let expected = vec![
        vec![
            SqlValue::Int64(1),
            SqlValue::Text("Alice".into()),
            SqlValue::Text("standard".into()),
        ],
        vec![
            SqlValue::Int64(2),
            SqlValue::Text("Bob".into()),
            SqlValue::Text("standard".into()),
        ],
    ];
    for (idx, eng) in [&eng_0, &eng_1, &eng_2].iter().enumerate() {
        let rows = eng
            .execute("SELECT id, owner, tier FROM accounts ORDER BY id")
            .await
            .unwrap()
            .rows()
            .unwrap();
        assert_eq!(rows, expected, "node {idx} did not converge on backfilled SYNC rows");
    }

    assert!(cluster.net.stats().leaked_non_synced_keys.is_empty());
}
