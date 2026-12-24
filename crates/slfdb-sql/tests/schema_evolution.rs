#[path = "../../slfdb-sync/tests/sim/mod.rs"]
mod sim;

use std::collections::BTreeSet;
use std::sync::Arc;

use sim::{
    DiskProfile, EnvProfile, LinkProfile, NetProfile, Seed, SimCluster, SimPeer, TestPeerU64,
    fast_sim_config,
};
use slfdb_core::{HlcClock, SystemTimeSource, ValueOrTombstone};
use slfdb_sql::catalog::{
    CURRENT_SQL_READER_VERSION, CatalogSnapshot, allocate_column_id, catalog_key,
    derive_column_id, merge_table_schemas, persist_table_schema,
};
use slfdb_sql::codec::{
    ROW_PRESENCE_CID, SqlType, SqlValue, TableType, encode_col_value, encode_composite_ord,
    encode_crdt_col_key, encode_row_key, encode_row_payload, format_cid, parse_crdt_key,
};
use slfdb_sql::{LocalSyncCoordinator, SlfdbSqlEngine, SqlError, SyncCoordinator};
use slfdb_store::KvStore;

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

/// 1. Deterministic u32 ColumnId derivation, salt probing on collision, and
///    DROP COLUMN + re-ADD COLUMN same-name isolation against delayed/stale peer writes.
#[tokio::test]
async fn t_sql_evo_01_deterministic_u32_cid_and_drop_readd_tombstone_isolation() {
    // Pure unit checks for u32 deterministic cid derivation & salt probing
    let tid = 0x1234_5678u32;
    let c_bio_a = derive_column_id(tid, "bio", 0);
    let c_bio_b = derive_column_id(tid, "bio", 0);
    let c_age = derive_column_id(tid, "age", 0);
    assert_eq!(c_bio_a, c_bio_b);
    assert_ne!(c_bio_a, ROW_PRESENCE_CID);
    assert_ne!(c_age, ROW_PRESENCE_CID);
    assert_ne!(c_bio_a, c_age);
    assert_eq!(format_cid(c_bio_a).len(), 8);
    assert_eq!(format_cid(ROW_PRESENCE_CID), "00000000");

    // Salt probing skips occupied/dropped cids deterministically
    let mut occupied = BTreeSet::new();
    let first = allocate_column_id(tid, "bio", &occupied).unwrap();
    assert_eq!(first, c_bio_a);
    occupied.insert(first);
    let second = allocate_column_id(tid, "bio", &occupied).unwrap();
    assert_ne!(second, first);
    assert_eq!(second, derive_column_id(tid, "bio", 1));
    occupied.insert(second);
    let third = allocate_column_id(tid, "bio", &occupied).unwrap();
    assert_ne!(third, first);
    assert_ne!(third, second);
    assert_eq!(third, derive_column_id(tid, "bio", 2));

    // CRDT key roundtrip with full 32-bit ColumnId
    let high_cid: u32 = 0xdead_beef;
    let ck = encode_crdt_col_key(tid, "pk01", high_cid).unwrap();
    assert_eq!(ck.as_str(), "crdt:t/12345678/r/pk01/c/deadbeef");
    assert_eq!(parse_crdt_key(&ck, tid), Some(("pk01", high_cid)));

    // Multi-node SimCluster test:
    // Node A & Node B start with table users(id, name, bio).
    // Partition -> Node A opts in, drops bio, re-adds bio (fresh cid via dropped_cids salt).
    // Meanwhile offline Node B writes a stale value to the old bio column!
    // Heal -> Node A & Node B converge; old bio cid is tombstoned in dropped_cids,
    // so Node B's stale write NEVER resurrects into the re-added bio column!
    let profiles = vec![clean_env(); 2];
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0xE001), &profiles, fast_sim_config());
    let eng_a = SlfdbSqlEngine::with_sync_engine(cluster.node(0).engine.clone());
    let eng_b = SlfdbSqlEngine::with_sync_engine(cluster.node(1).engine.clone());

    eng_a
        .execute("CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT, bio TEXT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    eng_a
        .execute("INSERT INTO users (id, name, bio) VALUES (1, 'Alice', 'v1_bio')")
        .await
        .unwrap();
    cluster.heal_and_converge(10).await.unwrap();

    let old_schema = CatalogSnapshot::load(&eng_a.store().begin_read().unwrap())
        .unwrap()
        .get_table("users")
        .unwrap()
        .clone();
    let old_bio_cid = old_schema.column_by_name("bio").unwrap().cid;

    // Partition A and B
    let p0 = cluster.node(0).peer.clone();
    let p1 = cluster.node(1).peer.clone();
    cluster.net.partition(&[p0], &[p1]);

    // Node A drops bio and re-adds bio with the same name
    eng_a.set_allow_destructive_ddl(true);
    eng_a.execute("ALTER TABLE users DROP COLUMN bio").await.unwrap();
    eng_a.execute("ALTER TABLE users ADD COLUMN bio TEXT").await.unwrap();

    let new_schema_a = CatalogSnapshot::load(&eng_a.store().begin_read().unwrap())
        .unwrap()
        .get_table("users")
        .unwrap()
        .clone();
    let new_bio_cid = new_schema_a.column_by_name("bio").unwrap().cid;
    assert_ne!(old_bio_cid, new_bio_cid, "re-added column must receive a fresh cid");
    assert!(new_schema_a.dropped_cids.contains(&old_bio_cid));

    // Offline Node B (still on old schema) writes to old bio column
    eng_b
        .execute("UPDATE users SET bio = 'stale_ghost_value' WHERE id = 1")
        .await
        .unwrap();

    // Heal & converge
    cluster.heal_and_converge(10).await.unwrap();

    // Both nodes must converge to the new bio cid and NOT see 'stale_ghost_value'
    let res_a = eng_a
        .execute("SELECT id, name, bio FROM users WHERE id = 1")
        .await
        .unwrap()
        .rows()
        .unwrap();
    let res_b = eng_b
        .execute("SELECT id, name, bio FROM users WHERE id = 1")
        .await
        .unwrap()
        .rows()
        .unwrap();
    assert_eq!(
        res_a,
        vec![vec![
            SqlValue::Int64(1),
            SqlValue::Text("Alice".into()),
            SqlValue::Null,
        ]]
    );
    assert_eq!(res_b, res_a);

    // Writing to the new bio column works and replicates cleanly
    eng_b
        .execute("UPDATE users SET bio = 'fresh_v2_bio' WHERE id = 1")
        .await
        .unwrap();
    cluster.heal_and_converge(10).await.unwrap();
    let res_a2 = eng_a
        .execute("SELECT bio FROM users WHERE id = 1")
        .await
        .unwrap()
        .rows()
        .unwrap();
    assert_eq!(res_a2, vec![vec![SqlValue::Text("fresh_v2_bio".into())]]);
}

/// 2. CRDT Join-Semilattice Catalog convergence:
///    - Concurrent partitioned ADD COLUMN a & ADD COLUMN b auto-merge with zero SchemaConflict.
///    - Concurrent partitioned ADD COLUMN same_col (identical definition) auto-merges cleanly.
///    - Subset/superset concurrent upgrades (v2 vs v2+v3) auto-converge to v3.
///    - True irreconcilable conflicts (different SqlType or TableType) report SchemaConflict,
///      are inspectable via schema_conflicts(), and recoverable via resolve_schema_conflict().
#[tokio::test]
async fn t_sql_evo_02_catalog_crdt_auto_merge_and_conflict_recovery() {
    let profiles = vec![clean_env(); 2];
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0xE002), &profiles, fast_sim_config());
    let eng_a = SlfdbSqlEngine::with_sync_engine(cluster.node(0).engine.clone());
    let eng_b = SlfdbSqlEngine::with_sync_engine(cluster.node(1).engine.clone());

    // Base table shared across A & B
    eng_a
        .execute("CREATE TABLE profiles (id BIGINT PRIMARY KEY, name TEXT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    eng_a
        .execute("INSERT INTO profiles (id, name) VALUES (1, 'Alice')")
        .await
        .unwrap();
    eng_a
        .execute("CREATE TABLE metrics (id BIGINT PRIMARY KEY, v BIGINT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    cluster.heal_and_converge(10).await.unwrap();

    let p0 = cluster.node(0).peer.clone();
    let p1 = cluster.node(1).peer.clone();
    cluster.net.partition(&[p0.clone()], &[p1.clone()]);

    // Case A: Partitioned concurrent ADD COLUMN a (Node A) and ADD COLUMN b (Node B)
    eng_a
        .execute("ALTER TABLE profiles ADD COLUMN col_a TEXT DEFAULT 'da'")
        .await
        .unwrap();
    eng_b
        .execute("ALTER TABLE profiles ADD COLUMN col_b BIGINT DEFAULT 42")
        .await
        .unwrap();
    // Both nodes also concurrently add the exact same column 'shared_tag'
    eng_a
        .execute("ALTER TABLE profiles ADD COLUMN shared_tag TEXT")
        .await
        .unwrap();
    eng_b
        .execute("ALTER TABLE profiles ADD COLUMN shared_tag TEXT")
        .await
        .unwrap();

    // Write to the newly added columns while still partitioned!
    eng_a
        .execute("UPDATE profiles SET col_a = 'from_a', shared_tag = 'tag_a' WHERE id = 1")
        .await
        .unwrap();
    eng_b
        .execute("UPDATE profiles SET col_b = 99 WHERE id = 1")
        .await
        .unwrap();

    // Case B: Subset/superset concurrent upgrades (Node A at v2, Node B at v2 + v3)
    eng_a
        .execute("ALTER TABLE metrics ADD COLUMN tag TEXT DEFAULT 'base'")
        .await
        .unwrap();
    eng_b
        .execute("ALTER TABLE metrics ADD COLUMN tag TEXT DEFAULT 'base'")
        .await
        .unwrap();
    eng_b
        .execute("ALTER TABLE metrics ADD COLUMN score DOUBLE DEFAULT 1.5")
        .await
        .unwrap();

    // Case C: Irreconcilable conflict — same column name with conflicting SqlType
    eng_a
        .execute("CREATE TABLE bad_type (id BIGINT PRIMARY KEY, payload TEXT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    eng_b
        .execute("CREATE TABLE bad_type (id BIGINT PRIMARY KEY, payload BIGINT) WITH (type = 'CRDT')")
        .await
        .unwrap();

    // Case D: Irreconcilable conflict — different TableType
    eng_a
        .execute("CREATE TABLE bad_tt (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    eng_b
        .execute("CREATE TABLE bad_tt (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'SYNC')")
        .await
        .unwrap();

    // Heal & converge!
    cluster.heal_and_converge(10).await.unwrap();

    // Verify Case A: profiles converged automatically with BOTH col_a, col_b, and shared_tag!
    let ra = eng_a
        .execute("SELECT id, name, col_a, col_b, shared_tag FROM profiles WHERE id = 1")
        .await
        .unwrap()
        .rows()
        .unwrap();
    let rb = eng_b
        .execute("SELECT id, name, col_a, col_b, shared_tag FROM profiles WHERE id = 1")
        .await
        .unwrap()
        .rows()
        .unwrap();
    assert_eq!(
        ra,
        vec![vec![
            SqlValue::Int64(1),
            SqlValue::Text("Alice".into()),
            SqlValue::Text("from_a".into()),
            SqlValue::Int64(99),
            SqlValue::Text("tag_a".into()),
        ]]
    );
    assert_eq!(rb, ra);

    // Verify deterministic column ordering across both nodes even with SELECT *
    let star_a = eng_a.execute("SELECT * FROM profiles WHERE id = 1").await.unwrap();
    let star_b = eng_b.execute("SELECT * FROM profiles WHERE id = 1").await.unwrap();
    assert_eq!(star_a.schema, star_b.schema, "merged column order must be deterministic across nodes");

    // Verify Case B: subset/superset converged to v3 without conflict
    eng_a
        .execute("INSERT INTO metrics (id, v, tag, score) VALUES (1, 10, 'prod', 9.25)")
        .await
        .unwrap();
    cluster.heal_and_converge(10).await.unwrap();
    let mb = eng_b
        .execute("SELECT id, v, tag, score FROM metrics WHERE id = 1")
        .await
        .unwrap()
        .rows()
        .unwrap();
    assert_eq!(
        mb,
        vec![vec![
            SqlValue::Int64(1),
            SqlValue::Int64(10),
            SqlValue::Text("prod".into()),
            SqlValue::Float64(9.25),
        ]]
    );

    // Verify Cases C & D: true incompatible conflicts surface as SchemaConflict
    assert!(matches!(
        eng_a.execute("SELECT * FROM bad_type").await,
        Err(SqlError::SchemaConflict(_))
    ));
    assert!(matches!(
        eng_a.execute("SELECT * FROM bad_tt").await,
        Err(SqlError::SchemaConflict(_))
    ));

    // Inspect conflicts via schema_conflicts()
    let conflicts = eng_a.schema_conflicts().unwrap();
    assert!(conflicts.contains_key("bad_type"));
    assert!(conflicts.contains_key("bad_tt"));
    assert!(!conflicts.contains_key("profiles"));
    assert!(!conflicts.contains_key("metrics"));

    let bad_type_info = conflicts.get("bad_type").unwrap();
    assert_eq!(bad_type_info.variants.len(), 2);

    // Pick the TEXT variant and resolve bad_type conflict on Node A
    let chosen_text = bad_type_info
        .variants
        .iter()
        .find(|s| s.column_by_name("payload").unwrap().sql_type == SqlType::Text)
        .unwrap()
        .clone();
    eng_a
        .resolve_schema_conflict("bad_type", chosen_text)
        .await
        .unwrap();

    // Sync resolution to Node B and confirm both nodes recover cleanly
    cluster.heal_and_converge(10).await.unwrap();
    assert!(!eng_a.schema_conflicts().unwrap().contains_key("bad_type"));
    assert!(!eng_b.schema_conflicts().unwrap().contains_key("bad_type"));

    eng_a
        .execute("INSERT INTO bad_type (id, payload) VALUES (1, 'recovered')")
        .await
        .unwrap();
    cluster.heal_and_converge(10).await.unwrap();
    assert_eq!(
        eng_b
            .execute("SELECT payload FROM bad_type WHERE id = 1")
            .await
            .unwrap()
            .rows()
            .unwrap(),
        vec![vec![SqlValue::Text("recovered".into())]]
    );

    // Verify commutativity of merge_table_schemas directly on reversed sibling order
    let cat_profiles = CatalogSnapshot::load(&eng_a.store().begin_read().unwrap())
        .unwrap()
        .get_table("profiles")
        .unwrap()
        .clone();
    let v1 = cat_profiles.clone();
    let mut v2 = cat_profiles.clone();
    v2.schema_version += 1;
    let m12 = merge_table_schemas(&[v1.clone(), v2.clone()]).unwrap();
    let m21 = merge_table_schemas(&[v2, v1]).unwrap();
    assert_eq!(m12, m21);
}

/// 3. Mixed-version rolling-upgrade UPDATE on SYNC, LOCL, and MEMO tables preserves
///    unknown future ColumnId values without silent data loss, and validates decoded
///    SqlValue types against column SqlType (returning SqlError::SqlCodec on mismatch).
#[tokio::test]
async fn t_sql_evo_03_unknown_column_preservation_and_type_validation() {
    for (tbl_name, tbl_type_str, tbl_type) in [
        ("t_sync", "SYNC", TableType::Sync),
        ("t_locl", "LOCL", TableType::Locl),
        ("t_memo", "MEMO", TableType::Memo),
    ] {
        let (store, engine) = make_engine();
        engine
            .execute(&format!(
                "CREATE TABLE {tbl_name} (id BIGINT PRIMARY KEY, name TEXT) WITH (type = '{tbl_type_str}')"
            ))
            .await
            .unwrap();
        engine
            .execute(&format!("INSERT INTO {tbl_name} (id, name) VALUES (1, 'Alice')"))
            .await
            .unwrap();

        let schema_v1 = CatalogSnapshot::load(&store.begin_read().unwrap())
            .unwrap()
            .get_table(tbl_name)
            .unwrap()
            .clone();
        let name_cid = schema_v1.column_by_name("name").unwrap().cid;
        let future_bio_cid = derive_column_id(schema_v1.tid, "bio", 0);
        let pk_ord = encode_composite_ord(&[SqlValue::Int64(1)]);
        let row_key = encode_row_key(tbl_type, schema_v1.tid, &pk_ord).unwrap();

        // Simulate a newer-schema node having written a packed row containing (name, bio)
        let packed_v2 = encode_row_payload(&[
            (name_cid, SqlValue::Text("Alice".into())),
            (future_bio_cid, SqlValue::Text("future_bio_value".into())),
        ])
        .unwrap();
        match tbl_type {
            TableType::Sync => {
                let coord = LocalSyncCoordinator::new(store.clone());
                let pref = slfdb_sql::codec::sync_row_lock_prefix(schema_v1.tid, &pk_ord).unwrap();
                let lease = coord
                    .acquire_lock(pref.clone(), std::time::Duration::from_secs(5))
                    .await
                    .unwrap();
                let mut ptxn = store
                    .begin_pessimistic(
                        lease.proposal.lock_id,
                        pref,
                        lease.proposal.fencing_token,
                    )
                    .unwrap();
                ptxn.set(row_key.clone(), packed_v2).unwrap();
                coord.commit_pessimistic(lease, ptxn).await.unwrap();
            }
            TableType::Locl => {
                let mut opt = store.begin_optimistic();
                opt.put_local(row_key.clone(), packed_v2).unwrap();
                opt.commit().await.unwrap();
            }
            TableType::Memo => {
                let mut opt = store.begin_optimistic();
                opt.put_memo(row_key.clone(), packed_v2).unwrap();
                opt.commit().await.unwrap();
            }
            _ => unreachable!(),
        }

        // Reopen engine handle so LocalSyncCoordinator refreshes max_fencing_token from store
        let engine = SlfdbSqlEngine::new(store.clone());

        // Older-schema node executes two chained UPDATEs inside an explicit transaction (RYOW)
        // touching ONLY 'name' (still doesn't know about 'bio')
        let mut sess = engine.session();
        sess.execute("BEGIN").await.unwrap();
        sess.execute(&format!(
            "UPDATE {tbl_name} SET name = 'Alice_mid' WHERE id = 1"
        ))
        .await
        .unwrap();
        sess.execute(&format!(
            "UPDATE {tbl_name} SET name = 'Alice_updated' WHERE id = 1"
        ))
        .await
        .unwrap();
        sess.execute("COMMIT").await.unwrap();

        // Also test PK-mutating UPDATE preserving unknown columns!
        engine
            .execute(&format!(
                "UPDATE {tbl_name} SET id = 2, name = 'Alice_moved' WHERE id = 1"
            ))
            .await
            .unwrap();

        // Now upgrade this node's schema to include 'bio' and verify 'future_bio_value' survived!
        engine
            .execute(&format!("ALTER TABLE {tbl_name} ADD COLUMN bio TEXT"))
            .await
            .unwrap();
        let rows = engine
            .execute(&format!("SELECT id, name, bio FROM {tbl_name} ORDER BY id"))
            .await
            .unwrap()
            .rows()
            .unwrap();
        assert_eq!(
            rows,
            vec![vec![
                SqlValue::Int64(2),
                SqlValue::Text("Alice_moved".into()),
                SqlValue::Text("future_bio_value".into()),
            ]],
            "unknown column 'bio' must survive UPDATE on {tbl_type_str}"
        );
    }

    // Type-mismatch validation on read returns SqlError::SqlCodec (never panics or silently nulls)
    let (store, engine) = make_engine();
    engine
        .execute("CREATE TABLE typed_sync (id BIGINT PRIMARY KEY, age BIGINT) WITH (type = 'SYNC')")
        .await
        .unwrap();
    engine
        .execute("CREATE TABLE typed_crdt (id BIGINT PRIMARY KEY, age BIGINT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    engine
        .execute("INSERT INTO typed_sync VALUES (1, 20)")
        .await
        .unwrap();
    engine
        .execute("INSERT INTO typed_crdt VALUES (1, 20)")
        .await
        .unwrap();

    let cat = CatalogSnapshot::load(&store.begin_read().unwrap()).unwrap();
    let sync_schema = cat.get_table("typed_sync").unwrap();
    let crdt_schema = cat.get_table("typed_crdt").unwrap();
    let pk_ord = encode_composite_ord(&[SqlValue::Int64(1)]);

    // Inject wrong-type SqlValue (Text instead of Int64) into SYNC packed row
    let bad_sync_payload = encode_row_payload(&[(
        sync_schema.column_by_name("age").unwrap().cid,
        SqlValue::Text("not_a_number".into()),
    )])
    .unwrap();
    {
        let coord = LocalSyncCoordinator::new(store.clone());
        let pref = slfdb_sql::codec::sync_row_lock_prefix(sync_schema.tid, &pk_ord).unwrap();
        let lease = coord
            .acquire_lock(pref.clone(), std::time::Duration::from_secs(5))
            .await
            .unwrap();
        let mut ptxn = store
            .begin_pessimistic(
                lease.proposal.lock_id,
                pref,
                lease.proposal.fencing_token,
            )
            .unwrap();
        ptxn.set(
            encode_row_key(TableType::Sync, sync_schema.tid, &pk_ord).unwrap(),
            bad_sync_payload,
        )
        .unwrap();
        coord.commit_pessimistic(lease, ptxn).await.unwrap();
    }
    // Inject wrong-type SqlValue (Text instead of Int64) into CRDT column key
    let mut opt = store.begin_optimistic();
    opt.put_crdt_lww(
        encode_crdt_col_key(
            crdt_schema.tid,
            &pk_ord,
            crdt_schema.column_by_name("age").unwrap().cid,
        )
        .unwrap(),
        encode_col_value(&SqlValue::Text("corrupted".into())).unwrap(),
    )
    .unwrap();
    opt.commit().await.unwrap();

    assert!(matches!(
        engine.execute("SELECT age FROM typed_sync").await,
        Err(SqlError::SqlCodec(_))
    ));
    assert!(matches!(
        engine.execute("SELECT age FROM typed_crdt").await,
        Err(SqlError::SqlCodec(_))
    ));
}

/// 4. Safe-by-default destructive DDL guardrails:
///    - Synced tables (SYNC, CRDT, DOCS) block DROP TABLE / DROP COLUMN / RENAME COLUMN / RENAME TO by default.
///    - LOCL and MEMO tables allow destructive DDL by default.
///    - Opt-in via SlfdbSqlEngine::set_allow_destructive_ddl(true) AND session-level PRAGMA allow_destructive_ddl.
#[tokio::test]
async fn t_sql_evo_04_destructive_ddl_guardrails_and_pragma_opt_in() {
    let (_store, engine) = make_engine();

    engine
        .execute("CREATE TABLE s_tbl (id BIGINT PRIMARY KEY, a TEXT, b TEXT) WITH (type = 'SYNC')")
        .await
        .unwrap();
    engine
        .execute("CREATE TABLE c_tbl (id BIGINT PRIMARY KEY, a TEXT, b TEXT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    engine
        .execute("CREATE TABLE d_tbl (id TEXT PRIMARY KEY, doc JSON) WITH (type = 'DOCS')")
        .await
        .unwrap();
    engine
        .execute("CREATE TABLE l_tbl (id BIGINT PRIMARY KEY, a TEXT, b TEXT) WITH (type = 'LOCL')")
        .await
        .unwrap();
    engine
        .execute("CREATE TABLE m_tbl (id BIGINT PRIMARY KEY, a TEXT, b TEXT) WITH (type = 'MEMO')")
        .await
        .unwrap();

    // Synced tables reject all 4 destructive DDL operations by default
    for stmt in [
        "ALTER TABLE s_tbl DROP COLUMN b",
        "ALTER TABLE s_tbl RENAME COLUMN a TO a2",
        "ALTER TABLE s_tbl RENAME TO s_tbl2",
        "DROP TABLE s_tbl",
        "ALTER TABLE c_tbl DROP COLUMN b",
        "ALTER TABLE c_tbl RENAME COLUMN a TO a2",
        "ALTER TABLE c_tbl RENAME TO c_tbl2",
        "DROP TABLE c_tbl",
        "ALTER TABLE d_tbl RENAME COLUMN doc TO content",
        "ALTER TABLE d_tbl RENAME TO d_tbl2",
        "DROP TABLE d_tbl",
    ] {
        assert!(
            matches!(engine.execute(stmt).await, Err(SqlError::DestructiveDdlBlocked { .. })),
            "expected DestructiveDdlBlocked for: {stmt}"
        );
    }

    // LOCL and MEMO allow all destructive DDL by default without opt-in
    for prefix in ["l_tbl", "m_tbl"] {
        engine
            .execute(&format!("ALTER TABLE {prefix} DROP COLUMN b"))
            .await
            .unwrap();
        engine
            .execute(&format!("ALTER TABLE {prefix} RENAME COLUMN a TO a2"))
            .await
            .unwrap();
        engine
            .execute(&format!("ALTER TABLE {prefix} RENAME TO {prefix}_renamed"))
            .await
            .unwrap();
        engine
            .execute(&format!("DROP TABLE {prefix}_renamed"))
            .await
            .unwrap();
    }

    // Session-level PRAGMA allow_destructive_ddl = true / ON / false / OFF
    let mut sess = engine.session();
    sess.execute("PRAGMA allow_destructive_ddl = true").await.unwrap();
    sess.execute("ALTER TABLE c_tbl DROP COLUMN b").await.unwrap();
    sess.execute("ALTER TABLE c_tbl RENAME COLUMN a TO a2").await.unwrap();
    sess.execute("ALTER TABLE c_tbl RENAME TO c_tbl2").await.unwrap();
    sess.execute("DROP TABLE c_tbl2").await.unwrap();

    // Turning PRAGMA OFF blocks again in the same session
    sess.execute("PRAGMA allow_destructive_ddl = OFF").await.unwrap();
    assert!(matches!(
        sess.execute("DROP TABLE s_tbl").await,
        Err(SqlError::DestructiveDdlBlocked { .. })
    ));

    // Multi-statement PRAGMA + destructive DDL in one execute call
    sess.execute("PRAGMA allow_destructive_ddl = ON; DROP TABLE d_tbl;")
        .await
        .unwrap();

    // Another session still sees engine default (false)
    assert!(matches!(
        engine.execute("DROP TABLE s_tbl").await,
        Err(SqlError::DestructiveDdlBlocked { .. })
    ));

    // Engine-level opt-in allows it across sessions
    engine.set_allow_destructive_ddl(true);
    engine.execute("DROP TABLE s_tbl").await.unwrap();
}

/// 5. min_reader_version > CURRENT_SQL_READER_VERSION returns SqlError::SchemaVersionTooNew
///    on reads, writes, and DDL instead of misinterpreting the table.
#[tokio::test]
async fn t_sql_evo_05_min_reader_version_gate() {
    let (store, engine) = make_engine();

    engine
        .execute("CREATE TABLE future_tbl (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    engine
        .execute("INSERT INTO future_tbl VALUES (1, 'hello')")
        .await
        .unwrap();

    // Simulate a future engine writing a TableSchema with min_reader_version = CURRENT + 1
    let mut schema = CatalogSnapshot::load(&store.begin_read().unwrap())
        .unwrap()
        .get_table("future_tbl")
        .unwrap()
        .clone();
    assert_eq!(schema.min_reader_version, CURRENT_SQL_READER_VERSION);
    schema.min_reader_version = CURRENT_SQL_READER_VERSION + 1;
    schema.schema_version += 1;
    persist_table_schema(&store, &schema).await.unwrap();

    let expected_req = CURRENT_SQL_READER_VERSION + 1;
    for stmt in [
        "SELECT * FROM future_tbl",
        "INSERT INTO future_tbl VALUES (2, 'world')",
        "UPDATE future_tbl SET v = 'x' WHERE id = 1",
        "DELETE FROM future_tbl WHERE id = 1",
        "ALTER TABLE future_tbl ADD COLUMN extra TEXT",
        "DROP TABLE future_tbl",
    ] {
        let err = engine.execute(stmt).await.unwrap_err();
        assert!(
            matches!(
                err,
                SqlError::SchemaVersionTooNew {
                    ref table,
                    required,
                    current,
                } if table == "future_tbl"
                    && required == expected_req
                    && current == CURRENT_SQL_READER_VERSION
            ),
            "expected SchemaVersionTooNew for '{stmt}', got: {err:?}"
        );
    }

    // Also verify the raw MV-Register catalog key exists at the expected prefix
    let key = catalog_key(schema.table_type, schema.tid);
    let rec = store.begin_read().unwrap().get(&key).unwrap().unwrap();
    assert!(!matches!(
        rec.value,
        slfdb_core::RecordValue::Scalar(ValueOrTombstone::Tombstone)
    ));
}
