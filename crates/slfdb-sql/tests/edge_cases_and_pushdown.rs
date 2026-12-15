#[path = "../../slfdb-sync/tests/sim/mod.rs"]
mod sim;

use std::sync::Arc;

use sim::{SimPeer, TestPeerU64};
use slfdb_core::{HlcClock, SystemTimeSource};
use slfdb_sql::{SlfdbSqlEngine, SqlError, SqlValue};
use slfdb_store::{DEFAULT_MAX_VALUE_BYTES, KvStore};

fn make_engine() -> SlfdbSqlEngine<TestPeerU64> {
    let clock = Arc::new(HlcClock::new(
        TestPeerU64::from_index(1),
        Arc::new(SystemTimeSource),
    ));
    let store = KvStore::open_in_memory(clock).unwrap();
    SlfdbSqlEngine::new(store)
}

#[tokio::test]
async fn t_sql_edge_5_1_three_valued_logic_and_nulls() {
    let engine = make_engine();
    engine.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT, s TEXT) WITH (type = 'CRDT')").await.unwrap();
    engine.execute("INSERT INTO t VALUES (1, 1, 'a'), (2, NULL, ''), (3, NULL, NULL), (4, 2, 'b')").await.unwrap();

    // NULL comparisons
    assert_eq!(engine.execute("SELECT id FROM t WHERE x = NULL").await.unwrap().row_count(), 0);
    assert_eq!(engine.execute("SELECT id FROM t WHERE x != NULL").await.unwrap().row_count(), 0);
    assert_eq!(engine.execute("SELECT id FROM t WHERE x < 1").await.unwrap().row_count(), 0);
    assert_eq!(engine.execute("SELECT id FROM t WHERE x IS NULL ORDER BY id").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(2)], vec![SqlValue::Int64(3)]]);
    assert_eq!(engine.execute("SELECT id FROM t WHERE x IS NOT NULL ORDER BY id").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(1)], vec![SqlValue::Int64(4)]]);
    assert_eq!(engine.execute("SELECT id FROM t WHERE x IS NOT DISTINCT FROM NULL ORDER BY id").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(2)], vec![SqlValue::Int64(3)]]);
    assert_eq!(engine.execute("SELECT id FROM t WHERE x IS DISTINCT FROM 1 ORDER BY id").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(2)], vec![SqlValue::Int64(3)], vec![SqlValue::Int64(4)]]);

    // IN / NOT IN with NULL
    assert_eq!(engine.execute("SELECT id FROM t WHERE x NOT IN (1, NULL)").await.unwrap().row_count(), 0);
    assert_eq!(engine.execute("SELECT id FROM t WHERE x IN (1, NULL)").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(1)]]);

    // ORDER BY NULLS FIRST / NULLS LAST
    let nf = engine.execute("SELECT id FROM t ORDER BY x ASC NULLS FIRST, id ASC").await.unwrap().rows().unwrap();
    assert_eq!(nf, vec![vec![SqlValue::Int64(2)], vec![SqlValue::Int64(3)], vec![SqlValue::Int64(1)], vec![SqlValue::Int64(4)]]);
    let nl = engine.execute("SELECT id FROM t ORDER BY x ASC NULLS LAST, id ASC").await.unwrap().rows().unwrap();
    assert_eq!(nl, vec![vec![SqlValue::Int64(1)], vec![SqlValue::Int64(4)], vec![SqlValue::Int64(2)], vec![SqlValue::Int64(3)]]);

    // Empty string '' vs NULL
    assert_eq!(engine.execute("SELECT id FROM t WHERE s = ''").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(2)]]);
    assert_eq!(engine.execute("SELECT id FROM t WHERE s IS NULL").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(3)]]);

    // Aggregates on empty table & all-NULL column
    engine.execute("CREATE TABLE empty_t (id BIGINT PRIMARY KEY, v BIGINT) WITH (type = 'LOCL')").await.unwrap();
    let agg_empty = engine.execute("SELECT COUNT(*), SUM(v), AVG(v), MIN(v), MAX(v) FROM empty_t").await.unwrap().rows().unwrap();
    assert_eq!(agg_empty, vec![vec![SqlValue::Int64(0), SqlValue::Null, SqlValue::Null, SqlValue::Null, SqlValue::Null]]);

    engine.execute("INSERT INTO empty_t VALUES (1, NULL), (2, NULL), (3, NULL)").await.unwrap();
    let agg_null = engine.execute("SELECT COUNT(*), COUNT(v) FROM empty_t").await.unwrap().rows().unwrap();
    assert_eq!(agg_null, vec![vec![SqlValue::Int64(3), SqlValue::Int64(0)]]);
}

#[tokio::test]
async fn t_sql_edge_5_2_numeric_casts_and_value_size_limit() {
    let engine = make_engine();
    engine.execute("CREATE TABLE n (id BIGINT PRIMARY KEY, a BIGINT, f DOUBLE) WITH (type = 'LOCL')").await.unwrap();
    engine.execute(&format!("INSERT INTO n VALUES (1, {}, -0.0), (2, {}, 0.0)", i64::MAX, i64::MIN)).await.unwrap();

    // Overflow & division by zero return error without panic
    assert!(engine.execute("SELECT a + 1 FROM n WHERE id = 1").await.is_err());
    assert!(engine.execute("SELECT a - 1 FROM n WHERE id = 2").await.is_err());
    assert!(engine.execute("SELECT a / -1 FROM n WHERE id = 2").await.is_err());
    assert!(engine.execute("SELECT 1 / 0 FROM n WHERE id = 1").await.is_err());

    // -0.0 = +0.0
    let eq0 = engine.execute("SELECT COUNT(*) FROM n WHERE f = 0.0").await.unwrap().rows().unwrap();
    assert_eq!(eq0, vec![vec![SqlValue::Int64(2)]]);

    // CAST vs TRY_CAST
    assert!(engine.execute("SELECT CAST('abc' AS BIGINT)").await.is_err());
    let tc = engine.execute("SELECT TRY_CAST('abc' AS BIGINT)").await.unwrap().rows().unwrap();
    assert_eq!(tc, vec![vec![SqlValue::Null]]);

    // Value size limit (DEFAULT_MAX_VALUE_BYTES = 16 MiB)
    engine.execute("CREATE TABLE big (id BIGINT PRIMARY KEY, payload TEXT) WITH (type = 'LOCL')").await.unwrap();
    let over_limit = "z".repeat(DEFAULT_MAX_VALUE_BYTES + 128);
    let err = engine
        .execute_params("INSERT INTO big VALUES (1, $1)", &[SqlValue::Text(over_limit)])
        .await
        .unwrap_err();
    assert!(err.is_limit_exceeded(), "expected LimitExceeded, got {err:?}");
    assert_eq!(engine.execute("SELECT COUNT(*) FROM big").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(0)]]);
}

#[tokio::test]
async fn t_sql_edge_5_3_pk_constraints_and_halloween_problem() {
    let engine = make_engine();
    engine.execute("CREATE TABLE items (id BIGINT PRIMARY KEY, v BIGINT) WITH (type = 'CRDT')").await.unwrap();
    engine.execute("CREATE INDEX idx_items_v ON items (v)").await.unwrap();
    engine.execute("INSERT INTO items VALUES (1, 10), (2, 20), (3, 30)").await.unwrap();

    // Duplicate PK INSERT rejected
    assert!(matches!(
        engine.execute("INSERT INTO items VALUES (2, 99)").await,
        Err(SqlError::ConstraintViolation(_))
    ));

    // Halloween Problem: UPDATE id = id + 1 must shift (1,2,3) -> (2,3,4) cleanly in one step
    engine.execute("UPDATE items SET id = id + 1").await.unwrap();
    assert_eq!(
        engine.execute("SELECT id, v FROM items ORDER BY id").await.unwrap().rows().unwrap(),
        vec![
            vec![SqlValue::Int64(2), SqlValue::Int64(10)],
            vec![SqlValue::Int64(3), SqlValue::Int64(20)],
            vec![SqlValue::Int64(4), SqlValue::Int64(30)],
        ]
    );
    // Secondary index updated cleanly without dangling old PK
    assert_eq!(
        engine.execute("SELECT id FROM items WHERE v = 10").await.unwrap().rows().unwrap(),
        vec![vec![SqlValue::Int64(2)]]
    );

    // Target PK collision outside migration set rolls back atomically
    assert!(matches!(
        engine.execute("UPDATE items SET id = 4 WHERE id = 2").await,
        Err(SqlError::ConstraintViolation(_))
    ));
    assert_eq!(engine.execute("SELECT COUNT(*) FROM items").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(3)]]);

    // Self-referencing UPDATE and DELETE
    engine.execute("UPDATE items SET v = v + 1 WHERE v >= 0").await.unwrap();
    assert_eq!(
        engine.execute("SELECT id, v FROM items ORDER BY id").await.unwrap().rows().unwrap(),
        vec![
            vec![SqlValue::Int64(2), SqlValue::Int64(11)],
            vec![SqlValue::Int64(3), SqlValue::Int64(21)],
            vec![SqlValue::Int64(4), SqlValue::Int64(31)],
        ]
    );
    engine.execute("DELETE FROM items WHERE id IN (SELECT id FROM items WHERE v > 15)").await.unwrap();
    assert_eq!(
        engine.execute("SELECT id, v FROM items ORDER BY id").await.unwrap().rows().unwrap(),
        vec![vec![SqlValue::Int64(2), SqlValue::Int64(11)]]
    );
}

#[tokio::test]
async fn t_sql_edge_5_4_pushdown_equivalence_and_complex_sql() {
    let engine = make_engine();
    engine.execute("CREATE TABLE t (pk BIGINT PRIMARY KEY, grp TEXT, val BIGINT) WITH (type = 'CRDT')").await.unwrap();
    engine.execute("CREATE INDEX idx_t_grp ON t (grp)").await.unwrap();
    engine.execute("CREATE TABLE cp (pk1 TEXT, pk2 BIGINT, v TEXT, PRIMARY KEY (pk1, pk2)) WITH (type = 'LOCL')").await.unwrap();
    engine.execute("CREATE TABLE d (id BIGINT PRIMARY KEY, doc JSON) WITH (type = 'DOCS')").await.unwrap();

    for i in 1..=25i64 {
        let grp = if i % 3 == 0 { "c" } else if i % 2 == 0 { "b" } else { "a" };
        engine.execute(&format!("INSERT INTO t VALUES ({i}, '{grp}', {})", i * 10)).await.unwrap();
        engine.execute(&format!("INSERT INTO cp VALUES ('{grp}', {i}, 'v{i}')")).await.unwrap();
        engine.execute(&format!(r#"INSERT INTO d VALUES ({i}, '{{"n":{i}}}')"#)).await.unwrap();
    }
    engine.execute("INSERT INTO t VALUES (100, NULL, NULL)").await.unwrap();

    let queries = [
        "SELECT * FROM t WHERE pk = 5 ORDER BY pk",
        "SELECT * FROM t WHERE pk > 10 AND pk <= 20 ORDER BY pk",
        "SELECT * FROM t WHERE pk BETWEEN 1 AND 10 ORDER BY pk",
        "SELECT * FROM t WHERE pk IN (1, 3, 5, 100) ORDER BY pk",
        "SELECT * FROM t WHERE pk = 1 OR pk = 2 ORDER BY pk",
        "SELECT * FROM t WHERE NOT (pk = 5) ORDER BY pk",
        "SELECT * FROM t WHERE grp = 'b' ORDER BY pk",
        "SELECT * FROM cp WHERE pk1 = 'a' AND pk2 > 3 ORDER BY pk1, pk2",
        "SELECT * FROM cp WHERE pk2 = 3 ORDER BY pk1, pk2",
        "SELECT COUNT(*) FROM t",
        "SELECT val FROM t WHERE pk = 100",
        "SELECT id FROM d WHERE id <= 5 ORDER BY id",
        "SELECT a.pk, b.v FROM t a INNER JOIN cp b ON a.pk = b.pk2 WHERE a.pk <= 5 ORDER BY a.pk",
        "SELECT a.pk, b.v FROM t a LEFT JOIN cp b ON a.pk = b.pk2 AND b.pk2 <= 3 WHERE a.pk <= 5 ORDER BY a.pk",
        "SELECT a.pk FROM t a WHERE EXISTS (SELECT 1 FROM cp b WHERE b.pk2 = a.pk AND b.pk1 = 'a') ORDER BY a.pk",
        "WITH high AS (SELECT pk, grp, val FROM t WHERE val >= 200) SELECT grp, COUNT(*), SUM(val) FROM high GROUP BY grp HAVING COUNT(*) >= 1 ORDER BY grp",
        "SELECT pk, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY pk) AS rn FROM t WHERE pk <= 10 ORDER BY grp, pk",
        "SELECT pk FROM t WHERE pk <= 3 UNION ALL SELECT pk FROM t WHERE pk BETWEEN 2 AND 4 ORDER BY pk",
        "SELECT pk FROM t WHERE pk <= 5 EXCEPT SELECT pk FROM t WHERE pk <= 3 ORDER BY pk",
        "SELECT pk FROM t WHERE pk <= 5 INTERSECT SELECT pk FROM t WHERE pk >= 3 ORDER BY pk",
        "SELECT pk FROM t ORDER BY pk LIMIT 0",
        "SELECT pk FROM t ORDER BY pk LIMIT 5 OFFSET 999",
    ];

    let mut sess_push = engine.session();
    sess_push.set_pushdown_enabled(true);
    let mut sess_full = engine.session();
    sess_full.set_pushdown_enabled(false);

    for q in queries {
        let r_push = sess_push.execute(q).await.unwrap().rows().unwrap();
        let r_full = sess_full.execute(q).await.unwrap().rows().unwrap();
        assert_eq!(r_push, r_full, "pushdown mismatch on query: {q}");
    }

    // Quoted reserved identifiers, comments, parameter binding SQLi protection, recursion limit
    engine.execute(r#"CREATE TABLE "select" ("type" BIGINT PRIMARY KEY, "a/b:c" TEXT) WITH (type = 'LOCL')"#).await.unwrap();
    engine
        .execute_params(
            r#"/* comment */ INSERT INTO "select" ("type", "a/b:c") VALUES ($1, $2) -- trailing"#,
            &[SqlValue::Int64(1), SqlValue::Text("'; DROP TABLE t; --".into())],
        )
        .await
        .unwrap();
    let qres = engine
        .execute(r#"SELECT "a/b:c" FROM "select" WHERE "type" = 1"#)
        .await
        .unwrap()
        .rows()
        .unwrap();
    assert_eq!(qres, vec![vec![SqlValue::Text("'; DROP TABLE t; --".into())]]);
    assert_eq!(engine.execute("SELECT COUNT(*) FROM t").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(26)]]);

    // Deeply nested expression rejected without stack overflow
    let deep = format!("SELECT {}1{}", "(".repeat(200), ")".repeat(200));
    assert!(matches!(engine.execute(&deep).await, Err(SqlError::SqlParse(_))));
}
