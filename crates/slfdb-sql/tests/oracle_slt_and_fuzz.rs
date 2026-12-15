#[path = "../../slfdb-sync/tests/sim/mod.rs"]
mod sim;

use std::path::Path;
use std::sync::Arc;

use sim::{Seed, SimPeer, SimRng, TestPeerU64};
use slfdb_core::{HlcClock, SystemTimeSource};
use slfdb_sql::{SlfdbSession, SlfdbSqlEngine, SqlError, SqlValue, TableType};
use slfdb_store::KvStore;

fn make_engine() -> SlfdbSqlEngine<TestPeerU64> {
    let clock = Arc::new(HlcClock::new(
        TestPeerU64::from_index(1),
        Arc::new(SystemTimeSource),
    ));
    let store = KvStore::open_in_memory(clock).unwrap();
    SlfdbSqlEngine::new(store)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum OracleVal {
    Null,
    Int(i64),
    Text(String),
}

fn sql_val_to_oracle(v: &SqlValue) -> OracleVal {
    match v {
        SqlValue::Null => OracleVal::Null,
        SqlValue::Int8(x) => OracleVal::Int(*x as i64),
        SqlValue::Int16(x) => OracleVal::Int(*x as i64),
        SqlValue::Int32(x) => OracleVal::Int(*x as i64),
        SqlValue::Int64(x) => OracleVal::Int(*x),
        SqlValue::UInt64(x) => OracleVal::Int(*x as i64),
        SqlValue::Bool(b) => OracleVal::Int(if *b { 1 } else { 0 }),
        SqlValue::Text(s) | SqlValue::Json(s) => OracleVal::Text(s.clone()),
        other => OracleVal::Text(format!("{other:?}")),
    }
}

fn sqlite_query(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<OracleVal>>, String> {
    let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
    let col_count = stmt.column_count();
    let rows = stmt
        .query_map([], |row| {
            let mut out = Vec::with_capacity(col_count);
            for i in 0..col_count {
                let val = match row.get_ref_unwrap(i) {
                    rusqlite::types::ValueRef::Null => OracleVal::Null,
                    rusqlite::types::ValueRef::Integer(v) => OracleVal::Int(v),
                    rusqlite::types::ValueRef::Real(f) => OracleVal::Int(f as i64),
                    rusqlite::types::ValueRef::Text(b) => {
                        OracleVal::Text(String::from_utf8_lossy(b).into_owned())
                    }
                    rusqlite::types::ValueRef::Blob(b) => OracleVal::Text(format!("{b:?}")),
                };
                out.push(val);
            }
            Ok(out)
        })
        .map_err(|e| e.to_string())?;
    let mut res = Vec::new();
    for r in rows {
        res.push(r.map_err(|e| e.to_string())?);
    }
    Ok(res)
}

async fn run_differential_for_table_type(table_type: TableType, seed: Seed, rounds: usize) -> Vec<Vec<OracleVal>> {
    let engine = make_engine();
    let mut slf_sess = engine.session();
    let sqlite = rusqlite::Connection::open_in_memory().unwrap();

    let is_docs = table_type == TableType::Docs;
    if is_docs {
        let slf_ddl = format!("CREATE TABLE t (id BIGINT PRIMARY KEY, doc JSON) WITH (type = '{}')", table_type.as_str());
        let lit_ddl = "CREATE TABLE t (id INTEGER PRIMARY KEY, doc TEXT)";
        slf_sess.execute(&slf_ddl).await.unwrap();
        sqlite.execute(lit_ddl, []).unwrap();
    } else {
        let slf_ddl = format!(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT, tag TEXT) WITH (type = '{}')",
            table_type.as_str()
        );
        let lit_ddl = "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, tag TEXT)";
        slf_sess.execute(&slf_ddl).await.unwrap();
        sqlite.execute(lit_ddl, []).unwrap();
    }

    let mut rng = seed.stream(&format!("diff_{}", table_type.as_str()));
    let mut in_txn = false;
    let tags = ["a", "b", "c", "", "x"];

    for _ in 0..rounds {
        let op = rng.gen_range_u64(0, 99);
        let id = rng.gen_range_u64(1, 20) as i64;
        let v = rng.gen_range_u64(0, 100) as i64 - 20;
        let tag = tags[rng.gen_range_u64(0, (tags.len() - 1) as u64) as usize];

        if op < 10 && !in_txn {
            slf_sess.execute("BEGIN").await.unwrap();
            sqlite.execute("BEGIN", []).unwrap();
            in_txn = true;
        } else if op < 16 && in_txn {
            slf_sess.execute("COMMIT").await.unwrap();
            sqlite.execute("COMMIT", []).unwrap();
            in_txn = false;
        } else if op < 22 && in_txn {
            slf_sess.execute("ROLLBACK").await.unwrap();
            sqlite.execute("ROLLBACK", []).unwrap();
            in_txn = false;
        } else if op < 55 {
            let sql = if is_docs {
                format!(r#"INSERT INTO t VALUES ({id}, '{{"n":{v},"tag":"{tag}"}}')"#)
            } else if op % 7 == 0 {
                format!("INSERT INTO t VALUES ({id}, NULL, NULL)")
            } else {
                format!("INSERT INTO t VALUES ({id}, {v}, '{tag}')")
            };
            let r_slf = slf_sess.execute(&sql).await.is_ok();
            let r_lit = sqlite.execute(&sql, []).is_ok();
            assert_eq!(r_slf, r_lit, "INSERT ok/err mismatch on {table_type} sql={sql}");
        } else if op < 75 {
            let sql = if is_docs {
                format!(r#"UPDATE t SET doc = '{{"n":{v},"tag":"{tag}"}}' WHERE id = {id}"#)
            } else if op % 5 == 0 {
                format!("UPDATE t SET v = v + 1 WHERE id = {id}")
            } else {
                format!("UPDATE t SET v = {v}, tag = '{tag}' WHERE id = {id}")
            };
            let r_slf = slf_sess.execute(&sql).await.is_ok();
            let r_lit = sqlite.execute(&sql, []).is_ok();
            assert_eq!(r_slf, r_lit, "UPDATE ok/err mismatch on {table_type} sql={sql}");
        } else if op < 88 {
            let sql = format!("DELETE FROM t WHERE id = {id}");
            let r_slf = slf_sess.execute(&sql).await.is_ok();
            let r_lit = sqlite.execute(&sql, []).is_ok();
            assert_eq!(r_slf, r_lit, "DELETE ok/err mismatch on {table_type} sql={sql}");
        } else {
            let q = if is_docs {
                "SELECT id, doc FROM t ORDER BY id"
            } else {
                match op % 3 {
                    0 => "SELECT id, v, tag FROM t ORDER BY id",
                    1 => "SELECT COUNT(*), COUNT(v), SUM(v) FROM t",
                    _ => "SELECT tag, COUNT(*) FROM t GROUP BY tag ORDER BY tag NULLS FIRST",
                }
            };
            let slf_rows: Vec<Vec<OracleVal>> = slf_sess
                .execute(q)
                .await
                .unwrap()
                .rows()
                .unwrap()
                .iter()
                .map(|r| r.iter().map(sql_val_to_oracle).collect())
                .collect();
            let lit_rows = sqlite_query(&sqlite, q).unwrap();
            assert_eq!(slf_rows, lit_rows, "SELECT mismatch on {table_type} q={q}");
        }
    }

    if in_txn {
        slf_sess.execute("COMMIT").await.unwrap();
        sqlite.execute("COMMIT", []).unwrap();
    }

    let final_q = if is_docs {
        "SELECT id, doc FROM t ORDER BY id"
    } else {
        "SELECT id, v, tag FROM t ORDER BY id"
    };
    let slf_final: Vec<Vec<OracleVal>> = slf_sess
        .execute(final_q)
        .await
        .unwrap()
        .rows()
        .unwrap()
        .iter()
        .map(|r| r.iter().map(sql_val_to_oracle).collect())
        .collect();
    let lit_final = sqlite_query(&sqlite, final_q).unwrap();
    assert_eq!(slf_final, lit_final, "final state mismatch on {table_type}");
    slf_final
}

#[tokio::test]
async fn t_sql_oracle_sqlite_differential_500_rounds() {
    let seed = Seed::from_env_or(0x517E_D1FF);
    for ty in TableType::ALL {
        let run1 = run_differential_for_table_type(ty, seed, 100).await;
        if ty == TableType::Crdt {
            let run2 = run_differential_for_table_type(ty, seed, 100).await;
            assert_eq!(run1, run2);
        }
    }
}

struct SlfdbSltDb {
    session: SlfdbSession<TestPeerU64>,
}

#[async_trait::async_trait]
impl sqllogictest::AsyncDB for SlfdbSltDb {
    type Error = SqlError;
    type ColumnType = sqllogictest::DefaultColumnType;

    async fn run(&mut self, sql: &str) -> Result<sqllogictest::DBOutput<Self::ColumnType>, Self::Error> {
        let res = self.session.execute(sql).await?;
        if res.schema.fields().is_empty() {
            return Ok(sqllogictest::DBOutput::StatementComplete(res.rows_affected));
        }
        let types: Vec<sqllogictest::DefaultColumnType> = res
            .schema
            .fields()
            .iter()
            .map(|f| match f.data_type() {
                datafusion::arrow::datatypes::DataType::Int8
                | datafusion::arrow::datatypes::DataType::Int16
                | datafusion::arrow::datatypes::DataType::Int32
                | datafusion::arrow::datatypes::DataType::Int64
                | datafusion::arrow::datatypes::DataType::UInt8
                | datafusion::arrow::datatypes::DataType::UInt16
                | datafusion::arrow::datatypes::DataType::UInt32
                | datafusion::arrow::datatypes::DataType::UInt64 => sqllogictest::DefaultColumnType::Integer,
                datafusion::arrow::datatypes::DataType::Float32
                | datafusion::arrow::datatypes::DataType::Float64 => sqllogictest::DefaultColumnType::FloatingPoint,
                _ => sqllogictest::DefaultColumnType::Text,
            })
            .collect();
        let rows: Vec<Vec<String>> = res
            .rows()?
            .into_iter()
            .map(|r| {
                r.into_iter()
                    .map(|v| match v {
                        SqlValue::Null => "NULL".to_string(),
                        SqlValue::Bool(b) => b.to_string(),
                        SqlValue::Int8(x) => x.to_string(),
                        SqlValue::Int16(x) => x.to_string(),
                        SqlValue::Int32(x) => x.to_string(),
                        SqlValue::Int64(x) => x.to_string(),
                        SqlValue::UInt64(x) => x.to_string(),
                        SqlValue::Float32(x) => x.to_string(),
                        SqlValue::Float64(x) => x.to_string(),
                        SqlValue::Text(s) | SqlValue::Json(s) => {
                            if s.is_empty() {
                                "(empty)".to_string()
                            } else {
                                s
                            }
                        }
                        other => format!("{other:?}"),
                    })
                    .collect()
            })
            .collect();
        Ok(sqllogictest::DBOutput::Rows { types, rows })
    }

    async fn shutdown(&mut self) {}
}

#[tokio::test]
async fn t_sql_oracle_sqllogictest_suite() {
    let engine = make_engine();
    let mut runner = sqllogictest::Runner::new(|| async {
        Ok::<_, SqlError>(SlfdbSltDb {
            session: engine.session(),
        })
    });
    let slt_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/slt/core.slt");
    runner.run_file_async(slt_path).await.unwrap();
}

#[tokio::test]
async fn t_sql_oracle_random_txn_interleaving_and_parser_fuzz() {
    let seed = Seed::from_env_or(0xF022);
    let engine = make_engine();
    engine.execute("CREATE TABLE s (id BIGINT PRIMARY KEY, v BIGINT) WITH (type = 'SYNC')").await.unwrap();
    engine.execute("CREATE TABLE c (id BIGINT PRIMARY KEY, v BIGINT) WITH (type = 'CRDT')").await.unwrap();
    engine.execute("CREATE INDEX idx_c_v ON c (v)").await.unwrap();

    let mut sessions: Vec<SlfdbSession<TestPeerU64>> = (0..3).map(|_| engine.session()).collect();
    let mut rng: SimRng = seed.stream("interleave");

    for _ in 0..120 {
        let si = rng.gen_range_u64(0, 2) as usize;
        let action = rng.gen_range_u64(0, 6);
        let id = rng.gen_range_u64(1, 10) as i64;
        let val = rng.gen_range_u64(1, 50) as i64;
        let table = if rng.gen_range_u64(0, 1) == 0 { "s" } else { "c" };
        match action {
            0 => { let _ = sessions[si].execute("BEGIN").await; }
            1 => { let _ = sessions[si].execute(&format!("INSERT INTO {table} VALUES ({id}, {val})")).await; }
            2 => { let _ = sessions[si].execute(&format!("UPDATE {table} SET v = {val} WHERE id = {id}")).await; }
            3 => { let _ = sessions[si].execute(&format!("DELETE FROM {table} WHERE id = {id}")).await; }
            4 => { let _ = sessions[si].execute("COMMIT").await; }
            5 => { let _ = sessions[si].execute("ROLLBACK").await; }
            _ => { let _ = sessions[si].execute(&format!("SELECT * FROM {table} ORDER BY id")).await; }
        }
    }
    for s in &mut sessions {
        let _ = s.execute("ROLLBACK").await;
    }
    assert_eq!(engine.active_local_lock_count(), 0, "no leaked locks after interleaving");

    let mut sp = engine.session();
    sp.set_pushdown_enabled(true);
    let mut sf = engine.session();
    sf.set_pushdown_enabled(false);
    for q in ["SELECT id, v FROM c WHERE v = 10 ORDER BY id", "SELECT id, v FROM s ORDER BY id"] {
        assert_eq!(sp.execute(q).await.unwrap().rows().unwrap(), sf.execute(q).await.unwrap().rows().unwrap());
    }

    // Parser Fuzzing smoke test: 200 malformed/adversarial inputs -> zero panic, zero stack overflow
    let tokens = [
        "SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "TABLE", "WITH", "(", ")", ",", ";",
        "'", "\"", "=", "NULL", "AND", "OR", "NOT", "BEGIN", "COMMIT", "ROLLBACK", "DROP",
        "ALTER", "TRUNCATE", "JSON", "PRIMARY", "KEY", "1", "0", "--", "/*", "*/", "/", "\0",
    ];
    let mut fuzz_rng = seed.stream("parser_fuzz");
    for _ in 0..200 {
        let len = fuzz_rng.gen_range_u64(1, 25) as usize;
        let mut sql = String::new();
        for _ in 0..len {
            let t = tokens[fuzz_rng.gen_range_u64(0, (tokens.len() - 1) as u64) as usize];
            sql.push_str(t);
            sql.push(' ');
        }
        let _ = engine.execute(&sql).await;
    }
}
