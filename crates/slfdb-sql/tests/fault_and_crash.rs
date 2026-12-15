#[path = "../../slfdb-sync/tests/sim/mod.rs"]
mod sim;

use std::path::PathBuf;
use std::sync::Arc;

use sim::{
    DiskProfile, EnvProfile, LinkProfile, NetProfile, Seed, SimCluster, SimPeer, TestPeerU64,
    fast_sim_config,
};
use slfdb_core::{HlcClock, SystemTimeSource};
use slfdb_sql::{SlfdbSqlEngine, SqlValue};
use slfdb_store::KvStore;

#[tokio::test]
async fn t_sql_fault_01_d2_d3_disk_full_rollback_and_expand_recovery() {
    let env = EnvProfile {
        net: NetProfile::N1,
        link: LinkProfile::B1,
        disk: DiskProfile::D1,
    };
    let cluster = SimCluster::<TestPeerU64>::new(Seed(0xFA01), &vec![env; 2], fast_sim_config());

    let eng_a = SlfdbSqlEngine::with_sync_engine(cluster.node(0).engine.clone());
    let eng_b = SlfdbSqlEngine::with_sync_engine(cluster.node(1).engine.clone());

    eng_a.execute("CREATE TABLE items (id BIGINT PRIMARY KEY, tag TEXT, payload TEXT) WITH (type = 'CRDT')").await.unwrap();
    eng_a.execute("CREATE INDEX idx_items_tag ON items (tag)").await.unwrap();
    eng_a.execute("CREATE TABLE docs_t (id TEXT PRIMARY KEY, doc JSON) WITH (type = 'DOCS')").await.unwrap();
    eng_a.execute("CREATE TABLE memo_t (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'MEMO')").await.unwrap();
    eng_a.execute("INSERT INTO items VALUES (1, 't1', 'baseline')").await.unwrap();
    eng_a.execute(r#"INSERT INTO docs_t VALUES ('d1', '{"k":"base"}')"#).await.unwrap();
    cluster.heal_and_converge(10).await.unwrap();

    // Arm D3 (10KB) disk quota on node 0
    cluster.node(0).backend.arm_remaining_quota(10 * 1024);

    // 1. Large bulk INSERT fails with StorageFull and rolls back completely
    let big_val = "X".repeat(4096);
    let mut sess = eng_a.session();
    sess.execute("BEGIN").await.unwrap();
    for i in 10..20 {
        sess.execute(&format!("INSERT INTO items VALUES ({i}, 'bulk', '{big_val}')")).await.unwrap();
    }
    let err1 = sess.execute("COMMIT").await.unwrap_err();
    assert!(err1.is_storage_full(), "expected StorageFull on bulk insert, got {err1:?}");

    // 2. Large DOCS JSON write fails with StorageFull
    let big_json = format!(r#"{{"blob":"{}"}}"#, "Y".repeat(32 * 1024));
    let err2 = eng_a
        .execute_params("INSERT INTO docs_t VALUES ('d_big', $1)", &[SqlValue::Text(big_json)])
        .await
        .unwrap_err();
    assert!(err2.is_storage_full(), "expected StorageFull on DOCS write, got {err2:?}");

    // 3. Baseline data is intact, lock-free SELECT works, and MEMO table still works!
    assert_eq!(
        eng_a.execute("SELECT id, payload FROM items ORDER BY id").await.unwrap().rows().unwrap(),
        vec![vec![SqlValue::Int64(1), SqlValue::Text("baseline".into())]]
    );
    assert_eq!(eng_a.execute("SELECT COUNT(*) FROM docs_t").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(1)]]);
    eng_a.execute("INSERT INTO memo_t VALUES (1, 'memo_alive')").await.unwrap();
    assert_eq!(
        eng_a.execute("SELECT v FROM memo_t WHERE id = 1").await.unwrap().rows().unwrap(),
        vec![vec![SqlValue::Text("memo_alive".into())]]
    );

    // 4. Expand quota (D2 -> unlimited) and recover + converge with node B
    cluster.node(0).backend.expand_quota(Some(10 * 1024 * 1024));
    eng_a.execute("INSERT INTO items VALUES (2, 't2', 'recovered')").await.unwrap();
    eng_a.execute(r#"INSERT INTO docs_t VALUES ('d2', '{"ok":true}')"#).await.unwrap();
    cluster.heal_and_converge(10).await.unwrap();

    assert_eq!(
        eng_b.execute("SELECT id, payload FROM items ORDER BY id").await.unwrap().rows().unwrap(),
        vec![
            vec![SqlValue::Int64(1), SqlValue::Text("baseline".into())],
            vec![SqlValue::Int64(2), SqlValue::Text("recovered".into())],
        ]
    );
    assert_eq!(eng_b.execute("SELECT COUNT(*) FROM docs_t").await.unwrap().rows().unwrap(), vec![vec![SqlValue::Int64(2)]]);
}

#[tokio::test]
async fn t_sql_fault_02_harsh_network_matrix_m03_m04_m07_m09() {
    let seed = Seed::from_env_or(0xFA02);
    let scenarios: &[(&str, usize, EnvProfile)] = &[
        (
            "M03",
            3,
            EnvProfile {
                net: NetProfile::N2,
                link: LinkProfile::B3,
                disk: DiskProfile::D1,
            },
        ),
        (
            "M04",
            3,
            EnvProfile {
                net: NetProfile::N4,
                link: LinkProfile::B4,
                disk: DiskProfile::D1,
            },
        ),
        (
            "M07",
            3,
            EnvProfile {
                net: NetProfile::N3,
                link: LinkProfile::B2,
                disk: DiskProfile::D3,
            },
        ),
        (
            "M09",
            5,
            EnvProfile {
                net: NetProfile::N3,
                link: LinkProfile::B3,
                disk: DiskProfile::D1,
            },
        ),
    ];

    for &(name, n_nodes, env) in scenarios {
        let cluster = SimCluster::<TestPeerU64>::new(seed, &vec![env; n_nodes], fast_sim_config());
        let engines: Vec<_> = (0..n_nodes)
            .map(|i| SlfdbSqlEngine::with_sync_engine(cluster.node(i).engine.clone()))
            .collect();

        // Temporarily ensure disk headroom for initial schema setup under M07
        if env.disk == DiskProfile::D3 {
            for i in 0..n_nodes {
                cluster.node(i).expand_disk_unlimited();
            }
        }

        engines[0].execute("CREATE TABLE tc (id BIGINT PRIMARY KEY, a TEXT, b BIGINT) WITH (type = 'CRDT')").await.unwrap();
        engines[0].execute("CREATE TABLE td (id TEXT PRIMARY KEY, doc JSON) WITH (type = 'DOCS')").await.unwrap();
        engines[0].execute("CREATE TABLE ts (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'SYNC')").await.unwrap();
        engines[0].execute("CREATE TABLE tl (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'LOCL')").await.unwrap();
        engines[0].execute("CREATE TABLE tm (id BIGINT PRIMARY KEY, v TEXT) WITH (type = 'MEMO')").await.unwrap();
        cluster.heal_and_converge(12).await.unwrap();

        // Seed initial rows
        engines[0].execute("INSERT INTO tc VALUES (1, 'init', 0), (2, 'init', 0)").await.unwrap();
        engines[0].execute(r#"INSERT INTO td VALUES ('d1', '{"title":"init","n":0}')"#).await.unwrap();
        engines[0].execute("INSERT INTO ts VALUES (1, 's0')").await.unwrap();
        cluster.heal_and_converge(12).await.unwrap();

        // Inject partition / fault and run mixed 5-table workload across nodes
        let p0 = cluster.node(0).peer.clone();
        let rest: Vec<_> = (1..n_nodes).map(|i| cluster.node(i).peer.clone()).collect();
        cluster.net.partition(&[p0], &rest);
        let _ = engines[0].execute("UPDATE tc SET a = 'from_0' WHERE id = 1").await;
        let _ = engines[1].execute("UPDATE tc SET b = 42 WHERE id = 1").await;
        let _ = engines[0].execute(r#"UPDATE td SET doc = '{"title":"from_0","n":0}' WHERE id = 'd1'"#).await;
        let _ = engines[1].execute(r#"UPDATE td SET doc = '{"title":"init","n":7}' WHERE id = 'd1'"#).await;
        let _ = engines[0].execute("INSERT INTO tl VALUES (1, 'local0')").await;
        let _ = engines[0].execute("INSERT INTO tm VALUES (1, 'memo0')").await;
        let _ = engines[1].execute("UPDATE ts SET v = 'maj_win' WHERE id = 1").await;

        // Recover network & disk and converge
        cluster.heal_and_converge(15).await.unwrap();

        // Verify all nodes have byte-for-byte identical results on all synced tables
        for q in [
            "SELECT id, a, b FROM tc ORDER BY id",
            "SELECT id, doc FROM td ORDER BY id",
            "SELECT id, v FROM ts ORDER BY id",
        ] {
            let base = engines[0].execute(q).await.unwrap().rows().unwrap();
            for (i, eng) in engines.iter().enumerate().skip(1) {
                let got = eng.execute(q).await.unwrap().rows().unwrap();
                assert_eq!(got, base, "scenario {name} node {i} diverged on {q}");
            }
        }
        assert!(cluster.net.stats().leaked_non_synced_keys.is_empty(), "scenario {name} leaked locl/memo");
    }
}

#[tokio::test]
async fn t_sql_fault_03_sigkill_crash_recovery() {
    if let Ok(db_path) = std::env::var("SLFDB_SQL_SIGKILL_CHILD_DB") {
        let clock = Arc::new(HlcClock::new(TestPeerU64::from_index(1), Arc::new(SystemTimeSource)));
        let store = KvStore::open_file(&db_path, clock).unwrap();
        let engine = SlfdbSqlEngine::new(store);
        engine.execute("CREATE TABLE IF NOT EXISTS kv (id BIGINT PRIMARY KEY, tag TEXT) WITH (type = 'LOCL')").await.unwrap();
        engine.execute("CREATE INDEX IF NOT EXISTS idx_kv_tag ON kv (tag)").await.unwrap();

        // Uncommitted transaction must leave 0 traces after SIGKILL
        let mut uncomm = engine.session();
        uncomm.execute("BEGIN").await.unwrap();
        uncomm.execute("INSERT INTO kv VALUES (999999, 'uncommitted')").await.unwrap();

        for i in 1..=200i64 {
            let mut sess = engine.session();
            sess.execute("BEGIN").await.unwrap();
            sess.execute(&format!("INSERT INTO kv VALUES ({i}, 'tag_{}')", i % 5)).await.unwrap();
            sess.execute("COMMIT").await.unwrap();
            println!("COMMITTED:{i}");
            use std::io::Write;
            let _ = std::io::stdout().flush();
        }
        return;
    }

    let tmp_dir = tempfile::tempdir().unwrap();
    let db_path: PathBuf = tmp_dir.path().join("crash.redb");
    let exe = std::env::current_exe().unwrap();

    let mut child = std::process::Command::new(exe)
        .arg("--exact")
        .arg("t_sql_fault_03_sigkill_crash_recovery")
        .arg("--nocapture")
        .env("SLFDB_SQL_SIGKILL_CHILD_DB", &db_path)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    let stdout = child.stdout.take().unwrap();
    let reader = std::io::BufReader::new(stdout);
    let mut confirmed_ids: Vec<i64> = Vec::new();

    use std::io::BufRead;
    for line in reader.lines() {
        let Ok(l) = line else { break };
        if let Some(rest) = l.strip_prefix("COMMITTED:") {
            if let Ok(id) = rest.trim().parse::<i64>() {
                confirmed_ids.push(id);
                if confirmed_ids.len() >= 15 {
                    let _ = child.kill();
                    break;
                }
            }
        }
    }
    let _ = child.wait();
    assert!(confirmed_ids.len() >= 15, "child did not commit enough rows before SIGKILL");

    // Reopen redb after SIGKILL and verify durability + zero uncommitted traces + index consistency
    let clock = Arc::new(HlcClock::new(TestPeerU64::from_index(1), Arc::new(SystemTimeSource)));
    let store = KvStore::open_file(&db_path, clock).unwrap();
    let engine = SlfdbSqlEngine::new(store);
    engine.rebuild_all_indexes().await.unwrap();

    assert_eq!(
        engine.execute("SELECT COUNT(*) FROM kv WHERE id = 999999").await.unwrap().rows().unwrap(),
        vec![vec![SqlValue::Int64(0)]]
    );

    for id in &confirmed_ids {
        let r = engine
            .execute(&format!("SELECT tag FROM kv WHERE id = {id}"))
            .await
            .unwrap()
            .rows()
            .unwrap();
        assert_eq!(r, vec![vec![SqlValue::Text(format!("tag_{}", id % 5))]], "lost committed row {id}");
    }

    let mut s_push = engine.session();
    s_push.set_pushdown_enabled(true);
    let mut s_full = engine.session();
    s_full.set_pushdown_enabled(false);
    for t in 0..5 {
        let q = format!("SELECT id FROM kv WHERE tag = 'tag_{t}' ORDER BY id");
        assert_eq!(s_push.execute(&q).await.unwrap().rows().unwrap(), s_full.execute(&q).await.unwrap().rows().unwrap());
    }
}
