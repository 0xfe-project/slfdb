#[path = "../../slfdb-sync/tests/sim/mod.rs"]
mod sim;

use std::sync::Arc;

use proptest::prelude::*;
use serde_json::json;
use sim::{SimPeer, TestPeerBytes, TestPeerU64, TestPeerVar};
use slfdb_core::{HlcClock, KeyPrefix, PeerId, SystemTimeSource};
use slfdb_sql::codec::{
    DOCS_ROOT_KEY, ROW_PRESENCE_CID, SqlType, SqlValue, TableType, decode_composite_ord,
    decode_scalar_ord, diff_json_to_yjs_update, encode_composite_ord, encode_crdt_col_key,
    encode_crdt_presence_key, encode_row_key, encode_scalar_ord, format_cid, format_tid,
    json_to_new_yjs_doc, parse_crdt_key, parse_row_key_pk_ord, yjs_doc_to_json,
};
use slfdb_sql::{SlfdbSqlEngine, SqlError};
use slfdb_store::{DEFAULT_MAX_KEY_BYTES, KvStore};

async fn run_generic_peer_smoke<P: PeerId>(peer: P) {
    let clock = Arc::new(HlcClock::new(peer, Arc::new(SystemTimeSource)));
    let store = KvStore::open_in_memory(clock).unwrap();
    let engine = SlfdbSqlEngine::new(store);
    let mut sess = engine.session();
    sess.execute("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    sess.execute("INSERT INTO items (id, name) VALUES (1, 'alpha'), (2, 'beta')")
        .await
        .unwrap();
    let res = sess
        .execute("SELECT id, name FROM items ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        res.rows().unwrap(),
        vec![
            vec![SqlValue::Int64(1), SqlValue::Text("alpha".into())],
            vec![SqlValue::Int64(2), SqlValue::Text("beta".into())],
        ]
    );
}

#[tokio::test]
async fn t_sql_arch_generic_peer_ids() {
    run_generic_peer_smoke(TestPeerU64::from_index(1)).await;
    run_generic_peer_smoke(TestPeerBytes::from_index(2)).await;
    run_generic_peer_smoke(TestPeerVar::from_index(3)).await;
}

#[test]
fn t_sql_key_01_fixed_width_ids_no_prefix_collision() {
    let t1 = format_tid(1);
    let t16 = format_tid(16);
    assert_eq!(t1, "00000001");
    assert_eq!(t16, "00000010");
    assert!(!t16.starts_with(&t1));
    assert!(!t1.starts_with(&t16));

    let c0 = format_cid(0);
    let c1 = format_cid(1);
    let c16 = format_cid(16);
    assert_eq!(c0, "00000000");
    assert_eq!(c1, "00000001");
    assert_eq!(c16, "00000010");

    let k1 = encode_row_key(TableType::Sync, 1, "abc").unwrap();
    let k16 = encode_row_key(TableType::Sync, 16, "abc").unwrap();
    assert_eq!(k1.as_str(), "sync:t/00000001/r/abc");
    assert_eq!(k16.as_str(), "sync:t/00000010/r/abc");
    assert_eq!(parse_row_key_pk_ord(&k1, 1), Some("abc"));
    assert_eq!(parse_row_key_pk_ord(&k16, 1), None);

    let ck = encode_crdt_col_key(1, "pk1", 5).unwrap();
    assert_eq!(ck.as_str(), "crdt:t/00000001/r/pk1/c/00000005");
    assert_eq!(parse_crdt_key(&ck, 1), Some(("pk1", 5)));
    assert_eq!(parse_crdt_key(&ck, 16), None);
}

#[test]
fn t_sql_key_02_all_scalar_types_order_preserving() {
    let check_sorted = |vals: Vec<SqlValue>, ty: SqlType| {
        let encoded: Vec<String> = vals.iter().map(encode_scalar_ord).collect();
        for i in 0..vals.len() {
            assert!(!encoded[i].contains('/'));
            let decoded = decode_scalar_ord(&encoded[i], ty).unwrap();
            assert_eq!(decoded, vals[i], "roundtrip mismatch for {:?}", vals[i]);
            if i + 1 < vals.len() {
                assert!(
                    encoded[i] < encoded[i + 1],
                    "order violation for {:?} ({}) vs {:?} ({})",
                    vals[i],
                    encoded[i],
                    vals[i + 1],
                    encoded[i + 1]
                );
            }
        }
    };

    check_sorted(vec![SqlValue::Bool(false), SqlValue::Bool(true)], SqlType::Bool);
    check_sorted(
        vec![
            SqlValue::Int8(i8::MIN),
            SqlValue::Int8(-1),
            SqlValue::Int8(0),
            SqlValue::Int8(1),
            SqlValue::Int8(i8::MAX),
        ],
        SqlType::Int8,
    );
    check_sorted(
        vec![
            SqlValue::Int16(i16::MIN),
            SqlValue::Int16(-1),
            SqlValue::Int16(0),
            SqlValue::Int16(1),
            SqlValue::Int16(i16::MAX),
        ],
        SqlType::Int16,
    );
    check_sorted(
        vec![
            SqlValue::Int32(i32::MIN),
            SqlValue::Int32(-1),
            SqlValue::Int32(0),
            SqlValue::Int32(1),
            SqlValue::Int32(i32::MAX),
        ],
        SqlType::Int32,
    );
    check_sorted(
        vec![
            SqlValue::Int64(i64::MIN),
            SqlValue::Int64(-1),
            SqlValue::Int64(0),
            SqlValue::Int64(1),
            SqlValue::Int64(i64::MAX),
        ],
        SqlType::Int64,
    );
    check_sorted(
        vec![
            SqlValue::UInt64(0),
            SqlValue::UInt64(1),
            SqlValue::UInt64(u64::MAX),
        ],
        SqlType::UInt64,
    );
    check_sorted(
        vec![
            SqlValue::Float32(f32::NEG_INFINITY),
            SqlValue::Float32(-100.5),
            SqlValue::Float32(-0.0),
            SqlValue::Float32(0.0),
            SqlValue::Float32(100.5),
            SqlValue::Float32(f32::INFINITY),
            SqlValue::Float32(f32::NAN),
        ],
        SqlType::Float32,
    );
    check_sorted(
        vec![
            SqlValue::Float64(f64::NEG_INFINITY),
            SqlValue::Float64(-100.5),
            SqlValue::Float64(-0.0),
            SqlValue::Float64(0.0),
            SqlValue::Float64(100.5),
            SqlValue::Float64(f64::INFINITY),
            SqlValue::Float64(f64::NAN),
        ],
        SqlType::Float64,
    );
    check_sorted(
        vec![
            SqlValue::Date32(-1000),
            SqlValue::Date32(0),
            SqlValue::Date32(20000),
        ],
        SqlType::Date32,
    );
    check_sorted(
        vec![
            SqlValue::TimestampMicros(-1_000_000),
            SqlValue::TimestampMicros(0),
            SqlValue::TimestampMicros(1_700_000_000_000_000),
        ],
        SqlType::TimestampMicros,
    );
    check_sorted(
        vec![
            SqlValue::Uuid([0u8; 16]),
            SqlValue::Uuid([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]),
            SqlValue::Uuid([0xffu8; 16]),
        ],
        SqlType::Uuid,
    );
    check_sorted(
        vec![
            SqlValue::Text("".into()),
            SqlValue::Text("\0".into()),
            SqlValue::Text("a".into()),
            SqlValue::Text("ab".into()),
            SqlValue::Text("b".into()),
        ],
        SqlType::Text,
    );
    check_sorted(
        vec![
            SqlValue::Binary(vec![]),
            SqlValue::Binary(vec![0]),
            SqlValue::Binary(vec![0, 0]),
            SqlValue::Binary(vec![0, 1]),
            SqlValue::Binary(vec![1]),
        ],
        SqlType::Binary,
    );
}

proptest! {
    #[test]
    fn t_sql_key_02_proptest_i64(a in any::<i64>(), b in any::<i64>()) {
        let ea = encode_scalar_ord(&SqlValue::Int64(a));
        let eb = encode_scalar_ord(&SqlValue::Int64(b));
        prop_assert_eq!(a.cmp(&b), ea.cmp(&eb));
        prop_assert_eq!(decode_scalar_ord(&ea, SqlType::Int64).unwrap(), SqlValue::Int64(a));
    }

    #[test]
    fn t_sql_key_02_proptest_f64(a in any::<f64>(), b in any::<f64>()) {
        let va = SqlValue::Float64(a);
        let vb = SqlValue::Float64(b);
        let ea = encode_scalar_ord(&va);
        let eb = encode_scalar_ord(&vb);
        prop_assert_eq!(va.cmp(&vb), ea.cmp(&eb));
        prop_assert_eq!(decode_scalar_ord(&ea, SqlType::Float64).unwrap(), va);
    }

    #[test]
    fn t_sql_key_02_proptest_text(a in ".*", b in ".*") {
        let va = SqlValue::Text(a.clone());
        let vb = SqlValue::Text(b.clone());
        let ea = encode_scalar_ord(&va);
        let eb = encode_scalar_ord(&vb);
        prop_assert!(!ea.contains('/'));
        prop_assert_eq!(a.as_bytes().cmp(b.as_bytes()), ea.cmp(&eb));
        prop_assert_eq!(decode_scalar_ord(&ea, SqlType::Text).unwrap(), va);
    }

    #[test]
    fn t_sql_key_04_proptest_composite(a1 in ".*", a2 in ".*", b1 in ".*", b2 in ".*") {
        let ka = vec![SqlValue::Text(a1.clone()), SqlValue::Text(a2.clone())];
        let kb = vec![SqlValue::Text(b1.clone()), SqlValue::Text(b2.clone())];
        let ea = encode_composite_ord(&ka);
        let eb = encode_composite_ord(&kb);
        prop_assert!(!ea.contains('/'));
        prop_assert_eq!((a1.as_bytes(), a2.as_bytes()).cmp(&(b1.as_bytes(), b2.as_bytes())), ea.cmp(&eb));
        prop_assert_eq!(decode_composite_ord(&ea, &[SqlType::Text, SqlType::Text]).unwrap(), ka);
    }
}

#[test]
fn t_sql_key_03_special_chars_and_utf8_boundaries() {
    let samples = [
        "",
        "/",
        "a/b/c",
        ":",
        "sync:t/00000001/r/",
        "\0",
        "\0\0a\0b",
        "line1
line2
",
        "中文测试",
        "🦀🔥🚀🎉",
        "é",
    ];
    for s in samples {
        let v = SqlValue::Text(s.to_string());
        let enc = encode_scalar_ord(&v);
        assert!(!enc.contains('/'), "encoded key must not contain '/': {enc}");
        assert!(enc.is_ascii());
        let dec = decode_scalar_ord(&enc, SqlType::Text).unwrap();
        assert_eq!(dec, v);
    }
}

#[test]
fn t_sql_key_04_composite_pk_unambiguous_split() {
    let p1 = encode_composite_ord(&[SqlValue::Text("a".into()), SqlValue::Text("bc".into())]);
    let p2 = encode_composite_ord(&[SqlValue::Text("ab".into()), SqlValue::Text("c".into())]);
    assert_ne!(p1, p2);
    assert!(p1 < p2);

    let p3 = encode_composite_ord(&[SqlValue::Text("".into()), SqlValue::Text("a".into())]);
    let p4 = encode_composite_ord(&[SqlValue::Text("a".into()), SqlValue::Text("".into())]);
    assert_ne!(p3, p4);
    assert!(p3 < p4);

    assert_eq!(
        decode_composite_ord(&p1, &[SqlType::Text, SqlType::Text]).unwrap(),
        vec![SqlValue::Text("a".into()), SqlValue::Text("bc".into())]
    );
}

#[test]
fn t_sql_key_05_key_length_limit_exceeded() {
    let huge = "x".repeat(DEFAULT_MAX_KEY_BYTES);
    let pk_ord = encode_scalar_ord(&SqlValue::Text(huge));
    let err = encode_row_key(TableType::Sync, 1, &pk_ord).unwrap_err();
    assert!(matches!(err, SqlError::LimitExceeded { kind: "key_bytes", .. }));

    let err_crdt = encode_crdt_presence_key(1, &pk_ord).unwrap_err();
    assert!(matches!(err_crdt, SqlError::LimitExceeded { kind: "key_bytes", .. }));
}

#[tokio::test]
async fn t_sql_key_06_crdt_row_presence_marker_all_null_row() {
    let clock = Arc::new(HlcClock::new(TestPeerU64::from_index(1), Arc::new(SystemTimeSource)));
    let store = KvStore::open_in_memory(clock).unwrap();
    let engine = SlfdbSqlEngine::new(store.clone());

    engine
        .execute("CREATE TABLE t (id BIGINT PRIMARY KEY, a TEXT, b BIGINT) WITH (type = 'CRDT')")
        .await
        .unwrap();
    engine
        .execute("INSERT INTO t (id, a, b) VALUES (1, NULL, NULL)")
        .await
        .unwrap();

    // Verify c/00000000 presence key exists in KvStore
    let all = store.all_synced_records().unwrap();
    assert!(all.iter().any(|r| {
        r.key.prefix() == KeyPrefix::Crdt
            && r.key.as_str().ends_with(&format!("/c/{:08x}", ROW_PRESENCE_CID))
            && !r.value.is_tombstone()
    }));

    // Row exists with NULL columns
    let res = engine.execute("SELECT id, a, b FROM t WHERE id = 1").await.unwrap();
    assert_eq!(
        res.rows().unwrap(),
        vec![vec![SqlValue::Int64(1), SqlValue::Null, SqlValue::Null]]
    );
    // Non-existent row returns 0 rows
    let res2 = engine.execute("SELECT id, a, b FROM t WHERE id = 2").await.unwrap();
    assert_eq!(res2.row_count(), 0);
}

#[test]
fn t_sql_key_07_docs_json_yjs_roundtrip_and_minimal_delta() {
    let initial = json!({
        "title": "Hello 🦀 世界",
        "count": 42,
        "ratio": 3.25,
        "published": true,
        "empty": null,
        "meta": { "author": "Alice", "tags": ["rust", "crdt", "sql"] },
        "blocks": [
            { "id": "b1", "type": "paragraph", "text": "First paragraph with unicode: 你好" },
            { "id": "b2", "type": "paragraph", "text": "Second paragraph with emoji: 🚀" }
        ]
    });

    let doc1_bytes = json_to_new_yjs_doc(&initial, 1001).unwrap();
    // Verify unified root key
    let ydoc = y_octo::Doc::try_from_binary_v1(&doc1_bytes).unwrap();
    assert!(ydoc.keys().contains(&DOCS_ROOT_KEY.to_string()));

    let decoded = yjs_doc_to_json(&doc1_bytes).unwrap();
    assert_eq!(decoded, initial);

    // Apply a small single-field edit and verify delta is much smaller than full doc
    let mut updated = initial.clone();
    updated["count"] = json!(43);
    let (delta, full) = diff_json_to_yjs_update(Some(&doc1_bytes), &updated, 1001).unwrap();
    assert!(
        delta.len() < full.len(),
        "expected minimal delta ({} bytes) < full doc ({} bytes)",
        delta.len(),
        full.len()
    );
    assert_eq!(yjs_doc_to_json(&full).unwrap(), updated);
}
