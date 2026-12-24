use std::cmp::Ordering;
use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use slfdb_core::{Key, KeyPrefix, KeyPrefixFilter, PeerId};
use slfdb_store::{DEFAULT_MAX_KEY_BYTES, DEFAULT_MAX_VALUE_BYTES};

use crate::error::{SqlError, SqlResult};

/// Fixed root map name inside every DOCS y-octo document.
pub const DOCS_ROOT_KEY: &str = "root";
/// Fallback key inside root map when top-level JSON is not a JSON Object.
const DOCS_SCALAR_KEY: &str = "__slfdb_scalar__";

/// Column ID reserved for CRDT row-presence marker (c/00000000).
pub const ROW_PRESENCE_CID: u32 = 0;

pub type TableId = u32;
pub type ColumnId = u32;
pub type IndexId = u16;

/// SQL table storage & synchronization type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TableType {
    Sync,
    Crdt,
    Docs,
    Locl,
    Memo,
}

impl TableType {
    pub const ALL: [TableType; 5] = [
        TableType::Sync,
        TableType::Crdt,
        TableType::Docs,
        TableType::Locl,
        TableType::Memo,
    ];

    pub fn key_prefix(self) -> KeyPrefix {
        match self {
            TableType::Sync => KeyPrefix::Sync,
            TableType::Crdt => KeyPrefix::Crdt,
            TableType::Docs => KeyPrefix::Docs,
            TableType::Locl => KeyPrefix::Locl,
            TableType::Memo => KeyPrefix::Memo,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            TableType::Sync => "SYNC",
            TableType::Crdt => "CRDT",
            TableType::Docs => "DOCS",
            TableType::Locl => "LOCL",
            TableType::Memo => "MEMO",
        }
    }

    pub fn is_synced(self) -> bool {
        matches!(self, TableType::Sync | TableType::Crdt | TableType::Docs)
    }

    pub fn parse_option(s: &str) -> SqlResult<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "SYNC" => Ok(TableType::Sync),
            "CRDT" => Ok(TableType::Crdt),
            "DOCS" => Ok(TableType::Docs),
            "LOCL" => Ok(TableType::Locl),
            "MEMO" => Ok(TableType::Memo),
            other => Err(SqlError::InvalidDdl(format!(
                "invalid table type '{other}'; expected one of SYNC, CRDT, DOCS, LOCL, MEMO"
            ))),
        }
    }
}

impl std::fmt::Display for TableType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Logical SQL column types supported by slfdb-sql.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SqlType {
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    Date32,
    TimestampMicros,
    Uuid,
    Text,
    Binary,
    Json,
}

impl SqlType {
    pub fn to_arrow(self) -> datafusion::arrow::datatypes::DataType {
        use datafusion::arrow::datatypes::{DataType, TimeUnit};
        match self {
            SqlType::Bool => DataType::Boolean,
            SqlType::Int8 => DataType::Int8,
            SqlType::Int16 => DataType::Int16,
            SqlType::Int32 => DataType::Int32,
            SqlType::Int64 => DataType::Int64,
            SqlType::UInt8 => DataType::UInt8,
            SqlType::UInt16 => DataType::UInt16,
            SqlType::UInt32 => DataType::UInt32,
            SqlType::UInt64 => DataType::UInt64,
            SqlType::Float32 => DataType::Float32,
            SqlType::Float64 => DataType::Float64,
            SqlType::Date32 => DataType::Date32,
            SqlType::TimestampMicros => DataType::Timestamp(TimeUnit::Microsecond, None),
            SqlType::Uuid => DataType::Utf8,
            SqlType::Text => DataType::Utf8,
            SqlType::Binary => DataType::Binary,
            SqlType::Json => DataType::Utf8,
        }
    }
}

/// Typed SQL scalar value used in key encoding, row serialization, and DML.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SqlValue {
    Null,
    Bool(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    Date32(i32),
    TimestampMicros(i64),
    Uuid([u8; 16]),
    Text(String),
    Binary(Vec<u8>),
    Json(String),
}

impl SqlValue {
    pub fn is_null(&self) -> bool {
        matches!(self, SqlValue::Null)
    }

    /// Returns true if this value is NULL or matches the exact runtime variant for `sql_type`.
    pub fn matches_sql_type(&self, sql_type: SqlType) -> bool {
        matches!(
            (self, sql_type),
            (SqlValue::Null, _)
                | (SqlValue::Bool(_), SqlType::Bool)
                | (SqlValue::Int8(_), SqlType::Int8)
                | (SqlValue::Int16(_), SqlType::Int16)
                | (SqlValue::Int32(_), SqlType::Int32)
                | (SqlValue::Int64(_), SqlType::Int64)
                | (SqlValue::UInt8(_), SqlType::UInt8)
                | (SqlValue::UInt16(_), SqlType::UInt16)
                | (SqlValue::UInt32(_), SqlType::UInt32)
                | (SqlValue::UInt64(_), SqlType::UInt64)
                | (SqlValue::Float32(_), SqlType::Float32)
                | (SqlValue::Float64(_), SqlType::Float64)
                | (SqlValue::Date32(_), SqlType::Date32)
                | (SqlValue::TimestampMicros(_), SqlType::TimestampMicros)
                | (SqlValue::Uuid(_), SqlType::Uuid)
                | (SqlValue::Text(_), SqlType::Text)
                | (SqlValue::Binary(_), SqlType::Binary)
                | (SqlValue::Json(_), SqlType::Json)
        )
    }

    /// Deterministic total ordering consistent with encode_scalar_ord.
    pub fn total_cmp(&self, other: &Self) -> Ordering {
        use SqlValue::*;
        match (self, other) {
            (Null, Null) => Ordering::Equal,
            (Null, _) => Ordering::Less,
            (_, Null) => Ordering::Greater,
            (Bool(a), Bool(b)) => a.cmp(b),
            (Int8(a), Int8(b)) => a.cmp(b),
            (Int16(a), Int16(b)) => a.cmp(b),
            (Int32(a), Int32(b)) => a.cmp(b),
            (Int64(a), Int64(b)) => a.cmp(b),
            (UInt8(a), UInt8(b)) => a.cmp(b),
            (UInt16(a), UInt16(b)) => a.cmp(b),
            (UInt32(a), UInt32(b)) => a.cmp(b),
            (UInt64(a), UInt64(b)) => a.cmp(b),
            (Float32(a), Float32(b)) => encode_f32_sortable(*a).cmp(&encode_f32_sortable(*b)),
            (Float64(a), Float64(b)) => encode_f64_sortable(*a).cmp(&encode_f64_sortable(*b)),
            (Date32(a), Date32(b)) => a.cmp(b),
            (TimestampMicros(a), TimestampMicros(b)) => a.cmp(b),
            (Uuid(a), Uuid(b)) => a.cmp(b),
            (Text(a), Text(b)) => a.as_bytes().cmp(b.as_bytes()),
            (Binary(a), Binary(b)) => a.cmp(b),
            (Json(a), Json(b)) => a.as_bytes().cmp(b.as_bytes()),
            (a, b) => a.type_discriminant().cmp(&b.type_discriminant()),
        }
    }

    fn type_discriminant(&self) -> u8 {
        match self {
            SqlValue::Null => 0,
            SqlValue::Bool(_) => 1,
            SqlValue::Int8(_) => 2,
            SqlValue::Int16(_) => 3,
            SqlValue::Int32(_) => 4,
            SqlValue::Int64(_) => 5,
            SqlValue::UInt8(_) => 6,
            SqlValue::UInt16(_) => 7,
            SqlValue::UInt32(_) => 8,
            SqlValue::UInt64(_) => 9,
            SqlValue::Float32(_) => 10,
            SqlValue::Float64(_) => 11,
            SqlValue::Date32(_) => 12,
            SqlValue::TimestampMicros(_) => 13,
            SqlValue::Uuid(_) => 14,
            SqlValue::Text(_) => 15,
            SqlValue::Binary(_) => 16,
            SqlValue::Json(_) => 17,
        }
    }

    /// Cast or coerce a SqlValue to the target SqlType, enforcing strict bounds.
    pub fn cast_to(&self, target: SqlType) -> SqlResult<SqlValue> {
        if matches!(self, SqlValue::Null) {
            return Ok(SqlValue::Null);
        }
        match (self, target) {
            (SqlValue::Bool(v), SqlType::Bool) => Ok(SqlValue::Bool(*v)),
            (SqlValue::Int8(v), SqlType::Int8) => Ok(SqlValue::Int8(*v)),
            (SqlValue::Int16(v), SqlType::Int16) => Ok(SqlValue::Int16(*v)),
            (SqlValue::Int32(v), SqlType::Int32) => Ok(SqlValue::Int32(*v)),
            (SqlValue::Int64(v), SqlType::Int64) => Ok(SqlValue::Int64(*v)),
            (SqlValue::UInt8(v), SqlType::UInt8) => Ok(SqlValue::UInt8(*v)),
            (SqlValue::UInt16(v), SqlType::UInt16) => Ok(SqlValue::UInt16(*v)),
            (SqlValue::UInt32(v), SqlType::UInt32) => Ok(SqlValue::UInt32(*v)),
            (SqlValue::UInt64(v), SqlType::UInt64) => Ok(SqlValue::UInt64(*v)),
            (SqlValue::Float32(v), SqlType::Float32) => Ok(SqlValue::Float32(*v)),
            (SqlValue::Float64(v), SqlType::Float64) => Ok(SqlValue::Float64(*v)),
            (SqlValue::Date32(v), SqlType::Date32) => Ok(SqlValue::Date32(*v)),
            (SqlValue::TimestampMicros(v), SqlType::TimestampMicros) => {
                Ok(SqlValue::TimestampMicros(*v))
            }
            (SqlValue::Uuid(v), SqlType::Uuid) => Ok(SqlValue::Uuid(*v)),
            (SqlValue::Text(v), SqlType::Text) => Ok(SqlValue::Text(v.clone())),
            (SqlValue::Binary(v), SqlType::Binary) => Ok(SqlValue::Binary(v.clone())),
            (SqlValue::Json(v), SqlType::Json) => {
                validate_json_str(v)?;
                Ok(SqlValue::Json(v.clone()))
            }
            (SqlValue::Text(v), SqlType::Json) => {
                validate_json_str(v)?;
                Ok(SqlValue::Json(v.clone()))
            }
            (SqlValue::Json(v), SqlType::Text) => Ok(SqlValue::Text(v.clone())),
            (SqlValue::Text(v), SqlType::Uuid) => {
                let u = uuid::Uuid::parse_str(v)
                    .map_err(|e| SqlError::TypeError(format!("invalid UUID '{v}': {e}")))?;
                Ok(SqlValue::Uuid(*u.as_bytes()))
            }
            (SqlValue::Uuid(b), SqlType::Text) => {
                Ok(SqlValue::Text(uuid::Uuid::from_bytes(*b).to_string()))
            }
            (SqlValue::Text(v), SqlType::Date32) => {
                let d = chrono::NaiveDate::parse_from_str(v, "%Y-%m-%d")
                    .map_err(|e| SqlError::TypeError(format!("invalid DATE '{v}': {e}")))?;
                let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
                Ok(SqlValue::Date32((d - epoch).num_days() as i32))
            }
            (SqlValue::Text(v), SqlType::TimestampMicros) => {
                let dt = chrono::NaiveDateTime::parse_from_str(v, "%Y-%m-%d %H:%M:%S%.f")
                    .or_else(|_| chrono::NaiveDateTime::parse_from_str(v, "%Y-%m-%dT%H:%M:%S%.f"))
                    .or_else(|_| {
                        chrono::DateTime::parse_from_rfc3339(v).map(|dt| dt.naive_utc())
                    })
                    .map_err(|e| SqlError::TypeError(format!("invalid TIMESTAMP '{v}': {e}")))?;
                Ok(SqlValue::TimestampMicros(dt.and_utc().timestamp_micros()))
            }
            (
                SqlValue::Int8(_)
                | SqlValue::Int16(_)
                | SqlValue::Int32(_)
                | SqlValue::Int64(_)
                | SqlValue::UInt8(_)
                | SqlValue::UInt16(_)
                | SqlValue::UInt32(_)
                | SqlValue::UInt64(_),
                SqlType::Int8
                | SqlType::Int16
                | SqlType::Int32
                | SqlType::Int64
                | SqlType::UInt8
                | SqlType::UInt16
                | SqlType::UInt32
                | SqlType::UInt64
                | SqlType::Float32
                | SqlType::Float64,
            ) => cast_numeric(self, target),
            (SqlValue::Float32(v), SqlType::Float64) => Ok(SqlValue::Float64(*v as f64)),
            (SqlValue::Float64(v), SqlType::Float32) => Ok(SqlValue::Float32(*v as f32)),
            (SqlValue::Text(s), SqlType::Binary) => Ok(SqlValue::Binary(s.as_bytes().to_vec())),
            (other, target) => Err(SqlError::TypeError(format!(
                "cannot cast {other:?} to {target:?}"
            ))),
        }
    }
}

fn cast_numeric(v: &SqlValue, target: SqlType) -> SqlResult<SqlValue> {
    let as_i128: i128 = match v {
        SqlValue::Int8(x) => *x as i128,
        SqlValue::Int16(x) => *x as i128,
        SqlValue::Int32(x) => *x as i128,
        SqlValue::Int64(x) => *x as i128,
        SqlValue::UInt8(x) => *x as i128,
        SqlValue::UInt16(x) => *x as i128,
        SqlValue::UInt32(x) => *x as i128,
        SqlValue::UInt64(x) => *x as i128,
        _ => unreachable!(),
    };
    match target {
        SqlType::Int8 => i8::try_from(as_i128)
            .map(SqlValue::Int8)
            .map_err(|_| SqlError::Arithmetic(format!("integer {as_i128} out of range for INT8"))),
        SqlType::Int16 => i16::try_from(as_i128)
            .map(SqlValue::Int16)
            .map_err(|_| SqlError::Arithmetic(format!("integer {as_i128} out of range for INT16"))),
        SqlType::Int32 => i32::try_from(as_i128)
            .map(SqlValue::Int32)
            .map_err(|_| SqlError::Arithmetic(format!("integer {as_i128} out of range for INT32"))),
        SqlType::Int64 => i64::try_from(as_i128)
            .map(SqlValue::Int64)
            .map_err(|_| SqlError::Arithmetic(format!("integer {as_i128} out of range for INT64"))),
        SqlType::UInt8 => u8::try_from(as_i128)
            .map(SqlValue::UInt8)
            .map_err(|_| SqlError::Arithmetic(format!("integer {as_i128} out of range for UINT8"))),
        SqlType::UInt16 => u16::try_from(as_i128)
            .map(SqlValue::UInt16)
            .map_err(|_| SqlError::Arithmetic(format!("integer {as_i128} out of range for UINT16"))),
        SqlType::UInt32 => u32::try_from(as_i128)
            .map(SqlValue::UInt32)
            .map_err(|_| SqlError::Arithmetic(format!("integer {as_i128} out of range for UINT32"))),
        SqlType::UInt64 => u64::try_from(as_i128)
            .map(SqlValue::UInt64)
            .map_err(|_| SqlError::Arithmetic(format!("integer {as_i128} out of range for UINT64"))),
        SqlType::Float32 => Ok(SqlValue::Float32(as_i128 as f32)),
        SqlType::Float64 => Ok(SqlValue::Float64(as_i128 as f64)),
        _ => Err(SqlError::TypeError(format!("cannot cast {v:?} to {target:?}"))),
    }
}

impl PartialEq for SqlValue {
    fn eq(&self, other: &Self) -> bool {
        self.total_cmp(other) == Ordering::Equal
    }
}

impl Eq for SqlValue {}

impl PartialOrd for SqlValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.total_cmp(other))
    }
}

impl Ord for SqlValue {
    fn cmp(&self, other: &Self) -> Ordering {
        self.total_cmp(other)
    }
}

pub fn validate_json_str(raw: &str) -> SqlResult<JsonValue> {
    serde_json::from_str::<JsonValue>(raw)
        .map_err(|e| SqlError::SqlCodec(format!("invalid JSON document: {e}")))
}

// ============================================================================
// Fixed-width hex ID formatting & Key construction (T-SQL-KEY-01, T-SQL-KEY-05)
// ============================================================================

#[inline]
pub fn format_tid(tid: TableId) -> String {
    format!("{tid:08x}")
}

#[inline]
pub fn format_cid(cid: ColumnId) -> String {
    format!("{cid:08x}")
}

#[inline]
pub fn format_idx_id(idx_id: IndexId) -> String {
    format!("{idx_id:04x}")
}

pub fn validate_key_limit(key: &Key, max_key_bytes: usize) -> SqlResult<()> {
    let actual = key.as_bytes().len();
    if actual > max_key_bytes {
        return Err(SqlError::LimitExceeded {
            kind: "key_bytes",
            actual,
            limit: max_key_bytes,
        });
    }
    Ok(())
}

pub fn validate_value_limit(len: usize, max_value_bytes: usize) -> SqlResult<()> {
    if len > max_value_bytes {
        return Err(SqlError::LimitExceeded {
            kind: "value_bytes",
            actual: len,
            limit: max_value_bytes,
        });
    }
    Ok(())
}

/// Build row key for SYNC / DOCS / LOCL / MEMO tables: <prefix>t/<tid>/r/<pk_ord>.
pub fn encode_row_key(table_type: TableType, tid: TableId, pk_ord: &str) -> SqlResult<Key> {
    encode_row_key_with_limit(table_type, tid, pk_ord, DEFAULT_MAX_KEY_BYTES)
}

pub fn encode_row_key_with_limit(
    table_type: TableType,
    tid: TableId,
    pk_ord: &str,
    max_key_bytes: usize,
) -> SqlResult<Key> {
    if pk_ord.contains('/') {
        return Err(SqlError::SqlCodec(
            "pk_ord must not contain '/' path separator".into(),
        ));
    }
    let suffix = format!("t/{:08x}/r/{pk_ord}", tid);
    let key = Key::new(table_type.key_prefix(), suffix)?;
    validate_key_limit(&key, max_key_bytes)?;
    Ok(key)
}

/// Build CRDT column key: crdt:t/<tid>/r/<pk_ord>/c/<cid>.
pub fn encode_crdt_col_key(tid: TableId, pk_ord: &str, cid: ColumnId) -> SqlResult<Key> {
    encode_crdt_col_key_with_limit(tid, pk_ord, cid, DEFAULT_MAX_KEY_BYTES)
}

pub fn encode_crdt_col_key_with_limit(
    tid: TableId,
    pk_ord: &str,
    cid: ColumnId,
    max_key_bytes: usize,
) -> SqlResult<Key> {
    if pk_ord.contains('/') {
        return Err(SqlError::SqlCodec(
            "pk_ord must not contain '/' path separator".into(),
        ));
    }
    let suffix = format!("t/{:08x}/r/{pk_ord}/c/{:08x}", tid, cid);
    let key = Key::new(KeyPrefix::Crdt, suffix)?;
    validate_key_limit(&key, max_key_bytes)?;
    Ok(key)
}

/// Build CRDT row presence marker key: crdt:t/<tid>/r/<pk_ord>/c/00000000.
pub fn encode_crdt_presence_key(tid: TableId, pk_ord: &str) -> SqlResult<Key> {
    encode_crdt_col_key(tid, pk_ord, ROW_PRESENCE_CID)
}

/// Table-wide row prefix filter: <prefix>t/<tid>/r/.
pub fn table_row_prefix(table_type: TableType, tid: TableId) -> KeyPrefixFilter {
    KeyPrefixFilter::parse(format!("{}t/{:08x}/r/", table_type.key_prefix().as_str(), tid))
        .expect("valid table row prefix")
}

/// Single-row prefix filter for SYNC lock (sync:t/<tid>/r/<pk_ord>).
pub fn sync_row_lock_prefix(tid: TableId, pk_ord: &str) -> SqlResult<KeyPrefixFilter> {
    let raw = format!("sync:t/{:08x}/r/{pk_ord}", tid);
    if raw.len() > DEFAULT_MAX_KEY_BYTES {
        return Err(SqlError::LimitExceeded {
            kind: "key_bytes",
            actual: raw.len(),
            limit: DEFAULT_MAX_KEY_BYTES,
        });
    }
    Ok(KeyPrefixFilter::parse(raw)?)
}

pub fn crdt_row_prefix(tid: TableId, pk_ord: &str) -> KeyPrefixFilter {
    KeyPrefixFilter::parse(format!("crdt:t/{:08x}/r/{pk_ord}/c/", tid))
        .expect("valid crdt row prefix")
}

/// Local secondary index key: locl:t/<tid>/i/<idx_id>/<val_ord>/<pk_ord>.
pub fn encode_index_key(
    tid: TableId,
    idx_id: IndexId,
    val_ord: &str,
    pk_ord: &str,
) -> SqlResult<Key> {
    if val_ord.contains('/') || pk_ord.contains('/') {
        return Err(SqlError::SqlCodec(
            "index key components must not contain '/'" .into(),
        ));
    }
    let suffix = format!("t/{:08x}/i/{:04x}/{val_ord}/{pk_ord}", tid, idx_id);
    let key = Key::new(KeyPrefix::Locl, suffix)?;
    validate_key_limit(&key, DEFAULT_MAX_KEY_BYTES)?;
    Ok(key)
}

pub fn index_prefix(tid: TableId, idx_id: IndexId) -> KeyPrefixFilter {
    KeyPrefixFilter::parse(format!("locl:t/{:08x}/i/{:04x}/", tid, idx_id))
        .expect("valid index prefix")
}

pub fn table_all_indexes_prefix(tid: TableId) -> KeyPrefixFilter {
    KeyPrefixFilter::parse(format!("locl:t/{:08x}/i/", tid))
        .expect("valid table indexes prefix")
}

/// Parse pk_ord from a non-CRDT row key <prefix>t/<tid>/r/<pk_ord>.
pub fn parse_row_key_pk_ord(key: &Key, tid: TableId) -> Option<&str> {
    let expected = format!("t/{:08x}/r/", tid);
    let rest = key.suffix().strip_prefix(&expected)?;
    if rest.contains('/') {
        return None;
    }
    Some(rest)
}

/// Parse (pk_ord, cid) from a CRDT key crdt:t/<tid>/r/<pk_ord>/c/<cid>.
pub fn parse_crdt_key(key: &Key, tid: TableId) -> Option<(&str, ColumnId)> {
    if key.prefix() != KeyPrefix::Crdt {
        return None;
    }
    let expected = format!("t/{:08x}/r/", tid);
    let rest = key.suffix().strip_prefix(&expected)?;
    let (pk_ord, cid_hex) = rest.split_once("/c/")?;
    if pk_ord.contains('/') || cid_hex.len() != 8 {
        return None;
    }
    let cid = u32::from_str_radix(cid_hex, 16).ok()?;
    Some((pk_ord, cid))
}

/// Parse (val_ord, pk_ord) from an index key locl:t/<tid>/i/<idx_id>/<val_ord>/<pk_ord>.
pub fn parse_index_key(key: &Key, tid: TableId, idx_id: IndexId) -> Option<(&str, &str)> {
    if key.prefix() != KeyPrefix::Locl {
        return None;
    }
    let expected = format!("t/{:08x}/i/{:04x}/", tid, idx_id);
    let rest = key.suffix().strip_prefix(&expected)?;
    let (val_ord, pk_ord) = rest.split_once('/')?;
    if pk_ord.contains('/') {
        return None;
    }
    Some((val_ord, pk_ord))
}

// ============================================================================
// Order-preserving UTF-8 (slash-free) scalar & composite key codec
// (T-SQL-KEY-02, T-SQL-KEY-03, T-SQL-KEY-04)
// ============================================================================

#[inline]
fn encode_f32_sortable(v: f32) -> u32 {
    let bits = if v.is_nan() { 0x7fc0_0000u32 } else { v.to_bits() };
    if (bits & 0x8000_0000) != 0 {
        !bits
    } else {
        bits ^ 0x8000_0000
    }
}

#[inline]
fn decode_f32_sortable(enc: u32) -> f32 {
    let bits = if (enc & 0x8000_0000) != 0 {
        enc ^ 0x8000_0000
    } else {
        !enc
    };
    f32::from_bits(bits)
}

#[inline]
fn encode_f64_sortable(v: f64) -> u64 {
    let bits = if v.is_nan() {
        0x7ff8_0000_0000_0000u64
    } else {
        v.to_bits()
    };
    if (bits & 0x8000_0000_0000_0000) != 0 {
        !bits
    } else {
        bits ^ 0x8000_0000_0000_0000
    }
}

#[inline]
fn decode_f64_sortable(enc: u64) -> f64 {
    let bits = if (enc & 0x8000_0000_0000_0000) != 0 {
        enc ^ 0x8000_0000_0000_0000
    } else {
        !enc
    };
    f64::from_bits(bits)
}

fn push_escaped_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    for &b in bytes {
        if b == 0x00 {
            out.push(0x00);
            out.push(0xFF);
        } else {
            out.push(b);
        }
    }
    out.push(0x00);
    out.push(0x00);
}

fn read_escaped_bytes(input: &[u8], pos: &mut usize) -> SqlResult<Vec<u8>> {
    let mut out = Vec::new();
    while *pos < input.len() {
        let b = input[*pos];
        *pos += 1;
        if b == 0x00 {
            if *pos >= input.len() {
                return Err(SqlError::SqlCodec("truncated escaped byte sequence".into()));
            }
            let next = input[*pos];
            *pos += 1;
            match next {
                0x00 => return Ok(out),
                0xFF => out.push(0x00),
                other => {
                    return Err(SqlError::SqlCodec(format!(
                        "invalid escape byte 0x{other:02x}"
                    )));
                }
            }
        } else {
            out.push(b);
        }
    }
    Err(SqlError::SqlCodec(
        "unterminated escaped byte sequence".into(),
    ))
}

fn encode_memcomparable_scalar(val: &SqlValue, out: &mut Vec<u8>) {
    match val {
        SqlValue::Null => {
            out.push(0x00);
        }
        other => {
            out.push(0x01);
            match other {
                SqlValue::Null => unreachable!(),
                SqlValue::Bool(b) => out.push(if *b { 1 } else { 0 }),
                SqlValue::Int8(v) => out.push((*v as u8) ^ 0x80),
                SqlValue::Int16(v) => out.extend_from_slice(&((*v as u16) ^ 0x8000).to_be_bytes()),
                SqlValue::Int32(v) | SqlValue::Date32(v) => {
                    out.extend_from_slice(&((*v as u32) ^ 0x8000_0000).to_be_bytes());
                }
                SqlValue::Int64(v) | SqlValue::TimestampMicros(v) => {
                    out.extend_from_slice(&((*v as u64) ^ 0x8000_0000_0000_0000).to_be_bytes());
                }
                SqlValue::UInt8(v) => out.push(*v),
                SqlValue::UInt16(v) => out.extend_from_slice(&v.to_be_bytes()),
                SqlValue::UInt32(v) => out.extend_from_slice(&v.to_be_bytes()),
                SqlValue::UInt64(v) => out.extend_from_slice(&v.to_be_bytes()),
                SqlValue::Float32(v) => out.extend_from_slice(&encode_f32_sortable(*v).to_be_bytes()),
                SqlValue::Float64(v) => out.extend_from_slice(&encode_f64_sortable(*v).to_be_bytes()),
                SqlValue::Uuid(b) => out.extend_from_slice(b),
                SqlValue::Text(s) | SqlValue::Json(s) => push_escaped_bytes(out, s.as_bytes()),
                SqlValue::Binary(b) => push_escaped_bytes(out, b),
            }
        }
    }
}

fn read_exact<'a>(input: &'a [u8], pos: &mut usize, n: usize) -> SqlResult<&'a [u8]> {
    if *pos + n > input.len() {
        return Err(SqlError::SqlCodec("unexpected EOF decoding key".into()));
    }
    let slice = &input[*pos..*pos + n];
    *pos += n;
    Ok(slice)
}

fn decode_memcomparable_scalar(
    input: &[u8],
    pos: &mut usize,
    ty: SqlType,
) -> SqlResult<SqlValue> {
    let tag = read_exact(input, pos, 1)?[0];
    if tag == 0x00 {
        return Ok(SqlValue::Null);
    }
    if tag != 0x01 {
        return Err(SqlError::SqlCodec(format!("invalid null tag 0x{tag:02x}")));
    }
    match ty {
        SqlType::Bool => match read_exact(input, pos, 1)?[0] {
            0 => Ok(SqlValue::Bool(false)),
            1 => Ok(SqlValue::Bool(true)),
            other => Err(SqlError::SqlCodec(format!("invalid bool byte {other}"))),
        },
        SqlType::Int8 => Ok(SqlValue::Int8((read_exact(input, pos, 1)?[0] ^ 0x80) as i8)),
        SqlType::Int16 => {
            let b: [u8; 2] = read_exact(input, pos, 2)?.try_into().unwrap();
            Ok(SqlValue::Int16((u16::from_be_bytes(b) ^ 0x8000) as i16))
        }
        SqlType::Int32 => {
            let b: [u8; 4] = read_exact(input, pos, 4)?.try_into().unwrap();
            Ok(SqlValue::Int32((u32::from_be_bytes(b) ^ 0x8000_0000) as i32))
        }
        SqlType::Date32 => {
            let b: [u8; 4] = read_exact(input, pos, 4)?.try_into().unwrap();
            Ok(SqlValue::Date32((u32::from_be_bytes(b) ^ 0x8000_0000) as i32))
        }
        SqlType::Int64 => {
            let b: [u8; 8] = read_exact(input, pos, 8)?.try_into().unwrap();
            Ok(SqlValue::Int64(
                (u64::from_be_bytes(b) ^ 0x8000_0000_0000_0000) as i64,
            ))
        }
        SqlType::TimestampMicros => {
            let b: [u8; 8] = read_exact(input, pos, 8)?.try_into().unwrap();
            Ok(SqlValue::TimestampMicros(
                (u64::from_be_bytes(b) ^ 0x8000_0000_0000_0000) as i64,
            ))
        }
        SqlType::UInt8 => Ok(SqlValue::UInt8(read_exact(input, pos, 1)?[0])),
        SqlType::UInt16 => {
            let b: [u8; 2] = read_exact(input, pos, 2)?.try_into().unwrap();
            Ok(SqlValue::UInt16(u16::from_be_bytes(b)))
        }
        SqlType::UInt32 => {
            let b: [u8; 4] = read_exact(input, pos, 4)?.try_into().unwrap();
            Ok(SqlValue::UInt32(u32::from_be_bytes(b)))
        }
        SqlType::UInt64 => {
            let b: [u8; 8] = read_exact(input, pos, 8)?.try_into().unwrap();
            Ok(SqlValue::UInt64(u64::from_be_bytes(b)))
        }
        SqlType::Float32 => {
            let b: [u8; 4] = read_exact(input, pos, 4)?.try_into().unwrap();
            Ok(SqlValue::Float32(decode_f32_sortable(u32::from_be_bytes(b))))
        }
        SqlType::Float64 => {
            let b: [u8; 8] = read_exact(input, pos, 8)?.try_into().unwrap();
            Ok(SqlValue::Float64(decode_f64_sortable(u64::from_be_bytes(b))))
        }
        SqlType::Uuid => {
            let b: [u8; 16] = read_exact(input, pos, 16)?.try_into().unwrap();
            Ok(SqlValue::Uuid(b))
        }
        SqlType::Text => {
            let bytes = read_escaped_bytes(input, pos)?;
            let s = String::from_utf8(bytes)
                .map_err(|e| SqlError::SqlCodec(format!("invalid UTF-8 in key: {e}")))?;
            Ok(SqlValue::Text(s))
        }
        SqlType::Json => {
            let bytes = read_escaped_bytes(input, pos)?;
            let s = String::from_utf8(bytes)
                .map_err(|e| SqlError::SqlCodec(format!("invalid UTF-8 in JSON key: {e}")))?;
            Ok(SqlValue::Json(s))
        }
        SqlType::Binary => Ok(SqlValue::Binary(read_escaped_bytes(input, pos)?)),
    }
}

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

fn hex_encode_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX_DIGITS[(b >> 4) as usize] as char);
        out.push(HEX_DIGITS[(b & 0x0f) as usize] as char);
    }
    out
}

fn hex_decode_lower(s: &str) -> SqlResult<Vec<u8>> {
    let bytes = s.as_bytes();
    if bytes.len() % 2 != 0 {
        return Err(SqlError::SqlCodec("odd hex length in pk_ord".into()));
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for chunk in bytes.chunks_exact(2) {
        let hi = hex_nibble(chunk[0])?;
        let lo = hex_nibble(chunk[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

#[inline]
fn hex_nibble(b: u8) -> SqlResult<u8> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        other => Err(SqlError::SqlCodec(format!(
            "invalid hex byte 0x{other:02x}"
        ))),
    }
}

/// Encode a single scalar value into a UTF-8, slash-free, order-preserving string.
pub fn encode_scalar_ord(val: &SqlValue) -> String {
    let mut buf = Vec::with_capacity(16);
    encode_memcomparable_scalar(val, &mut buf);
    hex_encode_lower(&buf)
}

/// Decode a single scalar value from its order-preserving hex string.
pub fn decode_scalar_ord(encoded: &str, ty: SqlType) -> SqlResult<SqlValue> {
    let bytes = hex_decode_lower(encoded)?;
    let mut pos = 0usize;
    let val = decode_memcomparable_scalar(&bytes, &mut pos, ty)?;
    if pos != bytes.len() {
        return Err(SqlError::SqlCodec("trailing bytes in scalar key".into()));
    }
    Ok(val)
}

/// Encode a composite key (1 or more columns) into a UTF-8, slash-free, order-preserving pk_ord.
pub fn encode_composite_ord(values: &[SqlValue]) -> String {
    let mut buf = Vec::with_capacity(values.len() * 16);
    for v in values {
        encode_memcomparable_scalar(v, &mut buf);
    }
    hex_encode_lower(&buf)
}

/// Decode a composite key given the column types in order.
pub fn decode_composite_ord(encoded: &str, types: &[SqlType]) -> SqlResult<Vec<SqlValue>> {
    let bytes = hex_decode_lower(encoded)?;
    let mut pos = 0usize;
    let mut out = Vec::with_capacity(types.len());
    for &ty in types {
        out.push(decode_memcomparable_scalar(&bytes, &mut pos, ty)?);
    }
    if pos != bytes.len() {
        return Err(SqlError::SqlCodec("trailing bytes in composite key".into()));
    }
    Ok(out)
}

// ============================================================================
// Row & Column payload encoding (SYNC / LOCL / MEMO / CRDT)
// ============================================================================

/// Encoded row payload for SYNC / LOCL / MEMO tables: map from ColumnId -> SqlValue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncodedRow {
    pub cols: Vec<(ColumnId, SqlValue)>,
}

pub fn encode_row_payload(cols: &[(ColumnId, SqlValue)]) -> SqlResult<Vec<u8>> {
    let bytes = postcard::to_allocvec(&EncodedRow {
        cols: cols.to_vec(),
    })
    .map_err(|e| SqlError::SqlCodec(format!("row encode failed: {e}")))?;
    validate_value_limit(bytes.len(), DEFAULT_MAX_VALUE_BYTES)?;
    Ok(bytes)
}

pub fn decode_row_payload(bytes: &[u8]) -> SqlResult<Vec<(ColumnId, SqlValue)>> {
    let row: EncodedRow = postcard::from_bytes(bytes)
        .map_err(|e| SqlError::SqlCodec(format!("row decode failed: {e}")))?;
    Ok(row.cols)
}

pub fn encode_col_value(val: &SqlValue) -> SqlResult<Vec<u8>> {
    let bytes = postcard::to_allocvec(val)
        .map_err(|e| SqlError::SqlCodec(format!("column encode failed: {e}")))?;
    validate_value_limit(bytes.len(), DEFAULT_MAX_VALUE_BYTES)?;
    Ok(bytes)
}

pub fn decode_col_value(bytes: &[u8]) -> SqlResult<SqlValue> {
    postcard::from_bytes(bytes)
        .map_err(|e| SqlError::SqlCodec(format!("column decode failed: {e}")))
}

/// Payload stored in crdt:t/<tid>/r/<pk_ord>/c/00000000 to mark row existence.
pub const ROW_PRESENCE_VALUE: &[u8] = &[1u8];

// ============================================================================
// JSON <-> y-octo Recursive Diff Codec (T-SQL-KEY-07, T-SQL-DOCS-01..05)
// ============================================================================

/// Derive a deterministic non-zero y-octo client ID from a PeerId and an optional salt.
pub fn peer_to_yjs_client_id<P: PeerId>(peer: &P, salt: u64) -> u64 {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"slfdb-sql-yjs-client-v1:");
    hasher.update(peer.as_canonical_bytes());
    hasher.update(&salt.to_be_bytes());
    let h = hasher.finalize();
    let id = u64::from_le_bytes(h.as_bytes()[0..8].try_into().unwrap()) & 0x001F_FFFF_FFFF_FFFF;
    if id == 0 { 1 } else { id }
}

/// Encode a fresh JSON value into a new y_octo::Doc V1 binary update mounted at DOCS_ROOT_KEY.
pub fn json_to_new_yjs_doc(json: &JsonValue, client_id: u64) -> SqlResult<Vec<u8>> {
    let doc = y_octo::Doc::with_client(client_id);
    let mut root = doc
        .get_or_create_map(DOCS_ROOT_KEY)
        .map_err(|e| SqlError::SqlCodec(format!("y-octo root map error: {e}")))?;
    apply_root_json_diff(&doc, &mut root, json)?;
    let bytes = doc
        .encode_update_v1()
        .map_err(|e| SqlError::SqlCodec(format!("y-octo encode error: {e}")))?;
    validate_value_limit(bytes.len(), DEFAULT_MAX_VALUE_BYTES)?;
    Ok(bytes)
}

/// Apply a recursive JSON diff onto an existing Yjs V1 document binary and return
/// ONLY the minimal incremental Yjs V1 delta update (plus the full merged doc bytes for RYOW).
pub fn diff_json_to_yjs_update(
    existing_doc_bytes: Option<&[u8]>,
    new_json: &JsonValue,
    client_id: u64,
) -> SqlResult<(Vec<u8>, Vec<u8>)> {
    let doc = match existing_doc_bytes {
        Some(bytes) if !bytes.is_empty() => {
            slfdb_core::validate_doc_update(bytes)?;
            let opts = y_octo::DocOptions::new().with_client_id(client_id);
            y_octo::Doc::try_from_binary_v1_with_options(bytes, opts)
                .map_err(|e| SqlError::SqlCodec(format!("y-octo decode error: {e}")))?
        }
        _ => y_octo::Doc::with_client(client_id),
    };

    let before_sv = doc.get_state_vector();
    let mut root = doc
        .get_or_create_map(DOCS_ROOT_KEY)
        .map_err(|e| SqlError::SqlCodec(format!("y-octo root map error: {e}")))?;
    apply_root_json_diff(&doc, &mut root, new_json)?;

    let delta = doc
        .encode_state_as_update_v1(&before_sv)
        .map_err(|e| SqlError::SqlCodec(format!("y-octo delta encode error: {e}")))?;
    let full = doc
        .encode_update_v1()
        .map_err(|e| SqlError::SqlCodec(format!("y-octo full encode error: {e}")))?;

    validate_value_limit(delta.len(), DEFAULT_MAX_VALUE_BYTES)?;
    validate_value_limit(full.len(), DEFAULT_MAX_VALUE_BYTES)?;
    Ok((delta, full))
}

/// Decode a Yjs V1 binary document mounted at DOCS_ROOT_KEY back into serde_json::Value.
pub fn yjs_doc_to_json(doc_bytes: &[u8]) -> SqlResult<JsonValue> {
    slfdb_core::validate_doc_update(doc_bytes)?;
    let doc = y_octo::Doc::try_from_binary_v1(doc_bytes)
        .map_err(|e| SqlError::SqlCodec(format!("y-octo decode error: {e}")))?;
    let root = doc
        .get_or_create_map(DOCS_ROOT_KEY)
        .map_err(|e| SqlError::SqlCodec(format!("y-octo root map error: {e}")))?;
    if root.len() == 1 {
        if let Some(val) = root.get(DOCS_SCALAR_KEY) {
            return Ok(yvalue_to_json(&val));
        }
    }
    Ok(ymap_to_json(&root))
}

fn apply_root_json_diff(
    doc: &y_octo::Doc,
    root: &mut y_octo::Map,
    new_json: &JsonValue,
) -> SqlResult<()> {
    match new_json {
        JsonValue::Object(obj) => {
            if root.contains_key(DOCS_SCALAR_KEY) {
                root.remove(DOCS_SCALAR_KEY);
            }
            diff_json_object_into_ymap(doc, root, obj)
        }
        other => {
            let old_keys: Vec<String> = root.keys().collect();
            for k in old_keys {
                if k != DOCS_SCALAR_KEY {
                    root.remove(&k);
                }
            }
            diff_map_entry(doc, root, DOCS_SCALAR_KEY, other)
        }
    }
}

fn diff_json_object_into_ymap(
    doc: &y_octo::Doc,
    map: &mut y_octo::Map,
    new_obj: &serde_json::Map<String, JsonValue>,
) -> SqlResult<()> {
    let existing_keys: Vec<String> = map.keys().collect();
    for k in existing_keys {
        if !new_obj.contains_key(&k) {
            map.remove(&k);
        }
    }
    for (k, v) in new_obj {
        diff_map_entry(doc, map, k, v)?;
    }
    Ok(())
}

fn diff_map_entry(
    doc: &y_octo::Doc,
    map: &mut y_octo::Map,
    key: &str,
    new_val: &JsonValue,
) -> SqlResult<()> {
    match (map.get(key), new_val) {
        (Some(y_octo::Value::Map(mut child_map)), JsonValue::Object(child_obj)) => {
            diff_json_object_into_ymap(doc, &mut child_map, child_obj)
        }
        (Some(y_octo::Value::Text(mut child_text)), JsonValue::String(new_s)) => {
            diff_string_into_ytext(&mut child_text, new_s)
        }
        (Some(y_octo::Value::Array(mut child_arr)), JsonValue::Array(new_arr)) => {
            diff_json_array_into_yarray(doc, &mut child_arr, new_arr)
        }
        (Some(y_octo::Value::Any(old_any)), primitive)
            if matches!(
                primitive,
                JsonValue::Null | JsonValue::Bool(_) | JsonValue::Number(_)
            ) =>
        {
            if json_primitives_equal(&yany_to_json(&old_any), primitive) {
                Ok(())
            } else {
                let yv = json_to_yvalue(doc, primitive)?;
                map.insert(key.to_string(), yv)
                    .map_err(|e| SqlError::SqlCodec(format!("y-octo map insert error: {e}")))
            }
        }
        _ => {
            let yv = json_to_yvalue(doc, new_val)?;
            map.insert(key.to_string(), yv)
                .map_err(|e| SqlError::SqlCodec(format!("y-octo map insert error: {e}")))
        }
    }
}

fn json_primitives_equal(a: &JsonValue, b: &JsonValue) -> bool {
    match (a, b) {
        (JsonValue::Null, JsonValue::Null) => true,
        (JsonValue::Bool(x), JsonValue::Bool(y)) => x == y,
        (JsonValue::Number(x), JsonValue::Number(y)) => {
            if let (Some(xi), Some(yi)) = (x.as_i64(), y.as_i64()) {
                xi == yi
            } else if let (Some(xu), Some(yu)) = (x.as_u64(), y.as_u64()) {
                xu == yu
            } else if let (Some(xf), Some(yf)) = (x.as_f64(), y.as_f64()) {
                xf.to_bits() == yf.to_bits()
            } else {
                false
            }
        }
        _ => false,
    }
}

/// Minimal edit-distance diff for y_octo::Text using UTF-16 code unit offsets.
fn diff_string_into_ytext(text: &mut y_octo::Text, new_str: &str) -> SqlResult<()> {
    let old_str = text.to_string();
    if old_str == new_str {
        return Ok(());
    }

    let old_chars: Vec<char> = old_str.chars().collect();
    let new_chars: Vec<char> = new_str.chars().collect();

    let mut prefix = 0usize;
    let min_len = old_chars.len().min(new_chars.len());
    while prefix < min_len && old_chars[prefix] == new_chars[prefix] {
        prefix += 1;
    }

    let mut suffix = 0usize;
    while suffix < (old_chars.len() - prefix)
        && suffix < (new_chars.len() - prefix)
        && old_chars[old_chars.len() - 1 - suffix] == new_chars[new_chars.len() - 1 - suffix]
    {
        suffix += 1;
    }

    let utf16_prefix: u64 = old_chars[..prefix]
        .iter()
        .map(|c| c.len_utf16() as u64)
        .sum();

    let old_mid = &old_chars[prefix..old_chars.len() - suffix];
    let new_mid = &new_chars[prefix..new_chars.len() - suffix];

    if old_mid.is_empty() {
        let ins: String = new_mid.iter().collect();
        return text
            .insert(utf16_prefix, ins)
            .map_err(|e| SqlError::SqlCodec(format!("y-octo text insert error: {e}")));
    }
    if new_mid.is_empty() {
        let del_utf16: u64 = old_mid.iter().map(|c| c.len_utf16() as u64).sum();
        return text
            .remove(utf16_prefix, del_utf16)
            .map_err(|e| SqlError::SqlCodec(format!("y-octo text remove error: {e}")));
    }

    if old_mid.len().saturating_mul(new_mid.len()) <= 250_000 {
        let lcs_pairs = lcs_indices(old_mid, new_mid, |a, b| a == b);
        let mut cursor_utf16 = utf16_prefix;
        let mut oi = 0usize;
        let mut ni = 0usize;

        for (match_o, match_n) in lcs_pairs
            .into_iter()
            .chain(std::iter::once((old_mid.len(), new_mid.len())))
        {
            if match_o > oi {
                let del_utf16: u64 = old_mid[oi..match_o]
                    .iter()
                    .map(|c| c.len_utf16() as u64)
                    .sum();
                text.remove(cursor_utf16, del_utf16)
                    .map_err(|e| SqlError::SqlCodec(format!("y-octo text remove error: {e}")))?;
            }
            if match_n > ni {
                let ins: String = new_mid[ni..match_n].iter().collect();
                let ins_utf16: u64 = new_mid[ni..match_n]
                    .iter()
                    .map(|c| c.len_utf16() as u64)
                    .sum();
                text.insert(cursor_utf16, ins)
                    .map_err(|e| SqlError::SqlCodec(format!("y-octo text insert error: {e}")))?;
                cursor_utf16 += ins_utf16;
            }
            if match_o < old_mid.len() {
                cursor_utf16 += old_mid[match_o].len_utf16() as u64;
                oi = match_o + 1;
                ni = match_n + 1;
            }
        }
        Ok(())
    } else {
        let del_utf16: u64 = old_mid.iter().map(|c| c.len_utf16() as u64).sum();
        text.remove(utf16_prefix, del_utf16)
            .map_err(|e| SqlError::SqlCodec(format!("y-octo text remove error: {e}")))?;
        let ins: String = new_mid.iter().collect();
        text.insert(utf16_prefix, ins)
            .map_err(|e| SqlError::SqlCodec(format!("y-octo text insert error: {e}")))?;
        Ok(())
    }
}

fn extract_block_id(val: &JsonValue) -> Option<String> {
    let obj = val.as_object()?;
    match obj.get("id")? {
        JsonValue::String(s) => Some(format!("s:{s}")),
        JsonValue::Number(n) => Some(format!("n:{n}")),
        _ => None,
    }
}

fn extract_unique_block_ids(items: &[JsonValue]) -> Option<Vec<String>> {
    if items.is_empty() {
        return Some(Vec::new());
    }
    let mut ids = Vec::with_capacity(items.len());
    let mut seen = HashSet::with_capacity(items.len());
    for item in items {
        let id = extract_block_id(item)?;
        if !seen.insert(id.clone()) {
            return None;
        }
        ids.push(id);
    }
    Some(ids)
}

fn diff_json_array_into_yarray(
    doc: &y_octo::Doc,
    arr: &mut y_octo::Array,
    new_items: &[JsonValue],
) -> SqlResult<()> {
    let old_values: Vec<y_octo::Value> = arr.iter().collect();
    let old_json: Vec<JsonValue> = old_values.iter().map(yvalue_to_json).collect();

    if old_json == new_items {
        return Ok(());
    }

    let old_block_ids = extract_unique_block_ids(&old_json);
    let new_block_ids = extract_unique_block_ids(new_items);

    if let (Some(old_ids), Some(new_ids)) = (old_block_ids, new_block_ids) {
        if !old_ids.is_empty() || !new_ids.is_empty() {
            let lcs_pairs = lcs_indices(&old_ids, &new_ids, |a, b| a == b);

            for &(oi, ni) in &lcs_pairs {
                if let (Some(y_octo::Value::Map(mut block_map)), Some(new_obj)) =
                    (arr.get(oi as u64), new_items[ni].as_object())
                {
                    diff_json_object_into_ymap(doc, &mut block_map, new_obj)?;
                }
            }

            let kept_old: HashSet<usize> = lcs_pairs.iter().map(|(oi, _)| *oi).collect();
            for oi in (0..old_ids.len()).rev() {
                if !kept_old.contains(&oi) {
                    arr.remove(oi as u64, 1)
                        .map_err(|e| SqlError::SqlCodec(format!("y-octo array remove error: {e}")))?;
                }
            }

            let kept_new: HashSet<usize> = lcs_pairs.iter().map(|(_, ni)| *ni).collect();
            for (ni, item) in new_items.iter().enumerate() {
                if !kept_new.contains(&ni) {
                    let yv = json_to_yvalue(doc, item)?;
                    arr.insert(ni as u64, yv)
                        .map_err(|e| SqlError::SqlCodec(format!("y-octo array insert error: {e}")))?;
                }
            }
            return Ok(());
        }
    }

    if old_json.len().saturating_mul(new_items.len()) <= 100_000 {
        let lcs_pairs = lcs_indices(&old_json, new_items, |a, b| a == b);
        let kept_old: HashSet<usize> = lcs_pairs.iter().map(|(oi, _)| *oi).collect();
        for oi in (0..old_json.len()).rev() {
            if !kept_old.contains(&oi) {
                arr.remove(oi as u64, 1)
                    .map_err(|e| SqlError::SqlCodec(format!("y-octo array remove error: {e}")))?;
            }
        }
        let kept_new: HashSet<usize> = lcs_pairs.iter().map(|(_, ni)| *ni).collect();
        for (ni, item) in new_items.iter().enumerate() {
            if !kept_new.contains(&ni) {
                let yv = json_to_yvalue(doc, item)?;
                arr.insert(ni as u64, yv)
                    .map_err(|e| SqlError::SqlCodec(format!("y-octo array insert error: {e}")))?;
            }
        }
    } else {
        let mut p = 0usize;
        let min_len = old_json.len().min(new_items.len());
        while p < min_len && old_json[p] == new_items[p] {
            p += 1;
        }
        let mut s = 0usize;
        while s < (old_json.len() - p)
            && s < (new_items.len() - p)
            && old_json[old_json.len() - 1 - s] == new_items[new_items.len() - 1 - s]
        {
            s += 1;
        }
        let del_len = (old_json.len() - p - s) as u64;
        if del_len > 0 {
            arr.remove(p as u64, del_len)
                .map_err(|e| SqlError::SqlCodec(format!("y-octo array remove error: {e}")))?;
        }
        for (offset, item) in new_items[p..new_items.len() - s].iter().enumerate() {
            let yv = json_to_yvalue(doc, item)?;
            arr.insert((p + offset) as u64, yv)
                .map_err(|e| SqlError::SqlCodec(format!("y-octo array insert error: {e}")))?;
        }
    }
    Ok(())
}

fn lcs_indices<T, F>(a: &[T], b: &[T], eq: F) -> Vec<(usize, usize)>
where
    F: Fn(&T, &T) -> bool,
{
    let n = a.len();
    let m = b.len();
    let mut dp = vec![vec![0u32; m + 1]; n + 1];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            if eq(&a[i], &b[j]) {
                dp[i][j] = dp[i + 1][j + 1] + 1;
            } else {
                dp[i][j] = dp[i + 1][j].max(dp[i][j + 1]);
            }
        }
    }
    let mut pairs = Vec::with_capacity(dp[0][0] as usize);
    let (mut i, mut j) = (0, 0);
    while i < n && j < m {
        if eq(&a[i], &b[j]) {
            pairs.push((i, j));
            i += 1;
            j += 1;
        } else if dp[i + 1][j] >= dp[i][j + 1] {
            i += 1;
        } else {
            j += 1;
        }
    }
    pairs
}

fn json_to_yvalue(doc: &y_octo::Doc, val: &JsonValue) -> SqlResult<y_octo::Value> {
    match val {
        JsonValue::Null => Ok(y_octo::Value::Any(y_octo::Any::Null)),
        JsonValue::Bool(b) => Ok(y_octo::Value::Any(if *b {
            y_octo::Any::True
        } else {
            y_octo::Any::False
        })),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                if let Ok(i32_v) = i32::try_from(i) {
                    Ok(y_octo::Value::Any(y_octo::Any::Integer(i32_v)))
                } else {
                    Ok(y_octo::Value::Any(y_octo::Any::BigInt64(i)))
                }
            } else if let Some(u) = n.as_u64() {
                if let Ok(i32_v) = i32::try_from(u) {
                    Ok(y_octo::Value::Any(y_octo::Any::Integer(i32_v)))
                } else if let Ok(i64_v) = i64::try_from(u) {
                    Ok(y_octo::Value::Any(y_octo::Any::BigInt64(i64_v)))
                } else {
                    Ok(y_octo::Value::Any(y_octo::Any::Float64((u as f64).into())))
                }
            } else if let Some(f) = n.as_f64() {
                Ok(y_octo::Value::Any(y_octo::Any::Float64(f.into())))
            } else {
                Err(SqlError::SqlCodec(format!("unsupported JSON number {n}")))
            }
        }
        JsonValue::String(s) => {
            let mut t = doc
                .create_text()
                .map_err(|e| SqlError::SqlCodec(format!("y-octo create_text error: {e}")))?;
            if !s.is_empty() {
                t.insert(0, s.as_str())
                    .map_err(|e| SqlError::SqlCodec(format!("y-octo text insert error: {e}")))?;
            }
            Ok(y_octo::Value::Text(t))
        }
        JsonValue::Array(items) => {
            let mut a = doc
                .create_array()
                .map_err(|e| SqlError::SqlCodec(format!("y-octo create_array error: {e}")))?;
            for item in items {
                let yv = json_to_yvalue(doc, item)?;
                a.push(yv)
                    .map_err(|e| SqlError::SqlCodec(format!("y-octo array push error: {e}")))?;
            }
            Ok(y_octo::Value::Array(a))
        }
        JsonValue::Object(obj) => {
            let mut m = doc
                .create_map()
                .map_err(|e| SqlError::SqlCodec(format!("y-octo create_map error: {e}")))?;
            for (k, v) in obj {
                let yv = json_to_yvalue(doc, v)?;
                m.insert(k.clone(), yv)
                    .map_err(|e| SqlError::SqlCodec(format!("y-octo map insert error: {e}")))?;
            }
            Ok(y_octo::Value::Map(m))
        }
    }
}

fn ymap_to_json(map: &y_octo::Map) -> JsonValue {
    let mut out = serde_json::Map::new();
    let mut entries: Vec<(String, y_octo::Value)> = map.iter().collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    for (k, v) in entries {
        out.insert(k, yvalue_to_json(&v));
    }
    JsonValue::Object(out)
}

fn yvalue_to_json(val: &y_octo::Value) -> JsonValue {
    match val {
        y_octo::Value::Any(any) => yany_to_json(any),
        y_octo::Value::Text(t) => JsonValue::String(t.to_string()),
        y_octo::Value::Map(m) => ymap_to_json(m),
        y_octo::Value::Array(a) => JsonValue::Array(a.iter().map(|v| yvalue_to_json(&v)).collect()),
        _ => JsonValue::Null,
    }
}

fn yany_to_json(any: &y_octo::Any) -> JsonValue {
    match any {
        y_octo::Any::Undefined | y_octo::Any::Null => JsonValue::Null,
        y_octo::Any::True => JsonValue::Bool(true),
        y_octo::Any::False => JsonValue::Bool(false),
        y_octo::Any::Integer(i) => JsonValue::Number((*i).into()),
        y_octo::Any::BigInt64(i) => JsonValue::Number((*i).into()),
        y_octo::Any::Float32(f) => serde_json::Number::from_f64(f.0 as f64)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        y_octo::Any::Float64(f) => serde_json::Number::from_f64(f.0)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        y_octo::Any::String(s) => JsonValue::String(s.clone()),
        y_octo::Any::Array(arr) => JsonValue::Array(arr.iter().map(yany_to_json).collect()),
        y_octo::Any::Object(obj) => {
            let mut m = serde_json::Map::new();
            for (k, v) in obj.iter() {
                m.insert(k.clone(), yany_to_json(v));
            }
            JsonValue::Object(m)
        }
        y_octo::Any::Binary(b) => {
            JsonValue::Array(b.iter().map(|x| JsonValue::Number((*x).into())).collect())
        }
    }
}
