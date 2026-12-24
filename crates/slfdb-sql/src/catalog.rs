use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::sql::sqlparser::ast::{
    AlterTableOperation, ColumnOption, CreateIndex, CreateTable, CreateTableOptions,
    DataType as SqlParserDataType, Expr as SqlExpr, Ident, ObjectName, ObjectNamePart,
    RenameTableNameKind, SqlOption, TableConstraint, Value as SqlParserValue,
};
use serde::{Deserialize, Serialize};
use slfdb_core::{
    CrdtPolicy, Key, KeyPrefix, KeyPrefixFilter, PeerId, RecordValue, StoredRecord,
    ValueOrTombstone,
};
use slfdb_store::{KvStore, ReadTxn};

use crate::codec::{ColumnId, IndexId, SqlType, SqlValue, TableId, TableType, format_tid};
use crate::error::{SqlError, SqlResult};

pub const SYNCED_CATALOG_PREFIX: &str = "crdt:sql/catalog/t/";
pub const LOCAL_CATALOG_PREFIX: &str = "locl:sql/catalog/t/";
pub const LOCAL_INDEX_META_PREFIX: &str = "locl:sql/indexes/t/";
pub const HIDDEN_PK_COL_NAME: &str = "__slfdb_rowid";
pub const CURRENT_SQL_READER_VERSION: u32 = 1;

fn default_reader_version() -> u32 {
    CURRENT_SQL_READER_VERSION
}

/// Normalized SQL identifier: unquoted identifiers are lowercased; quoted ones preserve exact text.
pub fn normalize_ident(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

pub fn normalize_object_name(name: &ObjectName) -> SqlResult<String> {
    let parts: Vec<String> = name
        .0
        .iter()
        .filter_map(|p| match p {
            ObjectNamePart::Identifier(id) => Some(normalize_ident(id)),
            ObjectNamePart::Function(_) => None,
        })
        .collect();
    if parts.is_empty() {
        return Err(SqlError::InvalidDdl("empty object name".into()));
    }
    Ok(parts.last().unwrap().clone())
}

/// Deterministic TableId derived from canonical table name so offline nodes creating
/// the same table converge to the same tid.
pub fn derive_table_id(canonical_name: &str, salt: u32) -> TableId {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"slfdb-sql-tid-v1:");
    hasher.update(canonical_name.as_bytes());
    if salt > 0 {
        hasher.update(&salt.to_be_bytes());
    }
    let h = hasher.finalize();
    let raw = u32::from_be_bytes(h.as_bytes()[0..4].try_into().unwrap());
    if raw == 0 { 1 } else { raw }
}

/// Deterministic non-zero ColumnId derived from (tid, canonical_col_name, optional salt)
/// via BLAKE3 so offline nodes adding distinct or identical columns converge without collisions.
pub fn derive_column_id(tid: TableId, canonical_col_name: &str, salt: u32) -> ColumnId {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"slfdb-sql-cid-v1:");
    hasher.update(&tid.to_be_bytes());
    hasher.update(canonical_col_name.as_bytes());
    if salt > 0 {
        hasher.update(&salt.to_be_bytes());
    }
    let h = hasher.finalize();
    let raw = u32::from_be_bytes(h.as_bytes()[0..4].try_into().unwrap());
    if raw == 0 { 1 } else { raw }
}

/// Allocate a collision-free deterministic ColumnId skipping 0 and any occupied live/dropped cids.
pub fn allocate_column_id(
    tid: TableId,
    canonical_col_name: &str,
    occupied_cids: &BTreeSet<ColumnId>,
) -> SqlResult<ColumnId> {
    let mut salt = 0u32;
    loop {
        let candidate = derive_column_id(tid, canonical_col_name, salt);
        if candidate != crate::codec::ROW_PRESENCE_CID && !occupied_cids.contains(&candidate) {
            return Ok(candidate);
        }
        salt = salt
            .checked_add(1)
            .ok_or_else(|| SqlError::InvalidDdl("exhausted column id salt space".into()))?;
    }
}

pub fn catalog_key(table_type: TableType, tid: TableId) -> Key {
    let prefix = if table_type.is_synced() {
        KeyPrefix::Crdt
    } else {
        KeyPrefix::Locl
    };
    Key::new(prefix, format!("sql/catalog/t/{}", format_tid(tid))).expect("valid catalog key")
}

pub fn local_index_meta_key(tid: TableId) -> Key {
    Key::new(
        KeyPrefix::Locl,
        format!("sql/indexes/t/{}", format_tid(tid)),
    )
    .expect("valid index meta key")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlColumn {
    pub cid: ColumnId,
    pub name: String,
    pub sql_type: SqlType,
    pub nullable: bool,
    pub default_expr: Option<String>,
    pub is_pk: bool,
    pub hidden: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDef {
    pub idx_id: IndexId,
    pub name: String,
    pub column_ids: Vec<ColumnId>,
    pub unique: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalTableIndexes {
    pub next_idx_id: IndexId,
    pub indexes: Vec<IndexDef>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchema {
    pub tid: TableId,
    pub name: String,
    pub table_type: TableType,
    pub crdt_policy: Option<CrdtPolicy>,
    pub columns: Vec<SqlColumn>,
    pub pk_columns: Vec<ColumnId>,
    pub next_cid: ColumnId,
    pub has_hidden_pk: bool,
    pub schema_version: u64,
    #[serde(default)]
    pub dropped_cids: BTreeSet<ColumnId>,
    #[serde(default = "default_reader_version")]
    pub min_reader_version: u32,
}

/// Details of an irreconcilable MV-Register schema conflict for a synced table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaConflictInfo {
    pub table_name: String,
    pub tid: TableId,
    pub reason: String,
    pub variants: Vec<TableSchema>,
}

impl TableSchema {
    /// Canonical equality check used for offline concurrent CREATE TABLE convergence.
    pub fn structurally_compatible(&self, other: &TableSchema) -> bool {
        self.tid == other.tid
            && self.name == other.name
            && self.table_type == other.table_type
            && self.crdt_policy == other.crdt_policy
            && self.columns == other.columns
            && self.pk_columns == other.pk_columns
            && self.has_hidden_pk == other.has_hidden_pk
            && self.dropped_cids == other.dropped_cids
    }

    /// Return an error if this schema requires a newer SQL engine reader version.
    pub fn check_reader_version(&self) -> SqlResult<()> {
        if self.min_reader_version > CURRENT_SQL_READER_VERSION {
            return Err(SqlError::SchemaVersionTooNew {
                table: self.name.clone(),
                required: self.min_reader_version,
                current: CURRENT_SQL_READER_VERSION,
            });
        }
        Ok(())
    }

    /// Set of all ColumnIds currently live or previously dropped in this table.
    pub fn occupied_cids(&self) -> BTreeSet<ColumnId> {
        let mut set = self.dropped_cids.clone();
        for c in &self.columns {
            set.insert(c.cid);
        }
        set
    }

    pub fn crdt_policy_or_default(&self) -> CrdtPolicy {
        self.crdt_policy.unwrap_or(CrdtPolicy::Lww)
    }

    pub fn visible_columns(&self) -> impl Iterator<Item = &SqlColumn> {
        self.columns.iter().filter(|c| !c.hidden)
    }

    pub fn visible_column_indices(&self) -> Vec<usize> {
        self.columns
            .iter()
            .enumerate()
            .filter_map(|(i, c)| (!c.hidden).then_some(i))
            .collect()
    }

    pub fn arrow_schema(&self) -> SchemaRef {
        let fields: Vec<Field> = self
            .visible_columns()
            .map(|c| Field::new(&c.name, c.sql_type.to_arrow(), c.nullable))
            .collect();
        Arc::new(Schema::new(fields))
    }

    pub fn column_by_name(&self, name: &str) -> Option<&SqlColumn> {
        self.columns.iter().find(|c| c.name == name)
    }

    pub fn column_by_cid(&self, cid: ColumnId) -> Option<&SqlColumn> {
        self.columns.iter().find(|c| c.cid == cid)
    }

    pub fn pk_types(&self) -> Vec<SqlType> {
        self.pk_columns
            .iter()
            .map(|cid| {
                self.column_by_cid(*cid)
                    .expect("pk column must exist")
                    .sql_type
            })
            .collect()
    }

    pub fn docs_json_column(&self) -> Option<&SqlColumn> {
        if self.table_type != TableType::Docs {
            return None;
        }
        self.columns.iter().find(|c| !c.is_pk)
    }

    /// Evaluate a column's default value (or Null if none).
    pub fn eval_default(&self, col: &SqlColumn) -> SqlResult<SqlValue> {
        let Some(ref raw) = col.default_expr else {
            return Ok(SqlValue::Null);
        };
        eval_literal_default_expr(raw, col.sql_type)
    }
}

pub fn eval_literal_default_expr(raw: &str, target_type: SqlType) -> SqlResult<SqlValue> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("NULL") {
        return Ok(SqlValue::Null);
    }
    if trimmed.eq_ignore_ascii_case("TRUE") {
        return SqlValue::Bool(true).cast_to(target_type);
    }
    if trimmed.eq_ignore_ascii_case("FALSE") {
        return SqlValue::Bool(false).cast_to(target_type);
    }
    if trimmed.starts_with("'") && trimmed.ends_with("'") && trimmed.len() >= 2 {
        let inner = &trimmed[1..trimmed.len() - 1].replace("''", "'");
        return SqlValue::Text(inner.clone()).cast_to(target_type);
    }
    if let Ok(i) = trimmed.parse::<i64>() {
        return SqlValue::Int64(i).cast_to(target_type);
    }
    if let Ok(f) = trimmed.parse::<f64>() {
        return SqlValue::Float64(f).cast_to(target_type);
    }
    Err(SqlError::InvalidDdl(format!(
        "unsupported DEFAULT expression '{raw}'"
    )))
}

pub fn map_sql_data_type(dt: &SqlParserDataType) -> SqlResult<SqlType> {
    match dt {
        SqlParserDataType::Boolean | SqlParserDataType::Bool => Ok(SqlType::Bool),
        SqlParserDataType::TinyInt(_) | SqlParserDataType::Int8(_) => Ok(SqlType::Int8),
        SqlParserDataType::SmallInt(_)
        | SqlParserDataType::Int2(_)
        | SqlParserDataType::Int16 => Ok(SqlType::Int16),
        SqlParserDataType::Int(_)
        | SqlParserDataType::Integer(_)
        | SqlParserDataType::Int4(_)
        | SqlParserDataType::Int32
        | SqlParserDataType::MediumInt(_) => Ok(SqlType::Int32),
        SqlParserDataType::BigInt(_)
        | SqlParserDataType::Int64
        | SqlParserDataType::Signed
        | SqlParserDataType::SignedInteger => Ok(SqlType::Int64),
        SqlParserDataType::UTinyInt
        | SqlParserDataType::TinyIntUnsigned(_)
        | SqlParserDataType::UInt8 => Ok(SqlType::UInt8),
        SqlParserDataType::USmallInt
        | SqlParserDataType::SmallIntUnsigned(_)
        | SqlParserDataType::Int2Unsigned(_)
        | SqlParserDataType::UInt16 => Ok(SqlType::UInt16),
        SqlParserDataType::UInt32
        | SqlParserDataType::IntUnsigned(_)
        | SqlParserDataType::Int4Unsigned(_)
        | SqlParserDataType::IntegerUnsigned(_) => Ok(SqlType::UInt32),
        SqlParserDataType::UBigInt
        | SqlParserDataType::BigIntUnsigned(_)
        | SqlParserDataType::Int8Unsigned(_)
        | SqlParserDataType::UInt64
        | SqlParserDataType::Unsigned
        | SqlParserDataType::UnsignedInteger => Ok(SqlType::UInt64),
        SqlParserDataType::Float4 | SqlParserDataType::Float32 | SqlParserDataType::Real => {
            Ok(SqlType::Float32)
        }
        SqlParserDataType::Float(_)
        | SqlParserDataType::Float8
        | SqlParserDataType::Float64
        | SqlParserDataType::Double(_)
        | SqlParserDataType::DoublePrecision
        | SqlParserDataType::Numeric(_)
        | SqlParserDataType::Decimal(_) => Ok(SqlType::Float64),
        SqlParserDataType::Date | SqlParserDataType::Date32 => Ok(SqlType::Date32),
        SqlParserDataType::Timestamp(_, _)
        | SqlParserDataType::TimestampNtz(_)
        | SqlParserDataType::Datetime(_) => Ok(SqlType::TimestampMicros),
        SqlParserDataType::Uuid => Ok(SqlType::Uuid),
        SqlParserDataType::Text
        | SqlParserDataType::TinyText
        | SqlParserDataType::MediumText
        | SqlParserDataType::LongText
        | SqlParserDataType::String(_)
        | SqlParserDataType::Varchar(_)
        | SqlParserDataType::CharVarying(_)
        | SqlParserDataType::CharacterVarying(_)
        | SqlParserDataType::Char(_)
        | SqlParserDataType::Character(_)
        | SqlParserDataType::Nvarchar(_)
        | SqlParserDataType::Clob(_)
        | SqlParserDataType::CharLargeObject(_)
        | SqlParserDataType::CharacterLargeObject(_) => Ok(SqlType::Text),
        SqlParserDataType::Binary(_)
        | SqlParserDataType::Varbinary(_)
        | SqlParserDataType::Blob(_)
        | SqlParserDataType::TinyBlob
        | SqlParserDataType::MediumBlob
        | SqlParserDataType::LongBlob
        | SqlParserDataType::Bytes(_)
        | SqlParserDataType::Bytea => Ok(SqlType::Binary),
        SqlParserDataType::JSON | SqlParserDataType::JSONB => Ok(SqlType::Json),
        SqlParserDataType::Custom(name, _) => {
            let norm = normalize_object_name(name)?.to_ascii_uppercase();
            match norm.as_str() {
                "JSON" | "JSONB" => Ok(SqlType::Json),
                "UUID" => Ok(SqlType::Uuid),
                "TEXT" | "STRING" | "VARCHAR" => Ok(SqlType::Text),
                "INT" | "INTEGER" | "INT4" | "INT32" => Ok(SqlType::Int32),
                "BIGINT" | "INT8" | "INT64" => Ok(SqlType::Int64),
                "SMALLINT" | "INT2" | "INT16" => Ok(SqlType::Int16),
                "TINYINT" => Ok(SqlType::Int8),
                "FLOAT" | "FLOAT4" | "FLOAT32" | "REAL" => Ok(SqlType::Float32),
                "DOUBLE" | "FLOAT8" | "FLOAT64" => Ok(SqlType::Float64),
                "BOOL" | "BOOLEAN" => Ok(SqlType::Bool),
                "BLOB" | "BYTEA" | "BINARY" => Ok(SqlType::Binary),
                "DATE" => Ok(SqlType::Date32),
                "TIMESTAMP" | "DATETIME" => Ok(SqlType::TimestampMicros),
                other => Err(SqlError::InvalidDdl(format!(
                    "unsupported column data type '{other}'"
                ))),
            }
        }
        other => Err(SqlError::InvalidDdl(format!(
            "unsupported column data type '{other}'"
        ))),
    }
}

fn extract_option_string(expr: &SqlExpr) -> SqlResult<String> {
    match expr {
        SqlExpr::Value(v) => match &v.value {
            SqlParserValue::SingleQuotedString(s) | SqlParserValue::DoubleQuotedString(s) => {
                Ok(s.clone())
            }
            other => Err(SqlError::InvalidDdl(format!(
                "expected string literal for table option, got {other}"
            ))),
        },
        SqlExpr::Identifier(id) => Ok(id.value.clone()),
        other => Err(SqlError::InvalidDdl(format!(
            "expected string literal for table option, got {other}"
        ))),
    }
}

/// Parse WITH (...) options from CREATE TABLE.
pub fn parse_create_table_options(
    options: &CreateTableOptions,
) -> SqlResult<(TableType, Option<CrdtPolicy>)> {
    let opts = match options {
        CreateTableOptions::None => return Ok((TableType::Sync, None)),
        CreateTableOptions::With(v) => v,
        other => {
            return Err(SqlError::InvalidDdl(format!(
                "unsupported table options syntax: {other}"
            )));
        }
    };

    let mut seen_keys = HashSet::new();
    let mut table_type: Option<TableType> = None;
    let mut policy: Option<CrdtPolicy> = None;

    for opt in opts {
        match opt {
            SqlOption::KeyValue { key, value } => {
                let k = key.value.to_ascii_lowercase();
                if !seen_keys.insert(k.clone()) {
                    return Err(SqlError::InvalidDdl(format!(
                        "duplicate table option '{k}'"
                    )));
                }
                let val_str = extract_option_string(value)?;
                match k.as_str() {
                    "type" => {
                        if val_str.trim().is_empty() {
                            return Err(SqlError::InvalidDdl(
                                "table option 'type' cannot be empty".into(),
                            ));
                        }
                        table_type = Some(TableType::parse_option(&val_str)?);
                    }
                    "policy" => {
                        let p = match val_str.trim().to_ascii_uppercase().as_str() {
                            "LWW" => CrdtPolicy::Lww,
                            "MV" | "MVREGISTER" | "MV_REGISTER" => CrdtPolicy::MvRegister,
                            other => {
                                return Err(SqlError::InvalidDdl(format!(
                                    "invalid CRDT policy '{other}'; expected 'LWW' or 'MV'"
                                )));
                            }
                        };
                        policy = Some(p);
                    }
                    unknown => {
                        return Err(SqlError::InvalidDdl(format!(
                            "unknown table option '{unknown}'"
                        )));
                    }
                }
            }
            other => {
                return Err(SqlError::InvalidDdl(format!(
                    "unsupported table option '{other}'"
                )));
            }
        }
    }

    let resolved_type = table_type.unwrap_or(TableType::Sync);
    if policy.is_some() && resolved_type != TableType::Crdt {
        return Err(SqlError::InvalidDdl(format!(
            "option 'policy' is only valid for CRDT tables, not {resolved_type}"
        )));
    }
    let resolved_policy = if resolved_type == TableType::Crdt {
        Some(policy.unwrap_or(CrdtPolicy::Lww))
    } else {
        None
    };

    Ok((resolved_type, resolved_policy))
}

/// Build a validated TableSchema from a parsed CREATE TABLE statement.
pub fn build_table_schema(ct: &CreateTable, existing_tids: &HashSet<TableId>) -> SqlResult<TableSchema> {
    let table_name = normalize_object_name(&ct.name)?;
    let (table_type, crdt_policy) = parse_create_table_options(&ct.table_options)?;

    if ct.columns.is_empty() {
        return Err(SqlError::InvalidDdl("CREATE TABLE requires at least one column".into()));
    }

    let mut salt = 0u32;
    let tid = loop {
        let candidate = derive_table_id(&table_name, salt);
        if !existing_tids.contains(&candidate) {
            break candidate;
        }
        salt = salt.saturating_add(1);
    };

    let mut columns = Vec::with_capacity(ct.columns.len() + 1);
    let mut seen_names = HashSet::new();
    let mut occupied_cids: BTreeSet<ColumnId> = BTreeSet::new();
    let mut inline_pk_cols: Vec<String> = Vec::new();

    for col_def in &ct.columns {
        let col_name = normalize_ident(&col_def.name);
        if col_name == HIDDEN_PK_COL_NAME {
            return Err(SqlError::InvalidDdl(format!(
                "column name '{HIDDEN_PK_COL_NAME}' is reserved"
            )));
        }
        if !seen_names.insert(col_name.clone()) {
            return Err(SqlError::DuplicateColumn(col_name));
        }

        let sql_type = map_sql_data_type(&col_def.data_type)?;
        let mut nullable = true;
        let mut is_pk = false;
        let mut default_expr: Option<String> = None;

        for opt_def in &col_def.options {
            match &opt_def.option {
                ColumnOption::NotNull => nullable = false,
                ColumnOption::Null => nullable = true,
                ColumnOption::PrimaryKey(_) => {
                    is_pk = true;
                    nullable = false;
                    inline_pk_cols.push(col_name.clone());
                }
                ColumnOption::Default(expr) => {
                    let s = expr.to_string();
                    eval_literal_default_expr(&s, sql_type)?;
                    default_expr = Some(s);
                }
                ColumnOption::Unique(_) | ColumnOption::Check(_) | ColumnOption::Comment(_) => {}
                _ => {}
            }
        }

        let cid = allocate_column_id(tid, &col_name, &occupied_cids)?;
        occupied_cids.insert(cid);

        columns.push(SqlColumn {
            cid,
            name: col_name,
            sql_type,
            nullable,
            default_expr,
            is_pk,
            hidden: false,
        });
    }

    if inline_pk_cols.len() > 1 {
        return Err(SqlError::InvalidDdl(
            "multiple PRIMARY KEY declarations; use table-level PRIMARY KEY (col1, col2)".into(),
        ));
    }

    let mut table_pk_cols: Option<Vec<String>> = None;
    for constraint in &ct.constraints {
        if let TableConstraint::PrimaryKey(pk) = constraint {
            if !inline_pk_cols.is_empty() || table_pk_cols.is_some() {
                return Err(SqlError::InvalidDdl(
                    "duplicate PRIMARY KEY declaration".into(),
                ));
            }
            if pk.columns.is_empty() {
                return Err(SqlError::InvalidDdl("PRIMARY KEY cannot be empty".into()));
            }
            let mut pk_names = Vec::with_capacity(pk.columns.len());
            let mut pk_seen = HashSet::new();
            for ic in &pk.columns {
                let col_name = match &ic.column.expr {
                    SqlExpr::Identifier(id) => normalize_ident(id),
                    other => {
                        return Err(SqlError::InvalidDdl(format!(
                            "PRIMARY KEY must reference column names, got {other}"
                        )));
                    }
                };
                if !pk_seen.insert(col_name.clone()) {
                    return Err(SqlError::InvalidDdl(format!(
                        "duplicate column '{col_name}' in PRIMARY KEY"
                    )));
                }
                if !seen_names.contains(&col_name) {
                    return Err(SqlError::ColumnNotFound(col_name));
                }
                pk_names.push(col_name);
            }
            table_pk_cols = Some(pk_names);
        }
    }

    let explicit_pk_names = if let Some(t_pk) = table_pk_cols {
        t_pk
    } else {
        inline_pk_cols
    };

    let mut pk_columns = Vec::new();
    let mut has_hidden_pk = false;

    if explicit_pk_names.is_empty() {
        if table_type == TableType::Docs {
            return Err(SqlError::InvalidDdl(
                "DOCS table requires an explicit PRIMARY KEY".into(),
            ));
        }
        let hidden_cid = allocate_column_id(tid, HIDDEN_PK_COL_NAME, &occupied_cids)?;
        occupied_cids.insert(hidden_cid);
        columns.push(SqlColumn {
            cid: hidden_cid,
            name: HIDDEN_PK_COL_NAME.to_string(),
            sql_type: SqlType::Uuid,
            nullable: false,
            default_expr: None,
            is_pk: true,
            hidden: true,
        });
        pk_columns.push(hidden_cid);
        has_hidden_pk = true;
    } else {
        for pk_name in &explicit_pk_names {
            let col = columns
                .iter_mut()
                .find(|c| c.name == *pk_name)
                .ok_or_else(|| SqlError::ColumnNotFound(pk_name.clone()))?;
            col.is_pk = true;
            col.nullable = false;
            pk_columns.push(col.cid);
        }
    }

    if table_type == TableType::Docs {
        let non_pk: Vec<&SqlColumn> = columns.iter().filter(|c| !c.is_pk).collect();
        if non_pk.len() != 1 {
            return Err(SqlError::InvalidDdl(format!(
                "DOCS table must have exactly 1 non-PK JSON column, found {}",
                non_pk.len()
            )));
        }
        if non_pk[0].sql_type != SqlType::Json {
            return Err(SqlError::InvalidDdl(format!(
                "DOCS table non-PK column '{}' must have type JSON, found {:?}",
                non_pk[0].name, non_pk[0].sql_type
            )));
        }
    }

    let next_cid = (columns.len() as u32).saturating_add(1);

    Ok(TableSchema {
        tid,
        name: table_name,
        table_type,
        crdt_policy,
        columns,
        pk_columns,
        next_cid,
        has_hidden_pk,
        schema_version: 1,
        dropped_cids: BTreeSet::new(),
        min_reader_version: CURRENT_SQL_READER_VERSION,
    })
}

/// Apply an ALTER TABLE operation to a cloned TableSchema, enforcing all invariants.
pub fn apply_alter_table_op(
    schema: &mut TableSchema,
    op: &AlterTableOperation,
    existing_table_names: &HashSet<String>,
) -> SqlResult<AlterEffect> {
    match op {
        AlterTableOperation::AddColumn {
            if_not_exists,
            column_def,
            ..
        } => {
            if schema.table_type == TableType::Docs {
                return Err(SqlError::InvalidDdl(
                    "ADD COLUMN is not allowed on DOCS tables (must keep PK + 1 JSON column)"
                        .into(),
                ));
            }
            let col_name = normalize_ident(&column_def.name);
            if schema.column_by_name(&col_name).is_some() {
                if *if_not_exists {
                    return Ok(AlterEffect::NoOp);
                }
                return Err(SqlError::DuplicateColumn(col_name));
            }
            let sql_type = map_sql_data_type(&column_def.data_type)?;
            let mut nullable = true;
            let mut default_expr: Option<String> = None;
            for opt_def in &column_def.options {
                match &opt_def.option {
                    ColumnOption::NotNull => nullable = false,
                    ColumnOption::Null => nullable = true,
                    ColumnOption::PrimaryKey(_) => {
                        return Err(SqlError::InvalidDdl(
                            "cannot add PRIMARY KEY column via ALTER TABLE".into(),
                        ));
                    }
                    ColumnOption::Default(expr) => {
                        let s = expr.to_string();
                        eval_literal_default_expr(&s, sql_type)?;
                        default_expr = Some(s);
                    }
                    _ => {}
                }
            }
            if !nullable && default_expr.is_none() {
                return Err(SqlError::InvalidDdl(format!(
                    "cannot add NOT NULL column '{col_name}' without DEFAULT value"
                )));
            }
            let occupied = schema.occupied_cids();
            let cid = allocate_column_id(schema.tid, &col_name, &occupied)?;
            schema.next_cid = schema.next_cid.saturating_add(1);
            schema.columns.push(SqlColumn {
                cid,
                name: col_name,
                sql_type,
                nullable,
                default_expr,
                is_pk: false,
                hidden: false,
            });
            schema.schema_version += 1;
            Ok(AlterEffect::Modified)
        }
        AlterTableOperation::DropColumn {
            column_names,
            if_exists,
            ..
        } => {
            if schema.table_type == TableType::Docs {
                return Err(SqlError::InvalidDdl(
                    "DROP COLUMN is not allowed on DOCS tables (must keep PK + 1 JSON column)"
                        .into(),
                ));
            }
            let mut dropped_cids = Vec::new();
            for ident in column_names {
                let col_name = normalize_ident(ident);
                let Some(pos) = schema.columns.iter().position(|c| c.name == col_name) else {
                    if *if_exists {
                        continue;
                    }
                    return Err(SqlError::ColumnNotFound(col_name));
                };
                if schema.columns[pos].is_pk {
                    return Err(SqlError::InvalidDdl(format!(
                        "cannot drop PRIMARY KEY column '{col_name}'"
                    )));
                }
                let removed = schema.columns.remove(pos);
                schema.dropped_cids.insert(removed.cid);
                dropped_cids.push(removed.cid);
            }
            if dropped_cids.is_empty() {
                Ok(AlterEffect::NoOp)
            } else {
                schema.schema_version += 1;
                Ok(AlterEffect::DroppedColumns(dropped_cids))
            }
        }
        AlterTableOperation::RenameColumn {
            old_column_name,
            new_column_name,
        } => {
            let old_name = normalize_ident(old_column_name);
            let new_name = normalize_ident(new_column_name);
            if old_name == new_name {
                return Ok(AlterEffect::NoOp);
            }
            if schema.column_by_name(&new_name).is_some() {
                return Err(SqlError::DuplicateColumn(new_name));
            }
            let col = schema
                .columns
                .iter_mut()
                .find(|c| c.name == old_name)
                .ok_or_else(|| SqlError::ColumnNotFound(old_name))?;
            col.name = new_name;
            schema.schema_version += 1;
            Ok(AlterEffect::Modified)
        }
        AlterTableOperation::RenameTable { table_name } => {
            let new_obj = match table_name {
                RenameTableNameKind::As(n) | RenameTableNameKind::To(n) => n,
            };
            let new_name = normalize_object_name(new_obj)?;
            if new_name == schema.name {
                return Ok(AlterEffect::NoOp);
            }
            if existing_table_names.contains(&new_name) {
                return Err(SqlError::TableAlreadyExists(new_name));
            }
            schema.name = new_name;
            schema.schema_version += 1;
            Ok(AlterEffect::Modified)
        }
        other => Err(SqlError::Unsupported(format!(
            "unsupported ALTER TABLE operation: {other}"
        ))),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AlterEffect {
    NoOp,
    Modified,
    DroppedColumns(Vec<ColumnId>),
}

/// Parse a CREATE INDEX statement against a TableSchema.
pub fn build_index_def(
    ci: &CreateIndex,
    schema: &TableSchema,
    existing: &LocalTableIndexes,
) -> SqlResult<Option<IndexDef>> {
    let idx_name = match &ci.name {
        Some(n) => normalize_object_name(n)?,
        None => {
            return Err(SqlError::InvalidDdl(
                "CREATE INDEX requires an explicit index name".into(),
            ));
        }
    };
    if existing.indexes.iter().any(|i| i.name == idx_name) {
        if ci.if_not_exists {
            return Ok(None);
        }
        return Err(SqlError::InvalidDdl(format!(
            "index '{idx_name}' already exists on table '{}'",
            schema.name
        )));
    }
    if ci.columns.is_empty() {
        return Err(SqlError::InvalidDdl(
            "CREATE INDEX requires at least one column".into(),
        ));
    }
    let mut column_ids = Vec::with_capacity(ci.columns.len());
    for ic in &ci.columns {
        let col_name = match &ic.column.expr {
            SqlExpr::Identifier(id) => normalize_ident(id),
            other => {
                return Err(SqlError::InvalidDdl(format!(
                    "index must reference column names, got {other}"
                )));
            }
        };
        let col = schema
            .column_by_name(&col_name)
            .ok_or_else(|| SqlError::ColumnNotFound(col_name))?;
        column_ids.push(col.cid);
    }
    let idx_id = existing.next_idx_id.max(1);
    Ok(Some(IndexDef {
        idx_id,
        name: idx_name,
        column_ids,
        unique: ci.unique,
    }))
}

/// Attempt to automatically merge concurrent MV-Register TableSchema siblings as a
/// join-semilattice. Returns `Ok(merged)` when all siblings are structurally compatible
/// (same tid, table_name, table_type, crdt_policy, pk_columns, has_hidden_pk, and no
/// conflicting column definitions), or `Err(reason)` when an irreconcilable conflict exists.
pub fn merge_table_schemas(variants: &[TableSchema]) -> Result<TableSchema, String> {
    if variants.is_empty() {
        return Err("no schema variants to merge".into());
    }
    if variants.len() == 1 {
        return Ok(variants[0].clone());
    }

    let first = &variants[0];
    for other in &variants[1..] {
        if other.tid != first.tid {
            return Err(format!(
                "tid mismatch: {:08x} vs {:08x}",
                first.tid, other.tid
            ));
        }
        if other.name != first.name {
            return Err(format!(
                "conflicting table rename: '{}' vs '{}'",
                first.name, other.name
            ));
        }
        if other.table_type != first.table_type {
            return Err(format!(
                "table_type mismatch: {} vs {}",
                first.table_type, other.table_type
            ));
        }
        if other.crdt_policy != first.crdt_policy {
            return Err(format!(
                "crdt_policy mismatch: {:?} vs {:?}",
                first.crdt_policy, other.crdt_policy
            ));
        }
        if other.pk_columns != first.pk_columns || other.has_hidden_pk != first.has_hidden_pk {
            return Err(format!(
                "primary key mismatch for table '{}'",
                first.name
            ));
        }
    }

    // 1. Union of dropped_cids (tombstone wins over live column with same cid).
    let mut merged_dropped: BTreeSet<ColumnId> = BTreeSet::new();
    for v in variants {
        merged_dropped.extend(v.dropped_cids.iter().copied());
    }

    // 2. Collect live (non-dropped) columns across all variants, verifying compatibility.
    let mut by_cid: BTreeMap<ColumnId, SqlColumn> = BTreeMap::new();
    let mut name_to_cid: BTreeMap<String, ColumnId> = BTreeMap::new();

    for v in variants {
        for col in &v.columns {
            if merged_dropped.contains(&col.cid) {
                if col.is_pk {
                    return Err(format!(
                        "primary key column '{}' (cid={:08x}) appears in dropped_cids",
                        col.name, col.cid
                    ));
                }
                continue;
            }
            if let Some(existing) = by_cid.get(&col.cid) {
                if existing != col {
                    return Err(format!(
                        "conflicting definition for cid={:08x} ('{}' vs '{}')",
                        col.cid, existing.name, col.name
                    ));
                }
            } else {
                by_cid.insert(col.cid, col.clone());
            }

            if let Some(&prev_cid) = name_to_cid.get(&col.name) {
                if prev_cid != col.cid {
                    return Err(format!(
                        "conflicting live column name '{}' mapped to different cids ({:08x} vs {:08x})",
                        col.name, prev_cid, col.cid
                    ));
                }
            } else {
                name_to_cid.insert(col.name.clone(), col.cid);
            }
        }
    }

    // Ensure every PK column is still present.
    for &pk_cid in &first.pk_columns {
        if !by_cid.contains_key(&pk_cid) {
            return Err(format!(
                "missing primary key column cid={:08x} after merge",
                pk_cid
            ));
        }
    }

    // 3. Deterministic, order-independent column ordering:
    //    - Start with columns common to ALL variants (preserving their order from the canonical
    //      base variant, breaking ties deterministically if orders differ).
    //    - Append newly added / variant-specific columns sorted by (cid, name).
    let mut common_cids: BTreeSet<ColumnId> = by_cid.keys().copied().collect();
    for v in variants {
        let v_cids: BTreeSet<ColumnId> = v
            .columns
            .iter()
            .filter(|c| !merged_dropped.contains(&c.cid))
            .map(|c| c.cid)
            .collect();
        common_cids.retain(|cid| v_cids.contains(cid));
    }

    // Choose a deterministic base variant (independent of MV-Register sibling iteration order):
    // lowest schema_version first, then smallest column count, then lexicographic (cid, name) tuple.
    let base_variant = variants
        .iter()
        .min_by(|a, b| {
            a.schema_version
                .cmp(&b.schema_version)
                .then_with(|| a.columns.len().cmp(&b.columns.len()))
                .then_with(|| {
                    let ka = a.columns.iter().map(|c| (c.cid, c.name.as_str()));
                    let kb = b.columns.iter().map(|c| (c.cid, c.name.as_str()));
                    ka.cmp(kb)
                })
        })
        .unwrap();

    // Verify if all variants agree on relative order of common columns; if so preserve base order,
    // otherwise fall back to PK columns first followed by (cid, name).
    let base_common_order: Vec<ColumnId> = base_variant
        .columns
        .iter()
        .map(|c| c.cid)
        .filter(|cid| common_cids.contains(cid))
        .collect();
    let common_order_consistent = variants.iter().all(|v| {
        let ord: Vec<ColumnId> = v
            .columns
            .iter()
            .map(|c| c.cid)
            .filter(|cid| common_cids.contains(cid))
            .collect();
        ord == base_common_order
    });

    let mut ordered_cols: Vec<SqlColumn> = Vec::with_capacity(by_cid.len());
    let mut placed: BTreeSet<ColumnId> = BTreeSet::new();

    if common_order_consistent {
        for cid in base_common_order {
            if let Some(col) = by_cid.get(&cid) {
                ordered_cols.push(col.clone());
                placed.insert(cid);
            }
        }
    } else {
        for &pk_cid in &first.pk_columns {
            if let Some(col) = by_cid.get(&pk_cid) {
                ordered_cols.push(col.clone());
                placed.insert(pk_cid);
            }
        }
    }

    // Also handle strict subset/superset chain cleanly: if a single variant already contains
    // every surviving column (e.g., Node A at v2, Node B at v2+v3), preserve its exact order
    // for the extra columns when unique; otherwise sort remaining columns by (cid, name).
    let superset_variants: Vec<&TableSchema> = variants
        .iter()
        .filter(|v| {
            let v_cids: BTreeSet<ColumnId> = v
                .columns
                .iter()
                .filter(|c| !merged_dropped.contains(&c.cid))
                .map(|c| c.cid)
                .collect();
            v_cids.len() == by_cid.len()
        })
        .collect();

    if superset_variants.len() == 1 && common_order_consistent {
        for col in &superset_variants[0].columns {
            if !merged_dropped.contains(&col.cid) && placed.insert(col.cid) {
                ordered_cols.push(by_cid.get(&col.cid).unwrap().clone());
            }
        }
    } else {
        let mut remaining: Vec<SqlColumn> = by_cid
            .iter()
            .filter(|(cid, _)| !placed.contains(cid))
            .map(|(_, col)| col.clone())
            .collect();
        remaining.sort_by(|a, b| a.cid.cmp(&b.cid).then_with(|| a.name.cmp(&b.name)));
        ordered_cols.extend(remaining);
    }

    let max_schema_version = variants.iter().map(|v| v.schema_version).max().unwrap_or(1);
    let max_min_reader_version = variants
        .iter()
        .map(|v| v.min_reader_version)
        .max()
        .unwrap_or(CURRENT_SQL_READER_VERSION);
    let max_next_cid = variants
        .iter()
        .map(|v| v.next_cid)
        .max()
        .unwrap_or(1)
        .max((ordered_cols.len() as u32).saturating_add(1));

    Ok(TableSchema {
        tid: first.tid,
        name: first.name.clone(),
        table_type: first.table_type,
        crdt_policy: first.crdt_policy,
        columns: ordered_cols,
        pk_columns: first.pk_columns.clone(),
        next_cid: max_next_cid,
        has_hidden_pk: first.has_hidden_pk,
        schema_version: max_schema_version,
        dropped_cids: merged_dropped,
        min_reader_version: max_min_reader_version,
    })
}

/// Loaded catalog state from a KvStore snapshot.
#[derive(Debug, Clone, Default)]
pub struct CatalogSnapshot {
    pub tables_by_name: BTreeMap<String, TableSchema>,
    pub tables_by_tid: HashMap<TableId, TableSchema>,
    pub indexes_by_tid: HashMap<TableId, LocalTableIndexes>,
    pub conflicts: BTreeMap<String, SchemaConflictInfo>,
}

impl CatalogSnapshot {
    pub fn load<P: PeerId>(read_txn: &ReadTxn<P>) -> SqlResult<Self> {
        let mut snap = Self::default();

        let synced_prefix = KeyPrefixFilter::parse(SYNCED_CATALOG_PREFIX)?;
        for rec in read_txn.scan_live_prefix(&synced_prefix)? {
            Self::ingest_catalog_record(&mut snap, &rec)?;
        }

        let local_prefix = KeyPrefixFilter::parse(LOCAL_CATALOG_PREFIX)?;
        for rec in read_txn.scan_live_prefix(&local_prefix)? {
            Self::ingest_catalog_record(&mut snap, &rec)?;
        }

        let idx_prefix = KeyPrefixFilter::parse(LOCAL_INDEX_META_PREFIX)?;
        for rec in read_txn.scan_live_prefix(&idx_prefix)? {
            if let Some(bytes) = extract_single_live_bytes(&rec) {
                if let Some(tid_hex) = rec.key.as_str().strip_prefix(LOCAL_INDEX_META_PREFIX) {
                    if let Ok(tid) = u32::from_str_radix(tid_hex, 16) {
                        if let Ok(meta) = postcard::from_bytes::<LocalTableIndexes>(bytes) {
                            snap.indexes_by_tid.insert(tid, meta);
                        }
                    }
                }
            }
        }

        Ok(snap)
    }

    fn ingest_catalog_record<P: PeerId>(
        snap: &mut CatalogSnapshot,
        rec: &StoredRecord<P>,
    ) -> SqlResult<()> {
        match &rec.value {
            RecordValue::MvRegister(mv) => {
                let live_vals: Vec<&[u8]> = mv.live_values();
                if live_vals.is_empty() {
                    return Ok(());
                }
                let mut decoded = Vec::with_capacity(live_vals.len());
                for b in live_vals {
                    let schema: TableSchema = postcard::from_bytes(b)
                        .map_err(|e| SqlError::SqlCodec(format!("catalog decode error: {e}")))?;
                    decoded.push(schema);
                }
                match merge_table_schemas(&decoded) {
                    Ok(merged) => {
                        snap.tables_by_tid.insert(merged.tid, merged.clone());
                        snap.tables_by_name.insert(merged.name.clone(), merged);
                    }
                    Err(reason) => {
                        // Record the conflict under every distinct table name present in the variants
                        // so any lookup by any conflicting name surfaces SchemaConflict.
                        let mut distinct_names: BTreeSet<String> = BTreeSet::new();
                        for v in &decoded {
                            distinct_names.insert(v.name.clone());
                        }
                        let tid = decoded[0].tid;
                        for name in distinct_names {
                            let desc = format!(
                                "irreconcilable schema conflict for '{}' (tid={:08x}, {} variants): {}",
                                name,
                                tid,
                                decoded.len(),
                                reason
                            );
                            snap.conflicts.insert(
                                name.clone(),
                                SchemaConflictInfo {
                                    table_name: name,
                                    tid,
                                    reason: desc,
                                    variants: decoded.clone(),
                                },
                            );
                        }
                    }
                }
            }
            RecordValue::Scalar(ValueOrTombstone::Value(bytes)) => {
                let schema: TableSchema = postcard::from_bytes(bytes)
                    .map_err(|e| SqlError::SqlCodec(format!("catalog decode error: {e}")))?;
                snap.tables_by_tid.insert(schema.tid, schema.clone());
                snap.tables_by_name.insert(schema.name.clone(), schema);
            }
            _ => {}
        }
        Ok(())
    }

    pub fn get_table(&self, name: &str) -> SqlResult<&TableSchema> {
        if let Some(info) = self.conflicts.get(name) {
            return Err(SqlError::SchemaConflict(info.reason.clone()));
        }
        let schema = self
            .tables_by_name
            .get(name)
            .ok_or_else(|| SqlError::TableNotFound(name.to_string()))?;
        schema.check_reader_version()?;
        Ok(schema)
    }

    pub fn get_indexes(&self, tid: TableId) -> &[IndexDef] {
        self.indexes_by_tid
            .get(&tid)
            .map(|m| m.indexes.as_slice())
            .unwrap_or(&[])
    }
}

fn extract_single_live_bytes<P: PeerId>(rec: &StoredRecord<P>) -> Option<&[u8]> {
    match &rec.value {
        RecordValue::Scalar(ValueOrTombstone::Value(b)) => Some(b.as_slice()),
        _ => None,
    }
}

/// Persist a TableSchema into the store (CRDT MV-Register for synced tables, LOCL for local/memo tables).
pub async fn persist_table_schema<P: PeerId>(
    store: &KvStore<P>,
    schema: &TableSchema,
) -> SqlResult<()> {
    let key = catalog_key(schema.table_type, schema.tid);
    let bytes = postcard::to_allocvec(schema)
        .map_err(|e| SqlError::SqlCodec(format!("catalog encode error: {e}")))?;
    let mut txn = store.begin_optimistic();
    if schema.table_type.is_synced() {
        txn.put_crdt_mv(key, ValueOrTombstone::Value(bytes))?;
    } else {
        txn.put_local(key, bytes)?;
    }
    txn.commit().await?;
    Ok(())
}

/// Remove a TableSchema from the catalog (tombstone for synced, delete for local).
pub async fn remove_table_schema<P: PeerId>(
    store: &KvStore<P>,
    schema: &TableSchema,
) -> SqlResult<()> {
    let key = catalog_key(schema.table_type, schema.tid);
    let mut txn = store.begin_optimistic();
    if schema.table_type.is_synced() {
        txn.put_crdt_mv(key, ValueOrTombstone::Tombstone)?;
    } else {
        txn.delete_local(key)?;
    }
    txn.commit().await?;
    Ok(())
}

/// Persist local secondary index metadata for a table.
pub async fn persist_local_indexes<P: PeerId>(
    store: &KvStore<P>,
    tid: TableId,
    meta: &LocalTableIndexes,
) -> SqlResult<()> {
    let key = local_index_meta_key(tid);
    let bytes = postcard::to_allocvec(meta)
        .map_err(|e| SqlError::SqlCodec(format!("index meta encode error: {e}")))?;
    let mut txn = store.begin_optimistic();
    txn.put_local(key, bytes)?;
    txn.commit().await?;
    Ok(())
}

pub async fn remove_local_indexes<P: PeerId>(store: &KvStore<P>, tid: TableId) -> SqlResult<()> {
    let key = local_index_meta_key(tid);
    let mut txn = store.begin_optimistic();
    txn.delete_local(key)?;
    txn.commit().await?;
    Ok(())
}
