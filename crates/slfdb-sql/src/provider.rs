use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, BooleanArray, BooleanBuilder, Date32Array,
    Date32Builder, Float32Array, Float32Builder, Float64Array, Float64Builder, Int8Array,
    Int8Builder, Int16Array, Int16Builder, Int32Array, Int32Builder, Int64Array, Int64Builder,
    StringArray, StringBuilder, TimestampMicrosecondArray, TimestampMicrosecondBuilder, UInt8Array,
    UInt8Builder, UInt16Array, UInt16Builder, UInt32Array, UInt32Builder, UInt64Array,
    UInt64Builder,
};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result as DFResult, ScalarValue};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::logical_expr::expr::InList;
use datafusion::logical_expr::{
    Between, BinaryExpr, Expr, Operator, TableProviderFilterPushDown, TableType as DFTableType,
};
use datafusion::physical_plan::ExecutionPlan;
use slfdb_core::{PeerId, StoredRecord};
use slfdb_store::ReadTxn;

use crate::catalog::{IndexDef, SqlColumn, TableSchema};
use crate::codec::{
    SqlType, SqlValue, TableType, encode_composite_ord, encode_scalar_ord, index_prefix,
    parse_index_key,
};
use crate::error::{SqlError, SqlResult};
use crate::txn::{MaterializedRow, PkScanSpec, RowReader, TableWriteOverlay};

/// DataFusion TableProvider backed by a slfdb ReadTxn snapshot + optional RYOW write overlay.
pub struct SlfdbTableProvider<P: PeerId> {
    schema: TableSchema,
    arrow_schema: SchemaRef,
    indexes: Vec<IndexDef>,
    read_txn: Arc<ReadTxn<P>>,
    memo_snapshot: Option<Arc<BTreeMap<String, StoredRecord<P>>>>,
    overlay: Option<Arc<TableWriteOverlay>>,
    enable_pushdown: bool,
    include_hidden_pk: bool,
}

impl<P: PeerId> fmt::Debug for SlfdbTableProvider<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlfdbTableProvider")
            .field("table", &self.schema.name)
            .field("tid", &self.schema.tid)
            .field("table_type", &self.schema.table_type)
            .field("enable_pushdown", &self.enable_pushdown)
            .finish()
    }
}

impl<P: PeerId> SlfdbTableProvider<P> {
    pub fn new(
        schema: TableSchema,
        indexes: Vec<IndexDef>,
        read_txn: Arc<ReadTxn<P>>,
        memo_snapshot: Option<Arc<BTreeMap<String, StoredRecord<P>>>>,
        overlay: Option<Arc<TableWriteOverlay>>,
        enable_pushdown: bool,
    ) -> Self {
        let arrow_schema = schema.arrow_schema();
        Self {
            schema,
            arrow_schema,
            indexes,
            read_txn,
            memo_snapshot,
            overlay,
            enable_pushdown,
            include_hidden_pk: false,
        }
    }

    pub fn with_hidden_pk(mut self) -> Self {
        use datafusion::arrow::datatypes::Field;
        let fields: Vec<Field> = self
            .schema
            .columns
            .iter()
            .map(|c| Field::new(&c.name, c.sql_type.to_arrow(), c.nullable))
            .collect();
        self.arrow_schema = Arc::new(Schema::new(fields));
        self.include_hidden_pk = true;
        self
    }

    fn plan_scan_spec(&self, filters: &[Expr]) -> Option<PkScanSpec> {
        if !self.enable_pushdown || filters.is_empty() {
            return None;
        }
        if let Some(pk_spec) = extract_pk_scan_spec(&self.schema, filters) {
            return Some(pk_spec);
        }
        // Use local secondary index only when there is no uncommitted overlay for this table
        // (so RYOW uncommitted mutations are never missed by the committed index).
        if self.overlay.is_none() && !self.indexes.is_empty() {
            if let Some(idx_keys) = self.lookup_secondary_index(filters) {
                return Some(PkScanSpec::ExactKeys(idx_keys));
            }
        }
        None
    }

    fn lookup_secondary_index(&self, filters: &[Expr]) -> Option<Vec<String>> {
        for idx in &self.indexes {
            let Some(&first_cid) = idx.column_ids.first() else {
                continue;
            };
            let Some(col) = self.schema.column_by_cid(first_cid) else {
                continue;
            };
            if let Some(vals) = extract_column_eq_values(filters, &col.name, col.sql_type) {
                let mut pk_set = BTreeSet::new();
                let pref = index_prefix(self.schema.tid, idx.idx_id);
                let Ok(records) = self.read_txn.scan_live_prefix(&pref) else {
                    return None;
                };
                let target_ords: Vec<String> = vals.iter().map(encode_scalar_ord).collect();
                let is_single_col_idx = idx.column_ids.len() == 1;
                for rec in records {
                    let Some((val_ord, pk_ord)) =
                        parse_index_key(&rec.key, self.schema.tid, idx.idx_id)
                    else {
                        continue;
                    };
                    let matched = if is_single_col_idx {
                        target_ords.iter().any(|t| t == val_ord)
                    } else {
                        target_ords.iter().any(|t| val_ord.starts_with(t.as_str()))
                    };
                    if matched {
                        pk_set.insert(pk_ord.to_string());
                    }
                }
                return Some(pk_set.into_iter().collect());
            }
        }
        None
    }
}

#[async_trait]
impl<P: PeerId> TableProvider for SlfdbTableProvider<P> {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.arrow_schema)
    }

    fn table_type(&self) -> DFTableType {
        DFTableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        if !self.enable_pushdown {
            return Ok(vec![TableProviderFilterPushDown::Unsupported; filters.len()]);
        }
        // Return Inexact for candidate predicates so we prune KV scans via PK/index while
        // DataFusion still evaluates exact 3VL/NULL/NaN semantics on top.
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.schema
            .check_reader_version()
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;
        let decode_docs_json = if self.schema.table_type == TableType::Docs {
            if let Some(proj) = projection {
                let visible_cols: Vec<&SqlColumn> = self.schema.visible_columns().collect();
                proj.iter().any(|&idx| {
                    visible_cols
                        .get(idx)
                        .is_some_and(|c| c.sql_type == SqlType::Json)
                })
            } else {
                true
            }
        } else {
            false
        };

        let pk_spec = self.plan_scan_spec(filters);
        let reader = RowReader {
            read_txn: &self.read_txn,
            memo_snapshot: self.memo_snapshot.as_deref(),
            overlay: self.overlay.as_deref(),
        };

        let mut rows = reader
            .scan_rows(&self.schema, pk_spec.as_ref(), decode_docs_json)
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;

        // Only apply limit during scan when there are no filters to evaluate afterward.
        if filters.is_empty() {
            if let Some(lim) = limit {
                rows.truncate(lim);
            }
        }

        let batch = rows_to_record_batch_opts(&self.schema, &self.arrow_schema, &rows, self.include_hidden_pk)
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;

        let partitions = vec![vec![batch]];
        let exec = MemorySourceConfig::try_new_exec(
            &partitions,
            Arc::clone(&self.arrow_schema),
            projection.map(|p| p.to_vec()),
        )?;
        Ok(exec)
    }
}

#[allow(dead_code)]
fn _assert_any<T: Any>() {}

// ============================================================================
// Predicate Pushdown Extraction (PK point, range, IN, OR, BETWEEN, composite prefix)
// ============================================================================

fn extract_pk_scan_spec(schema: &TableSchema, filters: &[Expr]) -> Option<PkScanSpec> {
    if schema.pk_columns.is_empty() || schema.has_hidden_pk {
        return None;
    }

    let mut conjuncts = Vec::new();
    for f in filters {
        flatten_and(f, &mut conjuncts);
    }

    if schema.pk_columns.len() == 1 {
        let pk_col = schema.column_by_cid(schema.pk_columns[0])?;
        if let Some(vals) = extract_column_eq_values_from_conjuncts(&conjuncts, &pk_col.name, pk_col.sql_type) {
            let mut keys: Vec<String> = vals
                .iter()
                .map(|v| encode_composite_ord(std::slice::from_ref(v)))
                .collect();
            keys.sort();
            keys.dedup();
            return Some(PkScanSpec::ExactKeys(keys));
        }

        let mut min_bound: Option<(String, bool)> = None;
        let mut max_bound: Option<(String, bool)> = None;
        for expr in &conjuncts {
            match expr {
                Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                    if let Some((is_col_left, val)) =
                        extract_col_lit_pair(left, right, &pk_col.name, pk_col.sql_type)
                    {
                        let ord = encode_composite_ord(&[val]);
                        let eff_op = if is_col_left { *op } else { flip_cmp_op(*op) };
                        match eff_op {
                            Operator::Gt => update_min(&mut min_bound, ord, false),
                            Operator::GtEq => update_min(&mut min_bound, ord, true),
                            Operator::Lt => update_max(&mut max_bound, ord, false),
                            Operator::LtEq => update_max(&mut max_bound, ord, true),
                            _ => {}
                        }
                    }
                }
                Expr::Between(Between {
                    expr,
                    negated: false,
                    low,
                    high,
                }) => {
                    if is_column_ref(expr, &pk_col.name) {
                        if let (Some(lo), Some(hi)) = (
                            extract_literal_for_type(low, pk_col.sql_type),
                            extract_literal_for_type(high, pk_col.sql_type),
                        ) {
                            update_min(&mut min_bound, encode_composite_ord(&[lo]), true);
                            update_max(&mut max_bound, encode_composite_ord(&[hi]), true);
                        }
                    }
                }
                _ => {}
            }
        }
        if min_bound.is_some() || max_bound.is_some() {
            return Some(PkScanSpec::Range {
                min: min_bound,
                max: max_bound,
            });
        }
        return None;
    }

    // Composite PK: collect leading equality prefix values
    let mut prefix_vals: Vec<SqlValue> = Vec::new();
    let mut next_range_col: Option<&SqlColumn> = None;

    for &cid in &schema.pk_columns {
        let col = schema.column_by_cid(cid)?;
        if let Some(val) = extract_single_eq(&conjuncts, &col.name, col.sql_type) {
            prefix_vals.push(val);
        } else {
            next_range_col = Some(col);
            break;
        }
    }

    if prefix_vals.is_empty() {
        return None;
    }

    if prefix_vals.len() == schema.pk_columns.len() {
        return Some(PkScanSpec::ExactKeys(vec![encode_composite_ord(&prefix_vals)]));
    }

    let prefix_hex = encode_composite_ord(&prefix_vals);
    if let Some(rcol) = next_range_col {
        let mut min_bound: Option<(String, bool)> = Some((prefix_hex.clone(), true));
        let mut max_bound: Option<(String, bool)> = None;
        let mut saw_range = false;
        for expr in &conjuncts {
            if let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr {
                if let Some((is_col_left, val)) =
                    extract_col_lit_pair(left, right, &rcol.name, rcol.sql_type)
                {
                    let mut combined = prefix_vals.clone();
                    combined.push(val);
                    let ord = encode_composite_ord(&combined);
                    let eff_op = if is_col_left { *op } else { flip_cmp_op(*op) };
                    match eff_op {
                        Operator::Gt => {
                            saw_range = true;
                            update_min(&mut min_bound, ord, false);
                        }
                        Operator::GtEq => {
                            saw_range = true;
                            update_min(&mut min_bound, ord, true);
                        }
                        Operator::Lt => {
                            saw_range = true;
                            update_max(&mut max_bound, ord, false);
                        }
                        Operator::LtEq => {
                            saw_range = true;
                            update_max(&mut max_bound, ord, true);
                        }
                        _ => {}
                    }
                }
            }
        }
        if saw_range && max_bound.is_some() {
            return Some(PkScanSpec::Range {
                min: min_bound,
                max: max_bound,
            });
        }
    }

    Some(PkScanSpec::Prefix(prefix_hex))
}

fn flatten_and<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::And,
        right,
    }) = expr
    {
        flatten_and(left, out);
        flatten_and(right, out);
    } else {
        out.push(expr);
    }
}

fn extract_column_eq_values(
    filters: &[Expr],
    col_name: &str,
    col_type: SqlType,
) -> Option<Vec<SqlValue>> {
    let mut conjuncts = Vec::new();
    for f in filters {
        flatten_and(f, &mut conjuncts);
    }
    extract_column_eq_values_from_conjuncts(&conjuncts, col_name, col_type)
}

fn extract_column_eq_values_from_conjuncts(
    conjuncts: &[&Expr],
    col_name: &str,
    col_type: SqlType,
) -> Option<Vec<SqlValue>> {
    for expr in conjuncts {
        match expr {
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::Eq,
                right,
            }) => {
                if let Some((_, val)) = extract_col_lit_pair(left, right, col_name, col_type) {
                    return Some(vec![val]);
                }
            }
            Expr::InList(InList {
                expr,
                list,
                negated: false,
            }) => {
                if is_column_ref(expr, col_name) && !list.is_empty() {
                    let mut vals = Vec::with_capacity(list.len());
                    let mut ok = true;
                    for item in list {
                        if let Some(v) = extract_literal_for_type(item, col_type) {
                            vals.push(v);
                        } else {
                            ok = false;
                            break;
                        }
                    }
                    if ok {
                        return Some(vals);
                    }
                }
            }
            Expr::BinaryExpr(BinaryExpr {
                op: Operator::Or, ..
            }) => {
                let mut vals = Vec::new();
                if extract_or_equalities(expr, col_name, col_type, &mut vals) && !vals.is_empty() {
                    return Some(vals);
                }
            }
            _ => {}
        }
    }
    None
}

fn extract_single_eq(conjuncts: &[&Expr], col_name: &str, col_type: SqlType) -> Option<SqlValue> {
    for expr in conjuncts {
        if let Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) = expr
        {
            if let Some((_, val)) = extract_col_lit_pair(left, right, col_name, col_type) {
                return Some(val);
            }
        }
    }
    None
}

fn extract_or_equalities(
    expr: &Expr,
    col_name: &str,
    col_type: SqlType,
    out: &mut Vec<SqlValue>,
) -> bool {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) => {
            extract_or_equalities(left, col_name, col_type, out)
                && extract_or_equalities(right, col_name, col_type, out)
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => {
            if let Some((_, val)) = extract_col_lit_pair(left, right, col_name, col_type) {
                out.push(val);
                true
            } else {
                false
            }
        }
        _ => false,
    }
}

fn is_column_ref(expr: &Expr, col_name: &str) -> bool {
    match expr {
        Expr::Column(c) => c.name == col_name,
        Expr::Cast(c) => is_column_ref(&c.expr, col_name),
        _ => false,
    }
}

fn extract_col_lit_pair(
    left: &Expr,
    right: &Expr,
    col_name: &str,
    col_type: SqlType,
) -> Option<(bool, SqlValue)> {
    if is_column_ref(left, col_name) {
        let v = extract_literal_for_type(right, col_type)?;
        return Some((true, v));
    }
    if is_column_ref(right, col_name) {
        let v = extract_literal_for_type(left, col_type)?;
        return Some((false, v));
    }
    None
}

fn extract_literal_for_type(expr: &Expr, target: SqlType) -> Option<SqlValue> {
    match expr {
        Expr::Literal(sv, _) => {
            let v = scalar_value_to_sql_value(sv).ok()?;
            if v.is_null() {
                return None;
            }
            v.cast_to(target).ok()
        }
        Expr::Cast(c) => extract_literal_for_type(&c.expr, target),
        _ => None,
    }
}

fn flip_cmp_op(op: Operator) -> Operator {
    match op {
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        other => other,
    }
}

fn update_min(bound: &mut Option<(String, bool)>, ord: String, inc: bool) {
    match bound {
        None => *bound = Some((ord, inc)),
        Some((cur, cur_inc)) => {
            if ord > *cur || (ord == *cur && !inc && *cur_inc) {
                *cur = ord;
                *cur_inc = inc;
            }
        }
    }
}

fn update_max(bound: &mut Option<(String, bool)>, ord: String, inc: bool) {
    match bound {
        None => *bound = Some((ord, inc)),
        Some((cur, cur_inc)) => {
            if ord < *cur || (ord == *cur && !inc && *cur_inc) {
                *cur = ord;
                *cur_inc = inc;
            }
        }
    }
}

// ============================================================================
// Arrow RecordBatch <-> SqlValue conversion
// ============================================================================

pub fn rows_to_record_batch(
    schema: &TableSchema,
    arrow_schema: &SchemaRef,
    rows: &[MaterializedRow],
) -> SqlResult<RecordBatch> {
    rows_to_record_batch_opts(schema, arrow_schema, rows, false)
}

pub fn rows_to_record_batch_opts(
    schema: &TableSchema,
    arrow_schema: &SchemaRef,
    rows: &[MaterializedRow],
    include_hidden: bool,
) -> SqlResult<RecordBatch> {
    let visible: Vec<&SqlColumn> = if include_hidden {
        schema.columns.iter().collect()
    } else {
        schema.visible_columns().collect()
    };
    if visible.is_empty() {
        return RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(rows.len())),
        )
        .map_err(|e| SqlError::DataFusion(e.to_string()));
    }

    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(visible.len());
    for col in &visible {
        arrays.push(build_arrow_column(col, rows)?);
    }

    RecordBatch::try_new(Arc::clone(arrow_schema), arrays)
        .map_err(|e| SqlError::DataFusion(e.to_string()))
}

fn build_arrow_column(col: &SqlColumn, rows: &[MaterializedRow]) -> SqlResult<ArrayRef> {
    let n = rows.len();
    match col.sql_type {
        SqlType::Bool => {
            let mut b = BooleanBuilder::with_capacity(n);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::Bool(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::Int8 => {
            let mut b = Int8Builder::with_capacity(n);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::Int8(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::Int16 => {
            let mut b = Int16Builder::with_capacity(n);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::Int16(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::Int32 => {
            let mut b = Int32Builder::with_capacity(n);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::Int32(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::Int64 => {
            let mut b = Int64Builder::with_capacity(n);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::Int64(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::UInt8 => {
            let mut b = UInt8Builder::with_capacity(n);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::UInt8(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::UInt16 => {
            let mut b = UInt16Builder::with_capacity(n);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::UInt16(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::UInt32 => {
            let mut b = UInt32Builder::with_capacity(n);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::UInt32(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::UInt64 => {
            let mut b = UInt64Builder::with_capacity(n);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::UInt64(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::Float32 => {
            let mut b = Float32Builder::with_capacity(n);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::Float32(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::Float64 => {
            let mut b = Float64Builder::with_capacity(n);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::Float64(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::Date32 => {
            let mut b = Date32Builder::with_capacity(n);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::Date32(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::TimestampMicros => {
            let mut b = TimestampMicrosecondBuilder::with_capacity(n);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::TimestampMicros(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::Uuid => {
            let mut b = StringBuilder::with_capacity(n, n * 36);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::Uuid(bytes)) => {
                        b.append_value(uuid::Uuid::from_bytes(*bytes).to_string());
                    }
                    Some(SqlValue::Text(s)) => b.append_value(s),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::Text => {
            let mut b = StringBuilder::with_capacity(n, n * 16);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::Text(s)) | Some(SqlValue::Json(s)) => b.append_value(s),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::Json => {
            let mut b = StringBuilder::with_capacity(n, n * 32);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::Json(s)) | Some(SqlValue::Text(s)) => b.append_value(s),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        SqlType::Binary => {
            let mut b = BinaryBuilder::with_capacity(n, n * 16);
            for r in rows {
                match r.cols.get(&col.cid) {
                    Some(SqlValue::Binary(v)) => b.append_value(v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
    }
}

pub fn scalar_value_to_sql_value(sv: &ScalarValue) -> SqlResult<SqlValue> {
    if sv.is_null() {
        return Ok(SqlValue::Null);
    }
    match sv {
        ScalarValue::Boolean(Some(v)) => Ok(SqlValue::Bool(*v)),
        ScalarValue::Int8(Some(v)) => Ok(SqlValue::Int8(*v)),
        ScalarValue::Int16(Some(v)) => Ok(SqlValue::Int16(*v)),
        ScalarValue::Int32(Some(v)) => Ok(SqlValue::Int32(*v)),
        ScalarValue::Int64(Some(v)) => Ok(SqlValue::Int64(*v)),
        ScalarValue::UInt8(Some(v)) => Ok(SqlValue::UInt8(*v)),
        ScalarValue::UInt16(Some(v)) => Ok(SqlValue::UInt16(*v)),
        ScalarValue::UInt32(Some(v)) => Ok(SqlValue::UInt32(*v)),
        ScalarValue::UInt64(Some(v)) => Ok(SqlValue::UInt64(*v)),
        ScalarValue::Float32(Some(v)) => Ok(SqlValue::Float32(*v)),
        ScalarValue::Float64(Some(v)) => Ok(SqlValue::Float64(*v)),
        ScalarValue::Date32(Some(v)) => Ok(SqlValue::Date32(*v)),
        ScalarValue::TimestampMicrosecond(Some(v), _) => Ok(SqlValue::TimestampMicros(*v)),
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Ok(SqlValue::Text(s.clone())),
        ScalarValue::Binary(Some(b)) | ScalarValue::LargeBinary(Some(b)) => {
            Ok(SqlValue::Binary(b.clone()))
        }
        other => Err(SqlError::TypeError(format!(
            "unsupported DataFusion scalar value: {other:?}"
        ))),
    }
}

pub fn array_value_to_sql_value(arr: &ArrayRef, row: usize) -> SqlResult<SqlValue> {
    if arr.is_null(row) {
        return Ok(SqlValue::Null);
    }
    match arr.data_type() {
        DataType::Null => Ok(SqlValue::Null),
        DataType::Boolean => Ok(SqlValue::Bool(
            arr.as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(row),
        )),
        DataType::Int8 => Ok(SqlValue::Int8(
            arr.as_any().downcast_ref::<Int8Array>().unwrap().value(row),
        )),
        DataType::Int16 => Ok(SqlValue::Int16(
            arr.as_any().downcast_ref::<Int16Array>().unwrap().value(row),
        )),
        DataType::Int32 => Ok(SqlValue::Int32(
            arr.as_any().downcast_ref::<Int32Array>().unwrap().value(row),
        )),
        DataType::Int64 => Ok(SqlValue::Int64(
            arr.as_any().downcast_ref::<Int64Array>().unwrap().value(row),
        )),
        DataType::UInt8 => Ok(SqlValue::UInt8(
            arr.as_any().downcast_ref::<UInt8Array>().unwrap().value(row),
        )),
        DataType::UInt16 => Ok(SqlValue::UInt16(
            arr.as_any().downcast_ref::<UInt16Array>().unwrap().value(row),
        )),
        DataType::UInt32 => Ok(SqlValue::UInt32(
            arr.as_any().downcast_ref::<UInt32Array>().unwrap().value(row),
        )),
        DataType::UInt64 => Ok(SqlValue::UInt64(
            arr.as_any().downcast_ref::<UInt64Array>().unwrap().value(row),
        )),
        DataType::Float32 => Ok(SqlValue::Float32(
            arr.as_any().downcast_ref::<Float32Array>().unwrap().value(row),
        )),
        DataType::Float64 => Ok(SqlValue::Float64(
            arr.as_any().downcast_ref::<Float64Array>().unwrap().value(row),
        )),
        DataType::Date32 => Ok(SqlValue::Date32(
            arr.as_any().downcast_ref::<Date32Array>().unwrap().value(row),
        )),
        DataType::Timestamp(_, _) => {
            if let Some(ts) = arr.as_any().downcast_ref::<TimestampMicrosecondArray>() {
                Ok(SqlValue::TimestampMicros(ts.value(row)))
            } else {
                let sv = ScalarValue::try_from_array(arr, row)
                    .map_err(|e| SqlError::DataFusion(e.to_string()))?;
                scalar_value_to_sql_value(&sv)
            }
        }
        DataType::Utf8 => Ok(SqlValue::Text(
            arr.as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(row)
                .to_string(),
        )),
        DataType::Binary => Ok(SqlValue::Binary(
            arr.as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .value(row)
                .to_vec(),
        )),
        _ => {
            let sv = ScalarValue::try_from_array(arr, row)
                .map_err(|e| SqlError::DataFusion(e.to_string()))?;
            scalar_value_to_sql_value(&sv)
        }
    }
}

pub fn record_batches_to_rows(batches: &[RecordBatch]) -> SqlResult<Vec<Vec<SqlValue>>> {
    let mut out = Vec::new();
    for batch in batches {
        let num_rows = batch.num_rows();
        let num_cols = batch.num_columns();
        for r in 0..num_rows {
            let mut row = Vec::with_capacity(num_cols);
            for c in 0..num_cols {
                row.push(array_value_to_sql_value(batch.column(c), r)?);
            }
            out.push(row);
        }
    }
    Ok(out)
}
