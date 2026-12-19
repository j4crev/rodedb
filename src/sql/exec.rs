//! Physical SQL query and DML executor running inside `rodedb`'s SSI [`Tx`].

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;

use crate::disk::Dir;
use crate::error::{Error, Result};
use crate::key::{
    ColumnType, JsonValue, SortDir, Value, encode_key_part, encode_key_tuple, index_key_prefix,
    prefix_end_bound, table_key_prefix,
};
use crate::schema::{IndexCol, Row, TableSchema, VectorMetric};
use crate::search::{exact_vector_distance, inline_bm25_score, value_to_f32_vec};
use crate::sql::ast::*;
use crate::sql::planner::{
    JoinStrategy, PreparedQuery, RangeBoundExpr, ScanPlan, SelectPlan, coerce_int_to_type,
    expr_contains_aggregate,
};
use crate::store::Tx;

/// Result returned by executing a SQL query or DML statement.
#[derive(Debug, Clone, PartialEq)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub rows_affected: u64,
    pub plan_summary: String,
}

/// Evaluates a prepared SQL query or DML statement inside an active [`Tx`].
pub fn execute_prepared<D: Dir>(
    tx: &mut Tx<D>,
    prepared: &PreparedQuery,
    params: &[Value],
) -> Result<QueryResult> {
    match &prepared.statement {
        Statement::Explain(_) => Ok(QueryResult {
            columns: vec!["plan".into()],
            rows: vec![vec![Value::Text(prepared.plan_summary.clone())]],
            rows_affected: 0,
            plan_summary: prepared.plan_summary.clone(),
        }),
        Statement::CreateTable(_)
        | Statement::AlterTableAddColumn(_)
        | Statement::CreateIndex(_) => Err(Error::Schema(
            "DDL statements must be executed via Store::exec_ddl()".into(),
        )),
        Statement::Select(q) => {
            let mut cte_data: BTreeMap<String, MaterializedTable> = BTreeMap::new();
            for ((name, cte_plan), cte_def) in prepared.cte_plans.iter().zip(q.ctes.iter()) {
                let res = exec_select(tx, &cte_def.query, cte_plan, &cte_data, params)?;
                cte_data.insert(
                    name.clone(),
                    MaterializedTable {
                        columns: res.columns,
                        rows: res.rows,
                    },
                );
            }
            let main_plan = prepared
                .select_plan
                .as_ref()
                .expect("Select statement must have select_plan");
            let mut res = exec_select(tx, &q.body, main_plan, &cte_data, params)?;
            res.plan_summary = prepared.plan_summary.clone();
            Ok(res)
        }
        Statement::Insert(ins) => exec_insert(tx, ins, params, &prepared.plan_summary),
        Statement::Update(upd) => exec_update(
            tx,
            upd,
            prepared.dml_scan.as_ref().expect("Update must have scan"),
            params,
            &prepared.plan_summary,
        ),
        Statement::Delete(del) => exec_delete(
            tx,
            del,
            prepared.dml_scan.as_ref().expect("Delete must have scan"),
            params,
            &prepared.plan_summary,
        ),
    }
}

#[derive(Debug, Clone)]
struct MaterializedTable {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
}

/// Column layout for a combined row tuple (base table + joined tables).
#[derive(Debug, Clone)]
struct RowLayout {
    /// `(table_alias, col_name)` for each slot in a row `Vec<Value>`.
    cols: Vec<(String, String)>,
}

impl RowLayout {
    fn from_table(alias: &str, schema: &TableSchema) -> Self {
        Self {
            cols: schema
                .columns
                .iter()
                .map(|c| (alias.to_string(), c.name.clone()))
                .collect(),
        }
    }

    fn from_materialized(alias: &str, mat: &MaterializedTable) -> Self {
        Self {
            cols: mat
                .columns
                .iter()
                .map(|c| (alias.to_string(), c.clone()))
                .collect(),
        }
    }

    fn extend(&mut self, other: &RowLayout) {
        self.cols.extend(other.cols.iter().cloned());
    }

    fn resolve(&self, table: Option<&str>, name: &str) -> Result<usize> {
        if let Some(t) = table {
            self.cols
                .iter()
                .position(|(a, c)| a == t && c == name)
                .ok_or_else(|| Error::Schema(format!("column `{t}.{name}` not found")))
        } else {
            self.cols
                .iter()
                .position(|(_, c)| c == name)
                .ok_or_else(|| Error::Schema(format!("column `{name}` not found")))
        }
    }
}

fn exec_select<D: Dir>(
    tx: &mut Tx<D>,
    sel: &SelectStmt,
    plan: &SelectPlan,
    ctes: &BTreeMap<String, MaterializedTable>,
    params: &[Value],
) -> Result<QueryResult> {
    // Can we push LIMIT straight down into the scan (streaming stop-early + tighter ReadSet)?
    let order_allows_pushdown = sel.order_by.is_empty()
        || matches!(
            plan.base_scan,
            Some(
                ScanPlan::IndexScan {
                    order_satisfied: true,
                    ..
                } | ScanPlan::FullTextSearch { .. }
                    | ScanPlan::VectorSearch { .. }
            )
        );
    let pushdown_limit = if sel.joins.is_empty()
        && !plan.has_aggregation
        && !sel.distinct
        && sel.offset.is_none()
        && sel.selection.is_none()
        && order_allows_pushdown
        && let Some(ref lim_expr) = sel.limit
    {
        let lim_val = eval_scalar_no_row(lim_expr, params)?;
        value_to_usize(&lim_val).ok()
    } else {
        None
    };

    // 1. Scan base FROM source (or single empty row for `SELECT 1 + 1`).
    let (mut layout, mut rows): (RowLayout, Vec<Vec<Value>>) = match &sel.from {
        None => (RowLayout { cols: Vec::new() }, vec![Vec::new()]),
        Some(from_ref) => {
            if let Some(mat) = ctes.get(&from_ref.name) {
                (
                    RowLayout::from_materialized(from_ref.exposed_name(), mat),
                    mat.rows.clone(),
                )
            } else {
                let schema = tx.catalog().table(&from_ref.name)?.clone();
                let scan = plan
                    .base_scan
                    .as_ref()
                    .expect("base table must have scan plan");
                // Only pushdown limit when index bounds fully match the WHERE predicates
                // so a residual filter never causes fewer than LIMIT rows to be returned!
                let effective_limit = if sel.selection.is_none() {
                    pushdown_limit
                } else {
                    None
                };
                let fetched = execute_scan(tx, &schema, scan, params, effective_limit)?;
                (
                    RowLayout::from_table(from_ref.exposed_name(), &schema),
                    fetched.into_iter().map(|r| r.values).collect(),
                )
            }
        }
    };

    // 2. Execute JOINs (IndexNestedLoop when right table has a matching index,
    //    HashJoin for other equi-joins, NestedLoop fallback).
    for (join, strat) in sel.joins.iter().zip(plan.join_strategies.iter()) {
        if let JoinStrategy::IndexNestedLoop {
            index_name,
            eq_exprs,
            range_col_dir,
            lower,
            upper,
            is_primary_point_lookup,
            ..
        } = strat
        {
            let rschema = tx.catalog().table(&join.table.name)?.clone();
            let right_layout = RowLayout::from_table(join.table.exposed_name(), &rschema);
            let mut combined_layout = layout.clone();
            combined_layout.extend(&right_layout);

            let joined = exec_index_nested_loop(
                tx,
                join,
                &rschema,
                index_name,
                eq_exprs,
                *range_col_dir,
                lower.as_ref(),
                upper.as_ref(),
                *is_primary_point_lookup,
                &layout,
                &rows,
                &combined_layout,
                right_layout.cols.len(),
                params,
            )?;
            layout = combined_layout;
            rows = joined;
            continue;
        }

        let (right_layout, right_rows) = if let Some(mat) = ctes.get(&join.table.name) {
            (
                RowLayout::from_materialized(join.table.exposed_name(), mat),
                mat.rows.clone(),
            )
        } else {
            let rschema = tx.catalog().table(&join.table.name)?.clone();
            let fetched = tx.scan_table(&rschema.name, Bound::Unbounded, Bound::Unbounded, None)?;
            (
                RowLayout::from_table(join.table.exposed_name(), &rschema),
                fetched.into_iter().map(|r| r.values).collect(),
            )
        };

        let right_width = right_layout.cols.len();
        let mut combined_layout = layout.clone();
        combined_layout.extend(&right_layout);
        let mut joined = Vec::new();

        match strat {
            JoinStrategy::IndexNestedLoop { .. } => unreachable!(),
            JoinStrategy::HashJoin {
                left_expr,
                right_expr,
            } => {
                // Build hash table over right side keyed by memcomparable hash key.
                let mut hash_table: HashMap<Vec<u8>, Vec<usize>> =
                    HashMap::with_capacity(right_rows.len());
                for (r_idx, r_row) in right_rows.iter().enumerate() {
                    let key_val = eval_expr(right_expr, &right_layout, r_row, params)?;
                    if !key_val.is_null() {
                        let hk = hash_key_for_value(&key_val);
                        hash_table.entry(hk).or_default().push(r_idx);
                    }
                }

                for l_row in &rows {
                    let l_key = eval_expr(left_expr, &layout, l_row, params)?;
                    let mut matched_any = false;
                    if !l_key.is_null() {
                        let hk = hash_key_for_value(&l_key);
                        if let Some(bucket) = hash_table.get(&hk) {
                            for &r_idx in bucket {
                                let mut cand = l_row.clone();
                                cand.extend_from_slice(&right_rows[r_idx]);
                                if is_truthy(&eval_expr(&join.on, &combined_layout, &cand, params)?)
                                {
                                    joined.push(cand);
                                    matched_any = true;
                                }
                            }
                        }
                    }
                    if !matched_any && join.kind == JoinKind::Left {
                        let mut cand = l_row.clone();
                        cand.resize(cand.len() + right_width, Value::Null);
                        joined.push(cand);
                    }
                }
            }
            JoinStrategy::NestedLoop => {
                for l_row in &rows {
                    let mut matched_any = false;
                    for r_row in &right_rows {
                        let mut cand = l_row.clone();
                        cand.extend_from_slice(r_row);
                        if is_truthy(&eval_expr(&join.on, &combined_layout, &cand, params)?) {
                            joined.push(cand);
                            matched_any = true;
                        }
                    }
                    if !matched_any && join.kind == JoinKind::Left {
                        let mut cand = l_row.clone();
                        cand.resize(cand.len() + right_width, Value::Null);
                        joined.push(cand);
                    }
                }
            }
        }

        layout = combined_layout;
        rows = joined;
    }

    // 3. Apply WHERE filter.
    if let Some(ref where_expr) = sel.selection {
        let mut filtered = Vec::with_capacity(rows.len());
        for row in rows {
            if is_truthy(&eval_expr(where_expr, &layout, &row, params)?) {
                filtered.push(row);
            }
        }
        rows = filtered;
    }

    // 3b. Hybrid filtered ranking: when WHERE contains `col NEAR vec` or `col MATCH query`
    // alongside a B+-tree filter (and no explicit ORDER BY), rank filtered candidates
    // by vector distance ascending or BM25 score descending!
    if sel.order_by.is_empty()
        && !plan.has_aggregation
        && let Some(ref where_expr) = sel.selection
        && !matches!(
            plan.base_scan,
            Some(ScanPlan::FullTextSearch { .. } | ScanPlan::VectorSearch { .. })
        )
    {
        if let Some((col_expr, vec_expr)) = find_binary_op_in_where(where_expr, BinaryOp::Near) {
            let target_val = eval_scalar_no_row(vec_expr, params)?;
            if let Some(target_vec) = value_to_f32_vec(&target_val)? {
                let mut scored: Vec<(f64, Vec<Value>)> = Vec::with_capacity(rows.len());
                for row in rows {
                    let v = eval_expr(col_expr, &layout, &row, params)?;
                    let dist = match value_to_f32_vec(&v)? {
                        Some(rv) => exact_vector_distance(&rv, &target_vec, VectorMetric::Cosine)?,
                        None => f64::INFINITY,
                    };
                    scored.push((dist, row));
                }
                scored.sort_by(|a, b| a.0.total_cmp(&b.0));
                rows = scored.into_iter().map(|(_, r)| r).collect();
            }
        } else if let Some((col_expr, q_expr)) =
            find_binary_op_in_where(where_expr, BinaryOp::Match)
            && let Value::Text(q_str) = eval_scalar_no_row(q_expr, params)?
        {
            let mut scored: Vec<(f64, Vec<Value>)> = Vec::with_capacity(rows.len());
            for row in rows {
                let s = match eval_expr(col_expr, &layout, &row, params)? {
                    Value::Text(t) => inline_bm25_score(&t, &q_str),
                    _ => 0.0,
                };
                scored.push((s, row));
            }
            scored.sort_by(|a, b| b.0.total_cmp(&a.0));
            rows = scored.into_iter().map(|(_, r)| r).collect();
        }
    }

    // 4. GROUP BY / Aggregation + Projection (or plain Projection).
    let (out_cols, mut out_rows, proj_layout, agg_sort_keys) = if plan.has_aggregation {
        let (c, r, pl, sk) = exec_group_by_and_project(sel, &layout, &rows, params)?;
        (c, r, pl, Some(sk))
    } else {
        let (c, r, pl) = project_rows(&sel.projection, &layout, &rows, params)?;
        (c, r, pl, None)
    };

    // 5. DISTINCT.
    if sel.distinct {
        let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
        out_rows.retain(|r| {
            let mut key = Vec::new();
            for v in r {
                v.encode_row_val(&mut key);
            }
            seen.insert(key)
        });
    }

    // 6. ORDER BY (skip if index scan already delivered exact order on single ungrouped table).
    let skip_sort = matches!(
        &plan.base_scan,
        Some(ScanPlan::IndexScan {
            order_satisfied: true,
            ..
        })
    ) && sel.joins.is_empty()
        && !plan.has_aggregation;

    if !sel.order_by.is_empty() && !skip_sort {
        let mut keyed: Vec<(Vec<Value>, Vec<Value>)> = Vec::with_capacity(out_rows.len());
        if let Some(precomputed) = agg_sort_keys
            && !sel.distinct
        {
            for (sk, out_row) in precomputed.into_iter().zip(out_rows) {
                keyed.push((sk, out_row));
            }
        } else {
            for (idx, out_row) in out_rows.into_iter().enumerate() {
                let mut sk = Vec::with_capacity(sel.order_by.len());
                for ob in &sel.order_by {
                    let val = if let Ok(v) = eval_expr(&ob.expr, &proj_layout, &out_row, params) {
                        v
                    } else if !plan.has_aggregation && idx < rows.len() {
                        eval_expr(&ob.expr, &layout, &rows[idx], params)?
                    } else {
                        return Err(Error::Schema(
                            "ORDER BY expression not resolvable after aggregation".into(),
                        ));
                    };
                    sk.push(val);
                }
                keyed.push((sk, out_row));
            }
        }

        let dirs: Vec<SortDir> = sel.order_by.iter().map(|o| o.dir).collect();
        keyed.sort_by(|(a, _), (b, _)| {
            for ((va, vb), &dir) in a.iter().zip(b.iter()).zip(dirs.iter()) {
                let ord = compare_values_order(va, vb);
                if ord != Ordering::Equal {
                    return if dir == SortDir::Desc {
                        ord.reverse()
                    } else {
                        ord
                    };
                }
            }
            Ordering::Equal
        });
        out_rows = keyed.into_iter().map(|(_, r)| r).collect();
    }

    // 7. OFFSET & LIMIT.
    let offset = if let Some(ref off_expr) = sel.offset {
        value_to_usize(&eval_scalar_no_row(off_expr, params)?)?
    } else {
        0
    };
    if offset > 0 {
        if offset >= out_rows.len() {
            out_rows.clear();
        } else {
            out_rows.drain(0..offset);
        }
    }
    if let Some(ref lim_expr) = sel.limit {
        let lim = value_to_usize(&eval_scalar_no_row(lim_expr, params)?)?;
        out_rows.truncate(lim);
    }

    Ok(QueryResult {
        columns: out_cols,
        rows: out_rows,
        rows_affected: 0,
        plan_summary: String::new(),
    })
}

#[allow(clippy::too_many_arguments)]
fn exec_index_nested_loop<D: Dir>(
    tx: &mut Tx<D>,
    join: &JoinClause,
    right_table: &TableSchema,
    index_name: &str,
    eq_exprs: &[Expr],
    range_col_dir: Option<SortDir>,
    lower: Option<&RangeBoundExpr>,
    upper: Option<&RangeBoundExpr>,
    is_primary_point_lookup: bool,
    left_layout: &RowLayout,
    left_rows: &[Vec<Value>],
    combined_layout: &RowLayout,
    right_width: usize,
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    let mut joined = Vec::new();
    // Deduplicate identical index probes within this join execution so repeated
    // outer keys avoid redundant B+-tree lookups and duplicate IndexRangeDeps.
    let mut probe_cache: HashMap<Vec<u8>, Vec<Vec<Value>>> = HashMap::new();

    if is_primary_point_lookup {
        for l_row in left_rows {
            let mut pk_vals = Vec::with_capacity(eq_exprs.len());
            let mut cache_key = Vec::new();
            let mut skip = false;
            for (expr, pk_col) in eq_exprs.iter().zip(right_table.primary_key.iter()) {
                let raw_val = eval_expr(expr, left_layout, l_row, params)?;
                let col_ty = right_table.columns[pk_col.col_idx].col_type;
                let Some(coerced) = coerce_join_eq_key(raw_val, col_ty)? else {
                    skip = true;
                    break;
                };
                coerced.encode_row_val(&mut cache_key);
                pk_vals.push(coerced);
            }

            let mut matched_any = false;
            if !skip {
                let candidates = if let Some(cached) = probe_cache.get(&cache_key) {
                    cached
                } else {
                    let fetched = match tx.get(&right_table.name, &pk_vals)? {
                        Some(row) => vec![row.values],
                        None => Vec::new(),
                    };
                    probe_cache.entry(cache_key).or_insert(fetched)
                };
                for r_vals in candidates {
                    let mut cand = l_row.clone();
                    cand.extend_from_slice(r_vals);
                    if is_truthy(&eval_expr(&join.on, combined_layout, &cand, params)?) {
                        joined.push(cand);
                        matched_any = true;
                    }
                }
            }
            if !matched_any && join.kind == JoinKind::Left {
                let mut cand = l_row.clone();
                cand.resize(cand.len() + right_width, Value::Null);
                joined.push(cand);
            }
        }
        return Ok(joined);
    }

    let is_primary = index_name == "PRIMARY";
    let (idx_cols, base_prefix, sec_idx): (&[IndexCol], Vec<u8>, Option<&crate::schema::IndexDef>) =
        if is_primary {
            (
                &right_table.primary_key,
                table_key_prefix(right_table.id),
                None,
            )
        } else {
            let idx_def = right_table.index_by_name(index_name).ok_or_else(|| {
                Error::Schema(format!(
                    "index `{}.{index_name}` not found",
                    right_table.name
                ))
            })?;
            let prefix = index_key_prefix(right_table.id, idx_def.id);
            (idx_def.columns.as_slice(), prefix, Some(idx_def))
        };

    for l_row in left_rows {
        let mut prefix_bytes = base_prefix.clone();
        let mut eq_parts = Vec::with_capacity(eq_exprs.len());
        let mut skip = false;

        for (expr, ic) in eq_exprs.iter().zip(idx_cols.iter()) {
            let raw_val = eval_expr(expr, left_layout, l_row, params)?;
            let col_ty = right_table.columns[ic.col_idx].col_type;
            let Some(coerced) = coerce_join_eq_key(raw_val, col_ty)? else {
                skip = true;
                break;
            };
            eq_parts.push((coerced, ic.dir));
        }

        let bounds = if skip {
            None
        } else {
            let eq_refs: Vec<(&Value, SortDir)> = eq_parts.iter().map(|(v, d)| (v, *d)).collect();
            encode_key_tuple(&eq_refs, &mut prefix_bytes)?;

            if let Some(dir) = range_col_dir {
                let range_ic = idx_cols[eq_exprs.len()];
                let col_ty = right_table.columns[range_ic.col_idx].col_type;
                let lo = eval_join_range_bound(lower, true, col_ty, left_layout, l_row, params)?;
                let hi = eval_join_range_bound(upper, false, col_ty, left_layout, l_row, params)?;
                match (lo, hi) {
                    (JoinBound::AlwaysFalse, _) | (_, JoinBound::AlwaysFalse) => None,
                    (lo_b, hi_b) => {
                        let lo_val = match lo_b {
                            JoinBound::Value(v, inc) => Some((v, inc)),
                            JoinBound::AlwaysTrue => None,
                            JoinBound::AlwaysFalse => unreachable!(),
                        };
                        let hi_val = match hi_b {
                            JoinBound::Value(v, inc) => Some((v, inc)),
                            JoinBound::AlwaysTrue => None,
                            JoinBound::AlwaysFalse => unreachable!(),
                        };
                        Some(build_directed_raw_bounds(
                            &prefix_bytes,
                            dir,
                            lo_val,
                            hi_val,
                        )?)
                    }
                }
            } else {
                Some((
                    Bound::Included(prefix_bytes.clone()),
                    prefix_end_bound(&prefix_bytes),
                ))
            }
        };

        let mut matched_any = false;
        if let Some((start_raw, end_raw)) = bounds {
            let cache_key = encode_bounds_cache_key(&start_raw, &end_raw);
            let candidates = if let Some(cached) = probe_cache.get(&cache_key) {
                cached
            } else {
                let fetched = if let Some(idx_def) = sec_idx {
                    tx.scan_index_raw_bounds(right_table, idx_def, start_raw, end_raw, None)?
                } else {
                    tx.scan_table_raw_bounds(right_table, start_raw, end_raw, None)?
                };
                let rows_vals = fetched.into_iter().map(|r| r.values).collect();
                probe_cache.entry(cache_key).or_insert(rows_vals)
            };
            for r_vals in candidates {
                let mut cand = l_row.clone();
                cand.extend_from_slice(r_vals);
                if is_truthy(&eval_expr(&join.on, combined_layout, &cand, params)?) {
                    joined.push(cand);
                    matched_any = true;
                }
            }
        }
        if !matched_any && join.kind == JoinKind::Left {
            let mut cand = l_row.clone();
            cand.resize(cand.len() + right_width, Value::Null);
            joined.push(cand);
        }
    }

    Ok(joined)
}

enum JoinBound {
    AlwaysTrue,
    AlwaysFalse,
    Value(Value, bool),
}

fn coerce_join_eq_key(val: Value, col_ty: ColumnType) -> Result<Option<Value>> {
    if val.is_null() {
        return Ok(None);
    }
    let coerced = match (val, col_ty) {
        (Value::Int(i), ColumnType::UInt) => {
            if i < 0 {
                return Ok(None);
            }
            Value::UInt(i as u64)
        }
        (Value::Timestamp(t), ColumnType::UInt) => {
            if t < 0 {
                return Ok(None);
            }
            Value::UInt(t as u64)
        }
        (Value::UInt(u), ColumnType::Int) => match i64::try_from(u) {
            Ok(i) => Value::Int(i),
            Err(_) => return Ok(None),
        },
        (Value::UInt(u), ColumnType::Timestamp) => match i64::try_from(u) {
            Ok(i) => Value::Timestamp(i),
            Err(_) => return Ok(None),
        },
        (Value::Int(i), ColumnType::Timestamp) => Value::Timestamp(i),
        (Value::Timestamp(t), ColumnType::Int) => Value::Int(t),
        (Value::Int(i), ColumnType::Float) => Value::Float(i as f64),
        (Value::UInt(u), ColumnType::Float) => Value::Float(u as f64),
        (Value::Timestamp(t), ColumnType::Float) => Value::Float(t as f64),
        (Value::Float(f), ColumnType::Int | ColumnType::Timestamp) => {
            const MAX_EXACT: f64 = (1u64 << 53) as f64;
            if !f.is_finite() || f.fract() != 0.0 || f.abs() > MAX_EXACT {
                return Ok(None);
            }
            let i = f as i64;
            if col_ty == ColumnType::Timestamp {
                Value::Timestamp(i)
            } else {
                Value::Int(i)
            }
        }
        (Value::Float(f), ColumnType::UInt) => {
            const MAX_EXACT: f64 = (1u64 << 53) as f64;
            if !f.is_finite() || f < 0.0 || f.fract() != 0.0 || f > MAX_EXACT {
                return Ok(None);
            }
            Value::UInt(f as u64)
        }
        (v, _) => v,
    };
    if !coerced.matches_type(col_ty, true) {
        return Err(Error::Schema(format!(
            "cannot compare incompatible SQL join key values: expected {col_ty:?}, got {coerced:?}"
        )));
    }
    Ok(Some(coerced))
}

fn eval_join_range_bound(
    bound: Option<&RangeBoundExpr>,
    is_lower: bool,
    col_ty: ColumnType,
    left_layout: &RowLayout,
    left_row: &[Value],
    params: &[Value],
) -> Result<JoinBound> {
    let Some(b) = bound else {
        return Ok(JoinBound::AlwaysTrue);
    };
    let val = eval_expr(&b.expr, left_layout, left_row, params)?;
    if val.is_null() {
        return Ok(JoinBound::AlwaysFalse);
    }
    let coerced = match (val, col_ty) {
        (Value::Int(i), ColumnType::UInt) if i < 0 => {
            return Ok(if is_lower {
                JoinBound::AlwaysTrue
            } else {
                JoinBound::AlwaysFalse
            });
        }
        (Value::Timestamp(t), ColumnType::UInt) if t < 0 => {
            return Ok(if is_lower {
                JoinBound::AlwaysTrue
            } else {
                JoinBound::AlwaysFalse
            });
        }
        (Value::UInt(u), ColumnType::Int | ColumnType::Timestamp) if i64::try_from(u).is_err() => {
            return Ok(if is_lower {
                JoinBound::AlwaysFalse
            } else {
                JoinBound::AlwaysTrue
            });
        }
        (Value::Float(f), ColumnType::Int | ColumnType::UInt | ColumnType::Timestamp) => {
            if f.is_nan() {
                return Ok(JoinBound::AlwaysFalse);
            }
            if f.is_infinite() {
                let pos = f.is_sign_positive();
                return Ok(match (is_lower, pos) {
                    (true, true) | (false, false) => JoinBound::AlwaysFalse,
                    (true, false) | (false, true) => JoinBound::AlwaysTrue,
                });
            }
            let rounded = if is_lower {
                if b.inclusive { f.ceil() } else { f.floor() }
            } else if b.inclusive {
                f.floor()
            } else {
                f.ceil()
            };
            const MIN_I64_F: f64 = -9_223_372_036_854_775_808.0;
            const MAX_I64_F_EXCL: f64 = 9_223_372_036_854_775_808.0;
            const MAX_U64_F_EXCL: f64 = 18_446_744_073_709_551_616.0;
            if col_ty == ColumnType::UInt {
                if rounded < 0.0 {
                    return Ok(if is_lower {
                        JoinBound::AlwaysTrue
                    } else {
                        JoinBound::AlwaysFalse
                    });
                }
                if rounded >= MAX_U64_F_EXCL {
                    return Ok(if is_lower {
                        JoinBound::AlwaysFalse
                    } else {
                        JoinBound::AlwaysTrue
                    });
                }
                Value::UInt(rounded as u64)
            } else {
                if rounded < MIN_I64_F {
                    return Ok(if is_lower {
                        JoinBound::AlwaysTrue
                    } else {
                        JoinBound::AlwaysFalse
                    });
                }
                if rounded >= MAX_I64_F_EXCL {
                    return Ok(if is_lower {
                        JoinBound::AlwaysFalse
                    } else {
                        JoinBound::AlwaysTrue
                    });
                }
                let i = rounded as i64;
                if col_ty == ColumnType::Timestamp {
                    Value::Timestamp(i)
                } else {
                    Value::Int(i)
                }
            }
        }
        (other, _) => match coerce_join_eq_key(other, col_ty)? {
            Some(v) => v,
            None => return Ok(JoinBound::AlwaysFalse),
        },
    };
    Ok(JoinBound::Value(coerced, b.inclusive))
}

fn encode_bounds_cache_key(start: &Bound<Vec<u8>>, end: &Bound<Vec<u8>>) -> Vec<u8> {
    fn push_bound(out: &mut Vec<u8>, b: &Bound<Vec<u8>>) {
        match b {
            Bound::Unbounded => out.push(0),
            Bound::Included(bytes) => {
                out.push(1);
                out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
                out.extend_from_slice(bytes);
            }
            Bound::Excluded(bytes) => {
                out.push(2);
                out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
                out.extend_from_slice(bytes);
            }
        }
    }
    let mut out = Vec::new();
    push_bound(&mut out, start);
    push_bound(&mut out, end);
    out
}

/// Executes a [`ScanPlan`] against `Tx<D>`, automatically recording exact `ReadKey`
/// or `IndexRangeDep` predicates for SSI OCC and `bebox` `ReadSetCache` invalidation!
fn execute_scan<D: Dir>(
    tx: &mut Tx<D>,
    table: &TableSchema,
    scan: &ScanPlan,
    params: &[Value],
    limit: Option<usize>,
) -> Result<Vec<Row>> {
    match scan {
        ScanPlan::PrimaryPointLookup { pk_exprs, .. } => {
            let mut pk_vals = Vec::with_capacity(pk_exprs.len());
            for (expr, pk_col) in pk_exprs.iter().zip(table.primary_key.iter()) {
                let raw_val = eval_scalar_no_row(expr, params)?;
                let coerced =
                    coerce_value_for_col(raw_val, table.columns[pk_col.col_idx].col_type)?;
                if coerced.is_null() {
                    return Ok(Vec::new());
                }
                pk_vals.push(coerced);
            }
            match tx.get(&table.name, &pk_vals)? {
                Some(row) => Ok(vec![row]),
                None => Ok(Vec::new()),
            }
        }
        ScanPlan::IndexScan {
            index_name,
            eq_exprs,
            range_col_dir,
            lower,
            upper,
            ..
        } => {
            let is_primary = index_name == "PRIMARY";
            let (idx_cols, base_prefix): (&[IndexCol], Vec<u8>) = if is_primary {
                (&table.primary_key, table_key_prefix(table.id))
            } else {
                let idx_def = table.index_by_name(index_name).ok_or_else(|| {
                    Error::Schema(format!("index `{}.{index_name}` not found", table.name))
                })?;
                (&idx_def.columns, index_key_prefix(table.id, idx_def.id))
            };

            let mut prefix_bytes = base_prefix;
            let mut eq_parts = Vec::with_capacity(eq_exprs.len());
            for (expr, ic) in eq_exprs.iter().zip(idx_cols.iter()) {
                let raw_val = eval_scalar_no_row(expr, params)?;
                let coerced = coerce_value_for_col(raw_val, table.columns[ic.col_idx].col_type)?;
                if coerced.is_null() {
                    return Ok(Vec::new());
                }
                eq_parts.push((coerced, ic.dir));
            }
            let eq_refs: Vec<(&Value, SortDir)> = eq_parts.iter().map(|(v, d)| (v, *d)).collect();
            encode_key_tuple(&eq_refs, &mut prefix_bytes)?;

            let (start_raw, end_raw) = if let Some(dir) = range_col_dir {
                let range_ic = idx_cols[eq_exprs.len()];
                let col_ty = table.columns[range_ic.col_idx].col_type;
                let lo_val = eval_range_bound(lower.as_ref(), col_ty, params)?;
                let hi_val = eval_range_bound(upper.as_ref(), col_ty, params)?;

                build_directed_raw_bounds(&prefix_bytes, *dir, lo_val, hi_val)?
            } else {
                (
                    Bound::Included(prefix_bytes.clone()),
                    prefix_end_bound(&prefix_bytes),
                )
            };

            if is_primary {
                tx.scan_table_raw_bounds(table, start_raw, end_raw, limit)
            } else {
                let idx_def = table.index_by_name(index_name).unwrap().clone();
                tx.scan_index_raw_bounds(table, &idx_def, start_raw, end_raw, limit)
            }
        }
        ScanPlan::FullTextSearch {
            index_name,
            query_expr,
            ..
        } => {
            let q_val = eval_scalar_no_row(query_expr, params)?;
            let Value::Text(q_str) = q_val else {
                return Ok(Vec::new());
            };
            let scored = tx.search_fulltext(&table.name, index_name, &q_str, limit)?;
            Ok(scored.into_iter().map(|(r, _)| r).collect())
        }
        ScanPlan::VectorSearch {
            index_name,
            query_expr,
            ..
        } => {
            let q_val = eval_scalar_no_row(query_expr, params)?;
            let Some(q_vec) = value_to_f32_vec(&q_val)? else {
                return Ok(Vec::new());
            };
            let scored = tx.search_vector(&table.name, index_name, &q_vec, limit)?;
            Ok(scored.into_iter().map(|(r, _)| r).collect())
        }
        ScanPlan::FullTableScan { .. } => {
            tx.scan_table(&table.name, Bound::Unbounded, Bound::Unbounded, limit)
        }
    }
}

fn eval_range_bound(
    bound: Option<&RangeBoundExpr>,
    col_ty: ColumnType,
    params: &[Value],
) -> Result<Option<(Value, bool)>> {
    let Some(b) = bound else {
        return Ok(None);
    };
    let v = coerce_value_for_col(eval_scalar_no_row(&b.expr, params)?, col_ty)?;
    if v.is_null() {
        return Ok(None);
    }
    Ok(Some((v, b.inclusive)))
}

type RawBounds = (Bound<Vec<u8>>, Bound<Vec<u8>>);

fn build_directed_raw_bounds(
    prefix: &[u8],
    dir: SortDir,
    lower: Option<(Value, bool)>,
    upper: Option<(Value, bool)>,
) -> Result<RawBounds> {
    // In DESC byte order, logical lower bound maps to byte upper bound and vice versa!
    let (byte_start_src, byte_end_src) = match dir {
        SortDir::Asc => (lower, upper),
        SortDir::Desc => (upper, lower),
    };

    let start_raw = match byte_start_src {
        None => Bound::Included(prefix.to_vec()),
        Some((val, inclusive)) => {
            let mut k = prefix.to_vec();
            encode_key_part(&val, dir, &mut k)?;
            if inclusive {
                Bound::Included(k)
            } else {
                prefix_end_bound(&k)
            }
        }
    };

    let end_raw = match byte_end_src {
        None => prefix_end_bound(prefix),
        Some((val, inclusive)) => {
            let mut k = prefix.to_vec();
            encode_key_part(&val, dir, &mut k)?;
            if inclusive {
                prefix_end_bound(&k)
            } else {
                Bound::Excluded(k)
            }
        }
    };

    Ok((start_raw, end_raw))
}

type GroupedOutput = (Vec<String>, Vec<Vec<Value>>, RowLayout, Vec<Vec<Value>>);

fn exec_group_by_and_project(
    sel: &SelectStmt,
    layout: &RowLayout,
    rows: &[Vec<Value>],
    params: &[Value],
) -> Result<GroupedOutput> {
    // Group rows by encoded GROUP BY key (or single global group when GROUP BY is empty).
    let mut group_order: Vec<Vec<u8>> = Vec::new();
    let mut groups: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();

    if sel.group_by.is_empty() {
        group_order.push(Vec::new());
        groups.insert(Vec::new(), (0..rows.len()).collect());
    } else {
        for (idx, row) in rows.iter().enumerate() {
            let mut gkey = Vec::new();
            for ge in &sel.group_by {
                eval_expr(ge, layout, row, params)?.encode_row_val(&mut gkey);
            }
            if !groups.contains_key(&gkey) {
                group_order.push(gkey.clone());
            }
            groups.entry(gkey).or_default().push(idx);
        }
    }

    let mut out_cols = Vec::new();
    let mut proj_cols_meta: Vec<(String, String)> = Vec::new();
    for item in &sel.projection {
        match item {
            SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => {
                return Err(Error::Schema(
                    "wildcard `*` cannot be used with GROUP BY / aggregates".into(),
                ));
            }
            SelectItem::Expr { expr, alias } => {
                let label = alias.clone().unwrap_or_else(|| expr_col_label(expr));
                let tbl_alias = match expr {
                    Expr::Column { table: Some(t), .. } if alias.is_none() => t.clone(),
                    _ => String::new(),
                };
                out_cols.push(label.clone());
                proj_cols_meta.push((tbl_alias, label));
            }
        }
    }
    let proj_layout = RowLayout {
        cols: proj_cols_meta,
    };

    let mut out_rows = Vec::new();
    let mut sort_keys = Vec::new();

    for gkey in group_order {
        let idxs = &groups[&gkey];
        let group_rows: Vec<&Vec<Value>> = idxs.iter().map(|&i| &rows[i]).collect();

        if let Some(ref hav) = sel.having {
            let hv = eval_agg_expr(hav, layout, &group_rows, params)?;
            if !is_truthy(&hv) {
                continue;
            }
        }

        let mut projected = Vec::with_capacity(out_cols.len());
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                projected.push(eval_agg_expr(expr, layout, &group_rows, params)?);
            }
        }

        if !sel.order_by.is_empty() {
            let mut sk = Vec::with_capacity(sel.order_by.len());
            for ob in &sel.order_by {
                let val = if let Ok(v) = eval_expr(&ob.expr, &proj_layout, &projected, params) {
                    v
                } else {
                    eval_agg_expr(&ob.expr, layout, &group_rows, params)?
                };
                sk.push(val);
            }
            sort_keys.push(sk);
        }

        out_rows.push(projected);
    }

    Ok((out_cols, out_rows, proj_layout, sort_keys))
}

fn project_rows(
    items: &[SelectItem],
    layout: &RowLayout,
    rows: &[Vec<Value>],
    params: &[Value],
) -> Result<(Vec<String>, Vec<Vec<Value>>, RowLayout)> {
    let mut out_cols = Vec::new();
    for item in items {
        match item {
            SelectItem::Wildcard => {
                for (_, cname) in &layout.cols {
                    out_cols.push(cname.clone());
                }
            }
            SelectItem::QualifiedWildcard(alias) => {
                for (a, cname) in &layout.cols {
                    if a == alias {
                        out_cols.push(cname.clone());
                    }
                }
            }
            SelectItem::Expr { expr, alias } => {
                out_cols.push(alias.clone().unwrap_or_else(|| expr_col_label(expr)));
            }
        }
    }

    let mut out_rows = Vec::with_capacity(rows.len());
    for row in rows {
        let mut projected = Vec::with_capacity(out_cols.len());
        for item in items {
            match item {
                SelectItem::Wildcard => projected.extend_from_slice(row),
                SelectItem::QualifiedWildcard(alias) => {
                    for ((a, _), v) in layout.cols.iter().zip(row.iter()) {
                        if a == alias {
                            projected.push(v.clone());
                        }
                    }
                }
                SelectItem::Expr { expr, .. } => {
                    projected.push(eval_expr(expr, layout, row, params)?);
                }
            }
        }
        out_rows.push(projected);
    }

    let proj_layout = RowLayout {
        cols: out_cols
            .iter()
            .map(|c| (String::new(), c.clone()))
            .collect(),
    };
    Ok((out_cols, out_rows, proj_layout))
}

// ---------------------------------------------------------------------------
// DML Execution (INSERT / UPDATE / DELETE + RETURNING)
// ---------------------------------------------------------------------------

fn exec_insert<D: Dir>(
    tx: &mut Tx<D>,
    ins: &InsertStmt,
    params: &[Value],
    plan_summary: &str,
) -> Result<QueryResult> {
    let table = tx.catalog().table(&ins.table)?.clone();
    let target_cols: Vec<usize> = if ins.columns.is_empty() {
        (0..table.columns.len()).collect()
    } else {
        ins.columns
            .iter()
            .map(|c| {
                table.column_index(c).ok_or_else(|| {
                    Error::Schema(format!("column `{}.{c}` does not exist", table.name))
                })
            })
            .collect::<Result<Vec<_>>>()?
    };

    let mut affected = 0u64;
    let mut returned_rows = Vec::new();

    for row_exprs in &ins.values {
        let mut full_vals: Vec<Value> = table
            .columns
            .iter()
            .map(|c| c.default.clone().unwrap_or(Value::Null))
            .collect();

        for (expr, &cidx) in row_exprs.iter().zip(target_cols.iter()) {
            let v = eval_scalar_no_row(expr, params)?;
            full_vals[cidx] = coerce_value_for_col(v, table.columns[cidx].col_type)?;
        }
        table.validate_row(&full_vals)?;

        let pk_vals: Vec<Value> = table
            .primary_key
            .iter()
            .map(|pk| full_vals[pk.col_idx].clone())
            .collect();

        let existing = tx.get(&table.name, &pk_vals)?;
        match existing {
            Some(old_row) => match &ins.on_conflict {
                None => {
                    return Err(Error::UniqueViolation {
                        table: table.name.clone(),
                        index: "PRIMARY".into(),
                    });
                }
                Some(oc) => match &oc.action {
                    OnConflictAction::DoNothing => continue,
                    OnConflictAction::DoUpdate(assigns) => {
                        let mut scope_layout = RowLayout::from_table(&table.name, &table);
                        scope_layout.extend(&RowLayout::from_table("excluded", &table));
                        let mut combined_vals = old_row.values.clone();
                        combined_vals.extend_from_slice(&full_vals);

                        let mut updated = old_row.values;
                        for (cname, expr) in assigns {
                            let cidx = table.column_index(cname).ok_or_else(|| {
                                Error::Schema(format!(
                                    "column `{}.{cname}` does not exist",
                                    table.name
                                ))
                            })?;
                            if table.primary_key.iter().any(|pk| pk.col_idx == cidx) {
                                return Err(Error::Schema(format!(
                                    "ON CONFLICT DO UPDATE cannot modify primary key column `{}.{cname}`",
                                    table.name
                                )));
                            }
                            let v = eval_expr(expr, &scope_layout, &combined_vals, params)?;
                            updated[cidx] = coerce_value_for_col(v, table.columns[cidx].col_type)?;
                        }
                        tx.put(&table.name, updated.clone())?;
                        affected += 1;
                        if !ins.returning.is_empty() {
                            returned_rows.push(updated);
                        }
                    }
                },
            },
            None => match tx.put(&table.name, full_vals.clone()) {
                Ok(()) => {
                    affected += 1;
                    if !ins.returning.is_empty() {
                        returned_rows.push(full_vals);
                    }
                }
                Err(Error::UniqueViolation { ref index, .. }) if ins.on_conflict.is_some() => {
                    let oc = ins.on_conflict.as_ref().unwrap();
                    if !oc.target_cols.is_empty()
                        && let Some(uidx) = table.index_by_name(index)
                    {
                        let target_indices: Vec<usize> = oc
                            .target_cols
                            .iter()
                            .filter_map(|c| table.column_index(c))
                            .collect();
                        let idx_indices: Vec<usize> =
                            uidx.columns.iter().map(|ic| ic.col_idx).collect();
                        if target_indices != idx_indices {
                            return Err(Error::UniqueViolation {
                                table: table.name.clone(),
                                index: index.clone(),
                            });
                        }
                    }
                    match &oc.action {
                        OnConflictAction::DoNothing => continue,
                        OnConflictAction::DoUpdate(assigns) => {
                            let uidx = table.index_by_name(index).ok_or_else(|| {
                                Error::UniqueViolation {
                                    table: table.name.clone(),
                                    index: index.clone(),
                                }
                            })?;
                            let all_rows = tx.scan_table(
                                &table.name,
                                Bound::Unbounded,
                                Bound::Unbounded,
                                None,
                            )?;
                            let Some(conflict_row) = all_rows.into_iter().find(|r| {
                                uidx.columns
                                    .iter()
                                    .all(|ic| r.values[ic.col_idx] == full_vals[ic.col_idx])
                            }) else {
                                return Err(Error::UniqueViolation {
                                    table: table.name.clone(),
                                    index: index.clone(),
                                });
                            };
                            let mut scope_layout = RowLayout::from_table(&table.name, &table);
                            scope_layout.extend(&RowLayout::from_table("excluded", &table));
                            let mut combined_vals = conflict_row.values.clone();
                            combined_vals.extend_from_slice(&full_vals);

                            let mut updated = conflict_row.values;
                            for (cname, expr) in assigns {
                                let cidx = table.column_index(cname).ok_or_else(|| {
                                    Error::Schema(format!(
                                        "column `{}.{cname}` does not exist",
                                        table.name
                                    ))
                                })?;
                                if table.primary_key.iter().any(|pk| pk.col_idx == cidx) {
                                    return Err(Error::Schema(format!(
                                        "ON CONFLICT DO UPDATE cannot modify primary key column `{}.{cname}`",
                                        table.name
                                    )));
                                }
                                let v = eval_expr(expr, &scope_layout, &combined_vals, params)?;
                                updated[cidx] =
                                    coerce_value_for_col(v, table.columns[cidx].col_type)?;
                            }
                            tx.put(&table.name, updated.clone())?;
                            affected += 1;
                            if !ins.returning.is_empty() {
                                returned_rows.push(updated);
                            }
                        }
                    }
                }
                Err(e) => return Err(e),
            },
        }
    }

    let (columns, rows) = if ins.returning.is_empty() {
        (Vec::new(), Vec::new())
    } else {
        let layout = RowLayout::from_table(&table.name, &table);
        let (cols, proj, _) = project_rows(&ins.returning, &layout, &returned_rows, params)?;
        (cols, proj)
    };

    Ok(QueryResult {
        columns,
        rows,
        rows_affected: affected,
        plan_summary: plan_summary.to_string(),
    })
}

fn exec_update<D: Dir>(
    tx: &mut Tx<D>,
    upd: &UpdateStmt,
    scan: &ScanPlan,
    params: &[Value],
    plan_summary: &str,
) -> Result<QueryResult> {
    let table = tx.catalog().table(&upd.table)?.clone();
    let layout = RowLayout::from_table(&table.name, &table);
    let candidates = execute_scan(tx, &table, scan, params, None)?;

    let mut affected = 0u64;
    let mut returned_rows = Vec::new();
    for row in candidates {
        if let Some(ref sel) = upd.selection
            && !is_truthy(&eval_expr(sel, &layout, &row.values, params)?)
        {
            continue;
        }
        let mut updated = row.values.clone();
        for (cname, expr) in &upd.assignments {
            let cidx = table.column_index(cname).ok_or_else(|| {
                Error::Schema(format!("column `{}.{cname}` does not exist", table.name))
            })?;
            let v = eval_expr(expr, &layout, &row.values, params)?;
            updated[cidx] = coerce_value_for_col(v, table.columns[cidx].col_type)?;
        }
        tx.put(&table.name, updated.clone())?;
        affected += 1;
        if !upd.returning.is_empty() {
            returned_rows.push(updated);
        }
    }

    let (columns, rows) = if upd.returning.is_empty() {
        (Vec::new(), Vec::new())
    } else {
        let (cols, proj, _) = project_rows(&upd.returning, &layout, &returned_rows, params)?;
        (cols, proj)
    };

    Ok(QueryResult {
        columns,
        rows,
        rows_affected: affected,
        plan_summary: plan_summary.to_string(),
    })
}

fn exec_delete<D: Dir>(
    tx: &mut Tx<D>,
    del: &DeleteStmt,
    scan: &ScanPlan,
    params: &[Value],
    plan_summary: &str,
) -> Result<QueryResult> {
    let table = tx.catalog().table(&del.table)?.clone();
    let layout = RowLayout::from_table(&table.name, &table);
    let candidates = execute_scan(tx, &table, scan, params, None)?;

    let mut affected = 0u64;
    let mut returned_rows = Vec::new();
    for row in candidates {
        if let Some(ref sel) = del.selection
            && !is_truthy(&eval_expr(sel, &layout, &row.values, params)?)
        {
            continue;
        }
        let pk_vals: Vec<Value> = table
            .primary_key
            .iter()
            .map(|pk| row.values[pk.col_idx].clone())
            .collect();
        if tx.delete(&table.name, &pk_vals)? {
            affected += 1;
            if !del.returning.is_empty() {
                returned_rows.push(row.values);
            }
        }
    }

    let (columns, rows) = if del.returning.is_empty() {
        (Vec::new(), Vec::new())
    } else {
        let (cols, proj, _) = project_rows(&del.returning, &layout, &returned_rows, params)?;
        (cols, proj)
    };

    Ok(QueryResult {
        columns,
        rows,
        rows_affected: affected,
        plan_summary: plan_summary.to_string(),
    })
}

// ---------------------------------------------------------------------------
// Expression & Aggregate Evaluators (3-valued SQL NULL logic + JSONB)
// ---------------------------------------------------------------------------

fn eval_scalar_no_row(expr: &Expr, params: &[Value]) -> Result<Value> {
    let empty = RowLayout { cols: Vec::new() };
    eval_expr(expr, &empty, &[], params)
}

fn eval_agg_expr(
    expr: &Expr,
    layout: &RowLayout,
    group_rows: &[&Vec<Value>],
    params: &[Value],
) -> Result<Value> {
    if !expr_contains_aggregate(expr) {
        return match group_rows.first() {
            Some(row) => eval_expr(expr, layout, row, params),
            None => eval_scalar_no_row(expr, params),
        };
    }

    match expr {
        Expr::Function {
            name,
            args,
            star,
            distinct,
        } if matches!(name.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX") => {
            if *star && name == "COUNT" {
                return Ok(Value::Int(group_rows.len() as i64));
            }
            let arg = args
                .first()
                .ok_or_else(|| Error::Schema(format!("{name}() requires an argument")))?;

            let mut vals = Vec::new();
            let mut seen_distinct: std::collections::HashSet<Vec<u8>> =
                std::collections::HashSet::new();
            for row in group_rows {
                let v = eval_expr(arg, layout, row, params)?;
                if v.is_null() {
                    continue;
                }
                if *distinct {
                    let mut enc = Vec::new();
                    v.encode_row_val(&mut enc);
                    if !seen_distinct.insert(enc) {
                        continue;
                    }
                }
                vals.push(v);
            }

            match name.as_str() {
                "COUNT" => Ok(Value::Int(vals.len() as i64)),
                "SUM" => {
                    if vals.is_empty() {
                        return Ok(Value::Null);
                    }
                    let mut has_float = false;
                    let mut sum_i: i64 = 0;
                    let mut sum_f: f64 = 0.0;
                    for v in &vals {
                        match v {
                            Value::Int(n) => {
                                sum_i = sum_i.saturating_add(*n);
                                sum_f += *n as f64;
                            }
                            Value::UInt(n) => {
                                sum_i = sum_i.saturating_add(*n as i64);
                                sum_f += *n as f64;
                            }
                            Value::Float(f) => {
                                has_float = true;
                                sum_f += *f;
                            }
                            _ => {
                                return Err(Error::Schema(format!(
                                    "SUM() expects numeric values, got {v:?}"
                                )));
                            }
                        }
                    }
                    Ok(if has_float {
                        Value::Float(sum_f)
                    } else {
                        Value::Int(sum_i)
                    })
                }
                "AVG" => {
                    if vals.is_empty() {
                        return Ok(Value::Null);
                    }
                    let mut sum = 0.0f64;
                    for v in &vals {
                        sum += value_to_f64(v)?;
                    }
                    Ok(Value::Float(sum / vals.len() as f64))
                }
                "MIN" => {
                    let mut best: Option<Value> = None;
                    for v in vals {
                        best = Some(match best {
                            None => v,
                            Some(cur) => {
                                if compare_values_checked(&v, &cur)? == Ordering::Less {
                                    v
                                } else {
                                    cur
                                }
                            }
                        });
                    }
                    Ok(best.unwrap_or(Value::Null))
                }
                "MAX" => {
                    let mut best: Option<Value> = None;
                    for v in vals {
                        best = Some(match best {
                            None => v,
                            Some(cur) => {
                                if compare_values_checked(&v, &cur)? == Ordering::Greater {
                                    v
                                } else {
                                    cur
                                }
                            }
                        });
                    }
                    Ok(best.unwrap_or(Value::Null))
                }
                _ => unreachable!(),
            }
        }
        Expr::Binary { left, op, right } => {
            let l = eval_agg_expr(left, layout, group_rows, params)?;
            let r = eval_agg_expr(right, layout, group_rows, params)?;
            eval_binary_op(*op, l, r)
        }
        Expr::Unary { op, expr } => {
            let v = eval_agg_expr(expr, layout, group_rows, params)?;
            eval_unary_op(*op, v)
        }
        Expr::Function { name, args, .. } => {
            let evaled: Vec<Value> = args
                .iter()
                .map(|a| eval_agg_expr(a, layout, group_rows, params))
                .collect::<Result<_>>()?;
            eval_scalar_function(name, &evaled)
        }
        _ => Err(Error::Schema(
            "unsupported nested aggregate expression".into(),
        )),
    }
}

fn eval_expr(expr: &Expr, layout: &RowLayout, row: &[Value], params: &[Value]) -> Result<Value> {
    eval_expr_depth(expr, layout, row, params, 0)
}

fn eval_expr_depth(
    expr: &Expr,
    layout: &RowLayout,
    row: &[Value],
    params: &[Value],
    depth: usize,
) -> Result<Value> {
    const MAX_EVAL_DEPTH: usize = 256;
    if depth > MAX_EVAL_DEPTH {
        return Err(Error::Schema(
            "SQL expression evaluation exceeded maximum recursion depth".into(),
        ));
    }
    let next_d = depth + 1;
    match expr {
        Expr::Literal(lit) => Ok(match lit {
            Literal::Null => Value::Null,
            Literal::Bool(b) => Value::Bool(*b),
            Literal::Int(i) => Value::Int(*i),
            Literal::Float(f) => Value::Float(*f),
            Literal::String(s) => Value::Text(s.clone()),
        }),
        Expr::Param(idx) => params.get(idx - 1).cloned().ok_or_else(|| {
            Error::Schema(format!(
                "missing SQL parameter ${idx} (supplied {} params)",
                params.len()
            ))
        }),
        Expr::Column { table, name } => {
            let idx = layout.resolve(table.as_deref(), name)?;
            Ok(row[idx].clone())
        }
        Expr::Unary { op, expr } => {
            let v = eval_expr_depth(expr, layout, row, params, next_d)?;
            eval_unary_op(*op, v)
        }
        Expr::Binary { left, op, right } => {
            // Short-circuit 3-valued AND/OR.
            if *op == BinaryOp::And {
                let l = eval_expr_depth(left, layout, row, params, next_d)?;
                if l == Value::Bool(false) {
                    return Ok(Value::Bool(false));
                }
                let r = eval_expr_depth(right, layout, row, params, next_d)?;
                return eval_binary_op(BinaryOp::And, l, r);
            }
            if *op == BinaryOp::Or {
                let l = eval_expr_depth(left, layout, row, params, next_d)?;
                if l == Value::Bool(true) {
                    return Ok(Value::Bool(true));
                }
                let r = eval_expr_depth(right, layout, row, params, next_d)?;
                return eval_binary_op(BinaryOp::Or, l, r);
            }
            let l = eval_expr_depth(left, layout, row, params, next_d)?;
            let r = eval_expr_depth(right, layout, row, params, next_d)?;
            eval_binary_op(*op, l, r)
        }
        Expr::IsNull { expr, negated } => {
            let is_n = eval_expr_depth(expr, layout, row, params, next_d)?.is_null();
            Ok(Value::Bool(if *negated { !is_n } else { is_n }))
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let v = eval_expr_depth(expr, layout, row, params, next_d)?;
            let lo = eval_expr_depth(low, layout, row, params, next_d)?;
            let hi = eval_expr_depth(high, layout, row, params, next_d)?;
            if v.is_null() || lo.is_null() || hi.is_null() {
                return Ok(Value::Null);
            }
            let inside = compare_values_checked(&v, &lo)? != Ordering::Less
                && compare_values_checked(&v, &hi)? != Ordering::Greater;
            Ok(Value::Bool(if *negated { !inside } else { inside }))
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let v = eval_expr_depth(expr, layout, row, params, next_d)?;
            if v.is_null() {
                return Ok(Value::Null);
            }
            let mut saw_null = false;
            for item in list {
                let iv = eval_expr_depth(item, layout, row, params, next_d)?;
                if iv.is_null() {
                    saw_null = true;
                } else if compare_values_checked(&v, &iv)? == Ordering::Equal {
                    return Ok(Value::Bool(!*negated));
                }
            }
            if saw_null {
                Ok(Value::Null)
            } else {
                Ok(Value::Bool(*negated))
            }
        }
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => {
            let v = eval_expr_depth(expr, layout, row, params, next_d)?;
            let p = eval_expr_depth(pattern, layout, row, params, next_d)?;
            if v.is_null() || p.is_null() {
                return Ok(Value::Null);
            }
            let (Value::Text(s), Value::Text(pat)) = (v, p) else {
                return Err(Error::Schema("LIKE requires TEXT operands".into()));
            };
            let matched = if *case_insensitive {
                like_match(&s.to_ascii_lowercase(), &pat.to_ascii_lowercase())
            } else {
                like_match(&s, &pat)
            };
            Ok(Value::Bool(if *negated { !matched } else { matched }))
        }
        Expr::Function { name, args, .. } => {
            let evaled: Vec<Value> = args
                .iter()
                .map(|a| eval_expr_depth(a, layout, row, params, next_d))
                .collect::<Result<_>>()?;
            eval_scalar_function(name, &evaled)
        }
        Expr::Case {
            when_then,
            else_expr,
        } => {
            for (w, t) in when_then {
                if is_truthy(&eval_expr_depth(w, layout, row, params, next_d)?) {
                    return eval_expr_depth(t, layout, row, params, next_d);
                }
            }
            match else_expr {
                Some(e) => eval_expr_depth(e, layout, row, params, next_d),
                None => Ok(Value::Null),
            }
        }
    }
}

fn eval_unary_op(op: UnaryOp, v: Value) -> Result<Value> {
    if v.is_null() {
        return Ok(Value::Null);
    }
    match (op, v) {
        (UnaryOp::Not, Value::Bool(b)) => Ok(Value::Bool(!b)),
        (UnaryOp::Neg, Value::Int(i)) => i
            .checked_neg()
            .map(Value::Int)
            .ok_or_else(|| Error::Schema("integer negation overflow".into())),
        (UnaryOp::Neg, Value::UInt(u)) => i64::try_from(u)
            .ok()
            .and_then(i64::checked_neg)
            .map(Value::Int)
            .ok_or_else(|| Error::Schema("integer negation overflow".into())),
        (UnaryOp::Neg, Value::Float(f)) => Ok(Value::Float(-f)),
        (op, other) => Err(Error::Schema(format!(
            "invalid unary operator {op:?} on {other:?}"
        ))),
    }
}

fn eval_binary_op(op: BinaryOp, l: Value, r: Value) -> Result<Value> {
    match op {
        BinaryOp::And => {
            if l == Value::Bool(false) || r == Value::Bool(false) {
                return Ok(Value::Bool(false));
            }
            if l.is_null() || r.is_null() {
                return Ok(Value::Null);
            }
            Ok(Value::Bool(is_truthy(&l) && is_truthy(&r)))
        }
        BinaryOp::Or => {
            if l == Value::Bool(true) || r == Value::Bool(true) {
                return Ok(Value::Bool(true));
            }
            if l.is_null() || r.is_null() {
                return Ok(Value::Null);
            }
            Ok(Value::Bool(is_truthy(&l) || is_truthy(&r)))
        }
        BinaryOp::JsonGet | BinaryOp::JsonGetText => {
            if l.is_null() || r.is_null() {
                return Ok(Value::Null);
            }
            let Value::Json(doc) = l else {
                return Err(Error::Schema(
                    "JSON operator `->`/`->>` requires a JSONB left operand".into(),
                ));
            };
            let seg = match r {
                Value::Text(s) => s,
                Value::Int(i) => i.to_string(),
                Value::UInt(u) => u.to_string(),
                other => {
                    return Err(Error::Schema(format!(
                        "JSON key must be text or int, got {other:?}"
                    )));
                }
            };
            let Some(found) = doc.get_path(&[seg.as_str()]) else {
                return Ok(Value::Null);
            };
            if op == BinaryOp::JsonGet {
                Ok(Value::Json(found.clone()))
            } else {
                Ok(match found {
                    JsonValue::Null => Value::Null,
                    JsonValue::String(s) => Value::Text(s.clone()),
                    JsonValue::Bool(b) => Value::Text(b.to_string()),
                    JsonValue::Int(i) => Value::Text(i.to_string()),
                    JsonValue::Float(f) => Value::Text(f.to_string()),
                    other => Value::Text(format!("{other:?}")),
                })
            }
        }
        _ => {
            if l.is_null() || r.is_null() {
                return Ok(Value::Null);
            }
            match op {
                BinaryOp::Eq => Ok(Value::Bool(
                    compare_values_checked(&l, &r)? == Ordering::Equal,
                )),
                BinaryOp::Neq => Ok(Value::Bool(
                    compare_values_checked(&l, &r)? != Ordering::Equal,
                )),
                BinaryOp::Lt => Ok(Value::Bool(
                    compare_values_checked(&l, &r)? == Ordering::Less,
                )),
                BinaryOp::Lte => Ok(Value::Bool(
                    compare_values_checked(&l, &r)? != Ordering::Greater,
                )),
                BinaryOp::Gt => Ok(Value::Bool(
                    compare_values_checked(&l, &r)? == Ordering::Greater,
                )),
                BinaryOp::Gte => Ok(Value::Bool(
                    compare_values_checked(&l, &r)? != Ordering::Less,
                )),
                BinaryOp::Concat => match (l, r) {
                    (Value::Text(a), Value::Text(b)) => {
                        let new_len = a.len().saturating_add(b.len());
                        if new_len > crate::page::MAX_VALUE_SIZE {
                            return Err(Error::ValueTooLarge {
                                len: new_len,
                                max: crate::page::MAX_VALUE_SIZE,
                            });
                        }
                        Ok(Value::Text(format!("{a}{b}")))
                    }
                    (a, b) => Err(Error::Schema(format!(
                        "concat `||` requires TEXT operands, got {a:?} and {b:?}"
                    ))),
                },
                BinaryOp::Match => match (l, r) {
                    (Value::Text(doc), Value::Text(q)) => {
                        Ok(Value::Bool(inline_bm25_score(&doc, &q) > 0.0))
                    }
                    _ => Ok(Value::Bool(false)),
                },
                BinaryOp::Near => {
                    let lv = value_to_f32_vec(&l)?;
                    let rv = value_to_f32_vec(&r)?;
                    Ok(Value::Bool(lv.is_some() && rv.is_some()))
                }
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
                    eval_arith(op, l, r)
                }
                _ => unreachable!(),
            }
        }
    }
}

fn eval_arith(op: BinaryOp, l: Value, r: Value) -> Result<Value> {
    if matches!(l, Value::Float(_)) || matches!(r, Value::Float(_)) {
        let a = value_to_f64(&l)?;
        let b = value_to_f64(&r)?;
        return Ok(Value::Float(match op {
            BinaryOp::Add => a + b,
            BinaryOp::Sub => a - b,
            BinaryOp::Mul => a * b,
            BinaryOp::Div => {
                if b == 0.0 {
                    return Err(Error::Schema("division by zero".into()));
                }
                a / b
            }
            BinaryOp::Mod => {
                if b == 0.0 {
                    return Err(Error::Schema("modulo by zero".into()));
                }
                a % b
            }
            _ => unreachable!(),
        }));
    }
    let a = value_to_i64(&l)?;
    let b = value_to_i64(&r)?;
    Ok(Value::Int(match op {
        BinaryOp::Add => a
            .checked_add(b)
            .ok_or_else(|| Error::Schema("integer addition overflow".into()))?,
        BinaryOp::Sub => a
            .checked_sub(b)
            .ok_or_else(|| Error::Schema("integer subtraction overflow".into()))?,
        BinaryOp::Mul => a
            .checked_mul(b)
            .ok_or_else(|| Error::Schema("integer multiplication overflow".into()))?,
        BinaryOp::Div => {
            if b == 0 {
                return Err(Error::Schema("division by zero".into()));
            }
            a.checked_div(b)
                .ok_or_else(|| Error::Schema("integer division overflow".into()))?
        }
        BinaryOp::Mod => {
            if b == 0 {
                return Err(Error::Schema("modulo by zero".into()));
            }
            a.checked_rem(b)
                .ok_or_else(|| Error::Schema("integer modulo overflow".into()))?
        }
        _ => unreachable!(),
    }))
}

fn eval_scalar_function(name: &str, args: &[Value]) -> Result<Value> {
    match name {
        "COALESCE" => {
            for v in args {
                if !v.is_null() {
                    return Ok(v.clone());
                }
            }
            Ok(Value::Null)
        }
        "LOWER" => match args.first() {
            Some(Value::Null) => Ok(Value::Null),
            Some(Value::Text(s)) => Ok(Value::Text(s.to_lowercase())),
            other => Err(Error::Schema(format!(
                "LOWER() expects TEXT, got {other:?}"
            ))),
        },
        "UPPER" => match args.first() {
            Some(Value::Null) => Ok(Value::Null),
            Some(Value::Text(s)) => Ok(Value::Text(s.to_uppercase())),
            other => Err(Error::Schema(format!(
                "UPPER() expects TEXT, got {other:?}"
            ))),
        },
        "LENGTH" => match args.first() {
            Some(Value::Null) => Ok(Value::Null),
            Some(Value::Text(s)) => Ok(Value::Int(s.chars().count() as i64)),
            Some(Value::Bytes(b)) => Ok(Value::Int(b.len() as i64)),
            other => Err(Error::Schema(format!(
                "LENGTH() expects TEXT or BYTES, got {other:?}"
            ))),
        },
        "BM25" => match (args.first(), args.get(1)) {
            (Some(Value::Text(doc)), Some(Value::Text(q))) => {
                Ok(Value::Float(inline_bm25_score(doc, q)))
            }
            (Some(Value::Null), _) | (_, Some(Value::Null)) => Ok(Value::Float(0.0)),
            _ => Err(Error::Schema(
                "BM25(text, query) expects two TEXT arguments".into(),
            )),
        },
        "DISTANCE" => match (args.first(), args.get(1)) {
            (Some(a), Some(b)) => {
                let (Some(va), Some(vb)) = (value_to_f32_vec(a)?, value_to_f32_vec(b)?) else {
                    return Ok(Value::Null);
                };
                Ok(Value::Float(exact_vector_distance(
                    &va,
                    &vb,
                    VectorMetric::Cosine,
                )?))
            }
            _ => Err(Error::Schema(
                "DISTANCE(vec_a, vec_b) expects two vector arguments".into(),
            )),
        },
        other => Err(Error::Schema(format!("unknown SQL function `{other}`"))),
    }
}

fn coerce_value_for_col(val: Value, col_ty: ColumnType) -> Result<Value> {
    if val.is_null() {
        return Ok(Value::Null);
    }
    let coerced = match (val, col_ty) {
        (Value::Int(i), target) => coerce_int_to_type(i, target)?,
        (Value::UInt(u), ColumnType::Int) => {
            let i = i64::try_from(u)
                .map_err(|_| Error::Schema(format!("unsigned integer {u} overflows INT")))?;
            Value::Int(i)
        }
        (Value::UInt(u), ColumnType::Timestamp) => {
            let i = i64::try_from(u)
                .map_err(|_| Error::Schema(format!("unsigned integer {u} overflows TIMESTAMP")))?;
            Value::Timestamp(i)
        }
        (Value::UInt(u), ColumnType::Float) => Value::Float(u as f64),
        (v, _) => v,
    };
    if !coerced.matches_type(col_ty, true) {
        return Err(Error::Schema(format!(
            "type mismatch: expected {col_ty:?}, got {coerced:?}"
        )));
    }
    Ok(coerced)
}

#[inline]
fn is_truthy(v: &Value) -> bool {
    matches!(v, Value::Bool(true))
}

fn value_to_i64(v: &Value) -> Result<i64> {
    match v {
        Value::Int(i) => Ok(*i),
        Value::UInt(u) => i64::try_from(*u)
            .map_err(|_| Error::Schema(format!("unsigned integer {u} overflows INT"))),
        Value::Timestamp(t) => Ok(*t),
        other => Err(Error::Schema(format!("expected integer, got {other:?}"))),
    }
}

fn value_to_usize(v: &Value) -> Result<usize> {
    let i = value_to_i64(v)?;
    if i < 0 {
        return Err(Error::Schema(format!(
            "expected non-negative count, got {i}"
        )));
    }
    Ok(i as usize)
}

fn value_to_f64(v: &Value) -> Result<f64> {
    match v {
        Value::Float(f) => Ok(*f),
        Value::Int(i) => Ok(*i as f64),
        Value::UInt(u) => Ok(*u as f64),
        other => Err(Error::Schema(format!("expected number, got {other:?}"))),
    }
}

fn compare_values_checked(a: &Value, b: &Value) -> Result<Ordering> {
    match (a, b) {
        (Value::Null, Value::Null) => Ok(Ordering::Equal),
        (Value::Null, _) => Ok(Ordering::Less),
        (_, Value::Null) => Ok(Ordering::Greater),
        (Value::Bool(x), Value::Bool(y)) => Ok(x.cmp(y)),
        (Value::Int(x), Value::Int(y)) => Ok(x.cmp(y)),
        (Value::UInt(x), Value::UInt(y)) => Ok(x.cmp(y)),
        (Value::Int(x), Value::UInt(y)) => Ok(if *x < 0 {
            Ordering::Less
        } else {
            (*x as u64).cmp(y)
        }),
        (Value::UInt(x), Value::Int(y)) => Ok(if *y < 0 {
            Ordering::Greater
        } else {
            x.cmp(&(*y as u64))
        }),
        (Value::Timestamp(x), Value::Timestamp(y)) => Ok(x.cmp(y)),
        (Value::Timestamp(x), Value::Int(y)) => Ok(x.cmp(y)),
        (Value::Int(x), Value::Timestamp(y)) => Ok(x.cmp(y)),
        (Value::Timestamp(x), Value::UInt(y)) => Ok(if *x < 0 {
            Ordering::Less
        } else {
            (*x as u64).cmp(y)
        }),
        (Value::UInt(x), Value::Timestamp(y)) => Ok(if *y < 0 {
            Ordering::Greater
        } else {
            x.cmp(&(*y as u64))
        }),
        (Value::Float(x), Value::Float(y)) => Ok(x.total_cmp(y)),
        (Value::Float(x), Value::Int(y)) => Ok(x.total_cmp(&(*y as f64))),
        (Value::Int(x), Value::Float(y)) => Ok((*x as f64).total_cmp(y)),
        (Value::Float(x), Value::UInt(y)) => Ok(x.total_cmp(&(*y as f64))),
        (Value::UInt(x), Value::Float(y)) => Ok((*x as f64).total_cmp(y)),
        (Value::Float(x), Value::Timestamp(y)) => Ok(x.total_cmp(&(*y as f64))),
        (Value::Timestamp(x), Value::Float(y)) => Ok((*x as f64).total_cmp(y)),
        (Value::Text(x), Value::Text(y)) => Ok(x.cmp(y)),
        (Value::Bytes(x), Value::Bytes(y)) => Ok(x.cmp(y)),
        (Value::Json(x), Value::Json(y)) => Ok(x.cmp_total(y)),
        _ => Err(Error::Schema(format!(
            "cannot compare incompatible SQL values {a:?} and {b:?}"
        ))),
    }
}

fn compare_values_order(a: &Value, b: &Value) -> Ordering {
    fn variant_rank(v: &Value) -> u8 {
        match v {
            Value::Null => 0,
            Value::Bool(_) => 1,
            Value::Int(_) | Value::UInt(_) | Value::Timestamp(_) | Value::Float(_) => 2,
            Value::Text(_) => 3,
            Value::Bytes(_) => 4,
            Value::Json(_) => 5,
        }
    }
    match compare_values_checked(a, b) {
        Ok(ord) => ord,
        Err(_) => variant_rank(a).cmp(&variant_rank(b)),
    }
}

fn hash_key_for_value(v: &Value) -> Vec<u8> {
    // Normalize Int/UInt/Timestamp so joins between `INT` and `UINT` match seamlessly!
    let mut out = Vec::new();
    match v {
        Value::Int(i) if *i >= 0 => Value::UInt(*i as u64).encode_row_val(&mut out),
        Value::Timestamp(t) if *t >= 0 => Value::UInt(*t as u64).encode_row_val(&mut out),
        other => other.encode_row_val(&mut out),
    }
    out
}

fn like_match(text: &str, pattern: &str) -> bool {
    let t: Vec<char> = text.chars().collect();
    let p: Vec<char> = pattern.chars().collect();
    let (mut ti, mut pi) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti: usize = 0;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '_' || p[pi] == t[ti]) {
            ti += 1;
            pi += 1;
        } else if pi < p.len() && p[pi] == '%' {
            star_pi = Some(pi);
            pi += 1;
            star_ti = ti;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '%' {
        pi += 1;
    }
    pi == p.len()
}

fn find_binary_op_in_where(expr: &Expr, target: BinaryOp) -> Option<(&Expr, &Expr)> {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            find_binary_op_in_where(left, target).or_else(|| find_binary_op_in_where(right, target))
        }
        Expr::Binary { left, op, right } if *op == target => Some((left.as_ref(), right.as_ref())),
        _ => None,
    }
}

fn expr_col_label(expr: &Expr) -> String {
    match expr {
        Expr::Column { name, .. } => name.clone(),
        Expr::Function {
            name, star: true, ..
        } => format!("{}(*)", name.to_ascii_lowercase()),
        Expr::Function { name, .. } => name.to_ascii_lowercase(),
        _ => "expr".to_string(),
    }
}
