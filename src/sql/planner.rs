//! Offline SQL binder, type-checker, rule-based index-aware query planner,
//! `plan --diff` schema analyzer, and Tier 0 `boxc` codegen metadata.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::error::{Error, Result};
use crate::key::{ColumnType, JsonValue, SortDir, Value};
use crate::schema::{
    Catalog, ColumnDef, IndexCol, IndexKind, TableBuilder, TableSchema, VectorMetric,
};
use crate::sql::ast::*;
use crate::sql::parser::{parse_sql, parse_sql_script};

/// Severity classification emitted by [`diff_catalogs`] for `bebox plan --diff`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiffSeverity {
    /// Safe online addition (new table, new nullable/defaulted column via `schema_epoch`).
    Additive,
    /// Online secondary index build (backfills existing rows).
    IndexBuild,
    /// Breaking change requiring explicit migration or review.
    Breaking,
}

/// One schema change entry produced by [`diff_catalogs`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaDiffEntry {
    pub severity: DiffSeverity,
    pub table: String,
    pub description: String,
}

/// Static warning emitted during offline query planning (e.g. for `bebox check` / `plan`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanWarning {
    UnindexedFullScan { table: String, reason: String },
    UnindexedJoin { left: String, right: String },
}

/// Output column metadata inferred statically at prepare time (used by `boxc` Tier 0 codegen).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundColumn {
    pub name: String,
    pub col_type: Option<ColumnType>,
    pub nullable: bool,
}

/// Bound range endpoint for an index range column (`inclusive == true` for `>=` / `<=`).
#[derive(Debug, Clone, PartialEq)]
pub struct RangeBoundExpr {
    pub expr: Expr,
    pub inclusive: bool,
}

/// Chosen physical access path for scanning a base table.
#[derive(Debug, Clone, PartialEq)]
pub enum ScanPlan {
    /// Exact primary-key point lookup (`O(log N)`, records exact `ReadKey`).
    PrimaryPointLookup { table: String, pk_exprs: Vec<Expr> },
    /// Primary-key or secondary-index prefix/range scan (records exact `IndexRangeDep`).
    IndexScan {
        table: String,
        /// `"PRIMARY"` or secondary index name.
        index_name: String,
        /// Leading equality predicates matching `index.columns[0..eq_exprs.len()]`.
        eq_exprs: Vec<Expr>,
        /// Optional range predicate on `index.columns[eq_exprs.len()]`.
        range_col_dir: Option<SortDir>,
        lower: Option<RangeBoundExpr>,
        upper: Option<RangeBoundExpr>,
        /// True when the index's physical order already satisfies `ORDER BY`.
        order_satisfied: bool,
    },
    /// CoW-paged BM25 Full-Text search on a `FULLTEXT` index (pre-ranked by BM25 descending).
    FullTextSearch {
        table: String,
        index_name: String,
        query_expr: Expr,
    },
    /// CoW-paged Int8-quantized nearest-neighbor vector search (pre-ranked by distance ascending).
    VectorSearch {
        table: String,
        index_name: String,
        query_expr: Expr,
        metric: VectorMetric,
    },
    /// Sequential full scan of all primary rows in `table`.
    FullTableScan { table: String },
}

/// Chosen physical join strategy for a `JOIN` clause.
#[derive(Debug, Clone, PartialEq)]
pub enum JoinStrategy {
    /// Index-nested-loop join probing `"PRIMARY"` or a B+-tree secondary index on the right table.
    IndexNestedLoop {
        /// Right-hand physical table name.
        table: String,
        /// `"PRIMARY"` or secondary B+-tree index name.
        index_name: String,
        /// Leading equality predicates matching `index.columns[0..eq_exprs.len()]`.
        eq_exprs: Vec<Expr>,
        /// Optional range predicate on `index.columns[eq_exprs.len()]`.
        range_col_dir: Option<SortDir>,
        lower: Option<RangeBoundExpr>,
        upper: Option<RangeBoundExpr>,
        /// True when `index_name == "PRIMARY"` and `eq_exprs` covers the entire primary key.
        is_primary_point_lookup: bool,
    },
    /// Equi-join executed via in-memory hash table on `(left_expr, right_expr)`.
    HashJoin { left_expr: Expr, right_expr: Expr },
    /// General nested-loop fallback for non-equi join conditions.
    NestedLoop,
}

/// Physical execution plan for a single `SELECT` block.
#[derive(Debug, Clone, PartialEq)]
pub struct SelectPlan {
    pub base_scan: Option<ScanPlan>,
    pub join_strategies: Vec<JoinStrategy>,
    pub has_aggregation: bool,
    pub output_columns: Vec<BoundColumn>,
}

/// Compiled, statically validated SQL statement + physical plan + codegen metadata.
#[derive(Debug, Clone)]
pub struct PreparedQuery {
    pub sql: String,
    pub statement: Statement,
    pub cte_plans: Vec<(String, SelectPlan)>,
    pub select_plan: Option<SelectPlan>,
    pub dml_scan: Option<ScanPlan>,
    pub output_columns: Vec<BoundColumn>,
    pub param_types: Vec<Option<ColumnType>>,
    pub warnings: Vec<PlanWarning>,
    pub plan_summary: String,
}

impl PreparedQuery {
    /// Exports a compact codegen descriptor for `boxc` Tier 0 static handler fusion.
    pub fn codegen_spec(&self) -> QueryCodegenSpec {
        QueryCodegenSpec {
            sql: self.sql.clone(),
            output_columns: self.output_columns.clone(),
            param_types: self.param_types.clone(),
            has_unindexed_scan: self
                .warnings
                .iter()
                .any(|w| matches!(w, PlanWarning::UnindexedFullScan { .. })),
            plan_summary: self.plan_summary.clone(),
        }
    }
}

/// Static codegen descriptor consumed by `boxc` / SDK generators to emit typed Rust/TS decoders.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryCodegenSpec {
    pub sql: String,
    pub output_columns: Vec<BoundColumn>,
    pub param_types: Vec<Option<ColumnType>>,
    pub has_unindexed_scan: bool,
    pub plan_summary: String,
}

/// Compiles a declarative SQL schema script (`CREATE TABLE`, `ALTER TABLE`, `CREATE INDEX`)
/// offline into a [`Catalog`] without opening any database files.
pub fn catalog_from_sql(schema_sql: &str) -> Result<Catalog> {
    let stmts = parse_sql_script(schema_sql)?;
    let mut cat = Catalog::new();
    for stmt in stmts {
        match stmt {
            Statement::CreateTable(ct) => {
                if ct.if_not_exists && cat.tables.contains_key(&ct.name) {
                    continue;
                }
                let builder = table_builder_from_ast(&ct)?;
                cat.create_table(builder)?;
            }
            Statement::AlterTableAddColumn(al) => {
                let col = sql_col_to_col_def(&al.column)?;
                cat.add_column(&al.table, col)?;
            }
            Statement::CreateIndex(ci) => {
                if ci.if_not_exists
                    && cat
                        .table(&ci.table)
                        .ok()
                        .and_then(|t| t.index_by_name(&ci.name))
                        .is_some()
                {
                    continue;
                }
                let cols: Vec<(&str, SortDir)> =
                    ci.columns.iter().map(|(c, d)| (c.as_str(), *d)).collect();
                cat.add_typed_index(&ci.table, &ci.name, &cols, ci.kind)?;
            }
            other => {
                return Err(Error::Schema(format!(
                    "expected DDL statement in schema script, found {other:?}"
                )));
            }
        }
    }
    Ok(cat)
}

/// Converts a parsed `CREATE TABLE` AST into a [`TableBuilder`].
pub fn table_builder_from_ast(ct: &CreateTableStmt) -> Result<TableBuilder> {
    let mut builder = TableBuilder::new(&ct.name);
    for col in &ct.columns {
        builder = builder.column(sql_col_to_col_def(col)?);
        if col.unique && !col.primary_key {
            builder = builder.index(
                format!("uniq_{}_{}", ct.name, col.name),
                &[(col.name.as_str(), SortDir::Asc)],
                true,
            );
        }
    }
    let pk: Vec<(&str, SortDir)> = ct
        .primary_key
        .iter()
        .map(|(c, d)| (c.as_str(), *d))
        .collect();
    builder = builder.primary_key(&pk);
    Ok(builder)
}

/// Converts a parsed SQL column definition into a [`ColumnDef`].
pub fn sql_col_to_col_def(col: &SqlColumnDef) -> Result<ColumnDef> {
    let mut def = ColumnDef::new(&col.name, col.col_type);
    if col.nullable {
        def = def.nullable();
    }
    if let Some(ref expr) = col.default {
        let val = eval_const_default(expr, col.col_type)?;
        def = def.with_default(val);
    }
    Ok(def)
}

fn eval_const_default(expr: &Expr, target_ty: ColumnType) -> Result<Value> {
    match expr {
        Expr::Literal(Literal::Null) => Ok(Value::Null),
        Expr::Literal(Literal::Bool(b)) => Ok(Value::Bool(*b)),
        Expr::Literal(Literal::Int(i)) => coerce_int_to_type(*i, target_ty),
        Expr::Literal(Literal::Float(f)) => Ok(Value::Float(*f)),
        Expr::Literal(Literal::String(s)) => {
            if target_ty == ColumnType::Json {
                Ok(Value::Json(JsonValue::String(s.clone())))
            } else {
                Ok(Value::Text(s.clone()))
            }
        }
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => match expr.as_ref() {
            Expr::Literal(Literal::Int(i)) => coerce_int_to_type(-i, target_ty),
            Expr::Literal(Literal::Float(f)) => Ok(Value::Float(-f)),
            _ => Err(Error::Schema("invalid negative DEFAULT expression".into())),
        },
        _ => Err(Error::Schema(
            "DEFAULT value must be a constant literal".into(),
        )),
    }
}

pub(crate) fn coerce_int_to_type(i: i64, target: ColumnType) -> Result<Value> {
    match target {
        ColumnType::Int => Ok(Value::Int(i)),
        ColumnType::UInt => {
            if i < 0 {
                return Err(Error::Schema(format!(
                    "negative integer {i} cannot coerce to UINT"
                )));
            }
            Ok(Value::UInt(i as u64))
        }
        ColumnType::Timestamp => Ok(Value::Timestamp(i)),
        ColumnType::Float => Ok(Value::Float(i as f64)),
        other => Err(Error::Schema(format!(
            "cannot coerce integer literal {i} to {other:?}"
        ))),
    }
}

/// Compares two [`Catalog`]s and classifies every difference for `bebox plan --diff`.
pub fn diff_catalogs(old: &Catalog, new: &Catalog) -> Vec<SchemaDiffEntry> {
    let mut diffs = Vec::new();

    for (tname, old_t) in &old.tables {
        let Some(new_t) = new.tables.get(tname) else {
            diffs.push(SchemaDiffEntry {
                severity: DiffSeverity::Breaking,
                table: tname.clone(),
                description: format!("table `{tname}` dropped"),
            });
            continue;
        };

        // Check primary key changes.
        let old_pk: Vec<(&str, SortDir)> = old_t
            .primary_key
            .iter()
            .map(|pk| (old_t.columns[pk.col_idx].name.as_str(), pk.dir))
            .collect();
        let new_pk: Vec<(&str, SortDir)> = new_t
            .primary_key
            .iter()
            .map(|pk| (new_t.columns[pk.col_idx].name.as_str(), pk.dir))
            .collect();
        if old_pk != new_pk {
            diffs.push(SchemaDiffEntry {
                severity: DiffSeverity::Breaking,
                table: tname.clone(),
                description: format!("primary key changed on `{tname}`"),
            });
        }

        // Check existing columns for drops, positional shifts, type/nullability narrowing,
        // or breaking default removals.
        for (old_pos, old_col) in old_t.columns.iter().enumerate() {
            match new_t
                .column_index(&old_col.name)
                .map(|i| (i, &new_t.columns[i]))
            {
                None => diffs.push(SchemaDiffEntry {
                    severity: DiffSeverity::Breaking,
                    table: tname.clone(),
                    description: format!("column `{tname}.{}` dropped", old_col.name),
                }),
                Some((new_pos, new_col)) => {
                    if new_pos != old_pos {
                        diffs.push(SchemaDiffEntry {
                            severity: DiffSeverity::Breaking,
                            table: tname.clone(),
                            description: format!(
                                "column `{tname}.{}` moved position ({old_pos} -> {new_pos})",
                                old_col.name
                            ),
                        });
                    }
                    if old_col.col_type != new_col.col_type {
                        diffs.push(SchemaDiffEntry {
                            severity: DiffSeverity::Breaking,
                            table: tname.clone(),
                            description: format!(
                                "column `{tname}.{}` retyped {:?} -> {:?}",
                                old_col.name, old_col.col_type, new_col.col_type
                            ),
                        });
                    } else if old_col.nullable && !new_col.nullable {
                        diffs.push(SchemaDiffEntry {
                            severity: DiffSeverity::Breaking,
                            table: tname.clone(),
                            description: format!(
                                "column `{tname}.{}` tightened from NULL to NOT NULL",
                                old_col.name
                            ),
                        });
                    }
                    if !new_col.nullable && old_col.default.is_some() && new_col.default.is_none() {
                        diffs.push(SchemaDiffEntry {
                            severity: DiffSeverity::Breaking,
                            table: tname.clone(),
                            description: format!(
                                "NOT NULL column `{tname}.{}` dropped DEFAULT",
                                old_col.name
                            ),
                        });
                    } else if old_col.added_at_epoch > 1 && old_col.default != new_col.default {
                        diffs.push(SchemaDiffEntry {
                            severity: DiffSeverity::Breaking,
                            table: tname.clone(),
                            description: format!(
                                "epoch-added column `{tname}.{}` changed DEFAULT",
                                old_col.name
                            ),
                        });
                    }
                }
            }
        }

        // Check newly added columns.
        for new_col in &new_t.columns {
            if old_t.column_index(&new_col.name).is_none() {
                let sev = if new_col.nullable || new_col.default.is_some() {
                    DiffSeverity::Additive
                } else {
                    DiffSeverity::Breaking
                };
                diffs.push(SchemaDiffEntry {
                    severity: sev,
                    table: tname.clone(),
                    description: format!(
                        "column `{tname}.{}` ({:?}) added",
                        new_col.name, new_col.col_type
                    ),
                });
            }
        }

        // Check indexes (drops, in-place redefinitions, and additions).
        for old_idx in &old_t.indexes {
            match new_t.index_by_name(&old_idx.name) {
                None => {
                    diffs.push(SchemaDiffEntry {
                        severity: DiffSeverity::Breaking,
                        table: tname.clone(),
                        description: format!("index `{tname}.{}` dropped", old_idx.name),
                    });
                }
                Some(new_idx) => {
                    let old_cols: Vec<(&str, SortDir)> = old_idx
                        .columns
                        .iter()
                        .map(|ic| (old_t.columns[ic.col_idx].name.as_str(), ic.dir))
                        .collect();
                    let new_cols: Vec<(&str, SortDir)> = new_idx
                        .columns
                        .iter()
                        .map(|ic| (new_t.columns[ic.col_idx].name.as_str(), ic.dir))
                        .collect();
                    if old_idx.kind != new_idx.kind
                        || old_idx.unique != new_idx.unique
                        || old_cols != new_cols
                    {
                        diffs.push(SchemaDiffEntry {
                            severity: DiffSeverity::Breaking,
                            table: tname.clone(),
                            description: format!("index `{tname}.{}` redefined", old_idx.name),
                        });
                    }
                }
            }
        }
        for new_idx in &new_t.indexes {
            if old_t.index_by_name(&new_idx.name).is_none() {
                let sev = if new_idx.unique {
                    DiffSeverity::Breaking
                } else {
                    DiffSeverity::IndexBuild
                };
                diffs.push(SchemaDiffEntry {
                    severity: sev,
                    table: tname.clone(),
                    description: format!(
                        "{}index `{tname}.{}` added",
                        if new_idx.unique { "UNIQUE " } else { "" },
                        new_idx.name
                    ),
                });
            }
        }
    }

    for tname in new.tables.keys() {
        if !old.tables.contains_key(tname) {
            diffs.push(SchemaDiffEntry {
                severity: DiffSeverity::Additive,
                table: tname.clone(),
                description: format!("table `{tname}` created"),
            });
        }
    }

    diffs
}

/// Parses, binds, type-checks, and plans a SQL statement offline against `catalog`.
pub fn prepare_query(catalog: &Catalog, sql: &str) -> Result<PreparedQuery> {
    let statement = parse_sql(sql)?;
    prepare_statement(catalog, sql.to_string(), statement)
}

/// Binds and plans an already-parsed [`Statement`] against `catalog`.
pub fn prepare_statement(
    catalog: &Catalog,
    sql: String,
    statement: Statement,
) -> Result<PreparedQuery> {
    let mut warnings = Vec::new();
    let mut param_map: BTreeMap<usize, Option<ColumnType>> = BTreeMap::new();

    match &statement {
        Statement::Explain(inner) => {
            let inner_prep = prepare_statement(catalog, sql.clone(), (**inner).clone())?;
            Ok(PreparedQuery {
                sql,
                statement,
                cte_plans: inner_prep.cte_plans,
                select_plan: inner_prep.select_plan,
                dml_scan: inner_prep.dml_scan,
                output_columns: vec![BoundColumn {
                    name: "plan".into(),
                    col_type: Some(ColumnType::Text),
                    nullable: false,
                }],
                param_types: inner_prep.param_types,
                warnings: inner_prep.warnings,
                plan_summary: inner_prep.plan_summary,
            })
        }
        Statement::CreateTable(ct) => {
            let _ = table_builder_from_ast(ct)?;
            let summary = format!("DDL CreateTable({})", ct.name);
            Ok(PreparedQuery {
                sql,
                statement,
                cte_plans: Vec::new(),
                select_plan: None,
                dml_scan: None,
                output_columns: Vec::new(),
                param_types: Vec::new(),
                warnings,
                plan_summary: summary,
            })
        }
        Statement::AlterTableAddColumn(al) => {
            let _ = catalog.table(&al.table)?;
            let _ = sql_col_to_col_def(&al.column)?;
            let summary = format!("DDL AlterTableAddColumn({}.{})", al.table, al.column.name);
            Ok(PreparedQuery {
                sql,
                statement,
                cte_plans: Vec::new(),
                select_plan: None,
                dml_scan: None,
                output_columns: Vec::new(),
                param_types: Vec::new(),
                warnings,
                plan_summary: summary,
            })
        }
        Statement::CreateIndex(ci) => {
            let table = catalog.table(&ci.table)?;
            for (cname, _) in &ci.columns {
                if table.column_index(cname).is_none() {
                    return Err(Error::Schema(format!(
                        "column `{}.{cname}` does not exist",
                        ci.table
                    )));
                }
            }
            let summary = format!("DDL CreateIndex({}.{})", ci.table, ci.name);
            Ok(PreparedQuery {
                sql,
                statement,
                cte_plans: Vec::new(),
                select_plan: None,
                dml_scan: None,
                output_columns: Vec::new(),
                param_types: Vec::new(),
                warnings,
                plan_summary: summary,
            })
        }
        Statement::Select(q) => {
            let mut cte_schemas: BTreeMap<String, Vec<BoundColumn>> = BTreeMap::new();
            let mut cte_plans = Vec::new();
            for cte in &q.ctes {
                let plan = plan_select(
                    catalog,
                    &cte_schemas,
                    &cte.query,
                    &mut param_map,
                    &mut warnings,
                )?;
                cte_schemas.insert(cte.name.clone(), plan.output_columns.clone());
                cte_plans.push((cte.name.clone(), plan));
            }
            let main_plan = plan_select(
                catalog,
                &cte_schemas,
                &q.body,
                &mut param_map,
                &mut warnings,
            )?;
            let summary = format_query_plan(&cte_plans, &main_plan, &q.body);
            let output_columns = main_plan.output_columns.clone();
            Ok(PreparedQuery {
                sql,
                statement,
                cte_plans,
                select_plan: Some(main_plan),
                dml_scan: None,
                output_columns,
                param_types: finalize_params(param_map)?,
                warnings,
                plan_summary: summary,
            })
        }
        Statement::Insert(ins) => {
            let table = catalog.table(&ins.table)?;
            let target_cols: Vec<usize> = if ins.columns.is_empty() {
                (0..table.columns.len()).collect()
            } else {
                ins.columns
                    .iter()
                    .map(|c| {
                        table.column_index(c).ok_or_else(|| {
                            Error::Schema(format!("column `{}.{c}` does not exist", ins.table))
                        })
                    })
                    .collect::<Result<Vec<_>>>()?
            };
            let empty_scope = Scope::default();
            for row_exprs in &ins.values {
                if row_exprs.len() != target_cols.len() {
                    return Err(Error::Schema(format!(
                        "INSERT into `{}` expected {} values, got {}",
                        ins.table,
                        target_cols.len(),
                        row_exprs.len()
                    )));
                }
                for (expr, &cidx) in row_exprs.iter().zip(target_cols.iter()) {
                    bind_expr(
                        expr,
                        &empty_scope,
                        Some(table.columns[cidx].col_type),
                        &mut param_map,
                    )?;
                }
            }
            if let Some(ref oc) = ins.on_conflict {
                if !oc.target_cols.is_empty() {
                    let target_indices: Vec<usize> = oc
                        .target_cols
                        .iter()
                        .map(|cname| {
                            table.column_index(cname).ok_or_else(|| {
                                Error::Schema(format!(
                                    "ON CONFLICT column `{}.{cname}` does not exist",
                                    ins.table
                                ))
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let pk_indices: Vec<usize> =
                        table.primary_key.iter().map(|pk| pk.col_idx).collect();
                    let matches_pk = target_indices == pk_indices;
                    let matches_unique = table.indexes.iter().any(|idx| {
                        idx.unique
                            && idx.columns.iter().map(|ic| ic.col_idx).collect::<Vec<_>>()
                                == target_indices
                    });
                    if !matches_pk && !matches_unique {
                        return Err(Error::Schema(format!(
                            "ON CONFLICT ({}) does not match PRIMARY KEY or any UNIQUE index on `{}`",
                            oc.target_cols.join(", "),
                            ins.table
                        )));
                    }
                }
                if let OnConflictAction::DoUpdate(ref assigns) = oc.action {
                    let mut scope = Scope::default();
                    scope.add_table(table.name.clone(), table);
                    scope.add_table("excluded".to_string(), table);
                    for (cname, expr) in assigns {
                        let cidx = table.column_index(cname).ok_or_else(|| {
                            Error::Schema(format!("column `{}.{cname}` does not exist", ins.table))
                        })?;
                        if table.primary_key.iter().any(|pk| pk.col_idx == cidx) {
                            return Err(Error::Schema(format!(
                                "ON CONFLICT DO UPDATE cannot modify primary key column `{}.{cname}`",
                                ins.table
                            )));
                        }
                        bind_expr(
                            expr,
                            &scope,
                            Some(table.columns[cidx].col_type),
                            &mut param_map,
                        )?;
                    }
                }
            }
            let output_columns = bind_returning(table, &ins.returning, &mut param_map)?;
            let summary = format!("Insert({} rows={})", ins.table, ins.values.len());
            Ok(PreparedQuery {
                sql,
                statement,
                cte_plans: Vec::new(),
                select_plan: None,
                dml_scan: None,
                output_columns,
                param_types: finalize_params(param_map)?,
                warnings,
                plan_summary: summary,
            })
        }
        Statement::Update(upd) => {
            let table = catalog.table(&upd.table)?;
            let mut scope = Scope::default();
            scope.add_table(table.name.clone(), table);
            for (cname, expr) in &upd.assignments {
                let cidx = table.column_index(cname).ok_or_else(|| {
                    Error::Schema(format!("column `{}.{cname}` does not exist", upd.table))
                })?;
                if table.primary_key.iter().any(|pk| pk.col_idx == cidx) {
                    return Err(Error::Schema(format!(
                        "UPDATE cannot modify primary key column `{}.{cname}`",
                        upd.table
                    )));
                }
                bind_expr(
                    expr,
                    &scope,
                    Some(table.columns[cidx].col_type),
                    &mut param_map,
                )?;
            }
            if let Some(ref sel) = upd.selection {
                bind_expr(sel, &scope, Some(ColumnType::Bool), &mut param_map)?;
            }
            let scan = choose_scan_plan(
                table,
                &table.name,
                upd.selection.as_ref(),
                &[],
                &mut warnings,
            );
            let output_columns = bind_returning(table, &upd.returning, &mut param_map)?;
            let summary = format!("Update({}) <- {}", upd.table, format_scan(&scan));
            Ok(PreparedQuery {
                sql,
                statement,
                cte_plans: Vec::new(),
                select_plan: None,
                dml_scan: Some(scan),
                output_columns,
                param_types: finalize_params(param_map)?,
                warnings,
                plan_summary: summary,
            })
        }
        Statement::Delete(del) => {
            let table = catalog.table(&del.table)?;
            let mut scope = Scope::default();
            scope.add_table(table.name.clone(), table);
            if let Some(ref sel) = del.selection {
                bind_expr(sel, &scope, Some(ColumnType::Bool), &mut param_map)?;
            }
            let scan = choose_scan_plan(
                table,
                &table.name,
                del.selection.as_ref(),
                &[],
                &mut warnings,
            );
            let output_columns = bind_returning(table, &del.returning, &mut param_map)?;
            let summary = format!("Delete({}) <- {}", del.table, format_scan(&scan));
            Ok(PreparedQuery {
                sql,
                statement,
                cte_plans: Vec::new(),
                select_plan: None,
                dml_scan: Some(scan),
                output_columns,
                param_types: finalize_params(param_map)?,
                warnings,
                plan_summary: summary,
            })
        }
    }
}

#[derive(Default)]
struct Scope {
    sources: Vec<(String, Vec<BoundColumn>)>,
}

impl Scope {
    fn add_table(&mut self, alias: String, table: &TableSchema) {
        let cols = table
            .columns
            .iter()
            .map(|c| BoundColumn {
                name: c.name.clone(),
                col_type: Some(c.col_type),
                nullable: c.nullable,
            })
            .collect();
        self.sources.push((alias, cols));
    }

    fn add_cte(&mut self, alias: String, cols: Vec<BoundColumn>) {
        self.sources.push((alias, cols));
    }

    fn resolve(&self, table: Option<&str>, name: &str) -> Result<BoundColumn> {
        if let Some(t) = table {
            let (_, cols) = self
                .sources
                .iter()
                .find(|(alias, _)| alias == t)
                .ok_or_else(|| Error::Schema(format!("unknown table or alias `{t}`")))?;
            cols.iter()
                .find(|c| c.name == name)
                .cloned()
                .ok_or_else(|| Error::Schema(format!("column `{t}.{name}` does not exist")))
        } else {
            let mut found: Option<BoundColumn> = None;
            for (_, cols) in &self.sources {
                if let Some(c) = cols.iter().find(|c| c.name == name) {
                    if found.is_some() {
                        return Err(Error::Schema(format!(
                            "ambiguous column reference `{name}`; qualify with table alias"
                        )));
                    }
                    found = Some(c.clone());
                }
            }
            found.ok_or_else(|| Error::Schema(format!("column `{name}` does not exist")))
        }
    }
}

fn plan_select(
    catalog: &Catalog,
    ctes: &BTreeMap<String, Vec<BoundColumn>>,
    sel: &SelectStmt,
    param_map: &mut BTreeMap<usize, Option<ColumnType>>,
    warnings: &mut Vec<PlanWarning>,
) -> Result<SelectPlan> {
    let mut scope = Scope::default();
    let mut base_table_schema: Option<(&TableSchema, String)> = None;

    if let Some(ref from) = sel.from {
        if let Some(cte_cols) = ctes.get(&from.name) {
            scope.add_cte(from.exposed_name().to_string(), cte_cols.clone());
        } else {
            let tbl = catalog.table(&from.name)?;
            scope.add_table(from.exposed_name().to_string(), tbl);
            base_table_schema = Some((tbl, from.exposed_name().to_string()));
        }
    }

    let mut join_metas: Vec<(Scope, Scope, Option<&TableSchema>, String)> =
        Vec::with_capacity(sel.joins.len());
    for join in &sel.joins {
        let left_scope = Scope {
            sources: scope.sources.clone(),
        };
        let mut right_scope = Scope::default();
        let right_alias = join.table.exposed_name().to_string();
        let right_table = if let Some(cte_cols) = ctes.get(&join.table.name) {
            scope.add_cte(right_alias.clone(), cte_cols.clone());
            right_scope.add_cte(right_alias.clone(), cte_cols.clone());
            None
        } else {
            let tbl = catalog.table(&join.table.name)?;
            scope.add_table(right_alias.clone(), tbl);
            right_scope.add_table(right_alias.clone(), tbl);
            Some(tbl)
        };
        bind_expr(&join.on, &scope, Some(ColumnType::Bool), param_map)?;
        join_metas.push((left_scope, right_scope, right_table, right_alias));
    }

    if let Some(ref where_expr) = sel.selection {
        bind_expr(where_expr, &scope, Some(ColumnType::Bool), param_map)?;
    }

    let mut join_strategies = Vec::with_capacity(sel.joins.len());
    for (join, (left_scope, right_scope, right_table, right_alias)) in
        sel.joins.iter().zip(join_metas.iter())
    {
        let strat = choose_join_strategy(
            &join.on,
            join.kind,
            sel.selection.as_ref(),
            *right_table,
            right_alias,
            left_scope,
            right_scope,
        );
        if matches!(strat, JoinStrategy::NestedLoop)
            && let Some(ref from) = sel.from
        {
            warnings.push(PlanWarning::UnindexedJoin {
                left: from.name.clone(),
                right: join.table.name.clone(),
            });
        }
        join_strategies.push(strat);
    }

    for g in &sel.group_by {
        bind_expr(g, &scope, None, param_map)?;
    }

    if let Some(ref hav) = sel.having {
        bind_expr(hav, &scope, Some(ColumnType::Bool), param_map)?;
    }

    // Bind projection & detect aggregates.
    let mut output_columns = Vec::new();
    let mut has_agg = !sel.group_by.is_empty();
    for item in &sel.projection {
        match item {
            SelectItem::Wildcard => {
                for (_, cols) in &scope.sources {
                    output_columns.extend(cols.iter().cloned());
                }
            }
            SelectItem::QualifiedWildcard(alias) => {
                let (_, cols) =
                    scope
                        .sources
                        .iter()
                        .find(|(a, _)| a == alias)
                        .ok_or_else(|| {
                            Error::Schema(format!("unknown alias `{alias}` in `{alias}.*`"))
                        })?;
                output_columns.extend(cols.iter().cloned());
            }
            SelectItem::Expr { expr, alias } => {
                if expr_contains_aggregate(expr) {
                    has_agg = true;
                }
                let ty = bind_expr(expr, &scope, None, param_map)?;
                let name = alias.clone().unwrap_or_else(|| default_expr_name(expr));
                output_columns.push(BoundColumn {
                    name,
                    col_type: ty,
                    nullable: true,
                });
            }
        }
    }

    // Bind ORDER BY (may reference projection aliases OR base scope columns!).
    let mut order_scope = Scope {
        sources: scope.sources.clone(),
    };
    order_scope
        .sources
        .push(("_proj".into(), output_columns.clone()));
    for ob in &sel.order_by {
        // Resolve against base scope first, falling back to projection alias.
        if bind_expr(&ob.expr, &scope, None, param_map).is_err() {
            bind_expr(&ob.expr, &order_scope, None, param_map)?;
        }
    }

    if let Some(ref lim) = sel.limit {
        bind_expr(lim, &scope, Some(ColumnType::Int), param_map)?;
    }
    if let Some(ref off) = sel.offset {
        bind_expr(off, &scope, Some(ColumnType::Int), param_map)?;
    }

    // Only base single-table queries can push ORDER BY satisfaction straight into index scan.
    let order_for_scan: &[OrderByExpr] = if sel.joins.is_empty() && !has_agg {
        &sel.order_by
    } else {
        &[]
    };
    let base_scan = base_table_schema.map(|(tbl, alias)| {
        choose_scan_plan(
            tbl,
            &alias,
            sel.selection.as_ref(),
            order_for_scan,
            warnings,
        )
    });

    Ok(SelectPlan {
        base_scan,
        join_strategies,
        has_aggregation: has_agg,
        output_columns,
    })
}

fn choose_join_strategy(
    on: &Expr,
    kind: JoinKind,
    where_expr: Option<&Expr>,
    right_table: Option<&TableSchema>,
    right_alias: &str,
    left_scope: &Scope,
    right_scope: &Scope,
) -> JoinStrategy {
    let mut on_conjuncts = Vec::new();
    collect_conjuncts(on, &mut on_conjuncts);

    // 1. Prefer IndexNestedLoop when the right side is a physical table and
    //    `ON` (plus `WHERE` for INNER JOIN) matches leading columns of PRIMARY or a B+-tree index.
    if let Some(rtable) = right_table {
        let mut all_conjuncts = on_conjuncts.clone();
        if kind == JoinKind::Inner
            && let Some(w) = where_expr
        {
            collect_conjuncts(w, &mut all_conjuncts);
        }
        if let Some(inl) =
            choose_index_join_strategy(&all_conjuncts, rtable, right_alias, left_scope)
        {
            return inl;
        }
    }

    // 2. Fall back to in-memory HashJoin for equi-joins (CTEs or unindexed right tables).
    for c in on_conjuncts {
        if let Expr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } = c
        {
            let l_is_right = expr_only_uses_alias(left, right_alias, right_scope);
            let r_is_right = expr_only_uses_alias(right, right_alias, right_scope);
            if r_is_right && !l_is_right {
                return JoinStrategy::HashJoin {
                    left_expr: (**left).clone(),
                    right_expr: (**right).clone(),
                };
            }
            if l_is_right && !r_is_right {
                return JoinStrategy::HashJoin {
                    left_expr: (**right).clone(),
                    right_expr: (**left).clone(),
                };
            }
        }
    }

    // 3. General nested-loop fallback for non-equi join conditions.
    JoinStrategy::NestedLoop
}

fn choose_index_join_strategy(
    conjuncts: &[&Expr],
    table: &TableSchema,
    table_alias: &str,
    left_scope: &Scope,
) -> Option<JoinStrategy> {
    let mut eq_preds: BTreeMap<usize, Expr> = BTreeMap::new();
    let mut lower_preds: BTreeMap<usize, RangeBoundExpr> = BTreeMap::new();
    let mut upper_preds: BTreeMap<usize, RangeBoundExpr> = BTreeMap::new();

    for c in conjuncts {
        match c {
            Expr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                if let Some(cidx) = match_right_col_strict(expr, table, table_alias)
                    && expr_only_evaluable_on_left(low, left_scope, table_alias)
                    && expr_only_evaluable_on_left(high, left_scope, table_alias)
                    && !is_float_int_mismatch(table.columns[cidx].col_type, low, left_scope)
                    && !is_float_int_mismatch(table.columns[cidx].col_type, high, left_scope)
                {
                    lower_preds.insert(
                        cidx,
                        RangeBoundExpr {
                            expr: (**low).clone(),
                            inclusive: true,
                        },
                    );
                    upper_preds.insert(
                        cidx,
                        RangeBoundExpr {
                            expr: (**high).clone(),
                            inclusive: true,
                        },
                    );
                }
            }
            Expr::Binary { left, op, right } => {
                if let Some(cidx) = match_right_col_strict(left, table, table_alias)
                    && expr_only_evaluable_on_left(right, left_scope, table_alias)
                    && !is_float_int_mismatch(table.columns[cidx].col_type, right, left_scope)
                {
                    record_bin_pred(
                        cidx,
                        *op,
                        right,
                        &mut eq_preds,
                        &mut lower_preds,
                        &mut upper_preds,
                    );
                } else if let Some(cidx) = match_right_col_strict(right, table, table_alias)
                    && expr_only_evaluable_on_left(left, left_scope, table_alias)
                    && !is_float_int_mismatch(table.columns[cidx].col_type, left, left_scope)
                    && let Some(flipped) = flip_cmp_op(*op)
                {
                    record_bin_pred(
                        cidx,
                        flipped,
                        left,
                        &mut eq_preds,
                        &mut lower_preds,
                        &mut upper_preds,
                    );
                }
            }
            _ => {}
        }
    }

    // Exact PRIMARY KEY point lookup wins unconditionally.
    if table
        .primary_key
        .iter()
        .all(|pk| eq_preds.contains_key(&pk.col_idx))
    {
        let pk_exprs = table
            .primary_key
            .iter()
            .map(|pk| eq_preds[&pk.col_idx].clone())
            .collect();
        return Some(JoinStrategy::IndexNestedLoop {
            table: table.name.clone(),
            index_name: "PRIMARY".to_string(),
            eq_exprs: pk_exprs,
            range_col_dir: None,
            lower: None,
            upper: None,
            is_primary_point_lookup: true,
        });
    }

    // Score `"PRIMARY"` and every B+-tree secondary index.
    let mut best_score: i32 = 0;
    let mut best_plan: Option<JoinStrategy> = None;

    let mut candidates: Vec<(&str, &[IndexCol], bool)> =
        Vec::with_capacity(1 + table.indexes.len());
    candidates.push(("PRIMARY", &table.primary_key, true));
    for idx in &table.indexes {
        if let IndexKind::BTree { unique } = idx.kind {
            candidates.push((idx.name.as_str(), &idx.columns, unique));
        }
    }

    for (idx_name, idx_cols, unique) in candidates {
        let mut eq_exprs = Vec::new();
        for ic in idx_cols {
            if let Some(expr) = eq_preds.get(&ic.col_idx) {
                eq_exprs.push(expr.clone());
            } else {
                break;
            }
        }

        let next_pos = eq_exprs.len();
        let (range_col_dir, lower, upper) = if next_pos < idx_cols.len() {
            let next_ic = idx_cols[next_pos];
            let lo = lower_preds.get(&next_ic.col_idx).cloned();
            let hi = upper_preds.get(&next_ic.col_idx).cloned();
            if lo.is_some() || hi.is_some() {
                (Some(next_ic.dir), lo, hi)
            } else {
                (None, None, None)
            }
        } else {
            (None, None, None)
        };

        if eq_exprs.is_empty() && lower.is_none() && upper.is_none() {
            continue;
        }

        let mut score = (eq_exprs.len() as i32) * 100;
        if lower.is_some() {
            score += 30;
        }
        if upper.is_some() {
            score += 30;
        }
        if unique && eq_exprs.len() == idx_cols.len() {
            score += 50;
        }
        if idx_name == "PRIMARY" {
            score += 5;
        }

        if score > best_score {
            best_score = score;
            best_plan = Some(JoinStrategy::IndexNestedLoop {
                table: table.name.clone(),
                index_name: idx_name.to_string(),
                eq_exprs,
                range_col_dir,
                lower,
                upper,
                is_primary_point_lookup: false,
            });
        }
    }

    best_plan
}

fn match_right_col_strict(
    expr: &Expr,
    right_table: &TableSchema,
    right_alias: &str,
) -> Option<usize> {
    match expr {
        Expr::Column { table: None, name } => right_table.column_index(name),
        Expr::Column {
            table: Some(t),
            name,
        } if t == right_alias => right_table.column_index(name),
        _ => None,
    }
}

fn expr_only_evaluable_on_left(expr: &Expr, left_scope: &Scope, right_alias: &str) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Param(_) => true,
        Expr::Column {
            table: Some(t),
            name,
        } => t != right_alias && left_scope.resolve(Some(t), name).is_ok(),
        Expr::Column { table: None, name } => left_scope.resolve(None, name).is_ok(),
        Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } => {
            expr_only_evaluable_on_left(expr, left_scope, right_alias)
        }
        Expr::Binary { left, right, .. } => {
            expr_only_evaluable_on_left(left, left_scope, right_alias)
                && expr_only_evaluable_on_left(right, left_scope, right_alias)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_only_evaluable_on_left(expr, left_scope, right_alias)
                && expr_only_evaluable_on_left(low, left_scope, right_alias)
                && expr_only_evaluable_on_left(high, left_scope, right_alias)
        }
        Expr::InList { expr, list, .. } => {
            expr_only_evaluable_on_left(expr, left_scope, right_alias)
                && list
                    .iter()
                    .all(|item| expr_only_evaluable_on_left(item, left_scope, right_alias))
        }
        Expr::Like { expr, pattern, .. } => {
            expr_only_evaluable_on_left(expr, left_scope, right_alias)
                && expr_only_evaluable_on_left(pattern, left_scope, right_alias)
        }
        Expr::Function { args, .. } => {
            !expr_contains_aggregate(expr)
                && args
                    .iter()
                    .all(|a| expr_only_evaluable_on_left(a, left_scope, right_alias))
        }
        Expr::Case {
            when_then,
            else_expr,
        } => {
            when_then.iter().all(|(w, t)| {
                expr_only_evaluable_on_left(w, left_scope, right_alias)
                    && expr_only_evaluable_on_left(t, left_scope, right_alias)
            }) && else_expr
                .as_deref()
                .is_none_or(|e| expr_only_evaluable_on_left(e, left_scope, right_alias))
        }
    }
}

fn is_float_int_mismatch(right_col_ty: ColumnType, expr: &Expr, left_scope: &Scope) -> bool {
    let expr_ty = match expr {
        Expr::Literal(Literal::Float(_)) => Some(ColumnType::Float),
        Expr::Literal(Literal::Int(_)) => Some(ColumnType::Int),
        Expr::Unary {
            op: UnaryOp::Neg,
            expr: inner,
        } => match inner.as_ref() {
            Expr::Literal(Literal::Float(_)) => Some(ColumnType::Float),
            Expr::Literal(Literal::Int(_)) => Some(ColumnType::Int),
            _ => None,
        },
        Expr::Column { table, name } => left_scope
            .resolve(table.as_deref(), name)
            .ok()
            .and_then(|c| c.col_type),
        _ => None,
    };
    let is_numeric = |t: ColumnType| {
        matches!(
            t,
            ColumnType::Int | ColumnType::UInt | ColumnType::Timestamp | ColumnType::Float
        )
    };
    if let Some(et) = expr_ty
        && is_numeric(right_col_ty)
        && is_numeric(et)
    {
        return (right_col_ty == ColumnType::Float) != (et == ColumnType::Float);
    }
    false
}

fn expr_only_uses_alias(expr: &Expr, alias: &str, right_scope: &Scope) -> bool {
    match expr {
        Expr::Column { table: Some(t), .. } => t == alias,
        Expr::Column { table: None, name } => right_scope.resolve(None, name).is_ok(),
        _ => false,
    }
}

/// Rule-based index planner selecting PrimaryPointLookup, IndexScan, or FullTableScan.
fn choose_scan_plan(
    table: &TableSchema,
    table_alias: &str,
    selection: Option<&Expr>,
    order_by: &[OrderByExpr],
    warnings: &mut Vec<PlanWarning>,
) -> ScanPlan {
    let mut eq_preds: BTreeMap<usize, Expr> = BTreeMap::new();
    let mut lower_preds: BTreeMap<usize, RangeBoundExpr> = BTreeMap::new();
    let mut upper_preds: BTreeMap<usize, RangeBoundExpr> = BTreeMap::new();

    if let Some(sel) = selection {
        let mut conjuncts = Vec::new();
        collect_conjuncts(sel, &mut conjuncts);
        for c in conjuncts {
            extract_col_predicates(
                c,
                table,
                table_alias,
                &mut eq_preds,
                &mut lower_preds,
                &mut upper_preds,
            );
        }
    }

    // 1. Exact PRIMARY KEY point lookup wins unconditionally!
    if table
        .primary_key
        .iter()
        .all(|pk| eq_preds.contains_key(&pk.col_idx))
    {
        let pk_exprs = table
            .primary_key
            .iter()
            .map(|pk| eq_preds[&pk.col_idx].clone())
            .collect();
        return ScanPlan::PrimaryPointLookup {
            table: table.name.clone(),
            pk_exprs,
        };
    }

    // 2. Score `"PRIMARY"` and every B+-tree secondary index.
    let mut best_score: i32 = 0;
    let mut best_plan: Option<ScanPlan> = None;

    let mut candidates: Vec<(&str, &[IndexCol], bool)> =
        Vec::with_capacity(1 + table.indexes.len());
    candidates.push(("PRIMARY", &table.primary_key, true));
    for idx in &table.indexes {
        if let IndexKind::BTree { unique } = idx.kind {
            candidates.push((idx.name.as_str(), &idx.columns, unique));
        }
    }

    for (idx_name, idx_cols, unique) in candidates {
        let mut eq_exprs = Vec::new();
        for ic in idx_cols {
            if let Some(expr) = eq_preds.get(&ic.col_idx) {
                eq_exprs.push(expr.clone());
            } else {
                break;
            }
        }

        let next_pos = eq_exprs.len();
        let (range_col_dir, lower, upper) = if next_pos < idx_cols.len() {
            let next_ic = idx_cols[next_pos];
            let lo = lower_preds.get(&next_ic.col_idx).cloned();
            let hi = upper_preds.get(&next_ic.col_idx).cloned();
            if lo.is_some() || hi.is_some() {
                (Some(next_ic.dir), lo, hi)
            } else {
                (None, None, None)
            }
        } else {
            (None, None, None)
        };

        let order_satisfied =
            index_satisfies_order_by(table, table_alias, idx_cols, eq_exprs.len(), order_by);

        let has_filter = !eq_exprs.is_empty() || lower.is_some() || upper.is_some();
        if !has_filter && !(order_satisfied && !order_by.is_empty()) {
            continue;
        }

        let mut score = (eq_exprs.len() as i32) * 100;
        if lower.is_some() {
            score += 30;
        }
        if upper.is_some() {
            score += 30;
        }
        if order_satisfied && !order_by.is_empty() {
            score += 25;
        }
        if unique && eq_exprs.len() == idx_cols.len() {
            score += 50;
        }
        if idx_name == "PRIMARY" {
            score += 5;
        }

        if score > best_score {
            best_score = score;
            best_plan = Some(ScanPlan::IndexScan {
                table: table.name.clone(),
                index_name: idx_name.to_string(),
                eq_exprs,
                range_col_dir,
                lower,
                upper,
                order_satisfied,
            });
        }
    }

    if let Some(plan) = best_plan {
        return plan;
    }

    // 3. Check for BM25 Full-Text (`col MATCH query`) or Quantized Vector (`col NEAR vec`) indexes.
    if let Some(sel) = selection {
        let mut conjuncts = Vec::new();
        collect_conjuncts(sel, &mut conjuncts);
        for c in &conjuncts {
            if let Expr::Binary {
                left,
                op: BinaryOp::Match,
                right,
            } = c
                && let Some(cidx) = match_table_col(left, table, table_alias)
                && let Some(idx) = table.indexes.iter().find(|ix| {
                    matches!(ix.kind, IndexKind::FullText) && ix.columns[0].col_idx == cidx
                })
            {
                return ScanPlan::FullTextSearch {
                    table: table.name.clone(),
                    index_name: idx.name.clone(),
                    query_expr: (**right).clone(),
                };
            }
            if let Expr::Binary {
                left,
                op: BinaryOp::Near,
                right,
            } = c
                && let Some(cidx) = match_table_col(left, table, table_alias)
                && let Some(idx) = table.indexes.iter().find(|ix| {
                    matches!(ix.kind, IndexKind::Vector { .. }) && ix.columns[0].col_idx == cidx
                })
                && let IndexKind::Vector { metric, .. } = idx.kind
            {
                return ScanPlan::VectorSearch {
                    table: table.name.clone(),
                    index_name: idx.name.clone(),
                    query_expr: (**right).clone(),
                    metric,
                };
            }
        }
    }

    let reason = if selection.is_some() {
        "WHERE clause does not match leading columns of PRIMARY or any secondary index".into()
    } else {
        "unfiltered scan across entire table".into()
    };
    warnings.push(PlanWarning::UnindexedFullScan {
        table: table.name.clone(),
        reason,
    });
    ScanPlan::FullTableScan {
        table: table.name.clone(),
    }
}

fn index_satisfies_order_by(
    table: &TableSchema,
    table_alias: &str,
    idx_cols: &[IndexCol],
    eq_prefix_len: usize,
    order_by: &[OrderByExpr],
) -> bool {
    if order_by.is_empty() {
        return true;
    }
    let remaining = &idx_cols[eq_prefix_len..];
    if order_by.len() > remaining.len() {
        return false;
    }
    for (ob, ic) in order_by.iter().zip(remaining.iter()) {
        let Some(col_idx) = match_table_col(&ob.expr, table, table_alias) else {
            return false;
        };
        if col_idx != ic.col_idx || ob.dir != ic.dir {
            return false;
        }
    }
    true
}

fn collect_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match expr {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            collect_conjuncts(left, out);
            collect_conjuncts(right, out);
        }
        other => out.push(other),
    }
}

fn extract_col_predicates(
    expr: &Expr,
    table: &TableSchema,
    table_alias: &str,
    eq_preds: &mut BTreeMap<usize, Expr>,
    lower_preds: &mut BTreeMap<usize, RangeBoundExpr>,
    upper_preds: &mut BTreeMap<usize, RangeBoundExpr>,
) {
    match expr {
        Expr::Between {
            expr,
            low,
            high,
            negated: false,
        } => {
            if let Some(cidx) = match_table_col(expr, table, table_alias)
                && is_index_bound_evaluable(low)
                && is_index_bound_evaluable(high)
            {
                lower_preds.insert(
                    cidx,
                    RangeBoundExpr {
                        expr: (**low).clone(),
                        inclusive: true,
                    },
                );
                upper_preds.insert(
                    cidx,
                    RangeBoundExpr {
                        expr: (**high).clone(),
                        inclusive: true,
                    },
                );
            }
        }
        Expr::Binary { left, op, right } => {
            if let Some(cidx) = match_table_col(left, table, table_alias)
                && is_index_bound_evaluable(right)
            {
                record_bin_pred(cidx, *op, right, eq_preds, lower_preds, upper_preds);
            } else if let Some(cidx) = match_table_col(right, table, table_alias)
                && is_index_bound_evaluable(left)
                && let Some(flipped) = flip_cmp_op(*op)
            {
                record_bin_pred(cidx, flipped, left, eq_preds, lower_preds, upper_preds);
            }
        }
        _ => {}
    }
}

fn record_bin_pred(
    cidx: usize,
    op: BinaryOp,
    rhs: &Expr,
    eq_preds: &mut BTreeMap<usize, Expr>,
    lower_preds: &mut BTreeMap<usize, RangeBoundExpr>,
    upper_preds: &mut BTreeMap<usize, RangeBoundExpr>,
) {
    match op {
        BinaryOp::Eq => {
            eq_preds.insert(cidx, rhs.clone());
        }
        BinaryOp::Gt => {
            lower_preds.insert(
                cidx,
                RangeBoundExpr {
                    expr: rhs.clone(),
                    inclusive: false,
                },
            );
        }
        BinaryOp::Gte => {
            lower_preds.insert(
                cidx,
                RangeBoundExpr {
                    expr: rhs.clone(),
                    inclusive: true,
                },
            );
        }
        BinaryOp::Lt => {
            upper_preds.insert(
                cidx,
                RangeBoundExpr {
                    expr: rhs.clone(),
                    inclusive: false,
                },
            );
        }
        BinaryOp::Lte => {
            upper_preds.insert(
                cidx,
                RangeBoundExpr {
                    expr: rhs.clone(),
                    inclusive: true,
                },
            );
        }
        _ => {}
    }
}

fn flip_cmp_op(op: BinaryOp) -> Option<BinaryOp> {
    match op {
        BinaryOp::Eq => Some(BinaryOp::Eq),
        BinaryOp::Lt => Some(BinaryOp::Gt),
        BinaryOp::Lte => Some(BinaryOp::Gte),
        BinaryOp::Gt => Some(BinaryOp::Lt),
        BinaryOp::Gte => Some(BinaryOp::Lte),
        _ => None,
    }
}

fn match_table_col(expr: &Expr, table: &TableSchema, table_alias: &str) -> Option<usize> {
    match expr {
        Expr::Column { table: None, name } => table.column_index(name),
        Expr::Column {
            table: Some(t),
            name,
        } if t == table_alias || t == &table.name => table.column_index(name),
        _ => None,
    }
}

fn is_index_bound_evaluable(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(Literal::Null) => false,
        Expr::Literal(_) | Expr::Param(_) => true,
        Expr::Unary {
            op: UnaryOp::Neg,
            expr,
        } => is_index_bound_evaluable(expr),
        _ => false,
    }
}

fn bind_returning(
    table: &TableSchema,
    items: &[SelectItem],
    param_map: &mut BTreeMap<usize, Option<ColumnType>>,
) -> Result<Vec<BoundColumn>> {
    if items.is_empty() {
        return Ok(Vec::new());
    }
    let mut scope = Scope::default();
    scope.add_table(table.name.clone(), table);
    let mut out = Vec::new();
    for item in items {
        match item {
            SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => {
                for c in &table.columns {
                    out.push(BoundColumn {
                        name: c.name.clone(),
                        col_type: Some(c.col_type),
                        nullable: c.nullable,
                    });
                }
            }
            SelectItem::Expr { expr, alias } => {
                let ty = bind_expr(expr, &scope, None, param_map)?;
                out.push(BoundColumn {
                    name: alias.clone().unwrap_or_else(|| default_expr_name(expr)),
                    col_type: ty,
                    nullable: true,
                });
            }
        }
    }
    Ok(out)
}

fn bind_expr(
    expr: &Expr,
    scope: &Scope,
    expected_ty: Option<ColumnType>,
    param_map: &mut BTreeMap<usize, Option<ColumnType>>,
) -> Result<Option<ColumnType>> {
    match expr {
        Expr::Literal(lit) => Ok(match lit {
            Literal::Null => None,
            Literal::Bool(_) => Some(ColumnType::Bool),
            Literal::Int(_) => Some(ColumnType::Int),
            Literal::Float(_) => Some(ColumnType::Float),
            Literal::String(_) => Some(ColumnType::Text),
        }),
        Expr::Param(idx) => {
            let entry = param_map.entry(*idx).or_insert(expected_ty);
            if entry.is_none() && expected_ty.is_some() {
                *entry = expected_ty;
            }
            Ok(*entry)
        }
        Expr::Column { table, name } => Ok(scope.resolve(table.as_deref(), name)?.col_type),
        Expr::Unary { op, expr } => {
            let inner = bind_expr(expr, scope, expected_ty, param_map)?;
            Ok(match op {
                UnaryOp::Not => Some(ColumnType::Bool),
                UnaryOp::Neg => inner.or(Some(ColumnType::Int)),
            })
        }
        Expr::Binary { left, op, right } => {
            let lty = bind_expr(left, scope, None, param_map)?;
            let r_expected = match op {
                BinaryOp::Eq
                | BinaryOp::Neq
                | BinaryOp::Lt
                | BinaryOp::Lte
                | BinaryOp::Gt
                | BinaryOp::Gte => lty,
                BinaryOp::And | BinaryOp::Or => Some(ColumnType::Bool),
                BinaryOp::JsonGet | BinaryOp::JsonGetText | BinaryOp::Concat | BinaryOp::Match => {
                    Some(ColumnType::Text)
                }
                BinaryOp::Near => Some(ColumnType::Json),
                _ => lty,
            };
            let rty = bind_expr(right, scope, r_expected, param_map)?;
            // Back-propagate parameter type if left was a `$N` param and right was a typed column.
            if let Expr::Param(idx) = left.as_ref()
                && rty.is_some()
            {
                let entry = param_map.entry(*idx).or_insert(rty);
                if entry.is_none() {
                    *entry = rty;
                }
            }
            Ok(match op {
                BinaryOp::Eq
                | BinaryOp::Neq
                | BinaryOp::Lt
                | BinaryOp::Lte
                | BinaryOp::Gt
                | BinaryOp::Gte
                | BinaryOp::And
                | BinaryOp::Or
                | BinaryOp::Match
                | BinaryOp::Near => Some(ColumnType::Bool),
                BinaryOp::JsonGet => Some(ColumnType::Json),
                BinaryOp::JsonGetText | BinaryOp::Concat => Some(ColumnType::Text),
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
                    if lty == Some(ColumnType::Float) || rty == Some(ColumnType::Float) {
                        Some(ColumnType::Float)
                    } else {
                        lty.or(rty).or(Some(ColumnType::Int))
                    }
                }
            })
        }
        Expr::IsNull { expr, .. } => {
            bind_expr(expr, scope, None, param_map)?;
            Ok(Some(ColumnType::Bool))
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            let ty = bind_expr(expr, scope, None, param_map)?;
            bind_expr(low, scope, ty, param_map)?;
            bind_expr(high, scope, ty, param_map)?;
            Ok(Some(ColumnType::Bool))
        }
        Expr::InList { expr, list, .. } => {
            let ty = bind_expr(expr, scope, None, param_map)?;
            for item in list {
                bind_expr(item, scope, ty, param_map)?;
            }
            Ok(Some(ColumnType::Bool))
        }
        Expr::Like { expr, pattern, .. } => {
            bind_expr(expr, scope, Some(ColumnType::Text), param_map)?;
            bind_expr(pattern, scope, Some(ColumnType::Text), param_map)?;
            Ok(Some(ColumnType::Bool))
        }
        Expr::Function { name, args, .. } => {
            let mut arg_types = Vec::with_capacity(args.len());
            for a in args {
                arg_types.push(bind_expr(a, scope, None, param_map)?);
            }
            Ok(match name.as_str() {
                "COUNT" => Some(ColumnType::Int),
                "SUM" => arg_types
                    .first()
                    .copied()
                    .flatten()
                    .or(Some(ColumnType::Int)),
                "AVG" | "BM25" | "DISTANCE" => Some(ColumnType::Float),
                "MIN" | "MAX" | "COALESCE" => arg_types.first().copied().flatten(),
                "LOWER" | "UPPER" => Some(ColumnType::Text),
                "LENGTH" => Some(ColumnType::Int),
                _ => None,
            })
        }
        Expr::Case {
            when_then,
            else_expr,
        } => {
            let mut out_ty = None;
            for (cond, res) in when_then {
                bind_expr(cond, scope, Some(ColumnType::Bool), param_map)?;
                let t = bind_expr(res, scope, expected_ty, param_map)?;
                if out_ty.is_none() {
                    out_ty = t;
                }
            }
            if let Some(e) = else_expr {
                let t = bind_expr(e, scope, out_ty.or(expected_ty), param_map)?;
                if out_ty.is_none() {
                    out_ty = t;
                }
            }
            Ok(out_ty)
        }
    }
}

pub(crate) fn expr_contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Function { name, args, .. } => {
            matches!(name.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX")
                || args.iter().any(expr_contains_aggregate)
        }
        Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } => expr_contains_aggregate(expr),
        Expr::Binary { left, right, .. } => {
            expr_contains_aggregate(left) || expr_contains_aggregate(right)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_contains_aggregate(expr)
                || expr_contains_aggregate(low)
                || expr_contains_aggregate(high)
        }
        Expr::InList { expr, list, .. } => {
            expr_contains_aggregate(expr) || list.iter().any(expr_contains_aggregate)
        }
        Expr::Like { expr, pattern, .. } => {
            expr_contains_aggregate(expr) || expr_contains_aggregate(pattern)
        }
        Expr::Case {
            when_then,
            else_expr,
        } => {
            when_then
                .iter()
                .any(|(w, t)| expr_contains_aggregate(w) || expr_contains_aggregate(t))
                || else_expr.as_deref().is_some_and(expr_contains_aggregate)
        }
        _ => false,
    }
}

fn default_expr_name(expr: &Expr) -> String {
    match expr {
        Expr::Column { name, .. } => name.clone(),
        Expr::Function {
            name, star: true, ..
        } => format!("{}(*)", name.to_ascii_lowercase()),
        Expr::Function { name, .. } => name.to_ascii_lowercase(),
        _ => "expr".to_string(),
    }
}

fn finalize_params(map: BTreeMap<usize, Option<ColumnType>>) -> Result<Vec<Option<ColumnType>>> {
    const MAX_SQL_PARAMS: usize = 1024;
    let max_idx = map.keys().copied().max().unwrap_or(0);
    if max_idx > MAX_SQL_PARAMS {
        return Err(Error::Schema(format!(
            "SQL query parameter index ${max_idx} exceeds maximum ({MAX_SQL_PARAMS})"
        )));
    }
    let mut out = vec![None; max_idx];
    for (idx, ty) in map {
        if idx >= 1 {
            out[idx - 1] = ty;
        }
    }
    Ok(out)
}

fn format_scan(scan: &ScanPlan) -> String {
    match scan {
        ScanPlan::PrimaryPointLookup { table, .. } => format!("PrimaryPointLookup({table})"),
        ScanPlan::IndexScan {
            table,
            index_name,
            eq_exprs,
            lower,
            upper,
            order_satisfied,
            ..
        } => {
            let mut s = format!("IndexScan({table}.{index_name}, eq={}", eq_exprs.len());
            if lower.is_some() || upper.is_some() {
                let _ = write!(
                    s,
                    ", range=[{},{}]",
                    if lower.is_some() { "lo" } else { "-" },
                    if upper.is_some() { "hi" } else { "-" }
                );
            }
            if *order_satisfied {
                s.push_str(", ordered");
            }
            s.push(')');
            s
        }
        ScanPlan::FullTextSearch {
            table, index_name, ..
        } => format!("FullTextSearch({table}.{index_name}, bm25)"),
        ScanPlan::VectorSearch {
            table,
            index_name,
            metric,
            ..
        } => format!("VectorSearch({table}.{index_name}, {metric:?})"),
        ScanPlan::FullTableScan { table } => format!("FullTableScan({table})"),
    }
}

fn format_query_plan(
    cte_plans: &[(String, SelectPlan)],
    main: &SelectPlan,
    sel: &SelectStmt,
) -> String {
    let mut out = String::new();
    for (name, cp) in cte_plans {
        if let Some(ref sc) = cp.base_scan {
            let _ = writeln!(out, "CTE {name}: {}", format_scan(sc));
        }
    }
    if let Some(ref sc) = main.base_scan {
        let _ = write!(out, "Scan: {}", format_scan(sc));
    } else {
        let _ = write!(out, "Values");
    }
    for (join, strat) in sel.joins.iter().zip(main.join_strategies.iter()) {
        let kind = match join.kind {
            JoinKind::Inner => "Inner",
            JoinKind::Left => "Left",
        };
        let step = match strat {
            JoinStrategy::IndexNestedLoop {
                table, index_name, ..
            } => format!("{kind}IndexNestedLoop({table}.{index_name})"),
            JoinStrategy::HashJoin { .. } => format!("{kind}HashJoin({})", join.table.name),
            JoinStrategy::NestedLoop => format!("{kind}NestedLoop({})", join.table.name),
        };
        let _ = write!(out, " -> {step}");
    }
    if main.has_aggregation {
        out.push_str(" -> Aggregate");
    }
    if !sel.order_by.is_empty() {
        let skip_sort = matches!(
            &main.base_scan,
            Some(ScanPlan::IndexScan {
                order_satisfied: true,
                ..
            })
        ) && sel.joins.is_empty()
            && !main.has_aggregation;
        if !skip_sort {
            out.push_str(" -> Sort");
        }
    }
    if sel.limit.is_some() {
        out.push_str(" -> Limit");
    }
    out
}
