use std::collections::BTreeMap;

use rodedb::{
    ColumnType, DiffSeverity, EngineOptions, Error, JsonValue, PlanWarning, SimDir, Store, Value,
    catalog_from_sql, diff_catalogs, prepare_query,
};

const SCHEMA_SQL: &str = r#"
CREATE TABLE orgs (
    id UINT PRIMARY KEY,
    name TEXT NOT NULL
);

CREATE TABLE orders (
    id UINT PRIMARY KEY,
    org_id UINT NOT NULL,
    status TEXT NOT NULL,
    amount INT NOT NULL,
    created_at TIMESTAMP NOT NULL,
    meta JSONB
);

CREATE INDEX idx_orders_org_status_time
    ON orders (org_id ASC, status ASC, created_at DESC);
"#;

#[test]
fn ddl_dml_upsert_returning_and_online_alter_via_sql() {
    let dir = SimDir::new(3001);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();
    store.exec_ddl(SCHEMA_SQL).unwrap();

    // Multi-row INSERT with RETURNING
    let (res, _, _) = store
        .exec_sql(
            "INSERT INTO orgs (id, name) VALUES (1, 'Acme'), (2, 'Beta') RETURNING id, name",
            &[],
        )
        .unwrap();
    assert_eq!(res.rows_affected, 2);
    assert_eq!(res.columns, vec!["id", "name"]);
    assert_eq!(res.rows.len(), 2);

    // INSERT ON CONFLICT DO NOTHING
    let (res, _, _) = store
        .exec_sql(
            "INSERT INTO orgs (id, name) VALUES (1, 'Ignored') ON CONFLICT (id) DO NOTHING",
            &[],
        )
        .unwrap();
    assert_eq!(res.rows_affected, 0);

    // INSERT ON CONFLICT DO UPDATE (referencing `excluded`)
    let (res, _, _) = store
        .exec_sql(
            "INSERT INTO orgs (id, name) VALUES (1, 'Acme Corp') \
             ON CONFLICT (id) DO UPDATE SET name = excluded.name RETURNING id, name",
            &[],
        )
        .unwrap();
    assert_eq!(res.rows_affected, 1);
    assert_eq!(
        res.rows[0],
        vec![Value::UInt(1), Value::Text("Acme Corp".into())]
    );

    // Online ALTER TABLE ADD COLUMN via SQL (zero row rewrite)
    store
        .exec_ddl("ALTER TABLE orgs ADD COLUMN tier TEXT NOT NULL DEFAULT 'starter'")
        .unwrap();

    let (q, _, _) = store
        .query_sql("SELECT id, name, tier FROM orgs ORDER BY id ASC", &[])
        .unwrap();
    assert_eq!(
        q.rows,
        vec![
            vec![
                Value::UInt(1),
                Value::Text("Acme Corp".into()),
                Value::Text("starter".into()),
            ],
            vec![
                Value::UInt(2),
                Value::Text("Beta".into()),
                Value::Text("starter".into()),
            ],
        ]
    );

    // UPDATE + DELETE with RETURNING
    let (upd, _, _) = store
        .exec_sql(
            "UPDATE orgs SET tier = $1 WHERE id = $2 RETURNING id, tier",
            &[Value::Text("enterprise".into()), Value::UInt(1)],
        )
        .unwrap();
    assert_eq!(upd.rows_affected, 1);
    assert_eq!(
        upd.rows[0],
        vec![Value::UInt(1), Value::Text("enterprise".into())]
    );

    let (del, _, _) = store
        .exec_sql(
            "DELETE FROM orgs WHERE id = $1 RETURNING name",
            &[Value::UInt(2)],
        )
        .unwrap();
    assert_eq!(del.rows_affected, 1);
    assert_eq!(del.rows[0], vec![Value::Text("Beta".into())]);
}

#[test]
fn index_aware_planner_desc_range_explain_and_surgical_sql_readset() {
    let dir = SimDir::new(3002);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();
    store.exec_ddl(SCHEMA_SQL).unwrap();

    // Seed orders across org 42 and org 99.
    store
        .exec_sql(
            "INSERT INTO orders (id, org_id, status, amount, created_at) VALUES \
             (1, 42, 'open', 100, 1000), \
             (2, 42, 'open', 250, 2000), \
             (3, 42, 'open', 300, 3000), \
             (4, 42, 'open', 400, 4000), \
             (5, 42, 'closed', 500, 3500), \
             (6, 99, 'open', 999, 2500)",
            &[],
        )
        .unwrap();

    // 1. Primary point lookup plan check
    let (exp_pk, _, _) = store
        .query_sql("EXPLAIN SELECT * FROM orders WHERE id = $1", &[])
        .unwrap();
    assert_eq!(
        exp_pk.rows[0][0],
        Value::Text("Scan: PrimaryPointLookup(orders)".into())
    );

    // 2. Composite index equality + DESC range + ORDER BY eliminated!
    let sql = "SELECT id, created_at FROM orders \
               WHERE org_id = $1 AND status = $2 AND created_at >= $3 AND created_at <= $4 \
               ORDER BY created_at DESC";
    let prep = store.prepare_sql(sql).unwrap();
    assert!(
        prep.warnings.is_empty(),
        "indexed query must emit 0 warnings"
    );
    assert_eq!(
        prep.plan_summary,
        "Scan: IndexScan(orders.idx_orders_org_status_time, eq=2, range=[lo,hi], ordered)"
    );

    let (res, _, rs_org42_range) = store
        .query_sql(
            sql,
            &[
                Value::UInt(42),
                Value::Text("open".into()),
                Value::Timestamp(1500),
                Value::Timestamp(3500),
            ],
        )
        .unwrap();
    assert_eq!(
        res.rows,
        vec![
            vec![Value::UInt(3), Value::Timestamp(3000)],
            vec![Value::UInt(2), Value::Timestamp(2000)],
        ]
    );

    // 3. Verify surgical SQL ReadSet invalidation via ChangeSubscription!
    let sub = store.subscribe_changes();

    // Insert into org 99 -> must NOT invalidate org 42's SQL ReadSet!
    store
        .exec_sql(
            "INSERT INTO orders (id, org_id, status, amount, created_at) VALUES (7, 99, 'open', 50, 2500)",
            &[],
        )
        .unwrap();
    let ev_other_org = sub.try_recv().unwrap();
    assert!(!rs_org42_range.intersects_change(&ev_other_org));

    // Insert into org 42 OUTSIDE [1500, 3500] (at ts = 500) -> must NOT invalidate!
    store
        .exec_sql(
            "INSERT INTO orders (id, org_id, status, amount, created_at) VALUES (8, 42, 'open', 50, 500)",
            &[],
        )
        .unwrap();
    let ev_outside_range = sub.try_recv().unwrap();
    assert!(!rs_org42_range.intersects_change(&ev_outside_range));

    // Insert into org 42 INSIDE [1500, 3500] (at ts = 2500) -> MUST invalidate!
    store
        .exec_sql(
            "INSERT INTO orders (id, org_id, status, amount, created_at) VALUES (9, 42, 'open', 75, 2500)",
            &[],
        )
        .unwrap();
    let ev_inside_range = sub.try_recv().unwrap();
    assert!(rs_org42_range.intersects_change(&ev_inside_range));

    // 4. Unindexed filter flags PlanWarning::UnindexedFullScan!
    let bad = store
        .prepare_sql("SELECT id FROM orders WHERE amount > $1")
        .unwrap();
    assert!(
        bad.warnings.iter().any(
            |w| matches!(w, PlanWarning::UnindexedFullScan { table, .. } if table == "orders")
        )
    );
}

#[test]
fn joins_ctes_group_by_having_and_aggregates() {
    let dir = SimDir::new(3003);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();
    store.exec_ddl(SCHEMA_SQL).unwrap();

    store
        .exec_sql(
            "INSERT INTO orgs (id, name) VALUES (1, 'Acme'), (2, 'Beta'), (3, 'EmptyOrg')",
            &[],
        )
        .unwrap();
    store
        .exec_sql(
            "INSERT INTO orders (id, org_id, status, amount, created_at) VALUES \
             (10, 1, 'open', 100, 10), \
             (11, 1, 'open', 200, 20), \
             (12, 1, 'closed', 50, 30), \
             (13, 2, 'open', 400, 40)",
            &[],
        )
        .unwrap();

    // CTE + INNER HashJoin + GROUP BY + HAVING + ORDER BY
    let sql = "
        WITH open_orders AS (
            SELECT org_id, amount FROM orders WHERE status = 'open'
        )
        SELECT o.name, COUNT(*) AS cnt, SUM(oo.amount) AS total, AVG(oo.amount) AS avg_amt
        FROM orgs o
        INNER JOIN open_orders oo ON o.id = oo.org_id
        GROUP BY o.name
        HAVING SUM(oo.amount) >= 250
        ORDER BY total DESC
    ";
    let (res, _, _) = store.query_sql(sql, &[]).unwrap();
    assert!(res.plan_summary.contains("InnerHashJoin(open_orders)"));
    assert_eq!(res.columns, vec!["name", "cnt", "total", "avg_amt"]);
    assert_eq!(
        res.rows,
        vec![
            vec![
                Value::Text("Beta".into()),
                Value::Int(1),
                Value::Int(400),
                Value::Float(400.0),
            ],
            vec![
                Value::Text("Acme".into()),
                Value::Int(2),
                Value::Int(300),
                Value::Float(150.0),
            ],
        ]
    );

    // LEFT JOIN keeps org with zero orders (NULL on RHS)
    let (left_res, _, _) = store
        .query_sql(
            "SELECT o.name, COALESCE(SUM(ord.amount), 0) AS total \
             FROM orgs o LEFT JOIN orders ord ON o.id = ord.org_id \
             GROUP BY o.name ORDER BY o.name ASC",
            &[],
        )
        .unwrap();
    assert_eq!(
        left_res.rows,
        vec![
            vec![Value::Text("Acme".into()), Value::Int(350)],
            vec![Value::Text("Beta".into()), Value::Int(400)],
            vec![Value::Text("EmptyOrg".into()), Value::Int(0)],
        ]
    );
}

#[test]
fn jsonb_operators_null_logic_like_between_in_and_case() {
    let dir = SimDir::new(3004);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();
    store.exec_ddl(SCHEMA_SQL).unwrap();

    let mut m1 = BTreeMap::new();
    m1.insert("currency".into(), JsonValue::String("USD".into()));
    let mut nested = BTreeMap::new();
    nested.insert("region".into(), JsonValue::String("us-east".into()));
    m1.insert("geo".into(), JsonValue::Object(nested));

    let mut m2 = BTreeMap::new();
    m2.insert("currency".into(), JsonValue::String("EUR".into()));

    store
        .exec_sql(
            "INSERT INTO orders (id, org_id, status, amount, created_at, meta) VALUES \
             (1, 1, 'open', 100, 10, $1), \
             (2, 1, 'pending_review', 250, 20, $2), \
             (3, 1, 'closed', 500, 30, NULL)",
            &[
                Value::Json(JsonValue::Object(m1)),
                Value::Json(JsonValue::Object(m2)),
            ],
        )
        .unwrap();

    // Nested JSONB `->` + `->>`, `ILIKE`, `CASE`, `COALESCE`
    let (res, _, _) = store
        .query_sql(
            "SELECT id, meta->'geo'->>'region' AS region, \
                    COALESCE(meta->>'currency', 'NONE') AS curr, \
                    CASE WHEN amount >= 250 THEN 'high' ELSE 'low' END AS bucket \
             FROM orders \
             WHERE status ILIKE '%open%' OR status IN ('pending_review') \
             ORDER BY id ASC",
            &[],
        )
        .unwrap();
    assert_eq!(
        res.rows,
        vec![
            vec![
                Value::UInt(1),
                Value::Text("us-east".into()),
                Value::Text("USD".into()),
                Value::Text("low".into()),
            ],
            vec![
                Value::UInt(2),
                Value::Null,
                Value::Text("EUR".into()),
                Value::Text("high".into()),
            ],
        ]
    );

    // IS NULL / BETWEEN
    let (nulls, _, _) = store
        .query_sql(
            "SELECT id FROM orders WHERE meta IS NULL AND amount BETWEEN 400 AND 600",
            &[],
        )
        .unwrap();
    assert_eq!(nulls.rows, vec![vec![Value::UInt(3)]]);
}

#[test]
fn offline_schema_diff_static_query_checker_and_codegen_spec() {
    let old_cat = catalog_from_sql(SCHEMA_SQL).unwrap();

    // Valid query prepares offline and exposes typed output & param specs for `boxc`!
    let prep = prepare_query(
        &old_cat,
        "SELECT id, status, meta->>'currency' AS curr FROM orders WHERE org_id = $1 AND status = $2",
    )
    .unwrap();
    let spec = prep.codegen_spec();
    assert!(!spec.has_unindexed_scan);
    assert_eq!(
        spec.param_types,
        vec![Some(ColumnType::UInt), Some(ColumnType::Text)]
    );
    assert_eq!(spec.output_columns.len(), 3);
    assert_eq!(spec.output_columns[0].col_type, Some(ColumnType::UInt));
    assert_eq!(spec.output_columns[2].col_type, Some(ColumnType::Text));

    // Typo in column name caught offline without opening any DB!
    let err = prepare_query(&old_cat, "SELECT nonexistent_col FROM orders").unwrap_err();
    assert!(matches!(err, Error::Schema(_)));

    // Schema diff classifies Additive, IndexBuild, and Breaking changes cleanly!
    let new_sql = format!(
        "{SCHEMA_SQL}\n\
         ALTER TABLE orgs ADD COLUMN billing_email TEXT;\n\
         CREATE INDEX idx_orders_amount ON orders (amount ASC);\n"
    );
    let new_cat = catalog_from_sql(&new_sql).unwrap();
    let diffs = diff_catalogs(&old_cat, &new_cat);
    assert!(diffs.iter().any(|d| d.severity == DiffSeverity::Additive
        && d.table == "orgs"
        && d.description.contains("billing_email")));
    assert!(diffs.iter().any(|d| d.severity == DiffSeverity::IndexBuild
        && d.table == "orders"
        && d.description.contains("idx_orders_amount")));
    assert!(diffs.iter().all(|d| d.severity != DiffSeverity::Breaking));

    // Dropping a table or retyping a column is flagged Breaking!
    let breaking_cat =
        catalog_from_sql("CREATE TABLE orgs (id UINT PRIMARY KEY, name INT NOT NULL);").unwrap();
    let bdiffs = diff_catalogs(&old_cat, &breaking_cat);
    assert!(
        bdiffs
            .iter()
            .any(|d| d.severity == DiffSeverity::Breaking && d.table == "orders")
    );
    assert!(
        bdiffs
            .iter()
            .any(|d| d.severity == DiffSeverity::Breaking && d.description.contains("retyped"))
    );
}

#[test]
fn interactive_sql_ssi_write_skew_and_shadow_overlay() {
    let dir = SimDir::new(3005);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();
    store
        .exec_ddl(
            "CREATE TABLE doctors (id UINT PRIMARY KEY, on_call BOOL NOT NULL);
             CREATE INDEX idx_doc_on_call ON doctors (on_call ASC);",
        )
        .unwrap();
    store
        .exec_sql(
            "INSERT INTO doctors (id, on_call) VALUES (1, true), (2, true)",
            &[],
        )
        .unwrap();

    // Two concurrent SQL transactions try to take different doctors off call!
    let mut t1 = store.begin();
    let mut t2 = store.begin();

    let c1 = t1
        .query_sql("SELECT COUNT(*) FROM doctors WHERE on_call = true", &[])
        .unwrap();
    let c2 = t2
        .query_sql("SELECT COUNT(*) FROM doctors WHERE on_call = true", &[])
        .unwrap();
    assert_eq!(c1.rows[0][0], Value::Int(2));
    assert_eq!(c2.rows[0][0], Value::Int(2));

    t1.query_sql("UPDATE doctors SET on_call = false WHERE id = 1", &[])
        .unwrap();
    t2.query_sql("UPDATE doctors SET on_call = false WHERE id = 2", &[])
        .unwrap();

    t1.commit().unwrap();
    assert!(matches!(t2.commit(), Err(Error::Conflict(_))));

    // Shadow SQL transaction sees its own UPDATE/DELETE without affecting live table!
    let mut shadow = store.begin_shadow();
    shadow
        .query_sql("UPDATE doctors SET on_call = false WHERE id = 2", &[])
        .unwrap();
    let sh_cnt = shadow
        .query_sql("SELECT COUNT(*) FROM doctors WHERE on_call = true", &[])
        .unwrap();
    assert_eq!(sh_cnt.rows[0][0], Value::Int(0));
    let _ = shadow.finish_shadow();

    let (live_cnt, _, _) = store
        .query_sql("SELECT COUNT(*) FROM doctors WHERE on_call = true", &[])
        .unwrap();
    assert_eq!(live_cnt.rows[0][0], Value::Int(1));
}

#[test]
fn security_regressions_strict_typing_jsonb_fts_overflow_and_schema_diff() {
    let dir = SimDir::new(9001);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();
    store
        .exec_ddl(
            "CREATE TABLE secrets (
                id UINT PRIMARY KEY,
                api_key TEXT NOT NULL,
                meta JSON,
                body TEXT NOT NULL,
                \"true\" TEXT
             );
             CREATE FULLTEXT INDEX idx_secrets_fts ON secrets (body);",
        )
        .unwrap();

    // 1. Empty-corpus FULLTEXT search MUST record term ReadSet so subsequent inserts invalidate cache!
    let (empty_fts, _, empty_rs) = store
        .query_sql(
            "SELECT id FROM secrets WHERE body MATCH 'classified' LIMIT 5",
            &[],
        )
        .unwrap();
    assert!(empty_fts.rows.is_empty());
    assert!(!empty_rs.is_empty(), "empty FTS search must record ReadSet");

    // 2. UTF-8 string literals & quoted keyword column names ("true") round-trip intact.
    store
        .exec_sql(
            "INSERT INTO secrets (id, api_key, meta, body, \"true\") VALUES \
             (1, 'tok_alice', $1, 'classified caf\u{00e9} memo', 'yes'), \
             (2, 'tok_bob', $2, 'public lunch menu', 'no')",
            &[
                Value::Json(rodedb::JsonValue::Object(
                    [("org".to_string(), rodedb::JsonValue::String("acme".into()))]
                        .into_iter()
                        .collect(),
                )),
                Value::Json(rodedb::JsonValue::Object(
                    [("org".to_string(), rodedb::JsonValue::String("other".into()))]
                        .into_iter()
                        .collect(),
                )),
            ],
        )
        .unwrap();

    let (utf8_check, _, _) = store
        .query_sql(
            "SELECT \"true\" FROM secrets WHERE body = 'classified caf\u{00e9} memo'",
            &[],
        )
        .unwrap();
    assert_eq!(utf8_check.rows, vec![vec![Value::Text("yes".into())]]);

    // 3. Cross-type comparison (`TEXT = BOOL` / `TEXT = INT`) must error, NEVER evaluate to TRUE!
    assert!(
        store
            .query_sql(
                "SELECT id FROM secrets WHERE api_key = $1",
                &[Value::Bool(false)]
            )
            .is_err()
    );
    assert!(
        store
            .query_sql(
                "SELECT id FROM secrets WHERE api_key = $1",
                &[Value::Int(0)]
            )
            .is_err()
    );

    // 4. JSONB `->` comparison compares structurally instead of matching every row!
    let (json_match, _, _) = store
        .query_sql(
            "SELECT id FROM secrets WHERE meta->'org' = $1",
            &[Value::Json(rodedb::JsonValue::String("acme".into()))],
        )
        .unwrap();
    assert_eq!(json_match.rows, vec![vec![Value::UInt(1)]]);

    // 5. `i64::MIN / -1`, `i64::MIN % -1`, `-i64::MIN`, huge `$N`, and deep recursion return Err cleanly.
    assert!(
        store
            .query_sql("SELECT $1 / $2", &[Value::Int(i64::MIN), Value::Int(-1)])
            .is_err()
    );
    assert!(
        store
            .query_sql("SELECT $1 % $2", &[Value::Int(i64::MIN), Value::Int(-1)])
            .is_err()
    );
    assert!(
        store
            .query_sql("SELECT -$1", &[Value::Int(i64::MIN)])
            .is_err()
    );
    assert!(store.query_sql("SELECT $99999999", &[]).is_err());
    let deep = format!(
        "SELECT {}{}",
        "(".repeat(200),
        "1".to_string() + &")".repeat(200)
    );
    assert!(store.query_sql(&deep, &[]).is_err());

    // 6. `diff_catalogs` flags redefined indexes and reordered columns as Breaking!
    let c1 = catalog_from_sql(
        "CREATE TABLE t (a UINT PRIMARY KEY, b TEXT NOT NULL, c INT);
         CREATE INDEX idx_b ON t (b ASC);",
    )
    .unwrap();
    let c2 = catalog_from_sql(
        "CREATE TABLE t (a UINT PRIMARY KEY, c INT, b TEXT NOT NULL);
         CREATE UNIQUE INDEX idx_b ON t (b ASC);",
    )
    .unwrap();
    let diffs = diff_catalogs(&c1, &c2);
    assert!(
        diffs
            .iter()
            .any(|d| d.severity == DiffSeverity::Breaking && d.description.contains("moved"))
    );
    assert!(
        diffs
            .iter()
            .any(|d| d.severity == DiffSeverity::Breaking && d.description.contains("redefined"))
    );
}

#[test]
fn index_nested_loop_join_plans_surgical_read_sets_and_ssi() {
    use rodedb::Error;

    let dir = SimDir::new(3010);
    let store = Store::open_dir(dir, EngineOptions::default()).unwrap();
    store.exec_ddl(SCHEMA_SQL).unwrap();
    store
        .exec_ddl(
            "CREATE TABLE employees (id UINT PRIMARY KEY, name TEXT NOT NULL, manager_id UINT);
             CREATE TABLE tags (id UINT PRIMARY KEY, label TEXT NOT NULL);",
        )
        .unwrap();

    store
        .exec_sql(
            "INSERT INTO orgs (id, name) VALUES (1, 'Acme'), (2, 'Beta'), (3, 'Empty')",
            &[],
        )
        .unwrap();
    store
        .exec_sql(
            "INSERT INTO orders (id, org_id, status, amount, created_at) VALUES \
             (10, 1, 'open', 100, 1000), \
             (11, 1, 'open', 200, 2000), \
             (12, 1, 'closed', 50, 3000), \
             (13, 2, 'open', 400, 4000)",
            &[],
        )
        .unwrap();
    store
        .exec_sql(
            "INSERT INTO employees (id, name, manager_id) VALUES \
             (1, 'CEO', NULL), \
             (2, 'VP', 1), \
             (3, 'Eng', 2)",
            &[],
        )
        .unwrap();
    store
        .exec_sql(
            "INSERT INTO tags (id, label) VALUES (1, 'Acme'), (2, 'Beta')",
            &[],
        )
        .unwrap();

    // 1. Secondary index IndexNestedLoop (pushes INNER WHERE filter on right table).
    let (res_sec, _, rs_org1_open) = store
        .query_sql(
            "SELECT o.name, ord.id \
             FROM orgs o INNER JOIN orders ord ON o.id = ord.org_id \
             WHERE o.id = 1 AND ord.status = 'open' \
             ORDER BY ord.id ASC",
            &[],
        )
        .unwrap();
    assert!(
        res_sec
            .plan_summary
            .contains("InnerIndexNestedLoop(orders.idx_orders_org_status_time)"),
        "unexpected plan: {}",
        res_sec.plan_summary
    );
    assert_eq!(
        res_sec.rows,
        vec![
            vec![Value::Text("Acme".into()), Value::UInt(10)],
            vec![Value::Text("Acme".into()), Value::UInt(11)],
        ]
    );

    let sub = store.subscribe_changes();

    // Insert open order into org 2 -> MUST NOT invalidate org 1's joined ReadSet!
    store
        .exec_sql(
            "INSERT INTO orders (id, org_id, status, amount, created_at) VALUES (20, 2, 'open', 10, 5000)",
            &[],
        )
        .unwrap();
    let ev_org2 = sub.try_recv().unwrap();
    assert!(!rs_org1_open.intersects_change(&ev_org2));

    // Insert closed order into org 1 -> MUST NOT invalidate org 1 open joined ReadSet!
    store
        .exec_sql(
            "INSERT INTO orders (id, org_id, status, amount, created_at) VALUES (21, 1, 'closed', 10, 5001)",
            &[],
        )
        .unwrap();
    let ev_org1_closed = sub.try_recv().unwrap();
    assert!(!rs_org1_open.intersects_change(&ev_org1_closed));

    // Insert open order into org 1 -> MUST invalidate!
    store
        .exec_sql(
            "INSERT INTO orders (id, org_id, status, amount, created_at) VALUES (22, 1, 'open', 300, 5002)",
            &[],
        )
        .unwrap();
    let ev_org1_open = sub.try_recv().unwrap();
    assert!(rs_org1_open.intersects_change(&ev_org1_open));

    // 2. Primary point lookup IndexNestedLoop + probe deduplication.
    let (res_pk, _, rs_pk_join) = store
        .query_sql(
            "SELECT ord.id, o.name \
             FROM orders ord INNER JOIN orgs o ON ord.org_id = o.id \
             WHERE ord.org_id = 1 AND ord.status = 'open' \
             ORDER BY ord.id ASC",
            &[],
        )
        .unwrap();
    assert!(
        res_pk
            .plan_summary
            .contains("InnerIndexNestedLoop(orgs.PRIMARY)"),
        "unexpected plan: {}",
        res_pk.plan_summary
    );
    assert_eq!(res_pk.rows.len(), 3); // ids 10, 11, 22

    // Updating unrelated org 2 must NOT invalidate org 1's PK-joined ReadSet.
    store
        .exec_sql("UPDATE orgs SET name = 'Beta2' WHERE id = 2", &[])
        .unwrap();
    let ev_upd_org2 = sub.try_recv().unwrap();
    assert!(!rs_pk_join.intersects_change(&ev_upd_org2));

    // Updating org 1 MUST invalidate.
    store
        .exec_sql("UPDATE orgs SET name = 'Acme2' WHERE id = 1", &[])
        .unwrap();
    let ev_upd_org1 = sub.try_recv().unwrap();
    assert!(rs_pk_join.intersects_change(&ev_upd_org1));

    // 3. SSI conflict detection on joined tables is genuinely surgical.
    let prep = store
        .prepare_sql(
            "SELECT o.name, ord.id \
             FROM orgs o INNER JOIN orders ord ON o.id = ord.org_id \
             WHERE o.id = 1 AND ord.status = 'open'",
        )
        .unwrap();

    let mut tx_reader_ok = store.begin();
    let _ = rodedb::sql::execute_prepared(&mut tx_reader_ok, &prep, &[]).unwrap();
    // Perform a write so SSI OCC validates this read-write transaction's ReadSet.
    tx_reader_ok
        .put(
            "tags",
            vec![Value::UInt(100), Value::Text("audit-ok".into())],
        )
        .unwrap();

    // Concurrent write touching org 2 only -> tx_reader_ok MUST commit cleanly.
    store
        .exec_sql(
            "INSERT INTO orders (id, org_id, status, amount, created_at) VALUES (23, 2, 'open', 50, 6000)",
            &[],
        )
        .unwrap();
    tx_reader_ok
        .commit()
        .expect("disjoint org write must not cause SSI conflict");

    let mut tx_reader_conflict = store.begin();
    let _ = rodedb::sql::execute_prepared(&mut tx_reader_conflict, &prep, &[]).unwrap();
    tx_reader_conflict
        .put(
            "tags",
            vec![Value::UInt(101), Value::Text("audit-conflict".into())],
        )
        .unwrap();

    // Concurrent write touching org 1 open slice -> tx_reader_conflict MUST abort with Conflict.
    store
        .exec_sql(
            "INSERT INTO orders (id, org_id, status, amount, created_at) VALUES (24, 1, 'open', 50, 6001)",
            &[],
        )
        .unwrap();
    assert!(matches!(
        tx_reader_conflict.commit(),
        Err(Error::Conflict(_))
    ));

    // 4. LEFT JOIN with DESC index range bound and residual ON filter.
    let (res_range, _, rs_range) = store
        .query_sql(
            "SELECT o.name, ord.id \
             FROM orgs o INNER JOIN orders ord \
               ON o.id = ord.org_id AND ord.status = 'open' AND ord.created_at >= 2000 \
             WHERE o.id = 1 \
             ORDER BY ord.id ASC",
            &[],
        )
        .unwrap();
    assert!(
        res_range
            .plan_summary
            .contains("InnerIndexNestedLoop(orders.idx_orders_org_status_time)")
    );
    assert_eq!(
        res_range.rows,
        vec![
            vec![Value::Text("Acme2".into()), Value::UInt(11)],
            vec![Value::Text("Acme2".into()), Value::UInt(22)],
            vec![Value::Text("Acme2".into()), Value::UInt(24)],
        ]
    );
    let sub2 = store.subscribe_changes();
    store
        .exec_sql(
            "INSERT INTO orders (id, org_id, status, amount, created_at) VALUES (25, 1, 'open', 5, 500)",
            &[],
        )
        .unwrap();
    let ev_below_range = sub2.try_recv().unwrap();
    assert!(!rs_range.intersects_change(&ev_below_range));

    // LEFT JOIN keeps unmatched rows (org 3) and applies residual ON filter (amount > 150).
    let (res_left, _, _) = store
        .query_sql(
            "SELECT o.id, ord.id \
             FROM orgs o LEFT JOIN orders ord \
               ON o.id = ord.org_id AND ord.status = 'open' AND ord.amount > 150 \
             ORDER BY o.id ASC, ord.id ASC",
            &[],
        )
        .unwrap();
    assert!(
        res_left
            .plan_summary
            .contains("LeftIndexNestedLoop(orders.idx_orders_org_status_time)")
    );
    assert_eq!(
        res_left.rows,
        vec![
            vec![Value::UInt(1), Value::UInt(11)],
            vec![Value::UInt(1), Value::UInt(22)],
            vec![Value::UInt(2), Value::UInt(13)],
            vec![Value::UInt(3), Value::Null],
        ]
    );

    // 5. Self-join with aliases and NULL join keys.
    let (res_self, _, _) = store
        .query_sql(
            "SELECT e.name, m.name \
             FROM employees e LEFT JOIN employees m ON e.manager_id = m.id \
             ORDER BY e.id ASC",
            &[],
        )
        .unwrap();
    assert!(
        res_self
            .plan_summary
            .contains("LeftIndexNestedLoop(employees.PRIMARY)")
    );
    assert_eq!(
        res_self.rows,
        vec![
            vec![Value::Text("CEO".into()), Value::Null],
            vec![Value::Text("VP".into()), Value::Text("CEO".into())],
            vec![Value::Text("Eng".into()), Value::Text("VP".into())],
        ]
    );

    // 6. Probe deduplication keeps IndexRangeDep count compact across repeated outer keys.
    let (_, _, rs_dedup) = store
        .query_sql(
            "SELECT e.id, ord.id \
             FROM employees e INNER JOIN orders ord ON 1 = ord.org_id AND ord.status = 'open'",
            &[],
        )
        .unwrap();
    let right_deps = rs_dedup
        .ranges
        .iter()
        .filter(|r| r.table == "orders")
        .count();
    assert_eq!(
        right_deps, 1,
        "repeated identical probes should only record 1 IndexRangeDep"
    );

    // 7. Cross-signed Int vs UInt join keys (including negative Int) never fail.
    let (res_neg, _, _) = store
        .query_sql(
            "SELECT o.id FROM orgs o INNER JOIN orders ord ON o.id = ord.org_id AND ord.org_id = -1",
            &[],
        )
        .unwrap();
    assert!(res_neg.rows.is_empty());

    // 8. Unindexed right table still falls back to HashJoin.
    let (res_hash, _, _) = store
        .query_sql(
            "SELECT o.id, t.id FROM orgs o INNER JOIN tags t ON o.name = t.label",
            &[],
        )
        .unwrap();
    assert!(
        res_hash.plan_summary.contains("InnerHashJoin(tags)"),
        "unexpected plan: {}",
        res_hash.plan_summary
    );
}
