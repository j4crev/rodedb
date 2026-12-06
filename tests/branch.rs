use rodedb::{EngineOptions, JsonValue, RowChangeKind, SimDir, Store, Value};

#[test]
fn branch_multi_tx_rollback_indexes_ddl_diff_and_reclamation() {
    let store = Store::open_dir(SimDir::new(7), EngineOptions::default()).expect("open store");
    store
        .exec_ddl(
            "CREATE TABLE docs (
                id INTEGER PRIMARY KEY,
                owner INTEGER NOT NULL,
                body TEXT NOT NULL,
                emb JSONB NOT NULL
            );
            CREATE INDEX idx_owner ON docs (owner);
            CREATE FULLTEXT INDEX idx_body ON docs (body);
            CREATE VECTOR INDEX idx_emb ON docs (emb) DIMENSIONS 2 METRIC COSINE;",
        )
        .expect("ddl");

    // Seed production rows.
    store
        .exec_sql(
            "INSERT INTO docs (id, owner, body, emb) VALUES ($1, $2, $3, $4)",
            &[
                Value::Int(1),
                Value::Int(10),
                Value::Text("rust database cow branch".into()),
                Value::Json(JsonValue::Array(vec![
                    JsonValue::Float(1.0),
                    JsonValue::Float(0.0),
                ])),
            ],
        )
        .unwrap();
    store
        .exec_sql(
            "INSERT INTO docs (id, owner, body, emb) VALUES ($1, $2, $3, $4)",
            &[
                Value::Int(2),
                Value::Int(20),
                Value::Text("python ml agent swarm".into()),
                Value::Json(JsonValue::Array(vec![
                    JsonValue::Float(0.0),
                    JsonValue::Float(1.0),
                ])),
            ],
        )
        .unwrap();

    // Capture shared snapshot and fork 100 branches.
    let bsnap = store.snapshot_for_branch();
    let mut branches: Vec<_> = (0..100)
        .map(|_| store.fork_branch_from_snapshot(&bsnap))
        .collect();
    drop(bsnap);
    assert_eq!(store.engine().stats().unwrap().active_snapshots, 100);

    // Mutate prod AFTER fork — branches must stay isolated.
    store
        .exec_sql(
            "UPDATE docs SET body = 'prod updated' WHERE id = 1",
            &[],
        )
        .unwrap();

    // Branch 0: multi-tx persistence + rollback within branch.
    let b0 = &mut branches[0];
    b0.exec_sql(
        "INSERT INTO docs (id, owner, body, emb) VALUES ($1, $2, $3, $4)",
        &[
            Value::Int(3),
            Value::Int(10),
            Value::Text("ephemeral branch sandboxes".into()),
            Value::Json(JsonValue::Array(vec![
                JsonValue::Float(0.95),
                JsonValue::Float(0.05),
            ])),
        ],
    )
    .unwrap();

    // Uncommitted / dropped tx must NOT leak into b0.
    {
        let mut aborted = b0.begin_tx();
        aborted
            .query_sql("DELETE FROM docs WHERE id = 1", &[])
            .unwrap();
        // Dropped without `commit_tx`!
    }
    let (r, _, _) = b0
        .query_sql("SELECT id, body FROM docs WHERE owner = 10 ORDER BY id", &[])
        .unwrap();
    assert_eq!(r.rows.len(), 2);
    assert_eq!(r.rows[0][0], Value::Int(1));
    assert_eq!(r.rows[0][1], Value::Text("rust database cow branch".into()));
    assert_eq!(r.rows[1][0], Value::Int(3));

    // BM25 full-text search sees branch-inserted rows.
    let (fts, _, _) = b0
        .query_sql(
            "SELECT id FROM docs WHERE body MATCH 'sandboxes'",
            &[],
        )
        .unwrap();
    assert_eq!(fts.rows.len(), 1);
    assert_eq!(fts.rows[0][0], Value::Int(3));

    // Vector `NEAR` search sees both base and branch-inserted rows.
    let (vec_res, _, _) = b0
        .query_sql(
            "SELECT id FROM docs WHERE emb NEAR $1 LIMIT 2",
            &[Value::Json(JsonValue::Array(vec![
                JsonValue::Float(1.0),
                JsonValue::Float(0.0),
            ]))],
        )
        .unwrap();
    assert_eq!(vec_res.rows.len(), 2);
    assert_eq!(vec_res.rows[0][0], Value::Int(1));
    assert_eq!(vec_res.rows[1][0], Value::Int(3));

    // Update + Delete inside branch 0, then verify diff().
    b0.exec_sql("UPDATE docs SET owner = 99 WHERE id = 1", &[])
        .unwrap();
    b0.exec_sql("DELETE FROM docs WHERE id = 2", &[]).unwrap();

    let diff = b0.diff();
    assert_eq!(diff.len(), 3);
    assert!(diff.iter().any(|c| c.kind == RowChangeKind::Delete));
    assert!(b0.overlay_bytes() > 0);

    // Branch-local additive DDL does NOT affect prod or sibling branches.
    b0.exec_ddl(
        "ALTER TABLE docs ADD COLUMN tag TEXT DEFAULT 'v1';
         CREATE TABLE scratch (k INTEGER PRIMARY KEY, v TEXT);",
    )
    .unwrap();
    b0.exec_sql("INSERT INTO scratch (k, v) VALUES (1, 'hello')", &[])
        .unwrap();
    let (sr, _, _) = b0
        .query_sql("SELECT v FROM scratch WHERE k = 1", &[])
        .unwrap();
    assert_eq!(sr.rows[0][0], Value::Text("hello".into()));
    assert!(store.catalog().table("scratch").is_err());

    // Nested branch-of-a-branch.
    let mut nested = b0.fork();
    nested
        .exec_sql("UPDATE scratch SET v = 'child' WHERE k = 1", &[])
        .unwrap();
    let (nr, _, _) = nested
        .query_sql("SELECT v FROM scratch WHERE k = 1", &[])
        .unwrap();
    assert_eq!(nr.rows[0][0], Value::Text("child".into()));
    let (pr, _, _) = b0
        .query_sql("SELECT v FROM scratch WHERE k = 1", &[])
        .unwrap();
    assert_eq!(pr.rows[0][0], Value::Text("hello".into()));
    drop(nested);

    // Sibling branch 1 never saw any of branch 0's writes, DDL, or prod's post-fork update.
    assert!(branches[1].catalog().table("scratch").is_err());
    let (r1, _, _) = branches[1]
        .query_sql("SELECT id, body FROM docs ORDER BY id", &[])
        .unwrap();
    assert_eq!(r1.rows.len(), 2);
    assert_eq!(r1.rows[0][1], Value::Text("rust database cow branch".into()));

    // Dropping all branches unpins all 100 snapshots cleanly.
    drop(branches);
    assert_eq!(store.engine().stats().unwrap().active_snapshots, 0);
}
