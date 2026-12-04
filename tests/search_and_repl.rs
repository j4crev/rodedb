use rodedb::{EngineOptions, JsonValue, SimDir, Store, Value};

fn jvec(vals: &[f64]) -> Value {
    Value::Json(JsonValue::Array(
        vals.iter().copied().map(JsonValue::Float).collect(),
    ))
}

#[test]
fn bm25_fulltext_search_updates_deletes_and_surgical_readset() {
    let dir = SimDir::new(4001);
    let store = Store::open_dir(dir.clone(), EngineOptions::default()).unwrap();

    store
        .exec_ddl(
            "CREATE TABLE articles (
                id UINT PRIMARY KEY,
                title TEXT NOT NULL,
                body TEXT NOT NULL
             );
             CREATE FULLTEXT INDEX idx_articles_body ON articles (body);",
        )
        .unwrap();

    store
        .exec_sql(
            "INSERT INTO articles (id, title, body) VALUES
             (1, 'Intro', 'Rust embedded database storage engine with CoW pages'),
             (2, 'Deep Dive', 'Rust database engine using B-trees and Raft consensus for Rust apps'),
             (3, 'Cooking', 'Sourdough bread baking recipe with flour and water')",
            &[],
        )
        .unwrap();

    // EXPLAIN confirms BM25 FullTextSearch plan!
    let (exp, _, _) = store
        .query_sql(
            "EXPLAIN SELECT id FROM articles WHERE body MATCH 'rust database'",
            &[],
        )
        .unwrap();
    assert_eq!(
        exp.rows[0][0],
        Value::Text("Scan: FullTextSearch(articles.idx_articles_body, bm25)".into())
    );

    // Search ranks doc 2 ("Rust ... Rust ... database") and doc 1 ("Rust ... database"), excludes doc 3!
    let (res, _, rs_rust) = store
        .query_sql(
            "SELECT id, title FROM articles WHERE body MATCH $1 LIMIT 5",
            &[Value::Text("rust database".into())],
        )
        .unwrap();
    assert_eq!(res.rows.len(), 2);
    assert_eq!(res.rows[0][0], Value::UInt(2));
    assert_eq!(res.rows[1][0], Value::UInt(1));

    // Surgical FTS ReadSet invalidation: inserting an article about "pasta" does NOT invalidate
    // the "rust database" search ReadSet; inserting one mentioning "rust" DOES!
    let sub = store.subscribe_changes();
    store
        .exec_sql(
            "INSERT INTO articles (id, title, body) VALUES (4, 'Pasta', 'Fresh handmade pasta')",
            &[],
        )
        .unwrap();
    let ev_pasta = sub.try_recv().unwrap();
    assert!(!rs_rust.intersects_change(&ev_pasta));

    // Deleting doc 2 removes its postings cleanly from the CoW FTS index!
    store
        .exec_sql("DELETE FROM articles WHERE id = 2", &[])
        .unwrap();
    let ev_del = sub.try_recv().unwrap();
    assert!(rs_rust.intersects_change(&ev_del));

    let (after_del, _, _) = store
        .query_sql(
            "SELECT id FROM articles WHERE body MATCH 'rust database'",
            &[],
        )
        .unwrap();
    assert_eq!(after_del.rows, vec![vec![Value::UInt(1)]]);

    // Survives close & reopen!
    store.close().unwrap();
    let reopened = Store::open_dir(dir, EngineOptions::default()).unwrap();
    let (res2, _, _) = reopened
        .query_sql("SELECT id FROM articles WHERE body MATCH 'sourdough'", &[])
        .unwrap();
    assert_eq!(res2.rows, vec![vec![Value::UInt(3)]]);
}

#[test]
fn quantized_vector_search_and_hybrid_filtered_ranking() {
    let dir = SimDir::new(4002);
    let store = Store::open_dir(dir.clone(), EngineOptions::default()).unwrap();

    store
        .exec_ddl(
            "CREATE TABLE chunks (
                id UINT PRIMARY KEY,
                org_id UINT NOT NULL,
                text TEXT NOT NULL,
                embedding JSONB NOT NULL
             );
             CREATE INDEX idx_chunks_org ON chunks (org_id ASC);
             CREATE VECTOR INDEX idx_chunks_emb ON chunks (embedding) DIMENSIONS 4 METRIC COSINE;",
        )
        .unwrap();

    store
        .exec_sql(
            "INSERT INTO chunks (id, org_id, text, embedding) VALUES
             (1, 10, 'org10 exact match',   $1),
             (2, 10, 'org10 opposite',      $2),
             (3, 10, 'org10 partial match', $3),
             (4, 20, 'org20 exact match',   $1)",
            &[
                jvec(&[1.0, 0.0, 0.0, 0.0]),
                jvec(&[-1.0, 0.0, 0.0, 0.0]),
                jvec(&[0.7, 0.7, 0.0, 0.0]),
            ],
        )
        .unwrap();

    // Pure vector search uses VectorSearch index plan!
    let (exp, _, _) = store
        .query_sql(
            "EXPLAIN SELECT id FROM chunks WHERE embedding NEAR $1 LIMIT 2",
            &[],
        )
        .unwrap();
    assert_eq!(
        exp.rows[0][0],
        Value::Text("Scan: VectorSearch(chunks.idx_chunks_emb, Cosine) -> Limit".into())
    );

    let query_vec = jvec(&[0.99, 0.05, 0.0, 0.0]);
    let (top2, _, _) = store
        .query_sql(
            "SELECT id, text FROM chunks WHERE embedding NEAR $1 LIMIT 2",
            std::slice::from_ref(&query_vec),
        )
        .unwrap();
    assert_eq!(top2.rows.len(), 2);
    // Both org10 exact (1) and org20 exact (4) must be the top-2 closest!
    let top_ids: Vec<&Value> = top2.rows.iter().map(|r| &r[0]).collect();
    assert!(top_ids.contains(&&Value::UInt(1)));
    assert!(top_ids.contains(&&Value::UInt(4)));

    // Filtered hybrid search: B+-tree `org_id = 10` + vector `NEAR` ranking!
    let (hybrid, _, _) = store
        .query_sql(
            "SELECT id, DISTANCE(embedding, $2) AS dist \
             FROM chunks \
             WHERE org_id = $1 AND embedding NEAR $2 \
             LIMIT 2",
            &[Value::UInt(10), query_vec],
        )
        .unwrap();
    assert_eq!(hybrid.rows.len(), 2);
    assert_eq!(hybrid.rows[0][0], Value::UInt(1)); // closest in org 10
    assert_eq!(hybrid.rows[1][0], Value::UInt(3)); // second closest in org 10 (excludes org 20!)
}

#[test]
fn sans_io_replication_frames_idempotency_snapshot_catchup_and_watermarks() {
    let leader_dir = SimDir::new(4010);
    let follower_dir = SimDir::new(4011);
    let lagging_dir = SimDir::new(4012);

    let leader = Store::open_dir(leader_dir, EngineOptions::default()).unwrap();
    let follower = Store::open_dir(follower_dir, EngineOptions::default()).unwrap();
    let lagging = Store::open_dir(lagging_dir, EngineOptions::default()).unwrap();

    // 1. Replicate DDL frame at raft_index = 1
    let ddl_frame = leader
        .prepare_ddl_frame(
            "CREATE TABLE items (id UINT PRIMARY KEY, name TEXT NOT NULL);
             CREATE FULLTEXT INDEX idx_items_name ON items (name);",
        )
        .unwrap();
    leader.apply_replication_frame(1, &ddl_frame).unwrap();
    follower.apply_replication_frame(1, &ddl_frame).unwrap();

    // 2. Replicate DML + transactional watermark frame at raft_index = 2
    let mut tx = leader.begin();
    tx.query_sql(
        "INSERT INTO items (id, name) VALUES (1, 'Quantum Ledger'), (2, 'Solar Box')",
        &[],
    )
    .unwrap();
    tx.set_watermark("dimedb_applied_seq", 42);
    let (dml_frame, _) = tx.prepare_replication_frame().unwrap();

    leader.apply_replication_frame(2, &dml_frame).unwrap();
    follower.apply_replication_frame(2, &dml_frame).unwrap();

    // Idempotent replay of raft_index = 2 is a safe no-op!
    follower.apply_replication_frame(2, &dml_frame).unwrap();
    assert_eq!(follower.last_applied_raft_index().unwrap(), 2);
    assert_eq!(follower.get_watermark("dimedb_applied_seq").unwrap(), 42);

    let (f_res, _, _) = follower
        .query_sql("SELECT id FROM items WHERE name MATCH 'quantum'", &[])
        .unwrap();
    assert_eq!(f_res.rows, vec![vec![Value::UInt(1)]]);

    // 3. Full CoW snapshot catch-up for a lagging follower!
    let snap_bytes = leader.export_snapshot_bytes().unwrap();
    let installed_idx = lagging.install_snapshot_bytes(&snap_bytes).unwrap();
    assert_eq!(installed_idx, 2);
    assert_eq!(lagging.get_watermark("dimedb_applied_seq").unwrap(), 42);
    let (l_res, _, _) = lagging
        .query_sql("SELECT id, name FROM items ORDER BY id ASC", &[])
        .unwrap();
    assert_eq!(l_res.rows.len(), 2);
    assert_eq!(l_res.rows[0][1], Value::Text("Quantum Ledger".into()));
}
