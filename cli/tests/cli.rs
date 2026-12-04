//! End-to-end integration tests for the `rodedb` CLI binary.

use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(label: &str) -> PathBuf {
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("rodedb-cli-test-{label}-{pid}-{id}"));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn rodedb_bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_rodedb"))
}

#[test]
fn version_flag_succeeds() {
    let out = rodedb_bin().arg("--version").output().unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        stdout.starts_with("rodedb "),
        "unexpected version: {stdout}"
    );
}

#[test]
fn exec_query_params_explain_stats_schema_checkpoint_export() {
    let root = temp_dir("e2e");
    let db = root.join("db");

    // 1. Exec DDL + inserts
    let init_sql = r#"
        CREATE TABLE docs (
            id UINT PRIMARY KEY,
            org_id UINT NOT NULL,
            title TEXT NOT NULL,
            body TEXT NOT NULL
        );
        CREATE INDEX idx_docs_org ON docs (org_id ASC);
        CREATE FULLTEXT INDEX idx_docs_body ON docs (body);
        INSERT INTO docs (id, org_id, title, body) VALUES
            (1, 42, 'Storage', 'Embedded Rust database for larger than memory datasets'),
            (2, 42, 'Search', 'Rust keyword search with BM25');
    "#;
    let out = rodedb_bin()
        .args(["exec", db.to_str().unwrap(), init_sql])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "exec failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // 2. Parameterized query with JSON output
    let out = rodedb_bin()
        .args([
            "query",
            db.to_str().unwrap(),
            "SELECT id, title FROM docs WHERE org_id = $1 ORDER BY id ASC",
            "--param",
            "42",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "query failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let rows: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 2);
    assert_eq!(rows[0]["title"], "Storage");
    assert_eq!(rows[1]["title"], "Search");

    // 3. Query with --explain
    let out = rodedb_bin()
        .args([
            "query",
            db.to_str().unwrap(),
            "SELECT id FROM docs WHERE org_id = $1",
            "--explain",
        ])
        .output()
        .unwrap();
    assert!(out.status.success());
    let plan = String::from_utf8(out.stdout).unwrap();
    assert!(
        plan.contains("IndexScan"),
        "expected IndexScan, got: {plan}"
    );

    // 4. Stats (JSON)
    let out = rodedb_bin()
        .args(["stats", db.to_str().unwrap(), "--format", "json"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let stats: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(stats["tables"][0]["name"], "docs");
    assert_eq!(stats["tables"][0]["indexes"], 2);

    // 5. Schema DDL
    let out = rodedb_bin()
        .args(["schema", db.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(out.status.success());
    let ddl = String::from_utf8(out.stdout).unwrap();
    assert!(ddl.contains("CREATE TABLE docs"));
    assert!(ddl.contains("CREATE FULLTEXT INDEX idx_docs_body"));

    // 6. Checkpoint
    let out = rodedb_bin()
        .args(["checkpoint", db.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(out.status.success());

    // 7. Export JSONL and CSV
    let export_jsonl = root.join("dump.jsonl");
    let out = rodedb_bin()
        .args([
            "export",
            db.to_str().unwrap(),
            "--format",
            "jsonl",
            "--out",
            export_jsonl.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(out.status.success());
    let lines: Vec<String> = fs::read_to_string(&export_jsonl)
        .unwrap()
        .lines()
        .map(String::from)
        .collect();
    assert_eq!(lines.len(), 2);
    let first: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
    assert_eq!(first["_table"], "docs");

    let out = rodedb_bin()
        .args([
            "export",
            db.to_str().unwrap(),
            "--table",
            "docs",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();
    assert!(out.status.success());
    let csv = String::from_utf8(out.stdout).unwrap();
    assert!(csv.starts_with("id,org_id,title,body\n"));
    assert_eq!(csv.lines().count(), 3);

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn offline_check_diff_and_plan_commands() {
    let root = temp_dir("offline");
    let old_schema = root.join("v1.sql");
    let new_schema = root.join("v2.sql");
    let breaking_schema = root.join("v3_breaking.sql");
    let queries_file = root.join("queries.sql");

    fs::write(
        &old_schema,
        "CREATE TABLE orders (id UINT PRIMARY KEY, org_id UINT NOT NULL, total INT NOT NULL);
         CREATE INDEX idx_org ON orders (org_id ASC);",
    )
    .unwrap();

    fs::write(
        &new_schema,
        "CREATE TABLE orders (
            id UINT PRIMARY KEY,
            org_id UINT NOT NULL,
            total INT NOT NULL,
            note TEXT DEFAULT ''
         );
         CREATE INDEX idx_org ON orders (org_id ASC);
         CREATE INDEX idx_total ON orders (total DESC);",
    )
    .unwrap();

    fs::write(
        &breaking_schema,
        "CREATE TABLE orders (id UINT PRIMARY KEY, org_id TEXT NOT NULL);",
    )
    .unwrap();

    fs::write(
        &queries_file,
        "SELECT id, total FROM orders WHERE org_id = $1;
         SELECT id FROM orders WHERE total > $1;",
    )
    .unwrap();

    // `check` against v1 flags unindexed scan on `total` with --fail-on-warning
    let out = rodedb_bin()
        .args([
            "check",
            "--schema",
            old_schema.to_str().unwrap(),
            queries_file.to_str().unwrap(),
            "--fail-on-warning",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success(), "expected warning failure on v1");

    // `check` against v2 succeeds cleanly (idx_total exists)
    let out = rodedb_bin()
        .args([
            "check",
            "--schema",
            new_schema.to_str().unwrap(),
            queries_file.to_str().unwrap(),
            "--fail-on-warning",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "expected clean check on v2: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let check_json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(check_json["errors"], 0);
    assert_eq!(check_json["warnings"], 0);

    // `diff` v1 -> v2 has no breaking changes
    let out = rodedb_bin()
        .args([
            "diff",
            new_schema.to_str().unwrap(),
            "--old",
            old_schema.to_str().unwrap(),
            "--fail-on-breaking",
        ])
        .output()
        .unwrap();
    assert!(out.status.success());

    // `diff` v1 -> v3 fails with --fail-on-breaking
    let out = rodedb_bin()
        .args([
            "diff",
            breaking_schema.to_str().unwrap(),
            "--old",
            old_schema.to_str().unwrap(),
            "--fail-on-breaking",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());

    // `plan` generates Markdown with Schema Changes and Query Verification
    let out = rodedb_bin()
        .args([
            "plan",
            new_schema.to_str().unwrap(),
            "--old",
            old_schema.to_str().unwrap(),
            "--queries",
            queries_file.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(out.status.success());
    let md = String::from_utf8(out.stdout).unwrap();
    assert!(md.contains("# rodeDB Migration Plan"));
    assert!(md.contains("## Schema Changes"));
    assert!(md.contains("## Query Verification"));

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn shell_piped_session_runs_sql_and_dot_commands() {
    let root = temp_dir("shell");
    let db = root.join("db");

    let mut child = rodedb_bin()
        .args(["shell", db.to_str().unwrap()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    {
        let stdin = child.stdin.as_mut().unwrap();
        stdin
            .write_all(
                b"CREATE TABLE kv (k TEXT PRIMARY KEY, v INT NOT NULL);\n\
                  INSERT INTO kv (k, v) VALUES ('a', 10);\n\
                  .tables\n\
                  .format json\n\
                  SELECT k, v FROM kv;\n\
                  .quit\n",
            )
            .unwrap();
    }

    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "shell failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("kv (epoch=1"));
    assert!(stdout.contains("\"k\": \"a\""));
    assert!(stdout.contains("\"v\": 10"));

    let _ = fs::remove_dir_all(&root);
}
