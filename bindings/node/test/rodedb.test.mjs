import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";

import { RodeDB, ConflictError } from "../index.mjs";

function withTempDir(fn) {
  const dir = mkdtempSync(join(tmpdir(), "rodedb-node-"));
  try {
    return fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test("SQL, JSONB, BM25 full-text, vector search, async queries, and reopen", async () => {
  const dir = mkdtempSync(join(tmpdir(), "rodedb-node-"));
  try {
    const db = RodeDB.open(join(dir, "db"), { memoryLimitBytes: 16 * 1024 * 1024 });

    db.execDdl(`
      CREATE TABLE docs (
        id UINT PRIMARY KEY,
        org_id UINT NOT NULL,
        title TEXT NOT NULL,
        body TEXT NOT NULL,
        embedding JSONB NOT NULL
      );
      CREATE INDEX idx_docs_org ON docs (org_id ASC);
      CREATE FULLTEXT INDEX idx_docs_body ON docs (body);
      CREATE VECTOR INDEX idx_docs_emb ON docs (embedding) DIMENSIONS 4 METRIC COSINE;
    `);

    db.tx((tx) => {
      tx.exec(
        "INSERT INTO docs (id, org_id, title, body, embedding) VALUES ($1, $2, $3, $4, $5)",
        [1, 42, "Storage", "Embedded Rust database for larger than memory datasets", [1, 0, 0, 0]],
      );
      tx.exec(
        "INSERT INTO docs (id, org_id, title, body, embedding) VALUES ($1, $2, $3, $4, $5)",
        [2, 42, "Search", "Rust database with BM25 keyword and vector search", [0.7, 0.7, 0, 0]],
      );
    });

    const fts = db.query(
      "SELECT id, title, BM25(body, $1) AS score FROM docs WHERE body MATCH $1 ORDER BY score DESC LIMIT 5",
      ["rust database"],
    );
    assert.equal(fts.rows.length, 2);

    const nearest = await db.queryAsync(
      "SELECT id, title, DISTANCE(embedding, $1) AS dist FROM docs WHERE org_id = $2 AND embedding NEAR $1 LIMIT 1",
      [[0.99, 0.05, 0, 0], 42],
    );
    assert.equal(nearest.rows.length, 1);
    assert.equal(nearest.rows[0].id, 1);

    // Shadow overlay does not mutate live store
    const shadow = db.beginShadow();
    shadow.exec(
      "INSERT INTO docs (id, org_id, title, body, embedding) VALUES ($1, $2, $3, $4, $5)",
      [99, 42, "Shadow", "ephemeral", [0, 1, 0, 0]],
    );
    assert.equal(shadow.query("SELECT id FROM docs WHERE id = $1", [99]).rows.length, 1);
    shadow.rollback();
    assert.equal(db.query("SELECT id FROM docs WHERE id = $1", [99]).rows.length, 0);

    const ckptSeq = db.checkpoint();
    assert.ok(ckptSeq > 0);
    const stats = db.stats();
    assert.ok(stats.committedSeq > 0);
    db.close();

    // Reopen and verify persistence
    const reopened = RodeDB.open(join(dir, "db"));
    const persisted = reopened.query("SELECT id FROM docs ORDER BY id ASC");
    assert.deepEqual(
      persisted.rows.map((r) => r.id),
      [1, 2],
    );
    reopened.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("SSI conflict throws ConflictError", () => {
  withTempDir((dir) => {
    const db = RodeDB.open(join(dir, "ssi"));
    db.execDdl("CREATE TABLE accounts (id UINT PRIMARY KEY, bal INT NOT NULL)");
    db.exec("INSERT INTO accounts (id, bal) VALUES (1, 100)");

    const tx1 = db.begin();
    const tx2 = db.begin();
    tx1.query("SELECT bal FROM accounts WHERE id = $1", [1]);
    tx2.query("SELECT bal FROM accounts WHERE id = $1", [1]);
    tx1.exec("UPDATE accounts SET bal = 90 WHERE id = $1", [1]);
    tx2.exec("UPDATE accounts SET bal = 80 WHERE id = $1", [1]);

    tx1.commit();
    assert.throws(() => tx2.commit(), ConflictError);
    db.close();
  });
});
