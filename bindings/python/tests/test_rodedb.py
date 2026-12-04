import asyncio
import pytest

from rodedb import ConflictError, RodeDB


def test_sql_search_transactions_and_reopen(tmp_path):
    db_path = tmp_path / "store"
    with RodeDB.open(db_path, memory_limit_bytes=16 * 1024 * 1024) as db:
        db.exec_ddl(
            """
            CREATE TABLE docs (
                id UINT PRIMARY KEY,
                org_id UINT NOT NULL,
                title TEXT NOT NULL,
                body TEXT NOT NULL,
                embedding JSONB NOT NULL,
                raw BYTES
            );
            CREATE INDEX idx_docs_org ON docs (org_id ASC);
            CREATE FULLTEXT INDEX idx_docs_body ON docs (body);
            CREATE VECTOR INDEX idx_docs_emb ON docs (embedding) DIMENSIONS 4 METRIC COSINE;
            """
        )

        def seed(tx):
            tx.exec(
                "INSERT INTO docs (id, org_id, title, body, embedding, raw) VALUES ($1, $2, $3, $4, $5, $6)",
                [
                    1,
                    42,
                    "Storage",
                    "Embedded Rust database for larger than memory datasets",
                    [1.0, 0.0, 0.0, 0.0],
                    b"\xde\xad\xbe\xef",
                ],
            )
            tx.exec(
                "INSERT INTO docs (id, org_id, title, body, embedding, raw) VALUES ($1, $2, $3, $4, $5, $6)",
                [
                    2,
                    42,
                    "Search",
                    "Rust database with BM25 keyword and vector search",
                    [0.7, 0.7, 0.0, 0.0],
                    None,
                ],
            )

        db.tx(seed)

        # Full-text search
        fts = db.query(
            "SELECT id, title, BM25(body, $1) AS score FROM docs WHERE body MATCH $1 ORDER BY score DESC LIMIT 5",
            ["rust database"],
        )
        assert len(fts["rows"]) == 2

        # Filtered vector search + async query
        nearest = asyncio.run(
            db.query_async(
                "SELECT id, title, raw, DISTANCE(embedding, $1) AS dist FROM docs WHERE org_id = $2 AND embedding NEAR $1 LIMIT 1",
                [[0.99, 0.05, 0.0, 0.0], 42],
            )
        )
        assert len(nearest["rows"]) == 1
        assert nearest["rows"][0]["id"] == 1
        assert nearest["rows"][0]["raw"] == b"\xde\xad\xbe\xef"

        # Shadow overlay does not mutate live store
        shadow = db.begin_shadow()
        shadow.exec(
            "INSERT INTO docs (id, org_id, title, body, embedding) VALUES ($1, $2, $3, $4, $5)",
            [99, 42, "Shadow", "ephemeral", [0.0, 1.0, 0.0, 0.0]],
        )
        assert len(shadow.query("SELECT id FROM docs WHERE id = $1", [99])["rows"]) == 1
        shadow.rollback()
        assert len(db.query("SELECT id FROM docs WHERE id = $1", [99])["rows"]) == 0

        assert db.checkpoint() > 0
        stats = db.stats()
        assert stats["committed_seq"] > 0
        assert stats["entry_count"] > 0

    # Reopen and verify persistence
    with RodeDB.open(db_path) as reopened:
        rows = reopened.query("SELECT id FROM docs ORDER BY id ASC")["rows"]
        assert [r["id"] for r in rows] == [1, 2]


def test_ssi_conflict_raises_conflict_error(tmp_path):
    with RodeDB.open(tmp_path / "ssi") as db:
        db.exec_ddl("CREATE TABLE accounts (id UINT PRIMARY KEY, bal INT NOT NULL)")
        db.exec("INSERT INTO accounts (id, bal) VALUES (1, 100)")

        tx1 = db.begin()
        tx2 = db.begin()
        tx1.query("SELECT bal FROM accounts WHERE id = $1", [1])
        tx2.query("SELECT bal FROM accounts WHERE id = $1", [1])
        tx1.exec("UPDATE accounts SET bal = 90 WHERE id = $1", [1])
        tx2.exec("UPDATE accounts SET bal = 80 WHERE id = $1", [1])

        tx1.commit()
        with pytest.raises(ConflictError):
            tx2.commit()
