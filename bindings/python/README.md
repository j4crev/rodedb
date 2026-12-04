# rodeDB Python Binding (`rodedb`)

In-process native extension for embedding `rodeDB` directly in Python (3.9+) with zero external database server.

## Install

```sh
pip install rodedb
# or
uv add rodedb
```

## Quick start

```python
from rodedb import RodeDB

with RodeDB.open("data/demo") as db:
    db.exec_ddl("""
        CREATE TABLE IF NOT EXISTS docs (
            id UINT PRIMARY KEY,
            title TEXT NOT NULL,
            body TEXT NOT NULL,
            embedding JSONB NOT NULL
        );
        CREATE FULLTEXT INDEX IF NOT EXISTS idx_docs_body ON docs (body);
        CREATE VECTOR INDEX IF NOT EXISTS idx_docs_emb
            ON docs (embedding) DIMENSIONS 4 METRIC COSINE;
    """)

    with db.tx() as tx:
        tx.exec(
            "INSERT INTO docs (id, title, body, embedding) VALUES ($1, $2, $3, $4) "
            "ON CONFLICT (id) DO UPDATE SET body = excluded.body",
            [1, "Storage", "Embedded Rust SQL and vector database", [1.0, 0.0, 0.0, 0.0]],
        )

    fts = db.query("SELECT id, title FROM docs WHERE body MATCH $1", ["rust vector"])
    print(fts["rows"])
```
