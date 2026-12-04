# rodeDB Node.js & Bun Binding (`@rodedb/rodedb`)

In-process native addon for embedding `rodeDB` directly in Node.js (18+) and Bun with zero external database server.

## Install

```sh
npm install @rodedb/rodedb
# or
bun add @rodedb/rodedb
```

## Quick start

```js
import { RodeDB } from "@rodedb/rodedb";

const db = RodeDB.open("data/demo");

db.execDdl(`
  CREATE TABLE IF NOT EXISTS docs (
    id UINT PRIMARY KEY,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    embedding JSONB NOT NULL
  );
  CREATE FULLTEXT INDEX IF NOT EXISTS idx_docs_body ON docs (body);
  CREATE VECTOR INDEX IF NOT EXISTS idx_docs_emb ON docs (embedding) DIMENSIONS 4 METRIC COSINE;
`);

db.tx((tx) => {
  tx.exec(
    "INSERT INTO docs (id, title, body, embedding) VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO UPDATE SET body = excluded.body",
    [1, "Storage", "Embedded Rust SQL and vector database", [1, 0, 0, 0]],
  );
});

const fts = db.query("SELECT id, title FROM docs WHERE body MATCH $1", ["rust vector"]);
console.log(fts.rows);

db.close();
```
