# Language Bindings

Embed `rodeDB` directly inside Node.js/Bun, Python, Go (`CGO_ENABLED=0`), or C/C++/Zig applications using prebuilt Linux (`x86_64`, `aarch64`) and macOS (`arm64`, `x86_64`) native binaries—no Rust toolchain or external database server required.

All bindings expose the same core primitives:
- SQL DDL (`CREATE TABLE`, `ALTER TABLE ADD COLUMN`, `CREATE [UNIQUE|FULLTEXT|VECTOR] INDEX`)
- Parameterized SQL queries & DML (`$1`, `$2`, ...) with type-guided parameter binding (`UINT`, `INT`, `FLOAT`, `TIMESTAMP`, `TEXT`, `BYTES`, `JSONB`)
- Native `BM25` full-text search (`MATCH`) and quantized vector search (`NEAR`)
- Interactive Serializable Snapshot Isolation (SSI) transactions with automatic conflict retry and write-capable CoW shadow overlays
- Manual `checkpoint()` and `stats()`

---

## Node.js / Bun (`@rodedb/rodedb`)

```sh
npm install @rodedb/rodedb
# or
bun add @rodedb/rodedb
```

```js
import { RodeDB } from "@rodedb/rodedb";

const db = RodeDB.open("data/demo", { memoryLimitBytes: 64 * 1024 * 1024 });

db.execDdl(`
  CREATE TABLE IF NOT EXISTS docs (
    id UINT PRIMARY KEY,
    org_id UINT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    embedding JSONB NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_docs_org ON docs (org_id ASC);
  CREATE FULLTEXT INDEX IF NOT EXISTS idx_docs_body ON docs (body);
  CREATE VECTOR INDEX IF NOT EXISTS idx_docs_emb
    ON docs (embedding) DIMENSIONS 4 METRIC COSINE;
`);

db.tx((tx) => {
  tx.exec(
    "INSERT INTO docs (id, org_id, title, body, embedding) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (id) DO UPDATE SET body = excluded.body",
    [1, 42, "Storage", "Embedded Rust database for larger than memory datasets", [1, 0, 0, 0]],
  );
});

const fts = db.query(
  "SELECT id, title, BM25(body, $1) AS score FROM docs WHERE body MATCH $1 ORDER BY score DESC LIMIT 5",
  ["rust database"],
);
console.log(fts.rows);

// Non-blocking async query on a worker thread:
const nearest = await db.queryAsync(
  "SELECT id, title, DISTANCE(embedding, $1) AS dist FROM docs WHERE org_id = $2 AND embedding NEAR $1 LIMIT 1",
  [[0.99, 0.05, 0, 0], 42],
);
console.log(nearest.rows);

db.close();
```

Building from source:

```sh
cd bindings/node
npm run build
npm test
npm run test:bun
```

---

## Python (`rodedb`)

```sh
pip install rodedb
# or
uv add rodedb
```

```python
from rodedb import RodeDB

with RodeDB.open("data/demo", memory_limit_bytes=64 * 1024 * 1024) as db:
    db.exec_ddl("""
        CREATE TABLE IF NOT EXISTS docs (
            id UINT PRIMARY KEY,
            org_id UINT NOT NULL,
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
            "INSERT INTO docs (id, org_id, title, body, embedding) VALUES ($1, $2, $3, $4, $5) "
            "ON CONFLICT (id) DO UPDATE SET body = excluded.body",
            [1, 42, "Storage", "Embedded Rust database", [1.0, 0.0, 0.0, 0.0]],
        )

    fts = db.query("SELECT id, title FROM docs WHERE body MATCH $1", ["rust database"])
    print(fts["rows"])
```

- All storage and SQL operations release the GIL (`py.allow_threads`).
- Use `await db.query_async(...)` / `await db.exec_async(...)` inside `asyncio` apps.
- Callback-style `db.tx(fn)` automatically retries on `ConflictError`.

Building from source:

```sh
cd bindings/python
uv venv .venv && uv pip install --python .venv/bin/python maturin pytest
.venv/bin/maturin develop --release
.venv/bin/pytest -v tests
```

---

## Go (`CGO_ENABLED=0`) & Shared C ABI (`librodedb`)

```sh
go get github.com/j4crev/rodedb/bindings/go@latest
```

Download `librodedb-<target>.tar.gz` from [GitHub Releases](https://github.com/j4crev/rodedb/releases) (contains `librodedb.so`/`librodedb.dylib`, `librodedb.a`, and `include/rodedb.h`), or build locally with:

```sh
cargo build --release -p rodedb-ffi
```

Set `RODEDB_LIB_PATH` (or `Options.LibPath`, or place `librodedb.so`/`librodedb.dylib` next to your binary):

```go
package main

import (
	"fmt"
	"log"

	rodedb "github.com/j4crev/rodedb/bindings/go"
)

func main() {
	db, err := rodedb.Open("data/demo", nil)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := db.ExecDDL(`
		CREATE TABLE IF NOT EXISTS docs (
			id UINT PRIMARY KEY,
			title TEXT NOT NULL,
			body TEXT NOT NULL
		);
		CREATE FULLTEXT INDEX IF NOT EXISTS idx_docs_body ON docs (body);
	`); err != nil {
		log.Fatal(err)
	}

	if _, err := db.Transact(func(tx *rodedb.Tx) error {
		_, err := tx.Exec(
			`INSERT INTO docs (id, title, body) VALUES ($1, $2, $3) ON CONFLICT (id) DO UPDATE SET body = excluded.body`,
			1, "Storage", "Embedded Rust SQL database from pure Go",
		)
		return err
	}); err != nil {
		log.Fatal(err)
	}

	res, err := db.Query(`SELECT id, title FROM docs WHERE body MATCH $1`, "rust sql")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(res.Columns, len(res.Rows))
}
```

### C / C++ / Zig (`include/rodedb.h`)

Link against `librodedb.a` or `librodedb.so`/`librodedb.dylib` and include [`bindings/ffi/include/rodedb.h`](../bindings/ffi/include/rodedb.h). Every exported symbol uses only scalar integers and byte-slice pointers, and every non-NULL output buffer is freed via `rodedb_free_buf(ptr, len)`.
