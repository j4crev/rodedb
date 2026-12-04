# rodeDB Go Binding (`CGO_ENABLED=0`)

Pure-Go binding for embedding `rodeDB` directly in your Go process using [`ebitengine/purego`](https://github.com/ebitengine/purego) (no cgo required).

## Install

```sh
go get github.com/j4crev/rodedb/bindings/go@latest
```

Download `librodedb-<target>.tar.gz` from [GitHub Releases](https://github.com/j4crev/rodedb/releases) (or build from source with `cargo build --release -p rodedb-ffi`) and place `librodedb.so` / `librodedb.dylib` beside your binary, on your dynamic library path, or point `RODEDB_LIB_PATH` / `Options.LibPath` at it.

## Quick start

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
		CREATE TABLE IF NOT EXISTS notes (
			id UINT PRIMARY KEY,
			title TEXT NOT NULL,
			body TEXT NOT NULL
		);
		CREATE FULLTEXT INDEX IF NOT EXISTS idx_notes_body ON notes (body);
	`); err != nil {
		log.Fatal(err)
	}

	if _, err := db.Exec(
		`INSERT INTO notes (id, title, body) VALUES ($1, $2, $3) ON CONFLICT (id) DO UPDATE SET body = excluded.body`,
		1, "Hello", "Embedded Rust SQL and full-text search from Go",
	); err != nil {
		log.Fatal(err)
	}

	res, err := db.Query(`SELECT id, title FROM notes WHERE body MATCH $1`, "rust search")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(res.Columns, len(res.Rows))
}
```
