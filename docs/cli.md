# rodeDB CLI

The `rodedb` CLI lets you run SQL queries and scripts against local rodeDB directories, open an interactive SQL shell, statically verify schemas and queries offline in CI, generate migration plans, inspect storage/cache metrics, and export tables to JSONL, JSON, or CSV.

## Install

Install the prebuilt binary for Linux (`x86_64`, `aarch64` static musl) or macOS (Apple Silicon, Intel):

```sh
curl -fsSL https://raw.githubusercontent.com/j4crev/rodedb/main/install.sh | sh
```

### Installer options

- `RODEDB_VERSION=v0.2.0` — install a specific release tag (default: `latest`)
- `RODEDB_INSTALL_DIR=/usr/local/bin` — target directory (default: `~/.local/bin`)
- `RODEDB_VERIFY=1` — require GitHub build-provenance attestation verification via `gh` (default: `auto`, which verifies whenever `gh` is installed and signed in; `0` disables)

Or build from source with Cargo:

```sh
cargo install --git https://github.com/j4crev/rodedb rodedb-cli
```

## Commands

### Run SQL (`exec`, `query`, `shell`)

```sh
# Create a database, apply schema DDL, and insert rows
rodedb exec data/demo --file schema.sql

# Run a parameterized query with JSON, JSONL, CSV, or table output
rodedb query data/demo \
  "SELECT id, title FROM docs WHERE org_id = \$1 ORDER BY id ASC" \
  --param 42 \
  --format json

# Inspect the physical query plan without executing
rodedb query data/demo \
  "SELECT id FROM docs WHERE org_id = \$1" \
  --explain

# Open an interactive SQL REPL (.help, .tables, .schema, .stats, .checkpoint, .format, .timing, .quit)
rodedb shell data/demo
```

> **Note:** Opening a database directory acquires an exclusive `LOCK` file while the command runs, matching `Store::open`.

### Offline schema & query verification (`check`, `diff`, `plan`)

These commands work completely offline without opening a live database (or compare against an existing database via `--db`):

```sh
# Statically validate SQL queries against schema.sql and fail on unindexed full scans
rodedb check --schema schema.sql queries/*.sql --fail-on-warning

# Classify schema changes (ADDITIVE, INDEX_BUILD, BREAKING) and gate CI on breaking changes
rodedb diff schema_v2.sql --old schema_v1.sql --fail-on-breaking
rodedb diff schema_v2.sql --db data/demo --fail-on-breaking

# Generate a Markdown migration & query review plan
rodedb plan schema_v2.sql --old schema_v1.sql --queries queries.sql --out migration-plan.md
```

### Inspect, checkpoint, and export (`stats`, `schema`, `checkpoint`, `export`)

```sh
# Show storage engine metrics, SIEVE buffer pool stats, and table epochs
rodedb stats data/demo
rodedb stats data/demo --format json

# Print reconstructed SQL DDL (or JSON metadata) for the database or one table
rodedb schema data/demo
rodedb schema data/demo docs --format json

# Force a CoW superblock checkpoint and WAL rotation
rodedb checkpoint data/demo

# Export all tables (JSONL or JSON) or one table (JSONL, JSON, CSV)
rodedb export data/demo --format jsonl --out dump.jsonl
rodedb export data/demo --table docs --format csv --out docs.csv
```
