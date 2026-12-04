//! `rodedb` CLI: embedded SQL query/exec/REPL, offline schema check/diff/plan,
//! database inspection/checkpoint, and JSONL/JSON/CSV export.

#![forbid(unsafe_code)]

use std::fs;
use std::io::{self, BufRead, IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Instant;

use clap::{Parser, Subcommand, ValueEnum};
use rodedb::{
    Catalog, DiffSeverity, EngineOptions, Store, catalog_from_sql, diff_catalogs, prepare_query,
};
use rodedb_cli::{
    CheckedQueryReport, DiffEntryJson, ExecOutcome, OutputFormat, PlanWarningJson,
    build_stats_report, check_queries, column_type_sql, execute_statement, export_store,
    format_query_result, parse_cli_param_raw, render_catalog_ddl, render_plan_markdown,
    render_table_ddl, severity_str, sort_dir_sql, split_sql_statements, sql_needs_more_input,
};
use serde::Serialize;

#[derive(Parser)]
#[command(
    name = "rodedb",
    version,
    about = "SQL shell, query runner, offline schema check/diff/plan, inspect, and export CLI for rodeDB"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Clone, Copy, ValueEnum)]
enum QueryFormatArg {
    Table,
    Json,
    Jsonl,
    Csv,
}

impl From<QueryFormatArg> for OutputFormat {
    fn from(arg: QueryFormatArg) -> Self {
        match arg {
            QueryFormatArg::Table => OutputFormat::Table,
            QueryFormatArg::Json => OutputFormat::Json,
            QueryFormatArg::Jsonl => OutputFormat::Jsonl,
            QueryFormatArg::Csv => OutputFormat::Csv,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum ExportFormatArg {
    Jsonl,
    Json,
    Csv,
}

impl From<ExportFormatArg> for OutputFormat {
    fn from(arg: ExportFormatArg) -> Self {
        match arg {
            ExportFormatArg::Jsonl => OutputFormat::Jsonl,
            ExportFormatArg::Json => OutputFormat::Json,
            ExportFormatArg::Csv => OutputFormat::Csv,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum ReportFormatArg {
    Text,
    Json,
}

#[derive(Clone, Copy, ValueEnum)]
enum SchemaFormatArg {
    Sql,
    Json,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run a SQL query or DML statement against a rodeDB directory.
    Query {
        /// Path to the rodeDB database directory.
        db: PathBuf,
        /// SQL statement (omit or pass `-` to read from stdin, or use `--file`).
        sql: Option<String>,
        /// Read SQL from a file.
        #[arg(short = 'f', long)]
        file: Option<PathBuf>,
        /// Positional bind parameter ($1, $2, ...) parsed as JSON (falls back to string).
        #[arg(short = 'p', long = "param")]
        params: Vec<String>,
        /// JSON array of positional bind parameters (e.g. '[42, "open"]').
        #[arg(long = "params-json")]
        params_json: Option<String>,
        /// Output format.
        #[arg(long, value_enum, default_value_t = QueryFormatArg::Table)]
        format: QueryFormatArg,
        /// Print the physical query plan and warnings without executing.
        #[arg(long)]
        explain: bool,
        /// SIEVE page cache memory budget in MiB.
        #[arg(long, default_value_t = 64)]
        memory_mb: usize,
    },

    /// Execute one or more SQL DDL/DML/query statements against a rodeDB directory (creates DB if missing).
    Exec {
        /// Path to the rodeDB database directory.
        db: PathBuf,
        /// SQL script (omit or pass `-` to read from stdin, or use `--file`).
        sql: Option<String>,
        /// Read SQL script from a file.
        #[arg(short = 'f', long)]
        file: Option<PathBuf>,
        /// Positional bind parameter ($1, $2, ...) for single-statement execution.
        #[arg(short = 'p', long = "param")]
        params: Vec<String>,
        /// JSON array of positional bind parameters for single-statement execution.
        #[arg(long = "params-json")]
        params_json: Option<String>,
        /// Output format for statements returning rows.
        #[arg(long, value_enum, default_value_t = QueryFormatArg::Table)]
        format: QueryFormatArg,
        /// SIEVE page cache memory budget in MiB.
        #[arg(long, default_value_t = 64)]
        memory_mb: usize,
    },

    /// Open an interactive SQL REPL against a rodeDB directory (creates DB if missing).
    Shell {
        /// Path to the rodeDB database directory.
        db: PathBuf,
        /// Initial output format for query results.
        #[arg(long, value_enum, default_value_t = QueryFormatArg::Table)]
        format: QueryFormatArg,
        /// SIEVE page cache memory budget in MiB.
        #[arg(long, default_value_t = 64)]
        memory_mb: usize,
    },

    /// Offline static schema and SQL query verifier (opens no database files).
    Check {
        /// Declarative SQL schema file (`CREATE TABLE` / `CREATE INDEX` / `ALTER TABLE`).
        #[arg(long)]
        schema: PathBuf,
        /// SQL files containing queries to validate against the schema.
        query_files: Vec<PathBuf>,
        /// Inline SQL query to validate (may be repeated).
        #[arg(short = 'q', long = "query")]
        queries: Vec<String>,
        /// Exit non-zero if any unindexed scan or join warning is emitted.
        #[arg(long)]
        fail_on_warning: bool,
        /// Report output format.
        #[arg(long, value_enum, default_value_t = ReportFormatArg::Text)]
        format: ReportFormatArg,
    },

    /// Compare a new SQL schema file against an old schema file or an existing database.
    Diff {
        /// New SQL schema file.
        new: PathBuf,
        /// Previous SQL schema file (mutually exclusive with `--db`).
        #[arg(long, conflicts_with = "db")]
        old: Option<PathBuf>,
        /// Existing rodeDB database directory whose catalog is used as the baseline.
        #[arg(long, conflicts_with = "old")]
        db: Option<PathBuf>,
        /// Exit non-zero if breaking schema changes are detected.
        #[arg(long)]
        fail_on_breaking: bool,
        /// Report output format.
        #[arg(long, value_enum, default_value_t = ReportFormatArg::Text)]
        format: ReportFormatArg,
    },

    /// Generate a Markdown migration and query review plan.
    Plan {
        /// New SQL schema file.
        new: PathBuf,
        /// Previous SQL schema file (mutually exclusive with `--db`).
        #[arg(long, conflicts_with = "db")]
        old: Option<PathBuf>,
        /// Existing rodeDB database directory whose catalog is used as the baseline.
        #[arg(long, conflicts_with = "old")]
        db: Option<PathBuf>,
        /// Optional SQL query files to verify against the new schema.
        #[arg(long = "queries")]
        query_files: Vec<PathBuf>,
        /// Write the Markdown plan to a file instead of stdout.
        #[arg(short = 'o', long)]
        out: Option<PathBuf>,
    },

    /// Show storage engine metrics, SIEVE cache stats, and table summary.
    #[command(visible_alias = "info")]
    Stats {
        /// Path to an existing rodeDB database directory.
        db: PathBuf,
        /// Output format.
        #[arg(long, value_enum, default_value_t = ReportFormatArg::Text)]
        format: ReportFormatArg,
        /// SIEVE page cache memory budget in MiB.
        #[arg(long, default_value_t = 64)]
        memory_mb: usize,
    },

    /// Print the stored schema DDL (or JSON metadata) for a database or single table.
    Schema {
        /// Path to an existing rodeDB database directory.
        db: PathBuf,
        /// Optional table name to inspect.
        table: Option<String>,
        /// Output format.
        #[arg(long, value_enum, default_value_t = SchemaFormatArg::Sql)]
        format: SchemaFormatArg,
        /// SIEVE page cache memory budget in MiB.
        #[arg(long, default_value_t = 64)]
        memory_mb: usize,
    },

    /// Force a CoW superblock checkpoint and WAL rotation on an existing database.
    Checkpoint {
        /// Path to an existing rodeDB database directory.
        db: PathBuf,
        /// SIEVE page cache memory budget in MiB.
        #[arg(long, default_value_t = 64)]
        memory_mb: usize,
    },

    /// Export table rows from a rodeDB database to JSONL, JSON, or CSV.
    Export {
        /// Path to an existing rodeDB database directory.
        db: PathBuf,
        /// Export only this table (required for CSV when multiple tables exist).
        #[arg(long)]
        table: Option<String>,
        /// Write export to a file instead of stdout.
        #[arg(short = 'o', long)]
        out: Option<PathBuf>,
        /// Output format.
        #[arg(long, value_enum, default_value_t = ExportFormatArg::Jsonl)]
        format: ExportFormatArg,
        /// SIEVE page cache memory budget in MiB.
        #[arg(long, default_value_t = 64)]
        memory_mb: usize,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn engine_options(memory_mb: usize) -> EngineOptions {
    let clamped = memory_mb.max(1);
    EngineOptions {
        memory_limit_bytes: clamped.saturating_mul(1024 * 1024),
        ..EngineOptions::default()
    }
}

fn open_existing_store(db: &Path, memory_mb: usize) -> Result<Store<rodedb::FileDir>, String> {
    if !db.exists() {
        return Err(format!(
            "database directory `{}` does not exist",
            db.display()
        ));
    }
    Store::open(db, engine_options(memory_mb))
        .map_err(|e| format!("failed to open `{}`: {e}", db.display()))
}

fn load_sql_input(sql: Option<String>, file: Option<PathBuf>) -> Result<String, String> {
    match (sql, file) {
        (Some(_), Some(_)) => Err("pass either inline SQL or `--file`, not both".to_string()),
        (None, Some(path)) => fs::read_to_string(&path)
            .map_err(|e| format!("failed to read `{}`: {e}", path.display())),
        (Some(s), None) if s != "-" => Ok(s),
        (Some(_), None) | (None, None) => {
            let mut buf = String::new();
            io::stdin()
                .read_to_string(&mut buf)
                .map_err(|e| format!("failed to read SQL from stdin: {e}"))?;
            Ok(buf)
        }
    }
}

fn collect_params(
    params: &[String],
    params_json: Option<&str>,
) -> Result<Vec<serde_json::Value>, String> {
    if !params.is_empty() && params_json.is_some() {
        return Err("use either `--param` or `--params-json`, not both".to_string());
    }
    if let Some(raw) = params_json {
        let v: serde_json::Value = serde_json::from_str(raw)
            .map_err(|e| format!("invalid JSON in `--params-json`: {e}"))?;
        match v {
            serde_json::Value::Array(items) => Ok(items),
            _ => Err("`--params-json` must be a JSON array".to_string()),
        }
    } else {
        Ok(params.iter().map(|p| parse_cli_param_raw(p)).collect())
    }
}

fn load_baseline_catalog(
    old: Option<PathBuf>,
    db: Option<PathBuf>,
) -> Result<(String, Catalog), String> {
    match (old, db) {
        (Some(old_path), None) => {
            let sql = fs::read_to_string(&old_path)
                .map_err(|e| format!("failed to read `{}`: {e}", old_path.display()))?;
            let cat = catalog_from_sql(&sql)
                .map_err(|e| format!("invalid schema in `{}`: {e}", old_path.display()))?;
            Ok((old_path.display().to_string(), cat))
        }
        (None, Some(db_path)) => {
            let store = open_existing_store(&db_path, 64)?;
            let cat = store.catalog();
            store.close().map_err(|e| e.to_string())?;
            Ok((db_path.display().to_string(), cat))
        }
        _ => Err("specify either `--old <SCHEMA.sql>` or `--db <DB_DIR>`".to_string()),
    }
}

fn load_queries_from_files_and_flags(
    files: &[PathBuf],
    inline: &[String],
) -> Result<Vec<(String, String)>, String> {
    let mut out = Vec::new();
    for path in files {
        let contents = fs::read_to_string(path)
            .map_err(|e| format!("failed to read `{}`: {e}", path.display()))?;
        let stmts = split_sql_statements(&contents);
        for (idx, stmt) in stmts.into_iter().enumerate() {
            out.push((format!("{}#{}", path.display(), idx + 1), stmt));
        }
    }
    for (idx, q) in inline.iter().enumerate() {
        for stmt in split_sql_statements(q) {
            out.push((format!("--query[{}]", idx + 1), stmt));
        }
    }
    Ok(out)
}

fn run(cli: Cli) -> Result<ExitCode, String> {
    match cli.cmd {
        Cmd::Query {
            db,
            sql,
            file,
            params,
            params_json,
            format,
            explain,
            memory_mb,
        } => {
            let raw_sql = load_sql_input(sql, file)?;
            let stmts = split_sql_statements(&raw_sql);
            if stmts.is_empty() {
                return Err("no SQL statement provided".to_string());
            }
            if stmts.len() > 1 {
                return Err(format!(
                    "`query` runs a single statement (got {}); use `rodedb exec` for multi-statement scripts",
                    stmts.len()
                ));
            }
            let raw_params = collect_params(&params, params_json.as_deref())?;
            let store = open_existing_store(&db, memory_mb)?;
            let stmt = &stmts[0];

            if explain {
                let catalog = store.catalog();
                let prepared = prepare_query(&catalog, stmt).map_err(|e| e.to_string())?;
                println!("{}", prepared.plan_summary);
                for warn in &prepared.warnings {
                    let w: PlanWarningJson = warn.into();
                    eprintln!("warning [{}]: {}", w.kind, w.message);
                }
                store.close().map_err(|e| e.to_string())?;
                return Ok(ExitCode::SUCCESS);
            }

            let out_fmt: OutputFormat = format.into();
            let outcome = execute_statement(&store, stmt, &raw_params)?;
            print_exec_outcome(&outcome, out_fmt)?;
            store.close().map_err(|e| e.to_string())?;
            Ok(ExitCode::SUCCESS)
        }

        Cmd::Exec {
            db,
            sql,
            file,
            params,
            params_json,
            format,
            memory_mb,
        } => {
            let raw_sql = load_sql_input(sql, file)?;
            let stmts = split_sql_statements(&raw_sql);
            if stmts.is_empty() {
                return Err("no SQL statements provided".to_string());
            }
            let raw_params = collect_params(&params, params_json.as_deref())?;
            if !raw_params.is_empty() && stmts.len() > 1 {
                return Err(
                    "bind parameters (`--param` / `--params-json`) are only supported for single-statement execution"
                        .to_string(),
                );
            }
            let store = Store::open(&db, engine_options(memory_mb))
                .map_err(|e| format!("failed to open `{}`: {e}", db.display()))?;
            let out_fmt: OutputFormat = format.into();
            for stmt in &stmts {
                let outcome = execute_statement(&store, stmt, &raw_params)?;
                print_exec_outcome(&outcome, out_fmt)?;
            }
            store.close().map_err(|e| e.to_string())?;
            Ok(ExitCode::SUCCESS)
        }

        Cmd::Shell {
            db,
            format,
            memory_mb,
        } => run_shell(&db, format.into(), memory_mb),

        Cmd::Check {
            schema,
            query_files,
            queries,
            fail_on_warning,
            format,
        } => {
            let schema_sql = fs::read_to_string(&schema)
                .map_err(|e| format!("failed to read `{}`: {e}", schema.display()))?;
            let catalog = catalog_from_sql(&schema_sql)
                .map_err(|e| format!("schema error in `{}`: {e}", schema.display()))?;

            let all_queries = load_queries_from_files_and_flags(&query_files, &queries)?;
            let reports = check_queries(&catalog, &all_queries);
            let error_count = reports.iter().filter(|r| !r.ok).count();
            let warning_count: usize = reports.iter().map(|r| r.warnings.len()).sum();

            match format {
                ReportFormatArg::Json => {
                    #[derive(Serialize)]
                    struct CheckJson<'a> {
                        schema: String,
                        tables: usize,
                        queries_checked: usize,
                        errors: usize,
                        warnings: usize,
                        results: &'a [CheckedQueryReport],
                    }
                    let payload = CheckJson {
                        schema: schema.display().to_string(),
                        tables: catalog.tables.len(),
                        queries_checked: reports.len(),
                        errors: error_count,
                        warnings: warning_count,
                        results: &reports,
                    };
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?
                    );
                }
                ReportFormatArg::Text => {
                    println!(
                        "schema OK: {} ({} table(s))",
                        schema.display(),
                        catalog.tables.len()
                    );
                    for r in &reports {
                        if r.ok {
                            println!(
                                "  OK    {} -> {}",
                                r.source,
                                r.plan.as_deref().unwrap_or("")
                            );
                            for w in &r.warnings {
                                println!("        warning [{}]: {}", w.kind, w.message);
                            }
                        } else {
                            println!(
                                "  ERROR {} -> {}",
                                r.source,
                                r.error.as_deref().unwrap_or("unknown error")
                            );
                        }
                    }
                    if !reports.is_empty() {
                        println!(
                            "checked {} query(s): {} error(s), {} warning(s)",
                            reports.len(),
                            error_count,
                            warning_count
                        );
                    }
                }
            }

            if error_count > 0 || (fail_on_warning && warning_count > 0) {
                Ok(ExitCode::FAILURE)
            } else {
                Ok(ExitCode::SUCCESS)
            }
        }

        Cmd::Diff {
            new,
            old,
            db,
            fail_on_breaking,
            format,
        } => {
            let (old_label, old_cat) = load_baseline_catalog(old, db)?;
            let new_sql = fs::read_to_string(&new)
                .map_err(|e| format!("failed to read `{}`: {e}", new.display()))?;
            let new_cat = catalog_from_sql(&new_sql)
                .map_err(|e| format!("invalid schema in `{}`: {e}", new.display()))?;

            let diffs = diff_catalogs(&old_cat, &new_cat);
            let has_breaking = diffs.iter().any(|d| d.severity == DiffSeverity::Breaking);

            match format {
                ReportFormatArg::Json => {
                    #[derive(Serialize)]
                    struct DiffJson {
                        from: String,
                        to: String,
                        has_breaking: bool,
                        changes: Vec<DiffEntryJson>,
                    }
                    let payload = DiffJson {
                        from: old_label,
                        to: new.display().to_string(),
                        has_breaking,
                        changes: diffs.iter().map(Into::into).collect(),
                    };
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?
                    );
                }
                ReportFormatArg::Text => {
                    if diffs.is_empty() {
                        println!("no schema changes ({old_label} -> {})", new.display());
                    } else {
                        for d in &diffs {
                            println!(
                                "[{}] {}: {}",
                                severity_str(d.severity).to_uppercase(),
                                d.table,
                                d.description
                            );
                        }
                    }
                }
            }

            if fail_on_breaking && has_breaking {
                Ok(ExitCode::FAILURE)
            } else {
                Ok(ExitCode::SUCCESS)
            }
        }

        Cmd::Plan {
            new,
            old,
            db,
            query_files,
            out,
        } => {
            let (old_label, old_cat) = load_baseline_catalog(old, db)?;
            let new_sql = fs::read_to_string(&new)
                .map_err(|e| format!("failed to read `{}`: {e}", new.display()))?;
            let new_cat = catalog_from_sql(&new_sql)
                .map_err(|e| format!("invalid schema in `{}`: {e}", new.display()))?;

            let diffs = diff_catalogs(&old_cat, &new_cat);
            let queries = load_queries_from_files_and_flags(&query_files, &[])?;
            let reports = check_queries(&new_cat, &queries);
            let md = render_plan_markdown(&old_label, &new.display().to_string(), &diffs, &reports);

            if let Some(out_path) = out {
                fs::write(&out_path, &md)
                    .map_err(|e| format!("failed to write `{}`: {e}", out_path.display()))?;
                eprintln!("wrote migration plan to {}", out_path.display());
            } else {
                print!("{md}");
            }
            Ok(ExitCode::SUCCESS)
        }

        Cmd::Stats {
            db,
            format,
            memory_mb,
        } => {
            let store = open_existing_store(&db, memory_mb)?;
            let stats = store.stats().map_err(|e| e.to_string())?;
            let catalog = store.catalog();
            let report = build_stats_report(&stats, &catalog);
            store.close().map_err(|e| e.to_string())?;

            match format {
                ReportFormatArg::Json => {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
                    );
                }
                ReportFormatArg::Text => {
                    println!("database:               {}", db.display());
                    println!("committed_seq:          {}", report.committed_seq);
                    println!("checkpoint_gen:         {}", report.checkpoint_gen);
                    println!("durable_checkpoint_seq: {}", report.durable_checkpoint_seq);
                    println!("entry_count:            {}", report.entry_count);
                    println!("next_page_id:           {}", report.next_page_id);
                    println!("free_pages:             {}", report.free_pages);
                    println!("pending_retire_pages:   {}", report.pending_retire_pages);
                    println!("dirty_pages:            {}", report.dirty_pages);
                    println!(
                        "sieve_cache:            {}/{} pages (hits={}, misses={}, evictions={})",
                        report.cache.entries,
                        report.cache.capacity,
                        report.cache.hits,
                        report.cache.misses,
                        report.cache.evictions
                    );
                    println!("tables ({}):", report.tables.len());
                    for t in &report.tables {
                        println!(
                            "  - {} (id={}, epoch={}, cols={}, indexes={})",
                            t.name, t.id, t.schema_epoch, t.columns, t.indexes
                        );
                    }
                }
            }
            Ok(ExitCode::SUCCESS)
        }

        Cmd::Schema {
            db,
            table,
            format,
            memory_mb,
        } => {
            let store = open_existing_store(&db, memory_mb)?;
            let catalog = store.catalog();
            store.close().map_err(|e| e.to_string())?;

            match format {
                SchemaFormatArg::Sql => {
                    if let Some(ref table_name) = table {
                        let t = catalog.table(table_name).map_err(|e| e.to_string())?;
                        print!("{}", render_table_ddl(t));
                    } else if catalog.tables.is_empty() {
                        println!("-- empty catalog");
                    } else {
                        print!("{}", render_catalog_ddl(&catalog));
                    }
                }
                SchemaFormatArg::Json => {
                    let json = catalog_to_json(&catalog, table.as_deref())?;
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&json).map_err(|e| e.to_string())?
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }

        Cmd::Checkpoint { db, memory_mb } => {
            let store = open_existing_store(&db, memory_mb)?;
            let seq = store.checkpoint().map_err(|e| e.to_string())?;
            store.close().map_err(|e| e.to_string())?;
            println!("checkpointed {} at seq {seq}", db.display());
            Ok(ExitCode::SUCCESS)
        }

        Cmd::Export {
            db,
            table,
            out,
            format,
            memory_mb,
        } => {
            let store = open_existing_store(&db, memory_mb)?;
            let out_fmt: OutputFormat = format.into();
            let count = if let Some(ref out_path) = out {
                let mut file = fs::File::create(out_path)
                    .map_err(|e| format!("failed to create `{}`: {e}", out_path.display()))?;
                let n = export_store(&store, table.as_deref(), out_fmt, &mut file)?;
                file.flush().map_err(|e| e.to_string())?;
                eprintln!("exported {n} row(s) to {}", out_path.display());
                n
            } else {
                let stdout = io::stdout();
                let mut handle = stdout.lock();
                export_store(&store, table.as_deref(), out_fmt, &mut handle)?
            };
            let _ = count;
            store.close().map_err(|e| e.to_string())?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

fn print_exec_outcome(outcome: &ExecOutcome, format: OutputFormat) -> Result<(), String> {
    match outcome {
        ExecOutcome::Ddl { .. } => Ok(()),
        ExecOutcome::Query { result, .. } => {
            if !result.columns.is_empty() {
                let formatted = format_query_result(result, format)?;
                print!("{formatted}");
                if !formatted.ends_with('\n') && !formatted.is_empty() {
                    println!();
                }
            } else if format == OutputFormat::Json {
                println!(
                    "{}",
                    serde_json::json!({ "rows_affected": result.rows_affected })
                );
            } else if format == OutputFormat::Table {
                println!("OK ({} row(s) affected)", result.rows_affected);
            }
            Ok(())
        }
    }
}

fn run_shell(
    db: &Path,
    initial_format: OutputFormat,
    memory_mb: usize,
) -> Result<ExitCode, String> {
    let store = Store::open(db, engine_options(memory_mb))
        .map_err(|e| format!("failed to open `{}`: {e}", db.display()))?;
    let interactive = io::stdin().is_terminal();
    let mut format = initial_format;
    let mut timing = false;

    if interactive {
        println!("rodeDB {} ({})", env!("CARGO_PKG_VERSION"), db.display());
        println!("Enter SQL statements terminated by `;`, or `.help` for commands.");
    }

    let stdin = io::stdin();
    let mut reader = stdin.lock();
    let mut buffer = String::new();
    let mut line = String::new();

    loop {
        if interactive {
            if buffer.is_empty() {
                print!("rodedb> ");
            } else {
                print!("   ...> ");
            }
            io::stdout().flush().map_err(|e| e.to_string())?;
        }

        line.clear();
        let n = reader.read_line(&mut line).map_err(|e| e.to_string())?;
        if n == 0 {
            if !buffer.trim().is_empty() {
                run_shell_sql(&store, &buffer, format, timing);
            }
            break;
        }

        let trimmed = line.trim();
        if buffer.is_empty() && trimmed.is_empty() {
            continue;
        }

        if buffer.is_empty() && trimmed.starts_with('.') {
            if handle_dot_command(&store, trimmed, &mut format, &mut timing) {
                break;
            }
            continue;
        }

        buffer.push_str(&line);
        if !sql_needs_more_input(&buffer) {
            run_shell_sql(&store, &buffer, format, timing);
            buffer.clear();
        }
    }

    store.close().map_err(|e| e.to_string())?;
    Ok(ExitCode::SUCCESS)
}

fn run_shell_sql(store: &Store<rodedb::FileDir>, input: &str, format: OutputFormat, timing: bool) {
    let stmts = split_sql_statements(input);
    for stmt in stmts {
        let start = Instant::now();
        match execute_statement(store, &stmt, &[]) {
            Ok(outcome) => {
                if let Err(err) = print_exec_outcome(&outcome, format) {
                    eprintln!("error: {err}");
                } else if matches!(outcome, ExecOutcome::Ddl { .. }) {
                    println!("OK");
                }
                if timing {
                    println!("time: {:.2?}", start.elapsed());
                }
            }
            Err(err) => eprintln!("error: {err}"),
        }
    }
}

/// Handles a REPL dot-command. Returns `true` if the shell should exit.
fn handle_dot_command(
    store: &Store<rodedb::FileDir>,
    line: &str,
    format: &mut OutputFormat,
    timing: &mut bool,
) -> bool {
    let parts: Vec<&str> = line.split_whitespace().collect();
    let cmd = parts.first().copied().unwrap_or("");
    match cmd {
        ".quit" | ".exit" | ".q" => true,
        ".help" => {
            println!(".help                       Show this help");
            println!(".tables                     List tables in the catalog");
            println!(".schema [TABLE]             Show SQL DDL for all tables or one table");
            println!(".stats                      Show storage engine and cache metrics");
            println!(".checkpoint                 Force a CoW superblock checkpoint");
            println!(".format <table|json|jsonl|csv>  Set output format");
            println!(".timing <on|off>            Toggle per-statement timing");
            println!(".quit / .exit               Checkpoint and exit");
            false
        }
        ".tables" => {
            let cat = store.catalog();
            if cat.tables.is_empty() {
                println!("(no tables)");
            } else {
                for t in cat.tables.values() {
                    println!(
                        "{} (epoch={}, cols={}, indexes={})",
                        t.name,
                        t.schema_epoch,
                        t.columns.len(),
                        t.indexes.len()
                    );
                }
            }
            false
        }
        ".schema" => {
            let cat = store.catalog();
            if let Some(table_name) = parts.get(1) {
                match cat.table(table_name) {
                    Ok(t) => print!("{}", render_table_ddl(t)),
                    Err(e) => eprintln!("error: {e}"),
                }
            } else if cat.tables.is_empty() {
                println!("-- empty catalog");
            } else {
                print!("{}", render_catalog_ddl(&cat));
            }
            false
        }
        ".stats" => {
            match store.stats() {
                Ok(stats) => {
                    let report = build_stats_report(&stats, &store.catalog());
                    println!(
                        "seq={} ckpt_gen={} entries={} pages={} free={} cache={}/{} (hits={}, misses={}, evictions={})",
                        report.committed_seq,
                        report.checkpoint_gen,
                        report.entry_count,
                        report.next_page_id,
                        report.free_pages,
                        report.cache.entries,
                        report.cache.capacity,
                        report.cache.hits,
                        report.cache.misses,
                        report.cache.evictions
                    );
                }
                Err(e) => eprintln!("error: {e}"),
            }
            false
        }
        ".checkpoint" => {
            match store.checkpoint() {
                Ok(seq) => println!("checkpointed at seq {seq}"),
                Err(e) => eprintln!("error: {e}"),
            }
            false
        }
        ".format" => {
            if let Some(arg) = parts.get(1) {
                match OutputFormat::parse(arg) {
                    Ok(f) => {
                        *format = f;
                        println!("format set to {}", arg.to_ascii_lowercase());
                    }
                    Err(e) => eprintln!("error: {e}"),
                }
            } else {
                println!("current format: {format:?}");
            }
            false
        }
        ".timing" => {
            match parts.get(1).map(|s| s.to_ascii_lowercase()).as_deref() {
                Some("on" | "true" | "1") => {
                    *timing = true;
                    println!("timing on");
                }
                Some("off" | "false" | "0") => {
                    *timing = false;
                    println!("timing off");
                }
                None => println!("timing is {}", if *timing { "on" } else { "off" }),
                Some(other) => eprintln!("error: expected `on` or `off`, got `{other}`"),
            }
            false
        }
        other => {
            eprintln!("error: unknown command `{other}` (try `.help`)");
            false
        }
    }
}

fn catalog_to_json(
    catalog: &Catalog,
    table_filter: Option<&str>,
) -> Result<serde_json::Value, String> {
    let tables: Vec<&rodedb::TableSchema> = match table_filter {
        Some(name) => vec![catalog.table(name).map_err(|e| e.to_string())?],
        None => catalog.tables.values().collect(),
    };

    let list: Vec<serde_json::Value> = tables
        .into_iter()
        .map(|t| {
            let cols: Vec<serde_json::Value> = t
                .columns
                .iter()
                .map(|c| {
                    serde_json::json!({
                        "name": c.name,
                        "type": column_type_sql(c.col_type),
                        "nullable": c.nullable,
                        "added_at_epoch": c.added_at_epoch,
                    })
                })
                .collect();
            let pk: Vec<serde_json::Value> = t
                .primary_key
                .iter()
                .map(|ic| {
                    serde_json::json!({
                        "column": t.columns[ic.col_idx].name,
                        "dir": sort_dir_sql(ic.dir),
                    })
                })
                .collect();
            let indexes: Vec<serde_json::Value> = t
                .indexes
                .iter()
                .map(|idx| {
                    let icols: Vec<serde_json::Value> = idx
                        .columns
                        .iter()
                        .map(|ic| {
                            serde_json::json!({
                                "column": t.columns[ic.col_idx].name,
                                "dir": sort_dir_sql(ic.dir),
                            })
                        })
                        .collect();
                    serde_json::json!({
                        "id": idx.id,
                        "name": idx.name,
                        "unique": idx.unique,
                        "kind": format!("{:?}", idx.kind),
                        "columns": icols,
                    })
                })
                .collect();
            serde_json::json!({
                "id": t.id,
                "name": t.name,
                "schema_epoch": t.schema_epoch,
                "columns": cols,
                "primary_key": pk,
                "indexes": indexes,
            })
        })
        .collect();

    Ok(serde_json::json!({ "tables": list }))
}
