//! Strict SQL compiler, offline static binder & `plan --diff` analyzer,
//! index-aware planner, and SSI physical executor.

pub mod ast;
pub mod exec;
pub mod parser;
pub mod planner;

pub use ast::{JoinKind, Statement};
pub use exec::{QueryResult, execute_prepared};
pub use parser::{parse_sql, parse_sql_script};
pub use planner::{
    BoundColumn, DiffSeverity, JoinStrategy, PlanWarning, PreparedQuery, QueryCodegenSpec,
    ScanPlan, SchemaDiffEntry, SelectPlan, catalog_from_sql, diff_catalogs, prepare_query,
    prepare_statement,
};
