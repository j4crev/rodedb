//! Zero-dependency recursive-descent SQL lexer and Pratt expression parser.
//!
//! Produces exact `line:col` error messages for offline `bebox check` diagnostics.

use crate::error::{Error, Result};
use crate::key::{ColumnType, SortDir};
use crate::schema::{IndexKind, VectorMetric};
use crate::sql::ast::*;

const MAX_SQL_PARAMS: usize = 1024;
const MAX_SQL_TOKENS: usize = 65_536;
const MAX_EXPR_DEPTH: usize = 48;

#[derive(Debug, Clone, PartialEq)]
enum TokKind {
    Ident(String),
    QuotedIdent(String),
    Number(String),
    StringLit(String),
    Param(usize),
    Question,
    LParen,
    RParen,
    Comma,
    Semicolon,
    Dot,
    Star,
    Plus,
    Minus,
    Slash,
    Percent,
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    Arrow,
    DoubleArrow,
    Concat,
    Eof,
}

#[derive(Debug, Clone)]
struct Token {
    kind: TokKind,
    line: usize,
    col: usize,
}

struct Lexer<'a> {
    bytes: &'a [u8],
    pos: usize,
    line: usize,
    col: usize,
}

impl<'a> Lexer<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            bytes: input.as_bytes(),
            pos: 0,
            line: 1,
            col: 1,
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn peek_at(&self, delta: usize) -> Option<u8> {
        self.bytes.get(self.pos + delta).copied()
    }

    fn bump(&mut self) -> Option<u8> {
        let b = self.peek()?;
        self.pos += 1;
        if b == b'\n' {
            self.line += 1;
            self.col = 1;
        } else {
            self.col += 1;
        }
        Some(b)
    }

    fn tokenize(mut self) -> Result<Vec<Token>> {
        let mut out = Vec::new();
        loop {
            self.skip_ws_and_comments();
            let line = self.line;
            let col = self.col;
            let Some(b) = self.peek() else {
                out.push(Token {
                    kind: TokKind::Eof,
                    line,
                    col,
                });
                return Ok(out);
            };

            let kind = match b {
                b'(' => {
                    self.bump();
                    TokKind::LParen
                }
                b')' => {
                    self.bump();
                    TokKind::RParen
                }
                b',' => {
                    self.bump();
                    TokKind::Comma
                }
                b';' => {
                    self.bump();
                    TokKind::Semicolon
                }
                b'.' => {
                    self.bump();
                    TokKind::Dot
                }
                b'*' => {
                    self.bump();
                    TokKind::Star
                }
                b'+' => {
                    self.bump();
                    TokKind::Plus
                }
                b'/' => {
                    self.bump();
                    TokKind::Slash
                }
                b'%' => {
                    self.bump();
                    TokKind::Percent
                }
                b'?' => {
                    self.bump();
                    TokKind::Question
                }
                b'=' => {
                    self.bump();
                    TokKind::Eq
                }
                b'-' => {
                    self.bump();
                    if self.peek() == Some(b'>') {
                        self.bump();
                        if self.peek() == Some(b'>') {
                            self.bump();
                            TokKind::DoubleArrow
                        } else {
                            TokKind::Arrow
                        }
                    } else {
                        TokKind::Minus
                    }
                }
                b'!' => {
                    self.bump();
                    if self.peek() == Some(b'=') {
                        self.bump();
                        TokKind::Neq
                    } else {
                        return Err(Error::Schema(format!(
                            "SQL syntax error at {line}:{col}: unexpected `!` (use `!=` or `NOT`)"
                        )));
                    }
                }
                b'<' => {
                    self.bump();
                    if self.peek() == Some(b'=') {
                        self.bump();
                        TokKind::Lte
                    } else if self.peek() == Some(b'>') {
                        self.bump();
                        TokKind::Neq
                    } else {
                        TokKind::Lt
                    }
                }
                b'>' => {
                    self.bump();
                    if self.peek() == Some(b'=') {
                        self.bump();
                        TokKind::Gte
                    } else {
                        TokKind::Gt
                    }
                }
                b'|' => {
                    self.bump();
                    if self.peek() == Some(b'|') {
                        self.bump();
                        TokKind::Concat
                    } else {
                        return Err(Error::Schema(format!(
                            "SQL syntax error at {line}:{col}: unexpected `|` (expected `||`)"
                        )));
                    }
                }
                b'$' => {
                    self.bump();
                    let start = self.pos;
                    while let Some(c) = self.peek()
                        && c.is_ascii_digit()
                    {
                        self.bump();
                    }
                    if self.pos == start {
                        return Err(Error::Schema(format!(
                            "SQL syntax error at {line}:{col}: expected parameter index after `$`"
                        )));
                    }
                    let num_str = std::str::from_utf8(&self.bytes[start..self.pos]).unwrap();
                    let idx: usize = num_str.parse().map_err(|_| {
                        Error::Schema(format!(
                            "SQL syntax error at {line}:{col}: invalid parameter `${num_str}`"
                        ))
                    })?;
                    if idx == 0 || idx > MAX_SQL_PARAMS {
                        return Err(Error::Schema(format!(
                            "SQL syntax error at {line}:{col}: positional parameter `${idx}` must be in 1..={MAX_SQL_PARAMS}"
                        )));
                    }
                    TokKind::Param(idx)
                }
                b'\'' => {
                    self.bump();
                    let mut raw_bytes = Vec::new();
                    loop {
                        match self.bump() {
                            Some(b'\'') => {
                                if self.peek() == Some(b'\'') {
                                    self.bump();
                                    raw_bytes.push(b'\'');
                                } else {
                                    break;
                                }
                            }
                            Some(c) => raw_bytes.push(c),
                            None => {
                                return Err(Error::Schema(format!(
                                    "SQL syntax error at {line}:{col}: unterminated string literal"
                                )));
                            }
                        }
                    }
                    let s = String::from_utf8(raw_bytes).map_err(|_| {
                        Error::Schema(format!(
                            "SQL syntax error at {line}:{col}: invalid UTF-8 in string literal"
                        ))
                    })?;
                    TokKind::StringLit(s)
                }
                b'"' => {
                    self.bump();
                    let mut raw_bytes = Vec::new();
                    loop {
                        match self.bump() {
                            Some(b'"') => {
                                if self.peek() == Some(b'"') {
                                    self.bump();
                                    raw_bytes.push(b'"');
                                } else {
                                    break;
                                }
                            }
                            Some(c) => raw_bytes.push(c),
                            None => {
                                return Err(Error::Schema(format!(
                                    "SQL syntax error at {line}:{col}: unterminated quoted identifier"
                                )));
                            }
                        }
                    }
                    let s = String::from_utf8(raw_bytes).map_err(|_| {
                        Error::Schema(format!(
                            "SQL syntax error at {line}:{col}: invalid UTF-8 in quoted identifier"
                        ))
                    })?;
                    TokKind::QuotedIdent(s)
                }
                c if c.is_ascii_digit() => {
                    let start = self.pos;
                    let mut seen_dot = false;
                    while let Some(ch) = self.peek() {
                        if ch.is_ascii_digit() {
                            self.bump();
                        } else if ch == b'.'
                            && !seen_dot
                            && self.peek_at(1).is_some_and(|n| n.is_ascii_digit())
                        {
                            seen_dot = true;
                            self.bump();
                        } else {
                            break;
                        }
                    }
                    let num = std::str::from_utf8(&self.bytes[start..self.pos])
                        .unwrap()
                        .to_string();
                    TokKind::Number(num)
                }
                c if c.is_ascii_alphabetic() || c == b'_' => {
                    let start = self.pos;
                    while let Some(ch) = self.peek()
                        && (ch.is_ascii_alphanumeric() || ch == b'_')
                    {
                        self.bump();
                    }
                    let word = std::str::from_utf8(&self.bytes[start..self.pos])
                        .unwrap()
                        .to_string();
                    TokKind::Ident(word)
                }
                other => {
                    return Err(Error::Schema(format!(
                        "SQL syntax error at {line}:{col}: unexpected character `{}`",
                        other as char
                    )));
                }
            };

            if out.len() >= MAX_SQL_TOKENS {
                return Err(Error::Schema(format!(
                    "SQL syntax error at {line}:{col}: statement exceeds maximum token count ({MAX_SQL_TOKENS})"
                )));
            }
            out.push(Token { kind, line, col });
        }
    }

    fn skip_ws_and_comments(&mut self) {
        loop {
            while let Some(c) = self.peek()
                && c.is_ascii_whitespace()
            {
                self.bump();
            }
            if self.peek() == Some(b'-') && self.peek_at(1) == Some(b'-') {
                while let Some(c) = self.bump() {
                    if c == b'\n' {
                        break;
                    }
                }
                continue;
            }
            if self.peek() == Some(b'/') && self.peek_at(1) == Some(b'*') {
                self.bump();
                self.bump();
                while let Some(c) = self.bump() {
                    if c == b'*' && self.peek() == Some(b'/') {
                        self.bump();
                        break;
                    }
                }
                continue;
            }
            break;
        }
    }
}

/// Parses one SQL statement (with optional trailing `;`).
pub fn parse_sql(sql: &str) -> Result<Statement> {
    let mut stmts = parse_sql_script(sql)?;
    if stmts.len() != 1 {
        return Err(Error::Schema(format!(
            "expected exactly 1 SQL statement, found {}",
            stmts.len()
        )));
    }
    Ok(stmts.pop().unwrap())
}

/// Parses one or more semicolon-separated SQL statements (e.g. a `schema.sql` script).
pub fn parse_sql_script(sql: &str) -> Result<Vec<Statement>> {
    let tokens = Lexer::new(sql).tokenize()?;
    let mut parser = Parser {
        tokens,
        pos: 0,
        next_qmark_param: 1,
        depth: 0,
    };
    let mut stmts = Vec::new();
    while !parser.at_eof() {
        while parser.eat(&TokKind::Semicolon) {}
        if parser.at_eof() {
            break;
        }
        stmts.push(parser.parse_statement()?);
        let _ = parser.eat(&TokKind::Semicolon);
    }
    Ok(stmts)
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    next_qmark_param: usize,
    depth: usize,
}

impl Parser {
    fn cur(&self) -> &Token {
        &self.tokens[self.pos.min(self.tokens.len() - 1)]
    }

    fn at_eof(&self) -> bool {
        self.cur().kind == TokKind::Eof
    }

    fn err(&self, msg: impl std::fmt::Display) -> Error {
        let t = self.cur();
        Error::Schema(format!("SQL syntax error at {}:{}: {msg}", t.line, t.col))
    }

    fn eat(&mut self, kind: &TokKind) -> bool {
        if &self.cur().kind == kind {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, kind: &TokKind, label: &str) -> Result<()> {
        if self.eat(kind) {
            Ok(())
        } else {
            Err(self.err(format!("expected `{label}`, found {:?}", self.cur().kind)))
        }
    }

    fn is_kw(&self, kw: &str) -> bool {
        matches!(&self.cur().kind, TokKind::Ident(s) if s.eq_ignore_ascii_case(kw))
    }

    fn is_any_ident(&self) -> bool {
        matches!(
            &self.cur().kind,
            TokKind::Ident(_) | TokKind::QuotedIdent(_)
        )
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.is_kw(kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, kw: &str) -> Result<()> {
        if self.eat_kw(kw) {
            Ok(())
        } else {
            Err(self.err(format!(
                "expected keyword `{kw}`, found {:?}",
                self.cur().kind
            )))
        }
    }

    fn parse_ident(&mut self) -> Result<String> {
        match &self.cur().kind {
            TokKind::Ident(s) | TokKind::QuotedIdent(s) => {
                let name = s.clone();
                self.pos += 1;
                Ok(name)
            }
            other => Err(self.err(format!("expected identifier, found {other:?}"))),
        }
    }

    fn parse_statement(&mut self) -> Result<Statement> {
        if self.eat_kw("EXPLAIN") {
            if self.depth >= MAX_EXPR_DEPTH {
                return Err(self.err("SQL nesting depth exceeds maximum"));
            }
            self.depth += 1;
            let inner = self.parse_statement();
            self.depth -= 1;
            return Ok(Statement::Explain(Box::new(inner?)));
        }
        if self.is_kw("CREATE") {
            return self.parse_create();
        }
        if self.is_kw("ALTER") {
            return self.parse_alter();
        }
        if self.is_kw("WITH") || self.is_kw("SELECT") {
            return Ok(Statement::Select(Box::new(self.parse_query()?)));
        }
        if self.is_kw("INSERT") {
            return Ok(Statement::Insert(self.parse_insert()?));
        }
        if self.is_kw("UPDATE") {
            return Ok(Statement::Update(self.parse_update()?));
        }
        if self.is_kw("DELETE") {
            return Ok(Statement::Delete(self.parse_delete()?));
        }
        Err(self.err(format!(
            "unexpected statement start `{:?}`",
            self.cur().kind
        )))
    }

    // --- DDL ---

    fn parse_create(&mut self) -> Result<Statement> {
        self.expect_kw("CREATE")?;
        if self.eat_kw("UNIQUE") {
            return self.parse_create_index(IndexKind::BTree { unique: true });
        }
        if self.eat_kw("FULLTEXT") {
            return self.parse_create_index(IndexKind::FullText);
        }
        if self.eat_kw("VECTOR") {
            return self.parse_create_index(IndexKind::Vector {
                dim: 0,
                metric: VectorMetric::Cosine,
            });
        }
        if self.is_kw("INDEX") {
            return self.parse_create_index(IndexKind::BTree { unique: false });
        }
        self.expect_kw("TABLE")?;
        let if_not_exists = if self.eat_kw("IF") {
            self.expect_kw("NOT")?;
            self.expect_kw("EXISTS")?;
            true
        } else {
            false
        };
        let name = self.parse_ident()?;
        self.expect(&TokKind::LParen, "(")?;

        let mut columns = Vec::new();
        let mut primary_key = Vec::new();
        loop {
            if self.eat_kw("PRIMARY") {
                self.expect_kw("KEY")?;
                self.expect(&TokKind::LParen, "(")?;
                primary_key = self.parse_index_col_list()?;
                self.expect(&TokKind::RParen, ")")?;
            } else {
                let col = self.parse_column_def()?;
                if col.primary_key {
                    primary_key.push((col.name.clone(), SortDir::Asc));
                }
                columns.push(col);
            }
            if !self.eat(&TokKind::Comma) {
                break;
            }
        }
        self.expect(&TokKind::RParen, ")")?;
        Ok(Statement::CreateTable(CreateTableStmt {
            if_not_exists,
            name,
            columns,
            primary_key,
        }))
    }

    fn parse_column_def(&mut self) -> Result<SqlColumnDef> {
        let name = self.parse_ident()?;
        let col_type = self.parse_column_type()?;
        let mut nullable = true;
        let mut primary_key = false;
        let mut unique = false;
        let mut default = None;

        loop {
            if self.eat_kw("NOT") {
                self.expect_kw("NULL")?;
                nullable = false;
            } else if self.eat_kw("NULL") {
                nullable = true;
            } else if self.eat_kw("PRIMARY") {
                self.expect_kw("KEY")?;
                primary_key = true;
                nullable = false;
            } else if self.eat_kw("UNIQUE") {
                unique = true;
            } else if self.eat_kw("DEFAULT") {
                default = Some(self.parse_expr()?);
            } else {
                break;
            }
        }

        Ok(SqlColumnDef {
            name,
            col_type,
            nullable,
            primary_key,
            unique,
            default,
        })
    }

    fn parse_column_type(&mut self) -> Result<ColumnType> {
        let ty = self.parse_ident()?;
        match ty.to_ascii_uppercase().as_str() {
            "BOOL" | "BOOLEAN" => Ok(ColumnType::Bool),
            "INT" | "INTEGER" | "BIGINT" | "I64" => Ok(ColumnType::Int),
            "UINT" | "UBIGINT" | "U64" => Ok(ColumnType::UInt),
            "FLOAT" | "DOUBLE" | "REAL" | "F64" => Ok(ColumnType::Float),
            "TIMESTAMP" | "DATETIME" => Ok(ColumnType::Timestamp),
            "TEXT" | "VARCHAR" | "STRING" => {
                // Allow optional `VARCHAR(255)` length annotation.
                if self.eat(&TokKind::LParen) {
                    let _ = self.parse_expr()?;
                    self.expect(&TokKind::RParen, ")")?;
                }
                Ok(ColumnType::Text)
            }
            "BYTES" | "BLOB" | "BYTEA" => Ok(ColumnType::Bytes),
            "JSON" | "JSONB" => Ok(ColumnType::Json),
            other => Err(self.err(format!("unsupported column type `{other}`"))),
        }
    }

    fn parse_alter(&mut self) -> Result<Statement> {
        self.expect_kw("ALTER")?;
        self.expect_kw("TABLE")?;
        let table = self.parse_ident()?;
        self.expect_kw("ADD")?;
        let _ = self.eat_kw("COLUMN");
        let column = self.parse_column_def()?;
        Ok(Statement::AlterTableAddColumn(AlterTableAddColumnStmt {
            table,
            column,
        }))
    }

    fn parse_create_index(&mut self, mut kind: IndexKind) -> Result<Statement> {
        self.expect_kw("INDEX")?;
        let if_not_exists = if self.eat_kw("IF") {
            self.expect_kw("NOT")?;
            self.expect_kw("EXISTS")?;
            true
        } else {
            false
        };
        let name = self.parse_ident()?;
        self.expect_kw("ON")?;
        let table = self.parse_ident()?;
        self.expect(&TokKind::LParen, "(")?;
        let columns = self.parse_index_col_list()?;
        self.expect(&TokKind::RParen, ")")?;

        // Optional vector index modifiers: `DIMENSIONS <n>` and/or `METRIC COSINE|L2|DOT`.
        if let IndexKind::Vector {
            ref mut dim,
            ref mut metric,
        } = kind
        {
            loop {
                if self.eat_kw("DIMENSIONS") || self.eat_kw("DIM") {
                    match &self.cur().kind {
                        TokKind::Number(n) => {
                            *dim = n
                                .parse::<u16>()
                                .map_err(|_| self.err("invalid vector DIMENSIONS"))?;
                            self.pos += 1;
                        }
                        _ => return Err(self.err("expected integer after DIMENSIONS")),
                    }
                } else if self.eat_kw("METRIC") {
                    let m = self.parse_ident()?;
                    *metric = match m.to_ascii_uppercase().as_str() {
                        "COSINE" => VectorMetric::Cosine,
                        "L2" | "EUCLIDEAN" => VectorMetric::L2,
                        "DOT" | "INNER_PRODUCT" => VectorMetric::Dot,
                        other => return Err(self.err(format!("unknown vector metric `{other}`"))),
                    };
                } else {
                    break;
                }
            }
        }

        let unique = matches!(kind, IndexKind::BTree { unique: true });
        Ok(Statement::CreateIndex(CreateIndexStmt {
            unique,
            kind,
            if_not_exists,
            name,
            table,
            columns,
        }))
    }

    fn parse_index_col_list(&mut self) -> Result<Vec<(String, SortDir)>> {
        let mut cols = Vec::new();
        loop {
            let cname = self.parse_ident()?;
            let dir = if self.eat_kw("DESC") {
                SortDir::Desc
            } else {
                let _ = self.eat_kw("ASC");
                SortDir::Asc
            };
            cols.push((cname, dir));
            if !self.eat(&TokKind::Comma) {
                break;
            }
        }
        Ok(cols)
    }

    // --- Queries ---

    fn parse_query(&mut self) -> Result<QueryStmt> {
        let mut ctes = Vec::new();
        if self.eat_kw("WITH") {
            loop {
                let name = self.parse_ident()?;
                self.expect_kw("AS")?;
                self.expect(&TokKind::LParen, "(")?;
                let query = self.parse_select()?;
                self.expect(&TokKind::RParen, ")")?;
                ctes.push(CteDef { name, query });
                if !self.eat(&TokKind::Comma) {
                    break;
                }
            }
        }
        let body = self.parse_select()?;
        Ok(QueryStmt { ctes, body })
    }

    fn parse_select(&mut self) -> Result<SelectStmt> {
        self.expect_kw("SELECT")?;
        let distinct = self.eat_kw("DISTINCT");
        let projection = self.parse_select_items()?;

        let from = if self.eat_kw("FROM") {
            Some(self.parse_table_ref()?)
        } else {
            None
        };

        let mut joins = Vec::new();
        loop {
            let kind = if self.eat_kw("INNER") {
                self.expect_kw("JOIN")?;
                JoinKind::Inner
            } else if self.eat_kw("LEFT") {
                let _ = self.eat_kw("OUTER");
                self.expect_kw("JOIN")?;
                JoinKind::Left
            } else if self.eat_kw("JOIN") {
                JoinKind::Inner
            } else {
                break;
            };
            let table = self.parse_table_ref()?;
            self.expect_kw("ON")?;
            let on = self.parse_expr()?;
            joins.push(JoinClause { kind, table, on });
        }

        let selection = if self.eat_kw("WHERE") {
            Some(self.parse_expr()?)
        } else {
            None
        };

        let mut group_by = Vec::new();
        if self.eat_kw("GROUP") {
            self.expect_kw("BY")?;
            loop {
                group_by.push(self.parse_expr()?);
                if !self.eat(&TokKind::Comma) {
                    break;
                }
            }
        }

        let having = if self.eat_kw("HAVING") {
            Some(self.parse_expr()?)
        } else {
            None
        };

        let mut order_by = Vec::new();
        if self.eat_kw("ORDER") {
            self.expect_kw("BY")?;
            loop {
                let expr = self.parse_expr()?;
                let dir = if self.eat_kw("DESC") {
                    SortDir::Desc
                } else {
                    let _ = self.eat_kw("ASC");
                    SortDir::Asc
                };
                order_by.push(OrderByExpr { expr, dir });
                if !self.eat(&TokKind::Comma) {
                    break;
                }
            }
        }

        let limit = if self.eat_kw("LIMIT") {
            Some(self.parse_expr()?)
        } else {
            None
        };

        let offset = if self.eat_kw("OFFSET") {
            Some(self.parse_expr()?)
        } else {
            None
        };

        Ok(SelectStmt {
            distinct,
            projection,
            from,
            joins,
            selection,
            group_by,
            having,
            order_by,
            limit,
            offset,
        })
    }

    fn parse_select_items(&mut self) -> Result<Vec<SelectItem>> {
        let mut items = Vec::new();
        loop {
            if self.eat(&TokKind::Star) {
                items.push(SelectItem::Wildcard);
            } else if self.is_any_ident()
                && self.tokens.get(self.pos + 1).map(|t| &t.kind) == Some(&TokKind::Dot)
                && self.tokens.get(self.pos + 2).map(|t| &t.kind) == Some(&TokKind::Star)
            {
                let tbl = self.parse_ident()?;
                self.pos += 2; // consume `.` and `*`
                items.push(SelectItem::QualifiedWildcard(tbl));
            } else {
                let expr = self.parse_expr()?;
                let alias =
                    if self.eat_kw("AS") || (self.is_any_ident() && !self.is_clause_keyword()) {
                        Some(self.parse_ident()?)
                    } else {
                        None
                    };
                items.push(SelectItem::Expr { expr, alias });
            }
            if !self.eat(&TokKind::Comma) {
                break;
            }
        }
        Ok(items)
    }

    fn parse_table_ref(&mut self) -> Result<TableRef> {
        let name = self.parse_ident()?;
        let alias = if self.eat_kw("AS") || (self.is_any_ident() && !self.is_clause_keyword()) {
            Some(self.parse_ident()?)
        } else {
            None
        };
        Ok(TableRef { name, alias })
    }

    fn is_clause_keyword(&self) -> bool {
        const CLAUSES: &[&str] = &[
            "FROM",
            "WHERE",
            "JOIN",
            "INNER",
            "LEFT",
            "RIGHT",
            "OUTER",
            "ON",
            "GROUP",
            "HAVING",
            "ORDER",
            "LIMIT",
            "OFFSET",
            "SET",
            "VALUES",
            "INTO",
            "RETURNING",
            "CONFLICT",
            "DO",
            "AND",
            "OR",
            "END",
            "ELSE",
            "WHEN",
            "THEN",
        ];
        matches!(&self.cur().kind, TokKind::Ident(s) if CLAUSES.iter().any(|k| s.eq_ignore_ascii_case(k)))
    }

    // --- DML ---

    fn parse_insert(&mut self) -> Result<InsertStmt> {
        self.expect_kw("INSERT")?;
        self.expect_kw("INTO")?;
        let table = self.parse_ident()?;

        let mut columns = Vec::new();
        if self.eat(&TokKind::LParen) {
            loop {
                columns.push(self.parse_ident()?);
                if !self.eat(&TokKind::Comma) {
                    break;
                }
            }
            self.expect(&TokKind::RParen, ")")?;
        }

        self.expect_kw("VALUES")?;
        let mut values = Vec::new();
        loop {
            self.expect(&TokKind::LParen, "(")?;
            let mut row = Vec::new();
            loop {
                row.push(self.parse_expr()?);
                if !self.eat(&TokKind::Comma) {
                    break;
                }
            }
            self.expect(&TokKind::RParen, ")")?;
            values.push(row);
            if !self.eat(&TokKind::Comma) {
                break;
            }
        }

        let on_conflict = if self.eat_kw("ON") {
            self.expect_kw("CONFLICT")?;
            let mut target_cols = Vec::new();
            if self.eat(&TokKind::LParen) {
                loop {
                    target_cols.push(self.parse_ident()?);
                    if !self.eat(&TokKind::Comma) {
                        break;
                    }
                }
                self.expect(&TokKind::RParen, ")")?;
            }
            self.expect_kw("DO")?;
            let action = if self.eat_kw("NOTHING") {
                OnConflictAction::DoNothing
            } else {
                self.expect_kw("UPDATE")?;
                self.expect_kw("SET")?;
                let assignments = self.parse_assignments()?;
                OnConflictAction::DoUpdate(assignments)
            };
            Some(OnConflictClause {
                target_cols,
                action,
            })
        } else {
            None
        };

        let returning = if self.eat_kw("RETURNING") {
            self.parse_select_items()?
        } else {
            Vec::new()
        };

        Ok(InsertStmt {
            table,
            columns,
            values,
            on_conflict,
            returning,
        })
    }

    fn parse_update(&mut self) -> Result<UpdateStmt> {
        self.expect_kw("UPDATE")?;
        let table = self.parse_ident()?;
        self.expect_kw("SET")?;
        let assignments = self.parse_assignments()?;
        let selection = if self.eat_kw("WHERE") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let returning = if self.eat_kw("RETURNING") {
            self.parse_select_items()?
        } else {
            Vec::new()
        };
        Ok(UpdateStmt {
            table,
            assignments,
            selection,
            returning,
        })
    }

    fn parse_delete(&mut self) -> Result<DeleteStmt> {
        self.expect_kw("DELETE")?;
        self.expect_kw("FROM")?;
        let table = self.parse_ident()?;
        let selection = if self.eat_kw("WHERE") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        let returning = if self.eat_kw("RETURNING") {
            self.parse_select_items()?
        } else {
            Vec::new()
        };
        Ok(DeleteStmt {
            table,
            selection,
            returning,
        })
    }

    fn parse_assignments(&mut self) -> Result<Vec<(String, Expr)>> {
        let mut out = Vec::new();
        loop {
            let col = self.parse_ident()?;
            self.expect(&TokKind::Eq, "=")?;
            let expr = self.parse_expr()?;
            out.push((col, expr));
            if !self.eat(&TokKind::Comma) {
                break;
            }
        }
        Ok(out)
    }

    // --- Pratt Expression Parser ---

    fn parse_expr(&mut self) -> Result<Expr> {
        if self.depth >= MAX_EXPR_DEPTH {
            return Err(self.err("SQL expression nesting depth exceeds maximum"));
        }
        self.depth += 1;
        let res = self.parse_or();
        self.depth -= 1;
        res
    }

    fn parse_or(&mut self) -> Result<Expr> {
        let mut lhs = self.parse_and()?;
        let mut chain = 0usize;
        while self.eat_kw("OR") {
            chain += 1;
            if self.depth + chain > MAX_EXPR_DEPTH {
                return Err(self.err("SQL OR chain exceeds maximum depth"));
            }
            let rhs = self.parse_and()?;
            lhs = Expr::Binary {
                left: Box::new(lhs),
                op: BinaryOp::Or,
                right: Box::new(rhs),
            };
        }
        Ok(lhs)
    }

    fn parse_and(&mut self) -> Result<Expr> {
        let mut lhs = self.parse_not()?;
        let mut chain = 0usize;
        while self.eat_kw("AND") {
            chain += 1;
            if self.depth + chain > MAX_EXPR_DEPTH {
                return Err(self.err("SQL AND chain exceeds maximum depth"));
            }
            let rhs = self.parse_not()?;
            lhs = Expr::Binary {
                left: Box::new(lhs),
                op: BinaryOp::And,
                right: Box::new(rhs),
            };
        }
        Ok(lhs)
    }

    fn parse_not(&mut self) -> Result<Expr> {
        if self.eat_kw("NOT") {
            if self.depth >= MAX_EXPR_DEPTH {
                return Err(self.err("SQL NOT nesting depth exceeds maximum"));
            }
            self.depth += 1;
            let inner = self.parse_not();
            self.depth -= 1;
            return Ok(Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(inner?),
            });
        }
        self.parse_comparison()
    }

    fn parse_comparison(&mut self) -> Result<Expr> {
        let mut lhs = self.parse_additive()?;

        loop {
            if self.eat_kw("IS") {
                let negated = self.eat_kw("NOT");
                self.expect_kw("NULL")?;
                lhs = Expr::IsNull {
                    expr: Box::new(lhs),
                    negated,
                };
                continue;
            }

            let negated = self.eat_kw("NOT");
            if self.eat_kw("IN") {
                self.expect(&TokKind::LParen, "(")?;
                let mut list = Vec::new();
                if !self.eat(&TokKind::RParen) {
                    loop {
                        list.push(self.parse_expr()?);
                        if !self.eat(&TokKind::Comma) {
                            break;
                        }
                    }
                    self.expect(&TokKind::RParen, ")")?;
                }
                lhs = Expr::InList {
                    expr: Box::new(lhs),
                    list,
                    negated,
                };
                continue;
            }
            if self.eat_kw("BETWEEN") {
                let low = self.parse_additive()?;
                self.expect_kw("AND")?;
                let high = self.parse_additive()?;
                lhs = Expr::Between {
                    expr: Box::new(lhs),
                    low: Box::new(low),
                    high: Box::new(high),
                    negated,
                };
                continue;
            }
            if self.eat_kw("LIKE") {
                let pattern = self.parse_additive()?;
                lhs = Expr::Like {
                    expr: Box::new(lhs),
                    pattern: Box::new(pattern),
                    negated,
                    case_insensitive: false,
                };
                continue;
            }
            if self.eat_kw("ILIKE") {
                let pattern = self.parse_additive()?;
                lhs = Expr::Like {
                    expr: Box::new(lhs),
                    pattern: Box::new(pattern),
                    negated,
                    case_insensitive: true,
                };
                continue;
            }
            if !negated && self.eat_kw("MATCH") {
                let query = self.parse_additive()?;
                lhs = Expr::Binary {
                    left: Box::new(lhs),
                    op: BinaryOp::Match,
                    right: Box::new(query),
                };
                continue;
            }
            if !negated && self.eat_kw("NEAR") {
                let target = self.parse_additive()?;
                lhs = Expr::Binary {
                    left: Box::new(lhs),
                    op: BinaryOp::Near,
                    right: Box::new(target),
                };
                continue;
            }
            if negated {
                return Err(self.err("expected IN, BETWEEN, LIKE, or ILIKE after NOT"));
            }

            let op = match self.cur().kind {
                TokKind::Eq => Some(BinaryOp::Eq),
                TokKind::Neq => Some(BinaryOp::Neq),
                TokKind::Lt => Some(BinaryOp::Lt),
                TokKind::Lte => Some(BinaryOp::Lte),
                TokKind::Gt => Some(BinaryOp::Gt),
                TokKind::Gte => Some(BinaryOp::Gte),
                _ => None,
            };
            if let Some(op) = op {
                self.pos += 1;
                let rhs = self.parse_additive()?;
                lhs = Expr::Binary {
                    left: Box::new(lhs),
                    op,
                    right: Box::new(rhs),
                };
            } else {
                break;
            }
        }
        Ok(lhs)
    }

    fn parse_additive(&mut self) -> Result<Expr> {
        let mut lhs = self.parse_multiplicative()?;
        let mut chain = 0usize;
        loop {
            let op = match self.cur().kind {
                TokKind::Plus => Some(BinaryOp::Add),
                TokKind::Minus => Some(BinaryOp::Sub),
                TokKind::Concat => Some(BinaryOp::Concat),
                _ => None,
            };
            if let Some(op) = op {
                chain += 1;
                if self.depth + chain > MAX_EXPR_DEPTH {
                    return Err(self.err("SQL expression operator chain exceeds maximum depth"));
                }
                self.pos += 1;
                let rhs = self.parse_multiplicative()?;
                lhs = Expr::Binary {
                    left: Box::new(lhs),
                    op,
                    right: Box::new(rhs),
                };
            } else {
                break;
            }
        }
        Ok(lhs)
    }

    fn parse_multiplicative(&mut self) -> Result<Expr> {
        let mut lhs = self.parse_json_access()?;
        let mut chain = 0usize;
        loop {
            let op = match self.cur().kind {
                TokKind::Star => Some(BinaryOp::Mul),
                TokKind::Slash => Some(BinaryOp::Div),
                TokKind::Percent => Some(BinaryOp::Mod),
                _ => None,
            };
            if let Some(op) = op {
                chain += 1;
                if self.depth + chain > MAX_EXPR_DEPTH {
                    return Err(self.err("SQL expression operator chain exceeds maximum depth"));
                }
                self.pos += 1;
                let rhs = self.parse_json_access()?;
                lhs = Expr::Binary {
                    left: Box::new(lhs),
                    op,
                    right: Box::new(rhs),
                };
            } else {
                break;
            }
        }
        Ok(lhs)
    }

    fn parse_json_access(&mut self) -> Result<Expr> {
        let mut lhs = self.parse_unary()?;
        let mut chain = 0usize;
        loop {
            let op = match self.cur().kind {
                TokKind::Arrow => Some(BinaryOp::JsonGet),
                TokKind::DoubleArrow => Some(BinaryOp::JsonGetText),
                _ => None,
            };
            if let Some(op) = op {
                chain += 1;
                if self.depth + chain > MAX_EXPR_DEPTH {
                    return Err(self.err("SQL JSON path chain exceeds maximum depth"));
                }
                self.pos += 1;
                let rhs = self.parse_unary()?;
                lhs = Expr::Binary {
                    left: Box::new(lhs),
                    op,
                    right: Box::new(rhs),
                };
            } else {
                break;
            }
        }
        Ok(lhs)
    }

    fn parse_unary(&mut self) -> Result<Expr> {
        if self.eat(&TokKind::Minus) {
            if self.depth >= MAX_EXPR_DEPTH {
                return Err(self.err("SQL unary nesting depth exceeds maximum"));
            }
            self.depth += 1;
            let inner = self.parse_unary();
            self.depth -= 1;
            return Ok(Expr::Unary {
                op: UnaryOp::Neg,
                expr: Box::new(inner?),
            });
        }
        let _ = self.eat(&TokKind::Plus);
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<Expr> {
        if self.eat(&TokKind::LParen) {
            let inner = self.parse_expr()?;
            self.expect(&TokKind::RParen, ")")?;
            return Ok(inner);
        }
        if self.eat_kw("NULL") {
            return Ok(Expr::Literal(Literal::Null));
        }
        if self.eat_kw("TRUE") {
            return Ok(Expr::Literal(Literal::Bool(true)));
        }
        if self.eat_kw("FALSE") {
            return Ok(Expr::Literal(Literal::Bool(false)));
        }
        if self.eat_kw("CASE") {
            let mut when_then = Vec::new();
            while self.eat_kw("WHEN") {
                let cond = self.parse_expr()?;
                self.expect_kw("THEN")?;
                let res = self.parse_expr()?;
                when_then.push((cond, res));
            }
            let else_expr = if self.eat_kw("ELSE") {
                Some(Box::new(self.parse_expr()?))
            } else {
                None
            };
            self.expect_kw("END")?;
            return Ok(Expr::Case {
                when_then,
                else_expr,
            });
        }

        match self.cur().kind.clone() {
            TokKind::Number(s) => {
                self.pos += 1;
                if s.contains('.') {
                    let f: f64 = s.parse().map_err(|_| self.err("invalid float literal"))?;
                    Ok(Expr::Literal(Literal::Float(f)))
                } else {
                    let i: i64 = s.parse().map_err(|_| self.err("invalid integer literal"))?;
                    Ok(Expr::Literal(Literal::Int(i)))
                }
            }
            TokKind::StringLit(s) => {
                self.pos += 1;
                Ok(Expr::Literal(Literal::String(s)))
            }
            TokKind::Param(idx) => {
                self.pos += 1;
                Ok(Expr::Param(idx))
            }
            TokKind::Question => {
                self.pos += 1;
                let idx = self.next_qmark_param;
                if idx > MAX_SQL_PARAMS {
                    return Err(self.err(format!(
                        "SQL query exceeds maximum positional parameters ({MAX_SQL_PARAMS})"
                    )));
                }
                self.next_qmark_param += 1;
                Ok(Expr::Param(idx))
            }
            TokKind::QuotedIdent(name) => {
                self.pos += 1;
                if self.eat(&TokKind::Dot) {
                    let col = self.parse_ident()?;
                    Ok(Expr::Column {
                        table: Some(name),
                        name: col,
                    })
                } else {
                    Ok(Expr::Column { table: None, name })
                }
            }
            TokKind::Ident(name) => {
                self.pos += 1;
                if self.eat(&TokKind::LParen) {
                    let mut star = false;
                    let mut distinct = false;
                    let mut args = Vec::new();
                    if self.eat(&TokKind::Star) {
                        star = true;
                        self.expect(&TokKind::RParen, ")")?;
                    } else if !self.eat(&TokKind::RParen) {
                        distinct = self.eat_kw("DISTINCT");
                        loop {
                            args.push(self.parse_expr()?);
                            if !self.eat(&TokKind::Comma) {
                                break;
                            }
                        }
                        self.expect(&TokKind::RParen, ")")?;
                    }
                    Ok(Expr::Function {
                        name: name.to_ascii_uppercase(),
                        args,
                        star,
                        distinct,
                    })
                } else if self.eat(&TokKind::Dot) {
                    let col = self.parse_ident()?;
                    Ok(Expr::Column {
                        table: Some(name),
                        name: col,
                    })
                } else {
                    Ok(Expr::Column { table: None, name })
                }
            }
            other => Err(self.err(format!("unexpected token `{other:?}` in expression"))),
        }
    }
}
