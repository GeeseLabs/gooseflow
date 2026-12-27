// Copyright 2026 GooseFlow Developers
//
// Licensed under the Elastic License 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Recursive-descent SQL lexer, `SELECT` AST parser, IVM operator classifier,
//! and span-accurate SQL rewriter for GooseFlow Flow Table models.

use std::collections::BTreeMap;

use crate::error::FlockError;
use crate::error::Result;
use crate::error::bail;
use crate::error::ensure;
use crate::sql_model::IvmCapability;
use crate::sql_model::QueryKind;
use crate::sql_model::SourceReference;

/// Byte range `[start, end)` inside the original SQL string.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    pub start: usize,
    pub end: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum TokenKind {
    Word(String),
    QuotedIdent(String),
    StringLit(String),
    Number(String),
    Symbol(String),
}

#[derive(Clone, Debug)]
struct Token {
    kind: TokenKind,
    span: Span,
}

impl Token {
    fn is_kw(&self, kw: &str) -> bool {
        matches!(&self.kind, TokenKind::Word(w) if w.eq_ignore_ascii_case(kw))
    }

    fn is_sym(&self, sym: &str) -> bool {
        matches!(&self.kind, TokenKind::Symbol(s) if s == sym)
    }

    fn as_ident_text(&self) -> Option<&str> {
        match &self.kind {
            TokenKind::Word(w) | TokenKind::QuotedIdent(w) => Some(w.as_str()),
            _ => None,
        }
    }
}

/// Tokenizes a SQL string, stripping whitespace and `--` / `/* ... */` comments
/// while preserving exact byte spans and rejecting unterminated literals/comments.
fn lex_sql(sql: &str) -> Result<Vec<Token>> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Single-line comment `-- ...`
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment `/* ... */` (supports nesting)
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            let start = i;
            let mut depth = 1usize;
            i += 2;
            while i < bytes.len() && depth > 0 {
                if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    let ch = sql[i..].chars().next().unwrap();
                    i += ch.len_utf8();
                }
            }
            ensure!(
                depth == 0,
                FlockError::new(format!(
                    "unterminated block comment starting at byte {start}"
                ))
            );
            continue;
        }
        // Single-quoted string literal
        if b == b'\'' {
            let start = i;
            i += 1;
            let mut val = String::new();
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'\'' {
                        val.push('\'');
                        i += 1;
                        continue;
                    }
                    closed = true;
                    break;
                }
                let ch = sql[i..].chars().next().unwrap();
                val.push(ch);
                i += ch.len_utf8();
            }
            ensure!(
                closed,
                FlockError::new(format!(
                    "unterminated string literal starting at byte {start}"
                ))
            );
            tokens.push(Token {
                kind: TokenKind::StringLit(val),
                span: Span { start, end: i },
            });
            continue;
        }
        // Double-quoted or backtick-quoted identifier
        if b == b'"' || b == b'`' {
            let quote = b;
            let start = i;
            i += 1;
            let mut val = String::new();
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == quote {
                    i += 1;
                    if i < bytes.len() && bytes[i] == quote {
                        val.push(quote as char);
                        i += 1;
                        continue;
                    }
                    closed = true;
                    break;
                }
                let ch = sql[i..].chars().next().unwrap();
                val.push(ch);
                i += ch.len_utf8();
            }
            ensure!(
                closed,
                FlockError::new(format!(
                    "unterminated quoted identifier starting at byte {start}"
                ))
            );
            ensure!(
                !val.is_empty(),
                FlockError::new("empty quoted identifier in SQL")
            );
            tokens.push(Token {
                kind: TokenKind::QuotedIdent(val),
                span: Span { start, end: i },
            });
            continue;
        }
        // Numeric literal
        if b.is_ascii_digit() || (b == b'.' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit())
        {
            let start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b'.' {
                i += 1;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
            }
            if i < bytes.len() && matches!(bytes[i], b'e' | b'E') {
                i += 1;
                if i < bytes.len() && matches!(bytes[i], b'+' | b'-') {
                    i += 1;
                }
                let exp_start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                ensure!(
                    i > exp_start,
                    FlockError::new(format!("invalid numeric exponent at byte {start}"))
                );
            }
            tokens.push(Token {
                kind: TokenKind::Number(sql[start..i].to_owned()),
                span: Span { start, end: i },
            });
            continue;
        }
        // Unquoted word / identifier
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
            {
                i += 1;
            }
            tokens.push(Token {
                kind: TokenKind::Word(sql[start..i].to_owned()),
                span: Span { start, end: i },
            });
            continue;
        }
        // Multi-character operators
        let start = i;
        let rest = &sql[i..];
        let multi = [
            "<=>", "->>", "#>>", "!~*", "~*", "<>", "!=", "<=", ">=", "||", "::", "=>", ":=", "->",
            "#>", "!~", "<<", ">>",
        ]
        .into_iter()
        .find(|op| rest.starts_with(op));
        if let Some(op) = multi {
            i += op.len();
            tokens.push(Token {
                kind: TokenKind::Symbol(op.to_owned()),
                span: Span { start, end: i },
            });
            continue;
        }
        // Single-character symbol
        let ch = rest.chars().next().unwrap();
        if matches!(
            ch,
            '(' | ')'
                | ','
                | '.'
                | ';'
                | '+'
                | '-'
                | '*'
                | '/'
                | '%'
                | '='
                | '<'
                | '>'
                | '!'
                | '~'
                | '&'
                | '|'
                | '^'
                | ':'
                | '?'
                | '['
                | ']'
        ) {
            i += ch.len_utf8();
            tokens.push(Token {
                kind: TokenKind::Symbol(ch.to_string()),
                span: Span { start, end: i },
            });
            continue;
        }
        bail!(FlockError::new(format!(
            "unexpected character `{ch}` in SQL at byte {start}"
        )));
    }

    Ok(tokens)
}

/// Canonical deterministic fingerprint of a SQL string (insensitive to
/// comments, trailing semicolons, and whitespace; sensitive to identifiers,
/// operators, keywords, and literals).
pub fn normalize_sql_tokens(sql: &str) -> Result<String> {
    let tokens = lex_sql(sql)?;
    let mut out = String::new();
    for (idx, tok) in tokens.iter().enumerate() {
        if idx > 0 {
            out.push(' ');
        }
        match &tok.kind {
            TokenKind::Word(w) => out.push_str(&w.to_ascii_uppercase()),
            TokenKind::QuotedIdent(q) => {
                out.push('"');
                out.push_str(&q.replace('"', "\"\""));
                out.push('"');
            }
            TokenKind::StringLit(s) => {
                out.push('\'');
                out.push_str(&s.replace('\'', "''"));
                out.push('\'');
            }
            TokenKind::Number(n) | TokenKind::Symbol(n) => out.push_str(n),
        }
    }
    Ok(out)
}

/// Deterministic 64-bit FNV-1a hash formatted as 16 lowercase hex characters.
pub fn fnv1a_hex64(parts: &[&str]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for part in parts {
        for &b in part.as_bytes() {
            hash ^= u64::from(b);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        // Field delimiter so ["ab", "c"] != ["a", "bc"]
        hash ^= 0xff;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{hash:016x}")
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Query {
    pub has_with: bool,
    pub ctes: Vec<Cte>,
    pub body: SetExpr,
    pub order_by: Vec<Expr>,
    pub order_by_span: Option<Span>,
    pub has_limit_or_offset: bool,
    /// `true` when this query (including nested subqueries and CTEs) reads any relation with an
    /// explicit `AT (...)` time-travel clause.
    pub references_time_travel: bool,
    /// Exact byte span of the parsed query tokens (excluding trailing `;` and comments).
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cte {
    pub name: String,
    pub query: Query,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetOpKind {
    Union,
    Intersect,
    Except,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopeGroupItem {
    pub expr: Expr,
    pub expr_span: Span,
    pub alias: Option<String>,
    pub raw_span: Span,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScopeClause {
    Where {
        expr: Expr,
        span: Span,
    },
    Select {
        distinct: bool,
        distinct_on: Vec<Expr>,
        select_list_start: usize,
        select_list_end: usize,
        items: Vec<SelectItem>,
        span: Span,
    },
    Join {
        join: JoinClause,
        span: Span,
    },
    Aggregate {
        group_by: Vec<ScopeGroupItem>,
        group_by_has_modifiers: bool,
        within_group: Vec<Expr>,
        items: Vec<SelectItem>,
        span: Span,
    },
    Window {
        partition_by: Vec<Expr>,
        within_group: Vec<Expr>,
        items: Vec<SelectItem>,
        subqueries: Vec<Query>,
        span: Span,
    },
    Distinct {
        span: Span,
    },
    DistinctOn {
        keys: Vec<Expr>,
        by: Vec<Expr>,
        span: Span,
    },
    OrderBy {
        exprs: Vec<Expr>,
        span: Span,
    },
    Limit {
        span: Span,
    },
    Sample {
        span: Span,
    },
    Having {
        expr: Expr,
        span: Span,
    },
    Qualify {
        expr: Expr,
        span: Span,
    },
    Summarize {
        span: Span,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopePipeline {
    pub from: Vec<TableWithJoins>,
    pub from_span: Span,
    pub clauses: Vec<ScopeClause>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SetExpr {
    Select(Box<SelectCore>),
    ScopePipeline(Box<ScopePipeline>),
    SetOperation {
        op: SetOpKind,
        all: bool,
        left: Box<SetExpr>,
        right: Box<SetExpr>,
    },
    Query(Box<Query>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectCore {
    pub distinct: bool,
    pub distinct_on: Vec<Expr>,
    pub select_list_start: usize,
    pub select_list_end: usize,
    pub items: Vec<SelectItem>,
    pub from: Vec<TableWithJoins>,
    pub where_clause: Option<(Expr, Span)>,
    pub group_by: Vec<(Expr, Span)>,
    pub group_by_has_modifiers: bool,
    pub having: Option<Expr>,
    pub has_window_clause: bool,
    pub window_subqueries: Vec<Query>,
    pub has_qualify_clause: bool,
    pub qualify: Option<Expr>,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SelectItem {
    Wildcard,
    QualifiedWildcard {
        qualifier: String,
    },
    Expr {
        expr: Expr,
        expr_span: Span,
        alias: Option<String>,
        raw_span: Span,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableWithJoins {
    pub relation: TableFactor,
    pub joins: Vec<JoinClause>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableFactor {
    Table {
        name: String,
        name_span: Span,
        alias: Option<String>,
        alias_span: Option<Span>,
        full_span: Span,
        has_time_travel: bool,
    },
    Subquery {
        query: Box<Query>,
        alias: Option<String>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    LeftOuter,
    RightOuter,
    FullOuter,
    Cross,
    Natural,
    Semi,
    Anti,
    Asof,
    Comma,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinClause {
    pub join_type: JoinType,
    pub relation: TableFactor,
    pub on_expr: Option<Expr>,
    pub using_cols: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BinaryOp {
    Or,
    And,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Concat,
    Like,
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FuncArg {
    Wildcard,
    Expr(Expr),
}

/// Internal Z-set delta multiplicity column name used by GooseFlow's IVM
/// planner and publication queries. Chosen with a double-underscore prefix so
/// user tables and queries with ordinary `_weight` columns never collide.
pub const INTERNAL_WEIGHT_COL: &str = "__gf_zset_weight";

/// Formats a single SQL identifier (column name or alias), double-quoting and
/// escaping embedded quotes whenever the identifier is a reserved SQL keyword,
/// contains spaces/punctuation, or has mixed/uppercase characters.
pub fn quote_sql_ident(ident: &str) -> String {
    if is_safe_unquoted_sql_ident(ident) {
        ident.to_owned()
    } else {
        format!("\"{}\"", ident.replace('"', "\"\""))
    }
}

/// Formats a potentially schema/catalog-qualified SQL relation name
/// (`orders`, `main.orders`, `main.group`), quoting any segment that requires
/// SQL identifier quoting.
pub fn quote_sql_relation(name: &str) -> String {
    name.split('.')
        .map(quote_sql_ident)
        .collect::<Vec<_>>()
        .join(".")
}

/// Pins an already-quoted SQL relation to an Iceberg snapshot with GooseDB's
/// canonical time-travel clause: `<relation> AT (VERSION => <snapshot>)`.
///
/// `snapshot` is either a concrete snapshot ID or a `${snap:<table>}`
/// placeholder resolved after upstream waves commit. Every snapshot-pinned read
/// GooseFlow emits goes through this helper.
pub fn pin_relation_at_version(quoted_relation: &str, snapshot: impl std::fmt::Display) -> String {
    format!("{quoted_relation} AT (VERSION => {snapshot})")
}

fn is_safe_unquoted_sql_ident(ident: &str) -> bool {
    let mut chars = ident.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_lowercase() || first == '_') {
        return false;
    }
    if !chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') {
        return false;
    }
    !is_reserved_sql_ident_kw(ident)
}

fn is_reserved_sql_ident_kw(ident: &str) -> bool {
    matches!(
        ident.to_ascii_uppercase().as_str(),
        "ALL"
            | "ALTER"
            | "AND"
            | "ANTI"
            | "AS"
            | "ASC"
            | "BETWEEN"
            | "BY"
            | "CASE"
            | "CAST"
            | "CHECK"
            | "CREATE"
            | "CROSS"
            | "CURRENT_DATE"
            | "CURRENT_TIME"
            | "CURRENT_TIMESTAMP"
            | "CURRENT_USER"
            | "DEFAULT"
            | "DELETE"
            | "DESC"
            | "DISTINCT"
            | "DROP"
            | "ELSE"
            | "END"
            | "EXCEPT"
            | "EXISTS"
            | "FALSE"
            | "FETCH"
            | "FILTER"
            | "FOR"
            | "FROM"
            | "FULL"
            | "GROUP"
            | "HAVING"
            | "IN"
            | "INNER"
            | "INSERT"
            | "INTERSECT"
            | "INTO"
            | "IS"
            | "JOIN"
            | "LEFT"
            | "LIKE"
            | "LIMIT"
            | "LOCALTIME"
            | "LOCALTIMESTAMP"
            | "NATURAL"
            | "NOT"
            | "NULL"
            | "OFFSET"
            | "ON"
            | "OR"
            | "ORDER"
            | "OUTER"
            | "OVER"
            | "QUALIFY"
            | "RECURSIVE"
            | "RIGHT"
            | "SELECT"
            | "SEMI"
            | "SESSION_USER"
            | "SET"
            | "TABLE"
            | "THEN"
            | "TRUE"
            | "UNION"
            | "UPDATE"
            | "USER"
            | "USING"
            | "VALUES"
            | "WHEN"
            | "WHERE"
            | "WINDOW"
            | "WITH"
    )
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowSpec {
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<Expr>,
    /// `true` when `OVER` referenced a named window or frame clauses not fully parsed into AST.
    pub has_unparsed_clauses: bool,
    /// Nested `(SELECT ...)` / `(WITH ...)` subqueries discovered inside unparsed `OVER (...)`
    /// clauses.
    pub extra_subqueries: Vec<Query>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expr {
    Ident(Vec<String>),
    Literal,
    FloatLiteral,
    UnaryOp {
        expr: Box<Expr>,
    },
    BinaryOp {
        op: BinaryOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    Function {
        name: String,
        args: Vec<FuncArg>,
        order_by: Vec<Expr>,
        distinct: bool,
        filter: Option<Box<Expr>>,
        over: bool,
        window_spec: Option<WindowSpec>,
    },
    Like {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        escape: Option<Box<Expr>>,
    },
    Case {
        operand: Option<Box<Expr>>,
        branches: Vec<(Expr, Expr)>,
        else_expr: Option<Box<Expr>>,
    },
    Cast {
        expr: Box<Expr>,
        is_float: bool,
    },
    IsNull {
        expr: Box<Expr>,
    },
    IsDistinctFrom {
        left: Box<Expr>,
        right: Box<Expr>,
    },
    Between {
        expr: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
    },
    InList {
        expr: Box<Expr>,
        list: Vec<Expr>,
    },
    InSubquery {
        expr: Box<Expr>,
        query: Box<Query>,
    },
    Exists {
        query: Box<Query>,
    },
    Subquery(Box<Query>),
    Nested(Box<Expr>),
}

const AGGREGATE_FUNCTIONS: &[&str] = &[
    "COUNT",
    "SUM",
    "AVG",
    "MIN",
    "MAX",
    "COUNT_IF",
    "COUNTIF",
    "SUM_IF",
    "SUMIF",
    "AVG_IF",
    "MIN_IF",
    "MAX_IF",
    "BOOL_AND",
    "BOOL_OR",
    "EVERY",
    "ANY_VALUE",
    "ARRAY_AGG",
    "STRING_AGG",
    "LISTAGG",
    "GROUP_CONCAT",
    "LIST",
    "STDDEV",
    "STDDEV_POP",
    "STDDEV_SAMP",
    "VARIANCE",
    "VAR_POP",
    "VAR_SAMP",
    "COVAR_POP",
    "COVAR_SAMP",
    "CORR",
    "MEDIAN",
    "QUANTILE",
    "QUANTILE_CONT",
    "QUANTILE_DISC",
    "PERCENTILE_CONT",
    "PERCENTILE_DISC",
    "APPROX_COUNT_DISTINCT",
    "APPROX_PERCENTILE_CONT",
    "APPROX_MEDIAN",
    "APPROX_QUANTILE",
    "HLL",
    "ARG_MIN",
    "ARG_MAX",
    "ARGMIN",
    "ARGMAX",
    "ARBITRARY",
    "FSUM",
    "MAD",
    "BITSTRING_AGG",
    "APPROX_TOP_K",
    "RESERVOIR_QUANTILE",
    "MIN_BY",
    "MAX_BY",
    "FIRST",
    "LAST",
    "FIRST_VALUE",
    "LAST_VALUE",
    "BIT_AND",
    "BIT_OR",
    "BIT_XOR",
    "HISTOGRAM",
    "MODE",
    "ENTROPY",
    "KURTOSIS",
    "SKEWNESS",
    "PRODUCT",
    "GEOMETRIC_MEAN",
    "CHECKSUM",
    "REGR_AVGX",
    "REGR_AVGY",
    "REGR_COUNT",
    "REGR_INTERCEPT",
    "REGR_R2",
    "REGR_SLOPE",
    "REGR_SXX",
    "REGR_SXY",
    "REGR_SYY",
];

const VOLATILE_IDENTIFIERS: &[&str] = &[
    "CURRENT_TIMESTAMP",
    "CURRENT_DATE",
    "CURRENT_TIME",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "SYSDATE",
    "CURRENT_USER",
    "SESSION_USER",
    "USER",
];

const VOLATILE_FUNCTIONS: &[&str] = &[
    "NOW",
    "CURRENT_TIMESTAMP",
    "CURRENT_DATE",
    "CURRENT_TIME",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "CLOCK_TIMESTAMP",
    "STATEMENT_TIMESTAMP",
    "TRANSACTION_TIMESTAMP",
    "TIMEOFDAY",
    "RANDOM",
    "RAND",
    "UUID",
    "UUID4",
    "UUID7",
    "GEN_RANDOM_UUID",
    "NEWID",
    "GETDATE",
    "GETUTCDATE",
    "SYSDATE",
    "SYSDATETIME",
    "UNIX_TIMESTAMP",
    "EPOCH_MS",
    "TODAY",
    "CURRENT_CATALOG",
    "CURRENT_DATABASE",
    "CURRENT_SCHEMA",
    "CURRENT_SCHEMAS",
    "CURRENT_USER",
    "SESSION_USER",
    "VERSION",
];

fn is_aggregate_name(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    AGGREGATE_FUNCTIONS.contains(&upper.as_str())
}

fn is_volatile_ident(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    VOLATILE_IDENTIFIERS.contains(&upper.as_str())
}

fn is_volatile_function(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    VOLATILE_FUNCTIONS.contains(&upper.as_str())
}

impl Expr {
    pub fn contains_window(&self) -> bool {
        match self {
            Self::Ident(_) | Self::Literal | Self::FloatLiteral => false,
            Self::UnaryOp { expr }
            | Self::Cast { expr, .. }
            | Self::IsNull { expr }
            | Self::Nested(expr) => expr.contains_window(),
            Self::BinaryOp { left, right, .. } | Self::IsDistinctFrom { left, right } => {
                left.contains_window() || right.contains_window()
            }
            Self::Function {
                args,
                order_by,
                filter,
                over,
                ..
            } => {
                *over
                    || filter.as_deref().is_some_and(Self::contains_window)
                    || order_by.iter().any(Self::contains_window)
                    || args.iter().any(|a| match a {
                        FuncArg::Wildcard => false,
                        FuncArg::Expr(e) => e.contains_window(),
                    })
            }
            Self::Like {
                expr,
                pattern,
                escape,
            } => {
                expr.contains_window()
                    || pattern.contains_window()
                    || escape.as_deref().is_some_and(Self::contains_window)
            }
            Self::Case {
                operand,
                branches,
                else_expr,
            } => {
                operand.as_deref().is_some_and(Self::contains_window)
                    || branches
                        .iter()
                        .any(|(w, t)| w.contains_window() || t.contains_window())
                    || else_expr.as_deref().is_some_and(Self::contains_window)
            }
            Self::Between { expr, low, high } => {
                expr.contains_window() || low.contains_window() || high.contains_window()
            }
            Self::InList { expr, list } => {
                expr.contains_window() || list.iter().any(Self::contains_window)
            }
            Self::InSubquery { expr, .. } => expr.contains_window(),
            Self::Exists { .. } | Self::Subquery(_) => false,
        }
    }

    pub fn contains_subquery(&self) -> bool {
        match self {
            Self::Ident(_) | Self::Literal | Self::FloatLiteral => false,
            Self::UnaryOp { expr }
            | Self::Cast { expr, .. }
            | Self::IsNull { expr }
            | Self::Nested(expr) => expr.contains_subquery(),
            Self::BinaryOp { left, right, .. } | Self::IsDistinctFrom { left, right } => {
                left.contains_subquery() || right.contains_subquery()
            }
            Self::Function {
                args,
                order_by,
                filter,
                window_spec,
                ..
            } => {
                filter.as_deref().is_some_and(Self::contains_subquery)
                    || order_by.iter().any(Self::contains_subquery)
                    || window_spec.as_ref().is_some_and(|w| {
                        !w.extra_subqueries.is_empty()
                            || w.partition_by.iter().any(Self::contains_subquery)
                            || w.order_by.iter().any(Self::contains_subquery)
                    })
                    || args.iter().any(|a| match a {
                        FuncArg::Wildcard => false,
                        FuncArg::Expr(e) => e.contains_subquery(),
                    })
            }
            Self::Like {
                expr,
                pattern,
                escape,
            } => {
                expr.contains_subquery()
                    || pattern.contains_subquery()
                    || escape.as_deref().is_some_and(Self::contains_subquery)
            }
            Self::Case {
                operand,
                branches,
                else_expr,
            } => {
                operand.as_deref().is_some_and(Self::contains_subquery)
                    || branches
                        .iter()
                        .any(|(w, t)| w.contains_subquery() || t.contains_subquery())
                    || else_expr.as_deref().is_some_and(Self::contains_subquery)
            }
            Self::Between { expr, low, high } => {
                expr.contains_subquery() || low.contains_subquery() || high.contains_subquery()
            }
            Self::InList { expr, list } => {
                expr.contains_subquery() || list.iter().any(Self::contains_subquery)
            }
            Self::InSubquery { .. } | Self::Exists { .. } | Self::Subquery(_) => true,
        }
    }

    pub fn contains_volatile(&self) -> bool {
        match self {
            Self::Ident(parts) => parts.len() == 1 && is_volatile_ident(&parts[0]),
            Self::Literal | Self::FloatLiteral => false,
            Self::UnaryOp { expr }
            | Self::Cast { expr, .. }
            | Self::IsNull { expr }
            | Self::Nested(expr) => expr.contains_volatile(),
            Self::BinaryOp { left, right, .. } | Self::IsDistinctFrom { left, right } => {
                left.contains_volatile() || right.contains_volatile()
            }
            Self::Function {
                name,
                args,
                order_by,
                filter,
                window_spec,
                ..
            } => {
                is_volatile_function(name)
                    || filter.as_deref().is_some_and(Self::contains_volatile)
                    || order_by.iter().any(Self::contains_volatile)
                    || window_spec.as_ref().is_some_and(|w| {
                        w.partition_by.iter().any(Self::contains_volatile)
                            || w.order_by.iter().any(Self::contains_volatile)
                    })
                    || args.iter().any(|a| match a {
                        FuncArg::Wildcard => false,
                        FuncArg::Expr(e) => e.contains_volatile(),
                    })
            }
            Self::Like {
                expr,
                pattern,
                escape,
            } => {
                expr.contains_volatile()
                    || pattern.contains_volatile()
                    || escape.as_deref().is_some_and(Self::contains_volatile)
            }
            Self::Case {
                operand,
                branches,
                else_expr,
            } => {
                operand.as_deref().is_some_and(Self::contains_volatile)
                    || branches
                        .iter()
                        .any(|(w, t)| w.contains_volatile() || t.contains_volatile())
                    || else_expr.as_deref().is_some_and(Self::contains_volatile)
            }
            Self::Between { expr, low, high } => {
                expr.contains_volatile() || low.contains_volatile() || high.contains_volatile()
            }
            Self::InList { expr, list } => {
                expr.contains_volatile() || list.iter().any(Self::contains_volatile)
            }
            Self::InSubquery { expr, .. } => expr.contains_volatile(),
            Self::Exists { .. } | Self::Subquery(_) => false,
        }
    }

    pub fn contains_float_expr(&self) -> bool {
        match self {
            Self::FloatLiteral => true,
            Self::Ident(_) | Self::Literal => false,
            Self::Cast { expr, is_float } => *is_float || expr.contains_float_expr(),
            Self::UnaryOp { expr } | Self::IsNull { expr } | Self::Nested(expr) => {
                expr.contains_float_expr()
            }
            Self::BinaryOp { left, right, .. } | Self::IsDistinctFrom { left, right } => {
                left.contains_float_expr() || right.contains_float_expr()
            }
            Self::Function {
                args,
                order_by,
                filter,
                window_spec,
                ..
            } => {
                filter.as_deref().is_some_and(Self::contains_float_expr)
                    || order_by.iter().any(Self::contains_float_expr)
                    || window_spec.as_ref().is_some_and(|w| {
                        w.partition_by.iter().any(Self::contains_float_expr)
                            || w.order_by.iter().any(Self::contains_float_expr)
                    })
                    || args.iter().any(|a| match a {
                        FuncArg::Wildcard => false,
                        FuncArg::Expr(e) => e.contains_float_expr(),
                    })
            }
            Self::Like {
                expr,
                pattern,
                escape,
            } => {
                expr.contains_float_expr()
                    || pattern.contains_float_expr()
                    || escape.as_deref().is_some_and(Self::contains_float_expr)
            }
            Self::Case {
                operand,
                branches,
                else_expr,
            } => {
                operand.as_deref().is_some_and(Self::contains_float_expr)
                    || branches
                        .iter()
                        .any(|(w, t)| w.contains_float_expr() || t.contains_float_expr())
                    || else_expr.as_deref().is_some_and(Self::contains_float_expr)
            }
            Self::Between { expr, low, high } => {
                expr.contains_float_expr()
                    || low.contains_float_expr()
                    || high.contains_float_expr()
            }
            Self::InList { expr, list } => {
                expr.contains_float_expr() || list.iter().any(Self::contains_float_expr)
            }
            Self::InSubquery { expr, .. } => expr.contains_float_expr(),
            Self::Exists { .. } | Self::Subquery(_) => false,
        }
    }

    pub fn contains_any_aggregate(&self) -> bool {
        match self {
            Self::Ident(_) | Self::Literal | Self::FloatLiteral => false,
            Self::UnaryOp { expr }
            | Self::Cast { expr, .. }
            | Self::IsNull { expr }
            | Self::Nested(expr) => expr.contains_any_aggregate(),
            Self::BinaryOp { left, right, .. } | Self::IsDistinctFrom { left, right } => {
                left.contains_any_aggregate() || right.contains_any_aggregate()
            }
            Self::Function {
                name,
                args,
                order_by,
                distinct,
                filter,
                over,
                window_spec,
            } => {
                if !*over
                    && (is_aggregate_name(name)
                        || *distinct
                        || !order_by.is_empty()
                        || filter.is_some())
                {
                    return true;
                }
                filter.as_deref().is_some_and(Self::contains_any_aggregate)
                    || order_by.iter().any(Self::contains_any_aggregate)
                    || window_spec.as_ref().is_some_and(|w| {
                        w.partition_by.iter().any(Self::contains_any_aggregate)
                            || w.order_by.iter().any(Self::contains_any_aggregate)
                    })
                    || args.iter().any(|a| match a {
                        FuncArg::Wildcard => false,
                        FuncArg::Expr(e) => e.contains_any_aggregate(),
                    })
            }
            Self::Like {
                expr,
                pattern,
                escape,
            } => {
                expr.contains_any_aggregate()
                    || pattern.contains_any_aggregate()
                    || escape.as_deref().is_some_and(Self::contains_any_aggregate)
            }
            Self::Case {
                operand,
                branches,
                else_expr,
            } => {
                operand.as_deref().is_some_and(Self::contains_any_aggregate)
                    || branches
                        .iter()
                        .any(|(w, t)| w.contains_any_aggregate() || t.contains_any_aggregate())
                    || else_expr
                        .as_deref()
                        .is_some_and(Self::contains_any_aggregate)
            }
            Self::Between { expr, low, high } => {
                expr.contains_any_aggregate()
                    || low.contains_any_aggregate()
                    || high.contains_any_aggregate()
            }
            Self::InList { expr, list } => {
                expr.contains_any_aggregate() || list.iter().any(Self::contains_any_aggregate)
            }
            Self::InSubquery { expr, .. } => expr.contains_any_aggregate(),
            Self::Exists { .. } | Self::Subquery(_) => false,
        }
    }

    /// Checks whether every aggregate inside `self` is strictly linear
    /// (`SUM(expr)` or `COUNT(*)` / `COUNT(expr)` without `DISTINCT`, `FILTER`,
    /// `OVER`, or nested aggregates). Returns `Ok(())` or a plain explanation.
    fn check_only_linear_aggregates(&self) -> std::result::Result<(), String> {
        match self {
            Self::Ident(_) | Self::Literal | Self::FloatLiteral => Ok(()),
            Self::UnaryOp { expr }
            | Self::Cast { expr, .. }
            | Self::IsNull { expr }
            | Self::Nested(expr) => expr.check_only_linear_aggregates(),
            Self::BinaryOp { left, right, .. } | Self::IsDistinctFrom { left, right } => {
                left.check_only_linear_aggregates()?;
                right.check_only_linear_aggregates()
            }
            Self::Function {
                name,
                args,
                order_by,
                distinct,
                filter,
                over,
                ..
            } => {
                if *over {
                    return Err(
                        "window functions require FULL refresh until partition-level window IVM is added"
                            .into(),
                    );
                }
                if is_aggregate_name(name) || *distinct || !order_by.is_empty() || filter.is_some()
                {
                    let upper = name.to_ascii_uppercase();
                    if upper != "SUM" && upper != "COUNT" {
                        return Err(format!(
                            "{upper}() aggregate is non-retractable under deletes; use SUM/COUNT for IVM"
                        ));
                    }
                    if *distinct {
                        return Err(format!(
                            "{upper}(DISTINCT ...) requires multiplicity tracking; degrades to FULL refresh"
                        ));
                    }
                    if filter.is_some() {
                        return Err(format!(
                            "{upper}(...) FILTER (...) degrades to FULL refresh"
                        ));
                    }
                    for e in order_by {
                        if e.contains_any_aggregate() {
                            return Err("nested aggregates degrade to FULL refresh".into());
                        }
                        if e.contains_subquery() {
                            return Err(
                                "subqueries inside aggregates degrade to FULL refresh".into()
                            );
                        }
                    }
                    for arg in args {
                        if let FuncArg::Expr(e) = arg {
                            if e.contains_any_aggregate() {
                                return Err("nested aggregates degrade to FULL refresh".into());
                            }
                            if e.contains_subquery() {
                                return Err(
                                    "subqueries inside aggregates degrade to FULL refresh".into()
                                );
                            }
                        }
                    }
                    return Ok(());
                }
                if let Some(f) = filter {
                    f.check_only_linear_aggregates()?;
                }
                for e in order_by {
                    e.check_only_linear_aggregates()?;
                }
                for arg in args {
                    if let FuncArg::Expr(e) = arg {
                        e.check_only_linear_aggregates()?;
                    }
                }
                Ok(())
            }
            Self::Like {
                expr,
                pattern,
                escape,
            } => {
                expr.check_only_linear_aggregates()?;
                pattern.check_only_linear_aggregates()?;
                if let Some(esc) = escape {
                    esc.check_only_linear_aggregates()?;
                }
                Ok(())
            }
            Self::Case {
                operand,
                branches,
                else_expr,
            } => {
                if let Some(op) = operand {
                    op.check_only_linear_aggregates()?;
                }
                for (w, t) in branches {
                    w.check_only_linear_aggregates()?;
                    t.check_only_linear_aggregates()?;
                }
                if let Some(el) = else_expr {
                    el.check_only_linear_aggregates()?;
                }
                Ok(())
            }
            Self::Between { expr, low, high } => {
                expr.check_only_linear_aggregates()?;
                low.check_only_linear_aggregates()?;
                high.check_only_linear_aggregates()
            }
            Self::InList { expr, list } => {
                expr.check_only_linear_aggregates()?;
                for item in list {
                    item.check_only_linear_aggregates()?;
                }
                Ok(())
            }
            Self::InSubquery { .. } | Self::Exists { .. } | Self::Subquery(_) => {
                Err("subqueries degrade to FULL refresh".into())
            }
        }
    }

    pub(crate) fn output_column_name(&self) -> Option<&str> {
        match self {
            Self::Ident(parts) => parts.last().map(String::as_str),
            Self::Nested(inner) => inner.output_column_name(),
            _ => None,
        }
    }
}

struct Parser<'a> {
    sql: &'a str,
    tokens: Vec<Token>,
    pos: usize,
    /// Number of explicit `AT (...)` time-travel clauses parsed so far.
    time_travel_clauses: usize,
}

impl<'a> Parser<'a> {
    fn new(sql: &'a str) -> Result<Self> {
        let tokens = lex_sql(sql)?;
        Ok(Self {
            sql,
            tokens,
            pos: 0,
            time_travel_clauses: 0,
        })
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn peek_at(&self, offset: usize) -> Option<&Token> {
        self.tokens.get(self.pos + offset)
    }

    fn next(&mut self) -> Option<Token> {
        if self.pos < self.tokens.len() {
            let tok = self.tokens[self.pos].clone();
            self.pos += 1;
            Some(tok)
        } else {
            None
        }
    }

    fn is_kw(&self, kw: &str) -> bool {
        self.peek().is_some_and(|t| t.is_kw(kw))
    }

    fn is_sym(&self, sym: &str) -> bool {
        self.peek().is_some_and(|t| t.is_sym(sym))
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.is_kw(kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn eat_sym(&mut self, sym: &str) -> bool {
        if self.is_sym(sym) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, kw: &str) -> Result<Token> {
        if let Some(tok) = self.peek()
            && tok.is_kw(kw)
        {
            return Ok(self.next().unwrap());
        }
        bail!(FlockError::new(format!(
            "expected SQL keyword `{kw}`, found `{}`",
            self.peek_display()
        )))
    }

    fn expect_sym(&mut self, sym: &str) -> Result<Token> {
        if let Some(tok) = self.peek()
            && tok.is_sym(sym)
        {
            return Ok(self.next().unwrap());
        }
        bail!(FlockError::new(format!(
            "expected `{sym}`, found `{}`",
            self.peek_display()
        )))
    }

    fn peek_display(&self) -> String {
        match self.peek() {
            None => "<eof>".to_owned(),
            Some(tok) => self.sql[tok.span.start..tok.span.end].to_owned(),
        }
    }

    fn prev_end(&self) -> usize {
        if self.pos == 0 {
            0
        } else {
            self.tokens[self.pos - 1].span.end
        }
    }

    fn cur_start(&self) -> usize {
        self.peek().map_or(self.sql.len(), |t| t.span.start)
    }

    fn parse_query(&mut self) -> Result<Query> {
        let span_start = self.cur_start();
        let time_travel_start = self.time_travel_clauses;
        let mut ctes = Vec::new();
        let has_with = self.eat_kw("WITH");
        if has_with {
            let _recursive = self.eat_kw("RECURSIVE");
            loop {
                let name = self.parse_ident_text()?;
                if self.eat_sym("(") {
                    loop {
                        let _col = self.parse_ident_text()?;
                        if !self.eat_sym(",") {
                            break;
                        }
                    }
                    self.expect_sym(")")?;
                }
                self.expect_kw("AS")?;
                // Optional MATERIALIZED / NOT MATERIALIZED
                if self.eat_kw("NOT") {
                    self.expect_kw("MATERIALIZED")?;
                } else {
                    let _ = self.eat_kw("MATERIALIZED");
                }
                self.expect_sym("(")?;
                let cte_query = self.parse_query()?;
                self.expect_sym(")")?;
                ctes.push(Cte {
                    name,
                    query: cte_query,
                });
                if !self.eat_sym(",") {
                    break;
                }
            }
        }

        let body = self.parse_set_expr()?;

        let mut order_by = Vec::new();
        let order_by_span = if self.is_kw("ORDER") {
            let start = self.cur_start();
            self.pos += 1;
            self.expect_kw("BY")?;
            loop {
                order_by.push(self.parse_expr()?);
                let _ = self.eat_kw("ASC") || self.eat_kw("DESC");
                if self.eat_kw("NULLS") && !self.eat_kw("FIRST") {
                    self.expect_kw("LAST")?;
                }
                if !self.eat_sym(",") {
                    break;
                }
            }
            Some(Span {
                start,
                end: self.prev_end(),
            })
        } else {
            None
        };

        let mut has_limit_or_offset = false;
        // Support LIMIT / OFFSET / FETCH in either order
        for _ in 0..3 {
            if self.eat_kw("LIMIT") {
                has_limit_or_offset = true;
                if !self.eat_kw("ALL") {
                    let _ = self.parse_expr()?;
                }
            } else if self.eat_kw("OFFSET") {
                has_limit_or_offset = true;
                let _ = self.parse_expr()?;
                let _ = self.eat_kw("ROW") || self.eat_kw("ROWS");
            } else if self.eat_kw("FETCH") {
                has_limit_or_offset = true;
                if !self.eat_kw("FIRST") {
                    self.expect_kw("NEXT")?;
                }
                if !self.is_kw("ROW") && !self.is_kw("ROWS") {
                    let _ = self.parse_expr()?;
                }
                if !self.eat_kw("ROW") {
                    self.expect_kw("ROWS")?;
                }
                if self.eat_kw("WITH") {
                    self.expect_kw("TIES")?;
                } else {
                    self.expect_kw("ONLY")?;
                }
            } else {
                break;
            }
        }

        Ok(Query {
            has_with,
            ctes,
            body,
            order_by,
            order_by_span,
            has_limit_or_offset,
            references_time_travel: self.time_travel_clauses > time_travel_start,
            span: Span {
                start: span_start,
                end: self.prev_end(),
            },
        })
    }

    fn parse_set_expr(&mut self) -> Result<SetExpr> {
        let mut left = self.parse_set_term()?;
        loop {
            let op = if self.eat_kw("UNION") {
                SetOpKind::Union
            } else if self.eat_kw("EXCEPT") {
                SetOpKind::Except
            } else {
                break;
            };
            let all = self.eat_kw("ALL");
            if !all {
                let _ = self.eat_kw("DISTINCT");
            }
            let right = self.parse_set_term()?;
            left = SetExpr::SetOperation {
                op,
                all,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_set_term(&mut self) -> Result<SetExpr> {
        let mut left = self.parse_set_primary()?;
        while self.eat_kw("INTERSECT") {
            let all = self.eat_kw("ALL");
            if !all {
                let _ = self.eat_kw("DISTINCT");
            }
            let right = self.parse_set_primary()?;
            left = SetExpr::SetOperation {
                op: SetOpKind::Intersect,
                all,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_set_primary(&mut self) -> Result<SetExpr> {
        if self.eat_sym("(") {
            let q = self.parse_query()?;
            self.expect_sym(")")?;
            return Ok(SetExpr::Query(Box::new(q)));
        }
        if self.is_kw("FROM") {
            return Ok(SetExpr::ScopePipeline(Box::new(
                self.parse_scope_pipeline()?,
            )));
        }
        Ok(SetExpr::Select(Box::new(self.parse_select_core()?)))
    }

    fn is_sql_named_window_ahead(&self) -> bool {
        self.is_kw("WINDOW")
            && self.peek_at(1).and_then(Token::as_ident_text).is_some()
            && self.peek_at(2).is_some_and(|t| t.is_kw("AS"))
            && self.peek_at(3).is_some_and(|t| t.is_sym("("))
    }

    fn is_scope_sample_ahead(&self) -> bool {
        if self.is_kw("TABLESAMPLE") {
            return true;
        }
        if !self.is_kw("SAMPLE") {
            return false;
        }
        self.peek_at(2)
            .is_some_and(|t| t.is_kw("PERCENT") || t.is_kw("ROWS"))
    }

    fn starts_scope_clause(&self) -> bool {
        if self.is_kw("SAMPLE") {
            return self.is_scope_sample_ahead();
        }
        self.is_kw("WHERE")
            || self.is_kw("SELECT")
            || self.is_kw("GROUP")
            || self.is_kw("WITHIN")
            || self.is_kw("AGGREGATE")
            || self.is_kw("WINDOW")
            || self.is_kw("DISTINCT")
            || self.is_kw("HAVING")
            || self.is_kw("QUALIFY")
            || self.is_kw("ORDER")
            || self.is_kw("LIMIT")
            || self.is_kw("OFFSET")
            || self.is_kw("FETCH")
            || self.is_kw("TABLESAMPLE")
            || self.is_kw("SUMMARIZE")
            || self.starts_join_clause()
    }

    fn starts_join_clause(&self) -> bool {
        self.is_kw("JOIN")
            || self.is_kw("INNER")
            || self.is_kw("LEFT")
            || self.is_kw("RIGHT")
            || self.is_kw("FULL")
            || self.is_kw("CROSS")
            || self.is_kw("SEMI")
            || self.is_kw("ANTI")
            || self.is_kw("NATURAL")
            || self.is_kw("ASOF")
    }

    fn parse_order_list(&mut self) -> Result<Vec<Expr>> {
        let mut exprs = Vec::new();
        if self.is_kw("ALL")
            && self.peek_at(1).is_none_or(|t| {
                t.is_kw("ASC")
                    || t.is_kw("DESC")
                    || t.is_kw("NULLS")
                    || t.is_sym(";")
                    || t.is_sym(")")
                    || is_reserved_clause_kw(t.as_ident_text().unwrap_or(""))
            })
        {
            self.pos += 1;
            let _ = self.eat_kw("ASC") || self.eat_kw("DESC");
            if self.eat_kw("NULLS") && !self.eat_kw("FIRST") {
                self.expect_kw("LAST")?;
            }
            return Ok(exprs);
        }
        loop {
            exprs.push(self.parse_expr()?);
            let _ = self.eat_kw("ASC") || self.eat_kw("DESC");
            if self.eat_kw("NULLS") && !self.eat_kw("FIRST") {
                self.expect_kw("LAST")?;
            }
            if !self.eat_sym(",") {
                break;
            }
        }
        Ok(exprs)
    }

    fn parse_within_group_order_by(&mut self) -> Result<Vec<Expr>> {
        self.expect_kw("WITHIN")?;
        self.expect_kw("GROUP")?;
        self.expect_kw("ORDER")?;
        self.expect_kw("BY")?;
        self.parse_order_list()
    }

    fn parse_scope_group_by(&mut self) -> Result<(Vec<ScopeGroupItem>, bool)> {
        self.expect_kw("GROUP")?;
        self.expect_kw("BY")?;
        if self.eat_kw("ALL") {
            return Ok((Vec::new(), true));
        }
        let mut items = Vec::new();
        let mut has_modifiers = false;
        loop {
            if self.is_kw("ROLLUP") || self.is_kw("CUBE") {
                has_modifiers = true;
                self.pos += 1;
                self.expect_sym("(")?;
                if !self.is_sym(")") {
                    loop {
                        let _ = self.parse_expr()?;
                        if !self.eat_sym(",") {
                            break;
                        }
                    }
                }
                self.expect_sym(")")?;
            } else if self.is_kw("GROUPING") && self.peek_at(1).is_some_and(|t| t.is_kw("SETS")) {
                has_modifiers = true;
                self.pos += 2;
                self.expect_sym("(")?;
                self.skip_balanced_parens_inner()?;
            } else {
                let raw_start = self.cur_start();
                let expr = self.parse_expr()?;
                let expr_end = self.prev_end();
                let alias = if self.eat_kw("AS") {
                    Some(self.parse_alias_ident()?)
                } else {
                    None
                };
                let raw_end = self.prev_end();
                items.push(ScopeGroupItem {
                    expr,
                    expr_span: Span {
                        start: raw_start,
                        end: expr_end,
                    },
                    alias,
                    raw_span: Span {
                        start: raw_start,
                        end: raw_end,
                    },
                });
            }
            if !self.eat_sym(",") {
                break;
            }
        }
        Ok((items, has_modifiers))
    }

    fn parse_select_item_list(&mut self, context: &str) -> Result<(usize, usize, Vec<SelectItem>)> {
        ensure!(
            self.peek().is_some()
                && !self.is_kw("FROM")
                && !self.is_kw("WHERE")
                && !self.is_sym(";"),
            FlockError::new(format!("{context} has an empty projection list"))
        );
        let list_start = self.cur_start();
        let mut items = Vec::new();
        loop {
            items.push(self.parse_select_item()?);
            if !self.eat_sym(",") {
                break;
            }
        }
        let list_end = self.prev_end();
        Ok((list_start, list_end, items))
    }

    fn parse_scope_pipeline(&mut self) -> Result<ScopePipeline> {
        let start = self.cur_start();
        self.expect_kw("FROM")?;
        let from_start = self.cur_start();
        let mut from = Vec::new();
        loop {
            from.push(self.parse_table_with_joins()?);
            if !self.eat_sym(",") {
                break;
            }
        }
        let from_end = self.prev_end();
        let mut clauses = Vec::new();

        while self.starts_scope_clause() {
            let clause_start = self.cur_start();
            if self.eat_kw("WHERE") {
                let pred_start = self.cur_start();
                let expr = self.parse_expr()?;
                let pred_end = self.prev_end();
                clauses.push(ScopeClause::Where {
                    expr,
                    span: Span {
                        start: pred_start,
                        end: pred_end,
                    },
                });
            } else if self.eat_kw("SELECT") {
                let mut distinct = false;
                let mut distinct_on = Vec::new();
                if self.eat_kw("DISTINCT") {
                    distinct = true;
                    if self.eat_kw("ON") {
                        self.expect_sym("(")?;
                        loop {
                            distinct_on.push(self.parse_expr()?);
                            if !self.eat_sym(",") {
                                break;
                            }
                        }
                        self.expect_sym(")")?;
                    }
                } else {
                    let _ = self.eat_kw("ALL");
                }
                let (select_list_start, select_list_end, items) =
                    self.parse_select_item_list("ScopeQL SELECT")?;
                let end = self.prev_end();
                clauses.push(ScopeClause::Select {
                    distinct,
                    distinct_on,
                    select_list_start,
                    select_list_end,
                    items,
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else if self.starts_join_clause() {
                let join = self.parse_one_join_clause()?;
                let end = self.prev_end();
                clauses.push(ScopeClause::Join {
                    join,
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else if self.eat_kw("AGGREGATE") {
                let (_, _, items) = self.parse_select_item_list("ScopeQL AGGREGATE")?;
                let end = self.prev_end();
                clauses.push(ScopeClause::Aggregate {
                    group_by: Vec::new(),
                    group_by_has_modifiers: false,
                    within_group: Vec::new(),
                    items,
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else if self.is_sql_named_window_ahead() {
                self.expect_kw("WINDOW")?;
                let mut subqueries = Vec::new();
                loop {
                    let _name = self.parse_ident_text()?;
                    self.expect_kw("AS")?;
                    self.expect_sym("(")?;
                    subqueries.extend(self.skip_window_parens_capturing_subqueries()?);
                    if !self.eat_sym(",") {
                        break;
                    }
                }
                let end = self.prev_end();
                clauses.push(ScopeClause::Window {
                    partition_by: Vec::new(),
                    within_group: Vec::new(),
                    items: Vec::new(),
                    subqueries,
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else if self.eat_kw("WINDOW") {
                let (_, _, items) = self.parse_select_item_list("ScopeQL WINDOW")?;
                let end = self.prev_end();
                clauses.push(ScopeClause::Window {
                    partition_by: Vec::new(),
                    within_group: Vec::new(),
                    items,
                    subqueries: Vec::new(),
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else if self.is_kw("WITHIN") {
                let within_group = self.parse_within_group_order_by()?;
                if self.eat_kw("AGGREGATE") {
                    let (_, _, items) = self.parse_select_item_list("ScopeQL AGGREGATE")?;
                    let end = self.prev_end();
                    clauses.push(ScopeClause::Aggregate {
                        group_by: Vec::new(),
                        group_by_has_modifiers: false,
                        within_group,
                        items,
                        span: Span {
                            start: clause_start,
                            end,
                        },
                    });
                } else if self.is_kw("WINDOW") && !self.is_sql_named_window_ahead() {
                    self.pos += 1;
                    let (_, _, items) = self.parse_select_item_list("ScopeQL WINDOW")?;
                    let end = self.prev_end();
                    clauses.push(ScopeClause::Window {
                        partition_by: Vec::new(),
                        within_group,
                        items,
                        subqueries: Vec::new(),
                        span: Span {
                            start: clause_start,
                            end,
                        },
                    });
                } else {
                    bail!(FlockError::new(
                        "WITHIN GROUP ORDER BY must be followed by AGGREGATE or WINDOW"
                    ));
                }
            } else if self.is_kw("GROUP") {
                let (group_by, group_by_has_modifiers) = self.parse_scope_group_by()?;
                let within_group = if self.is_kw("WITHIN") {
                    Some(self.parse_within_group_order_by()?)
                } else {
                    None
                };
                if self.eat_kw("AGGREGATE") {
                    let (_, _, items) = self.parse_select_item_list("ScopeQL AGGREGATE")?;
                    let end = self.prev_end();
                    clauses.push(ScopeClause::Aggregate {
                        group_by,
                        group_by_has_modifiers,
                        within_group: within_group.unwrap_or_default(),
                        items,
                        span: Span {
                            start: clause_start,
                            end,
                        },
                    });
                } else if self.is_kw("WINDOW") && !self.is_sql_named_window_ahead() {
                    ensure!(
                        !group_by_has_modifiers,
                        FlockError::new(
                            "GROUP BY ALL/ROLLUP/CUBE/GROUPING SETS cannot be combined with WINDOW"
                        )
                    );
                    ensure!(
                        group_by.iter().all(|g| g.alias.is_none()),
                        FlockError::new("GROUP BY alias is not allowed before WINDOW")
                    );
                    self.pos += 1;
                    let (_, _, items) = self.parse_select_item_list("ScopeQL WINDOW")?;
                    let end = self.prev_end();
                    clauses.push(ScopeClause::Window {
                        partition_by: group_by.into_iter().map(|g| g.expr).collect(),
                        within_group: within_group.unwrap_or_default(),
                        items,
                        subqueries: Vec::new(),
                        span: Span {
                            start: clause_start,
                            end,
                        },
                    });
                } else {
                    ensure!(
                        within_group.is_none(),
                        FlockError::new(
                            "WITHIN GROUP ORDER BY must be followed by AGGREGATE or WINDOW"
                        )
                    );
                    let end = self.prev_end();
                    clauses.push(ScopeClause::Aggregate {
                        group_by,
                        group_by_has_modifiers,
                        within_group: Vec::new(),
                        items: Vec::new(),
                        span: Span {
                            start: clause_start,
                            end,
                        },
                    });
                }
            } else if self.eat_kw("DISTINCT") {
                if self.eat_kw("ON") {
                    let mut keys = Vec::new();
                    if self.eat_sym("(") {
                        loop {
                            keys.push(self.parse_expr()?);
                            if !self.eat_sym(",") {
                                break;
                            }
                        }
                        self.expect_sym(")")?;
                    } else {
                        loop {
                            keys.push(self.parse_expr()?);
                            if !self.eat_sym(",") {
                                break;
                            }
                        }
                    }
                    let by = if self.eat_kw("BY") {
                        self.parse_order_list()?
                    } else {
                        Vec::new()
                    };
                    let end = self.prev_end();
                    clauses.push(ScopeClause::DistinctOn {
                        keys,
                        by,
                        span: Span {
                            start: clause_start,
                            end,
                        },
                    });
                } else {
                    let end = self.prev_end();
                    clauses.push(ScopeClause::Distinct {
                        span: Span {
                            start: clause_start,
                            end,
                        },
                    });
                }
            } else if self.eat_kw("HAVING") {
                let expr = self.parse_expr()?;
                let end = self.prev_end();
                clauses.push(ScopeClause::Having {
                    expr,
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else if self.eat_kw("QUALIFY") {
                let expr = self.parse_expr()?;
                let end = self.prev_end();
                clauses.push(ScopeClause::Qualify {
                    expr,
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else if self.eat_kw("ORDER") {
                self.expect_kw("BY")?;
                let exprs = self.parse_order_list()?;
                let end = self.prev_end();
                clauses.push(ScopeClause::OrderBy {
                    exprs,
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else if self.eat_kw("LIMIT") {
                if !self.eat_kw("ALL") {
                    let _ = self.parse_expr()?;
                    if self.eat_sym(",") {
                        let _ = self.parse_expr()?;
                    }
                }
                if self.eat_kw("OFFSET") {
                    let _ = self.parse_expr()?;
                    let _ = self.eat_kw("ROW") || self.eat_kw("ROWS");
                }
                let end = self.prev_end();
                clauses.push(ScopeClause::Limit {
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else if self.eat_kw("OFFSET") {
                let _ = self.parse_expr()?;
                let _ = self.eat_kw("ROW") || self.eat_kw("ROWS");
                if self.eat_kw("LIMIT") && !self.eat_kw("ALL") {
                    let _ = self.parse_expr()?;
                }
                let end = self.prev_end();
                clauses.push(ScopeClause::Limit {
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else if self.eat_kw("FETCH") {
                if !self.eat_kw("FIRST") {
                    self.expect_kw("NEXT")?;
                }
                if !self.is_kw("ROW") && !self.is_kw("ROWS") && !self.is_kw("PERCENT") {
                    let _ = self.parse_expr()?;
                }
                let _ = self.eat_kw("PERCENT");
                if !self.eat_kw("ROW") {
                    self.expect_kw("ROWS")?;
                }
                if self.eat_kw("WITH") {
                    self.expect_kw("TIES")?;
                } else {
                    self.expect_kw("ONLY")?;
                }
                let end = self.prev_end();
                clauses.push(ScopeClause::Limit {
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else if self.eat_kw("TABLESAMPLE") {
                let _ = self.eat_kw("BERNOULLI")
                    || self.eat_kw("ROW")
                    || self.eat_kw("SYSTEM")
                    || self.eat_kw("BLOCK");
                self.expect_sym("(")?;
                let _ = self.parse_expr()?;
                let _ = self.eat_kw("PERCENT") || self.eat_kw("ROWS");
                self.expect_sym(")")?;
                if self.eat_kw("REPEATABLE") || self.eat_kw("SEED") {
                    self.expect_sym("(")?;
                    let _ = self.parse_expr()?;
                    self.expect_sym(")")?;
                }
                let end = self.prev_end();
                clauses.push(ScopeClause::Sample {
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else if self.eat_kw("SAMPLE") {
                let _ = self.parse_expr()?;
                if !self.eat_kw("PERCENT") {
                    self.expect_kw("ROWS")?;
                }
                if self.eat_kw("REPEATABLE") || self.eat_kw("SEED") {
                    self.expect_sym("(")?;
                    let _ = self.parse_expr()?;
                    self.expect_sym(")")?;
                }
                let end = self.prev_end();
                clauses.push(ScopeClause::Sample {
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else if self.eat_kw("SUMMARIZE") {
                let end = self.prev_end();
                clauses.push(ScopeClause::Summarize {
                    span: Span {
                        start: clause_start,
                        end,
                    },
                });
            } else {
                break;
            }
        }

        let end = self.prev_end();
        Ok(ScopePipeline {
            from,
            from_span: Span {
                start: from_start,
                end: from_end,
            },
            clauses,
            span: Span { start, end },
        })
    }

    fn parse_select_core(&mut self) -> Result<SelectCore> {
        let start = self.cur_start();
        self.expect_kw("SELECT")?;
        let mut distinct = false;
        let mut distinct_on = Vec::new();
        if self.eat_kw("DISTINCT") {
            distinct = true;
            if self.eat_kw("ON") {
                self.expect_sym("(")?;
                loop {
                    distinct_on.push(self.parse_expr()?);
                    if !self.eat_sym(",") {
                        break;
                    }
                }
                self.expect_sym(")")?;
            }
        } else {
            let _ = self.eat_kw("ALL");
        }

        // Reject `SELECT FROM ...` or empty projection list
        ensure!(
            self.peek().is_some()
                && !self.is_kw("FROM")
                && !self.is_kw("WHERE")
                && !self.is_sym(";"),
            FlockError::new("SELECT statement has an empty projection list")
        );

        let select_list_start = self.cur_start();
        let mut items = Vec::new();
        loop {
            items.push(self.parse_select_item()?);
            if !self.eat_sym(",") {
                break;
            }
        }
        let select_list_end = self.prev_end();

        let mut from = Vec::new();
        if self.eat_kw("FROM") {
            loop {
                from.push(self.parse_table_with_joins()?);
                if !self.eat_sym(",") {
                    break;
                }
            }
        }

        let where_clause = if self.eat_kw("WHERE") {
            let w_start = self.cur_start();
            let expr = self.parse_expr()?;
            let w_end = self.prev_end();
            Some((
                expr,
                Span {
                    start: w_start,
                    end: w_end,
                },
            ))
        } else {
            None
        };

        let mut group_by = Vec::new();
        let mut group_by_has_modifiers = false;
        if self.eat_kw("GROUP") {
            self.expect_kw("BY")?;
            if self.eat_kw("ALL") {
                group_by_has_modifiers = true;
            } else {
                loop {
                    if self.is_kw("ROLLUP") || self.is_kw("CUBE") {
                        group_by_has_modifiers = true;
                        self.pos += 1;
                        self.expect_sym("(")?;
                        if !self.is_sym(")") {
                            loop {
                                let _ = self.parse_expr()?;
                                if !self.eat_sym(",") {
                                    break;
                                }
                            }
                        }
                        self.expect_sym(")")?;
                    } else if self.is_kw("GROUPING")
                        && self.peek_at(1).is_some_and(|t| t.is_kw("SETS"))
                    {
                        group_by_has_modifiers = true;
                        self.pos += 2;
                        self.expect_sym("(")?;
                        self.skip_balanced_parens_inner()?;
                    } else {
                        let g_start = self.cur_start();
                        let expr = self.parse_expr()?;
                        let g_end = self.prev_end();
                        group_by.push((
                            expr,
                            Span {
                                start: g_start,
                                end: g_end,
                            },
                        ));
                    }
                    if !self.eat_sym(",") {
                        break;
                    }
                }
            }
        }

        let having = if self.eat_kw("HAVING") {
            Some(self.parse_expr()?)
        } else {
            None
        };

        let mut has_window_clause = false;
        let mut window_subqueries = Vec::new();
        if self.eat_kw("WINDOW") {
            has_window_clause = true;
            loop {
                let _name = self.parse_ident_text()?;
                self.expect_kw("AS")?;
                self.expect_sym("(")?;
                window_subqueries.extend(self.skip_window_parens_capturing_subqueries()?);
                if !self.eat_sym(",") {
                    break;
                }
            }
        }

        let mut has_qualify_clause = false;
        let mut qualify = None;
        if self.eat_kw("QUALIFY") {
            has_qualify_clause = true;
            qualify = Some(self.parse_expr()?);
        }

        let end = self.prev_end();
        Ok(SelectCore {
            distinct,
            distinct_on,
            select_list_start,
            select_list_end,
            items,
            from,
            where_clause,
            group_by,
            group_by_has_modifiers,
            having,
            has_window_clause,
            window_subqueries,
            has_qualify_clause,
            qualify,
            span: Span { start, end },
        })
    }

    fn parse_select_item(&mut self) -> Result<SelectItem> {
        if self.eat_sym("*") {
            return Ok(SelectItem::Wildcard);
        }
        // Check for `<qual>.*` or `<schema>.<table>.*`
        if let Some(qual) = self.try_parse_qualified_wildcard() {
            return Ok(SelectItem::QualifiedWildcard { qualifier: qual });
        }

        let raw_start = self.cur_start();
        let expr = self.parse_expr()?;
        let expr_end = self.prev_end();
        let alias = if self.eat_kw("AS") || self.peek_can_be_implicit_alias() {
            Some(self.parse_alias_ident()?)
        } else {
            None
        };
        let raw_end = self.prev_end();
        Ok(SelectItem::Expr {
            expr,
            expr_span: Span {
                start: raw_start,
                end: expr_end,
            },
            alias,
            raw_span: Span {
                start: raw_start,
                end: raw_end,
            },
        })
    }

    fn try_parse_qualified_wildcard(&mut self) -> Option<String> {
        let saved = self.pos;
        let mut parts = Vec::new();
        loop {
            let tok = self.peek()?;
            let ident = tok.as_ident_text()?.to_owned();
            parts.push(ident);
            self.pos += 1;
            if !self.eat_sym(".") {
                self.pos = saved;
                return None;
            }
            if self.eat_sym("*") {
                return Some(parts.join("."));
            }
        }
    }

    fn parse_one_join_clause(&mut self) -> Result<JoinClause> {
        let join_type = if self.eat_kw("JOIN") {
            JoinType::Inner
        } else if self.eat_kw("INNER") {
            self.expect_kw("JOIN")?;
            JoinType::Inner
        } else if self.eat_kw("ASOF") {
            let _ = self.eat_kw("LEFT") || self.eat_kw("INNER");
            let _ = self.eat_kw("OUTER");
            self.expect_kw("JOIN")?;
            JoinType::Asof
        } else if self.eat_kw("LEFT") {
            if self.eat_kw("ASOF") {
                self.expect_kw("JOIN")?;
                JoinType::Asof
            } else if self.eat_kw("SEMI") {
                self.expect_kw("JOIN")?;
                JoinType::Semi
            } else if self.eat_kw("ANTI") {
                self.expect_kw("JOIN")?;
                JoinType::Anti
            } else {
                let _ = self.eat_kw("OUTER");
                self.expect_kw("JOIN")?;
                JoinType::LeftOuter
            }
        } else if self.eat_kw("RIGHT") {
            if self.eat_kw("SEMI") {
                self.expect_kw("JOIN")?;
                JoinType::Semi
            } else if self.eat_kw("ANTI") {
                self.expect_kw("JOIN")?;
                JoinType::Anti
            } else {
                let _ = self.eat_kw("OUTER");
                self.expect_kw("JOIN")?;
                JoinType::RightOuter
            }
        } else if self.eat_kw("FULL") {
            let _ = self.eat_kw("OUTER");
            self.expect_kw("JOIN")?;
            JoinType::FullOuter
        } else if self.eat_kw("CROSS") {
            self.expect_kw("JOIN")?;
            JoinType::Cross
        } else if self.eat_kw("SEMI") {
            self.expect_kw("JOIN")?;
            JoinType::Semi
        } else if self.eat_kw("ANTI") {
            self.expect_kw("JOIN")?;
            JoinType::Anti
        } else if self.eat_kw("NATURAL") {
            let _ = self.eat_kw("INNER")
                || self.eat_kw("LEFT")
                || self.eat_kw("RIGHT")
                || self.eat_kw("FULL");
            let _ = self.eat_kw("OUTER");
            self.expect_kw("JOIN")?;
            JoinType::Natural
        } else {
            bail!(FlockError::new(format!(
                "expected JOIN clause, found `{}`",
                self.peek_display()
            )));
        };

        let right = self.parse_table_factor()?;
        let mut on_expr = None;
        let mut using_cols = Vec::new();
        if self.eat_kw("ON") {
            on_expr = Some(self.parse_expr()?);
        } else if self.eat_kw("USING") {
            self.expect_sym("(")?;
            loop {
                using_cols.push(self.parse_ident_text()?);
                if !self.eat_sym(",") {
                    break;
                }
            }
            self.expect_sym(")")?;
        }
        Ok(JoinClause {
            join_type,
            relation: right,
            on_expr,
            using_cols,
        })
    }

    fn parse_table_with_joins(&mut self) -> Result<TableWithJoins> {
        let relation = self.parse_table_factor()?;
        let mut joins = Vec::new();
        while self.starts_join_clause() {
            joins.push(self.parse_one_join_clause()?);
        }
        Ok(TableWithJoins { relation, joins })
    }

    fn parse_table_factor(&mut self) -> Result<TableFactor> {
        if self.eat_sym("(") {
            let query = self.parse_query()?;
            self.expect_sym(")")?;
            let alias = if self.eat_kw("AS") || self.peek_can_be_table_alias() {
                Some(self.parse_alias_ident()?)
            } else {
                None
            };
            return Ok(TableFactor::Subquery {
                query: Box::new(query),
                alias,
            });
        }

        let name_start = self.cur_start();
        if let Some(tok) = self.peek()
            && let TokenKind::Word(w) = &tok.kind
            && is_reserved_table_clause_kw(w)
        {
            bail!(FlockError::new(format!(
                "expected table name, found keyword `{w}`"
            )));
        }
        let mut parts = vec![self.parse_ident_text()?];
        while self.eat_sym(".") {
            parts.push(self.parse_ident_text()?);
        }
        let name_end = self.prev_end();
        let name = parts.join(".");

        // Optional GooseDB time travel: `AT (VERSION | TIMESTAMP | BRANCH | TAG => <expr>)`.
        let mut has_time_travel = false;
        if self.is_kw("AT") && self.peek_at(1).is_some_and(|t| t.is_sym("(")) {
            has_time_travel = true;
            self.time_travel_clauses += 1;
            self.pos += 2;
            let Some(kind) = ["VERSION", "TIMESTAMP", "BRANCH", "TAG"]
                .into_iter()
                .find(|kw| self.is_kw(kw))
            else {
                bail!(FlockError::new(format!(
                    "expected VERSION, TIMESTAMP, BRANCH, or TAG in `AT (...)` time travel for `{name}`, found `{}`",
                    self.peek_display()
                )));
            };
            self.pos += 1;
            if !self.eat_sym("=>") && !self.eat_sym("=") {
                bail!(FlockError::new(format!(
                    "expected `=>` after `AT ({kind}` for `{name}`, found `{}`",
                    self.peek_display()
                )));
            }
            let _ = self.parse_primary()?;
            self.expect_sym(")")?;
        } else if (self.is_kw("VERSION") || self.is_kw("TIMESTAMP"))
            && self.peek_at(1).is_some_and(|t| t.is_kw("AS"))
            && self.peek_at(2).is_some_and(|t| t.is_kw("OF"))
        {
            let kind = self.peek_display().to_ascii_uppercase();
            bail!(FlockError::new(format!(
                "`{kind} AS OF` is not supported for `{name}`; use GooseDB time travel `AT ({kind} => ...)`"
            )));
        }

        let mut alias = None;
        let mut alias_span = None;
        if self.eat_kw("AS") || self.peek_can_be_table_alias() {
            let a_start = self.cur_start();
            alias = Some(self.parse_alias_ident()?);
            alias_span = Some(Span {
                start: a_start,
                end: self.prev_end(),
            });
        }

        let full_end = self.prev_end();
        Ok(TableFactor::Table {
            name,
            name_span: Span {
                start: name_start,
                end: name_end,
            },
            alias,
            alias_span,
            full_span: Span {
                start: name_start,
                end: full_end,
            },
            has_time_travel,
        })
    }

    fn parse_ident_text(&mut self) -> Result<String> {
        let Some(tok) = self.peek() else {
            bail!(FlockError::new("expected identifier, found <eof>"));
        };
        if let Some(text) = tok.as_ident_text() {
            let out = text.to_owned();
            self.pos += 1;
            return Ok(out);
        }
        bail!(FlockError::new(format!(
            "expected identifier, found `{}`",
            self.peek_display()
        )))
    }

    fn parse_alias_ident(&mut self) -> Result<String> {
        self.parse_ident_text()
    }

    fn peek_can_be_implicit_alias(&self) -> bool {
        let Some(tok) = self.peek() else {
            return false;
        };
        if self.is_scope_sample_ahead() {
            return false;
        }
        match &tok.kind {
            TokenKind::QuotedIdent(_) => true,
            TokenKind::Word(w) => !is_reserved_clause_kw(w),
            _ => false,
        }
    }

    fn peek_can_be_table_alias(&self) -> bool {
        let Some(tok) = self.peek() else {
            return false;
        };
        if self.is_scope_sample_ahead() {
            return false;
        }
        match &tok.kind {
            TokenKind::QuotedIdent(_) => true,
            TokenKind::Word(w) => !is_reserved_table_clause_kw(w),
            _ => false,
        }
    }

    fn parse_expr(&mut self) -> Result<Expr> {
        self.parse_or()
    }

    fn parse_or(&mut self) -> Result<Expr> {
        let mut left = self.parse_and()?;
        while self.eat_kw("OR") {
            let right = self.parse_and()?;
            left = Expr::BinaryOp {
                op: BinaryOp::Or,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr> {
        let mut left = self.parse_not()?;
        while self.eat_kw("AND") {
            let right = self.parse_not()?;
            left = Expr::BinaryOp {
                op: BinaryOp::And,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> Result<Expr> {
        if self.eat_kw("NOT") {
            let expr = self.parse_not()?;
            return Ok(Expr::UnaryOp {
                expr: Box::new(expr),
            });
        }
        self.parse_comparison()
    }

    fn parse_comparison(&mut self) -> Result<Expr> {
        let mut expr = self.parse_additive()?;
        loop {
            if self.eat_kw("IS") {
                let _neg = self.eat_kw("NOT");
                if self.eat_kw("NULL") || self.eat_kw("TRUE") || self.eat_kw("FALSE") {
                    expr = Expr::IsNull {
                        expr: Box::new(expr),
                    };
                    continue;
                }
                if self.eat_kw("DISTINCT") {
                    self.expect_kw("FROM")?;
                    let right = self.parse_additive()?;
                    expr = Expr::IsDistinctFrom {
                        left: Box::new(expr),
                        right: Box::new(right),
                    };
                    continue;
                }
                bail!(FlockError::new(format!(
                    "expected NULL, TRUE, FALSE, or DISTINCT FROM after IS, found `{}`",
                    self.peek_display()
                )));
            }

            let negated = self.is_kw("NOT")
                && self.peek_at(1).is_some_and(|t| {
                    t.is_kw("IN")
                        || t.is_kw("BETWEEN")
                        || t.is_kw("LIKE")
                        || t.is_kw("ILIKE")
                        || t.is_kw("SIMILAR")
                });
            if negated {
                self.pos += 1;
            }

            if self.eat_kw("IN") {
                self.expect_sym("(")?;
                if self.is_kw("SELECT") || self.is_kw("FROM") || self.is_kw("WITH") {
                    let q = self.parse_query()?;
                    self.expect_sym(")")?;
                    expr = Expr::InSubquery {
                        expr: Box::new(expr),
                        query: Box::new(q),
                    };
                } else {
                    let mut list = Vec::new();
                    if !self.is_sym(")") {
                        loop {
                            list.push(self.parse_expr()?);
                            if !self.eat_sym(",") {
                                break;
                            }
                        }
                    }
                    self.expect_sym(")")?;
                    expr = Expr::InList {
                        expr: Box::new(expr),
                        list,
                    };
                }
                continue;
            }
            if self.eat_kw("BETWEEN") {
                let low = self.parse_additive()?;
                self.expect_kw("AND")?;
                let high = self.parse_additive()?;
                expr = Expr::Between {
                    expr: Box::new(expr),
                    low: Box::new(low),
                    high: Box::new(high),
                };
                continue;
            }
            if self.eat_kw("LIKE") || self.eat_kw("ILIKE") {
                let pattern = self.parse_additive()?;
                let escape = if self.eat_kw("ESCAPE") {
                    Some(Box::new(self.parse_additive()?))
                } else {
                    None
                };
                expr = Expr::Like {
                    expr: Box::new(expr),
                    pattern: Box::new(pattern),
                    escape,
                };
                continue;
            }

            let op = if self.eat_sym("=") {
                BinaryOp::Eq
            } else if self.eat_sym("<>") || self.eat_sym("!=") {
                BinaryOp::NotEq
            } else if self.eat_sym("<=") {
                BinaryOp::LtEq
            } else if self.eat_sym(">=") {
                BinaryOp::GtEq
            } else if self.eat_sym("<") {
                BinaryOp::Lt
            } else if self.eat_sym(">") {
                BinaryOp::Gt
            } else if self.eat_sym("<=>") {
                let right = self.parse_additive()?;
                expr = Expr::IsDistinctFrom {
                    left: Box::new(expr),
                    right: Box::new(right),
                };
                continue;
            } else {
                break;
            };
            let right = self.parse_additive()?;
            expr = Expr::BinaryOp {
                op,
                left: Box::new(expr),
                right: Box::new(right),
            };
        }
        Ok(expr)
    }

    fn parse_additive(&mut self) -> Result<Expr> {
        let mut left = self.parse_multiplicative()?;
        loop {
            let op = if self.eat_sym("+") {
                BinaryOp::Add
            } else if self.eat_sym("-") {
                BinaryOp::Sub
            } else if self.eat_sym("||") {
                BinaryOp::Concat
            } else {
                break;
            };
            let right = self.parse_multiplicative()?;
            left = Expr::BinaryOp {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_multiplicative(&mut self) -> Result<Expr> {
        let mut left = self.parse_unary()?;
        loop {
            let op = if self.eat_sym("*") {
                BinaryOp::Mul
            } else if self.eat_sym("/") {
                BinaryOp::Div
            } else if self.eat_sym("%") {
                BinaryOp::Mod
            } else if self.eat_sym("&")
                || self.eat_sym("|")
                || self.eat_sym("^")
                || self.eat_sym("->")
                || self.eat_sym("->>")
            {
                BinaryOp::Other
            } else {
                break;
            };
            let right = self.parse_unary()?;
            left = Expr::BinaryOp {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<Expr> {
        if self.eat_sym("-") || self.eat_sym("+") || self.eat_sym("~") {
            let expr = self.parse_unary()?;
            return Ok(Expr::UnaryOp {
                expr: Box::new(expr),
            });
        }
        let mut expr = self.parse_primary()?;
        while self.eat_sym("::") {
            let is_float = self.parse_data_type()?;
            expr = Expr::Cast {
                expr: Box::new(expr),
                is_float,
            };
        }
        Ok(expr)
    }

    fn parse_primary(&mut self) -> Result<Expr> {
        if self.eat_kw("NULL") || self.eat_kw("TRUE") || self.eat_kw("FALSE") {
            return Ok(Expr::Literal);
        }
        if self.eat_kw("INTERVAL") {
            let _ = self.next();
            if self.peek().is_some_and(|t| {
                matches!(&t.kind, TokenKind::Word(w) if matches!(
                    w.to_ascii_uppercase().as_str(),
                    "YEAR" | "YEARS" | "MONTH" | "MONTHS" | "DAY" | "DAYS" | "HOUR" | "HOURS"
                    | "MINUTE" | "MINUTES" | "SECOND" | "SECONDS" | "MILLISECOND" | "MILLISECONDS"
                ))
            }) {
                self.pos += 1;
            }
            return Ok(Expr::Literal);
        }
        if (self.is_kw("DATE") || self.is_kw("TIME") || self.is_kw("TIMESTAMP"))
            && self
                .peek_at(1)
                .is_some_and(|t| matches!(t.kind, TokenKind::StringLit(_)))
        {
            self.pos += 2;
            return Ok(Expr::Literal);
        }
        if self.eat_kw("CASE") {
            let operand = if !self.is_kw("WHEN") {
                Some(Box::new(self.parse_expr()?))
            } else {
                None
            };
            let mut branches = Vec::new();
            while self.eat_kw("WHEN") {
                let cond = self.parse_expr()?;
                self.expect_kw("THEN")?;
                let result = self.parse_expr()?;
                branches.push((cond, result));
            }
            ensure!(
                !branches.is_empty(),
                FlockError::new("CASE expression requires at least one WHEN branch")
            );
            let else_expr = if self.eat_kw("ELSE") {
                Some(Box::new(self.parse_expr()?))
            } else {
                None
            };
            self.expect_kw("END")?;
            return Ok(Expr::Case {
                operand,
                branches,
                else_expr,
            });
        }
        if self.eat_kw("CAST") || self.eat_kw("TRY_CAST") {
            self.expect_sym("(")?;
            let expr = self.parse_expr()?;
            self.expect_kw("AS")?;
            let is_float = self.parse_data_type()?;
            self.expect_sym(")")?;
            return Ok(Expr::Cast {
                expr: Box::new(expr),
                is_float,
            });
        }
        if self.eat_kw("EXISTS") {
            self.expect_sym("(")?;
            let query = self.parse_query()?;
            self.expect_sym(")")?;
            return Ok(Expr::Exists {
                query: Box::new(query),
            });
        }
        if self.eat_kw("EXTRACT") {
            self.expect_sym("(")?;
            let _part = self.parse_ident_text()?;
            self.expect_kw("FROM")?;
            let expr = self.parse_expr()?;
            self.expect_sym(")")?;
            return Ok(Expr::Function {
                name: "EXTRACT".to_owned(),
                args: vec![FuncArg::Expr(expr)],
                order_by: Vec::new(),
                distinct: false,
                filter: None,
                over: false,
                window_spec: None,
            });
        }
        if self.eat_sym("(") {
            if self.is_kw("SELECT") || self.is_kw("FROM") || self.is_kw("WITH") {
                let q = self.parse_query()?;
                self.expect_sym(")")?;
                return Ok(Expr::Subquery(Box::new(q)));
            }
            let inner = self.parse_expr()?;
            if self.eat_sym(",") {
                // Tuple expression `(a, b, ...)`
                let mut list = vec![inner];
                loop {
                    list.push(self.parse_expr()?);
                    if !self.eat_sym(",") {
                        break;
                    }
                }
                self.expect_sym(")")?;
                return Ok(Expr::InList {
                    expr: Box::new(Expr::Literal),
                    list,
                });
            }
            self.expect_sym(")")?;
            return Ok(Expr::Nested(Box::new(inner)));
        }

        let Some(tok) = self.peek().cloned() else {
            bail!(FlockError::new("unexpected end of SQL expression"));
        };
        match tok.kind {
            TokenKind::Number(ref raw) => {
                let is_float = raw.contains('.') || raw.contains('e') || raw.contains('E');
                self.pos += 1;
                if is_float {
                    Ok(Expr::FloatLiteral)
                } else {
                    Ok(Expr::Literal)
                }
            }
            TokenKind::StringLit(_) => {
                self.pos += 1;
                Ok(Expr::Literal)
            }
            TokenKind::Word(ref w)
                if is_disallowed_expr_start_kw(w)
                    && !(matches!(w.to_ascii_uppercase().as_str(), "LEFT" | "RIGHT")
                        && self.peek_at(1).is_some_and(|t| t.is_sym("("))) =>
            {
                bail!(FlockError::new(format!(
                    "unexpected SQL keyword `{w}` in expression"
                )))
            }
            TokenKind::Word(_) | TokenKind::QuotedIdent(_) => {
                let first = self.parse_ident_text()?;
                // Function call: `name(...)`
                if self.eat_sym("(") {
                    let mut distinct = false;
                    let mut args = Vec::new();
                    let mut order_by = Vec::new();
                    if !self.is_sym(")") {
                        if self.eat_kw("DISTINCT") {
                            distinct = true;
                        } else {
                            let _ = self.eat_kw("ALL");
                        }
                        loop {
                            if self.eat_sym("*") {
                                args.push(FuncArg::Wildcard);
                            } else {
                                args.push(FuncArg::Expr(self.parse_expr()?));
                            }
                            if self.eat_kw("ORDER") {
                                self.expect_kw("BY")?;
                                loop {
                                    order_by.push(self.parse_expr()?);
                                    let _ = self.eat_kw("ASC") || self.eat_kw("DESC");
                                    if self.eat_kw("NULLS")
                                        && !(self.eat_kw("FIRST") || self.eat_kw("LAST"))
                                    {
                                        bail!(FlockError::new(
                                            "expected FIRST or LAST after NULLS"
                                        ));
                                    }
                                    if !self.eat_sym(",") {
                                        break;
                                    }
                                }
                            }
                            if !self.eat_sym(",") {
                                break;
                            }
                        }
                    }
                    self.expect_sym(")")?;

                    let mut filter = None;
                    if self.eat_kw("FILTER") {
                        self.expect_sym("(")?;
                        self.expect_kw("WHERE")?;
                        filter = Some(Box::new(self.parse_expr()?));
                        self.expect_sym(")")?;
                    }

                    let mut over = false;
                    let mut window_spec = None;
                    if self.eat_kw("OVER") {
                        over = true;
                        if self.eat_sym("(") {
                            let paren_start = self.pos;
                            let parsed_spec: Result<WindowSpec> = (|| {
                                let mut partition_by = Vec::new();
                                let mut win_order_by = Vec::new();
                                if self.is_kw("PARTITION")
                                    && self.peek_at(1).is_some_and(|t| t.is_kw("BY"))
                                {
                                    self.pos += 2;
                                    loop {
                                        partition_by.push(self.parse_expr()?);
                                        if !self.eat_sym(",") {
                                            break;
                                        }
                                    }
                                }
                                if self.is_kw("ORDER")
                                    && self.peek_at(1).is_some_and(|t| t.is_kw("BY"))
                                {
                                    self.pos += 2;
                                    loop {
                                        win_order_by.push(self.parse_expr()?);
                                        let _ = self.eat_kw("ASC") || self.eat_kw("DESC");
                                        if self.eat_kw("NULLS")
                                            && !(self.eat_kw("FIRST") || self.eat_kw("LAST"))
                                        {
                                            bail!(FlockError::new(
                                                "expected FIRST or LAST after NULLS"
                                            ));
                                        }
                                        if !self.eat_sym(",") {
                                            break;
                                        }
                                    }
                                }
                                let (has_unparsed_clauses, extra_subqueries) = if self.eat_sym(")")
                                {
                                    (false, Vec::new())
                                } else {
                                    (true, self.skip_window_parens_capturing_subqueries()?)
                                };
                                Ok(WindowSpec {
                                    partition_by,
                                    order_by: win_order_by,
                                    has_unparsed_clauses,
                                    extra_subqueries,
                                })
                            })();
                            window_spec = Some(match parsed_spec {
                                Ok(spec) => spec,
                                Err(_) => {
                                    self.pos = paren_start;
                                    let extra_subqueries =
                                        self.skip_window_parens_capturing_subqueries()?;
                                    WindowSpec {
                                        partition_by: Vec::new(),
                                        order_by: Vec::new(),
                                        has_unparsed_clauses: true,
                                        extra_subqueries,
                                    }
                                }
                            });
                        } else {
                            let _win_name = self.parse_ident_text()?;
                            window_spec = Some(WindowSpec {
                                partition_by: Vec::new(),
                                order_by: Vec::new(),
                                has_unparsed_clauses: true,
                                extra_subqueries: Vec::new(),
                            });
                        }
                    }

                    return Ok(Expr::Function {
                        name: first,
                        args,
                        order_by,
                        distinct,
                        filter,
                        over,
                        window_spec,
                    });
                }

                // Qualified column identifier `a.b.c`
                let mut parts = vec![first];
                while self.eat_sym(".") {
                    parts.push(self.parse_ident_text()?);
                }
                Ok(Expr::Ident(parts))
            }
            TokenKind::Symbol(ref s) => bail!(FlockError::new(format!(
                "unexpected SQL token `{s}` in expression"
            ))),
        }
    }

    fn parse_data_type(&mut self) -> Result<bool> {
        let base = self.parse_ident_text()?;
        let is_float = matches!(
            base.to_ascii_uppercase().as_str(),
            "FLOAT"
                | "FLOAT4"
                | "FLOAT8"
                | "DOUBLE"
                | "REAL"
                | "BINARY_FLOAT"
                | "BINARY_DOUBLE"
                | "F32"
                | "F64"
        );
        // Multi-word SQL types like `DOUBLE PRECISION`, `CHARACTER VARYING`, `TIMESTAMP WITH TIME
        // ZONE`
        while self.is_kw("PRECISION")
            || self.is_kw("VARYING")
            || self.is_kw("WITHOUT")
            || self.is_kw("WITH")
            || self.is_kw("TIME")
            || self.is_kw("ZONE")
        {
            self.pos += 1;
        }
        if self.eat_sym("(") {
            self.skip_balanced_parens_inner()?;
        }
        Ok(is_float)
    }

    fn skip_balanced_parens_inner(&mut self) -> Result<()> {
        let mut depth = 1usize;
        while depth > 0 {
            let Some(tok) = self.next() else {
                bail!(FlockError::new("unterminated `(` in SQL expression"));
            };
            if tok.is_sym("(") {
                depth += 1;
            } else if tok.is_sym(")") {
                depth -= 1;
            }
        }
        Ok(())
    }

    fn skip_window_parens_capturing_subqueries(&mut self) -> Result<Vec<Query>> {
        let mut subqueries = Vec::new();
        let mut depth = 1usize;
        while depth > 0 {
            let Some(tok) = self.next() else {
                bail!(FlockError::new("unterminated `(` in SQL window clause"));
            };
            if tok.is_sym("(") {
                if self.is_kw("SELECT") || self.is_kw("FROM") || self.is_kw("WITH") {
                    subqueries.push(self.parse_query()?);
                    self.expect_sym(")")?;
                } else {
                    depth += 1;
                }
            } else if tok.is_sym(")") {
                depth -= 1;
            }
        }
        Ok(subqueries)
    }
}

fn is_reserved_clause_kw(w: &str) -> bool {
    matches!(
        w.to_ascii_uppercase().as_str(),
        "FROM"
            | "WHERE"
            | "SELECT"
            | "GROUP"
            | "WITHIN"
            | "AGGREGATE"
            | "HAVING"
            | "ORDER"
            | "LIMIT"
            | "OFFSET"
            | "FETCH"
            | "UNION"
            | "INTERSECT"
            | "EXCEPT"
            | "WINDOW"
            | "QUALIFY"
            | "DISTINCT"
            | "SUMMARIZE"
            | "TABLESAMPLE"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "FULL"
            | "CROSS"
            | "NATURAL"
            | "SEMI"
            | "ANTI"
            | "ASOF"
            | "INTO"
            | "FOR"
    )
}

fn is_reserved_table_clause_kw(w: &str) -> bool {
    is_reserved_clause_kw(w)
        || matches!(
            w.to_ascii_uppercase().as_str(),
            "JOIN"
                | "INNER"
                | "LEFT"
                | "RIGHT"
                | "FULL"
                | "OUTER"
                | "CROSS"
                | "NATURAL"
                | "SEMI"
                | "ANTI"
                | "ON"
                | "USING"
                | "VERSION"
                | "TIMESTAMP"
                | "SET"
                | "VALUES"
        )
}

fn is_disallowed_expr_start_kw(w: &str) -> bool {
    matches!(
        w.to_ascii_uppercase().as_str(),
        "FROM"
            | "WHERE"
            | "GROUP"
            | "HAVING"
            | "ORDER"
            | "LIMIT"
            | "OFFSET"
            | "FETCH"
            | "UNION"
            | "INTERSECT"
            | "EXCEPT"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "FULL"
            | "ON"
            | "SELECT"
            | "DELETE"
            | "INSERT"
            | "UPDATE"
            | "DROP"
            | "CREATE"
            | "ALTER"
    )
}

/// Parsed header of a `CREATE [OR REPLACE] VIEW <name>` declaration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ViewHeader {
    pub name: String,
    pub or_replace: bool,
}

/// Parses and validates the header portion (before `AS`) of a
/// `CREATE [OR REPLACE] VIEW <name>` statement.
pub(crate) fn parse_view_header(header: &str) -> Result<ViewHeader> {
    let mut parser = Parser::new(header)?;
    ensure!(
        !parser.tokens.is_empty(),
        FlockError::new("empty CREATE VIEW header")
    );
    parser.expect_kw("CREATE")?;
    let or_replace = if parser.eat_kw("OR") {
        parser.expect_kw("REPLACE")?;
        true
    } else {
        false
    };
    if parser.is_kw("TEMP") || parser.is_kw("TEMPORARY") {
        let kw = parser.peek_display();
        bail!(FlockError::new(format!(
            "unsupported clause `{kw}` in CREATE VIEW; only persistent views are supported"
        )));
    }
    if parser.is_kw("MATERIALIZED") {
        bail!(FlockError::new(
            "unsupported clause `MATERIALIZED` in CREATE VIEW; use CREATE FLOW TABLE instead"
        ));
    }
    parser.expect_kw("VIEW")?;
    ensure!(
        parser.peek().is_some(),
        FlockError::new("missing view name in CREATE VIEW")
    );
    if parser.is_kw("IF") && parser.peek_at(1).is_some_and(|t| t.is_kw("NOT")) {
        bail!(FlockError::new(
            "unsupported clause `IF NOT EXISTS` in CREATE VIEW; use CREATE OR REPLACE VIEW"
        ));
    }
    let mut parts = vec![parser.parse_ident_text()?];
    while parser.eat_sym(".") {
        parts.push(parser.parse_ident_text()?);
    }
    let name = parts.join(".");
    if parser.peek().is_some() {
        bail!(FlockError::new(format!(
            "unsupported clause `{}` in CREATE VIEW `{name}`",
            parser.peek_display()
        )));
    }
    Ok(ViewHeader { name, or_replace })
}

/// Parses and strictly validates a single read-only SQL `SELECT` or ScopeQL
/// `FROM ...` pipeline query (including `WITH ...` and set operations). Rejects
/// DML/DDL, malformed syntax, empty projections, unbalanced parens, `|>`, and
/// trailing tokens.
///
/// Preserves exact byte spans relative to `sql` (without pre-trimming) so callers can
/// slice `&sql[query.span.start..query.span.end]` to strip trailing `;` and comments safely.
pub fn parse_select_query(sql: &str) -> Result<Query> {
    let mut parser = Parser::new(sql)?;
    ensure!(
        !parser.tokens.is_empty(),
        FlockError::new("empty SQL query")
    );
    // Top-level statement MUST begin with SELECT, FROM (ScopeQL), WITH, or `(`
    let first_ok = parser.is_kw("SELECT")
        || parser.is_kw("FROM")
        || parser.is_kw("WITH")
        || parser.is_sym("(");
    ensure!(
        first_ok,
        FlockError::new(format!(
            "SQL query must be a SELECT or ScopeQL FROM statement, found `{}`",
            parser.peek_display()
        ))
    );
    let query = parser.parse_query()?;
    // Reject legacy `|>` pipe delimiters with a clear GooseDB-aligned error.
    if parser.is_sym("|")
        && let (Some(bar), Some(gt)) = (parser.peek(), parser.peek_at(1))
        && gt.is_sym(">")
        && bar.span.end == gt.span.start
    {
        bail!(FlockError::new(
            "Unexpected '|>'; chain ScopeQL pipeline clauses directly without '|>' (for example: FROM tbl WHERE ... AGGREGATE ...)"
        ));
    }
    // Allow at most one trailing semicolon (ignoring trailing trivia/comments stripped by lexer).
    let _ = parser.eat_sym(";");
    ensure!(
        parser.peek().is_none(),
        FlockError::new(format!(
            "unexpected trailing SQL token `{}`",
            parser.peek_display()
        ))
    );
    Ok(query)
}

/// Parses a `SELECT` query and returns the exact normalized SQL substring (stripped of
/// leading/trailing whitespace, trailing `;`, and trailing comments) paired with its freshly
/// parsed AST whose byte spans are 0-based into that substring.
pub fn slice_select_query_sql(sql: &str) -> Result<(&str, Query)> {
    let raw = parse_select_query(sql)?;
    ensure!(
        raw.span.start <= raw.span.end && raw.span.end <= sql.len(),
        FlockError::new("invalid parsed SQL query span")
    );
    let clean = &sql[raw.span.start..raw.span.end];
    let parsed = parse_select_query(clean)?;
    Ok((clean, parsed))
}

/// Validates a standalone SQL boolean expression (used for `CHECK`/`ASSERT` predicates).
pub fn validate_predicate_expr(sql: &str) -> Result<()> {
    let trimmed = sql.trim();
    ensure!(
        !trimmed.is_empty(),
        FlockError::new("empty quality predicate")
    );
    let mut parser = Parser::new(trimmed)?;
    let _expr = parser.parse_expr()?;
    ensure!(
        parser.peek().is_none(),
        FlockError::new(format!(
            "unexpected trailing token `{}` in quality predicate",
            parser.peek_display()
        ))
    );
    Ok(())
}

/// Extracts all referenced table sources from a parsed [`Query`], excluding
/// locally defined CTE names.
pub fn extract_sources_from_query(query: &Query) -> Vec<SourceReference> {
    let mut cte_names: Vec<String> = Vec::new();
    let mut out = Vec::new();
    collect_query_sources(query, &mut cte_names, &mut out);
    out
}

fn collect_query_sources(
    query: &Query,
    cte_names: &mut Vec<String>,
    out: &mut Vec<SourceReference>,
) {
    let base_len = cte_names.len();
    for cte in &query.ctes {
        collect_query_sources(&cte.query, cte_names, out);
        cte_names.push(cte.name.to_ascii_lowercase());
    }
    collect_set_expr_sources(&query.body, cte_names, out);
    for expr in &query.order_by {
        collect_expr_sources(expr, cte_names, out);
    }
    cte_names.truncate(base_len);
}

fn collect_set_expr_sources(expr: &SetExpr, cte_names: &[String], out: &mut Vec<SourceReference>) {
    match expr {
        SetExpr::Select(sel) => {
            for e in &sel.distinct_on {
                collect_expr_sources(e, cte_names, out);
            }
            for item in &sel.items {
                if let SelectItem::Expr { expr, .. } = item {
                    collect_expr_sources(expr, cte_names, out);
                }
            }
            for twj in &sel.from {
                collect_table_factor_sources(&twj.relation, cte_names, out);
                for join in &twj.joins {
                    collect_table_factor_sources(&join.relation, cte_names, out);
                    if let Some(on_expr) = &join.on_expr {
                        collect_expr_sources(on_expr, cte_names, out);
                    }
                }
            }
            if let Some((where_expr, _)) = &sel.where_clause {
                collect_expr_sources(where_expr, cte_names, out);
            }
            for (group_expr, _) in &sel.group_by {
                collect_expr_sources(group_expr, cte_names, out);
            }
            if let Some(having_expr) = &sel.having {
                collect_expr_sources(having_expr, cte_names, out);
            }
            for q in &sel.window_subqueries {
                let mut nested = cte_names.to_vec();
                collect_query_sources(q, &mut nested, out);
            }
            if let Some(qualify_expr) = &sel.qualify {
                collect_expr_sources(qualify_expr, cte_names, out);
            }
        }
        SetExpr::ScopePipeline(pipe) => {
            for twj in &pipe.from {
                collect_table_factor_sources(&twj.relation, cte_names, out);
                for join in &twj.joins {
                    collect_table_factor_sources(&join.relation, cte_names, out);
                    if let Some(on_expr) = &join.on_expr {
                        collect_expr_sources(on_expr, cte_names, out);
                    }
                }
            }
            for clause in &pipe.clauses {
                match clause {
                    ScopeClause::Where { expr, .. }
                    | ScopeClause::Having { expr, .. }
                    | ScopeClause::Qualify { expr, .. } => {
                        collect_expr_sources(expr, cte_names, out);
                    }
                    ScopeClause::Select {
                        distinct_on, items, ..
                    } => {
                        for e in distinct_on {
                            collect_expr_sources(e, cte_names, out);
                        }
                        for item in items {
                            if let SelectItem::Expr { expr, .. } = item {
                                collect_expr_sources(expr, cte_names, out);
                            }
                        }
                    }
                    ScopeClause::Join { join, .. } => {
                        collect_table_factor_sources(&join.relation, cte_names, out);
                        if let Some(on_expr) = &join.on_expr {
                            collect_expr_sources(on_expr, cte_names, out);
                        }
                    }
                    ScopeClause::Aggregate {
                        group_by,
                        within_group,
                        items,
                        ..
                    } => {
                        for g in group_by {
                            collect_expr_sources(&g.expr, cte_names, out);
                        }
                        for e in within_group {
                            collect_expr_sources(e, cte_names, out);
                        }
                        for item in items {
                            if let SelectItem::Expr { expr, .. } = item {
                                collect_expr_sources(expr, cte_names, out);
                            }
                        }
                    }
                    ScopeClause::Window {
                        partition_by,
                        within_group,
                        items,
                        subqueries,
                        ..
                    } => {
                        for e in partition_by.iter().chain(within_group) {
                            collect_expr_sources(e, cte_names, out);
                        }
                        for item in items {
                            if let SelectItem::Expr { expr, .. } = item {
                                collect_expr_sources(expr, cte_names, out);
                            }
                        }
                        for q in subqueries {
                            let mut nested = cte_names.to_vec();
                            collect_query_sources(q, &mut nested, out);
                        }
                    }
                    ScopeClause::DistinctOn { keys, by, .. } => {
                        for e in keys.iter().chain(by) {
                            collect_expr_sources(e, cte_names, out);
                        }
                    }
                    ScopeClause::OrderBy { exprs, .. } => {
                        for e in exprs {
                            collect_expr_sources(e, cte_names, out);
                        }
                    }
                    ScopeClause::Distinct { .. }
                    | ScopeClause::Limit { .. }
                    | ScopeClause::Sample { .. }
                    | ScopeClause::Summarize { .. } => {}
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            collect_set_expr_sources(left, cte_names, out);
            collect_set_expr_sources(right, cte_names, out);
        }
        SetExpr::Query(q) => {
            let mut nested = cte_names.to_vec();
            collect_query_sources(q, &mut nested, out);
        }
    }
}

fn collect_expr_sources(expr: &Expr, cte_names: &[String], out: &mut Vec<SourceReference>) {
    match expr {
        Expr::Ident(_) | Expr::Literal | Expr::FloatLiteral => {}
        Expr::UnaryOp { expr }
        | Expr::Cast { expr, .. }
        | Expr::IsNull { expr }
        | Expr::Nested(expr) => collect_expr_sources(expr, cte_names, out),
        Expr::BinaryOp { left, right, .. } | Expr::IsDistinctFrom { left, right } => {
            collect_expr_sources(left, cte_names, out);
            collect_expr_sources(right, cte_names, out);
        }
        Expr::Function {
            args,
            order_by,
            filter,
            window_spec,
            ..
        } => {
            for arg in args {
                if let FuncArg::Expr(e) = arg {
                    collect_expr_sources(e, cte_names, out);
                }
            }
            for e in order_by {
                collect_expr_sources(e, cte_names, out);
            }
            if let Some(f) = filter {
                collect_expr_sources(f, cte_names, out);
            }
            if let Some(w) = window_spec {
                for e in w.partition_by.iter().chain(&w.order_by) {
                    collect_expr_sources(e, cte_names, out);
                }
                for q in &w.extra_subqueries {
                    let mut nested = cte_names.to_vec();
                    collect_query_sources(q, &mut nested, out);
                }
            }
        }
        Expr::Like {
            expr,
            pattern,
            escape,
        } => {
            collect_expr_sources(expr, cte_names, out);
            collect_expr_sources(pattern, cte_names, out);
            if let Some(esc) = escape {
                collect_expr_sources(esc, cte_names, out);
            }
        }
        Expr::Case {
            operand,
            branches,
            else_expr,
        } => {
            if let Some(op) = operand {
                collect_expr_sources(op, cte_names, out);
            }
            for (w, t) in branches {
                collect_expr_sources(w, cte_names, out);
                collect_expr_sources(t, cte_names, out);
            }
            if let Some(el) = else_expr {
                collect_expr_sources(el, cte_names, out);
            }
        }
        Expr::Between { expr, low, high } => {
            collect_expr_sources(expr, cte_names, out);
            collect_expr_sources(low, cte_names, out);
            collect_expr_sources(high, cte_names, out);
        }
        Expr::InList { expr, list } => {
            collect_expr_sources(expr, cte_names, out);
            for item in list {
                collect_expr_sources(item, cte_names, out);
            }
        }
        Expr::InSubquery { expr, query } => {
            collect_expr_sources(expr, cte_names, out);
            let mut nested = cte_names.to_vec();
            collect_query_sources(query, &mut nested, out);
        }
        Expr::Exists { query } | Expr::Subquery(query) => {
            let mut nested = cte_names.to_vec();
            collect_query_sources(query, &mut nested, out);
        }
    }
}

fn collect_table_factor_sources(
    factor: &TableFactor,
    cte_names: &[String],
    out: &mut Vec<SourceReference>,
) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            if !cte_names.iter().any(|c| c.eq_ignore_ascii_case(name)) {
                out.push(SourceReference {
                    table: name.clone(),
                    alias: alias.clone(),
                });
            }
        }
        TableFactor::Subquery { query, .. } => {
            let mut nested = cte_names.to_vec();
            collect_query_sources(query, &mut nested, out);
        }
    }
}

fn full_only(reason: impl Into<String>) -> IvmCapability {
    IvmCapability {
        kind: QueryKind::FullOnly,
        incremental_supported: false,
        fallback_reason: Some(reason.into()),
    }
}

/// Strictly classifies a parsed [`Query`] AST for IVM capability.
/// Any operator whose exact Z-set semantics are not proven incremental
/// fails closed to [`QueryKind::FullOnly`].
pub fn classify_query_ast(query: &Query) -> IvmCapability {
    if query.references_time_travel {
        return full_only(
            "explicit AT (...) time travel reads a fixed historical snapshot; degrades to FULL refresh",
        );
    }
    if query.has_with {
        return full_only("CTE (WITH) queries degrade to FULL refresh");
    }
    if query.has_limit_or_offset {
        return full_only(
            "global LIMIT/OFFSET/FETCH is non-retractable and degrades to FULL refresh",
        );
    }
    if query.order_by.iter().any(|e| {
        e.contains_subquery()
            || e.contains_window()
            || e.contains_volatile()
            || e.contains_float_expr()
    }) {
        return full_only(
            "ORDER BY subqueries, windows, volatile, or floating-point expressions degrade to FULL refresh",
        );
    }

    match &query.body {
        SetExpr::Query(_) => full_only("parenthesized top-level queries degrade to FULL refresh"),
        SetExpr::SetOperation { op, all, .. } => {
            if *op != SetOpKind::Union || !*all {
                return full_only(
                    "set operations other than UNION ALL require multiplicity tracking; degrade to FULL refresh",
                );
            }
            let mut branches = Vec::new();
            if !collect_union_all_branches(&query.body, &mut branches) {
                return full_only(
                    "mixed set operations degrade to FULL refresh; use plain UNION ALL for IVM",
                );
            }
            for branch in branches {
                let cap = match branch {
                    UnionBranch::Select(sel) => classify_select_core(sel),
                    UnionBranch::Scope(pipe) => classify_scope_pipeline(pipe),
                };
                if cap.kind != QueryKind::SelectFilter {
                    return full_only(cap.fallback_reason.unwrap_or_else(|| {
                        "UNION ALL branches with joins or aggregates degrade to FULL refresh".into()
                    }));
                }
            }
            IvmCapability {
                kind: QueryKind::UnionAll,
                incremental_supported: true,
                fallback_reason: None,
            }
        }
        SetExpr::Select(sel) => classify_select_core(sel),
        SetExpr::ScopePipeline(pipe) => classify_scope_pipeline(pipe),
    }
}

enum UnionBranch<'a> {
    Select(&'a SelectCore),
    Scope(&'a ScopePipeline),
}

fn collect_union_all_branches<'a>(expr: &'a SetExpr, out: &mut Vec<UnionBranch<'a>>) -> bool {
    match expr {
        SetExpr::Select(sel) => {
            out.push(UnionBranch::Select(sel));
            true
        }
        SetExpr::ScopePipeline(pipe) => {
            out.push(UnionBranch::Scope(pipe));
            true
        }
        SetExpr::SetOperation {
            op: SetOpKind::Union,
            all: true,
            left,
            right,
        } => collect_union_all_branches(left, out) && collect_union_all_branches(right, out),
        _ => false,
    }
}

fn select_item_references_ident(item: &SelectItem, target: &str) -> bool {
    match item {
        SelectItem::Expr { expr, .. } => expr_references_ident(expr, target),
        SelectItem::Wildcard | SelectItem::QualifiedWildcard { .. } => false,
    }
}

fn classify_scope_pipeline(pipe: &ScopePipeline) -> IvmCapability {
    if pipe.from.len() != 1 {
        return full_only("comma joins or missing FROM clauses degrade to FULL refresh");
    }
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Stage {
        From,
        Joined,
        Filtered,
        Projected,
        Aggregated,
        Ordered,
    }
    let mut stage = Stage::From;
    let mut from_twj = pipe.from[0].clone();
    let mut where_expr: Option<(Expr, Span)> = None;
    let mut select_items: Option<Vec<SelectItem>> = None;
    let mut group_by: Vec<(Expr, Span)> = Vec::new();
    let mut order_exprs: Vec<Expr> = Vec::new();

    for clause in &pipe.clauses {
        match clause {
            ScopeClause::Join { join, .. } => {
                if !matches!(stage, Stage::From | Stage::Joined) {
                    return full_only(
                        "multi-stage ScopeQL pipeline with JOIN after WHERE/SELECT/AGGREGATE degrades to FULL refresh",
                    );
                }
                from_twj.joins.push(join.clone());
                stage = Stage::Joined;
            }
            ScopeClause::Where { expr, span } => {
                if !matches!(stage, Stage::From | Stage::Joined | Stage::Filtered) {
                    return full_only(
                        "multi-stage ScopeQL pipeline with post-projection/post-aggregate WHERE degrades to FULL refresh",
                    );
                }
                where_expr = match where_expr {
                    None => Some((expr.clone(), *span)),
                    Some((prev, prev_span)) => Some((
                        Expr::BinaryOp {
                            op: BinaryOp::And,
                            left: Box::new(prev),
                            right: Box::new(expr.clone()),
                        },
                        Span {
                            start: prev_span.start,
                            end: span.end,
                        },
                    )),
                };
                stage = Stage::Filtered;
            }
            ScopeClause::Select {
                distinct, items, ..
            } => {
                if *distinct {
                    return full_only(
                        "ScopeQL SELECT DISTINCT requires multiplicity tracking; degrades to FULL refresh",
                    );
                }
                if !matches!(stage, Stage::From | Stage::Joined | Stage::Filtered) {
                    return full_only(
                        "multi-stage ScopeQL pipeline with chained SELECT/AGGREGATE degrades to FULL refresh",
                    );
                }
                select_items = Some(items.clone());
                stage = Stage::Projected;
            }
            ScopeClause::Aggregate {
                group_by: gb_items,
                group_by_has_modifiers,
                within_group,
                items,
                ..
            } => {
                if *group_by_has_modifiers {
                    return full_only(
                        "GROUP BY ROLLUP/CUBE/GROUPING SETS/ALL degrades to FULL refresh",
                    );
                }
                if !within_group.is_empty() {
                    return full_only(
                        "ScopeQL WITHIN GROUP ORDER BY AGGREGATE degrades to FULL refresh",
                    );
                }
                if !matches!(stage, Stage::From | Stage::Joined | Stage::Filtered) {
                    return full_only(
                        "multi-stage ScopeQL pipeline with AGGREGATE after SELECT/AGGREGATE degrades to FULL refresh",
                    );
                }
                if gb_items.is_empty() || items.is_empty() {
                    return full_only(
                        "ScopeQL ungrouped AGGREGATE or key-only GROUP BY degrades to FULL refresh",
                    );
                }
                for g in gb_items {
                    if let Some(alias) = &g.alias
                        && items
                            .iter()
                            .any(|it| select_item_references_ident(it, alias))
                    {
                        return full_only(
                            "ScopeQL GROUP BY alias referenced inside AGGREGATE degrades to FULL refresh",
                        );
                    }
                }
                let mut combined = Vec::with_capacity(gb_items.len() + items.len());
                for g in gb_items {
                    combined.push(SelectItem::Expr {
                        expr: g.expr.clone(),
                        expr_span: g.expr_span,
                        alias: g.alias.clone(),
                        raw_span: g.raw_span,
                    });
                    group_by.push((g.expr.clone(), g.expr_span));
                }
                combined.extend(items.iter().cloned());
                select_items = Some(combined);
                stage = Stage::Aggregated;
            }
            ScopeClause::OrderBy { exprs, .. } => {
                if stage == Stage::Ordered {
                    return full_only(
                        "multi-stage ScopeQL pipeline with multiple ORDER BY clauses degrades to FULL refresh",
                    );
                }
                order_exprs.extend(exprs.iter().cloned());
                stage = Stage::Ordered;
            }
            ScopeClause::Window { .. } => {
                return full_only(
                    "ScopeQL WINDOW clause requires FULL refresh until partition-level window IVM is added",
                );
            }
            ScopeClause::Distinct { .. } | ScopeClause::DistinctOn { .. } => {
                return full_only(
                    "ScopeQL DISTINCT requires multiplicity tracking; degrades to FULL refresh",
                );
            }
            ScopeClause::Limit { .. } => {
                return full_only(
                    "global LIMIT/OFFSET/FETCH is non-retractable and degrades to FULL refresh",
                );
            }
            ScopeClause::Sample { .. } => {
                return full_only("ScopeQL SAMPLE/TABLESAMPLE degrades to FULL refresh");
            }
            ScopeClause::Having { .. } => {
                return full_only("HAVING clauses degrade to FULL refresh");
            }
            ScopeClause::Qualify { .. } => {
                return full_only("QUALIFY clauses degrade to FULL refresh");
            }
            ScopeClause::Summarize { .. } => {
                return full_only("ScopeQL SUMMARIZE degrades to FULL refresh");
            }
        }
    }

    if order_exprs.iter().any(|e| {
        e.contains_subquery()
            || e.contains_window()
            || e.contains_volatile()
            || e.contains_float_expr()
    }) {
        return full_only(
            "ORDER BY subqueries, windows, volatile, or floating-point expressions degrade to FULL refresh",
        );
    }

    let synthetic = SelectCore {
        distinct: false,
        distinct_on: Vec::new(),
        select_list_start: pipe.span.start,
        select_list_end: pipe.span.end,
        items: select_items.unwrap_or_else(|| vec![SelectItem::Wildcard]),
        from: vec![from_twj],
        where_clause: where_expr,
        group_by,
        group_by_has_modifiers: false,
        having: None,
        has_window_clause: false,
        window_subqueries: Vec::new(),
        has_qualify_clause: false,
        qualify: None,
        span: pipe.span,
    };
    classify_select_core(&synthetic)
}

/// Desugars a linear single-stage ScopeQL pipeline (or `UNION ALL` of linear
/// ScopeQL branches) into equivalent canonical SQL (`SELECT ... FROM ...`)
/// so GooseFlow's incremental Z-set IVM rewriters can execute it directly.
///
/// Returns `None` for standard SQL queries and for multi-stage / stateful
/// ScopeQL pipelines (which remain native ScopeQL and execute as `FULL`).
pub fn try_desugar_scope_query(sql: &str, query: &Query) -> Option<String> {
    if query.has_with || query.has_limit_or_offset {
        return None;
    }
    let trailing_order = query
        .order_by_span
        .map(|s| format!(" {}", sql[s.start..s.end].trim()))
        .unwrap_or_default();
    match &query.body {
        SetExpr::Select(_) | SetExpr::Query(_) => None,
        SetExpr::ScopePipeline(pipe) => {
            let mut desugared = try_desugar_scope_pipeline(sql, pipe)?;
            desugared.push_str(&trailing_order);
            Some(desugared)
        }
        SetExpr::SetOperation {
            op: SetOpKind::Union,
            all: true,
            ..
        } => {
            let mut branches = Vec::new();
            if !collect_union_all_branches(&query.body, &mut branches) {
                return None;
            }
            if !branches.iter().any(|b| matches!(b, UnionBranch::Scope(_))) {
                return None;
            }
            let mut parts = Vec::with_capacity(branches.len());
            for branch in branches {
                match branch {
                    UnionBranch::Select(sel) => {
                        parts.push(sql[sel.span.start..sel.span.end].trim().to_owned());
                    }
                    UnionBranch::Scope(pipe) => {
                        parts.push(try_desugar_scope_pipeline(sql, pipe)?);
                    }
                }
            }
            let mut combined = parts.join(" UNION ALL ");
            combined.push_str(&trailing_order);
            Some(combined)
        }
        SetExpr::SetOperation { .. } => None,
    }
}

fn try_desugar_scope_pipeline(sql: &str, pipe: &ScopePipeline) -> Option<String> {
    if pipe.from.len() != 1 {
        return None;
    }
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Stage {
        From,
        Joined,
        Filtered,
        Projected,
        Aggregated,
        Ordered,
    }
    let mut stage = Stage::From;
    let mut extra_joins: Vec<&str> = Vec::new();
    let mut where_preds: Vec<&str> = Vec::new();
    let mut select_list: Option<&str> = None;
    let mut agg_select_items: Vec<String> = Vec::new();
    let mut agg_group_exprs: Vec<&str> = Vec::new();
    let mut order_sql: Option<&str> = None;

    for clause in &pipe.clauses {
        match clause {
            ScopeClause::Join { join, span } => {
                if !matches!(stage, Stage::From | Stage::Joined)
                    || join.join_type != JoinType::Inner
                    || join.on_expr.is_none()
                {
                    return None;
                }
                extra_joins.push(sql[span.start..span.end].trim());
                stage = Stage::Joined;
            }
            ScopeClause::Where { span, .. } => {
                if !matches!(stage, Stage::From | Stage::Joined | Stage::Filtered) {
                    return None;
                }
                where_preds.push(sql[span.start..span.end].trim());
                stage = Stage::Filtered;
            }
            ScopeClause::Select {
                distinct: false,
                select_list_start,
                select_list_end,
                ..
            } => {
                if !matches!(stage, Stage::From | Stage::Joined | Stage::Filtered) {
                    return None;
                }
                select_list = Some(sql[*select_list_start..*select_list_end].trim());
                stage = Stage::Projected;
            }
            ScopeClause::Aggregate {
                group_by,
                group_by_has_modifiers: false,
                within_group,
                items,
                ..
            } => {
                if !matches!(stage, Stage::From | Stage::Joined | Stage::Filtered)
                    || !extra_joins.is_empty()
                    || !pipe.from[0].joins.is_empty()
                    || !within_group.is_empty()
                    || group_by.is_empty()
                    || items.is_empty()
                {
                    return None;
                }
                for g in group_by {
                    if let Some(alias) = &g.alias
                        && items
                            .iter()
                            .any(|it| select_item_references_ident(it, alias))
                    {
                        return None;
                    }
                    agg_select_items.push(sql[g.raw_span.start..g.raw_span.end].trim().to_owned());
                    agg_group_exprs.push(sql[g.expr_span.start..g.expr_span.end].trim());
                }
                for item in items {
                    let SelectItem::Expr { raw_span, .. } = item else {
                        return None;
                    };
                    agg_select_items.push(sql[raw_span.start..raw_span.end].trim().to_owned());
                }
                stage = Stage::Aggregated;
            }
            ScopeClause::OrderBy { span, .. } => {
                if stage == Stage::Ordered {
                    return None;
                }
                order_sql = Some(sql[span.start..span.end].trim());
                stage = Stage::Ordered;
            }
            _ => return None,
        }
    }

    let mut from_clause = sql[pipe.from_span.start..pipe.from_span.end]
        .trim()
        .to_owned();
    for j in extra_joins {
        from_clause.push(' ');
        from_clause.push_str(j);
    }
    let where_clause = match where_preds.as_slice() {
        [] => String::new(),
        [only] => format!(" WHERE {only}"),
        many => format!(
            " WHERE {}",
            many.iter()
                .map(|p| format!("({p})"))
                .collect::<Vec<_>>()
                .join(" AND ")
        ),
    };
    let order_clause = order_sql.map(|o| format!(" {o}")).unwrap_or_default();

    if !agg_group_exprs.is_empty() {
        Some(format!(
            "SELECT {} FROM {from_clause}{where_clause} GROUP BY {}{order_clause}",
            agg_select_items.join(", "),
            agg_group_exprs.join(", ")
        ))
    } else {
        let proj = select_list.unwrap_or("*");
        Some(format!(
            "SELECT {proj} FROM {from_clause}{where_clause}{order_clause}"
        ))
    }
}

fn classify_select_core(sel: &SelectCore) -> IvmCapability {
    if sel.has_window_clause || sel.items.iter().any(select_item_has_window) {
        return full_only(
            "window functions require FULL refresh until partition-level window IVM is added",
        );
    }
    if sel.has_qualify_clause {
        return full_only("QUALIFY clauses degrade to FULL refresh");
    }
    if sel.distinct {
        return full_only(
            "SELECT DISTINCT requires multiplicity tracking; degrades to FULL refresh",
        );
    }
    if sel.having.is_some() {
        return full_only("HAVING clauses degrade to FULL refresh");
    }
    if sel.group_by_has_modifiers {
        return full_only("GROUP BY ROLLUP/CUBE/GROUPING SETS/ALL degrades to FULL refresh");
    }
    if sel.items.iter().any(select_item_has_subquery)
        || sel
            .where_clause
            .as_ref()
            .is_some_and(|(e, _)| e.contains_subquery())
    {
        return full_only("subqueries degrade to FULL refresh");
    }
    if sel.items.iter().any(select_item_has_volatile)
        || sel
            .where_clause
            .as_ref()
            .is_some_and(|(e, _)| e.contains_volatile())
        || sel.group_by.iter().any(|(e, _)| e.contains_volatile())
    {
        return full_only(
            "volatile expressions (CURRENT_TIMESTAMP/NOW/RANDOM/UUID/etc.) degrade to FULL refresh",
        );
    }
    if sel.items.iter().any(select_item_has_float)
        || sel
            .where_clause
            .as_ref()
            .is_some_and(|(e, _)| e.contains_float_expr())
        || sel.group_by.iter().any(|(e, _)| e.contains_float_expr())
    {
        return full_only(
            "floating-point expressions degrade to FULL refresh for bit-exact signed-zero/NaN parity",
        );
    }
    if sel.items.iter().any(select_item_uses_reserved_weight) {
        return full_only(format!(
            "query projects reserved internal column `{INTERNAL_WEIGHT_COL}`; degrades to FULL refresh"
        ));
    }
    for (idx, item) in sel.items.iter().enumerate() {
        if matches!(
            item,
            SelectItem::Wildcard | SelectItem::QualifiedWildcard { .. }
        ) && idx + 1 < sel.items.len()
        {
            return full_only(
                "wildcard followed by additional projections degrades to FULL refresh to preserve internal weight column alignment",
            );
        }
    }

    // Inspect FROM / JOIN clauses
    if sel.from.len() != 1 {
        return full_only("comma joins or missing FROM clauses degrade to FULL refresh");
    }
    let twj = &sel.from[0];
    let TableFactor::Table {
        name: first_table_name,
        ..
    } = &twj.relation
    else {
        return full_only("FROM subqueries degrade to FULL refresh");
    };
    let mut table_names = vec![first_table_name.as_str()];
    for join in &twj.joins {
        let TableFactor::Table {
            name: join_table_name,
            ..
        } = &join.relation
        else {
            return full_only("JOIN subqueries degrade to FULL refresh");
        };
        match join.join_type {
            JoinType::Inner => {
                if join.on_expr.is_none() {
                    return full_only(
                        "INNER JOIN without ON predicate (e.g. USING) degrades to FULL refresh",
                    );
                }
                if join.on_expr.as_ref().is_some_and(|e| {
                    e.contains_subquery()
                        || e.contains_window()
                        || e.contains_volatile()
                        || e.contains_float_expr()
                }) {
                    return full_only(
                        "subqueries, windows, volatile, or floating-point expressions in JOIN ON degrade to FULL",
                    );
                }
                table_names.push(join_table_name.as_str());
            }
            JoinType::LeftOuter | JoinType::RightOuter | JoinType::FullOuter => {
                return full_only(
                    "outer joins (LEFT/RIGHT/FULL OUTER JOIN) degrade to FULL refresh (inner equi-join is incremental)",
                );
            }
            JoinType::Cross
            | JoinType::Natural
            | JoinType::Semi
            | JoinType::Anti
            | JoinType::Asof
            | JoinType::Comma => {
                return full_only(
                    "CROSS/NATURAL/SEMI/ANTI/ASOF joins degrade to FULL refresh (inner equi-join is incremental)",
                );
            }
        }
    }
    let table_count = table_names.len();

    let has_any_agg = sel.items.iter().any(|item| match item {
        SelectItem::Expr { expr, .. } => expr.contains_any_aggregate(),
        SelectItem::Wildcard | SelectItem::QualifiedWildcard { .. } => false,
    });

    if !sel.group_by.is_empty() || has_any_agg {
        if sel.group_by.is_empty() {
            return full_only("ungrouped global scalar aggregates degrade to FULL refresh");
        }
        if table_count != 1 {
            return full_only(
                "GROUP BY over joined tables degrades to FULL refresh; split join and aggregate into cascading DTs",
            );
        }
        for (g_expr, _) in &sel.group_by {
            if matches!(g_expr, Expr::Literal | Expr::FloatLiteral) {
                return full_only(
                    "positional or literal GROUP BY expressions degrade to FULL refresh",
                );
            }
            if g_expr.contains_subquery()
                || g_expr.contains_window()
                || g_expr.contains_any_aggregate()
            {
                return full_only("complex GROUP BY expressions degrade to FULL refresh");
            }
            if let Some(resolved) = resolve_group_by_alias_expr(sel, g_expr, None)
                && (resolved.contains_any_aggregate()
                    || resolved.contains_subquery()
                    || resolved.contains_window()
                    || resolved.contains_volatile()
                    || resolved.contains_float_expr())
            {
                return full_only(
                    "GROUP BY alias referencing aggregate or non-deterministic expression degrades to FULL refresh",
                );
            }
        }
        for item in &sel.items {
            match item {
                SelectItem::Wildcard | SelectItem::QualifiedWildcard { .. } => {
                    return full_only("wildcard projection with GROUP BY degrades to FULL refresh");
                }
                SelectItem::Expr { expr, .. } => {
                    if let Err(reason) = expr.check_only_linear_aggregates() {
                        return full_only(reason);
                    }
                }
            }
        }
        return IvmCapability {
            kind: QueryKind::LinearAggregate,
            incremental_supported: true,
            fallback_reason: None,
        };
    }

    if table_count == 2 {
        if table_names[0].eq_ignore_ascii_case(table_names[1]) {
            return full_only(
                "self-joins degrade to FULL refresh (two-input bilinear join IVM requires distinct source tables)",
            );
        }
        // Bilinear join `UNION ALL` requires matching column order; wildcards like
        // `o.*` place internal weight mid-row in branch 1 vs end-of-row in branch 2.
        if sel.items.iter().any(|item| {
            matches!(
                item,
                SelectItem::Wildcard | SelectItem::QualifiedWildcard { .. }
            )
        }) {
            return full_only(
                "wildcard projection in JOIN degrades to FULL refresh; list columns explicitly for bilinear join IVM",
            );
        }
        return IvmCapability {
            kind: QueryKind::EquiJoin,
            incremental_supported: true,
            fallback_reason: None,
        };
    }

    if table_count > 2 {
        return full_only(
            "multi-way joins (>2 inputs) degrade to FULL refresh; split into cascading 2-way DTs for IVM",
        );
    }

    IvmCapability {
        kind: QueryKind::SelectFilter,
        incremental_supported: true,
        fallback_reason: None,
    }
}

fn select_item_has_window(item: &SelectItem) -> bool {
    match item {
        SelectItem::Expr { expr, .. } => expr.contains_window(),
        SelectItem::Wildcard | SelectItem::QualifiedWildcard { .. } => false,
    }
}

fn select_item_has_subquery(item: &SelectItem) -> bool {
    match item {
        SelectItem::Expr { expr, .. } => expr.contains_subquery(),
        SelectItem::Wildcard | SelectItem::QualifiedWildcard { .. } => false,
    }
}

fn select_item_has_volatile(item: &SelectItem) -> bool {
    match item {
        SelectItem::Expr { expr, .. } => expr.contains_volatile(),
        SelectItem::Wildcard | SelectItem::QualifiedWildcard { .. } => false,
    }
}

fn select_item_has_float(item: &SelectItem) -> bool {
    match item {
        SelectItem::Expr { expr, .. } => expr.contains_float_expr(),
        SelectItem::Wildcard | SelectItem::QualifiedWildcard { .. } => false,
    }
}

fn select_item_uses_reserved_weight(item: &SelectItem) -> bool {
    match item {
        SelectItem::Expr { expr, alias, .. } => {
            alias
                .as_deref()
                .is_some_and(|a| a.eq_ignore_ascii_case(INTERNAL_WEIGHT_COL))
                || expr
                    .output_column_name()
                    .is_some_and(|c| c.eq_ignore_ascii_case(INTERNAL_WEIGHT_COL))
        }
        SelectItem::Wildcard | SelectItem::QualifiedWildcard { .. } => false,
    }
}

fn expr_references_ident(expr: &Expr, target: &str) -> bool {
    match expr {
        Expr::Ident(parts) => parts.last().is_some_and(|p| p.eq_ignore_ascii_case(target)),
        Expr::Literal | Expr::FloatLiteral | Expr::Exists { .. } | Expr::Subquery(_) => false,
        Expr::UnaryOp { expr }
        | Expr::Cast { expr, .. }
        | Expr::IsNull { expr }
        | Expr::InSubquery { expr, .. }
        | Expr::Nested(expr) => expr_references_ident(expr, target),
        Expr::BinaryOp { left, right, .. } | Expr::IsDistinctFrom { left, right } => {
            expr_references_ident(left, target) || expr_references_ident(right, target)
        }
        Expr::Like {
            expr,
            pattern,
            escape,
        } => {
            expr_references_ident(expr, target)
                || expr_references_ident(pattern, target)
                || escape
                    .as_deref()
                    .is_some_and(|e| expr_references_ident(e, target))
        }
        Expr::Between { expr, low, high } => {
            expr_references_ident(expr, target)
                || expr_references_ident(low, target)
                || expr_references_ident(high, target)
        }
        Expr::InList { expr, list } => {
            expr_references_ident(expr, target)
                || list.iter().any(|e| expr_references_ident(e, target))
        }
        Expr::Case {
            operand,
            branches,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_some_and(|e| expr_references_ident(e, target))
                || branches.iter().any(|(w, t)| {
                    expr_references_ident(w, target) || expr_references_ident(t, target)
                })
                || else_expr
                    .as_deref()
                    .is_some_and(|e| expr_references_ident(e, target))
        }
        Expr::Function {
            args,
            order_by,
            filter,
            ..
        } => {
            args.iter().any(|a| match a {
                FuncArg::Expr(e) => expr_references_ident(e, target),
                FuncArg::Wildcard => false,
            }) || order_by.iter().any(|e| expr_references_ident(e, target))
                || filter
                    .as_deref()
                    .is_some_and(|e| expr_references_ident(e, target))
        }
    }
}

fn group_by_prefers_input_column(
    sel: &SelectCore,
    key: &str,
    input_columns: Option<&[String]>,
) -> bool {
    if input_columns.is_some_and(|cols| cols.iter().any(|c| c.eq_ignore_ascii_case(key))) {
        return true;
    }
    // Even without catalog metadata, `SELECT f(k) AS k ... GROUP BY k` proves `k` is an
    // input column (self-referencing output alias); SQL binds `GROUP BY k` to input `k`.
    sel.items.iter().any(|item| match item {
        SelectItem::Expr {
            expr,
            alias: Some(alias),
            ..
        } if alias.eq_ignore_ascii_case(key) => expr_references_ident(expr, key),
        _ => false,
    })
}

fn select_has_output_alias(sel: &SelectCore, key: &str) -> bool {
    sel.items.iter().any(|item| match item {
        SelectItem::Expr {
            alias: Some(alias), ..
        } => alias.eq_ignore_ascii_case(key),
        _ => false,
    })
}

fn resolve_group_by_alias_expr<'a>(
    sel: &'a SelectCore,
    g_expr: &Expr,
    input_columns: Option<&[String]>,
) -> Option<&'a Expr> {
    let Expr::Ident(parts) = g_expr else {
        return None;
    };
    if parts.len() != 1 {
        return None;
    }
    let key = parts[0].as_str();
    if group_by_prefers_input_column(sel, key, input_columns) {
        return None;
    }
    sel.items.iter().find_map(|item| match item {
        SelectItem::Expr {
            expr,
            alias: Some(alias),
            ..
        } if alias.eq_ignore_ascii_case(key) => Some(expr),
        _ => None,
    })
}

fn resolve_group_by_alias_span(
    sel: &SelectCore,
    g_expr: &Expr,
    input_columns: Option<&[String]>,
) -> Option<Span> {
    let Expr::Ident(parts) = g_expr else {
        return None;
    };
    if parts.len() != 1 {
        return None;
    }
    let key = parts[0].as_str();
    if group_by_prefers_input_column(sel, key, input_columns) {
        return None;
    }
    sel.items.iter().find_map(|item| match item {
        SelectItem::Expr {
            expr_span,
            alias: Some(alias),
            ..
        } if alias.eq_ignore_ascii_case(key) => Some(*expr_span),
        _ => None,
    })
}

/// Returns whether a [`SelectCore`] already projects [`INTERNAL_WEIGHT_COL`]
/// (via `*`, `<delta_alias>.*`, or an explicit internal weight column/alias).
pub fn select_core_projects_weight(sel: &SelectCore, delta_alias: Option<&str>) -> bool {
    for item in &sel.items {
        match item {
            SelectItem::Wildcard => return true,
            SelectItem::QualifiedWildcard { qualifier } => match delta_alias {
                Some(alias) if qualifier.eq_ignore_ascii_case(alias) => return true,
                None => return true,
                _ => {}
            },
            SelectItem::Expr { expr, alias, .. } => {
                if alias
                    .as_deref()
                    .is_some_and(|a| a.eq_ignore_ascii_case(INTERNAL_WEIGHT_COL))
                {
                    return true;
                }
                if alias.is_none()
                    && expr
                        .output_column_name()
                        .is_some_and(|c| c.eq_ignore_ascii_case(INTERNAL_WEIGHT_COL))
                {
                    return true;
                }
            }
        }
    }
    false
}

/// Returns the effective SQL alias of `table` in a parsed [`Query`], falling
/// back to the table's unqualified basename.
pub fn effective_alias_in_query(query: &Query, table: &str) -> String {
    let default_alias = table.rsplit('.').next().unwrap_or(table);
    let mut found = None;
    find_table_alias_in_set_expr(&query.body, table, &mut found);
    found.unwrap_or_else(|| default_alias.to_owned())
}

fn find_table_alias_in_set_expr(expr: &SetExpr, table: &str, out: &mut Option<String>) {
    if out.is_some() {
        return;
    }
    match expr {
        SetExpr::Select(sel) => {
            for twj in &sel.from {
                check_factor_alias(&twj.relation, table, out);
                for join in &twj.joins {
                    check_factor_alias(&join.relation, table, out);
                }
            }
        }
        SetExpr::ScopePipeline(pipe) => {
            for twj in &pipe.from {
                check_factor_alias(&twj.relation, table, out);
                for join in &twj.joins {
                    check_factor_alias(&join.relation, table, out);
                }
            }
            for clause in &pipe.clauses {
                if let ScopeClause::Join { join, .. } = clause {
                    check_factor_alias(&join.relation, table, out);
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            find_table_alias_in_set_expr(left, table, out);
            find_table_alias_in_set_expr(right, table, out);
        }
        SetExpr::Query(q) => find_table_alias_in_set_expr(&q.body, table, out),
    }
}

fn check_factor_alias(factor: &TableFactor, table: &str, out: &mut Option<String>) {
    if out.is_some() {
        return;
    }
    if let TableFactor::Table { name, alias, .. } = factor
        && name.eq_ignore_ascii_case(table)
    {
        let eff = alias
            .clone()
            .unwrap_or_else(|| name.rsplit('.').next().unwrap_or(name).to_owned());
        *out = Some(eff);
    }
}

/// Describes how to rewrite occurrences of a source table in a query AST.
#[derive(Clone, Debug)]
pub struct TableRewrite {
    pub replacement: String,
    /// When `true` and the original table had no explicit alias, appends
    /// `AS <table_basename>` so qualified references like `orders.id` remain valid.
    pub preserve_alias: bool,
    /// When `true`, occurrences carrying an explicit `AT (...)` time-travel clause are left
    /// untouched: an explicit model pin is authoritative and must never be re-pinned or
    /// delta-substituted (which would also emit a second time-travel clause). Name-only
    /// rewrites such as catalog qualification pass `false`.
    pub keep_explicit_time_travel: bool,
}

/// Performs span-accurate table reference rewriting AND optional internal
/// weight projection insertion in a single non-overlapping pass over the
/// original SQL.
pub fn rewrite_query_spans(
    sql: &str,
    query: &Query,
    table_rewrites: &BTreeMap<String, TableRewrite>,
    inject_weight: Option<Option<&str>>,
) -> String {
    // Collect `(start, end, replacement)` edits; all spans are disjoint in AST.
    let mut edits: Vec<(usize, usize, String)> = Vec::new();
    let mut cte_names: Vec<String> = Vec::new();
    collect_rewrite_edits(
        query,
        table_rewrites,
        inject_weight,
        &mut cte_names,
        &mut edits,
    );
    edits.sort_by_key(|(start, end, _)| (*start, *end));

    let mut out = String::with_capacity(sql.len() + 64);
    let mut cursor = 0usize;
    for (start, end, rep) in edits {
        if start < cursor {
            continue;
        }
        out.push_str(&sql[cursor..start]);
        out.push_str(&rep);
        cursor = end;
    }
    out.push_str(&sql[cursor..]);
    out
}

fn collect_rewrite_edits(
    query: &Query,
    table_rewrites: &BTreeMap<String, TableRewrite>,
    inject_weight: Option<Option<&str>>,
    cte_names: &mut Vec<String>,
    edits: &mut Vec<(usize, usize, String)>,
) {
    let base_len = cte_names.len();
    for cte in &query.ctes {
        collect_rewrite_edits(&cte.query, table_rewrites, None, cte_names, edits);
        cte_names.push(cte.name.to_ascii_lowercase());
    }
    collect_set_expr_edits(&query.body, table_rewrites, inject_weight, cte_names, edits);
    for expr in &query.order_by {
        collect_expr_edits(expr, table_rewrites, cte_names, edits);
    }
    cte_names.truncate(base_len);
}

fn collect_set_expr_edits(
    expr: &SetExpr,
    table_rewrites: &BTreeMap<String, TableRewrite>,
    inject_weight: Option<Option<&str>>,
    cte_names: &[String],
    edits: &mut Vec<(usize, usize, String)>,
) {
    match expr {
        SetExpr::Select(sel) => {
            if let Some(qualifier) = inject_weight {
                let effective_delta_alias = qualifier.or_else(|| {
                    sel.from.first().and_then(|twj| match &twj.relation {
                        TableFactor::Table { name, alias, .. } => {
                            Some(alias.as_deref().unwrap_or_else(|| {
                                name.rsplit('.').next().unwrap_or(name.as_str())
                            }))
                        }
                        TableFactor::Subquery { .. } => None,
                    })
                });
                if !select_core_projects_weight(sel, effective_delta_alias) {
                    let expr_sql = match qualifier {
                        Some(q) => {
                            let q_quoted = quote_sql_ident(q);
                            format!(", {q_quoted}.{INTERNAL_WEIGHT_COL} AS {INTERNAL_WEIGHT_COL}")
                        }
                        None => format!(", {INTERNAL_WEIGHT_COL}"),
                    };
                    edits.push((sel.select_list_end, sel.select_list_end, expr_sql));
                }
            }
            for e in &sel.distinct_on {
                collect_expr_edits(e, table_rewrites, cte_names, edits);
            }
            for item in &sel.items {
                if let SelectItem::Expr { expr, .. } = item {
                    collect_expr_edits(expr, table_rewrites, cte_names, edits);
                }
            }
            for twj in &sel.from {
                collect_factor_edits(&twj.relation, table_rewrites, cte_names, edits);
                for join in &twj.joins {
                    collect_factor_edits(&join.relation, table_rewrites, cte_names, edits);
                    if let Some(on_expr) = &join.on_expr {
                        collect_expr_edits(on_expr, table_rewrites, cte_names, edits);
                    }
                }
            }
            if let Some((where_expr, _)) = &sel.where_clause {
                collect_expr_edits(where_expr, table_rewrites, cte_names, edits);
            }
            for (group_expr, _) in &sel.group_by {
                collect_expr_edits(group_expr, table_rewrites, cte_names, edits);
            }
            if let Some(having_expr) = &sel.having {
                collect_expr_edits(having_expr, table_rewrites, cte_names, edits);
            }
            for q in &sel.window_subqueries {
                let mut nested = cte_names.to_vec();
                collect_rewrite_edits(q, table_rewrites, None, &mut nested, edits);
            }
            if let Some(qualify_expr) = &sel.qualify {
                collect_expr_edits(qualify_expr, table_rewrites, cte_names, edits);
            }
        }
        SetExpr::ScopePipeline(pipe) => {
            for twj in &pipe.from {
                collect_factor_edits(&twj.relation, table_rewrites, cte_names, edits);
                for join in &twj.joins {
                    collect_factor_edits(&join.relation, table_rewrites, cte_names, edits);
                    if let Some(on_expr) = &join.on_expr {
                        collect_expr_edits(on_expr, table_rewrites, cte_names, edits);
                    }
                }
            }
            for clause in &pipe.clauses {
                match clause {
                    ScopeClause::Where { expr, .. }
                    | ScopeClause::Having { expr, .. }
                    | ScopeClause::Qualify { expr, .. } => {
                        collect_expr_edits(expr, table_rewrites, cte_names, edits);
                    }
                    ScopeClause::Select {
                        distinct_on, items, ..
                    } => {
                        for e in distinct_on {
                            collect_expr_edits(e, table_rewrites, cte_names, edits);
                        }
                        for item in items {
                            if let SelectItem::Expr { expr, .. } = item {
                                collect_expr_edits(expr, table_rewrites, cte_names, edits);
                            }
                        }
                    }
                    ScopeClause::Join { join, .. } => {
                        collect_factor_edits(&join.relation, table_rewrites, cte_names, edits);
                        if let Some(on_expr) = &join.on_expr {
                            collect_expr_edits(on_expr, table_rewrites, cte_names, edits);
                        }
                    }
                    ScopeClause::Aggregate {
                        group_by,
                        within_group,
                        items,
                        ..
                    } => {
                        for g in group_by {
                            collect_expr_edits(&g.expr, table_rewrites, cte_names, edits);
                        }
                        for e in within_group {
                            collect_expr_edits(e, table_rewrites, cte_names, edits);
                        }
                        for item in items {
                            if let SelectItem::Expr { expr, .. } = item {
                                collect_expr_edits(expr, table_rewrites, cte_names, edits);
                            }
                        }
                    }
                    ScopeClause::Window {
                        partition_by,
                        within_group,
                        items,
                        subqueries,
                        ..
                    } => {
                        for e in partition_by.iter().chain(within_group) {
                            collect_expr_edits(e, table_rewrites, cte_names, edits);
                        }
                        for item in items {
                            if let SelectItem::Expr { expr, .. } = item {
                                collect_expr_edits(expr, table_rewrites, cte_names, edits);
                            }
                        }
                        for q in subqueries {
                            let mut nested = cte_names.to_vec();
                            collect_rewrite_edits(q, table_rewrites, None, &mut nested, edits);
                        }
                    }
                    ScopeClause::DistinctOn { keys, by, .. } => {
                        for e in keys.iter().chain(by) {
                            collect_expr_edits(e, table_rewrites, cte_names, edits);
                        }
                    }
                    ScopeClause::OrderBy { exprs, .. } => {
                        for e in exprs {
                            collect_expr_edits(e, table_rewrites, cte_names, edits);
                        }
                    }
                    ScopeClause::Distinct { .. }
                    | ScopeClause::Limit { .. }
                    | ScopeClause::Sample { .. }
                    | ScopeClause::Summarize { .. } => {}
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            collect_set_expr_edits(left, table_rewrites, inject_weight, cte_names, edits);
            collect_set_expr_edits(right, table_rewrites, inject_weight, cte_names, edits);
        }
        SetExpr::Query(q) => {
            let mut nested = cte_names.to_vec();
            collect_rewrite_edits(q, table_rewrites, inject_weight, &mut nested, edits);
        }
    }
}

fn collect_expr_edits(
    expr: &Expr,
    table_rewrites: &BTreeMap<String, TableRewrite>,
    cte_names: &[String],
    edits: &mut Vec<(usize, usize, String)>,
) {
    match expr {
        Expr::Ident(_) | Expr::Literal | Expr::FloatLiteral => {}
        Expr::UnaryOp { expr }
        | Expr::Cast { expr, .. }
        | Expr::IsNull { expr }
        | Expr::Nested(expr) => collect_expr_edits(expr, table_rewrites, cte_names, edits),
        Expr::BinaryOp { left, right, .. } | Expr::IsDistinctFrom { left, right } => {
            collect_expr_edits(left, table_rewrites, cte_names, edits);
            collect_expr_edits(right, table_rewrites, cte_names, edits);
        }
        Expr::Function {
            args,
            order_by,
            filter,
            window_spec,
            ..
        } => {
            for arg in args {
                if let FuncArg::Expr(e) = arg {
                    collect_expr_edits(e, table_rewrites, cte_names, edits);
                }
            }
            for e in order_by {
                collect_expr_edits(e, table_rewrites, cte_names, edits);
            }
            if let Some(f) = filter {
                collect_expr_edits(f, table_rewrites, cte_names, edits);
            }
            if let Some(w) = window_spec {
                for e in w.partition_by.iter().chain(&w.order_by) {
                    collect_expr_edits(e, table_rewrites, cte_names, edits);
                }
                for q in &w.extra_subqueries {
                    let mut nested = cte_names.to_vec();
                    collect_rewrite_edits(q, table_rewrites, None, &mut nested, edits);
                }
            }
        }
        Expr::Like {
            expr,
            pattern,
            escape,
        } => {
            collect_expr_edits(expr, table_rewrites, cte_names, edits);
            collect_expr_edits(pattern, table_rewrites, cte_names, edits);
            if let Some(esc) = escape {
                collect_expr_edits(esc, table_rewrites, cte_names, edits);
            }
        }
        Expr::Case {
            operand,
            branches,
            else_expr,
        } => {
            if let Some(op) = operand {
                collect_expr_edits(op, table_rewrites, cte_names, edits);
            }
            for (w, t) in branches {
                collect_expr_edits(w, table_rewrites, cte_names, edits);
                collect_expr_edits(t, table_rewrites, cte_names, edits);
            }
            if let Some(el) = else_expr {
                collect_expr_edits(el, table_rewrites, cte_names, edits);
            }
        }
        Expr::Between { expr, low, high } => {
            collect_expr_edits(expr, table_rewrites, cte_names, edits);
            collect_expr_edits(low, table_rewrites, cte_names, edits);
            collect_expr_edits(high, table_rewrites, cte_names, edits);
        }
        Expr::InList { expr, list } => {
            collect_expr_edits(expr, table_rewrites, cte_names, edits);
            for item in list {
                collect_expr_edits(item, table_rewrites, cte_names, edits);
            }
        }
        Expr::InSubquery { expr, query } => {
            collect_expr_edits(expr, table_rewrites, cte_names, edits);
            let mut nested = cte_names.to_vec();
            collect_rewrite_edits(query, table_rewrites, None, &mut nested, edits);
        }
        Expr::Exists { query } | Expr::Subquery(query) => {
            let mut nested = cte_names.to_vec();
            collect_rewrite_edits(query, table_rewrites, None, &mut nested, edits);
        }
    }
}

fn collect_factor_edits(
    factor: &TableFactor,
    table_rewrites: &BTreeMap<String, TableRewrite>,
    cte_names: &[String],
    edits: &mut Vec<(usize, usize, String)>,
) {
    match factor {
        TableFactor::Table {
            name,
            name_span,
            alias,
            has_time_travel,
            ..
        } => {
            // An explicit `AT (...)` pin in the model is authoritative for snapshot-pinning and
            // delta rewrites; name-only rewrites still apply.
            if cte_names.iter().any(|c| c.eq_ignore_ascii_case(name)) {
                return;
            }
            let rw = table_rewrites.get(name).or_else(|| {
                table_rewrites
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(name))
                    .map(|(_, v)| v)
            });
            if let Some(rw) = rw
                && !(*has_time_travel && rw.keep_explicit_time_travel)
            {
                let mut rep = rw.replacement.clone();
                if rw.preserve_alias && alias.is_none() {
                    let base = name.rsplit('.').next().unwrap_or(name.as_str());
                    rep.push_str(" AS ");
                    rep.push_str(&quote_sql_ident(base));
                }
                edits.push((name_span.start, name_span.end, rep));
            }
        }
        TableFactor::Subquery { query, .. } => {
            let mut nested = cte_names.to_vec();
            collect_rewrite_edits(query, table_rewrites, None, &mut nested, edits);
        }
    }
}

/// Builds mathematically exact key-scoped Z-set delta SQL for a single-source
/// `GROUP BY` [`QueryKind::LinearAggregate`] query.
///
/// For every group key touched in `__gf_delta_0`, emits:
/// - New aggregate state from `src AT (VERSION => <to_tok>)` with `__gf_zset_weight = +1`
/// - Old aggregate state from `src AT (VERSION => <from_id>)` with `__gf_zset_weight = -1`
///
/// Matching uses SQL null-safe `IS NOT DISTINCT FROM` so `NULL` group keys,
/// `NULL` aggregate values (`SUM` over all-NULL rows), zero-out groups, empty
/// tables, and refills match full recomputation identically.
#[expect(
    clippy::too_many_arguments,
    reason = "SQL delta builder threads explicit model, query, snapshot, and input column metadata"
)]
pub fn build_linear_aggregate_delta_sql(
    model_name: &str,
    sql: &str,
    query: &Query,
    delta_cte_sql: &str,
    src_table: &str,
    from_snap: Option<i64>,
    to_tok: &str,
    input_columns: &[String],
) -> Option<String> {
    let SetExpr::Select(sel) = &query.body else {
        return None;
    };
    let twj = sel.from.first()?;
    let TableFactor::Table { alias, .. } = &twj.relation else {
        return None;
    };
    if sel.group_by.is_empty() {
        return None;
    }

    let effective_alias = quote_sql_ident(
        alias
            .as_deref()
            .unwrap_or_else(|| src_table.rsplit('.').next().unwrap_or(src_table)),
    );
    let quoted_src_table = quote_sql_relation(src_table);
    let select_list = sql[sel.select_list_start..sel.select_list_end].trim();
    let where_sql = sel
        .where_clause
        .as_ref()
        .map(|(_, span)| sql[span.start..span.end].trim());
    let known_inputs = (!input_columns.is_empty()).then_some(input_columns);
    let group_exprs: Vec<String> = sel
        .group_by
        .iter()
        .map(|(g_expr, span)| {
            if let Some(resolved_span) = resolve_group_by_alias_span(sel, g_expr, known_inputs) {
                sql[resolved_span.start..resolved_span.end]
                    .trim()
                    .to_owned()
            } else if let Expr::Ident(parts) = g_expr
                && parts.len() == 1
                && select_has_output_alias(sel, &parts[0])
            {
                // Qualify bare input column when shadowed by a same-named output alias so
                // `GROUP BY` always binds to the input column rather than the output alias.
                format!("{effective_alias}.{}", quote_sql_ident(&parts[0]))
            } else {
                sql[span.start..span.end].trim().to_owned()
            }
        })
        .collect();
    let group_by_list = group_exprs.join(", ");

    let key_projections = group_exprs
        .iter()
        .enumerate()
        .map(|(i, expr)| format!("{expr} AS __gk_{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let key_join_cond = group_exprs
        .iter()
        .enumerate()
        .map(|(i, expr)| format!("({expr}) IS NOT DISTINCT FROM __gf_k.__gk_{i}"))
        .collect::<Vec<_>>()
        .join(" AND ");

    let where_clause_str = where_sql
        .map(|w| format!("\nWHERE {w}"))
        .unwrap_or_default();

    let keys_cte = format!(
        "__gf_keys AS (\n  SELECT DISTINCT {key_projections}\n  FROM __gf_delta_0 AS {effective_alias}{where_clause_str}\n)"
    );

    let src_at_to = pin_relation_at_version(&quoted_src_table, to_tok);
    let new_branch = format!(
        "SELECT {select_list}, CAST(1 AS BIGINT) AS {INTERNAL_WEIGHT_COL}\nFROM {src_at_to} AS {effective_alias}\nINNER JOIN __gf_keys AS __gf_k ON {key_join_cond}{where_clause_str}\nGROUP BY {group_by_list}"
    );

    if let Some(from_id) = from_snap {
        let src_at_from = pin_relation_at_version(&quoted_src_table, from_id);
        let old_branch = format!(
            "SELECT {select_list}, CAST(-1 AS BIGINT) AS {INTERNAL_WEIGHT_COL}\nFROM {src_at_from} AS {effective_alias}\nINNER JOIN __gf_keys AS __gf_k ON {key_join_cond}{where_clause_str}\nGROUP BY {group_by_list}"
        );
        Some(format!(
            "-- GOOSEFLOW INCREMENTAL LINEAR AGGREGATE ({model_name})\nWITH {delta_cte_sql},\n{keys_cte}\n{new_branch}\nUNION ALL\n{old_branch}"
        ))
    } else {
        Some(format!(
            "-- GOOSEFLOW INCREMENTAL LINEAR AGGREGATE INITIAL ({model_name})\nWITH {delta_cte_sql},\n{keys_cte}\n{new_branch}"
        ))
    }
}

/// Builds a direct O(delta + |groups|) algebraic pure-append `CREATE OR REPLACE TABLE`
/// statement for single-source `GROUP BY` `COUNT` / `SUM` queries, avoiding any re-scan of
/// the base table by merging delta group accumulators directly against
/// `target AT (VERSION => prev_snap)` via null-safe `FULL OUTER JOIN` (`IS NOT DISTINCT FROM`).
///
/// Returns `None` if the query shape is outside the exact algebraic fragment (e.g. arithmetic
/// wrapping an aggregate, unprojected group keys, or `HAVING`), in which case the caller
/// safely falls back to key-scoped recomputation.
#[expect(
    clippy::too_many_arguments,
    reason = "Algebraic publish builder threads explicit target, query, delta CTE, and input column metadata"
)]
pub fn build_algebraic_pure_append_aggregate_publish_sql(
    target_table: &str,
    prev_snap: i64,
    data_columns: &[String],
    sql: &str,
    query: &Query,
    delta_cte_sql: &str,
    src_table: &str,
    input_columns: &[String],
) -> Option<String> {
    let SetExpr::Select(sel) = &query.body else {
        return None;
    };
    if sel.distinct
        || sel.group_by.is_empty()
        || sel.group_by_has_modifiers
        || sel.having.is_some()
        || sel.from.len() != 1
        || sel.items.len() != data_columns.len()
    {
        return None;
    }
    let twj = sel.from.first()?;
    if !twj.joins.is_empty() {
        return None;
    }
    let TableFactor::Table { alias, .. } = &twj.relation else {
        return None;
    };

    let effective_alias = quote_sql_ident(
        alias
            .as_deref()
            .unwrap_or_else(|| src_table.rsplit('.').next().unwrap_or(src_table)),
    );
    let quoted_target = quote_sql_relation(target_table);
    let where_clause_str = sel
        .where_clause
        .as_ref()
        .map(|(_, span)| format!("\nWHERE {}", sql[span.start..span.end].trim()))
        .unwrap_or_default();

    let known_inputs = (!input_columns.is_empty()).then_some(input_columns);
    let group_exprs: Vec<&str> = sel
        .group_by
        .iter()
        .map(|(g_expr, span)| {
            let resolved_span =
                resolve_group_by_alias_span(sel, g_expr, known_inputs).unwrap_or(*span);
            sql[resolved_span.start..resolved_span.end].trim()
        })
        .collect();
    let group_norms: Vec<String> = group_exprs
        .iter()
        .map(|e| normalize_sql_tokens(e).unwrap_or_else(|_| (*e).to_owned()))
        .collect();

    enum AggItem<'a> {
        GroupKey(usize),
        Count(&'a str),
        Sum(&'a str),
    }

    let mut items = Vec::with_capacity(sel.items.len());
    let mut group_to_target_col: Vec<Option<&str>> = vec![None; group_exprs.len()];

    for (idx, item) in sel.items.iter().enumerate() {
        let SelectItem::Expr {
            expr, expr_span, ..
        } = item
        else {
            return None;
        };
        let raw_expr = sql[expr_span.start..expr_span.end].trim();
        let norm_expr = normalize_sql_tokens(raw_expr).unwrap_or_else(|_| raw_expr.to_owned());

        if let Some(g_idx) = group_norms.iter().position(|gn| gn == &norm_expr) {
            if group_to_target_col[g_idx].is_none() {
                group_to_target_col[g_idx] = Some(data_columns[idx].as_str());
            }
            items.push(AggItem::GroupKey(g_idx));
            continue;
        }
        if let Expr::Function {
            name,
            args,
            distinct: false,
            filter: None,
            over: false,
            ..
        } = expr
            && args.len() == 1
        {
            if name.eq_ignore_ascii_case("COUNT") {
                items.push(AggItem::Count(raw_expr));
                continue;
            }
            if name.eq_ignore_ascii_case("SUM") {
                items.push(AggItem::Sum(raw_expr));
                continue;
            }
        }
        return None;
    }

    if group_to_target_col.iter().any(Option::is_none) {
        return None;
    }

    let mut delta_selects = Vec::new();
    for (g_idx, g_expr) in group_exprs.iter().enumerate() {
        delta_selects.push(format!("{g_expr} AS __gf_g{g_idx}"));
    }
    for (i, item) in items.iter().enumerate() {
        match item {
            AggItem::GroupKey(_) => {}
            AggItem::Count(raw) | AggItem::Sum(raw) => {
                delta_selects.push(format!("{raw} AS __gf_a{i}"));
            }
        }
    }

    let join_cond = group_to_target_col
        .iter()
        .enumerate()
        .map(|(g_idx, col)| {
            let qc = quote_sql_ident(col.unwrap());
            format!("__gf_old.{qc} IS NOT DISTINCT FROM __gf_d.__gf_g{g_idx}")
        })
        .collect::<Vec<_>>()
        .join(" AND ");

    let mut merge_selects = Vec::with_capacity(items.len());
    for (i, item) in items.iter().enumerate() {
        let qc = quote_sql_ident(&data_columns[i]);
        match item {
            AggItem::GroupKey(g_idx) => {
                merge_selects.push(format!(
                    "CASE WHEN __gf_d.__gf_has_d IS NOT NULL THEN __gf_d.__gf_g{g_idx} ELSE __gf_old.{qc} END AS {qc}"
                ));
            }
            AggItem::Count(_) => {
                merge_selects.push(format!(
                    "COALESCE(__gf_old.{qc}, CAST(0 AS BIGINT)) + COALESCE(__gf_d.__gf_a{i}, CAST(0 AS BIGINT)) AS {qc}"
                ));
            }
            AggItem::Sum(_) => {
                merge_selects.push(format!(
                    "CASE WHEN __gf_old.{qc} IS NULL THEN __gf_d.__gf_a{i} WHEN __gf_d.__gf_a{i} IS NULL THEN __gf_old.{qc} ELSE __gf_old.{qc} + __gf_d.__gf_a{i} END AS {qc}"
                ));
            }
        }
    }

    let group_by_list = group_exprs.join(", ");
    let target_at_prev = pin_relation_at_version(&quoted_target, prev_snap);
    Some(format!(
        "CREATE OR REPLACE TABLE {quoted_target} USING ICEBERG AS\n\
         WITH {delta_cte_sql},\n\
         __gf_agg_delta AS (\n  \
           SELECT {}\n  \
           FROM __gf_delta_0 AS {effective_alias}{where_clause_str}\n  \
           GROUP BY {group_by_list}\n\
         ),\n\
         __gf_old AS (\n  \
           SELECT * FROM {target_at_prev}\n\
         )\n\
         SELECT {}\n\
         FROM __gf_old\n\
         FULL OUTER JOIN (SELECT 1 AS __gf_has_d, * FROM __gf_agg_delta) AS __gf_d\n  \
           ON {join_cond}",
        delta_selects.join(", "),
        merge_selects.join(",\n  "),
    ))
}

pub(crate) fn query_uses_wildcard_for_source(sql: &str, source: &SourceReference) -> bool {
    // A ScopeQL pipeline with no SELECT or AGGREGATE stage implicitly projects all columns (`*`).
    if let Ok(parsed) = parse_select_query(sql)
        && let SetExpr::ScopePipeline(pipe) = &parsed.body
        && !pipe.clauses.iter().any(|c| {
            matches!(
                c,
                ScopeClause::Select { .. } | ScopeClause::Aggregate { .. }
            )
        })
    {
        return true;
    }
    let Ok(tokens) = lex_sql(sql) else {
        return true;
    };
    let alias = source
        .alias
        .as_deref()
        .unwrap_or_else(|| source.table.rsplit('.').next().unwrap_or_default());
    for (i, t) in tokens.iter().enumerate() {
        let prior = i.checked_sub(1).map(|p| &tokens[p]);
        let dotted = prior.is_some_and(|p| p.is_sym("."));
        if dotted
            && i >= 2
            && tokens[i - 2]
                .as_ident_text()
                .is_some_and(|n| !n.eq_ignore_ascii_case(alias))
        {
            continue;
        }
        if t.is_sym("*")
            && (dotted
                || prior.is_some_and(|p| {
                    p.is_kw("SELECT") || p.is_kw("DISTINCT") || p.is_kw("ALL") || p.is_sym(",")
                }))
        {
            return true;
        }
    }
    false
}

pub(crate) fn referenced_fields<'a>(
    sql: &str,
    source: &SourceReference,
    fields: &'a [(i64, String, String, bool)],
) -> Result<Vec<&'a (i64, String, String, bool)>> {
    if query_uses_wildcard_for_source(sql, source) {
        return Ok(fields.iter().collect());
    }
    let tokens = lex_sql(sql)?;
    let mut names = std::collections::BTreeSet::new();
    let alias = source
        .alias
        .as_deref()
        .unwrap_or_else(|| source.table.rsplit('.').next().unwrap_or_default());
    for (i, t) in tokens.iter().enumerate() {
        let prior = i.checked_sub(1).map(|p| &tokens[p]);
        let dotted = prior.is_some_and(|p| p.is_sym("."));
        if dotted
            && i >= 2
            && tokens[i - 2]
                .as_ident_text()
                .is_some_and(|n| !n.eq_ignore_ascii_case(alias))
        {
            continue;
        }
        if t.is_sym("*")
            && (dotted
                || prior.is_some_and(|p| {
                    p.is_kw("SELECT") || p.is_kw("DISTINCT") || p.is_kw("ALL") || p.is_sym(",")
                }))
        {
            return Ok(fields.iter().collect());
        }
        if let Some(n) = t.as_ident_text()
            && !tokens
                .get(i + 1)
                .is_some_and(|p| p.is_sym(".") || p.is_sym("("))
            && !prior.is_some_and(|p| p.is_kw("AS") || p.is_kw("FROM") || p.is_kw("JOIN"))
        {
            names.insert(n.to_ascii_lowercase());
        }
    }
    Ok(fields
        .iter()
        .filter(|(_, name, _, _)| names.contains(&name.to_ascii_lowercase()))
        .collect())
}
