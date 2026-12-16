// Copyright 2026 GooseFlow Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Declarative SQL parser for `CREATE DYNAMIC TABLE` models (`models/*.sql`).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;

use gooseflow_plan::RefreshMode;
use serde::Deserialize;
use serde::Serialize;

use crate::error::FlockError;
use crate::error::OptionExt;
use crate::error::Result;
use crate::error::ResultExt;
use crate::error::bail;
use crate::error::ensure;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum PriorityTier {
    P0,
    #[default]
    P1,
    P2,
}

impl PriorityTier {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "P0" => Ok(Self::P0),
            "P1" => Ok(Self::P1),
            "P2" => Ok(Self::P2),
            other => bail!(FlockError::new(format!(
                "invalid priority tier `{other}`, expected P0, P1, or P2"
            ))),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TargetLagSpec {
    /// Explicit maximum staleness bound.
    Duration(Duration),
    /// Inherit the tightest effective lag of all downstream Dynamic Tables.
    Downstream,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryKind {
    /// Stateless projection and/or filter over a single source table.
    SelectFilter,
    /// Inner equi-join over two source tables (`Δ(A ⋈ B) = (ΔA ⋈ B_old) ∪ (A_new ⋈ ΔB)`).
    EquiJoin,
    /// Retractable linear group-by aggregate (`SUM`, `COUNT`) over one or more sources.
    LinearAggregate,
    /// `UNION ALL` of independent branches.
    UnionAll,
    /// Query containing non-retractable or stateful operators requiring `FULL` refresh.
    FullOnly,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IvmCapability {
    pub kind: QueryKind,
    pub incremental_supported: bool,
    pub fallback_reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceReference {
    pub table: String,
    pub alias: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum FailurePolicy {
    Block,
    Warn,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QualityCheck {
    pub name: String,
    pub predicate_sql: String,
    pub on_failure: FailurePolicy,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DynamicTableModel {
    pub name: String,
    pub target_lag: TargetLagSpec,
    pub refresh_mode: RefreshMode,
    pub priority: PriorityTier,
    pub consistent_root_cut: bool,
    /// Threshold (0.0..=1.0) above which upstream FULL replacement degrades this
    /// downstream table to FULL rather than two-snapshot diff IVM.
    pub full_fallback_ratio_pct: u8,
    #[serde(default)]
    pub checks: Vec<QualityCheck>,
    pub query_sql: String,
    pub sources: Vec<SourceReference>,
    pub capability: IvmCapability,
    pub with_options: BTreeMap<String, String>,
}

impl DynamicTableModel {
    pub fn source_names(&self) -> Vec<String> {
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for s in &self.sources {
            if seen.insert(s.table.clone()) {
                out.push(s.table.clone());
            }
        }
        out
    }
}

/// Parse one or more semicolon-separated `CREATE DYNAMIC TABLE` statements.
pub fn parse_models_sql(input: &str) -> Result<Vec<DynamicTableModel>> {
    let cleaned = strip_sql_comments(input);
    let mut models = Vec::new();
    for stmt in split_statements(&cleaned) {
        let trimmed = stmt.trim();
        if trimmed.is_empty() {
            continue;
        }
        models.push(parse_dynamic_table(trimmed)?);
    }
    ensure!(
        !models.is_empty(),
        FlockError::new("no CREATE DYNAMIC TABLE statements found")
    );
    Ok(models)
}

/// Parse a single `CREATE [OR REPLACE] DYNAMIC TABLE ... AS <SELECT>` statement.
pub fn parse_dynamic_table(statement: &str) -> Result<DynamicTableModel> {
    let cleaned = strip_sql_comments(statement);
    let s = cleaned.trim().trim_end_matches(';').trim();
    let (header, query_sql) = split_at_top_level_as(s)?;
    let query_sql = query_sql.trim().to_owned();
    ensure!(
        !query_sql.is_empty(),
        FlockError::new("empty query body after AS")
    );

    let tokens = tokenize_header(header)?;
    let mut pos = 0usize;
    expect_kw(&tokens, &mut pos, "CREATE")?;
    if peek_kw(&tokens, pos, "OR") {
        pos += 1;
        expect_kw(&tokens, &mut pos, "REPLACE")?;
    }
    expect_kw(&tokens, &mut pos, "DYNAMIC")?;
    expect_kw(&tokens, &mut pos, "TABLE")?;
    let name = tokens
        .get(pos)
        .cloned()
        .ok_or_raise(|| FlockError::new("missing dynamic table name"))?;
    pos += 1;

    let mut target_lag: Option<TargetLagSpec> = None;
    let mut refresh_mode = RefreshMode::Auto;
    let mut priority = PriorityTier::P1;
    let mut consistent_root_cut = true;
    let mut full_fallback_ratio_pct = 50u8;
    let mut checks = Vec::<QualityCheck>::new();
    let mut with_options = BTreeMap::new();

    while pos < tokens.len() {
        let kw = tokens[pos].to_ascii_uppercase();
        match kw.as_str() {
            "ASSERT" | "CHECK" => {
                pos += 1;
                let body = tokens
                    .get(pos)
                    .and_then(|t| t.strip_prefix('(')?.strip_suffix(')'))
                    .ok_or_raise(|| FlockError::new("expected parenthesized quality check"))?;
                pos += 1;
                let (label, predicate) = if kw == "CHECK" {
                    let (label, predicate) = body
                        .split_once(':')
                        .ok_or_raise(|| FlockError::new("expected CHECK (name: predicate)"))?;
                    (label.trim().to_owned(), predicate)
                } else {
                    (format!("assert_{}", checks.len() + 1), body)
                };
                ensure!(
                    !label.is_empty()
                        && label.bytes().all(is_ident_char)
                        && !checks.iter().any(|c| c.name.eq_ignore_ascii_case(&label)),
                    FlockError::new(format!("invalid or duplicate check name '{label}'"))
                );
                ensure!(
                    !predicate.trim().is_empty(),
                    FlockError::new("empty quality predicate")
                );
                let mut on_failure = FailurePolicy::Block;
                if peek_kw(&tokens, pos, "ON") {
                    pos += 1;
                    expect_kw(&tokens, &mut pos, "FAILURE")?;
                    if peek_kw(&tokens, pos, "WARN") {
                        pos += 1;
                        on_failure = FailurePolicy::Warn;
                    } else {
                        expect_kw(&tokens, &mut pos, "BLOCK")?;
                    }
                }
                checks.push(QualityCheck {
                    name: label,
                    predicate_sql: predicate.trim().into(),
                    on_failure,
                });
            }
            "TARGET_LAG" => {
                pos += 1;
                expect_token(&tokens, &mut pos, "=")?;
                let raw = tokens
                    .get(pos)
                    .ok_or_raise(|| FlockError::new("missing TARGET_LAG value"))?;
                pos += 1;
                target_lag = Some(parse_target_lag(raw)?);
            }
            "REFRESH_MODE" => {
                pos += 1;
                expect_token(&tokens, &mut pos, "=")?;
                let raw = tokens
                    .get(pos)
                    .ok_or_raise(|| FlockError::new("missing REFRESH_MODE value"))?;
                pos += 1;
                refresh_mode = parse_refresh_mode(raw)?;
            }
            "WITH" => {
                pos += 1;
                expect_token(&tokens, &mut pos, "(")?;
                while pos < tokens.len() && tokens[pos] != ")" {
                    let key = unquote(&tokens[pos]).to_ascii_lowercase();
                    pos += 1;
                    expect_token(&tokens, &mut pos, "=")?;
                    let val = unquote(tokens.get(pos).ok_or_raise(|| {
                        FlockError::new(format!("missing WITH value for `{key}`"))
                    })?);
                    pos += 1;
                    match key.as_str() {
                        "priority" => priority = PriorityTier::parse(&val)?,
                        "consistent_root_cut" => {
                            consistent_root_cut = parse_bool(&val)?;
                        }
                        "full_fallback_ratio_pct" => {
                            let pct: u8 = val.parse::<u8>().or_raise(|| {
                                FlockError::new(format!("invalid full_fallback_ratio_pct `{val}`"))
                            })?;
                            ensure!(
                                pct <= 100,
                                FlockError::new(
                                    "full_fallback_ratio_pct must be between 0 and 100"
                                )
                            );
                            full_fallback_ratio_pct = pct;
                        }
                        _ => {
                            with_options.insert(key, val);
                        }
                    }
                    if tokens.get(pos).is_some_and(|t| t == ",") {
                        pos += 1;
                    }
                }
                expect_token(&tokens, &mut pos, ")")?;
            }
            other => bail!(FlockError::new(format!(
                "unexpected clause `{other}` in CREATE DYNAMIC TABLE `{name}`"
            ))),
        }
    }

    let target_lag = target_lag.unwrap_or(TargetLagSpec::Downstream);
    let sources = extract_query_sources(&query_sql);
    ensure!(
        !sources.is_empty(),
        FlockError::new(format!(
            "dynamic table `{name}` query references no FROM/JOIN source tables"
        ))
    );
    let capability = classify_query(&query_sql, sources.len());

    Ok(DynamicTableModel {
        name,
        target_lag,
        refresh_mode,
        priority,
        consistent_root_cut,
        full_fallback_ratio_pct,
        checks,
        query_sql,
        sources,
        capability,
        with_options,
    })
}

fn parse_target_lag(raw: &str) -> Result<TargetLagSpec> {
    let val = unquote(raw).trim().to_owned();
    if val.eq_ignore_ascii_case("DOWNSTREAM") {
        return Ok(TargetLagSpec::Downstream);
    }
    let parts: Vec<&str> = val.split_whitespace().collect();
    ensure!(
        parts.len() == 2,
        FlockError::new(format!(
            "invalid TARGET_LAG `{val}`, expected '<n> seconds|minutes|hours' or DOWNSTREAM"
        ))
    );
    let n: u64 = parts[0]
        .parse::<u64>()
        .or_raise(|| FlockError::new(format!("invalid duration number in TARGET_LAG `{val}`")))?;
    ensure!(
        n > 0,
        FlockError::new("TARGET_LAG duration must be positive")
    );
    let secs = match parts[1].to_ascii_lowercase().as_str() {
        "s" | "sec" | "secs" | "second" | "seconds" => n,
        "m" | "min" | "mins" | "minute" | "minutes" => n.saturating_mul(60),
        "h" | "hr" | "hrs" | "hour" | "hours" => n.saturating_mul(3600),
        unit => bail!(FlockError::new(format!(
            "unsupported TARGET_LAG unit `{unit}`"
        ))),
    };
    Ok(TargetLagSpec::Duration(Duration::from_secs(secs)))
}

fn parse_refresh_mode(raw: &str) -> Result<RefreshMode> {
    match unquote(raw).trim().to_ascii_uppercase().as_str() {
        "AUTO" => Ok(RefreshMode::Auto),
        "INCREMENTAL" => Ok(RefreshMode::Incremental),
        "FULL" => Ok(RefreshMode::Full),
        other => bail!(FlockError::new(format!(
            "invalid REFRESH_MODE `{other}`, expected AUTO, INCREMENTAL, or FULL"
        ))),
    }
}

fn parse_bool(raw: &str) -> Result<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        other => bail!(FlockError::new(format!("invalid boolean `{other}`"))),
    }
}

fn unquote(s: &str) -> String {
    let t = s.trim();
    if (t.starts_with('\'') && t.ends_with('\'') && t.len() >= 2)
        || (t.starts_with('"') && t.ends_with('"') && t.len() >= 2)
    {
        t[1..t.len() - 1].to_owned()
    } else {
        t.to_owned()
    }
}

fn strip_sql_comments(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    let mut in_single = false;
    while let Some(c) = chars.next() {
        if c == '\'' {
            in_single = !in_single;
            out.push(c);
            continue;
        }
        if !in_single && c == '-' && chars.peek() == Some(&'-') {
            for nc in chars.by_ref() {
                if nc == '\n' {
                    out.push('\n');
                    break;
                }
            }
            continue;
        }
        out.push(c);
    }
    out
}

fn split_statements(input: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut in_single = false;
    let mut depth = 0usize;
    for (i, ch) in input.char_indices() {
        match ch {
            '\'' => in_single = !in_single,
            '(' if !in_single => depth += 1,
            ')' if !in_single => depth = depth.saturating_sub(1),
            ';' if !in_single && depth == 0 => {
                parts.push(&input[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    if start < input.len() {
        parts.push(&input[start..]);
    }
    parts
}

fn split_at_top_level_as(s: &str) -> Result<(&str, &str)> {
    let bytes = s.as_bytes();
    let mut in_single = false;
    let mut depth = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if !in_single {
            if b == b'(' {
                depth += 1;
            } else if b == b')' {
                depth = depth.saturating_sub(1);
            } else if depth == 0
                && i + 2 <= bytes.len()
                && bytes[i..i + 2].eq_ignore_ascii_case(b"AS")
            {
                let before_ok = i == 0 || !is_ident_char(bytes[i - 1]);
                let after_ok = i + 2 == bytes.len() || !is_ident_char(bytes[i + 2]);
                if before_ok && after_ok {
                    return Ok((&s[..i], &s[i + 2..]));
                }
            }
        }
        i += 1;
    }
    bail!(FlockError::new(
        "missing top-level AS <SELECT ...> in CREATE DYNAMIC TABLE"
    ))
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'.'
}

fn tokenize_header(header: &str) -> Result<Vec<String>> {
    let mut tokens = Vec::new();
    let mut chars = header.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
            continue;
        }
        // Keep the original expression intact: splitting operators like >= or
        // joining quoted strings would silently change the predicate.
        if c == '('
            && tokens.last().is_some_and(|t: &String| {
                t.eq_ignore_ascii_case("CHECK") || t.eq_ignore_ascii_case("ASSERT")
            })
        {
            let mut body = String::new();
            let mut depth = 0;
            let mut quote = None;
            for ch in chars.by_ref() {
                body.push(ch);
                if let Some(q) = quote {
                    if ch == q {
                        quote = None;
                    }
                    continue;
                }
                match ch {
                    '\'' | '"' => quote = Some(ch),
                    '(' => depth += 1,
                    ')' => {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    ';' => bail!(FlockError::new("expected a single quality predicate")),
                    _ => {}
                }
            }
            ensure!(depth == 0, FlockError::new("unterminated quality check"));
            tokens.push(body);
            continue;
        }
        if matches!(c, '=' | '(' | ')' | ',') {
            tokens.push(c.to_string());
            chars.next();
            continue;
        }
        if c == '\'' || c == '"' {
            let quote = c;
            let mut buf = String::new();
            buf.push(chars.next().unwrap());
            for nc in chars.by_ref() {
                buf.push(nc);
                if nc == quote {
                    break;
                }
            }
            tokens.push(buf);
            continue;
        }
        let mut buf = String::new();
        while let Some(&nc) = chars.peek() {
            if nc.is_whitespace() || matches!(nc, '=' | '(' | ')' | ',') {
                break;
            }
            buf.push(nc);
            chars.next();
        }
        tokens.push(buf);
    }
    Ok(tokens)
}

fn peek_kw(tokens: &[String], pos: usize, kw: &str) -> bool {
    tokens.get(pos).is_some_and(|t| t.eq_ignore_ascii_case(kw))
}

fn expect_kw(tokens: &[String], pos: &mut usize, kw: &str) -> Result<()> {
    ensure!(
        peek_kw(tokens, *pos, kw),
        FlockError::new(format!(
            "expected keyword `{kw}`, found `{}`",
            tokens.get(*pos).map_or("<eof>", String::as_str)
        ))
    );
    *pos += 1;
    Ok(())
}

fn expect_token(tokens: &[String], pos: &mut usize, expected: &str) -> Result<()> {
    ensure!(
        tokens.get(*pos).is_some_and(|t| t == expected),
        FlockError::new(format!(
            "expected `{expected}`, found `{}`",
            tokens.get(*pos).map_or("<eof>", String::as_str)
        ))
    );
    *pos += 1;
    Ok(())
}

fn extract_query_sources(query_sql: &str) -> Vec<SourceReference> {
    let words = tokenize_sql_words(query_sql);
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < words.len() {
        let w = words[i].to_ascii_uppercase();
        if (w == "FROM" || w == "JOIN") && i + 1 < words.len() {
            let candidate = &words[i + 1];
            if candidate != "(" && !is_sql_clause_kw(candidate) {
                let mut alias = None;
                if i + 2 < words.len() {
                    let next = &words[i + 2];
                    if next.eq_ignore_ascii_case("AS") && i + 3 < words.len() {
                        alias = Some(words[i + 3].clone());
                    } else if !is_sql_clause_kw(next) && !matches!(next.as_str(), "," | ")" | ";") {
                        alias = Some(next.clone());
                    }
                }
                out.push(SourceReference {
                    table: candidate.clone(),
                    alias,
                });
            }
        }
        i += 1;
    }
    out
}

fn tokenize_sql_words(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut chars = sql.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
            continue;
        }
        if c == '\'' {
            chars.next();
            for nc in chars.by_ref() {
                if nc == '\'' {
                    break;
                }
            }
            continue;
        }
        if matches!(c, '(' | ')' | ',' | ';') {
            out.push(c.to_string());
            chars.next();
            continue;
        }
        let mut buf = String::new();
        while let Some(&nc) = chars.peek() {
            if nc.is_whitespace() || matches!(nc, '(' | ')' | ',' | ';' | '\'') {
                break;
            }
            buf.push(nc);
            chars.next();
        }
        if !buf.is_empty() {
            out.push(buf);
        }
    }
    out
}

fn is_sql_clause_kw(w: &str) -> bool {
    matches!(
        w.to_ascii_uppercase().as_str(),
        "WHERE"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "FULL"
            | "CROSS"
            | "ON"
            | "GROUP"
            | "ORDER"
            | "HAVING"
            | "LIMIT"
            | "UNION"
            | "SET"
            | "SELECT"
            | "VERSION"
    )
}

fn classify_query(query_sql: &str, source_count: usize) -> IvmCapability {
    let upper = query_sql.to_ascii_uppercase();
    if upper.contains(" OVER ") || upper.contains(" OVER(") {
        return IvmCapability {
            kind: QueryKind::FullOnly,
            incremental_supported: false,
            fallback_reason: Some(
                "window functions require FULL refresh until partition-level window IVM is added"
                    .into(),
            ),
        };
    }
    if upper.contains(" LIMIT ") {
        return IvmCapability {
            kind: QueryKind::FullOnly,
            incremental_supported: false,
            fallback_reason: Some(
                "global LIMIT/Top-K is non-retractable and degrades to FULL refresh".into(),
            ),
        };
    }
    if upper.contains("LEFT JOIN") || upper.contains("RIGHT JOIN") || upper.contains("FULL JOIN") {
        return IvmCapability {
            kind: QueryKind::FullOnly,
            incremental_supported: false,
            fallback_reason: Some(
                "outer joins degrade to FULL refresh in Phase 4 v1 (inner equi-join is incremental)"
                    .into(),
            ),
        };
    }
    if upper.contains("DISTINCT") {
        return IvmCapability {
            kind: QueryKind::FullOnly,
            incremental_supported: false,
            fallback_reason: Some(
                "SELECT DISTINCT requires multiplicity tracking; degrades to FULL refresh".into(),
            ),
        };
    }
    if upper.contains("MIN(") || upper.contains("MAX(") || upper.contains("AVG(") {
        return IvmCapability {
            kind: QueryKind::FullOnly,
            incremental_supported: false,
            fallback_reason: Some(
                "MIN/MAX/AVG aggregates are non-retractable under deletes; use SUM/COUNT for IVM"
                    .into(),
            ),
        };
    }
    if upper.contains("UNION ALL") {
        return IvmCapability {
            kind: QueryKind::UnionAll,
            incremental_supported: true,
            fallback_reason: None,
        };
    }
    if upper.contains("GROUP BY") {
        return IvmCapability {
            kind: QueryKind::LinearAggregate,
            incremental_supported: true,
            fallback_reason: None,
        };
    }
    if upper.contains(" JOIN ") {
        if source_count == 2 {
            return IvmCapability {
                kind: QueryKind::EquiJoin,
                incremental_supported: true,
                fallback_reason: None,
            };
        }
        return IvmCapability {
            kind: QueryKind::FullOnly,
            incremental_supported: false,
            fallback_reason: Some(
                "multi-way joins (>2 inputs) degrade to FULL refresh; split into cascading 2-way DTs for IVM".into(),
            ),
        };
    }
    IvmCapability {
        kind: QueryKind::SelectFilter,
        incremental_supported: true,
        fallback_reason: None,
    }
}
#[test]
fn checks_preserve_expressions_and_reject_ambiguous_rules() -> Result<()> {
    let model = parse_dynamic_table(
        "CREATE DYNAMIC TABLE t CHECK (positive: coalesce(cast(a AS int),0)>=1) ON FAILURE WARN ASSERT (b <> ');:') AS SELECT a,b FROM src",
    )?;
    assert_eq!(
        model.checks[0].predicate_sql,
        "coalesce(cast(a AS int),0)>=1"
    );
    assert_eq!(model.checks[0].on_failure, FailurePolicy::Warn);
    assert_eq!(model.checks[1].name, "assert_2");
    assert_eq!(model.checks[1].on_failure, FailurePolicy::Block);
    for bad in [
        "ASSERT ()",
        "CHECK (x)",
        "CHECK (: x)",
        "CHECK (x: a) CHECK (X: b)",
        "ASSERT (1;2)",
        "ASSERT (a) ON FAILURE IGNORE",
    ] {
        assert!(
            parse_dynamic_table(&format!(
                "CREATE DYNAMIC TABLE t {bad} AS SELECT a FROM src"
            ))
            .is_err()
        );
    }
    Ok(())
}
