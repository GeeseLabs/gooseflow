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

//! Declarative SQL parser for `CREATE FLOW TABLE` models (`models/*.sql`).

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
use crate::sql_ast::classify_query_ast;
use crate::sql_ast::extract_sources_from_query;
use crate::sql_ast::fnv1a_hex64;
use crate::sql_ast::normalize_sql_tokens;
use crate::sql_ast::parse_select_query;
use crate::sql_ast::validate_predicate_expr;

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
pub enum FreshnessSpec {
    /// Explicit maximum staleness bound.
    Duration(Duration),
    /// Inherit the tightest effective freshness of all downstream Flow Tables.
    Downstream,
}

/// Deprecated alias retained for source compatibility during the Flow Table rename.
pub type TargetLagSpec = FreshnessSpec;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryKind {
    /// Stateless projection and/or filter over a single source table.
    SelectFilter,
    /// Inner equi-join over two source tables (`Δ(A ⋈ B) = (ΔA ⋈ B_old) ∪ (A_new ⋈ ΔB)`).
    EquiJoin,
    /// Retractable linear group-by aggregate (`SUM`, `COUNT`) over a single source.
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
pub struct FlowTableModel {
    pub name: String,
    pub freshness: FreshnessSpec,
    pub refresh_mode: RefreshMode,
    pub priority: PriorityTier,
    pub consistent_root_cut: bool,
    /// Threshold (0..=100) above which upstream FULL replacement degrades this
    /// downstream table to FULL rather than two-snapshot diff IVM.
    pub full_fallback_ratio_pct: u8,
    #[serde(default)]
    pub checks: Vec<QualityCheck>,
    pub query_sql: String,
    pub sources: Vec<SourceReference>,
    pub capability: IvmCapability,
    pub with_options: BTreeMap<String, String>,
}

/// Deprecated alias retained for source compatibility during the Flow Table rename.
pub type DynamicTableModel = FlowTableModel;

impl FlowTableModel {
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

    /// Deterministic 16-hex-char fingerprint of the normalized query SQL and
    /// quality checks so any edit to model logic or assertions triggers a
    /// clean `FULL` recomputation and receives a distinct idempotency key.
    pub fn query_hash(&self) -> String {
        let norm_sql =
            normalize_sql_tokens(&self.query_sql).unwrap_or_else(|_| self.query_sql.clone());
        let mut owned: Vec<String> = Vec::with_capacity(1 + self.checks.len() * 3);
        owned.push(norm_sql);
        for check in &self.checks {
            owned.push(check.name.to_ascii_lowercase());
            owned.push(
                normalize_sql_tokens(&check.predicate_sql)
                    .unwrap_or_else(|_| check.predicate_sql.clone()),
            );
            owned.push(match check.on_failure {
                FailurePolicy::Block => "BLOCK".to_owned(),
                FailurePolicy::Warn => "WARN".to_owned(),
            });
        }
        let refs: Vec<&str> = owned.iter().map(String::as_str).collect();
        fnv1a_hex64(&refs)
    }
}

/// Parse one or more semicolon-separated `CREATE FLOW TABLE` statements.
pub fn parse_models_sql(input: &str) -> Result<Vec<FlowTableModel>> {
    let cleaned = strip_sql_comments(input);
    let mut models = Vec::new();
    let mut seen_lower = BTreeSet::new();
    for stmt in split_statements(&cleaned) {
        let trimmed = stmt.trim();
        if trimmed.is_empty() {
            continue;
        }
        let model = parse_flow_table(trimmed)?;
        let key = model.name.to_ascii_lowercase();
        ensure!(
            seen_lower.insert(key),
            FlockError::new(format!("duplicate flow table `{}`", model.name))
        );
        models.push(model);
    }
    ensure!(
        !models.is_empty(),
        FlockError::new("no CREATE FLOW TABLE statements found")
    );
    Ok(models)
}

/// Deprecated alias for [`parse_flow_table`].
pub fn parse_dynamic_table(statement: &str) -> Result<FlowTableModel> {
    parse_flow_table(statement)
}

/// Parse a single `CREATE [OR REPLACE] FLOW TABLE ... AS <SELECT>` statement
/// (also accepts legacy `DYNAMIC TABLE` / `TARGET_LAG` aliases).
pub fn parse_flow_table(statement: &str) -> Result<FlowTableModel> {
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
    if peek_kw(&tokens, pos, "FLOW") || peek_kw(&tokens, pos, "DYNAMIC") {
        pos += 1;
    } else {
        bail!(FlockError::new(format!(
            "expected keyword `FLOW`, found `{}`",
            tokens.get(pos).map_or("<eof>", String::as_str)
        )));
    }
    expect_kw(&tokens, &mut pos, "TABLE")?;
    let name = tokens
        .get(pos)
        .cloned()
        .ok_or_raise(|| FlockError::new("missing flow table name"))?;
    ensure!(
        !name.is_empty() && name.bytes().all(is_ident_char),
        FlockError::new(format!("invalid flow table name `{name}`"))
    );
    pos += 1;

    let mut freshness: Option<FreshnessSpec> = None;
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
                let pred = predicate.trim();
                validate_predicate_expr(pred).or_raise(|| {
                    FlockError::new(format!(
                        "invalid predicate in quality check `{label}` on flow table `{name}`"
                    ))
                })?;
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
                    predicate_sql: pred.to_owned(),
                    on_failure,
                });
            }
            "FRESHNESS" | "TARGET_LAG" => {
                pos += 1;
                expect_token(&tokens, &mut pos, "=")?;
                let raw = tokens
                    .get(pos)
                    .ok_or_raise(|| FlockError::new("missing FRESHNESS value"))?;
                pos += 1;
                freshness = Some(parse_freshness(raw)?);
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
            "INITIALIZE" => {
                pos += 1;
                expect_token(&tokens, &mut pos, "=")?;
                let raw = tokens
                    .get(pos)
                    .ok_or_raise(|| FlockError::new("missing INITIALIZE value"))?;
                pos += 1;
                let init_val = unquote(raw).trim().to_ascii_uppercase();
                ensure!(
                    matches!(init_val.as_str(), "ON_CREATE" | "ON_SCHEDULE"),
                    FlockError::new(format!(
                        "invalid INITIALIZE `{init_val}`, expected ON_CREATE or ON_SCHEDULE"
                    ))
                );
                with_options.insert("initialize".to_owned(), init_val);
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
                "unexpected clause `{other}` in CREATE FLOW TABLE `{name}`"
            ))),
        }
    }

    // Parse & strictly validate the SELECT query body with the SQL AST parser.
    let parsed_query = parse_select_query(&query_sql)
        .or_raise(|| FlockError::new(format!("invalid SELECT query in flow table `{name}`")))?;

    let freshness = freshness.unwrap_or(FreshnessSpec::Downstream);
    let sources = extract_sources_from_query(&parsed_query);
    ensure!(
        !sources.is_empty(),
        FlockError::new(format!(
            "flow table `{name}` query references no FROM/JOIN source tables"
        ))
    );
    let capability = classify_query_ast(&parsed_query);

    Ok(FlowTableModel {
        name,
        freshness,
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

fn parse_freshness(raw: &str) -> Result<FreshnessSpec> {
    let val = unquote(raw).trim().to_owned();
    if val.eq_ignore_ascii_case("DOWNSTREAM") {
        return Ok(FreshnessSpec::Downstream);
    }
    let parts: Vec<&str> = val.split_whitespace().collect();
    let (num_str, unit_str) = if parts.len() == 2 {
        (parts[0], parts[1])
    } else if parts.len() == 1 {
        let token = parts[0];
        let split_at = token
            .bytes()
            .position(|b| !b.is_ascii_digit())
            .unwrap_or(token.len());
        ensure!(
            split_at > 0 && split_at < token.len(),
            FlockError::new(format!(
                "invalid FRESHNESS `{val}`, expected '<n>s|m|h', '<n> seconds|minutes|hours', or DOWNSTREAM"
            ))
        );
        (&token[..split_at], &token[split_at..])
    } else {
        bail!(FlockError::new(format!(
            "invalid FRESHNESS `{val}`, expected '<n>s|m|h', '<n> seconds|minutes|hours', or DOWNSTREAM"
        )));
    };
    let n: u64 = num_str
        .parse::<u64>()
        .or_raise(|| FlockError::new(format!("invalid duration number in FRESHNESS `{val}`")))?;
    ensure!(
        n > 0,
        FlockError::new("FRESHNESS duration must be positive")
    );
    let secs = match unit_str.to_ascii_lowercase().as_str() {
        "s" | "sec" | "secs" | "second" | "seconds" => n,
        "m" | "min" | "mins" | "minute" | "minutes" => n.saturating_mul(60),
        "h" | "hr" | "hrs" | "hour" | "hours" => n.saturating_mul(3600),
        unit => bail!(FlockError::new(format!(
            "unsupported FRESHNESS unit `{unit}`"
        ))),
    };
    Ok(FreshnessSpec::Duration(Duration::from_secs(secs)))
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
    let mut in_double = false;
    while let Some(c) = chars.next() {
        if c == '\'' && !in_double {
            in_single = !in_single;
            out.push(c);
            continue;
        }
        if c == '"' && !in_single {
            in_double = !in_double;
            out.push(c);
            continue;
        }
        if !in_single && !in_double && c == '-' && chars.peek() == Some(&'-') {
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
        "missing top-level AS <SELECT ...> in CREATE FLOW TABLE"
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
            let mut closed = false;
            for nc in chars.by_ref() {
                buf.push(nc);
                if nc == quote {
                    closed = true;
                    break;
                }
            }
            ensure!(
                closed,
                FlockError::new("unterminated quoted string in header")
            );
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checks_preserve_expressions_and_reject_ambiguous_rules() -> Result<()> {
        let model = parse_flow_table(
            "CREATE FLOW TABLE t CHECK (positive: coalesce(cast(a AS int),0)>=1) ON FAILURE WARN ASSERT (b <> ');:') AS SELECT a,b FROM src",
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
                parse_flow_table(&format!("CREATE FLOW TABLE t {bad} AS SELECT a FROM src"))
                    .is_err()
            );
        }
        Ok(())
    }

    #[test]
    fn query_hash_changes_on_sql_or_check_edits_and_ignores_whitespace() -> Result<()> {
        let m1 = parse_flow_table(
            "CREATE FLOW TABLE t FRESHNESS = '30s' AS SELECT id, amt FROM orders;",
        )?;
        let m2 = parse_flow_table(
            "CREATE FLOW TABLE t FRESHNESS = '30 seconds' AS SELECT  id,\n  amt -- comment\nFROM orders;",
        )?;
        let m3 = parse_flow_table(
            "CREATE FLOW TABLE t FRESHNESS = '30s' AS SELECT id, amt FROM orders WHERE id = 1;",
        )?;
        let m4 = parse_flow_table(
            "CREATE FLOW TABLE t FRESHNESS = '30s' CHECK (pos: amt > 0) AS SELECT id, amt FROM orders;",
        )?;
        assert_eq!(
            m1.freshness,
            FreshnessSpec::Duration(Duration::from_secs(30))
        );
        assert_eq!(m1.freshness, m2.freshness);
        assert_eq!(m1.query_hash(), m2.query_hash());
        assert_ne!(m1.query_hash(), m3.query_hash());
        assert_ne!(m1.query_hash(), m4.query_hash());
        Ok(())
    }

    #[test]
    fn accepts_compact_freshness_initialize_clause_and_rejects_case_insensitive_duplicates() {
        let compact = parse_models_sql(
            "CREATE FLOW TABLE clean_orders FRESHNESS = '1m' INITIALIZE = ON_CREATE AS SELECT id FROM orders;
             CREATE FLOW TABLE hourly_rollup FRESHNESS = '2h' AS SELECT id FROM clean_orders;",
        )
        .unwrap();
        assert_eq!(
            compact[0].freshness,
            FreshnessSpec::Duration(Duration::from_secs(60))
        );
        assert_eq!(
            compact[1].freshness,
            FreshnessSpec::Duration(Duration::from_secs(7200))
        );

        let dup = parse_models_sql(
            "CREATE FLOW TABLE ft FRESHNESS = '30s' AS SELECT id FROM orders;
             CREATE FLOW TABLE FT FRESHNESS = '30s' AS SELECT id FROM orders;",
        );
        assert!(dup.is_err());
    }
}
