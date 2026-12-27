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

//! Declarative SQL parser for `CREATE FLOW TABLE` and `CREATE VIEW` models
//! (`models/*.sql`).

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
use crate::sql_ast::parse_view_header;
use crate::sql_ast::try_desugar_scope_query;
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

/// Declarative SQL view model parsed from `CREATE [OR REPLACE] VIEW <name> AS <SELECT>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewModel {
    pub name: String,
    pub or_replace: bool,
    pub query_sql: String,
    pub query_hash: String,
    pub sources: Vec<SourceReference>,
}

impl ViewModel {
    /// Deduplicated direct upstream source names preserving first-seen order.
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

/// A single model declaration parsed from `models.sql`: either a materialized
/// `FLOW TABLE` or a logical `VIEW`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelDecl {
    FlowTable(FlowTableModel),
    View(ViewModel),
}

impl ModelDecl {
    /// Declared relation name (flow table or view).
    pub fn name(&self) -> &str {
        match self {
            Self::FlowTable(ft) => &ft.name,
            Self::View(v) => &v.name,
        }
    }

    /// Underlying `SELECT` query body.
    pub fn query_sql(&self) -> &str {
        match self {
            Self::FlowTable(ft) => &ft.query_sql,
            Self::View(v) => &v.query_sql,
        }
    }

    /// Direct upstream source references extracted from the model's SQL query.
    pub fn sources(&self) -> &[SourceReference] {
        match self {
            Self::FlowTable(ft) => &ft.sources,
            Self::View(v) => &v.sources,
        }
    }

    /// Deduplicated direct upstream source names preserving first-seen order.
    pub fn source_names(&self) -> Vec<String> {
        match self {
            Self::FlowTable(ft) => ft.source_names(),
            Self::View(v) => v.source_names(),
        }
    }

    /// Returns the inner [`FlowTableModel`] if this declaration is a flow table.
    pub fn as_flow_table(&self) -> Option<&FlowTableModel> {
        match self {
            Self::FlowTable(ft) => Some(ft),
            Self::View(_) => None,
        }
    }

    /// Returns the inner [`ViewModel`] if this declaration is a view.
    pub fn as_view(&self) -> Option<&ViewModel> {
        match self {
            Self::FlowTable(_) => None,
            Self::View(v) => Some(v),
        }
    }
}

/// Parse one or more semicolon-separated `CREATE [OR REPLACE] FLOW TABLE` and
/// `CREATE [OR REPLACE] VIEW` statements in declaration order.
///
/// Validates that all declared model names are unique (case-insensitive) and
/// that the mixed model dependency graph is acyclic.
pub fn parse_model_decls(input: &str) -> Result<Vec<ModelDecl>> {
    let cleaned = strip_sql_comments(input);
    let mut decls = Vec::new();
    for stmt in split_statements(&cleaned)? {
        let trimmed = strip_leading_ws_and_block_comments(stmt)?;
        if trimmed.is_empty() {
            continue;
        }
        let decl = match classify_statement_kind(trimmed)? {
            StatementKind::FlowTable => ModelDecl::FlowTable(parse_flow_table(trimmed)?),
            StatementKind::View => ModelDecl::View(parse_view(trimmed)?),
        };
        decls.push(decl);
    }
    ensure!(
        !decls.is_empty(),
        FlockError::new("no CREATE FLOW TABLE or CREATE VIEW statements found")
    );
    validate_model_dag(&decls)?;
    Ok(decls)
}

/// Validates that all model declarations have unique names (case-insensitive)
/// and that their mixed dependency graph is acyclic.
pub fn validate_model_dag(decls: &[ModelDecl]) -> Result<()> {
    let _ = topological_order_indices(decls)?;
    Ok(())
}

/// Returns references to `decls` in dependency-first topological order
/// (every upstream declared view or flow table appears before any downstream
/// model that references it).
///
/// Fails if model names collide (case-insensitively) or if a cycle exists.
pub fn topological_order_models(decls: &[ModelDecl]) -> Result<Vec<&ModelDecl>> {
    let order = topological_order_indices(decls)?;
    Ok(order.into_iter().map(|idx| &decls[idx]).collect())
}

/// Computes the transitive external (non-declared) upstream base sources for
/// every declared model in `decls`, expanding through both declared views and
/// declared flow tables.
///
/// Each returned source list is deduplicated (case-insensitively) and sorted
/// deterministically by lowercased source name. Fails if model names collide
/// or if a cycle exists.
pub fn resolve_transitive_sources(decls: &[ModelDecl]) -> Result<BTreeMap<String, Vec<String>>> {
    let order = topological_order_indices(decls)?;
    let mut name_to_idx: BTreeMap<String, usize> = BTreeMap::new();
    for (idx, decl) in decls.iter().enumerate() {
        name_to_idx.insert(decl.name().to_ascii_lowercase(), idx);
    }

    let mut bases_by_idx: Vec<BTreeMap<String, String>> = vec![BTreeMap::new(); decls.len()];
    for &idx in &order {
        let mut resolved = BTreeMap::new();
        for src in decls[idx].sources() {
            let lower = src.table.to_ascii_lowercase();
            if let Some(&dep_idx) = name_to_idx.get(&lower) {
                for (k, v) in &bases_by_idx[dep_idx] {
                    resolved.entry(k.clone()).or_insert_with(|| v.clone());
                }
            } else {
                resolved.entry(lower).or_insert_with(|| src.table.clone());
            }
        }
        bases_by_idx[idx] = resolved;
    }

    let mut out = BTreeMap::new();
    for (idx, decl) in decls.iter().enumerate() {
        let sources = bases_by_idx[idx].values().cloned().collect();
        out.insert(decl.name().to_owned(), sources);
    }
    Ok(out)
}

fn topological_order_indices(decls: &[ModelDecl]) -> Result<Vec<usize>> {
    let mut name_to_idx: BTreeMap<String, usize> = BTreeMap::new();
    for (idx, decl) in decls.iter().enumerate() {
        let key = decl.name().to_ascii_lowercase();
        if let Some(&prev_idx) = name_to_idx.get(&key) {
            bail!(FlockError::new(format!(
                "duplicate model name `{}` (conflicts with `{}`)",
                decl.name(),
                decls[prev_idx].name()
            )));
        }
        name_to_idx.insert(key, idx);
    }

    // Adjacency list: deps[i] holds indices of declared models that decls[i] reads from.
    let mut deps: Vec<Vec<usize>> = Vec::with_capacity(decls.len());
    for decl in decls {
        let mut edges = Vec::new();
        let mut seen = BTreeSet::new();
        for src in decl.sources() {
            let key = src.table.to_ascii_lowercase();
            if let Some(&dep_idx) = name_to_idx.get(&key)
                && seen.insert(dep_idx)
            {
                edges.push(dep_idx);
            }
        }
        deps.push(edges);
    }

    // 3-color DFS: 0 = unvisited, 1 = on active stack, 2 = finished.
    let mut state = vec![0u8; decls.len()];
    let mut stack = Vec::new();
    let mut order = Vec::with_capacity(decls.len());

    fn dfs(
        node: usize,
        decls: &[ModelDecl],
        deps: &[Vec<usize>],
        state: &mut [u8],
        stack: &mut Vec<usize>,
        order: &mut Vec<usize>,
    ) -> Result<()> {
        state[node] = 1;
        stack.push(node);
        for &dep in &deps[node] {
            match state[dep] {
                0 => dfs(dep, decls, deps, state, stack, order)?,
                1 => {
                    let start = stack.iter().position(|&idx| idx == dep).unwrap_or(0);
                    let mut cycle: Vec<&str> = stack[start..]
                        .iter()
                        .map(|&idx| decls[idx].name())
                        .collect();
                    cycle.push(decls[dep].name());
                    bail!(FlockError::new(format!(
                        "cycle detected in model DAG: {}",
                        cycle.join(" -> ")
                    )));
                }
                _ => {}
            }
        }
        stack.pop();
        state[node] = 2;
        order.push(node);
        Ok(())
    }

    for idx in 0..decls.len() {
        if state[idx] == 0 {
            dfs(idx, decls, &deps, &mut state, &mut stack, &mut order)?;
        }
    }

    Ok(order)
}

/// Parse one or more semicolon-separated `CREATE FLOW TABLE` statements.
///
/// Returns an error if the input contains `CREATE VIEW` statements; use
/// [`parse_model_decls`] for mixed `VIEW` and `FLOW TABLE` files.
pub fn parse_models_sql(input: &str) -> Result<Vec<FlowTableModel>> {
    let cleaned = strip_sql_comments(input);
    let mut models = Vec::new();
    let mut seen_lower = BTreeSet::new();
    for stmt in split_statements(&cleaned)? {
        let trimmed = strip_leading_ws_and_block_comments(stmt)?;
        if trimmed.is_empty() {
            continue;
        }
        if matches!(classify_statement_kind(trimmed)?, StatementKind::View) {
            bail!(FlockError::new(
                "CREATE VIEW statements are not supported by parse_models_sql; use parse_model_decls instead"
            ));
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

/// Parse a single `CREATE [OR REPLACE] VIEW <name> AS <SELECT>` statement.
pub fn parse_view(statement: &str) -> Result<ViewModel> {
    let cleaned = strip_sql_comments(statement);
    let s = cleaned.trim().trim_end_matches(';').trim();
    let (header, query_sql) = split_at_top_level_as(s)?;
    let query_sql = query_sql.trim().to_owned();
    ensure!(
        !query_sql.is_empty(),
        FlockError::new("empty query body after AS")
    );

    let parsed_header = parse_view_header(header)?;
    let parsed_query = parse_select_query(&query_sql).or_raise(|| {
        FlockError::new(format!(
            "invalid SELECT query in view `{}`",
            parsed_header.name
        ))
    })?;
    let sources = extract_sources_from_query(&parsed_query);
    let norm_sql = normalize_sql_tokens(&query_sql).unwrap_or_else(|_| query_sql.clone());
    let query_hash = fnv1a_hex64(&[norm_sql.as_str()]);

    Ok(ViewModel {
        name: parsed_header.name,
        or_replace: parsed_header.or_replace,
        query_sql,
        query_hash,
        sources,
    })
}

/// Deprecated alias for [`parse_flow_table`].
pub fn parse_dynamic_table(statement: &str) -> Result<FlowTableModel> {
    parse_flow_table(statement)
}

/// Parse a single `CREATE [OR REPLACE] FLOW TABLE ... AS <SELECT>` statement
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
    if peek_kw(&tokens, pos, "FLOW") {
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
            "FRESHNESS" => {
                ensure!(
                    freshness.is_none(),
                    FlockError::new(format!("duplicate FRESHNESS clause on flow table `{name}`"))
                );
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

    // Parse & strictly validate the SELECT or ScopeQL query body with the SQL AST parser.
    let parsed_query = parse_select_query(&query_sql).or_raise(|| {
        FlockError::new(format!(
            "invalid SELECT or ScopeQL query in flow table `{name}`"
        ))
    })?;

    // Lower linear single-stage ScopeQL pipelines into canonical SQL when incremental
    // IVM applies so downstream Z-set/algebraic rewriters operate on one uniform AST.
    let (query_sql, parsed_query) = if let Some(desugared) =
        try_desugar_scope_query(&query_sql, &parsed_query)
        && let Ok(reparsed) = parse_select_query(&desugared)
        && classify_query_ast(&reparsed).incremental_supported
    {
        (desugared, reparsed)
    } else {
        (query_sql, parsed_query)
    };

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StatementKind {
    FlowTable,
    View,
}

fn skip_block_comment(bytes: &[u8], start: usize) -> Result<usize> {
    let mut i = start + 2;
    let mut depth = 1usize;
    while i < bytes.len() && depth > 0 {
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            depth += 1;
            i += 2;
        } else if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
            depth -= 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    ensure!(
        depth == 0,
        FlockError::new("unterminated block comment in SQL")
    );
    Ok(i)
}

fn strip_leading_ws_and_block_comments(s: &str) -> Result<&str> {
    let bytes = s.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
        } else if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i = skip_block_comment(bytes, i)?;
        } else {
            break;
        }
    }
    Ok(s[i..].trim_end())
}

fn leading_keywords(stmt: &str, max: usize) -> Result<Vec<&str>> {
    let mut words = Vec::with_capacity(max);
    let bytes = stmt.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() && words.len() < max {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i = skip_block_comment(bytes, i)?;
            continue;
        }
        let start = i;
        if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            words.push(&stmt[start..i]);
        } else {
            break;
        }
    }
    Ok(words)
}

fn classify_statement_kind(stmt: &str) -> Result<StatementKind> {
    let words = leading_keywords(stmt, 5)?;
    let first = words
        .first()
        .copied()
        .ok_or_raise(|| FlockError::new("expected CREATE FLOW TABLE or CREATE VIEW statement"))?;
    ensure!(
        first.eq_ignore_ascii_case("CREATE"),
        FlockError::new(format!(
            "expected `CREATE FLOW TABLE` or `CREATE VIEW`, found `{first}`"
        ))
    );
    let mut idx = 1usize;
    if words.get(idx).is_some_and(|w| w.eq_ignore_ascii_case("OR")) {
        idx += 1;
        ensure!(
            words
                .get(idx)
                .is_some_and(|w| w.eq_ignore_ascii_case("REPLACE")),
            FlockError::new(format!(
                "expected keyword `REPLACE` after `OR`, found `{}`",
                words.get(idx).copied().unwrap_or("<eof>")
            ))
        );
        idx += 1;
    }
    let kind = words.get(idx).copied().unwrap_or("<eof>");
    if kind.eq_ignore_ascii_case("VIEW") {
        Ok(StatementKind::View)
    } else if kind.eq_ignore_ascii_case("FLOW") {
        Ok(StatementKind::FlowTable)
    } else if kind.eq_ignore_ascii_case("TEMP") || kind.eq_ignore_ascii_case("TEMPORARY") {
        bail!(FlockError::new(format!(
            "unsupported clause `{kind}` in CREATE VIEW; only persistent views are supported"
        )))
    } else if kind.eq_ignore_ascii_case("MATERIALIZED") {
        bail!(FlockError::new(
            "unsupported clause `MATERIALIZED` in CREATE VIEW; use CREATE FLOW TABLE instead"
        ))
    } else {
        bail!(FlockError::new(format!(
            "expected `FLOW TABLE` or `VIEW` after `CREATE`, found `{kind}`"
        )))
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

fn split_statements(input: &str) -> Result<Vec<&str>> {
    let bytes = input.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut depth = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if !in_single && !in_double && b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i = skip_block_comment(bytes, i)?;
            continue;
        }
        match b {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            b'(' if !in_single && !in_double => depth += 1,
            b')' if !in_single && !in_double => depth = depth.saturating_sub(1),
            b';' if !in_single && !in_double && depth == 0 => {
                parts.push(&input[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    if start < input.len() {
        parts.push(&input[start..]);
    }
    Ok(parts)
}

fn split_at_top_level_as(s: &str) -> Result<(&str, &str)> {
    let bytes = s.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut depth = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if !in_single && !in_double && b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i = skip_block_comment(bytes, i)?;
            continue;
        }
        if b == b'\'' && !in_double {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single && !in_double {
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
        "missing top-level AS <SELECT ...> in model statement"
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
