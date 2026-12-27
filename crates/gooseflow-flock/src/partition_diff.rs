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

//! Iceberg v3 `SnapshotDiff` affected-partition extraction and partition-aligned
//! fallback SQL planning for non-monotonic Flow Table queries.
//!
//! When a `FLOW TABLE` uses non-monotonic operators (`MIN`/`MAX`/`AVG`/`COUNT(DISTINCT)`,
//! `HAVING`, `SELECT DISTINCT`, or `OVER (PARTITION BY ...)`), full incremental Z-set
//! algebra does not apply. If the single upstream Iceberg source is identity-partitioned
//! and its schema did not evolve across `(from_snapshot_id, to_snapshot_id]`, this module
//! extracts the exact affected partition values from added/deleted Parquet data files and
//! Puffin Deletion Vectors via `goose_iceberg_spec::diff::diff_snapshots` and builds a
//! bit-exact partition-scoped atomic replacement query — automatically failing closed to
//! full-table recomputation whenever any safety precondition does not hold.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use goose_iceberg_catalog::entries;
use goose_iceberg_spec::Literal;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::diff::diff_snapshots;
use goose_iceberg_spec::diff::is_ancestor;
use goose_iceberg_spec::location::object_key;
use jiff::Span;
use jiff::civil;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::error::FlockError;
use crate::error::Result;
use crate::error::ensure;
use crate::loader::is_logical_refresh_mode;
use crate::maintain::verify_replace_summary;
use crate::s3_cas::LINEAGE_SNAPSHOT_ID_PROP;
use crate::s3_cas::S3CasWarehouse;
use crate::sql_ast::Expr;
use crate::sql_ast::FuncArg;
use crate::sql_ast::Query;
use crate::sql_ast::SelectCore;
use crate::sql_ast::SelectItem;
use crate::sql_ast::SetExpr;
use crate::sql_ast::TableFactor;
use crate::sql_ast::TableRewrite;
use crate::sql_ast::pin_relation_at_version;
use crate::sql_ast::quote_sql_ident;
use crate::sql_ast::quote_sql_relation;
use crate::sql_ast::rewrite_query_spans;
use crate::sql_ast::slice_select_query_sql;

/// Default maximum distinct partition keys eligible for SQL `IN (...)` scoped recompute
/// before falling back cleanly to a full-table recompute.
pub const DEFAULT_MAX_AFFECTED_PARTITIONS: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
enum PartitionKeyValueRepr {
    Boolean(bool),
    Int(i32),
    Long(i64),
    String(String),
    Date(i32),
}

/// Closed, SQL-safe, non-`NULL` identity partition key value.
///
/// By making `NULL`, arbitrary SQL expressions, control characters, and out-of-range dates
/// unrepresentable at the type boundary, this prevents 3-valued-logic `NOT IN (NULL)` bugs
/// and SQL injection when constructing partition-scoped recompute statements.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(transparent)]
pub struct PartitionKeyValue(PartitionKeyValueRepr);

impl<'de> Deserialize<'de> for PartitionKeyValue {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let repr = PartitionKeyValueRepr::deserialize(deserializer)?;
        match repr {
            PartitionKeyValueRepr::Boolean(b) => Ok(Self::boolean(b)),
            PartitionKeyValueRepr::Int(n) => Ok(Self::int(n)),
            PartitionKeyValueRepr::Long(n) => Ok(Self::long(n)),
            PartitionKeyValueRepr::String(s) => Self::try_string(s)
                .ok_or_else(|| serde::de::Error::custom("partition string contains control char")),
            PartitionKeyValueRepr::Date(days) => Self::try_date(days)
                .ok_or_else(|| serde::de::Error::custom("partition date out of 0001..=9999 range")),
        }
    }
}

impl PartitionKeyValue {
    pub const fn boolean(v: bool) -> Self {
        Self(PartitionKeyValueRepr::Boolean(v))
    }

    pub const fn int(v: i32) -> Self {
        Self(PartitionKeyValueRepr::Int(v))
    }

    pub const fn long(v: i64) -> Self {
        Self(PartitionKeyValueRepr::Long(v))
    }

    pub fn try_string(s: impl Into<String>) -> Option<Self> {
        let s = s.into();
        if s.chars().any(char::is_control) {
            return None;
        }
        Some(Self(PartitionKeyValueRepr::String(s)))
    }

    pub fn try_date(days: i32) -> Option<Self> {
        let span = Span::new().try_days(days).ok()?;
        let date = civil::date(1970, 1, 1).checked_add(span).ok()?;
        if !(1..=9999).contains(&date.year()) {
            return None;
        }
        Some(Self(PartitionKeyValueRepr::Date(days)))
    }

    /// Converts an Iceberg partition [`Literal`] matching `expected_type` into a validated
    /// [`PartitionKeyValue`], returning `None` on `NULL`, type mismatch, control chars, or
    /// out-of-range dates.
    pub fn from_literal(lit: &Literal, expected_type: &str) -> Option<Self> {
        match (lit, expected_type) {
            (Literal::Boolean(b), "boolean") => Some(Self::boolean(*b)),
            (Literal::Int(n), "int") => Some(Self::int(*n)),
            (Literal::Long(n), "long") => Some(Self::long(*n)),
            (Literal::Int(n), "long") => Some(Self::long(i64::from(*n))),
            (Literal::String(s), "string") => Self::try_string(s.clone()),
            (Literal::Date(days), "date") => Self::try_date(*days),
            _ => None,
        }
    }

    /// Renders this validated non-`NULL` key into a canonical SQL literal safe for `IN (...)`.
    pub fn to_sql_literal(&self) -> String {
        match &self.0 {
            PartitionKeyValueRepr::Boolean(b) => if *b { "TRUE" } else { "FALSE" }.to_owned(),
            PartitionKeyValueRepr::Int(i32::MIN) => "CAST('-2147483648' AS INTEGER)".to_owned(),
            PartitionKeyValueRepr::Int(n) => n.to_string(),
            PartitionKeyValueRepr::Long(i64::MIN) => {
                "CAST('-9223372036854775808' AS BIGINT)".to_owned()
            }
            PartitionKeyValueRepr::Long(n) => n.to_string(),
            PartitionKeyValueRepr::String(s) => format!("'{}'", s.replace('\'', "''")),
            PartitionKeyValueRepr::Date(days) => {
                // Validated at construction to lie within 0001-01-01..=9999-12-31.
                let span = Span::new().try_days(*days).unwrap_or_default();
                let date = civil::date(1970, 1, 1)
                    .checked_add(span)
                    .unwrap_or_else(|_| civil::date(1970, 1, 1));
                format!(
                    "DATE '{:04}-{:02}-{:02}'",
                    date.year(),
                    date.month(),
                    date.day()
                )
            }
        }
    }
}

/// Scope of work required to refresh a partition-aligned Flow Table across
/// `(from_snapshot_id, to_snapshot_id]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PartitionScope {
    /// Zero logical partition changes (same snapshot or verified physical `replace` compaction).
    Empty,
    /// Exact non-empty set of typed SQL-safe identity partition keys touched by data or DV changes.
    Affected {
        source_column: String,
        partition_field: String,
        values: Vec<PartitionKeyValue>,
    },
    /// One or more safety preconditions failed; caller must fall back to full-table recompute.
    FullTable { reason: String },
}

/// Metadata-and-manifest diff summary for `(from_snapshot_id, to_snapshot_id]` on a source table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionDeltaReport {
    pub from_snapshot_id: Option<i64>,
    pub to_snapshot_id: i64,
    pub is_pure_replace: bool,
    pub schema_evolved: bool,
    pub added_data_files: usize,
    pub deleted_data_files: usize,
    pub added_delete_files: usize,
    pub deleted_delete_files: usize,
    pub scope: PartitionScope,
}

/// Proven alignment between a source table's identity partition column and a Flow Table's
/// unmodified output column.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionAlignment {
    pub source_column: String,
    pub target_column: String,
}

struct IdentityPartitionSpec {
    source_id: i32,
    source_column: String,
    partition_field: String,
    source_type: String,
}

fn is_sql_safe_partition_type(ty: &str) -> bool {
    matches!(ty, "int" | "long" | "string" | "boolean" | "date")
}

fn default_identity_partition(meta: &TableMetadata) -> Option<IdentityPartitionSpec> {
    let default_spec_id = meta.json().get("default-spec-id")?.as_i64()?;
    let specs = meta.json().get("partition-specs")?.as_array()?;
    let spec = specs
        .iter()
        .find(|s| s.get("spec-id").and_then(Value::as_i64) == Some(default_spec_id))?;
    let fields = spec.get("fields")?.as_array()?;
    if fields.len() != 1 {
        return None;
    }
    let pf = &fields[0];
    if pf.get("transform").and_then(Value::as_str) != Some("identity") {
        return None;
    }
    let source_id = i32::try_from(pf.get("source-id")?.as_i64()?).ok()?;
    let partition_field = pf.get("name")?.as_str()?.to_owned();
    let schema_field = meta.fields().iter().find(|f| f.id == source_id)?;
    let source_type = schema_field.ty.to_string();
    if !is_sql_safe_partition_type(&source_type) {
        return None;
    }
    Some(IdentityPartitionSpec {
        source_id,
        source_column: schema_field.name.clone(),
        partition_field,
        source_type,
    })
}

fn spec_matches_identity(
    meta: &TableMetadata,
    spec_id: i32,
    expected: &IdentityPartitionSpec,
) -> bool {
    let Some(specs) = meta.json().get("partition-specs").and_then(Value::as_array) else {
        return false;
    };
    let Some(spec) = specs
        .iter()
        .find(|s| s.get("spec-id").and_then(Value::as_i64) == Some(i64::from(spec_id)))
    else {
        return false;
    };
    let Some(fields) = spec.get("fields").and_then(Value::as_array) else {
        return false;
    };
    fields.len() == 1
        && fields[0].get("transform").and_then(Value::as_str) == Some("identity")
        && fields[0].get("source-id").and_then(Value::as_i64) == Some(i64::from(expected.source_id))
        && fields[0].get("name").and_then(Value::as_str) == Some(expected.partition_field.as_str())
}

/// Verifies along `parent_snapshot_id` that EVERY snapshot `s` in `(from_id, to_id]` is a
/// strictly physical compaction:
/// 1. `s.summary["operation"] == "replace"`,
/// 2. Neither `s.summary["gooseflow.refresh_mode"]` nor anchored table
///    `properties["gooseflow.refresh_mode"]` (at `gooseflow.lineage_snapshot_id == s.snapshot_id`)
///    is a logical refresh mode (only `None` or `"noop"` allowed), AND
/// 3. Live-row conservation (`verify_replace_summary(parent, s)`) holds.
fn is_physical_compaction_chain(meta: &TableMetadata, from_id: i64, to_id: i64) -> bool {
    let snaps = meta.snapshots();
    let prop_lineage_snap = meta
        .json()
        .pointer(&format!("/properties/{LINEAGE_SNAPSHOT_ID_PROP}"))
        .and_then(Value::as_str)
        .and_then(|s| s.trim().parse::<i64>().ok());
    let prop_refresh_mode = meta
        .json()
        .pointer("/properties/gooseflow.refresh_mode")
        .and_then(Value::as_str);

    let mut cursor = to_id;
    let mut visited = BTreeSet::new();
    let mut hops = 0usize;
    while cursor != from_id {
        if !visited.insert(cursor) {
            return false;
        }
        let Some(snap) = snaps.get(&cursor) else {
            return false;
        };
        let Some(parent_id) = snap.parent_snapshot_id else {
            return false;
        };
        let Some(parent_snap) = snaps.get(&parent_id) else {
            return false;
        };
        if snap.summary.get("operation").map(String::as_str) != Some("replace") {
            return false;
        }
        if is_logical_refresh_mode(
            snap.summary
                .get("gooseflow.refresh_mode")
                .map(String::as_str),
        ) {
            return false;
        }
        if prop_lineage_snap == Some(snap.snapshot_id) && is_logical_refresh_mode(prop_refresh_mode)
        {
            return false;
        }
        if verify_replace_summary(parent_snap, snap).is_err() {
            return false;
        }
        hops += 1;
        cursor = parent_id;
    }
    hops > 0
}

fn chain_schema_evolved(meta: &TableMetadata, from_id: i64, to_id: i64) -> bool {
    let cur_schema = Some(meta.schema_id());
    let snaps = meta.snapshots();
    let Some(from_snap) = snaps.get(&from_id) else {
        return true;
    };
    if from_snap.schema_id != cur_schema {
        return true;
    }
    let mut cursor = Some(to_id);
    let mut visited = BTreeSet::new();
    while let Some(id) = cursor {
        if !visited.insert(id) {
            return true;
        }
        let Some(snap) = snaps.get(&id) else {
            return true;
        };
        if snap.schema_id != cur_schema {
            return true;
        }
        if id == from_id {
            return false;
        }
        cursor = snap.parent_snapshot_id;
    }
    true
}

fn full_report(
    from_snapshot_id: Option<i64>,
    to_snapshot_id: i64,
    schema_evolved: bool,
    reason: impl Into<String>,
) -> PartitionDeltaReport {
    PartitionDeltaReport {
        from_snapshot_id,
        to_snapshot_id,
        is_pure_replace: false,
        schema_evolved,
        added_data_files: 0,
        deleted_data_files: 0,
        added_delete_files: 0,
        deleted_delete_files: 0,
        scope: PartitionScope::FullTable {
            reason: reason.into(),
        },
    }
}

impl S3CasWarehouse {
    /// Extracts the exact affected identity partitions across `(from_snapshot_id, to_snapshot_id]`
    /// using `goose_iceberg_spec::diff::diff_snapshots` (covering added/removed Parquet data files
    /// and Iceberg v3 Puffin Deletion Vectors), failing closed to [`PartitionScope::FullTable`]
    /// on schema evolution, unpartitioned or non-identity tables, equality/unscoped deletes,
    /// `NULL` partition values, broken ancestry, or excessive partition fan-out.
    pub fn diff_affected_partitions(
        &self,
        table: &str,
        from_snapshot_id: Option<i64>,
        to_snapshot_id: i64,
        max_partitions: usize,
    ) -> Result<PartitionDeltaReport> {
        let ident = self.resolve_ident(table)?;
        let loaded = self.catalog().load_table(&ident).map_err(|e| {
            FlockError::new(format!(
                "loading iceberg-s3 table `{table}` ({ident}) for partition diff: {e:#}"
            ))
        })?;
        let meta = &loaded.metadata;
        let Some(to_snap) = meta.snapshots().get(&to_snapshot_id) else {
            return Ok(full_report(
                from_snapshot_id,
                to_snapshot_id,
                false,
                format!("target snapshot {to_snapshot_id} not found in metadata"),
            ));
        };
        if from_snapshot_id == Some(to_snapshot_id) {
            if to_snap.schema_id != Some(meta.schema_id()) {
                return Ok(full_report(
                    from_snapshot_id,
                    to_snapshot_id,
                    true,
                    "source schema evolved after target snapshot; full recompute required",
                ));
            }
            return Ok(PartitionDeltaReport {
                from_snapshot_id,
                to_snapshot_id,
                is_pure_replace: false,
                schema_evolved: false,
                added_data_files: 0,
                deleted_data_files: 0,
                added_delete_files: 0,
                deleted_delete_files: 0,
                scope: PartitionScope::Empty,
            });
        }
        let Some(from_id) = from_snapshot_id else {
            return Ok(full_report(
                None,
                to_snapshot_id,
                false,
                "initial snapshot requires full materialization",
            ));
        };
        let Some(from_snap) = meta.snapshots().get(&from_id) else {
            return Ok(full_report(
                Some(from_id),
                to_snapshot_id,
                false,
                format!("source snapshot {from_id} expired or missing from metadata"),
            ));
        };
        if !is_ancestor(meta, from_id, to_snapshot_id) {
            return Ok(full_report(
                Some(from_id),
                to_snapshot_id,
                false,
                format!(
                    "source snapshot {from_id} is not an ancestor of {to_snapshot_id}; full recompute required"
                ),
            ));
        }
        if chain_schema_evolved(meta, from_id, to_snapshot_id) {
            return Ok(full_report(
                Some(from_id),
                to_snapshot_id,
                true,
                "source schema evolved across snapshot range; full recompute required",
            ));
        }

        let store = self.catalog().store();
        let from_entries = entries(store.as_ref(), meta, from_snap).map_err(|e| {
            FlockError::new(format!(
                "reading snapshot {from_id} entries for `{table}`: {e:#}"
            ))
        })?;
        let to_entries = entries(store.as_ref(), meta, to_snap).map_err(|e| {
            FlockError::new(format!(
                "reading snapshot {to_snapshot_id} entries for `{table}`: {e:#}"
            ))
        })?;

        let diff = match diff_snapshots(
            meta,
            Some(from_id),
            &from_entries,
            to_snapshot_id,
            &to_entries,
        ) {
            Ok(d) => d,
            Err(err) => {
                return Ok(full_report(
                    Some(from_id),
                    to_snapshot_id,
                    false,
                    format!("snapshot lineage diff unavailable: {err:#}"),
                ));
            }
        };

        let is_pure_replace = !diff.has_equality_deletes()
            && is_physical_compaction_chain(meta, from_id, to_snapshot_id);
        let mut report = PartitionDeltaReport {
            from_snapshot_id: Some(from_id),
            to_snapshot_id,
            is_pure_replace,
            schema_evolved: false,
            added_data_files: diff.added_data_files.len(),
            deleted_data_files: diff.deleted_data_files.len(),
            added_delete_files: diff.added_delete_files.len(),
            deleted_delete_files: diff.deleted_delete_files.len(),
            scope: PartitionScope::Empty,
        };
        if diff.has_equality_deletes() {
            report.scope = PartitionScope::FullTable {
                reason: "equality deletes require full recompute".to_owned(),
            };
            return Ok(report);
        }
        if diff.is_empty() || report.is_pure_replace {
            return Ok(report);
        }
        let Some(id_spec) = default_identity_partition(meta) else {
            report.scope = PartitionScope::FullTable {
                reason:
                    "source table is not single-column identity-partitioned with SQL-safe key type"
                        .to_owned(),
            };
            return Ok(report);
        };

        // Build data-file partition lookup only when delete files changed.
        let mut data_part_by_key = BTreeMap::new();
        if !diff.added_delete_files.is_empty() || !diff.deleted_delete_files.is_empty() {
            for e in from_entries
                .iter()
                .chain(&to_entries)
                .filter(|e| e.content == 0)
            {
                let Ok(k) = object_key(&e.path) else {
                    report.scope = PartitionScope::FullTable {
                        reason: format!("invalid data file path `{}`", e.path),
                    };
                    return Ok(report);
                };
                data_part_by_key.insert(k, (e.spec_id, &e.partition));
            }
        }

        let mut values = BTreeSet::new();
        let extract_value =
            |spec_id: i32, part: &BTreeMap<String, Literal>| -> Option<PartitionKeyValue> {
                if !spec_matches_identity(meta, spec_id, &id_spec) {
                    return None;
                }
                let lit = part.get(&id_spec.partition_field)?;
                PartitionKeyValue::from_literal(lit, &id_spec.source_type)
            };

        for e in diff.added_data_files.iter().chain(&diff.deleted_data_files) {
            let Some(val) = extract_value(e.spec_id, &e.partition) else {
                report.scope = PartitionScope::FullTable {
                    reason:
                        "touched data file has NULL, non-identity, or unsupported partition key"
                            .to_owned(),
                };
                return Ok(report);
            };
            values.insert(val);
        }

        for d in diff
            .added_delete_files
            .iter()
            .chain(&diff.deleted_delete_files)
        {
            let Some(ref_path) = d.reference.as_deref() else {
                report.scope = PartitionScope::FullTable {
                    reason: "unscoped multi-file position delete requires full recompute"
                        .to_owned(),
                };
                return Ok(report);
            };
            let Ok(ref_key) = object_key(ref_path) else {
                report.scope = PartitionScope::FullTable {
                    reason: format!("invalid delete target path `{ref_path}`"),
                };
                return Ok(report);
            };
            let Some(&(spec_id, part)) = data_part_by_key.get(&ref_key) else {
                report.scope = PartitionScope::FullTable {
                    reason: format!("delete target `{ref_path}` not found in snapshot entries"),
                };
                return Ok(report);
            };
            let Some(val) = extract_value(spec_id, part) else {
                report.scope = PartitionScope::FullTable {
                    reason: "delete target has NULL, non-identity, or unsupported partition key"
                        .to_owned(),
                };
                return Ok(report);
            };
            values.insert(val);
        }

        if values.is_empty() {
            report.scope = PartitionScope::Empty;
        } else if values.len() > max_partitions {
            report.scope = PartitionScope::FullTable {
                reason: format!(
                    "affected partition count ({}) exceeds cap ({max_partitions})",
                    values.len()
                ),
            };
        } else {
            report.scope = PartitionScope::Affected {
                source_column: id_spec.source_column,
                partition_field: id_spec.partition_field,
                values: values.into_iter().collect(),
            };
        }
        Ok(report)
    }
}

fn unwrap_nested(mut expr: &Expr) -> &Expr {
    while let Expr::Nested(inner) = expr {
        expr = inner;
    }
    expr
}

fn expr_matches_col(expr: &Expr, col: &str, allowed_quals: &[&str]) -> bool {
    match unwrap_nested(expr) {
        Expr::Ident(parts) if parts.len() == 1 => parts[0].eq_ignore_ascii_case(col),
        Expr::Ident(parts) if parts.len() == 2 => {
            parts[1].eq_ignore_ascii_case(col)
                && allowed_quals
                    .iter()
                    .any(|q| parts[0].eq_ignore_ascii_case(q))
        }
        _ => false,
    }
}

fn expr_has_deep_qualified_ident(expr: &Expr) -> bool {
    match expr {
        Expr::Ident(parts) => parts.len() > 2,
        Expr::Literal | Expr::FloatLiteral => false,
        Expr::UnaryOp { expr }
        | Expr::Cast { expr, .. }
        | Expr::IsNull { expr }
        | Expr::Nested(expr) => expr_has_deep_qualified_ident(expr),
        Expr::BinaryOp { left, right, .. } | Expr::IsDistinctFrom { left, right } => {
            expr_has_deep_qualified_ident(left) || expr_has_deep_qualified_ident(right)
        }
        Expr::Function {
            args,
            order_by,
            filter,
            window_spec,
            ..
        } => {
            filter.as_deref().is_some_and(expr_has_deep_qualified_ident)
                || order_by.iter().any(expr_has_deep_qualified_ident)
                || window_spec.as_ref().is_some_and(|w| {
                    !w.extra_subqueries.is_empty()
                        || w.partition_by.iter().any(expr_has_deep_qualified_ident)
                        || w.order_by.iter().any(expr_has_deep_qualified_ident)
                })
                || args.iter().any(|a| match a {
                    FuncArg::Wildcard => false,
                    FuncArg::Expr(e) => expr_has_deep_qualified_ident(e),
                })
        }
        Expr::Like {
            expr,
            pattern,
            escape,
        } => {
            expr_has_deep_qualified_ident(expr)
                || expr_has_deep_qualified_ident(pattern)
                || escape.as_deref().is_some_and(expr_has_deep_qualified_ident)
        }
        Expr::Case {
            operand,
            branches,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_some_and(expr_has_deep_qualified_ident)
                || branches.iter().any(|(w, t)| {
                    expr_has_deep_qualified_ident(w) || expr_has_deep_qualified_ident(t)
                })
                || else_expr
                    .as_deref()
                    .is_some_and(expr_has_deep_qualified_ident)
        }
        Expr::Between { expr, low, high } => {
            expr_has_deep_qualified_ident(expr)
                || expr_has_deep_qualified_ident(low)
                || expr_has_deep_qualified_ident(high)
        }
        Expr::InList { expr, list } => {
            expr_has_deep_qualified_ident(expr) || list.iter().any(expr_has_deep_qualified_ident)
        }
        Expr::InSubquery { .. } | Expr::Exists { .. } | Expr::Subquery(_) => true,
    }
}

fn all_windows_partitioned_by(expr: &Expr, col: &str, allowed_quals: &[&str]) -> bool {
    match expr {
        Expr::Ident(_) | Expr::Literal | Expr::FloatLiteral => true,
        Expr::UnaryOp { expr }
        | Expr::Cast { expr, .. }
        | Expr::IsNull { expr }
        | Expr::Nested(expr) => all_windows_partitioned_by(expr, col, allowed_quals),
        Expr::BinaryOp { left, right, .. } | Expr::IsDistinctFrom { left, right } => {
            all_windows_partitioned_by(left, col, allowed_quals)
                && all_windows_partitioned_by(right, col, allowed_quals)
        }
        Expr::Function {
            args,
            order_by,
            filter,
            over,
            window_spec,
            ..
        } => {
            if *over {
                let Some(spec) = window_spec else {
                    return false;
                };
                if spec.has_unparsed_clauses
                    || !spec.extra_subqueries.is_empty()
                    || !spec
                        .partition_by
                        .iter()
                        .any(|e| expr_matches_col(e, col, allowed_quals))
                {
                    return false;
                }
                if !spec
                    .partition_by
                    .iter()
                    .chain(&spec.order_by)
                    .all(|e| all_windows_partitioned_by(e, col, allowed_quals))
                {
                    return false;
                }
            }
            filter
                .as_deref()
                .is_none_or(|f| all_windows_partitioned_by(f, col, allowed_quals))
                && order_by
                    .iter()
                    .all(|e| all_windows_partitioned_by(e, col, allowed_quals))
                && args.iter().all(|a| match a {
                    FuncArg::Wildcard => true,
                    FuncArg::Expr(e) => all_windows_partitioned_by(e, col, allowed_quals),
                })
        }
        Expr::Like {
            expr,
            pattern,
            escape,
        } => {
            all_windows_partitioned_by(expr, col, allowed_quals)
                && all_windows_partitioned_by(pattern, col, allowed_quals)
                && escape
                    .as_deref()
                    .is_none_or(|e| all_windows_partitioned_by(e, col, allowed_quals))
        }
        Expr::Case {
            operand,
            branches,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_none_or(|e| all_windows_partitioned_by(e, col, allowed_quals))
                && branches.iter().all(|(w, t)| {
                    all_windows_partitioned_by(w, col, allowed_quals)
                        && all_windows_partitioned_by(t, col, allowed_quals)
                })
                && else_expr
                    .as_deref()
                    .is_none_or(|e| all_windows_partitioned_by(e, col, allowed_quals))
        }
        Expr::Between { expr, low, high } => {
            all_windows_partitioned_by(expr, col, allowed_quals)
                && all_windows_partitioned_by(low, col, allowed_quals)
                && all_windows_partitioned_by(high, col, allowed_quals)
        }
        Expr::InList { expr, list } => {
            all_windows_partitioned_by(expr, col, allowed_quals)
                && list
                    .iter()
                    .all(|e| all_windows_partitioned_by(e, col, allowed_quals))
        }
        Expr::InSubquery { .. } | Expr::Exists { .. } | Expr::Subquery(_) => false,
    }
}

fn select_exprs(sel: &SelectCore) -> Vec<&Expr> {
    let mut out = Vec::new();
    for item in &sel.items {
        if let SelectItem::Expr { expr, .. } = item {
            out.push(expr);
        }
    }
    if let Some((w, _)) = &sel.where_clause {
        out.push(w);
    }
    for (g, _) in &sel.group_by {
        out.push(g);
    }
    if let Some(h) = &sel.having {
        out.push(h);
    }
    out
}

/// Proves whether `query` over a single identity-partitioned `source_table` is strictly
/// partition-isolated on `source_partition_col`, allowing non-monotonic operators
/// (`MIN`/`MAX`/`AVG`/`COUNT(DISTINCT)`, `HAVING`, `SELECT DISTINCT`, `OVER (PARTITION BY ...)`)
/// to recompute ONLY affected partitions with bit-exact parity to full recomputation.
pub fn analyze_partition_alignment(
    query: &Query,
    source_table: &str,
    source_partition_col: &str,
) -> Option<PartitionAlignment> {
    if query.has_with || query.has_limit_or_offset || query.order_by_span.is_some() {
        return None;
    }
    let SetExpr::Select(sel) = &query.body else {
        return None;
    };
    if sel.from.len() != 1
        || !sel.from[0].joins.is_empty()
        || !sel.distinct_on.is_empty()
        || sel.group_by_has_modifiers
        || sel.has_window_clause
        || sel.has_qualify_clause
    {
        return None;
    }
    let TableFactor::Table {
        name,
        alias,
        has_time_travel,
        ..
    } = &sel.from[0].relation
    else {
        return None;
    };
    if *has_time_travel || !name.eq_ignore_ascii_case(source_table) {
        return None;
    }
    let base_name = name.rsplit('.').next().unwrap_or(name.as_str());
    let allowed_quals: Vec<&str> = match alias.as_deref() {
        Some(a) => vec![a],
        None => vec![base_name],
    };

    let exprs = select_exprs(sel);
    if exprs.iter().any(|e| {
        e.contains_subquery()
            || e.contains_volatile()
            || e.contains_float_expr()
            || expr_has_deep_qualified_ident(e)
    }) {
        return None;
    }

    // Validate QualifiedWildcard qualifiers and detect wildcard projections.
    let mut has_wildcard = false;
    for item in &sel.items {
        match item {
            SelectItem::Wildcard => has_wildcard = true,
            SelectItem::QualifiedWildcard { qualifier } => {
                if !allowed_quals
                    .iter()
                    .any(|q| qualifier.eq_ignore_ascii_case(q))
                {
                    return None;
                }
                has_wildcard = true;
            }
            SelectItem::Expr { .. } => {}
        }
    }

    // Locate unmodified projection of `source_partition_col` and enforce strict column-binding
    // isomorphism (for wildcards: sole projection item only; for explicit lists: pairwise
    // case-insensitively unique output column names).
    let target_column = if has_wildcard {
        if sel.items.len() != 1 {
            return None;
        }
        source_partition_col.to_owned()
    } else {
        let mut chosen: Option<(usize, String)> = None;
        let mut seen_output_cols = BTreeSet::new();
        for (idx, item) in sel.items.iter().enumerate() {
            let SelectItem::Expr { expr, alias, .. } = item else {
                return None;
            };
            let out_name = alias.as_deref().or_else(|| expr.output_column_name())?;
            if out_name.trim().is_empty() || !seen_output_cols.insert(out_name.to_ascii_lowercase())
            {
                return None;
            }
            if expr_matches_col(expr, source_partition_col, &allowed_quals) {
                if chosen.is_some() {
                    return None;
                }
                chosen = Some((idx, out_name.to_owned()));
            }
        }
        let (chosen_idx, target_col) = chosen?;
        for (idx, item) in sel.items.iter().enumerate() {
            if idx == chosen_idx {
                continue;
            }
            if let SelectItem::Expr { expr, alias, .. } = item {
                let is_part = expr_matches_col(expr, source_partition_col, &allowed_quals);
                let out_name = alias.as_deref().or_else(|| expr.output_column_name());
                if !is_part
                    && out_name.is_some_and(|n| n.eq_ignore_ascii_case(source_partition_col))
                {
                    return None;
                }
            }
        }
        target_col
    };

    // Every window function must partition by `source_partition_col`.
    if !exprs
        .iter()
        .all(|e| all_windows_partitioned_by(e, source_partition_col, &allowed_quals))
    {
        return None;
    }

    // Any aggregation, GROUP BY, or HAVING requires `source_partition_col` directly in
    // GROUP BY (avoiding output-alias shadowing ambiguity) so cross-partition groups cannot form.
    let has_agg = sel.having.is_some()
        || !sel.group_by.is_empty()
        || exprs.iter().any(|e| e.contains_any_aggregate());
    if has_agg {
        let grouped_by_part = sel
            .group_by
            .iter()
            .any(|(g, _)| expr_matches_col(g, source_partition_col, &allowed_quals));
        if !grouped_by_part {
            return None;
        }
    }

    Some(PartitionAlignment {
        source_column: source_partition_col.to_owned(),
        target_column,
    })
}

/// Builds a single atomic Iceberg replacement statement that preserves all unaffected
/// partitions from `target AT (VERSION => <prev_snapshot_id>)` and recomputes ONLY the
/// affected partitions from `source_table AT (VERSION => <to_snapshot_id>)`.
#[expect(
    clippy::too_many_arguments,
    reason = "Explicit target, source, snapshot bounds, columns, alignment, and affected values"
)]
pub fn build_partition_scoped_recompute_sql(
    target_table: &str,
    target_prev_snapshot_id: i64,
    target_columns: &[String],
    source_table: &str,
    source_to_snapshot_id: i64,
    query_sql: &str,
    alignment: &PartitionAlignment,
    affected_values: &[PartitionKeyValue],
) -> Result<String> {
    ensure!(
        !target_columns.is_empty(),
        FlockError::new(format!(
            "partition-scoped recompute for `{target_table}` requires known target columns"
        ))
    );
    let mut seen_cols = BTreeSet::new();
    for col in target_columns {
        ensure!(
            !col.trim().is_empty() && seen_cols.insert(col.to_ascii_lowercase()),
            FlockError::new(format!(
                "invalid or duplicate target column `{col}` for `{target_table}`"
            ))
        );
    }
    ensure!(
        !affected_values.is_empty(),
        FlockError::new(format!(
            "partition-scoped recompute for `{target_table}` requires non-empty affected partitions"
        ))
    );
    let (clean_sql, parsed_query) = slice_select_query_sql(query_sql)?;
    ensure!(
        analyze_partition_alignment(&parsed_query, source_table, &alignment.source_column).as_ref()
            == Some(alignment),
        FlockError::new(format!(
            "query for `{target_table}` is not partition-aligned on `{source_table}.{}`",
            alignment.source_column
        ))
    );
    let target_col_canonical = target_columns
        .iter()
        .find(|c| c.eq_ignore_ascii_case(&alignment.target_column))
        .ok_or_else(|| {
            FlockError::new(format!(
                "target table `{target_table}` missing aligned partition column `{}`",
                alignment.target_column
            ))
        })?;
    let cols = target_columns
        .iter()
        .map(|c| quote_sql_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let quoted_target = quote_sql_relation(target_table);
    let quoted_source = quote_sql_relation(source_table);
    let quoted_src_col = quote_sql_ident(&alignment.source_column);
    let quoted_tgt_col = quote_sql_ident(target_col_canonical);
    let in_list = affected_values
        .iter()
        .map(PartitionKeyValue::to_sql_literal)
        .collect::<Vec<_>>()
        .join(", ");

    let source_at_to = pin_relation_at_version(&quoted_source, source_to_snapshot_id);
    let target_at_prev = pin_relation_at_version(&quoted_target, target_prev_snapshot_id);
    let scoped_source =
        format!("(SELECT * FROM {source_at_to} WHERE {quoted_src_col} IN ({in_list}))");
    let rewrites = BTreeMap::from([(
        source_table.to_owned(),
        TableRewrite {
            replacement: scoped_source,
            preserve_alias: true,
            keep_explicit_time_travel: true,
        },
    )]);
    let recompute_body = rewrite_query_spans(clean_sql, &parsed_query, &rewrites, None);
    Ok(format!(
        "CREATE OR REPLACE TABLE {quoted_target} USING ICEBERG AS\n\
         SELECT {cols} FROM {target_at_prev}\n\
         WHERE ({quoted_tgt_col} IS NULL OR {quoted_tgt_col} NOT IN ({in_list}))\n\
         UNION ALL\n\
         SELECT {cols} FROM (\n  {recompute_body}\n) AS __gf_part_recompute"
    ))
}
