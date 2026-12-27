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

//! Cascading Flow Table-on-Flow Table planning, diamond
//! `CONSISTENT_ROOT_CUT` wave coordination, upstream `FULL`-fallback isolation,
//! AST-driven bilinear Z-set `__gf_zset_weight` SQL rewriting, and real Apache Iceberg
//! publication over Flock (`goose serve`).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use gooseflow_plan::RefreshMode;
use serde::Deserialize;
use serde::Serialize;

use crate::client::FlockExecutor;
use crate::client::FlockJobRecord;
use crate::client::FlockJobRequest;
use crate::client::FlockJobState;
use crate::client::TenantPriorityMap;
use crate::error::FlockError;
use crate::error::OptionExt;
use crate::error::Result;
use crate::error::bail;
use crate::error::ensure;
use crate::loader::WarehouseStore;
use crate::loader::iceberg_schema_column_names;
use crate::partition_diff::DEFAULT_MAX_AFFECTED_PARTITIONS;
use crate::partition_diff::PartitionScope;
use crate::partition_diff::analyze_partition_alignment;
use crate::partition_diff::build_partition_scoped_recompute_sql;
use crate::sql_ast::INTERNAL_WEIGHT_COL;
use crate::sql_ast::TableRewrite;
use crate::sql_ast::build_algebraic_pure_append_aggregate_publish_sql;
use crate::sql_ast::build_linear_aggregate_delta_sql;
use crate::sql_ast::effective_alias_in_query;
use crate::sql_ast::parse_select_query;
use crate::sql_ast::pin_relation_at_version;
use crate::sql_ast::quote_sql_ident;
use crate::sql_ast::quote_sql_relation;
use crate::sql_ast::rewrite_query_spans;
use crate::sql_model::FailurePolicy;
use crate::sql_model::FlowTableModel;
use crate::sql_model::FreshnessSpec;
use crate::sql_model::PriorityTier;
use crate::sql_model::QualityCheck;
use crate::sql_model::QueryKind;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QualityGateReport {
    pub table: String,
    pub assertion: String,
    pub level: FailurePolicy,
    /// `None` means the audit query itself failed or returned a mismatched job ID.
    pub violations: Option<usize>,
    pub reason: Option<String>,
}

impl QualityGateReport {
    pub fn blocked(&self) -> bool {
        self.level == FailurePolicy::Block && self.violations != Some(0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LastRun {
    pub started_ms: i64,
    pub wall_ms: u64,
    pub mode: CascadeMode,
    pub degraded_reason: Option<String>,
    pub quality_gate: Vec<QualityGateReport>,
    pub error: Option<String>,
}

/// One Iceberg snapshot entry in a table's active ancestry chain, used to
/// inspect the full unconsumed interval `(committed_watermark, current_head]`
/// when classifying physical compaction vs. logical mutations.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotSummaryEntry {
    pub snapshot_id: i64,
    #[serde(default)]
    pub parent_snapshot_id: Option<i64>,
    #[serde(default)]
    pub transition: UpstreamTransition,
    #[serde(default)]
    pub estimated_change_pct: u8,
    /// `true` when this Iceberg snapshot was a pure `append` with zero deleted
    /// records and zero added delete files.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_pure_append: bool,
    /// Total logical record count reported by Iceberg `summary.total-records`
    /// (used by calibrated `AUTO` churn thresholds on large tables).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub total_records: u64,
}

/// Snapshot state of one table (base Iceberg table or Flow Table) read from
/// catalog metadata before planning a cascading refresh wave.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableCatalogState {
    #[serde(default)]
    pub current_snapshot_id: Option<i64>,
    /// Active Iceberg `table-uuid` of this table, used to detect drop-and-recreate
    /// identity transitions across upstream sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table_uuid: Option<String>,
    /// Recorded upstream source `table-uuid` values from this DT's latest committed
    /// lineage (`gooseflow.upstream_table_uuids`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub upstream_table_uuids: BTreeMap<String, String>,
    /// Upstream watermarks recorded in this DT's latest Iceberg snapshot summary
    /// (`gooseflow.upstream_watermarks`), mapping `upstream_table -> snapshot_id`.
    #[serde(default)]
    pub upstream_watermarks: BTreeMap<String, i64>,
    /// Root cut recorded in this DT's latest Iceberg snapshot summary
    /// (`gooseflow.root_cut`), mapping `base_root -> snapshot_id`.
    #[serde(default)]
    pub root_cut: BTreeMap<String, i64>,
    /// How this table's latest snapshot was produced (relevant when an upstream
    /// DT fell back to a FULL replacement).
    #[serde(default)]
    pub last_transition: UpstreamTransition,
    /// Estimated fraction (0..=100) of rows changed in the latest snapshot vs
    /// total rows, used to decide whether a downstream DT should run
    /// two-snapshot diff IVM or degrade to FULL.
    #[serde(default)]
    pub estimated_change_pct: u8,
    /// UTC epoch milliseconds when `current_snapshot_id` was committed
    /// (populated from Iceberg `timestamp-ms` or persisted Flock control state).
    #[serde(default)]
    pub last_refresh_ms: Option<i64>,
    #[serde(default)]
    pub paused: bool,
    #[serde(default)]
    pub pause_reason: Option<String>,
    #[serde(default)]
    pub force_full_recompute: bool,
    #[serde(default)]
    pub last_run: Option<LastRun>,
    /// Deterministic fingerprint of the model SQL + quality checks that produced
    /// `current_snapshot_id` (`gooseflow.query_hash`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_hash: Option<String>,
    /// Active Iceberg snapshot lineage ordered oldest-to-newest.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub snapshot_history: Vec<SnapshotSummaryEntry>,
    #[serde(default)]
    pub schema_id: Option<i64>,
    #[serde(default)]
    pub active_fields: Vec<(i64, String, String, bool)>,
    /// Whether this table's active Iceberg schema contains any `float`/`double`
    /// columns. Floating-point tables degrade to `FULL` refresh so SQL `EXCEPT ALL`
    /// normalization never conflates `-0.0` vs `+0.0` or distinct NaN payloads.
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_float_columns: bool,
    /// Active Iceberg schema column names (used to safely project explicit
    /// data columns from native `iceberg_diff` without leaking virtual columns).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schema_columns: Vec<String>,
    /// All currently live (non-expired) snapshot IDs present in Iceberg table metadata.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub all_snapshot_ids: BTreeSet<i64>,
    /// Historical Iceberg schemas indexed by `schema-id` for verifying column name,
    /// field-id, and type compatibility across two-snapshot `UNION ALL` diffs.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub schemas_by_id: BTreeMap<i64, Vec<(i64, String, String, bool)>>,
    /// Map from `snapshot-id` to its recorded Iceberg `schema-id`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub snapshot_schemas: BTreeMap<i64, i64>,
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

fn is_false(v: &bool) -> bool {
    !*v
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum UpstreamTransition {
    /// Standard incremental append/delete/DV delta files available.
    #[default]
    IncrementalDelta,
    /// Upstream DT performed a FULL snapshot replacement (no incremental delta
    /// files; downstream can still do two-snapshot diff IVM if small enough).
    FullReplacement,
    /// Upstream had only physical compaction (logical multiset unchanged).
    CompactionOnly,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectivePolicy {
    pub table: String,
    pub effective_lag: Duration,
    pub effective_priority: PriorityTier,
    pub inherited_from_downstream: bool,
    pub base_roots: Vec<String>,
    pub is_diamond_sink: bool,
    pub diamond_shared_roots: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CascadeMode {
    /// No upstream changes or compaction-only upstream: metadata watermark bump only.
    NoOp,
    /// Standard incremental IVM using two-snapshot signed Z-set diff (`_weight ∈ {+1, -1}`).
    IncrementalDelta,
    /// Upstream DT ran FULL replacement, but diff is small and this DT supports
    /// algebraic IVM: compute two-snapshot diff (`to_snap (+1) UNION ALL from_snap (-1)`).
    IncrementalSnapshotDiff,
    /// Non-monotonic query over an identity-partitioned source recomputing ONLY
    /// affected partitions extracted via Iceberg `SnapshotDiff` (preserving untouched
    /// partitions from the prior target snapshot).
    AffectedPartitions,
    /// Full recomputation pinned to exact upstream snapshots.
    Full,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CascadeModeReason {
    pub mode: CascadeMode,
    pub reason: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRef {
    pub table: String,
    pub from_snapshot_id: Option<i64>,
    pub to_snapshot_id: i64,
    pub transition: UpstreamTransition,
    /// `true` when every logical change in `(from_snapshot_id, to_snapshot_id]`
    /// is a pure append with zero deletions/retractions.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_pure_append: bool,
    /// `true` when `(from_snapshot_id, to_snapshot_id]` has verified unbroken
    /// Iceberg ancestry and safe explicit columns for native `iceberg_diff`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub use_iceberg_diff: bool,
    /// Explicit source table columns for `iceberg_diff` projection.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_columns: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceDeltaWindow {
    pub source_table: String,
    pub alias: String,
    pub from_snapshot_id: Option<i64>,
    pub to_snapshot_id: i64,
    pub use_snapshot_diff: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CascadeWave {
    /// Topological step index (0 = closest to base tables).
    pub wave_index: usize,
    pub table: String,
    pub priority: PriorityTier,
    pub mode: CascadeModeReason,
    /// Upstream snapshots pinned for this refresh.
    pub pinned_sources: Vec<SnapshotRef>,
    /// Upstream DTs in the same plan that MUST finish committing before this
    /// wave executes (preserving diamond `CONSISTENT_ROOT_CUT`).
    pub depends_on_waves: Vec<String>,
    /// Unified base-table root cut that this wave is aligned to.
    pub aligned_root_cut: BTreeMap<String, i64>,
    /// Executable Flock SQL (when all concrete snapshot IDs are already known,
    /// or template with `${snap:<table>}` placeholders for pending upstream waves).
    pub sql: String,
    #[serde(default)]
    pub checks: Vec<QualityCheck>,
    #[serde(default)]
    pub blocker: Option<String>,
    /// Per-model isolated error message (e.g. expired watermark on a strict
    /// `REFRESH_MODE = INCREMENTAL` table in `--watch` mode) recorded without
    /// aborting independent healthy models.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isolated_error: Option<String>,
    #[serde(default)]
    pub recompute_from: Option<i64>,
    /// Deterministic fingerprint of this model's SQL + quality checks.
    #[serde(default)]
    pub query_hash: String,
    /// `true` when this `NoOp` wave skipped pure physical compaction snapshots
    /// and should advance `upstream_watermarks` / `root_cut` without compute.
    #[serde(default)]
    pub watermark_advance_only: bool,
    /// Upstream source `table-uuid` lineage captured for this wave.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub upstream_table_uuids: BTreeMap<String, String>,
    /// Prior committed snapshot ID of this target DT (needed for incremental merge).
    #[serde(default)]
    pub target_prev_snapshot_id: Option<i64>,
    /// `true` when this incremental wave emits strictly positive (`+1`) rows
    /// and can append directly via `INSERT INTO target` instead of rewriting
    /// the target table with `CREATE OR REPLACE TABLE ... EXCEPT ALL`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub pure_append_publish: bool,
    /// Optional pre-built direct algebraic `CREATE OR REPLACE TABLE` SQL for
    /// pure-append linear `GROUP BY` merges against `target AT (VERSION => prev)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub algebraic_publish_sql: Option<String>,
    /// `true` when this `Full` wave degraded strictly due to non-monotonic operators
    /// (`!capability.incremental_supported`) on an initialized, single-source, unchecked
    /// model, allowing execution to narrow the refresh to affected identity partitions.
    #[serde(default, skip_serializing_if = "is_false")]
    pub partition_recompute_eligible: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CascadePlan {
    pub topological_order: Vec<String>,
    pub policies: BTreeMap<String, EffectivePolicy>,
    pub locked_root_cut: BTreeMap<String, i64>,
    pub waves: Vec<CascadeWave>,
}

/// Canonical Iceberg snapshot summary properties emitted on every GooseFlow
/// commit so downstream DTs can inspect lineage purely from Iceberg metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergLineageSummary {
    pub properties: BTreeMap<String, String>,
}

impl IcebergLineageSummary {
    pub fn build(
        upstream_watermarks: &BTreeMap<String, i64>,
        root_cut: &BTreeMap<String, i64>,
        mode: CascadeMode,
        job_id: &str,
        idempotency_key: &str,
        query_hash: &str,
    ) -> Self {
        let mut properties = BTreeMap::new();
        properties.insert(
            "gooseflow.upstream_watermarks".into(),
            format_root_cut(upstream_watermarks),
        );
        properties.insert("gooseflow.root_cut".into(), format_root_cut(root_cut));
        properties.insert(
            "gooseflow.refresh_mode".into(),
            match mode {
                CascadeMode::NoOp => "noop",
                CascadeMode::IncrementalDelta => "incremental",
                CascadeMode::IncrementalSnapshotDiff => "incremental_snapshot_diff",
                CascadeMode::AffectedPartitions => "partition_recompute",
                CascadeMode::Full => "full",
            }
            .into(),
        );
        if !query_hash.is_empty() {
            properties.insert("gooseflow.query_hash".into(), query_hash.to_owned());
        }
        properties.insert("gooseflow.flock_job_id".into(), job_id.to_string());
        properties.insert(
            "gooseflow.idempotency_key".into(),
            idempotency_key.to_owned(),
        );
        Self { properties }
    }

    pub fn with_upstream_table_uuids(
        mut self,
        upstream_table_uuids: &BTreeMap<String, String>,
    ) -> Self {
        if !upstream_table_uuids.is_empty() {
            self.properties.insert(
                "gooseflow.upstream_table_uuids".into(),
                crate::loader::format_kv_strings(upstream_table_uuids),
            );
        }
        self
    }
}

pub fn format_root_cut(cut: &BTreeMap<String, i64>) -> String {
    cut.iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// Inspects EVERY snapshot in the unconsumed interval `(from_watermark, to_snap]`
/// using `src_state.snapshot_history` (oldest-to-newest active chain).
///
/// Only classifies as [`UpstreamTransition::CompactionOnly`] when **every**
/// unconsumed snapshot in `(from_watermark, to_snap]` is a pure physical
/// compaction `replace` with zero intervening logical mutations (`append`,
/// `overwrite`, `delete`, or `FULL` replace). If `from_watermark` is not present
/// in `snapshot_history` (e.g. expired history), fails safe to `FullReplacement`.
pub(crate) fn classify_unconsumed_interval(
    src_state: &TableCatalogState,
    from_watermark: Option<i64>,
    to_snap: i64,
) -> (UpstreamTransition, u8, bool, bool) {
    if from_watermark == Some(to_snap) {
        return (UpstreamTransition::CompactionOnly, 0, false, true);
    }
    let Some(wm) = from_watermark else {
        return (
            src_state.last_transition,
            src_state.estimated_change_pct,
            false,
            false,
        );
    };
    if src_state.snapshot_history.is_empty() {
        if src_state.last_transition == UpstreamTransition::CompactionOnly {
            // Never authorize a metadata-only compaction skip without an
            // explicit unbroken ancestry chain from `wm` to `to_snap`.
            return (UpstreamTransition::FullReplacement, 100, false, false);
        }
        return (
            src_state.last_transition,
            src_state.estimated_change_pct,
            false,
            false,
        );
    }

    let wm_idx = src_state
        .snapshot_history
        .iter()
        .position(|s| s.snapshot_id == wm);
    let to_idx = src_state
        .snapshot_history
        .iter()
        .position(|s| s.snapshot_id == to_snap);

    let (Some(start), Some(end)) = (wm_idx, to_idx) else {
        // Watermark missing from active ancestry (expired/rolled back): never skip!
        return (UpstreamTransition::FullReplacement, 100, false, false);
    };
    if end <= start {
        // Rollback or non-forward move: never skip!
        return (UpstreamTransition::FullReplacement, 100, false, false);
    }

    let unconsumed = &src_state.snapshot_history[start + 1..=end];
    if unconsumed
        .iter()
        .all(|s| s.transition == UpstreamTransition::CompactionOnly)
    {
        return (UpstreamTransition::CompactionOnly, 0, false, true);
    }

    let mut has_full = false;
    let mut max_pct = 0u8;
    let mut all_pure_append = true;
    let mut saw_pure_append = false;
    for s in unconsumed {
        if s.transition == UpstreamTransition::FullReplacement {
            has_full = true;
            all_pure_append = false;
        }
        if s.transition == UpstreamTransition::CompactionOnly {
            // A mixed `[append, replace]` interval is not physically append-only:
            // `iceberg_diff(from, to)` emits `-1` retractions for compacted files
            // alongside `+1` rows for replacement files, which would double-count
            // under strictly-positive `pure_append_publish` or algebraic pure-append SQL.
            all_pure_append = false;
        } else {
            max_pct = max_pct.max(s.estimated_change_pct);
            if s.is_pure_append {
                saw_pure_append = true;
            } else {
                all_pure_append = false;
            }
        }
    }
    let is_pure_append = !has_full && all_pure_append && saw_pure_append;
    if has_full {
        (UpstreamTransition::FullReplacement, max_pct, false, true)
    } else {
        (
            UpstreamTransition::IncrementalDelta,
            max_pct,
            is_pure_append,
            true,
        )
    }
}

fn diff_projection_columns(
    model: &FlowTableModel,
    src_table: &str,
    src_state: &TableCatalogState,
) -> Vec<String> {
    if !src_state.active_fields.is_empty()
        && let Some(source_ref) = model
            .sources
            .iter()
            .find(|s| s.table.eq_ignore_ascii_case(src_table))
        && let Ok(fields) = crate::sql_ast::referenced_fields(
            &model.query_sql,
            source_ref,
            &src_state.active_fields,
        )
        && !fields.is_empty()
    {
        return fields
            .into_iter()
            .map(|(_, name, _, _)| name.clone())
            .collect();
    }
    src_state.schema_columns.clone()
}

fn historical_schema_compatible(
    src_state: &TableCatalogState,
    from_id: i64,
    projected_cols: &[String],
) -> bool {
    if src_state.schemas_by_id.is_empty() || projected_cols.is_empty() {
        return true;
    }
    let Some(&from_schema_id) = src_state.snapshot_schemas.get(&from_id) else {
        return src_state.schemas_by_id.len() <= 1;
    };
    if Some(from_schema_id) == src_state.schema_id {
        return true;
    }
    let Some(from_fields) = src_state.schemas_by_id.get(&from_schema_id) else {
        return false;
    };
    let cur_fields = if !src_state.active_fields.is_empty() {
        src_state.active_fields.as_slice()
    } else if let Some(cur_id) = src_state.schema_id
        && let Some(f) = src_state.schemas_by_id.get(&cur_id)
    {
        f.as_slice()
    } else {
        return false;
    };
    projected_cols.iter().all(|col| {
        let cur = cur_fields
            .iter()
            .find(|(_, name, _, _)| name.eq_ignore_ascii_case(col));
        let old = from_fields
            .iter()
            .find(|(_, name, _, _)| name.eq_ignore_ascii_case(col));
        match (cur, old) {
            (Some((cur_id, _, cur_ty, _)), Some((old_id, _, old_ty, _))) => {
                cur_id == old_id && cur_ty == old_ty
            }
            _ => false,
        }
    })
}

fn schema_safe_for_iceberg_diff(cols: &[String]) -> bool {
    !cols.is_empty()
        && !cols.iter().any(|c| {
            c.eq_ignore_ascii_case("_weight")
                || c.eq_ignore_ascii_case("_file")
                || c.eq_ignore_ascii_case("_pos")
                || c.eq_ignore_ascii_case(INTERNAL_WEIGHT_COL)
        })
}

/// Build a validated cascading refresh plan across a Flow Table DAG.
///
/// Guarantees:
/// 1. Cycle-free deterministic topological order (Kahn + lexicographic tie-break).
/// 2. Strict `REFRESH_MODE = INCREMENTAL` enforcement (full-only queries are rejected).
/// 3. `DOWNSTREAM` lag and priority inheritance from the tightest downstream sink.
/// 4. Shared-root diamond detection and single locked `CONSISTENT_ROOT_CUT` across all branches
///    feeding a diamond sink.
/// 5. Full compaction history walk over `(committed_watermark, current_head]`.
/// 6. Model `query_hash` change detection triggering `FULL` recompute when SQL/checks change.
/// 7. Same-wave `FULL` parent propagation to downstream children.
fn catalog_get_ci<'a>(
    catalog: &'a BTreeMap<String, TableCatalogState>,
    table: &str,
) -> Option<&'a TableCatalogState> {
    catalog.get(table).or_else(|| {
        catalog
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(table))
            .map(|(_, v)| v)
    })
}

fn watermark_get_ci(watermarks: &BTreeMap<String, i64>, table: &str) -> Option<i64> {
    watermarks.get(table).copied().or_else(|| {
        watermarks
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(table))
            .map(|(_, &v)| v)
    })
}

fn uuid_get_ci<'a>(uuids: &'a BTreeMap<String, String>, table: &str) -> Option<&'a str> {
    uuids.get(table).map(String::as_str).or_else(|| {
        uuids
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(table))
            .map(|(_, v)| v.as_str())
    })
}

pub fn build_cascade_plan(
    base_tables: &[&str],
    models: &[FlowTableModel],
    catalog: &BTreeMap<String, TableCatalogState>,
) -> Result<CascadePlan> {
    build_cascade_plan_with_options(base_tables, models, catalog, false)
}

/// Build a validated cascading refresh plan with optional per-model isolation
/// of expired-watermark errors on `REFRESH_MODE = INCREMENTAL` tables.
///
/// When `isolate_incremental_errors` is `true` (used by `gooseflow up --watch`),
/// a strict `INCREMENTAL` model whose upstream watermark snapshot has expired
/// produces a blocked `NoOp` wave carrying [`CascadeWave::isolated_error`]
/// instead of aborting planning for unrelated healthy models.
pub fn build_cascade_plan_with_options(
    base_tables: &[&str],
    models: &[FlowTableModel],
    catalog: &BTreeMap<String, TableCatalogState>,
    isolate_incremental_errors: bool,
) -> Result<CascadePlan> {
    let mut base_by_lower: BTreeMap<String, String> = BTreeMap::new();
    let mut base_set: BTreeSet<String> = BTreeSet::new();
    for &base in base_tables {
        base_by_lower
            .entry(base.to_ascii_lowercase())
            .or_insert_with(|| base.to_owned());
        base_set.insert(base.to_owned());
    }
    let mut by_name: BTreeMap<String, &FlowTableModel> = BTreeMap::new();
    let mut model_by_lower: BTreeMap<String, String> = BTreeMap::new();
    for m in models {
        let lower = m.name.to_ascii_lowercase();
        ensure!(
            !base_by_lower.contains_key(&lower),
            FlockError::new(format!(
                "flow table `{}` collides with base table name",
                m.name
            ))
        );
        ensure!(
            model_by_lower.insert(lower, m.name.clone()).is_none(),
            FlockError::new(format!("duplicate flow table `{}`", m.name))
        );
        ensure!(
            m.refresh_mode != RefreshMode::Incremental || m.capability.incremental_supported,
            FlockError::new(format!(
                "flow table `{}` specifies REFRESH_MODE = INCREMENTAL, but query cannot run incrementally: {}",
                m.name,
                m.capability
                    .fallback_reason
                    .as_deref()
                    .unwrap_or("query operators require FULL refresh")
            ))
        );
        by_name.insert(m.name.clone(), m);
    }

    let resolve_source = |raw: &str, owner: &str| -> Result<(String, bool)> {
        let lower = raw.to_ascii_lowercase();
        if let Some(canon_model) = model_by_lower.get(&lower) {
            return Ok((canon_model.clone(), false));
        }
        if let Some(canon_base) = base_by_lower.get(&lower) {
            return Ok((canon_base.clone(), true));
        }
        bail!(FlockError::new(format!(
            "flow table `{owner}` references unknown source `{raw}`"
        )));
    };

    // 1. Validate edges and compute Kahn topological order.
    let mut incoming: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut outgoing: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut canonical_sources_of: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for m in models {
        let parents = incoming.entry(m.name.clone()).or_default();
        let mut canon_srcs = Vec::new();
        for src in m.source_names() {
            let (canon, is_base) = resolve_source(&src, &m.name)?;
            if !canon_srcs.contains(&canon) {
                canon_srcs.push(canon.clone());
            }
            if !is_base {
                parents.insert(canon.clone());
                outgoing.entry(canon).or_default().insert(m.name.clone());
            }
        }
        canonical_sources_of.insert(m.name.clone(), canon_srcs);
    }
    let mut ready: BTreeSet<String> = incoming
        .iter()
        .filter(|(_, p)| p.is_empty())
        .map(|(k, _)| k.clone())
        .collect();
    let mut topo = Vec::with_capacity(models.len());
    let mut rem_in = incoming.clone();
    while let Some(name) = ready.pop_first() {
        topo.push(name.clone());
        rem_in.remove(&name);
        if let Some(children) = outgoing.get(&name) {
            for child in children {
                if let Some(p) = rem_in.get_mut(child) {
                    p.remove(&name);
                    if p.is_empty() {
                        ready.insert(child.clone());
                    }
                }
            }
        }
    }
    ensure!(
        topo.len() == models.len(),
        FlockError::new("cycle detected in cascading flow table DAG")
    );

    // 2. Compute transitive base roots & diamond shared-root detection (forward pass).
    let mut roots_of: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut shared_roots_of: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for name in &topo {
        let mut union_roots = BTreeSet::new();
        let mut seen_counts: BTreeMap<String, usize> = BTreeMap::new();
        for src in &canonical_sources_of[name] {
            let branch_roots: BTreeSet<String> = if base_set.contains(src) {
                BTreeSet::from([src.clone()])
            } else {
                roots_of.get(src).cloned().unwrap_or_default()
            };
            for r in branch_roots {
                *seen_counts.entry(r.clone()).or_default() += 1;
                union_roots.insert(r);
            }
        }
        let shared: BTreeSet<String> = seen_counts
            .into_iter()
            .filter(|(_, c)| *c >= 2)
            .map(|(r, _)| r)
            .collect();
        roots_of.insert(name.clone(), union_roots);
        shared_roots_of.insert(name.clone(), shared);
    }

    // 3. Propagate DOWNSTREAM lag & priority inheritance (reverse topological pass).
    let mut eff_lag: BTreeMap<String, Duration> = BTreeMap::new();
    let mut eff_prio: BTreeMap<String, PriorityTier> = BTreeMap::new();
    let mut inherited_flag: BTreeMap<String, bool> = BTreeMap::new();
    for name in topo.iter().rev() {
        let m = by_name[name];
        let child_min_lag = outgoing
            .get(name)
            .into_iter()
            .flatten()
            .filter_map(|c| eff_lag.get(c).copied())
            .min();
        let child_min_prio = outgoing
            .get(name)
            .into_iter()
            .flatten()
            .filter_map(|c| eff_prio.get(c).copied())
            .min();

        let (lag, inherited) = match m.freshness {
            FreshnessSpec::Duration(d) => match child_min_lag {
                Some(cd) if cd < d => (cd, true),
                _ => (d, false),
            },
            FreshnessSpec::Downstream => match child_min_lag {
                Some(cd) => (cd, true),
                None => bail!(FlockError::new(format!(
                    "leaf flow table `{name}` specifies FRESHNESS = DOWNSTREAM without any downstream consumer"
                ))),
            },
        };
        let prio = match child_min_prio {
            Some(cp) if cp < m.priority => cp,
            _ => m.priority,
        };
        eff_lag.insert(name.clone(), lag);
        eff_prio.insert(name.clone(), prio);
        inherited_flag.insert(name.clone(), inherited);
    }

    let mut policies = BTreeMap::new();
    for name in &topo {
        let shared: Vec<String> = shared_roots_of[name].iter().cloned().collect();
        policies.insert(
            name.clone(),
            EffectivePolicy {
                table: name.clone(),
                effective_lag: eff_lag[name],
                effective_priority: eff_prio[name],
                inherited_from_downstream: inherited_flag[name],
                base_roots: roots_of[name].iter().cloned().collect(),
                is_diamond_sink: !shared.is_empty(),
                diamond_shared_roots: shared,
            },
        );
    }

    // 4. Lock a single consistent base-table root cut from catalog heads.
    let mut locked_root_cut = BTreeMap::new();
    for base in &base_set {
        if let Some(snap) = catalog_get_ci(catalog, base).and_then(|s| s.current_snapshot_id) {
            locked_root_cut.insert(base.clone(), snap);
        }
    }

    // 5. Determine which DTs need a refresh wave and their exact refresh mode + SQL.
    let mut blockers = BTreeMap::<String, String>::new();
    let mut planned_modes: BTreeMap<String, CascadeMode> = BTreeMap::new();
    let mut planned_pure_append: BTreeSet<String> = BTreeSet::new();
    let mut planned_schema_changed: BTreeSet<String> = BTreeSet::new();
    let mut compaction_advanced: BTreeSet<String> = BTreeSet::new();
    let mut waves = Vec::new();
    for name in &topo {
        let m = by_name[name];
        let model_hash = effective_query_hash(m, catalog)?;
        let self_state = catalog_get_ci(catalog, name).cloned().unwrap_or_default();
        let canon_sources = &canonical_sources_of[name];
        let aligned_root_cut: BTreeMap<String, i64> = roots_of[name]
            .iter()
            .filter_map(|r| locked_root_cut.get(r).map(|&id| (r.clone(), id)))
            .collect();

        let has_float_schema = self_state.has_float_columns
            || canon_sources
                .iter()
                .any(|src| catalog_get_ci(catalog, src).is_some_and(|s| s.has_float_columns));
        ensure!(
            !(m.refresh_mode == RefreshMode::Incremental && has_float_schema),
            FlockError::new(format!(
                "flow table `{}` specifies REFRESH_MODE = INCREMENTAL, but floating-point columns require FULL refresh for bit-exact signed-zero/NaN parity",
                m.name
            ))
        );

        let mut pinned_sources = Vec::new();
        let mut depends_on_waves = Vec::new();
        let mut blocker = if self_state.paused {
            Some("paused".to_owned())
        } else if canon_sources.iter().any(|s| {
            catalog_get_ci(catalog, s).is_some_and(|x| x.paused)
                || matches!(
                    blockers.get(s).map(String::as_str),
                    Some("paused" | "upstream_paused")
                )
        }) {
            Some("upstream_paused".to_owned())
        } else if canon_sources.iter().any(|s| {
            matches!(
                blockers.get(s).map(String::as_str),
                Some("expired_watermark" | "upstream_expired_watermark")
            )
        }) {
            Some("upstream_expired_watermark".to_owned())
        } else if canon_sources.iter().any(|s| blockers.contains_key(s)) {
            Some("missing_source".to_owned())
        } else {
            None
        };

        let query_changed = self_state.current_snapshot_id.is_some()
            && self_state
                .query_hash
                .as_deref()
                .is_some_and(|recorded| recorded != model_hash);
        let missing_source_watermark = self_state.current_snapshot_id.is_some()
            && canon_sources
                .iter()
                .any(|src| watermark_get_ci(&self_state.upstream_watermarks, src).is_none());
        let missing_iceberg_lineage = self_state.current_snapshot_id.is_some()
            && !self_state.snapshot_history.is_empty()
            && self_state.query_hash.is_none();
        let missing_target_lineage = missing_source_watermark || missing_iceberg_lineage;
        let mut any_changed =
            self_state.current_snapshot_id.is_none() || query_changed || missing_target_lineage;
        let mut any_upstream_advanced = false;
        let mut all_compaction_only = !query_changed && !missing_target_lineage;
        let mut upstream_full_replacement = false;
        let mut max_upstream_change_pct = 0u8;
        let mut max_delta_change_pct_large = 0u8;
        let mut all_large_deltas_pure_append = true;
        let mut expired_watermark: Option<(String, i64)> = None;
        let mut incompatible_schema_source: Option<String> = None;
        let mut upstream_uuid_changed: Option<String> = None;
        let mut same_wave_wildcard_schema_change: Option<String> = None;
        let mut wave_upstream_uuids: BTreeMap<String, String> = BTreeMap::new();

        for src in canon_sources {
            let src_state = catalog_get_ci(catalog, src).cloned().unwrap_or_default();
            let mut this_src_uuid_changed = false;
            if let Some(live_uuid) = src_state.table_uuid.as_deref() {
                wave_upstream_uuids.insert(src.clone(), live_uuid.to_owned());
                if let Some(recorded_uuid) = uuid_get_ci(&self_state.upstream_table_uuids, src)
                    && recorded_uuid != live_uuid
                {
                    this_src_uuid_changed = true;
                    upstream_uuid_changed.get_or_insert_with(|| src.clone());
                    any_changed = true;
                    all_compaction_only = false;
                }
            }
            if planned_schema_changed.contains(src)
                && m.sources.iter().any(|s| {
                    s.table.eq_ignore_ascii_case(src)
                        && crate::sql_ast::query_uses_wildcard_for_source(&m.query_sql, s)
                })
            {
                same_wave_wildcard_schema_change.get_or_insert_with(|| src.clone());
            }
            let prev_wm = if this_src_uuid_changed {
                None
            } else {
                watermark_get_ci(&self_state.upstream_watermarks, src)
            };
            let diff_cols = diff_projection_columns(m, src, &src_state);
            let cols_safe = schema_safe_for_iceberg_diff(&diff_cols);
            if let Some(wm) = prev_wm {
                if !src_state.all_snapshot_ids.is_empty()
                    && !src_state.all_snapshot_ids.contains(&wm)
                    && Some(wm) != src_state.current_snapshot_id
                {
                    expired_watermark.get_or_insert_with(|| (src.clone(), wm));
                } else if (Some(wm) != src_state.current_snapshot_id
                    || planned_modes.contains_key(src))
                    && !historical_schema_compatible(&src_state, wm, &diff_cols)
                {
                    incompatible_schema_source.get_or_insert_with(|| src.clone());
                }
            }
            if let Some(&parent_mode) = planned_modes.get(src) {
                depends_on_waves.push(src.clone());
                any_changed = true;
                any_upstream_advanced = true;
                all_compaction_only = false;
                let placeholder_to = src_state.current_snapshot_id.unwrap_or(0);
                let mut transition = if parent_mode == CascadeMode::Full {
                    upstream_full_replacement = true;
                    max_upstream_change_pct = 100;
                    UpstreamTransition::FullReplacement
                } else {
                    UpstreamTransition::IncrementalDelta
                };
                let mut parent_is_pure_append = planned_pure_append.contains(src);
                let mut parent_lineage_ok =
                    prev_wm.is_some() && prev_wm == src_state.current_snapshot_id;
                if let Some(existing_head) = src_state.current_snapshot_id
                    && prev_wm != Some(existing_head)
                {
                    let (hist_transition, hist_pct, hist_pure_append, hist_lineage) =
                        classify_unconsumed_interval(&src_state, prev_wm, existing_head);
                    parent_lineage_ok = hist_lineage;
                    if hist_transition == UpstreamTransition::FullReplacement {
                        upstream_full_replacement = true;
                        max_upstream_change_pct = max_upstream_change_pct.max(hist_pct);
                        transition = UpstreamTransition::FullReplacement;
                        parent_is_pure_append = false;
                    } else if !hist_pure_append {
                        parent_is_pure_append = false;
                    }
                }
                let use_iceberg_diff = parent_is_pure_append
                    && parent_lineage_ok
                    && cols_safe
                    && transition == UpstreamTransition::IncrementalDelta;
                pinned_sources.push(SnapshotRef {
                    table: src.clone(),
                    from_snapshot_id: prev_wm,
                    to_snapshot_id: placeholder_to,
                    transition,
                    is_pure_append: parent_is_pure_append,
                    use_iceberg_diff,
                    source_columns: diff_cols,
                });
            } else if let Some(to_snap) = src_state.current_snapshot_id {
                let (interval_transition, interval_pct, interval_pure_append, unbroken_lineage) =
                    classify_unconsumed_interval(&src_state, prev_wm, to_snap);
                if prev_wm != Some(to_snap) {
                    any_changed = true;
                    any_upstream_advanced = true;
                    if interval_transition != UpstreamTransition::CompactionOnly {
                        all_compaction_only = false;
                    }
                    if interval_transition == UpstreamTransition::FullReplacement {
                        upstream_full_replacement = true;
                        max_upstream_change_pct = max_upstream_change_pct.max(interval_pct);
                    } else if interval_transition == UpstreamTransition::IncrementalDelta {
                        let head_rows = src_state
                            .snapshot_history
                            .iter()
                            .find(|s| s.snapshot_id == to_snap)
                            .map_or(0, |s| s.total_records);
                        if head_rows >= MIN_AUTO_CHURN_FALLBACK_ROWS {
                            max_delta_change_pct_large =
                                max_delta_change_pct_large.max(interval_pct);
                            if !interval_pure_append {
                                all_large_deltas_pure_append = false;
                            }
                        }
                    }
                }
                let use_iceberg_diff = prev_wm.is_some()
                    && prev_wm != Some(to_snap)
                    && unbroken_lineage
                    && cols_safe
                    && interval_transition == UpstreamTransition::IncrementalDelta;
                pinned_sources.push(SnapshotRef {
                    table: src.clone(),
                    from_snapshot_id: prev_wm,
                    to_snapshot_id: to_snap,
                    transition: interval_transition,
                    is_pure_append: interval_pure_append,
                    use_iceberg_diff,
                    source_columns: diff_cols,
                });
            } else {
                // Freshly created empty Iceberg table (or upstream DT waiting on one):
                // defer only this branch as NoOp so independent DAG branches keep running.
                blocker.get_or_insert_with(|| "missing_source".to_owned());
                break;
            }
        }

        if let Some(reason) = blocker {
            blockers.insert(name.clone(), reason.clone());
            waves.push(CascadeWave {
                wave_index: waves.len(),
                table: name.clone(),
                priority: policies[name].effective_priority,
                mode: CascadeModeReason {
                    mode: CascadeMode::NoOp,
                    reason: reason.clone(),
                },
                pinned_sources: Vec::new(),
                depends_on_waves: Vec::new(),
                aligned_root_cut,
                sql: String::new(),
                blocker: Some(reason),
                isolated_error: None,
                checks: m.checks.clone(),
                recompute_from: None,
                query_hash: model_hash,
                watermark_advance_only: false,
                upstream_table_uuids: wave_upstream_uuids,
                target_prev_snapshot_id: self_state.current_snapshot_id,
                pure_append_publish: false,
                algebraic_publish_sql: None,
                partition_recompute_eligible: false,
            });
            continue;
        }

        let mut mode_reason = choose_cascade_mode(
            m,
            self_state.current_snapshot_id.is_some(),
            any_changed,
            query_changed,
            missing_target_lineage,
            has_float_schema,
            all_compaction_only,
            upstream_full_replacement,
            max_upstream_change_pct,
            max_delta_change_pct_large,
            all_large_deltas_pure_append,
        );

        let upstream_compaction_advanced = canon_sources
            .iter()
            .any(|s| compaction_advanced.contains(s));
        let watermark_advance_only = mode_reason.mode == CascadeMode::NoOp
            && (any_upstream_advanced || upstream_compaction_advanced)
            && all_compaction_only
            && self_state.current_snapshot_id.is_some()
            && !self_state.force_full_recompute
            && !query_changed
            && !missing_target_lineage;
        if watermark_advance_only {
            compaction_advanced.insert(name.clone());
        }

        if self_state.force_full_recompute {
            mode_reason = CascadeModeReason {
                mode: CascadeMode::Full,
                reason: "operator requested recompute".into(),
            };
        } else if let Some(recreated_src) = upstream_uuid_changed.as_ref() {
            if m.refresh_mode == RefreshMode::Incremental {
                bail!(FlockError::new(format!(
                    "cannot execute REFRESH_MODE = INCREMENTAL for `{}`: upstream `{recreated_src}` table-uuid changed (source table was recreated); run `gooseflow recompute` or switch to REFRESH_MODE = AUTO/FULL",
                    m.name
                )));
            }
            mode_reason = CascadeModeReason {
                mode: CascadeMode::Full,
                reason: format!(
                    "upstream `{recreated_src}` table-uuid changed (source table recreated); degrading to FULL"
                ),
            };
        } else if let Some(wildcard_src) = same_wave_wildcard_schema_change.as_ref()
            && matches!(
                mode_reason.mode,
                CascadeMode::IncrementalDelta | CascadeMode::IncrementalSnapshotDiff
            )
        {
            if m.refresh_mode == RefreshMode::Incremental {
                bail!(FlockError::new(format!(
                    "cannot execute REFRESH_MODE = INCREMENTAL for `{}`: upstream `{wildcard_src}` is evolving schema in the same wave for a wildcard (SELECT *) query; run `gooseflow recompute` or switch to REFRESH_MODE = AUTO/FULL",
                    m.name
                )));
            }
            mode_reason = CascadeModeReason {
                mode: CascadeMode::Full,
                reason: format!(
                    "upstream `{wildcard_src}` schema changing in the same wave for SELECT *; degrading to FULL"
                ),
            };
        } else if let Some((exp_src, exp_wm)) = expired_watermark
            && matches!(
                mode_reason.mode,
                CascadeMode::IncrementalDelta | CascadeMode::IncrementalSnapshotDiff
            )
        {
            if m.refresh_mode == RefreshMode::Incremental {
                let err_msg = format!(
                    "cannot execute REFRESH_MODE = INCREMENTAL for `{}`: upstream `{exp_src}` watermark snapshot {exp_wm} has expired and is no longer present in table metadata; run `gooseflow recompute` or switch to REFRESH_MODE = AUTO/FULL",
                    m.name
                );
                if isolate_incremental_errors {
                    let reason = "expired_watermark".to_owned();
                    blockers.insert(name.clone(), reason.clone());
                    waves.push(CascadeWave {
                        wave_index: waves.len(),
                        table: name.clone(),
                        priority: policies[name].effective_priority,
                        mode: CascadeModeReason {
                            mode: CascadeMode::NoOp,
                            reason: err_msg.clone(),
                        },
                        pinned_sources: Vec::new(),
                        depends_on_waves: Vec::new(),
                        aligned_root_cut,
                        sql: String::new(),
                        blocker: Some(reason),
                        isolated_error: Some(err_msg),
                        checks: m.checks.clone(),
                        recompute_from: None,
                        query_hash: model_hash,
                        watermark_advance_only: false,
                        upstream_table_uuids: wave_upstream_uuids,
                        target_prev_snapshot_id: self_state.current_snapshot_id,
                        pure_append_publish: false,
                        algebraic_publish_sql: None,
                        partition_recompute_eligible: false,
                    });
                    continue;
                }
                bail!(FlockError::new(err_msg));
            }
            mode_reason = CascadeModeReason {
                mode: CascadeMode::Full,
                reason: format!(
                    "upstream `{exp_src}` watermark snapshot {exp_wm} expired; degrading to FULL"
                ),
            };
        } else if let Some(ref incompat_src) = incompatible_schema_source
            && matches!(
                mode_reason.mode,
                CascadeMode::IncrementalDelta | CascadeMode::IncrementalSnapshotDiff
            )
        {
            if m.refresh_mode == RefreshMode::Incremental {
                bail!(FlockError::new(format!(
                    "cannot execute REFRESH_MODE = INCREMENTAL for `{}`: upstream `{incompat_src}` changed projected column schema across the diff window; run `gooseflow recompute` or switch to REFRESH_MODE = AUTO/FULL",
                    m.name
                )));
            }
            mode_reason = CascadeModeReason {
                mode: CascadeMode::Full,
                reason: format!(
                    "upstream `{incompat_src}` schema changed across snapshot diff window; degrading to FULL"
                ),
            };
        } else if !m.checks.is_empty()
            && matches!(
                mode_reason.mode,
                CascadeMode::IncrementalDelta | CascadeMode::IncrementalSnapshotDiff
            )
        {
            // Delta rows include retractions. Only the complete candidate can be audited.
            mode_reason = CascadeModeReason {
                mode: CascadeMode::Full,
                reason: "quality checks require a complete candidate".into(),
            };
        }

        let all_changed_pure_append = !pinned_sources.is_empty()
            && pinned_sources.iter().all(|s| {
                let is_changed = depends_on_waves.contains(&s.table)
                    || s.from_snapshot_id != Some(s.to_snapshot_id);
                !is_changed || (s.is_pure_append && s.use_iceberg_diff)
            });

        let pure_append_publish = mode_reason.mode == CascadeMode::IncrementalDelta
            && self_state.current_snapshot_id.is_some()
            && m.checks.is_empty()
            && matches!(
                m.capability.kind,
                QueryKind::SelectFilter | QueryKind::UnionAll | QueryKind::EquiJoin
            )
            && all_changed_pure_append;

        let algebraic_publish_sql = if mode_reason.mode == CascadeMode::IncrementalDelta
            && m.capability.kind == QueryKind::LinearAggregate
            && m.checks.is_empty()
            && pinned_sources.len() == 1
            && all_changed_pure_append
            && let Some(prev_snap) = self_state.current_snapshot_id
            && !self_state.schema_columns.is_empty()
            && let Ok(parsed_q) = parse_select_query(&m.query_sql)
        {
            let src = &pinned_sources[0];
            let pending_set: BTreeSet<&str> = depends_on_waves.iter().map(String::as_str).collect();
            let delta_cte = build_source_delta_cte(0, src, &pending_set);
            build_algebraic_pure_append_aggregate_publish_sql(
                &m.name,
                prev_snap,
                &self_state.schema_columns,
                &m.query_sql,
                &parsed_q,
                &delta_cte,
                &src.table,
                &src.source_columns,
            )
        } else {
            None
        };

        let sql = rewrite_refresh_sql(
            m,
            mode_reason.mode,
            &pinned_sources,
            &depends_on_waves,
            self_state.current_snapshot_id,
        );

        if mode_reason.mode != CascadeMode::NoOp {
            planned_modes.insert(name.clone(), mode_reason.mode);
            if pure_append_publish {
                planned_pure_append.insert(name.clone());
            }
            if query_changed
                || self_state.current_snapshot_id.is_none()
                || incompatible_schema_source.is_some()
                || upstream_uuid_changed.is_some()
                || same_wave_wildcard_schema_change.is_some()
            {
                planned_schema_changed.insert(name.clone());
            }
        }
        let partition_recompute_eligible = mode_reason.mode == CascadeMode::Full
            && self_state.current_snapshot_id.is_some()
            && !self_state.force_full_recompute
            && !query_changed
            && !missing_target_lineage
            && !has_float_schema
            && m.refresh_mode != RefreshMode::Full
            && !m.capability.incremental_supported
            && m.checks.is_empty()
            && pinned_sources.len() == 1
            && pinned_sources[0].from_snapshot_id.is_some();

        waves.push(CascadeWave {
            wave_index: waves.len(),
            table: name.clone(),
            priority: eff_prio[name],
            mode: mode_reason,
            checks: m.checks.clone(),
            blocker: None,
            isolated_error: None,
            recompute_from: self_state
                .force_full_recompute
                .then_some(self_state.current_snapshot_id.unwrap_or(0)),
            pinned_sources,
            depends_on_waves,
            aligned_root_cut,
            sql,
            query_hash: model_hash,
            watermark_advance_only,
            upstream_table_uuids: wave_upstream_uuids,
            target_prev_snapshot_id: self_state.current_snapshot_id,
            pure_append_publish,
            algebraic_publish_sql,
            partition_recompute_eligible,
        });
    }

    Ok(CascadePlan {
        topological_order: topo,
        policies,
        locked_root_cut,
        waves,
    })
}

/// Minimum base table row count before applying `AUTO` incremental churn
/// thresholds (avoids degrading tiny tables where 1 row is a high percentage).
const MIN_AUTO_CHURN_FALLBACK_ROWS: u64 = 10_000;
/// Empirically calibrated `AUTO` pure-append churn crossover (20%): at 10M rows,
/// `iceberg_diff` + `INSERT INTO` is 3.14x faster at 10% and 0.68x at 30%.
const AUTO_PURE_APPEND_FALLBACK_PCT: u8 = 20;
/// Calibrated `AUTO` merge-on-read (with deletes) churn crossover (5%).
const AUTO_DELETE_FILE_FALLBACK_PCT: u8 = 5;

#[expect(
    clippy::too_many_arguments,
    reason = "Mode selection requires explicit lineage, compaction, churn, and schema flags"
)]
fn choose_cascade_mode(
    m: &FlowTableModel,
    has_existing_target: bool,
    any_changed: bool,
    query_changed: bool,
    missing_target_lineage: bool,
    has_float_schema: bool,
    all_compaction_only: bool,
    upstream_full_replacement: bool,
    max_upstream_change_pct: u8,
    max_delta_change_pct_large: u8,
    all_large_deltas_pure_append: bool,
) -> CascadeModeReason {
    if !any_changed {
        return CascadeModeReason {
            mode: CascadeMode::NoOp,
            reason: "all upstream snapshots match recorded watermarks".into(),
        };
    }
    if query_changed {
        return CascadeModeReason {
            mode: CascadeMode::Full,
            reason: "model SQL or quality checks changed".into(),
        };
    }
    if missing_target_lineage {
        return CascadeModeReason {
            mode: CascadeMode::Full,
            reason: "existing target table lacks valid GooseFlow lineage watermarks; FULL rebuild required"
                .into(),
        };
    }
    if has_existing_target && all_compaction_only {
        return CascadeModeReason {
            mode: CascadeMode::NoOp,
            reason: "upstream changes are compaction-only; metadata watermark advance only".into(),
        };
    }
    if !has_existing_target {
        return CascadeModeReason {
            mode: CascadeMode::Full,
            reason: "initial materialization (no prior target snapshot)".into(),
        };
    }
    if m.refresh_mode == RefreshMode::Full {
        return CascadeModeReason {
            mode: CascadeMode::Full,
            reason: "REFRESH_MODE = FULL explicitly configured".into(),
        };
    }
    if has_float_schema {
        return CascadeModeReason {
            mode: CascadeMode::Full,
            reason:
                "floating-point columns require FULL refresh for bit-exact signed-zero/NaN parity"
                    .into(),
        };
    }
    if !m.capability.incremental_supported {
        return CascadeModeReason {
            mode: CascadeMode::Full,
            reason: m
                .capability
                .fallback_reason
                .clone()
                .unwrap_or_else(|| "query operators require FULL refresh".into()),
        };
    }
    if upstream_full_replacement {
        if m.refresh_mode == RefreshMode::Auto
            && max_upstream_change_pct >= m.full_fallback_ratio_pct
        {
            return CascadeModeReason {
                mode: CascadeMode::Full,
                reason: format!(
                    "upstream performed FULL replacement ({max_upstream_change_pct}% changed >= {}% threshold); degrading to FULL",
                    m.full_fallback_ratio_pct
                ),
            };
        }
        return CascadeModeReason {
            mode: CascadeMode::IncrementalSnapshotDiff,
            reason: format!(
                "upstream performed FULL replacement ({max_upstream_change_pct}% changed); isolating cascade via two-snapshot diff IVM"
            ),
        };
    }
    if m.refresh_mode == RefreshMode::Auto && max_delta_change_pct_large > 0 {
        let limit = if all_large_deltas_pure_append {
            AUTO_PURE_APPEND_FALLBACK_PCT
        } else {
            AUTO_DELETE_FILE_FALLBACK_PCT
        };
        if max_delta_change_pct_large >= limit {
            return CascadeModeReason {
                mode: CascadeMode::Full,
                reason: format!(
                    "upstream churn ({max_delta_change_pct_large}% >= {limit}% AUTO threshold); degrading to FULL"
                ),
            };
        }
    }
    CascadeModeReason {
        mode: CascadeMode::IncrementalDelta,
        reason: "algebraic query with signed Z-set diff IVM".into(),
    }
}

/// Rewrite a Flow Table's SQL into executable GooseDB / Flock SQL pinned to
/// exact upstream snapshot IDs (`AT (VERSION => <snap_id>)`) and signed
/// two-snapshot diff CTEs (`__gf_zset_weight ∈ {+1, -1}`) for incremental execution.
pub fn rewrite_refresh_sql(
    model: &FlowTableModel,
    mode: CascadeMode,
    pinned_sources: &[SnapshotRef],
    pending_upstream: &[String],
    _target_prev_snap: Option<i64>,
) -> String {
    let pending: BTreeSet<&str> = pending_upstream.iter().map(String::as_str).collect();
    let snap_token = |src: &SnapshotRef| -> String {
        if pending.contains(src.table.as_str()) {
            format!("${{snap:{}}}", src.table)
        } else {
            src.to_snapshot_id.to_string()
        }
    };

    if mode == CascadeMode::NoOp {
        return format!("-- NOOP: {} watermarks already current", model.name);
    }

    let parsed = parse_select_query(&model.query_sql);

    if matches!(mode, CascadeMode::Full | CascadeMode::AffectedPartitions) {
        let mut rewrites = BTreeMap::new();
        for src in pinned_sources {
            let tok = snap_token(src);
            let quoted = quote_sql_relation(&src.table);
            rewrites.insert(
                src.table.clone(),
                TableRewrite {
                    replacement: pin_relation_at_version(&quoted, tok),
                    preserve_alias: false,
                    keep_explicit_time_travel: true,
                },
            );
        }
        let rewritten = match &parsed {
            Ok(query) => rewrite_query_spans(&model.query_sql, query, &rewrites, None),
            Err(_) => model.query_sql.clone(),
        };
        return format!("-- GOOSEFLOW FULL REFRESH ({})\n{rewritten}", model.name);
    }

    // Build executable GooseDB Z-set delta CTEs (`__gf_zset_weight ∈ {+1, -1}`),
    // preferring native `iceberg_diff` when unbroken Iceberg ancestry and safe
    // explicit schema columns are known, and falling back to two-snapshot
    // `AT (VERSION => ...)` diff otherwise.
    let mut ctes = Vec::new();
    for (idx, src) in pinned_sources.iter().enumerate() {
        ctes.push(build_source_delta_cte(idx, src, &pending));
    }

    let Ok(query) = parsed else {
        return format!(
            "-- GOOSEFLOW FULL REFRESH ({})\n{}",
            model.name, model.query_sql
        );
    };

    match model.capability.kind {
        QueryKind::EquiJoin if pinned_sources.len() == 2 => {
            // Exact bilinear Z-set join rule:
            // Δ(A ⋈ B) = (ΔA ⋈ B@from_B) ∪ (A@to_A ⋈ ΔB)
            // Omit any branch whose delta side is provably empty (e.g. unchanged
            // dimension table or `B_old = ∅` on initial load).
            let a = &pinned_sources[0];
            let b = &pinned_sources[1];
            let a_to = snap_token(a);
            let a_quoted = quote_sql_relation(&a.table);
            let b_quoted = quote_sql_relation(&b.table);
            let a_unchanged =
                !pending.contains(a.table.as_str()) && a.from_snapshot_id == Some(a.to_snapshot_id);
            let b_unchanged =
                !pending.contains(b.table.as_str()) && b.from_snapshot_id == Some(b.to_snapshot_id);

            let branch1_opt = if !a_unchanged && let Some(b_from_id) = b.from_snapshot_id {
                let b_from = b_from_id.to_string();
                let a_alias = effective_alias_in_query(&query, &a.table);
                let mut b1_rewrites = BTreeMap::new();
                b1_rewrites.insert(
                    a.table.clone(),
                    TableRewrite {
                        replacement: "__gf_delta_0".to_owned(),
                        preserve_alias: true,
                        keep_explicit_time_travel: true,
                    },
                );
                b1_rewrites.insert(
                    b.table.clone(),
                    TableRewrite {
                        replacement: pin_relation_at_version(&b_quoted, b_from),
                        preserve_alias: false,
                        keep_explicit_time_travel: true,
                    },
                );
                Some(rewrite_query_spans(
                    &model.query_sql,
                    &query,
                    &b1_rewrites,
                    Some(Some(a_alias.as_str())),
                ))
            } else {
                None
            };

            let branch2_opt = if !b_unchanged || branch1_opt.is_none() {
                let b_alias = effective_alias_in_query(&query, &b.table);
                let mut b2_rewrites = BTreeMap::new();
                b2_rewrites.insert(
                    a.table.clone(),
                    TableRewrite {
                        replacement: pin_relation_at_version(&a_quoted, &a_to),
                        preserve_alias: false,
                        keep_explicit_time_travel: true,
                    },
                );
                b2_rewrites.insert(
                    b.table.clone(),
                    TableRewrite {
                        replacement: "__gf_delta_1".to_owned(),
                        preserve_alias: true,
                        keep_explicit_time_travel: true,
                    },
                );
                Some(rewrite_query_spans(
                    &model.query_sql,
                    &query,
                    &b2_rewrites,
                    Some(Some(b_alias.as_str())),
                ))
            } else {
                None
            };

            match (branch1_opt, branch2_opt) {
                (Some(branch1), Some(branch2)) => format!(
                    "-- GOOSEFLOW INCREMENTAL BILINEAR JOIN ({})\nWITH {}\nSELECT * FROM ({branch1}) AS __b1\nUNION ALL\nSELECT * FROM ({branch2}) AS __b2",
                    model.name,
                    ctes.join(",\n")
                ),
                (Some(branch1), None) => format!(
                    "-- GOOSEFLOW INCREMENTAL BILINEAR JOIN LEFT ({})\nWITH {}\n{branch1}",
                    model.name, ctes[0]
                ),
                (None, Some(branch2)) => format!(
                    "-- GOOSEFLOW INCREMENTAL BILINEAR JOIN INITIAL ({})\nWITH {}\n{branch2}",
                    model.name, ctes[1]
                ),
                (None, None) => format!("-- NOOP: {} join sources unchanged", model.name),
            }
        }
        QueryKind::LinearAggregate if pinned_sources.len() == 1 => {
            let src = &pinned_sources[0];
            let to_tok = snap_token(src);
            if let Some(agg_sql) = build_linear_aggregate_delta_sql(
                &model.name,
                &model.query_sql,
                &query,
                &ctes[0],
                &src.table,
                src.from_snapshot_id,
                &to_tok,
                &src.source_columns,
            ) {
                agg_sql
            } else {
                // Safe fallback if AST shape unexpected
                let mut rewrites = BTreeMap::new();
                let quoted = quote_sql_relation(&src.table);
                rewrites.insert(
                    src.table.clone(),
                    TableRewrite {
                        replacement: pin_relation_at_version(&quoted, &to_tok),
                        preserve_alias: false,
                        keep_explicit_time_travel: true,
                    },
                );
                let full_sql = rewrite_query_spans(&model.query_sql, &query, &rewrites, None);
                format!("-- GOOSEFLOW FULL REFRESH ({})\n{full_sql}", model.name)
            }
        }
        _ => {
            let mut rewrites = BTreeMap::new();
            for (idx, src) in pinned_sources.iter().enumerate() {
                rewrites.insert(
                    src.table.clone(),
                    TableRewrite {
                        replacement: format!("__gf_delta_{idx}"),
                        preserve_alias: true,
                        keep_explicit_time_travel: true,
                    },
                );
            }
            let delta_body = rewrite_query_spans(&model.query_sql, &query, &rewrites, Some(None));
            format!(
                "-- GOOSEFLOW INCREMENTAL DELTA ({})\nWITH {}\n{delta_body}",
                model.name,
                ctes.join(",\n")
            )
        }
    }
}

fn build_source_delta_cte(idx: usize, src: &SnapshotRef, pending: &BTreeSet<&str>) -> String {
    let is_pending = pending.contains(src.table.as_str());
    let to_tok = if is_pending {
        format!("${{snap:{}}}", src.table)
    } else {
        src.to_snapshot_id.to_string()
    };
    let cte_name = format!("__gf_delta_{idx}");
    let quoted_src = quote_sql_relation(&src.table);
    let explicit_cols = (!src.source_columns.is_empty()).then(|| {
        src.source_columns
            .iter()
            .map(|c| quote_sql_ident(c))
            .collect::<Vec<_>>()
            .join(", ")
    });
    let proj = explicit_cols.as_deref().unwrap_or("*");
    let src_at_to = pin_relation_at_version(&quoted_src, &to_tok);
    match src.from_snapshot_id {
        Some(from_id) if !is_pending && from_id == src.to_snapshot_id => {
            format!(
                "{cte_name} AS (\n  SELECT {proj}, CAST(1 AS BIGINT) AS {INTERNAL_WEIGHT_COL} FROM {src_at_to} WHERE FALSE\n)"
            )
        }
        Some(from_id) if src.use_iceberg_diff && explicit_cols.is_some() => {
            let cols = explicit_cols.as_deref().unwrap_or("*");
            let escaped_name = src.table.replace('\'', "''");
            format!(
                "{cte_name} AS (\n  SELECT {cols}, _weight AS {INTERNAL_WEIGHT_COL} FROM iceberg_diff('{escaped_name}', {from_id}, {to_tok})\n)"
            )
        }
        Some(from_id) => {
            let src_at_from = pin_relation_at_version(&quoted_src, from_id);
            format!(
                "{cte_name} AS (\n  SELECT {proj}, CAST(1 AS BIGINT) AS {INTERNAL_WEIGHT_COL} FROM {src_at_to}\n  UNION ALL\n  SELECT {proj}, CAST(-1 AS BIGINT) AS {INTERNAL_WEIGHT_COL} FROM {src_at_from}\n)"
            )
        }
        None => {
            format!(
                "{cte_name} AS (\n  SELECT {proj}, CAST(1 AS BIGINT) AS {INTERNAL_WEIGHT_COL} FROM {src_at_to}\n)"
            )
        }
    }
}

fn predicate_uses_aggregate(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(next) = skip_sql_trivia_or_literal(sql, i) {
            i = next;
            continue;
        }
        if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            let start = i;
            let before_ok = start == 0 || !is_sql_ident(bytes[start - 1]);
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            if before_ok {
                let word = &sql[start..i];
                let mut look = i;
                while look < bytes.len() && bytes[look].is_ascii_whitespace() {
                    look += 1;
                }
                if look < bytes.len()
                    && bytes[look] == b'('
                    && matches!(
                        word.to_ascii_uppercase().as_str(),
                        "COUNT" | "SUM" | "AVG" | "MIN" | "MAX" | "BOOL_AND" | "BOOL_OR" | "EVERY"
                    )
                {
                    return true;
                }
            }
            continue;
        }
        let ch = sql[i..].chars().next().unwrap();
        i += ch.len_utf8();
    }
    false
}

fn skip_sql_trivia_or_literal(sql: &str, i: usize) -> Option<usize> {
    let bytes = sql.as_bytes();
    if bytes[i] == b'\'' || bytes[i] == b'"' {
        let quote = bytes[i];
        let mut pos = i + 1;
        while pos < bytes.len() {
            if bytes[pos] == quote {
                pos += 1;
                if pos < bytes.len() && bytes[pos] == quote {
                    pos += 1;
                    continue;
                }
                break;
            }
            let ch = sql[pos..].chars().next().unwrap();
            pos += ch.len_utf8();
        }
        return Some(pos);
    }
    if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
        let mut pos = i + 2;
        while pos < bytes.len() && bytes[pos] != b'\n' {
            let ch = sql[pos..].chars().next().unwrap();
            pos += ch.len_utf8();
        }
        return Some(pos);
    }
    if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
        let mut pos = i + 2;
        while pos < bytes.len() {
            if pos + 1 < bytes.len() && bytes[pos] == b'*' && bytes[pos + 1] == b'/' {
                pos += 2;
                break;
            }
            let ch = sql[pos..].chars().next().unwrap();
            pos += ch.len_utf8();
        }
        return Some(pos);
    }
    None
}

fn is_sql_ident(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'.'
}

fn skip_ws_and_comments(sql: &str, mut i: usize) -> usize {
    let bytes = sql.as_bytes();
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if i + 1 < bytes.len()
            && ((bytes[i] == b'-' && bytes[i + 1] == b'-')
                || (bytes[i] == b'/' && bytes[i + 1] == b'*'))
            && let Some(next) = skip_sql_trivia_or_literal(sql, i)
        {
            i = next;
            continue;
        }
        break;
    }
    i
}

fn match_kw_ci(sql: &str, i: usize, kw: &str) -> Option<usize> {
    let bytes = sql.as_bytes();
    let end = i + kw.len();
    if end > bytes.len() {
        return None;
    }
    if !sql[i..end].eq_ignore_ascii_case(kw) {
        return None;
    }
    if end < bytes.len() && is_sql_ident(bytes[end]) {
        return None;
    }
    Some(end)
}

fn skip_balanced_parens(sql: &str, mut i: usize) -> Result<usize> {
    let bytes = sql.as_bytes();
    ensure!(
        i < bytes.len() && bytes[i] == b'(',
        FlockError::new("expected `(` in CTE definition")
    );
    let mut depth = 0usize;
    while i < bytes.len() {
        if let Some(next) = skip_sql_trivia_or_literal(sql, i) {
            i = next;
            continue;
        }
        if bytes[i] == b'(' {
            depth += 1;
        } else if bytes[i] == b')' {
            depth -= 1;
            if depth == 0 {
                return Ok(i + 1);
            }
        }
        let ch = sql[i..].chars().next().unwrap();
        i += ch.len_utf8();
    }
    bail!(FlockError::new("unterminated `(` in CTE definition"))
}

/// Splits a leading `WITH <ctes> <body_sql>` query into `(ctes_sql, body_sql)`
/// so incremental CTAS publication can append `__gf_delta_out`, `__gf_pos`, and
/// `__gf_neg` into a single flat `WITH` clause without nested `WITH` syntax.
fn split_leading_with_clause(sql: &str) -> Result<Option<(String, String)>> {
    let bytes = sql.as_bytes();
    let mut i = skip_ws_and_comments(sql, 0);
    let Some(after_with) = match_kw_ci(sql, i, "WITH") else {
        return Ok(None);
    };
    i = skip_ws_and_comments(sql, after_with);
    if let Some(after_rec) = match_kw_ci(sql, i, "RECURSIVE") {
        i = skip_ws_and_comments(sql, after_rec);
    }
    let ctes_start = i;
    loop {
        if i < bytes.len() && bytes[i] == b'"' {
            i = skip_sql_trivia_or_literal(sql, i)
                .ok_or_raise(|| FlockError::new("unterminated quoted CTE name"))?;
        } else {
            let start = i;
            while i < bytes.len() && is_sql_ident(bytes[i]) {
                i += 1;
            }
            ensure!(i > start, FlockError::new("expected CTE name after WITH"));
        }
        i = skip_ws_and_comments(sql, i);
        if i < bytes.len() && bytes[i] == b'(' {
            i = skip_balanced_parens(sql, i)?;
            i = skip_ws_and_comments(sql, i);
        }
        let after_as = match_kw_ci(sql, i, "AS")
            .ok_or_raise(|| FlockError::new("expected AS in CTE definition"))?;
        i = skip_ws_and_comments(sql, after_as);
        if let Some(after_not) = match_kw_ci(sql, i, "NOT") {
            let next = skip_ws_and_comments(sql, after_not);
            if let Some(after_mat) = match_kw_ci(sql, next, "MATERIALIZED") {
                i = skip_ws_and_comments(sql, after_mat);
            }
        } else if let Some(after_mat) = match_kw_ci(sql, i, "MATERIALIZED") {
            i = skip_ws_and_comments(sql, after_mat);
        }
        i = skip_balanced_parens(sql, i)?;
        let ctes_end = i;
        i = skip_ws_and_comments(sql, i);
        if i < bytes.len() && bytes[i] == b',' {
            i = skip_ws_and_comments(sql, i + 1);
            continue;
        }
        return Ok(Some((
            sql[ctes_start..ctes_end].trim().to_owned(),
            sql[i..].trim().to_owned(),
        )));
    }
}

/// Builds the SQL statement that materializes a verified `gf_candidate` job
/// result into a real Apache Iceberg table on Flock (`goose serve`).
pub fn build_iceberg_publish_sql(
    table: &str,
    mode: CascadeMode,
    prev_snapshot_id: Option<i64>,
    data_columns: &[String],
) -> Result<String> {
    let quoted_table = quote_sql_relation(table);
    match mode {
        CascadeMode::Full | CascadeMode::AffectedPartitions => Ok(format!(
            "CREATE OR REPLACE TABLE {quoted_table} USING ICEBERG AS SELECT * FROM gf_candidate"
        )),
        CascadeMode::IncrementalDelta | CascadeMode::IncrementalSnapshotDiff => {
            let prev_snap = prev_snapshot_id.ok_or_raise(|| {
                FlockError::new(format!(
                    "incremental publish for `{table}` requires a prior committed snapshot ID"
                ))
            })?;
            ensure!(
                !data_columns.is_empty(),
                FlockError::new(format!(
                    "incremental publish for `{table}` could not determine target data columns"
                ))
            );
            let cols = data_columns
                .iter()
                .map(|c| quote_sql_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            let table_at_prev = pin_relation_at_version(&quoted_table, prev_snap);
            Ok(format!(
                "CREATE OR REPLACE TABLE {quoted_table} USING ICEBERG AS\n\
                 WITH __gf_pos AS (\n  \
                   SELECT {cols} FROM {table_at_prev}\n  \
                   UNION ALL\n  \
                   SELECT {cols} FROM gf_candidate WHERE {INTERNAL_WEIGHT_COL} > 0\n\
                 ),\n\
                 __gf_neg AS (\n  \
                   SELECT {cols} FROM gf_candidate WHERE {INTERNAL_WEIGHT_COL} < 0\n\
                 )\n\
                 SELECT {cols} FROM __gf_pos\n\
                 EXCEPT ALL\n\
                 SELECT {cols} FROM __gf_neg"
            ))
        }
        CascadeMode::NoOp => bail!(FlockError::new(format!(
            "cannot publish NoOp wave `{table}`"
        ))),
    }
}

/// Builds a single direct server-side Iceberg publication statement for an
/// unchecked refresh wave without routing rows through Flock's row-capped
/// `gf_candidate` cell input.
pub fn build_direct_iceberg_publish_sql(
    table: &str,
    mode: CascadeMode,
    resolved_query_sql: &str,
    prev_snapshot_id: Option<i64>,
    data_columns: &[String],
) -> Result<String> {
    build_direct_iceberg_publish_sql_with_mode(
        table,
        mode,
        resolved_query_sql,
        prev_snapshot_id,
        data_columns,
        false,
    )
}

fn build_direct_iceberg_publish_sql_with_mode(
    table: &str,
    mode: CascadeMode,
    resolved_query_sql: &str,
    prev_snapshot_id: Option<i64>,
    data_columns: &[String],
    pure_append: bool,
) -> Result<String> {
    let quoted_table = quote_sql_relation(table);
    match mode {
        CascadeMode::Full | CascadeMode::AffectedPartitions => Ok(format!(
            "CREATE OR REPLACE TABLE {quoted_table} USING ICEBERG AS\n{resolved_query_sql}"
        )),
        CascadeMode::IncrementalDelta | CascadeMode::IncrementalSnapshotDiff => {
            let prev_snap = prev_snapshot_id.ok_or_raise(|| {
                FlockError::new(format!(
                    "direct incremental publish for `{table}` requires a prior committed snapshot ID"
                ))
            })?;
            ensure!(
                !data_columns.is_empty(),
                FlockError::new(format!(
                    "direct incremental publish for `{table}` requires known target columns"
                ))
            );
            let cols = data_columns
                .iter()
                .map(|c| quote_sql_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            if pure_append && mode == CascadeMode::IncrementalDelta {
                let with_prefix = match split_leading_with_clause(resolved_query_sql)? {
                    Some((ctes, body)) => {
                        format!("WITH {ctes},\n__gf_delta_out AS (\n  {body}\n)")
                    }
                    None => format!("WITH __gf_delta_out AS (\n  {resolved_query_sql}\n)"),
                };
                return Ok(format!(
                    "INSERT INTO {quoted_table}\n\
                     {with_prefix}\n\
                     SELECT {cols} FROM __gf_delta_out WHERE {INTERNAL_WEIGHT_COL} > 0"
                ));
            }
            let with_prefix = match split_leading_with_clause(resolved_query_sql)? {
                Some((ctes, body)) => format!("WITH {ctes},\n__gf_delta_out AS (\n  {body}\n),"),
                None => format!("WITH __gf_delta_out AS (\n  {resolved_query_sql}\n),"),
            };
            let table_at_prev = pin_relation_at_version(&quoted_table, prev_snap);
            Ok(format!(
                "CREATE OR REPLACE TABLE {quoted_table} USING ICEBERG AS\n\
                 {with_prefix}\n\
                 __gf_pos AS (\n  \
                   SELECT {cols} FROM {table_at_prev}\n  \
                   UNION ALL\n  \
                   SELECT {cols} FROM __gf_delta_out WHERE {INTERNAL_WEIGHT_COL} > 0\n\
                 ),\n\
                 __gf_neg AS (\n  \
                   SELECT {cols} FROM __gf_delta_out WHERE {INTERNAL_WEIGHT_COL} < 0\n\
                 )\n\
                 SELECT {cols} FROM __gf_pos\n\
                 EXCEPT ALL\n\
                 SELECT {cols} FROM __gf_neg"
            ))
        }
        CascadeMode::NoOp => bail!(FlockError::new(format!(
            "cannot publish NoOp wave `{table}`"
        ))),
    }
}

/// Orchestrates wave-by-wave execution of a [`CascadePlan`] on a [`FlockExecutor`],
/// substituting concrete committed snapshot IDs from upstream waves into
/// downstream waves before submitting them (enforcing diamond consistency).
pub struct CascadeOrchestrator<E: FlockExecutor> {
    pub executor: E,
    pub tenant_map: TenantPriorityMap,
    pub workspace_dsl: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutedWave {
    pub table: String,
    pub mode: CascadeMode,
    pub job_id: Option<String>,
    #[serde(default)]
    pub quality_gate: Vec<QualityGateReport>,
    #[serde(default)]
    pub blocker: Option<String>,
    pub committed_snapshot_id: Option<i64>,
    pub lineage: Option<IcebergLineageSummary>,
}

/// Publication strategy for [`CascadeOrchestrator::execute_observed_with_mode`].
pub(crate) enum ExecutionPublishMode<'a> {
    /// Compute candidate SQL only and delegate commit to the caller callback.
    ExternalCommit,
    /// Publish directly to Apache Iceberg on Flock:
    /// - Unchecked waves run a single server-side `CREATE OR REPLACE TABLE ... USING ICEBERG` job
    ///   (bypassing Flock's row-capped `gf_candidate` cell input).
    /// - Checked waves compute `gf_candidate`, run all `CHECK`/`ASSERT` audits, and publish only
    ///   when all blocking checks pass.
    DirectIceberg {
        models: &'a [FlowTableModel],
        warehouse: Option<&'a WarehouseStore>,
    },
}

/// Outcome metadata handed to the per-wave observer/commit callback.
pub(crate) struct WaveCommitContext<'a> {
    pub wave: &'a CascadeWave,
    pub run: &'a LastRun,
    pub candidate: Option<(&'a FlockJobRecord, &'a IcebergLineageSummary, &'a str)>,
    pub published: Option<(i64, &'a IcebergLineageSummary)>,
}

impl<E: FlockExecutor> CascadeOrchestrator<E> {
    pub fn execute_plan<F>(
        &self,
        plan: &CascadePlan,
        mut commit_snapshot: F,
    ) -> Result<Vec<ExecutedWave>>
    where
        F: FnMut(&str, &FlockJobRecord, &IcebergLineageSummary) -> Result<i64>,
    {
        self.execute_observed_with_mode(plan, ExecutionPublishMode::ExternalCommit, |ctx| {
            ctx.candidate
                .map(|(job, lineage, _)| commit_snapshot(&ctx.wave.table, job, lineage))
                .transpose()
        })
    }

    /// Validates that a succeeded Iceberg CTAS job produced a strictly new,
    /// positive snapshot ID and atomically records GooseFlow lineage into the
    /// configured Iceberg catalog (local directory or serverless `iceberg-s3`).
    /// Fails closed if the sink is remote/unreachable without a matching catalog
    /// or if the job returned no new committed snapshot receipt.
    fn finalize_iceberg_publish_commit(
        &self,
        wave: &CascadeWave,
        pub_job: &FlockJobRecord,
        _lineage: &IcebergLineageSummary,
        warehouse: Option<&WarehouseStore>,
        _local_table_dir: Option<&Path>,
    ) -> Result<i64> {
        let snap_id = pub_job
            .sink_summary
            .as_ref()
            .and_then(|s| s.snapshot_id)
            .filter(|&id| id > 0)
            .ok_or_raise(|| {
                FlockError::new(format!(
                    "Flock publish job {} for `{}` succeeded without a committed Iceberg sink_summary.snapshot_id receipt",
                    pub_job.job_id, wave.table
                ))
            })?;
        ensure!(
            Some(snap_id) != wave.target_prev_snapshot_id,
            FlockError::new(format!(
                "Flock publish job {} for `{}` returned unchanged snapshot ID {snap_id} (expected a new committed snapshot)",
                pub_job.job_id, wave.table
            ))
        );

        let sink_path_raw = pub_job
            .sink_summary
            .as_ref()
            .and_then(|s| s.target_path.as_deref())
            .map(str::trim)
            .filter(|p| !p.is_empty());

        if let Some(raw) = sink_path_raw {
            match warehouse {
                Some(WarehouseStore::S3Cas(w)) => w.check_sink_path_within_warehouse(raw)?,
                Some(WarehouseStore::Registry(r)) => r
                    .route(&wave.table, true)?
                    .check_sink_path_within_warehouse(raw)?,
                _ if raw.contains("://") && !raw.starts_with("file://") => {
                    bail!(FlockError::new("unconfigured remote sink"))
                }
                None if !Path::new(raw.strip_prefix("file://").unwrap_or(raw)).exists() => {
                    bail!(FlockError::new("sink missing"))
                }
                _ => {}
            }
        }

        Ok(snap_id)
    }

    /// Materializes a verified `gf_candidate` job output into a real Apache
    /// Iceberg table on Flock (`CREATE OR REPLACE TABLE ... USING ICEBERG`),
    /// verifies a strictly new committed snapshot ID, and atomically records
    /// GooseFlow lineage properties into the Iceberg metadata (failing
    /// closed on remote/unreachable sinks without a matching catalog).
    pub fn publish_wave_to_iceberg(
        &self,
        wave: &CascadeWave,
        candidate: &FlockJobRecord,
        lineage: &IcebergLineageSummary,
        base_idempotency_key: &str,
        local_table_dir: Option<&Path>,
    ) -> Result<i64> {
        self.publish_wave_to_iceberg_checked(
            wave,
            candidate,
            lineage,
            base_idempotency_key,
            None,
            local_table_dir,
        )
        .map_err(|(err, _)| err)
    }

    /// Internal variant of [`Self::publish_wave_to_iceberg`] that also reports
    /// whether an error was a confirmed terminal Flock job failure (`Failed` /
    /// `Cancelled`) vs. an uncertain transport or metadata error.
    fn publish_wave_to_iceberg_checked(
        &self,
        wave: &CascadeWave,
        candidate: &FlockJobRecord,
        lineage: &IcebergLineageSummary,
        base_idempotency_key: &str,
        warehouse: Option<&WarehouseStore>,
        local_table_dir: Option<&Path>,
    ) -> std::result::Result<i64, (exn::Exn<FlockError>, bool)> {
        let mut data_cols: Vec<String> = candidate
            .columns
            .iter()
            .map(|c| c.name.clone())
            .filter(|n| !n.eq_ignore_ascii_case(INTERNAL_WEIGHT_COL))
            .collect();
        if data_cols.is_empty()
            && matches!(
                wave.mode.mode,
                CascadeMode::IncrementalDelta | CascadeMode::IncrementalSnapshotDiff
            )
        {
            if let Some(wh) = warehouse {
                data_cols = wh
                    .schema_column_names(&wave.table)
                    .map_err(|e| (e, false))?;
            } else if let Some(dir) = local_table_dir {
                data_cols = iceberg_schema_column_names(dir).map_err(|e| (e, false))?;
            }
        }

        let publish_sql = build_iceberg_publish_sql(
            &wave.table,
            wave.mode.mode,
            wave.target_prev_snapshot_id,
            &data_cols,
        )
        .map_err(|e| (e, false))?;
        let tenant_id = self.tenant_map.tenant_for(wave.priority).to_owned();
        let publish_req = FlockJobRequest {
            write_origin: crate::client::gooseflow_origin(),
            sql: atomic_sql(wave, wave.mode.mode, publish_sql, lineage),
            tenant_id: Some(tenant_id),
            idempotency_key: Some(base_idempotency_key.to_owned()),
            wait_ms: Some(5_000),
            limits: crate::JobLimits {
                timeout_ms: Some(300_000),
                ..Default::default()
            },
            result_mode: None,
            inputs: BTreeMap::from([("gf_candidate".to_owned(), candidate.job_id.clone())]),
        };
        let pub_job = self
            .executor
            .submit_and_wait(&publish_req)
            .map_err(|e| (e, false))?;
        if pub_job.state != FlockJobState::Succeeded {
            let terminal = matches!(
                pub_job.state,
                FlockJobState::Failed | FlockJobState::Cancelled
            );
            return Err((
                FlockError::new(format!(
                    "Flock publish job {} for `{}` ended in {:?}: {}",
                    pub_job.job_id,
                    wave.table,
                    pub_job.state,
                    pub_job.error.as_deref().unwrap_or("unknown error")
                ))
                .into(),
                terminal,
            ));
        }

        self.finalize_iceberg_publish_commit(wave, &pub_job, lineage, warehouse, local_table_dir)
            .map_err(|e| (e, false))
    }

    /// Bind exactly the materialized output to the audit job. Each failure
    /// produces one row, so the terminal row count is the violation count.
    fn audit(
        &self,
        wave: &CascadeWave,
        req: &FlockJobRequest,
        record: &FlockJobRecord,
    ) -> Vec<QualityGateReport> {
        wave.checks
            .iter()
            .map(|check| {
                let clause = if predicate_uses_aggregate(&check.predicate_sql) {
                    "HAVING"
                } else {
                    "WHERE"
                };
                let audit = FlockJobRequest {
                    sql: format!(
                        "SELECT 1 FROM gf_candidate {clause} NOT COALESCE(({}), FALSE)",
                        check.predicate_sql
                    ),
                    inputs: BTreeMap::from([("gf_candidate".into(), record.job_id.clone())]),
                    idempotency_key: None,
                    result_mode: None,
                    ..req.clone()
                };
                let (violations, reason) = match self.executor.submit_and_wait(&audit) {
                    Ok(job) if job.state == FlockJobState::Succeeded => (
                        Some(job.total_rows),
                        (job.total_rows > 0).then(|| "predicate was false or NULL".into()),
                    ),
                    Ok(job) => (
                        None,
                        Some(
                            job.error
                                .unwrap_or_else(|| format!("audit ended in {:?}", job.state)),
                        ),
                    ),
                    Err(error) => (None, Some(error.to_string())),
                };
                QualityGateReport {
                    table: wave.table.clone(),
                    assertion: check.name.clone(),
                    level: check.on_failure,
                    violations,
                    reason,
                }
            })
            .collect()
    }

    pub(crate) fn execute_observed_with_mode<F>(
        &self,
        plan: &CascadePlan,
        publish_mode: ExecutionPublishMode<'_>,
        mut finish: F,
    ) -> Result<Vec<ExecutedWave>>
    where
        F: FnMut(WaveCommitContext<'_>) -> Result<Option<i64>>,
    {
        let mut committed_snaps: BTreeMap<String, i64> = BTreeMap::new();
        let mut executed = Vec::with_capacity(plan.waves.len());

        for wave in &plan.waves {
            // No fallback to stale snapshots when a dependency failed its audit.
            let upstream_blocked = wave
                .depends_on_waves
                .iter()
                .any(|name| !committed_snaps.contains_key(name));
            if wave.mode.mode == CascadeMode::NoOp || upstream_blocked {
                executed.push(ExecutedWave {
                    table: wave.table.clone(),
                    mode: CascadeMode::NoOp,
                    job_id: None,
                    blocker: if upstream_blocked {
                        Some("quality_blocked".into())
                    } else {
                        wave.blocker.clone()
                    },
                    quality_gate: Vec::new(),
                    committed_snapshot_id: None,
                    lineage: None,
                });
                continue;
            }

            // Resolve concrete snapshot IDs for any upstream waves that just committed.
            let mut resolved_sql = wave.sql.clone();
            let mut resolved_algebraic_sql = wave.algebraic_publish_sql.clone();
            let mut watermarks = BTreeMap::new();
            for src in &wave.pinned_sources {
                let concrete_id = if let Some(&new_id) = committed_snaps.get(&src.table) {
                    let placeholder = format!("${{snap:{}}}", src.table);
                    let id_str = new_id.to_string();
                    resolved_sql = resolved_sql.replace(&placeholder, &id_str);
                    if let Some(ref mut alg) = resolved_algebraic_sql {
                        *alg = alg.replace(&placeholder, &id_str);
                    }
                    new_id
                } else {
                    src.to_snapshot_id
                };
                watermarks.insert(src.table.clone(), concrete_id);
            }

            // Downstream waves must fingerprint the schema that actually landed this tick.
            let mut current;
            let wave = if !wave.depends_on_waves.is_empty()
                && let ExecutionPublishMode::DirectIceberg {
                    warehouse: Some(wh),
                    models,
                } = publish_mode
                && let Some(model) = models.iter().find(|m| m.name == wave.table)
            {
                let mut sources = BTreeMap::new();
                current = wave.clone();
                for src in &wave.pinned_sources {
                    if let Some(mut meta) = wh.load_table_metadata(&src.table)? {
                        let pinned = watermarks[&src.table];
                        let state = pinned_source_state(&mut meta, pinned);
                        if let Some(uuid) = state.table_uuid.as_ref() {
                            current
                                .upstream_table_uuids
                                .insert(src.table.clone(), uuid.clone());
                        }
                        sources.insert(src.table.clone(), state);
                    }
                }
                let updated_hash = effective_query_hash(model, &sources)?;
                if updated_hash != current.query_hash
                    && matches!(
                        current.mode.mode,
                        CascadeMode::IncrementalDelta | CascadeMode::IncrementalSnapshotDiff
                    )
                {
                    if model.refresh_mode == RefreshMode::Incremental {
                        bail!(FlockError::new(format!(
                            "cannot execute REFRESH_MODE = INCREMENTAL for `{}`: upstream schema evolved in the same wave; run `gooseflow recompute` or switch to REFRESH_MODE = AUTO/FULL",
                            model.name
                        )));
                    }
                    current.mode = CascadeModeReason {
                        mode: CascadeMode::Full,
                        reason: "upstream schema changed in same wave; degrading to FULL".into(),
                    };
                    current.pure_append_publish = false;
                    current.algebraic_publish_sql = None;
                    let pending_empty = Vec::new();
                    let resolved_pinned: Vec<SnapshotRef> = current
                        .pinned_sources
                        .iter()
                        .map(|s| SnapshotRef {
                            to_snapshot_id: watermarks[&s.table],
                            ..s.clone()
                        })
                        .collect();
                    resolved_sql = rewrite_refresh_sql(
                        model,
                        CascadeMode::Full,
                        &resolved_pinned,
                        &pending_empty,
                        current.target_prev_snapshot_id,
                    );
                    resolved_algebraic_sql = None;
                }
                current.query_hash = updated_hash;
                &current
            } else {
                wave
            };
            // Scope the idempotency key to target prior snapshot AND per-source
            // delta endpoints so `A -> B -> A` model edits never replay an old job.
            let endpoints = wave
                .pinned_sources
                .iter()
                .map(|src| {
                    let to_id = watermarks
                        .get(&src.table)
                        .copied()
                        .unwrap_or(src.to_snapshot_id);
                    match src.from_snapshot_id {
                        Some(from_id) => format!("{}={from_id}->{to_id}", src.table),
                        None => format!("{}=init->{to_id}", src.table),
                    }
                })
                .collect::<Vec<_>>()
                .join(",");
            let digest = crate::sql_ast::fnv1a_hex64(&[
                &endpoints,
                &wave.query_hash,
                &format_root_cut(&wave.aligned_root_cut),
            ]);
            let idempotency_key = format!(
                "gf:{}:base={}:cut={digest}",
                wave.table,
                wave.target_prev_snapshot_id.unwrap_or(0)
            );

            let tenant_id = self.tenant_map.tenant_for(wave.priority).to_owned();
            let start = std::time::Instant::now();
            let mut run = LastRun {
                started_ms: crate::current_utc_ms(),
                mode: wave.mode.mode,
                wall_ms: 0,
                degraded_reason: (wave.mode.mode == CascadeMode::Full)
                    .then(|| wave.mode.reason.clone()),
                quality_gate: Vec::new(),
                error: None,
            };
            let elapsed = || u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);

            // Direct server-side Iceberg CTAS path for unchecked waves: avoids
            // routing all rows through Flock's row-capped `gf_candidate` input.
            if let ExecutionPublishMode::DirectIceberg { warehouse, models } = publish_mode
                && wave.checks.is_empty()
            {
                let mut effective_mode = wave.mode.mode;
                let mut partition_scoped_sql = None;
                if wave.partition_recompute_eligible
                    && let Some(wh) = warehouse
                    && let Some(model) = models
                        .iter()
                        .find(|m| m.name.eq_ignore_ascii_case(&wave.table))
                {
                    partition_scoped_sql =
                        try_build_partition_recompute_sql(wave, model, &watermarks, wh);
                    if partition_scoped_sql.is_some() {
                        effective_mode = CascadeMode::AffectedPartitions;
                        run.mode = CascadeMode::AffectedPartitions;
                        run.degraded_reason = None;
                    }
                }
                let direct_cols: Option<Vec<String>> = match effective_mode {
                    CascadeMode::Full | CascadeMode::AffectedPartitions => Some(Vec::new()),
                    CascadeMode::IncrementalDelta | CascadeMode::IncrementalSnapshotDiff => {
                        if let Some(wh) = warehouse {
                            let cols = wh.schema_column_names(&wave.table)?;
                            (!cols.is_empty() && wave.target_prev_snapshot_id.is_some())
                                .then_some(cols)
                        } else {
                            None
                        }
                    }
                    CascadeMode::NoOp => None,
                };

                if let Some(cols) = direct_cols {
                    let direct_idempotency_key = if effective_mode
                        == CascadeMode::AffectedPartitions
                        || wave.recompute_from.is_some()
                    {
                        let mode_tag = if effective_mode == CascadeMode::AffectedPartitions {
                            "partition_recompute"
                        } else {
                            "recompute"
                        };
                        let mode_digest = crate::sql_ast::fnv1a_hex64(&[
                            &endpoints,
                            &wave.query_hash,
                            &format_root_cut(&wave.aligned_root_cut),
                            mode_tag,
                        ]);
                        format!(
                            "gf:{}:base={}:cut={mode_digest}",
                            wave.table,
                            wave.target_prev_snapshot_id.unwrap_or(0)
                        )
                    } else {
                        idempotency_key.clone()
                    };
                    let direct_sql = if let Some(part_sql) = partition_scoped_sql {
                        part_sql
                    } else if let Some(alg_sql) = resolved_algebraic_sql {
                        alg_sql
                    } else {
                        build_direct_iceberg_publish_sql_with_mode(
                            &wave.table,
                            effective_mode,
                            &resolved_sql,
                            wave.target_prev_snapshot_id,
                            &cols,
                            wave.pure_append_publish,
                        )?
                    };
                    let publish_req = FlockJobRequest {
                        write_origin: crate::client::gooseflow_origin(),
                        sql: atomic_sql(
                            wave,
                            effective_mode,
                            direct_sql,
                            &IcebergLineageSummary::build(
                                &watermarks,
                                &wave.aligned_root_cut,
                                effective_mode,
                                "",
                                &direct_idempotency_key,
                                &wave.query_hash,
                            )
                            .with_upstream_table_uuids(&wave.upstream_table_uuids),
                        ),
                        tenant_id: Some(tenant_id),
                        idempotency_key: Some(direct_idempotency_key.clone()),
                        wait_ms: Some(5_000),
                        limits: crate::JobLimits {
                            timeout_ms: Some(300_000),
                            ..Default::default()
                        },
                        result_mode: None,
                        inputs: BTreeMap::new(),
                    };
                    let pub_job = match self.executor.submit_and_wait(&publish_req) {
                        Ok(job) if job.state == FlockJobState::Succeeded => Ok(job),
                        Ok(job) => Err(FlockError::new(format!(
                            "Flock publish job {} for `{}` ended in {:?}: {}",
                            job.job_id,
                            wave.table,
                            job.state,
                            job.error.as_deref().unwrap_or("unknown error")
                        ))
                        .into()),
                        Err(err) => Err(err),
                    };
                    let pub_job = match pub_job {
                        Ok(job) => job,
                        Err(e) => {
                            run.wall_ms = elapsed();
                            run.error = Some(e.to_string());
                            finish(WaveCommitContext {
                                wave,
                                run: &run,
                                candidate: None,
                                published: None,
                            })?;
                            return Err(e);
                        }
                    };
                    let lineage = IcebergLineageSummary::build(
                        &watermarks,
                        &wave.aligned_root_cut,
                        effective_mode,
                        &pub_job.job_id,
                        &direct_idempotency_key,
                        &wave.query_hash,
                    )
                    .with_upstream_table_uuids(&wave.upstream_table_uuids);
                    let snap_id = match self
                        .finalize_iceberg_publish_commit(wave, &pub_job, &lineage, warehouse, None)
                    {
                        Ok(id) => id,
                        Err(e) => {
                            run.wall_ms = elapsed();
                            run.error = Some(e.to_string());
                            finish(WaveCommitContext {
                                wave,
                                run: &run,
                                candidate: None,
                                published: None,
                            })?;
                            return Err(e);
                        }
                    };
                    run.wall_ms = elapsed();
                    if let Some(wh) = warehouse
                        && (wave.recompute_from.is_some()
                            || matches!(
                                effective_mode,
                                CascadeMode::Full | CascadeMode::AffectedPartitions
                            ))
                    {
                        let fulfilled = wave
                            .recompute_from
                            .or(Some(wave.target_prev_snapshot_id.unwrap_or(0)));
                        wh.clear_recompute(&wave.table, fulfilled)?;
                    }
                    let snapshot = finish(WaveCommitContext {
                        wave,
                        run: &run,
                        candidate: None,
                        published: Some((snap_id, &lineage)),
                    })?;
                    if let Some(id) = snapshot {
                        committed_snaps.insert(wave.table.clone(), id);
                    }
                    executed.push(ExecutedWave {
                        table: wave.table.clone(),
                        mode: effective_mode,
                        job_id: Some(pub_job.job_id),
                        quality_gate: Vec::new(),
                        blocker: None,
                        committed_snapshot_id: snapshot,
                        lineage: Some(lineage),
                    });
                    continue;
                }
            }

            // Two-stage candidate path: used for quality-gated waves (pre-publish
            // audit over `gf_candidate`), `ExternalCommit` callers, and in-memory
            // mock incremental waves without local Iceberg schema metadata.
            let req = FlockJobRequest {
                write_origin: crate::client::gooseflow_origin(),
                sql: resolved_sql,
                tenant_id: Some(tenant_id),
                idempotency_key: Some(format!("{idempotency_key}:candidate")),
                wait_ms: Some(5_000),
                limits: crate::JobLimits {
                    timeout_ms: Some(300_000),
                    ..Default::default()
                },
                result_mode: None,
                inputs: BTreeMap::new(),
            };
            let record = match self.executor.submit_and_wait(&req) {
                Ok(job) if job.state == FlockJobState::Succeeded => Ok(job),
                Ok(job) => Err(FlockError::new(format!(
                    "Flock job {} for `{}` ended in {:?}: {}",
                    job.job_id,
                    wave.table,
                    job.state,
                    job.error.as_deref().unwrap_or("unknown error")
                ))
                .into()),
                Err(err) => Err(err),
            };
            let record = match record {
                Ok(job) => job,
                Err(e) => {
                    run.wall_ms = elapsed();
                    run.error = Some(e.to_string());
                    finish(WaveCommitContext {
                        wave,
                        run: &run,
                        candidate: None,
                        published: None,
                    })?;
                    return Err(e);
                }
            };
            run.quality_gate = self.audit(wave, &req, &record);
            run.wall_ms = elapsed();
            let blocked = run.quality_gate.iter().any(QualityGateReport::blocked);
            let lineage = (!blocked).then(|| {
                IcebergLineageSummary::build(
                    &watermarks,
                    &wave.aligned_root_cut,
                    wave.mode.mode,
                    &record.job_id,
                    &idempotency_key,
                    &wave.query_hash,
                )
                .with_upstream_table_uuids(&wave.upstream_table_uuids)
            });
            if blocked {
                run.error = Some("quality_blocked".into());
            }

            let snapshot = match publish_mode {
                ExecutionPublishMode::ExternalCommit => finish(WaveCommitContext {
                    wave,
                    run: &run,
                    candidate: lineage
                        .as_ref()
                        .map(|summary| (&record, summary, idempotency_key.as_str())),
                    published: None,
                })?,
                ExecutionPublishMode::DirectIceberg { warehouse, .. } => {
                    if let Some(summary) = lineage.as_ref() {
                        match self.publish_wave_to_iceberg_checked(
                            wave,
                            &record,
                            summary,
                            &idempotency_key,
                            warehouse,
                            None,
                        ) {
                            Ok(snap_id) => {
                                if let Some(wh) = warehouse
                                    && (wave.recompute_from.is_some()
                                        || matches!(
                                            wave.mode.mode,
                                            CascadeMode::Full | CascadeMode::AffectedPartitions
                                        ))
                                {
                                    let fulfilled = wave
                                        .recompute_from
                                        .or(Some(wave.target_prev_snapshot_id.unwrap_or(0)));
                                    wh.clear_recompute(&wave.table, fulfilled)?;
                                }
                                finish(WaveCommitContext {
                                    wave,
                                    run: &run,
                                    candidate: None,
                                    published: Some((snap_id, summary)),
                                })?
                            }
                            Err((e, _)) => {
                                run.wall_ms = elapsed();
                                run.error = Some(e.to_string());
                                finish(WaveCommitContext {
                                    wave,
                                    run: &run,
                                    candidate: None,
                                    published: None,
                                })?;
                                return Err(e);
                            }
                        }
                    } else {
                        finish(WaveCommitContext {
                            wave,
                            run: &run,
                            candidate: None,
                            published: None,
                        })?
                    }
                }
            };

            if let Some(id) = snapshot {
                committed_snaps.insert(wave.table.clone(), id);
            }
            executed.push(ExecutedWave {
                table: wave.table.clone(),
                mode: wave.mode.mode,
                job_id: Some(record.job_id),
                quality_gate: run.quality_gate,
                blocker: run.error,
                committed_snapshot_id: snapshot,
                lineage,
            });
        }
        Ok(executed)
    }
}

// A concurrent append can advance the head after `AT (VERSION => ...)` was planned.
fn pinned_source_state(meta: &mut serde_json::Value, pinned: i64) -> TableCatalogState {
    if let Some(id) = meta["snapshots"]
        .as_array()
        .and_then(|snaps| snaps.iter().find(|snap| snap["snapshot-id"] == pinned))
        .and_then(|snap| snap["schema-id"].as_i64())
    {
        meta["current-schema-id"] = id.into();
    }
    crate::loader::catalog_state_from_iceberg_metadata(meta)
}

#[test]
fn pinned_schema_survives_concurrent_append() {
    let mut meta = serde_json::json!({"current-schema-id":2,"current-snapshot-id":102,
"snapshots":[{"snapshot-id":101,"schema-id":1},{"snapshot-id":102,"schema-id":2}],
"schemas":[{"schema-id":1,"fields":[{"id":1,"name":"x","type":"int","required":true}]},{"schema-id":2,"fields":[]}]});
    let pinned = pinned_source_state(&mut meta, 101);
    assert_eq!(pinned.schema_id, Some(1));
    assert_eq!(pinned.active_fields.len(), 1);
    assert!(pinned.active_fields[0].3);
}

fn try_build_partition_recompute_sql(
    wave: &CascadeWave,
    model: &FlowTableModel,
    watermarks: &BTreeMap<String, i64>,
    warehouse: &WarehouseStore,
) -> Option<String> {
    let prev_snap = wave.target_prev_snapshot_id?;
    if wave.pinned_sources.len() != 1 || wave.recompute_from.is_some() {
        return None;
    }
    let src = &wave.pinned_sources[0];
    let from_snap = src.from_snapshot_id?;
    let to_snap = watermarks
        .get(&src.table)
        .copied()
        .unwrap_or(src.to_snapshot_id);
    let s3 = warehouse.s3_cas_warehouse(&src.table, false).ok()??;
    let report = s3
        .diff_affected_partitions(
            &src.table,
            Some(from_snap),
            to_snap,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .ok()?;
    if report.schema_evolved {
        return None;
    }
    let PartitionScope::Affected {
        source_column,
        values,
        ..
    } = report.scope
    else {
        return None;
    };
    let (clean_sql, parsed) = crate::sql_ast::slice_select_query_sql(&model.query_sql).ok()?;
    let alignment = analyze_partition_alignment(&parsed, &src.table, &source_column)?;
    // If target metadata evolved out-of-band past `prev_snap`'s schema, degrade to Full so
    // CTAS cleanly resets the target schema instead of failing at SQL column bind time.
    if let Ok(Some(target_meta)) = warehouse.load_table_metadata(&wave.table) {
        let cur_schema_id = target_meta
            .get("current-schema-id")
            .and_then(serde_json::Value::as_i64);
        let prev_schema_id = target_meta
            .get("snapshots")
            .and_then(serde_json::Value::as_array)
            .and_then(|snaps| {
                snaps.iter().find(|s| {
                    s.get("snapshot-id").and_then(serde_json::Value::as_i64) == Some(prev_snap)
                })
            })
            .and_then(|s| s.get("schema-id").and_then(serde_json::Value::as_i64));
        if prev_schema_id.is_some() && cur_schema_id != prev_schema_id {
            return None;
        }
    }
    let target_cols = warehouse.schema_column_names(&wave.table).ok()?;
    if target_cols.is_empty() {
        return None;
    }
    build_partition_scoped_recompute_sql(
        &wave.table,
        prev_snap,
        &target_cols,
        &src.table,
        to_snap,
        clean_sql,
        &alignment,
        &values,
    )
    .ok()
}

fn atomic_sql(
    wave: &CascadeWave,
    _effective_mode: CascadeMode,
    sql: String,
    lineage: &IcebergLineageSummary,
) -> String {
    let mut options = vec![format!(
        "'expected_snapshot_id' = '{}'",
        wave.target_prev_snapshot_id
            .map_or_else(|| "null".to_owned(), |id| id.to_string())
    )];
    for key in [
        "upstream_watermarks",
        "root_cut",
        "query_hash",
        "refresh_mode",
    ] {
        let prop = format!("gooseflow.{key}");
        if let Some(value) = lineage.properties.get(&prop) {
            options.push(format!(
                "'summary.{prop}' = '{}'",
                value.replace('\'', "''")
            ));
        }
    }
    if sql.starts_with("INSERT INTO ") {
        let at = "INSERT INTO ".len() + quote_sql_relation(&wave.table).len();
        let (head, tail) = sql.split_at(at);
        return format!("{head} WITH ({}){tail}", options.join(", "));
    }
    options.push("'goose.managed_by' = 'gooseflow'".into());
    sql.replacen(
        " USING ICEBERG AS",
        &format!(" USING ICEBERG WITH ({}) AS", options.join(", ")),
        1,
    )
}

pub fn effective_query_hash(
    model: &FlowTableModel,
    catalog: &BTreeMap<String, TableCatalogState>,
) -> Result<String> {
    let mut digest = model.query_hash();
    for source in &model.sources {
        if let Some(state) = catalog_get_ci(catalog, &source.table)
            && !state.active_fields.is_empty()
        {
            let fields =
                crate::sql_ast::referenced_fields(&model.query_sql, source, &state.active_fields)?;
            digest = crate::sql_ast::fnv1a_hex64(&[&digest, &source.table, &format!("{fields:?}")]);
        }
    }
    Ok(digest)
}
