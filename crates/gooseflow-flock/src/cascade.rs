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

//! Cascading Dynamic Table-on-Dynamic Table (DT-on-DT) planning, diamond
//! `CONSISTENT_ROOT_CUT` wave coordination, upstream `FULL`-fallback isolation,
//! AST-driven bilinear Z-set `_weight` SQL rewriting, and real Apache Iceberg
//! publication over Flock (`goose serve`).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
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
use crate::loader::catalog_state_from_iceberg_metadata;
use crate::loader::commit_iceberg_lineage_summary;
use crate::loader::iceberg_schema_column_names;
use crate::loader::load_local_iceberg_metadata;
use crate::sql_ast::TableRewrite;
use crate::sql_ast::build_linear_aggregate_delta_sql;
use crate::sql_ast::effective_alias_in_query;
use crate::sql_ast::parse_select_query;
use crate::sql_ast::rewrite_query_spans;
use crate::sql_model::DynamicTableModel;
use crate::sql_model::FailurePolicy;
use crate::sql_model::PriorityTier;
use crate::sql_model::QualityCheck;
use crate::sql_model::QueryKind;
use crate::sql_model::TargetLagSpec;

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
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotSummaryEntry {
    pub snapshot_id: i64,
    #[serde(default)]
    pub parent_snapshot_id: Option<i64>,
    #[serde(default)]
    pub transition: UpstreamTransition,
    #[serde(default)]
    pub estimated_change_pct: u8,
}

/// Snapshot state of one table (base Iceberg table or Dynamic Table) read from
/// catalog metadata before planning a cascading refresh wave.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableCatalogState {
    #[serde(default)]
    pub current_snapshot_id: Option<i64>,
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
    /// Count of terminal `Failed`/`Cancelled` Flock jobs for the pending cut,
    /// bumped so retries receive a fresh idempotency key instead of replaying a
    /// cached cancelled/failed server job record.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub failed_attempts: u64,
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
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
    /// Full recomputation pinned to exact upstream snapshots.
    Full,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CascadeModeReason {
    pub mode: CascadeMode,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotRef {
    pub table: String,
    pub from_snapshot_id: Option<i64>,
    pub to_snapshot_id: i64,
    pub transition: UpstreamTransition,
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
    #[serde(default)]
    pub recompute_from: Option<i64>,
    /// Deterministic fingerprint of this model's SQL + quality checks.
    #[serde(default)]
    pub query_hash: String,
    /// `true` when this `NoOp` wave skipped pure physical compaction snapshots
    /// and should advance `upstream_watermarks` / `root_cut` without compute.
    #[serde(default)]
    pub watermark_advance_only: bool,
    /// Prior committed snapshot ID of this target DT (needed for incremental merge).
    #[serde(default)]
    pub target_prev_snapshot_id: Option<i64>,
    /// Retry attempt nonce incremented after terminal `Failed`/`Cancelled` jobs.
    #[serde(default)]
    pub failed_attempts: u64,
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
) -> (UpstreamTransition, u8) {
    if from_watermark == Some(to_snap) {
        return (UpstreamTransition::CompactionOnly, 0);
    }
    let Some(wm) = from_watermark else {
        return (src_state.last_transition, src_state.estimated_change_pct);
    };
    if src_state.snapshot_history.is_empty() {
        return (src_state.last_transition, src_state.estimated_change_pct);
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
        return (UpstreamTransition::FullReplacement, 100);
    };
    if end <= start {
        // Rollback or non-forward move: never skip!
        return (UpstreamTransition::FullReplacement, 100);
    }

    let unconsumed = &src_state.snapshot_history[start + 1..=end];
    if unconsumed
        .iter()
        .all(|s| s.transition == UpstreamTransition::CompactionOnly)
    {
        return (UpstreamTransition::CompactionOnly, 0);
    }

    let mut has_full = false;
    let mut max_pct = 0u8;
    for s in unconsumed {
        if s.transition == UpstreamTransition::FullReplacement {
            has_full = true;
        }
        if s.transition != UpstreamTransition::CompactionOnly {
            max_pct = max_pct.max(s.estimated_change_pct);
        }
    }
    if has_full {
        (UpstreamTransition::FullReplacement, max_pct)
    } else {
        (UpstreamTransition::IncrementalDelta, max_pct)
    }
}

/// Build a validated cascading refresh plan across a DT-on-DT DAG.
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
pub fn build_cascade_plan(
    base_tables: &[&str],
    models: &[DynamicTableModel],
    catalog: &BTreeMap<String, TableCatalogState>,
) -> Result<CascadePlan> {
    let base_set: BTreeSet<String> = base_tables.iter().map(|s| (*s).to_owned()).collect();
    let mut by_name: BTreeMap<String, &DynamicTableModel> = BTreeMap::new();
    let mut seen_lower: BTreeSet<String> = BTreeSet::new();
    for m in models {
        ensure!(
            !base_set.contains(&m.name),
            FlockError::new(format!(
                "dynamic table `{}` collides with base table name",
                m.name
            ))
        );
        ensure!(
            seen_lower.insert(m.name.to_ascii_lowercase()),
            FlockError::new(format!("duplicate dynamic table `{}`", m.name))
        );
        ensure!(
            m.refresh_mode != RefreshMode::Incremental || m.capability.incremental_supported,
            FlockError::new(format!(
                "dynamic table `{}` specifies REFRESH_MODE = INCREMENTAL, but query cannot run incrementally: {}",
                m.name,
                m.capability
                    .fallback_reason
                    .as_deref()
                    .unwrap_or("query operators require FULL refresh")
            ))
        );
        by_name.insert(m.name.clone(), m);
    }

    // 1. Validate edges and compute Kahn topological order.
    let mut incoming: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut outgoing: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for m in models {
        let parents = incoming.entry(m.name.clone()).or_default();
        for src in m.source_names() {
            if by_name.contains_key(&src) {
                parents.insert(src.clone());
                outgoing.entry(src).or_default().insert(m.name.clone());
            } else if !base_set.contains(&src) {
                bail!(FlockError::new(format!(
                    "dynamic table `{}` references unknown source `{src}`",
                    m.name
                )));
            }
        }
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
        FlockError::new("cycle detected in cascading dynamic table DAG")
    );

    // 2. Compute transitive base roots & diamond shared-root detection (forward pass).
    let mut roots_of: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut shared_roots_of: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for name in &topo {
        let m = by_name[name];
        let mut union_roots = BTreeSet::new();
        let mut seen_counts: BTreeMap<String, usize> = BTreeMap::new();
        for src in m.source_names() {
            let branch_roots: BTreeSet<String> = if base_set.contains(&src) {
                BTreeSet::from([src.clone()])
            } else {
                roots_of.get(&src).cloned().unwrap_or_default()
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

        let (lag, inherited) = match m.target_lag {
            TargetLagSpec::Duration(d) => match child_min_lag {
                Some(cd) if cd < d => (cd, true),
                _ => (d, false),
            },
            TargetLagSpec::Downstream => match child_min_lag {
                Some(cd) => (cd, true),
                None => bail!(FlockError::new(format!(
                    "leaf dynamic table `{name}` specifies TARGET_LAG = DOWNSTREAM without any downstream consumer"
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
        if let Some(snap) = catalog.get(base).and_then(|s| s.current_snapshot_id) {
            locked_root_cut.insert(base.clone(), snap);
        }
    }

    // 5. Determine which DTs need a refresh wave and their exact refresh mode + SQL.
    let mut blockers = BTreeMap::<String, String>::new();
    let mut planned_modes: BTreeMap<String, CascadeMode> = BTreeMap::new();
    let mut waves = Vec::new();
    for name in &topo {
        let m = by_name[name];
        let model_hash = m.query_hash();
        let self_state = catalog.get(name).cloned().unwrap_or_default();
        let aligned_root_cut: BTreeMap<String, i64> = roots_of[name]
            .iter()
            .filter_map(|r| locked_root_cut.get(r).map(|&id| (r.clone(), id)))
            .collect();

        let mut pinned_sources = Vec::new();
        let mut depends_on_waves = Vec::new();
        let mut blocker = if self_state.paused {
            Some("paused".to_owned())
        } else if m.sources.iter().any(|s| {
            matches!(
                blockers.get(&s.table).map(String::as_str),
                Some("paused" | "upstream_paused")
            )
        }) {
            Some("upstream_paused".to_owned())
        } else if m.sources.iter().any(|s| blockers.contains_key(&s.table)) {
            Some("missing_source".to_owned())
        } else {
            None
        };

        let query_changed = self_state.current_snapshot_id.is_some()
            && self_state
                .query_hash
                .as_deref()
                .is_some_and(|recorded| recorded != model_hash);
        let mut any_changed = self_state.current_snapshot_id.is_none() || query_changed;
        let mut any_upstream_advanced = false;
        let mut all_compaction_only = !query_changed;
        let mut upstream_full_replacement = false;
        let mut max_upstream_change_pct = 0u8;

        for src in m.source_names() {
            let src_state = catalog.get(&src).cloned().unwrap_or_default();
            let prev_wm = self_state.upstream_watermarks.get(&src).copied();
            if let Some(&parent_mode) = planned_modes.get(&src) {
                depends_on_waves.push(src.clone());
                any_changed = true;
                any_upstream_advanced = true;
                all_compaction_only = false;
                let placeholder_to = src_state.current_snapshot_id.unwrap_or(0);
                let transition = if parent_mode == CascadeMode::Full {
                    upstream_full_replacement = true;
                    max_upstream_change_pct = 100;
                    UpstreamTransition::FullReplacement
                } else {
                    UpstreamTransition::IncrementalDelta
                };
                pinned_sources.push(SnapshotRef {
                    table: src,
                    from_snapshot_id: prev_wm,
                    to_snapshot_id: placeholder_to,
                    transition,
                });
            } else if let Some(to_snap) = src_state.current_snapshot_id {
                let (interval_transition, interval_pct) =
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
                    }
                }
                pinned_sources.push(SnapshotRef {
                    table: src,
                    from_snapshot_id: prev_wm,
                    to_snapshot_id: to_snap,
                    transition: interval_transition,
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
                checks: m.checks.clone(),
                recompute_from: None,
                query_hash: model_hash,
                watermark_advance_only: false,
                target_prev_snapshot_id: self_state.current_snapshot_id,
                failed_attempts: self_state.failed_attempts,
            });
            continue;
        }

        let mut mode_reason = choose_cascade_mode(
            m,
            self_state.current_snapshot_id.is_some(),
            any_changed,
            query_changed,
            all_compaction_only,
            upstream_full_replacement,
            max_upstream_change_pct,
        );

        let watermark_advance_only = mode_reason.mode == CascadeMode::NoOp
            && any_upstream_advanced
            && all_compaction_only
            && self_state.current_snapshot_id.is_some()
            && !self_state.force_full_recompute
            && !query_changed;

        if self_state.force_full_recompute {
            mode_reason = CascadeModeReason {
                mode: CascadeMode::Full,
                reason: "operator requested recompute".into(),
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

        let sql = rewrite_refresh_sql(
            m,
            mode_reason.mode,
            &pinned_sources,
            &depends_on_waves,
            self_state.current_snapshot_id,
        );

        if mode_reason.mode != CascadeMode::NoOp {
            planned_modes.insert(name.clone(), mode_reason.mode);
        }
        waves.push(CascadeWave {
            wave_index: waves.len(),
            table: name.clone(),
            priority: eff_prio[name],
            mode: mode_reason,
            checks: m.checks.clone(),
            blocker: None,
            recompute_from: self_state
                .current_snapshot_id
                .filter(|_| self_state.force_full_recompute),
            pinned_sources,
            depends_on_waves,
            aligned_root_cut,
            sql,
            query_hash: model_hash,
            watermark_advance_only,
            target_prev_snapshot_id: self_state.current_snapshot_id,
            failed_attempts: self_state.failed_attempts,
        });
    }

    Ok(CascadePlan {
        topological_order: topo,
        policies,
        locked_root_cut,
        waves,
    })
}

fn choose_cascade_mode(
    m: &DynamicTableModel,
    has_existing_target: bool,
    any_changed: bool,
    query_changed: bool,
    all_compaction_only: bool,
    upstream_full_replacement: bool,
    max_upstream_change_pct: u8,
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
    CascadeModeReason {
        mode: CascadeMode::IncrementalDelta,
        reason: "algebraic query with two-snapshot signed Z-set diff IVM".into(),
    }
}

/// Rewrite a Dynamic Table's SQL into executable GooseDB / Flock SQL pinned to
/// exact upstream snapshot IDs (`VERSION AS OF <snap_id>`) and `_weight ∈ {+1, -1}`
/// signed two-snapshot diff CTEs for incremental execution.
pub fn rewrite_refresh_sql(
    model: &DynamicTableModel,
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

    if mode == CascadeMode::Full {
        let mut rewrites = BTreeMap::new();
        for src in pinned_sources {
            let tok = snap_token(src);
            rewrites.insert(
                src.table.clone(),
                TableRewrite {
                    replacement: format!("{} VERSION AS OF {tok}", src.table),
                    preserve_alias: false,
                },
            );
        }
        let rewritten = match &parsed {
            Ok(query) => rewrite_query_spans(&model.query_sql, query, &rewrites, None),
            Err(_) => model.query_sql.clone(),
        };
        return format!("-- GOOSEFLOW FULL REFRESH ({})\n{rewritten}", model.name);
    }

    // Build real executable GooseDB two-snapshot Z-set delta CTEs (`_weight ∈ {+1, -1}`).
    let mut ctes = Vec::new();
    for (idx, src) in pinned_sources.iter().enumerate() {
        let to_tok = snap_token(src);
        let is_pending = pending.contains(src.table.as_str());
        let cte_name = format!("__gf_delta_{idx}");
        let cte_sql = match src.from_snapshot_id {
            Some(from_id) if !is_pending && from_id == src.to_snapshot_id => {
                format!(
                    "{cte_name} AS (\n  SELECT *, CAST(1 AS BIGINT) AS _weight FROM {} VERSION AS OF {to_tok} WHERE FALSE\n)",
                    src.table
                )
            }
            Some(from_id) => {
                format!(
                    "{cte_name} AS (\n  SELECT *, CAST(1 AS BIGINT) AS _weight FROM {} VERSION AS OF {to_tok}\n  UNION ALL\n  SELECT *, CAST(-1 AS BIGINT) AS _weight FROM {} VERSION AS OF {from_id}\n)",
                    src.table, src.table
                )
            }
            None => {
                format!(
                    "{cte_name} AS (\n  SELECT *, CAST(1 AS BIGINT) AS _weight FROM {} VERSION AS OF {to_tok}\n)",
                    src.table
                )
            }
        };
        ctes.push(cte_sql);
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
            // When B has no prior snapshot (`from_snapshot_id == None`), B_old = ∅,
            // so `branch1` is omitted to avoid double-counting `A_new ⋈ B_new`.
            let a = &pinned_sources[0];
            let b = &pinned_sources[1];
            let a_to = snap_token(a);
            let b_alias = effective_alias_in_query(&query, &b.table);
            let mut b2_rewrites = BTreeMap::new();
            b2_rewrites.insert(
                a.table.clone(),
                TableRewrite {
                    replacement: format!("{} VERSION AS OF {a_to}", a.table),
                    preserve_alias: false,
                },
            );
            b2_rewrites.insert(
                b.table.clone(),
                TableRewrite {
                    replacement: "__gf_delta_1".to_owned(),
                    preserve_alias: true,
                },
            );
            let branch2 = rewrite_query_spans(
                &model.query_sql,
                &query,
                &b2_rewrites,
                Some(Some(b_alias.as_str())),
            );

            if let Some(b_from_id) = b.from_snapshot_id {
                let b_from = b_from_id.to_string();
                let a_alias = effective_alias_in_query(&query, &a.table);
                let mut b1_rewrites = BTreeMap::new();
                b1_rewrites.insert(
                    a.table.clone(),
                    TableRewrite {
                        replacement: "__gf_delta_0".to_owned(),
                        preserve_alias: true,
                    },
                );
                b1_rewrites.insert(
                    b.table.clone(),
                    TableRewrite {
                        replacement: format!("{} VERSION AS OF {b_from}", b.table),
                        preserve_alias: false,
                    },
                );
                let branch1 = rewrite_query_spans(
                    &model.query_sql,
                    &query,
                    &b1_rewrites,
                    Some(Some(a_alias.as_str())),
                );
                format!(
                    "-- GOOSEFLOW INCREMENTAL BILINEAR JOIN ({})\nWITH {}\nSELECT * FROM ({branch1}) AS __b1\nUNION ALL\nSELECT * FROM ({branch2}) AS __b2",
                    model.name,
                    ctes.join(",\n")
                )
            } else {
                format!(
                    "-- GOOSEFLOW INCREMENTAL BILINEAR JOIN INITIAL ({})\nWITH {}\n{branch2}",
                    model.name, ctes[1]
                )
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
            ) {
                agg_sql
            } else {
                // Safe fallback if AST shape unexpected
                let mut rewrites = BTreeMap::new();
                rewrites.insert(
                    src.table.clone(),
                    TableRewrite {
                        replacement: format!("{} VERSION AS OF {to_tok}", src.table),
                        preserve_alias: false,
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

fn quote_sql_ident(ident: &str) -> String {
    if !ident.is_empty()
        && ident
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !ident.as_bytes()[0].is_ascii_digit()
    {
        ident.to_owned()
    } else {
        format!("\"{}\"", ident.replace('"', "\"\""))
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
    match mode {
        CascadeMode::Full => Ok(format!(
            "CREATE OR REPLACE TABLE {table} USING ICEBERG AS SELECT * FROM gf_candidate"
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
            Ok(format!(
                "CREATE OR REPLACE TABLE {table} USING ICEBERG AS\n\
                 WITH __gf_pos AS (\n  \
                   SELECT {cols} FROM {table} VERSION AS OF {prev_snap}\n  \
                   UNION ALL\n  \
                   SELECT {cols} FROM gf_candidate WHERE _weight > 0\n\
                 ),\n\
                 __gf_neg AS (\n  \
                   SELECT {cols} FROM gf_candidate WHERE _weight < 0\n\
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

/// Outcome metadata handed to the per-wave observer/commit callback.
pub(crate) struct WaveCommitContext<'a> {
    pub wave: &'a CascadeWave,
    pub run: &'a LastRun,
    pub terminal_job_failure: bool,
    pub candidate: Option<(&'a FlockJobRecord, &'a IcebergLineageSummary, &'a str)>,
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
        self.execute_observed(plan, |ctx| {
            ctx.candidate
                .map(|(job, lineage, _)| commit_snapshot(&ctx.wave.table, job, lineage))
                .transpose()
        })
    }

    /// Materializes a verified `gf_candidate` job output into a real Apache
    /// Iceberg table on Flock (`CREATE OR REPLACE TABLE ... USING ICEBERG`),
    /// reads the real committed Iceberg snapshot ID (never synthetic `max+1`),
    /// and atomically writes GooseFlow lineage properties into the local
    /// Iceberg table's `snapshot.summary` when `local_table_dir` or
    /// `sink_summary.target_path` is accessible on disk.
    pub fn publish_wave_to_iceberg(
        &self,
        wave: &CascadeWave,
        candidate: &FlockJobRecord,
        lineage: &IcebergLineageSummary,
        base_idempotency_key: &str,
        local_table_dir: Option<&Path>,
    ) -> Result<i64> {
        let mut data_cols: Vec<String> = candidate
            .columns
            .iter()
            .map(|c| c.name.clone())
            .filter(|n| !n.eq_ignore_ascii_case("_weight"))
            .collect();
        if data_cols.is_empty()
            && matches!(
                wave.mode.mode,
                CascadeMode::IncrementalDelta | CascadeMode::IncrementalSnapshotDiff
            )
            && let Some(dir) = local_table_dir
        {
            data_cols = iceberg_schema_column_names(dir)?;
        }

        let publish_sql = build_iceberg_publish_sql(
            &wave.table,
            wave.mode.mode,
            wave.target_prev_snapshot_id,
            &data_cols,
        )?;
        let tenant_id = self.tenant_map.tenant_for(wave.priority).to_owned();
        let publish_req = FlockJobRequest {
            sql: publish_sql,
            tenant_id: Some(tenant_id),
            idempotency_key: Some(format!("{base_idempotency_key}:publish")),
            workspace: self.workspace_dsl.clone(),
            wait_ms: Some(5_000),
            timeout_ms: Some(300_000),
            memory_limit: None,
            max_scan_bytes: None,
            result_mode: None,
            inputs: BTreeMap::from([("gf_candidate".to_owned(), candidate.job_id.clone())]),
        };
        let pub_job = self.executor.submit_and_wait(&publish_req)?;
        ensure!(
            pub_job.state == FlockJobState::Succeeded,
            FlockError::new(format!(
                "Flock publish job {} for `{}` ended in {:?}: {}",
                pub_job.job_id,
                wave.table,
                pub_job.state,
                pub_job.error.as_deref().unwrap_or("unknown error")
            ))
        );

        let sink_path: Option<PathBuf> = pub_job
            .sink_summary
            .as_ref()
            .and_then(|s| s.target_path.as_deref())
            .filter(|p| !p.is_empty())
            .map(PathBuf::from);
        let resolved_dir: Option<&Path> = sink_path
            .as_deref()
            .filter(|p| p.exists())
            .or_else(|| local_table_dir.filter(|p| p.exists()));

        let snap_id = pub_job
            .sink_summary
            .as_ref()
            .and_then(|s| s.snapshot_id)
            .filter(|&id| id > 0)
            .or_else(|| {
                resolved_dir
                    .and_then(|dir| load_local_iceberg_metadata(dir).ok().flatten())
                    .and_then(|meta| catalog_state_from_iceberg_metadata(&meta).current_snapshot_id)
            })
            .ok_or_raise(|| {
                FlockError::new(format!(
                    "Flock publish job {} for `{}` succeeded without committing a real Iceberg snapshot ID",
                    pub_job.job_id, wave.table
                ))
            })?;

        if let Some(dir) = resolved_dir {
            commit_iceberg_lineage_summary(dir, snap_id, lineage)?;
        }

        Ok(snap_id)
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

    pub(crate) fn execute_observed<F>(
        &self,
        plan: &CascadePlan,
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
            let mut watermarks = BTreeMap::new();
            for src in &wave.pinned_sources {
                let concrete_id = if let Some(&new_id) = committed_snaps.get(&src.table) {
                    resolved_sql = resolved_sql
                        .replace(&format!("${{snap:{}}}", src.table), &new_id.to_string());
                    new_id
                } else {
                    src.to_snapshot_id
                };
                watermarks.insert(src.table.clone(), concrete_id);
            }

            let mut idempotency_key = format!(
                "gf:{}:{}:{}:{}",
                wave.table,
                wave.query_hash,
                format_root_cut(&watermarks),
                format_root_cut(&wave.aligned_root_cut)
            );
            if let Some(prev) = wave.recompute_from {
                idempotency_key.push_str(&format!(":recompute:{prev}"));
            }
            if wave.failed_attempts > 0 {
                idempotency_key.push_str(&format!(":attempt:{}", wave.failed_attempts));
            }

            let tenant_id = self.tenant_map.tenant_for(wave.priority).to_owned();
            // Always use server-materialized results (`result_mode: None`) so Flock
            // never times out waiting for an unattached `stream_arrow` consumer and
            // both quality audits and Iceberg publication can bind `gf_candidate`.
            let req = FlockJobRequest {
                sql: resolved_sql,
                tenant_id: Some(tenant_id),
                idempotency_key: Some(idempotency_key.clone()),
                workspace: self.workspace_dsl.clone(),
                wait_ms: Some(5_000),
                timeout_ms: Some(300_000),
                memory_limit: None,
                max_scan_bytes: None,
                result_mode: None,
                inputs: BTreeMap::new(),
            };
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
            let mut terminal_job_failure = false;
            let record = match self.executor.submit_and_wait(&req) {
                Ok(job) if job.state == FlockJobState::Succeeded => Ok(job),
                Ok(job) => {
                    terminal_job_failure = true;
                    Err(FlockError::new(format!(
                        "Flock job {} for `{}` ended in {:?}: {}",
                        job.job_id,
                        wave.table,
                        job.state,
                        job.error.as_deref().unwrap_or("unknown error")
                    ))
                    .into())
                }
                Err(err) => Err(err),
            };
            let elapsed = || u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
            let record = match record {
                Ok(job) => job,
                Err(e) => {
                    run.wall_ms = elapsed();
                    run.error = Some(e.to_string());
                    finish(WaveCommitContext {
                        wave,
                        run: &run,
                        terminal_job_failure,
                        candidate: None,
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
            });
            if blocked {
                run.error = Some("quality_blocked".into());
            }
            let snapshot = finish(WaveCommitContext {
                wave,
                run: &run,
                terminal_job_failure: false,
                candidate: lineage
                    .as_ref()
                    .map(|summary| (&record, summary, idempotency_key.as_str())),
            })?;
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
