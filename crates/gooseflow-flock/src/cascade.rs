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
//! and bilinear Z-set `_weight` SQL rewriting for Flock execution.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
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
use crate::error::Result;
use crate::error::bail;
use crate::error::ensure;
use crate::sql_model::DynamicTableModel;
use crate::sql_model::FailurePolicy;
use crate::sql_model::PriorityTier;
use crate::sql_model::QualityCheck;
use crate::sql_model::QueryKind;
use crate::sql_model::TargetLagSpec;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QualityGateReport {
    pub table: String,
    pub assertion: String,
    pub level: FailurePolicy,
    /// None means that the audit itself failed.
    pub violations: Option<usize>,
    pub reason: Option<String>,
}

impl QualityGateReport {
    pub fn blocked(&self) -> bool {
        self.level == FailurePolicy::Block && self.violations != Some(0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastRun {
    pub started_ms: i64,
    pub wall_ms: u64,
    pub mode: CascadeMode,
    pub degraded_reason: Option<String>,
    pub quality_gate: Vec<QualityGateReport>,
    pub error: Option<String>,
}

/// Snapshot state of one table (base Iceberg table or Dynamic Table) read from
/// catalog metadata before planning a cascading refresh wave.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableCatalogState {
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
    /// Standard incremental IVM using upstream delta files (`_weight ∈ {+1, -1}`).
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
    /// Upstream snapshots pinned for this refresh. For intermediate DTs that
    /// refresh in an earlier wave of the same `CascadePlan`, `to_snapshot_id`
    /// is `None` until that earlier wave commits (represented via `pending_upstream`).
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

/// Build a validated cascading refresh plan across a DT-on-DT DAG.
///
/// Guarantees:
/// 1. Cycle-free deterministic topological order (Kahn + lexicographic tie-break).
/// 2. `DOWNSTREAM` lag and priority inheritance from the tightest downstream sink.
/// 3. Shared-root diamond detection and single locked `CONSISTENT_ROOT_CUT` across all branches
///    feeding a diamond sink.
/// 4. Graceful handling of upstream `FULL` replacements (choosing two-snapshot diff IVM when cheap
///    and algebraic, or degrading cleanly with plain reasons).
pub fn build_cascade_plan(
    base_tables: &[&str],
    models: &[DynamicTableModel],
    catalog: &BTreeMap<String, TableCatalogState>,
) -> Result<CascadePlan> {
    let base_set: BTreeSet<String> = base_tables.iter().map(|s| (*s).to_owned()).collect();
    let mut by_name: BTreeMap<String, &DynamicTableModel> = BTreeMap::new();
    for m in models {
        ensure!(
            !base_set.contains(&m.name),
            FlockError::new(format!(
                "dynamic table `{}` collides with base table name",
                m.name
            ))
        );
        ensure!(
            by_name.insert(m.name.clone(), m).is_none(),
            FlockError::new(format!("duplicate dynamic table `{}`", m.name))
        );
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
    let mut planned_set: BTreeSet<String> = BTreeSet::new();
    let mut waves = Vec::new();
    for name in &topo {
        let m = by_name[name];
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
        let mut any_changed = self_state.current_snapshot_id.is_none();
        let mut all_compaction_only = true;
        let mut upstream_full_replacement = false;
        let mut max_upstream_change_pct = 0u8;

        for src in m.source_names() {
            let src_state = catalog.get(&src).cloned().unwrap_or_default();
            let prev_wm = self_state.upstream_watermarks.get(&src).copied();
            if planned_set.contains(&src) {
                depends_on_waves.push(src.clone());
                any_changed = true;
                all_compaction_only = false;
                // Intermediate wave will advance this upstream DT before we run.
                let placeholder_to = src_state.current_snapshot_id.unwrap_or(0);
                pinned_sources.push(SnapshotRef {
                    table: src,
                    from_snapshot_id: prev_wm,
                    to_snapshot_id: placeholder_to,
                    transition: UpstreamTransition::IncrementalDelta,
                });
            } else if let Some(to_snap) = src_state.current_snapshot_id {
                if prev_wm != Some(to_snap) {
                    any_changed = true;
                    if src_state.last_transition != UpstreamTransition::CompactionOnly {
                        all_compaction_only = false;
                    }
                    if src_state.last_transition == UpstreamTransition::FullReplacement {
                        upstream_full_replacement = true;
                        max_upstream_change_pct =
                            max_upstream_change_pct.max(src_state.estimated_change_pct);
                    }
                }
                pinned_sources.push(SnapshotRef {
                    table: src,
                    from_snapshot_id: prev_wm,
                    to_snapshot_id: to_snap,
                    transition: src_state.last_transition,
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
            });
            continue;
        }

        // Also check diamond root-cut alignment: if our recorded root_cut already
        // equals `aligned_root_cut` and no upstream changed, skip!
        let mut mode_reason = choose_cascade_mode(
            m,
            self_state.current_snapshot_id.is_some(),
            any_changed,
            all_compaction_only,
            upstream_full_replacement,
            max_upstream_change_pct,
        );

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
            planned_set.insert(name.clone());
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
        reason: "algebraic query with incremental upstream delta files".into(),
    }
}

/// Rewrite a Dynamic Table's SQL into executable Flock SQL pinned to exact
/// upstream snapshot IDs (`VERSION AS OF <snap_id>`) and `_weight ∈ {+1, -1}`
/// delta CTEs for incremental execution.
pub fn rewrite_refresh_sql(
    model: &DynamicTableModel,
    mode: CascadeMode,
    pinned_sources: &[SnapshotRef],
    pending_upstream: &[String],
    target_prev_snap: Option<i64>,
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

    if mode == CascadeMode::Full {
        let mut rewritten = model.query_sql.clone();
        for src in pinned_sources {
            let tok = snap_token(src);
            rewritten = pin_table_version(&rewritten, &src.table, &tok);
        }
        return format!("-- GOOSEFLOW FULL REFRESH ({})\n{rewritten}", model.name);
    }

    // Build delta CTEs for each source carrying `_weight` (+1 / -1).
    let mut ctes = Vec::new();
    for (idx, src) in pinned_sources.iter().enumerate() {
        let to_tok = snap_token(src);
        let cte_name = format!("__gf_delta_{idx}");
        let from_snap = src.from_snapshot_id;
        let cte_sql = match (mode, src.transition, from_snap) {
            (CascadeMode::IncrementalSnapshotDiff, _, Some(from_id))
            | (_, UpstreamTransition::FullReplacement, Some(from_id)) => {
                format!(
                    "{cte_name} AS (\n  SELECT *, CAST(1 AS BIGINT) AS _weight FROM {} VERSION AS OF {to_tok}\n  UNION ALL\n  SELECT *, CAST(-1 AS BIGINT) AS _weight FROM {} VERSION AS OF {from_id}\n)",
                    src.table, src.table
                )
            }
            (_, _, Some(from_id)) => {
                format!(
                    "{cte_name} AS (\n  SELECT * FROM iceberg_delta('{}', {from_id}, {to_tok})\n)",
                    src.table
                )
            }
            (_, _, None) => {
                format!(
                    "{cte_name} AS (\n  SELECT *, CAST(1 AS BIGINT) AS _weight FROM {} VERSION AS OF {to_tok}\n)",
                    src.table
                )
            }
        };
        ctes.push(cte_sql);
    }

    match model.capability.kind {
        QueryKind::EquiJoin if pinned_sources.len() == 2 => {
            // Exact bilinear Z-set join rule:
            // Δ(A ⋈ B) = (ΔA ⋈ B@from_B) ∪ (A@to_A ⋈ ΔB)
            // When B has no prior snapshot (`from_snapshot_id == None`), B_old = ∅,
            // so `branch1` is empty and must be omitted to avoid double-counting
            // `A_new ⋈ B_new` on initial refresh.
            let a = &pinned_sources[0];
            let b = &pinned_sources[1];
            let a_to = snap_token(a);
            let b_alias = effective_table_alias(&model.query_sql, &b.table);
            let branch2 = project_weight_in_selects(
                &pin_table_version(
                    &replace_table_ref(&model.query_sql, &b.table, "__gf_delta_1", true),
                    &a.table,
                    &a_to,
                ),
                Some(&b_alias),
            );
            if let Some(b_from_id) = b.from_snapshot_id {
                let b_from = b_from_id.to_string();
                let a_alias = effective_table_alias(&model.query_sql, &a.table);
                let branch1 = project_weight_in_selects(
                    &pin_table_version(
                        &replace_table_ref(&model.query_sql, &a.table, "__gf_delta_0", true),
                        &b.table,
                        &b_from,
                    ),
                    Some(&a_alias),
                );
                format!(
                    "-- GOOSEFLOW INCREMENTAL BILINEAR JOIN ({})\nWITH {}\nSELECT * FROM ({branch1}) AS __b1\nUNION ALL\nSELECT * FROM ({branch2}) AS __b2",
                    model.name,
                    ctes.join(",\n")
                )
            } else {
                // Only `__gf_delta_1` is referenced when B_old is empty.
                format!(
                    "-- GOOSEFLOW INCREMENTAL BILINEAR JOIN INITIAL ({})\nWITH {}\n{branch2}",
                    model.name, ctes[1]
                )
            }
        }
        QueryKind::LinearAggregate => {
            let mut delta_body = model.query_sql.clone();
            for (idx, src) in pinned_sources.iter().enumerate() {
                delta_body =
                    replace_table_ref(&delta_body, &src.table, &format!("__gf_delta_{idx}"), true);
            }
            let prev = target_prev_snap
                .map(|id| format!("{} VERSION AS OF {id}", model.name))
                .unwrap_or_else(|| model.name.clone());
            format!(
                "-- GOOSEFLOW INCREMENTAL LINEAR AGGREGATE ({} merging into {prev})\nWITH {}\n{delta_body}",
                model.name,
                ctes.join(",\n")
            )
        }
        _ => {
            let mut delta_body = model.query_sql.clone();
            for (idx, src) in pinned_sources.iter().enumerate() {
                delta_body =
                    replace_table_ref(&delta_body, &src.table, &format!("__gf_delta_{idx}"), true);
            }
            let delta_body = project_weight_in_selects(&delta_body, None);
            format!(
                "-- GOOSEFLOW INCREMENTAL DELTA ({})\nWITH {}\n{delta_body}",
                model.name,
                ctes.join(",\n")
            )
        }
    }
}

fn effective_table_alias(sql: &str, table: &str) -> String {
    let default_alias = table.rsplit('.').next().unwrap_or(table);
    let bytes = sql.as_bytes();
    let tbytes = table.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(next) = skip_sql_trivia_or_literal(sql, i) {
            i = next;
            continue;
        }
        if !tbytes.is_empty()
            && i + tbytes.len() <= bytes.len()
            && &bytes[i..i + tbytes.len()] == tbytes
        {
            let before_ok = i == 0 || !is_sql_ident(bytes[i - 1]);
            let after_pos = i + tbytes.len();
            let after_ok = after_pos == bytes.len() || !is_sql_ident(bytes[after_pos]);
            if before_ok && after_ok {
                if let Some(alias) = extract_explicit_alias(&sql[after_pos..]) {
                    return alias;
                }
                return default_alias.to_owned();
            }
        }
        let ch = sql[i..].chars().next().unwrap();
        i += ch.len_utf8();
    }
    default_alias.to_owned()
}

fn extract_explicit_alias(rest: &str) -> Option<String> {
    if !has_explicit_alias(rest) {
        return None;
    }
    let mut trimmed = rest.trim_start();
    if trimmed.len() >= 2
        && trimmed[..2].eq_ignore_ascii_case("AS")
        && trimmed
            .as_bytes()
            .get(2)
            .is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
    {
        trimmed = trimmed[2..].trim_start();
    }
    if trimmed.starts_with('"') {
        let mut end = 1usize;
        let bytes = trimmed.as_bytes();
        while end < bytes.len() {
            if bytes[end] == b'"' {
                end += 1;
                if end < bytes.len() && bytes[end] == b'"' {
                    end += 1;
                    continue;
                }
                return Some(trimmed[..end].to_owned());
            }
            let ch = trimmed[end..].chars().next().unwrap();
            end += ch.len_utf8();
        }
        return None;
    }
    let end = trimmed
        .bytes()
        .position(|b| !(b.is_ascii_alphanumeric() || b == b'_'))
        .unwrap_or(trimmed.len());
    (end > 0).then(|| trimmed[..end].to_owned())
}

/// Ensures every top-level `SELECT ... FROM` branch in an incremental Z-set query
/// projects `_weight` unless it already projects `*`, `<qualifier>.*`, or `_weight`.
fn project_weight_in_selects(sql: &str, qualifier: Option<&str>) -> String {
    let bytes = sql.as_bytes();
    let mut insertions: Vec<(usize, usize)> = Vec::new();
    let mut depth = 0usize;
    let mut active_select_end: Option<usize> = None;
    let mut i = 0usize;

    while i < bytes.len() {
        if let Some(next) = skip_sql_trivia_or_literal(sql, i) {
            i = next;
            continue;
        }
        match bytes[i] {
            b'(' => {
                depth += 1;
                i += 1;
                continue;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
                continue;
            }
            _ => {}
        }
        if depth == 0 && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
            let start = i;
            let before_ok = start == 0 || !is_sql_ident(bytes[start - 1]);
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let after_ok = i == bytes.len() || !is_sql_ident(bytes[i]);
            if before_ok && after_ok {
                let word = &sql[start..i];
                if word.eq_ignore_ascii_case("SELECT") {
                    active_select_end = Some(i);
                } else if word.eq_ignore_ascii_case("FROM")
                    && let Some(sel_end) = active_select_end.take()
                {
                    let select_list = &sql[sel_end..start];
                    if !select_list_projects_weight(select_list, qualifier) {
                        let mut trim_start = start;
                        while trim_start > sel_end && matches!(bytes[trim_start - 1], b' ' | b'\t')
                        {
                            trim_start -= 1;
                        }
                        insertions.push((trim_start, start));
                    }
                }
            }
            continue;
        }
        let ch = sql[i..].chars().next().unwrap();
        i += ch.len_utf8();
    }

    if insertions.is_empty() {
        return sql.to_owned();
    }
    let expr = match qualifier {
        Some(q) => format!(", {q}._weight AS _weight "),
        None => ", _weight ".to_owned(),
    };
    let mut out = String::with_capacity(sql.len() + insertions.len() * expr.len());
    let mut cursor = 0usize;
    for (trim_start, from_start) in insertions {
        out.push_str(&sql[cursor..trim_start]);
        out.push_str(&expr);
        cursor = from_start;
    }
    out.push_str(&sql[cursor..]);
    out
}

fn select_list_projects_weight(select_list: &str, qualifier: Option<&str>) -> bool {
    let bytes = select_list.as_bytes();
    let mut depth = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(next) = skip_sql_trivia_or_literal(select_list, i) {
            i = next;
            continue;
        }
        match bytes[i] {
            b'(' => {
                depth += 1;
                i += 1;
                continue;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
                continue;
            }
            b'*' if depth == 0 => {
                let mut prev = i;
                while prev > 0 && bytes[prev - 1].is_ascii_whitespace() {
                    prev -= 1;
                }
                if prev == 0 || bytes[prev - 1] != b'.' {
                    return true;
                }
                if let Some(q) = qualifier {
                    let dot_pos = prev - 1;
                    let mut q_start = dot_pos;
                    while q_start > 0 && is_sql_ident(bytes[q_start - 1]) {
                        q_start -= 1;
                    }
                    if &select_list[q_start..dot_pos] == q {
                        return true;
                    }
                }
                i += 1;
                continue;
            }
            _ => {}
        }
        if depth == 0 && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            if select_list[start..i].eq_ignore_ascii_case("_weight") {
                return true;
            }
            continue;
        }
        let ch = select_list[i..].chars().next().unwrap();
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

fn pin_table_version(sql: &str, table: &str, snap_token: &str) -> String {
    replace_table_ref(
        sql,
        table,
        &format!("{table} VERSION AS OF {snap_token}"),
        false,
    )
}

fn replace_table_ref(sql: &str, table: &str, replacement: &str, preserve_alias: bool) -> String {
    let mut out = String::with_capacity(sql.len() + 32);
    let bytes = sql.as_bytes();
    let tbytes = table.as_bytes();
    let alias_name = table.rsplit('.').next().unwrap_or(table);
    let mut i = 0usize;
    while i < bytes.len() {
        // Skip single-quoted SQL string literals (preserving UTF-8 verbatim).
        if bytes[i] == b'\'' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    i += 1;
                    if i < bytes.len() && bytes[i] == b'\'' {
                        i += 1;
                        continue;
                    }
                    break;
                }
                let ch = sql[i..].chars().next().unwrap();
                i += ch.len_utf8();
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        // Skip `-- ...` single-line SQL comments.
        if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            let start = i;
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                let ch = sql[i..].chars().next().unwrap();
                i += ch.len_utf8();
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        // Skip `/* ... */` block SQL comments.
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            let start = i;
            i += 2;
            while i < bytes.len() {
                if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    break;
                }
                let ch = sql[i..].chars().next().unwrap();
                i += ch.len_utf8();
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        if !tbytes.is_empty()
            && i + tbytes.len() <= bytes.len()
            && &bytes[i..i + tbytes.len()] == tbytes
        {
            let before_ok = i == 0 || !is_sql_ident(bytes[i - 1]);
            let after_pos = i + tbytes.len();
            let after_ok = after_pos == bytes.len() || !is_sql_ident(bytes[after_pos]);
            if before_ok && after_ok {
                out.push_str(replacement);
                if preserve_alias && !has_explicit_alias(&sql[after_pos..]) {
                    out.push_str(" AS ");
                    out.push_str(alias_name);
                }
                i = after_pos;
                continue;
            }
        }
        let ch = sql[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn has_explicit_alias(rest: &str) -> bool {
    let trimmed = rest.trim_start();
    if trimmed.is_empty() {
        return false;
    }
    let first = trimmed.as_bytes()[0];
    if first == b'"' {
        return true;
    }
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return false;
    }
    let end = trimmed
        .bytes()
        .position(|b| !(b.is_ascii_alphanumeric() || b == b'_'))
        .unwrap_or(trimmed.len());
    let word = &trimmed[..end];
    if word.eq_ignore_ascii_case("AS") {
        return true;
    }
    !matches!(
        word.to_ascii_uppercase().as_str(),
        "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "FULL"
            | "CROSS"
            | "NATURAL"
            | "ON"
            | "USING"
            | "WHERE"
            | "GROUP"
            | "HAVING"
            | "ORDER"
            | "LIMIT"
            | "OFFSET"
            | "UNION"
            | "INTERSECT"
            | "EXCEPT"
            | "QUALIFY"
            | "WINDOW"
            | "SET"
            | "VALUES"
            | "VERSION"
    )
}

fn is_sql_ident(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'.'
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

impl<E: FlockExecutor> CascadeOrchestrator<E> {
    pub fn execute_plan<F>(
        &self,
        plan: &CascadePlan,
        mut commit_snapshot: F,
    ) -> Result<Vec<ExecutedWave>>
    where
        F: FnMut(&str, &FlockJobRecord, &IcebergLineageSummary) -> Result<i64>,
    {
        self.execute_observed(plan, |table, _, candidate| {
            candidate
                .map(|(job, lineage)| commit_snapshot(table, job, lineage))
                .transpose()
        })
    }

    /// Bind exactly the materialized output to the audit job. Each failure
    /// produces one row, so the terminal row count is the violation count.
    ///
    /// Row-level predicates run in `WHERE NOT COALESCE((<pred>), FALSE)` (so
    /// SQL 3-valued `UNKNOWN`/`NULL` is caught as a violation, while an empty
    /// table yields 0 row violations). Aggregate predicates such as
    /// `COUNT(*) > 0` or `SUM(amt) >= 0` run in
    /// `HAVING NOT COALESCE((<pred>), FALSE)` so empty tables produce 1
    /// violation when the table-level invariant fails.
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
        F: FnMut(
            &str,
            &LastRun,
            Option<(&FlockJobRecord, &IcebergLineageSummary)>,
        ) -> Result<Option<i64>>,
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
                "gf:{}:{}:{}",
                wave.table,
                format_root_cut(&watermarks),
                format_root_cut(&wave.aligned_root_cut)
            );
            if let Some(prev) = wave.recompute_from {
                idempotency_key.push_str(&format!(":recompute:{prev}"));
            }
            if !wave.checks.is_empty() {
                idempotency_key.push_str(":materialized");
            }
            let tenant_id = self.tenant_map.tenant_for(wave.priority).to_owned();
            let req = FlockJobRequest {
                sql: resolved_sql,
                tenant_id: Some(tenant_id),
                idempotency_key: Some(idempotency_key.clone()),
                workspace: self.workspace_dsl.clone(),
                wait_ms: Some(5_000),
                timeout_ms: Some(300_000),
                memory_limit: None,
                max_scan_bytes: None,
                result_mode: wave.checks.is_empty().then(|| "stream_arrow".into()),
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
            let record = self.executor.submit_and_wait(&req).and_then(|job| {
                ensure!(
                    job.state == FlockJobState::Succeeded,
                    FlockError::new(format!(
                        "Flock job {} for `{}` ended in {:?}: {}",
                        job.job_id,
                        wave.table,
                        job.state,
                        job.error.as_deref().unwrap_or("unknown error")
                    ))
                );
                Ok(job)
            });
            let elapsed = || u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
            let record = match record {
                Ok(job) => job,
                Err(e) => {
                    run.wall_ms = elapsed();
                    run.error = Some(e.to_string());
                    finish(&wave.table, &run, None)?;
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
                )
            });
            if blocked {
                run.error = Some("quality_blocked".into());
            }
            let snapshot = finish(
                &wave.table,
                &run,
                lineage.as_ref().map(|summary| (&record, summary)),
            )?;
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
