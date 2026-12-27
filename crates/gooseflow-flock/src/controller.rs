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

//! Freshness-driven continuous control loop for cascading Flow Table refreshes
//! over Flock (`goose serve`).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use jiff::Timestamp;
use serde::Deserialize;
use serde::Serialize;

use crate::cascade::CascadeMode;
use crate::cascade::CascadeOrchestrator;
use crate::cascade::CascadePlan;
use crate::cascade::CascadeWave;
use crate::cascade::ExecutedWave;
use crate::cascade::ExecutionPublishMode;
use crate::cascade::LastRun;
use crate::cascade::TableCatalogState;
use crate::cascade::UpstreamTransition;
use crate::cascade::build_cascade_plan_with_options;
use crate::client::FlockExecutor;
use crate::error::FlockError;
use crate::error::OptionExt;
use crate::error::Result;
use crate::loader::WarehouseLayout;
use crate::loader::WarehouseStore;
use crate::metrics::WatchMetrics;
use crate::sql_model::FlowTableModel;

const MAX_RETAINED_TICK_REPORTS: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlockControlOptions {
    /// Maximum ticks to run (`Some(1)` for `--once`, `None` for daemon loop).
    pub max_ticks: Option<u64>,
    /// Delay between consecutive ticks in milliseconds.
    pub poll_interval_ms: u64,
    /// Plan due waves without submitting SQL jobs or mutating state.
    pub dry_run: bool,
    /// Stop early once a tick has zero due waves to execute.
    pub stop_when_idle: bool,
    /// Ignore `FRESHNESS` cooldown and refresh any non-`NoOp` wave immediately.
    pub force_refresh: bool,
    /// Isolate per-model expired-watermark errors on strict `REFRESH_MODE = INCREMENTAL`
    /// tables (recording the error in status/metrics while continuing healthy models).
    #[serde(default)]
    pub isolate_incremental_errors: bool,
}

impl Default for FlockControlOptions {
    fn default() -> Self {
        Self {
            max_ticks: Some(1),
            poll_interval_ms: 5_000,
            dry_run: false,
            stop_when_idle: false,
            force_refresh: false,
            isolate_incremental_errors: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeferredWave {
    pub table: String,
    pub effective_lag_ms: i64,
    pub elapsed_ms: i64,
    pub remaining_ms: i64,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlockTickPlan {
    pub now_ms: i64,
    pub due_waves: Vec<CascadeWave>,
    pub deferred: Vec<DeferredWave>,
    pub up_to_date: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FlockTickReport {
    #[serde(default)]
    pub wake_tier: WakeTier,
    #[serde(default)]
    pub published_views: Vec<(String, crate::ViewPublishOutcome)>,
    pub tick: u64,
    pub now_ms: i64,
    pub dry_run: bool,
    pub plan: FlockTickPlan,
    pub executed: Vec<ExecutedWave>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum WakeTier {
    #[default]
    L0Idle,
    L1MetadataOnly,
    L2Incremental,
    L3FullRecompute,
}

/// Returns current UTC time in epoch milliseconds using `jiff`.
pub fn current_utc_ms() -> i64 {
    Timestamp::now().as_millisecond()
}

/// Formats UTC epoch milliseconds as an RFC 3339 timestamp string using `jiff`.
pub fn format_utc_ms(ms: i64) -> Option<String> {
    Timestamp::from_millisecond(ms)
        .ok()
        .map(|ts| ts.to_string())
}

/// Lag-driven scheduler that wraps a [`CascadeOrchestrator`] and executes only
/// waves whose `FRESHNESS` (including `DOWNSTREAM` inheritance and diamond
/// `CONSISTENT_ROOT_CUT` upstream dependencies) is due.
pub struct FlockController<E: FlockExecutor> {
    pub orchestrator: CascadeOrchestrator<E>,
    pub warehouse: Option<WarehouseStore>,
    views: Vec<crate::ViewModel>,
    view_scope: Option<(String, String)>,
    metrics: Option<Arc<WatchMetrics>>,
}

impl<E: FlockExecutor> FlockController<E> {
    pub fn new(orchestrator: CascadeOrchestrator<E>) -> Self {
        Self {
            orchestrator,
            warehouse: None,
            views: vec![],
            view_scope: None,
            metrics: None,
        }
    }

    /// Attach a shared Prometheus [`WatchMetrics`] registry updated on every control tick.
    pub fn with_metrics(mut self, metrics: Arc<WatchMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Views in dependency-first order, as returned by the mixed model loader.
    pub fn with_view_scope(mut self, scope: Option<(String, String)>) -> Self {
        self.view_scope = scope;
        self
    }
    pub fn with_views(mut self, views: Vec<crate::ViewModel>) -> Self {
        self.views = views;
        self
    }

    pub fn with_warehouse_layout(mut self, layout: WarehouseLayout) -> Self {
        self.warehouse = Some(WarehouseStore::Local(layout));
        self
    }

    pub fn with_warehouse_store(mut self, store: WarehouseStore) -> Self {
        self.warehouse = Some(store);
        self
    }

    /// Computes which waves in a cascading DAG are due at `now_ms`.
    ///
    /// Invariants:
    /// - `NoOp` waves are reported in `up_to_date` and never scheduled.
    /// - Uninitialized tables (`current_snapshot_id.is_none()`) or tables without a recorded
    ///   `last_refresh_ms` are immediately due.
    /// - Initialized tables with pending upstream changes are due once `now_ms - last_refresh_ms >=
    ///   effective_lag_ms` (or `force_refresh`).
    /// - Reverse-topological pull propagation: if any downstream wave is due, all of its non-`NoOp`
    ///   upstream `depends_on_waves` are promoted to due so diamond and `DOWNSTREAM` cascades
    ///   always advance on one consistent root cut.
    pub fn plan_tick(
        base_tables: &[&str],
        models: &[FlowTableModel],
        catalog: &BTreeMap<String, TableCatalogState>,
        now_ms: i64,
        force_refresh: bool,
    ) -> Result<(CascadePlan, FlockTickPlan)> {
        Self::plan_tick_with_options(base_tables, models, catalog, now_ms, force_refresh, false)
    }

    /// Computes which waves are due at `now_ms`, optionally isolating per-model
    /// expired-watermark errors on `REFRESH_MODE = INCREMENTAL` tables.
    pub fn plan_tick_with_options(
        base_tables: &[&str],
        models: &[FlowTableModel],
        catalog: &BTreeMap<String, TableCatalogState>,
        now_ms: i64,
        force_refresh: bool,
        isolate_incremental_errors: bool,
    ) -> Result<(CascadePlan, FlockTickPlan)> {
        let full_plan = build_cascade_plan_with_options(
            base_tables,
            models,
            catalog,
            isolate_incremental_errors,
        )?;
        let policy_map: BTreeMap<&str, i64> = full_plan
            .policies
            .iter()
            .map(|(name, p)| {
                let lag_ms = i64::try_from(p.effective_lag.as_millis()).unwrap_or(i64::MAX);
                (name.as_str(), lag_ms)
            })
            .collect();

        let mut is_due: BTreeSet<String> = BTreeSet::new();
        let mut up_to_date = Vec::new();
        let mut initially_deferred: BTreeMap<String, DeferredWave> = BTreeMap::new();

        for wave in &full_plan.waves {
            if let Some(reason) = &wave.blocker {
                initially_deferred.insert(
                    wave.table.clone(),
                    DeferredWave {
                        table: wave.table.clone(),
                        effective_lag_ms: policy_map[wave.table.as_str()],
                        elapsed_ms: 0,
                        remaining_ms: 0,
                        reason: reason.clone(),
                    },
                );
                continue;
            }
            if wave.mode.mode == CascadeMode::NoOp {
                up_to_date.push(wave.table.clone());
                continue;
            }
            let effective_lag_ms = policy_map.get(wave.table.as_str()).copied().unwrap_or(0);
            let st = catalog.get(&wave.table);
            let initialized = st.and_then(|s| s.current_snapshot_id).is_some();
            let last_ms = st.and_then(|s| s.last_refresh_ms);

            if force_refresh || !initialized || st.is_some_and(|s| s.force_full_recompute) {
                is_due.insert(wave.table.clone());
                continue;
            }
            match last_ms {
                None => {
                    is_due.insert(wave.table.clone());
                }
                Some(prev_ms) => {
                    let elapsed_ms = now_ms.saturating_sub(prev_ms);
                    if elapsed_ms >= effective_lag_ms {
                        is_due.insert(wave.table.clone());
                    } else {
                        initially_deferred.insert(
                            wave.table.clone(),
                            DeferredWave {
                                table: wave.table.clone(),
                                effective_lag_ms,
                                elapsed_ms,
                                remaining_ms: effective_lag_ms.saturating_sub(elapsed_ms),
                                reason: "within effective FRESHNESS cooldown".to_owned(),
                            },
                        );
                    }
                }
            }
        }

        // Reverse-topological pull: if a downstream table is due, every non-NoOp
        // upstream dependency in the same plan must refresh ahead of it.
        let non_noop: BTreeSet<&str> = full_plan
            .waves
            .iter()
            .filter(|w| w.mode.mode != CascadeMode::NoOp)
            .map(|w| w.table.as_str())
            .collect();
        for wave in full_plan.waves.iter().rev() {
            if is_due.contains(&wave.table) {
                for dep in &wave.depends_on_waves {
                    if non_noop.contains(dep.as_str()) {
                        is_due.insert(dep.clone());
                        initially_deferred.remove(dep);
                    }
                }
            }
        }

        let due_waves: Vec<CascadeWave> = full_plan
            .waves
            .iter()
            .filter(|w| is_due.contains(&w.table))
            .cloned()
            .collect();
        let deferred: Vec<DeferredWave> = initially_deferred.into_values().collect();

        let tick_plan = FlockTickPlan {
            now_ms,
            due_waves,
            deferred,
            up_to_date,
        };
        Ok((full_plan, tick_plan))
    }

    /// Runs a single control tick, updating `catalog` in place for every
    /// executed wave and recording `last_refresh_ms = Some(now_ms)`.
    pub fn run_tick(
        &self,
        tick: u64,
        base_tables: &[&str],
        models: &[FlowTableModel],
        catalog: &mut BTreeMap<String, TableCatalogState>,
        now_ms: i64,
        options: &FlockControlOptions,
    ) -> Result<FlockTickReport> {
        self.run_tick_with_commit_hook(tick, base_tables, models, catalog, now_ms, options, |_| {
            Ok(())
        })
    }

    /// Runs a single control tick and invokes `on_wave_committed(catalog)`
    /// after each wave commits or records a failed attempt (before the next wave),
    /// so a mid-cascade failure never loses already-committed upstream
    /// watermarks and never marks the failed downstream wave as refreshed.
    #[expect(
        clippy::too_many_arguments,
        reason = "Explicit tick context, catalog handle, options, and per-wave durability hook"
    )]
    pub fn run_tick_with_commit_hook<H>(
        &self,
        tick: u64,
        base_tables: &[&str],
        models: &[FlowTableModel],
        catalog: &mut BTreeMap<String, TableCatalogState>,
        now_ms: i64,
        options: &FlockControlOptions,
        mut on_wave_committed: H,
    ) -> Result<FlockTickReport>
    where
        H: FnMut(&BTreeMap<String, TableCatalogState>) -> Result<()>,
    {
        let tick_started = Instant::now();
        let (full_plan, tick_plan) = Self::plan_tick_with_options(
            base_tables,
            models,
            catalog,
            now_ms,
            options.force_refresh,
            options.isolate_incremental_errors,
        )?;

        if options.dry_run {
            return Ok(FlockTickReport {
                tick,
                now_ms,
                wake_tier: WakeTier::L0Idle,
                published_views: vec![],
                dry_run: true,
                plan: tick_plan,
                executed: Vec::new(),
            });
        }

        // Persist and record metrics for any per-model isolated incremental errors
        // (for example, expired watermarks under `REFRESH_MODE = INCREMENTAL` in `--watch`).
        let mut recorded_isolated_errors = false;
        for wave in &full_plan.waves {
            if let Some(err_msg) = &wave.isolated_error {
                let state = catalog.entry(wave.table.clone()).or_default();
                state.last_run = Some(LastRun {
                    started_ms: now_ms,
                    wall_ms: 0,
                    mode: CascadeMode::NoOp,
                    degraded_reason: None,
                    quality_gate: Vec::new(),
                    error: Some(err_msg.clone()),
                });
                if let Some(metrics) = self.metrics.as_ref() {
                    metrics.record_model_error(&wave.table);
                }
                recorded_isolated_errors = true;
            }
        }
        if recorded_isolated_errors {
            on_wave_committed(catalog)?;
        }

        let declared_flow_tables: BTreeSet<String> =
            models.iter().map(|m| m.name.to_ascii_lowercase()).collect();
        let ready_views_for =
            |cat: &BTreeMap<String, TableCatalogState>| -> Result<Vec<crate::ViewModel>> {
                let mut skipped: BTreeSet<String> = BTreeSet::new();
                let mut ready = Vec::with_capacity(self.views.len());
                for view in &self.views {
                    let mut waiting = false;
                    for src in view.source_names() {
                        let sl = src.to_ascii_lowercase();
                        if skipped.contains(&sl) {
                            waiting = true;
                            break;
                        }
                        if declared_flow_tables.contains(&sl) {
                            let has_snap = cat
                                .iter()
                                .find(|(k, _)| k.eq_ignore_ascii_case(&src))
                                .and_then(|(_, s)| s.current_snapshot_id)
                                .is_some();
                            let has_meta = if has_snap {
                                true
                            } else if let Some(wh) = self.warehouse.as_ref() {
                                wh.load_table_metadata(&src)?.is_some()
                            } else {
                                false
                            };
                            if !has_meta {
                                waiting = true;
                                break;
                            }
                        }
                    }
                    if waiting {
                        skipped.insert(view.name.to_ascii_lowercase());
                    } else {
                        ready.push(view.clone());
                    }
                }
                Ok(ready)
            };

        let publish_views = |cat: &BTreeMap<String, TableCatalogState>| -> Result<Vec<_>> {
            let views_to_publish = ready_views_for(cat)?;
            Ok(if views_to_publish.is_empty() {
                vec![]
            } else if let Some(WarehouseStore::Registry(reg)) = &self.warehouse {
                let mut outcomes = vec![];
                let mut hashes = BTreeMap::new();
                for mut view in views_to_publish {
                    for source in view.source_names() {
                        let schema = if let Some(h) = hashes.get(&source) {
                            String::clone(h)
                        } else {
                            reg.route(&source, false)?
                                .load_table_metadata(&source)?
                                .map(|v| v["current-schema-id"].to_string())
                                .unwrap_or_default()
                        };
                        view.query_hash =
                            crate::sql_ast::fnv1a_hex64(&[&view.query_hash, &source, &schema]);
                    }
                    hashes.insert(view.name.clone(), view.query_hash.clone());
                    outcomes.extend(
                        reg.route(&view.name, true)?
                            .publish_views(&[view], &self.orchestrator.executor)?,
                    );
                }
                outcomes
            } else if let Some(WarehouseStore::S3Cas(wh)) = &self.warehouse {
                wh.publish_views(&views_to_publish, &self.orchestrator.executor)?
            } else if let Some(wh) = &self.warehouse
                && let Some(layout) = wh.local_layout()
                && let Some(root) = &layout.warehouse_root
            {
                crate::s3_cas::publish_local(
                    root,
                    self.view_scope.as_ref(),
                    &views_to_publish,
                    &self.orchestrator.executor,
                )?
            } else {
                return Err(FlockError::new("publishing views requires an Iceberg catalog").into());
            })
        };
        // Advance watermarks for pure compaction-only NoOp waves without running compute.
        let mut advanced_any_compaction = false;
        for wave in &full_plan.waves {
            if wave.watermark_advance_only {
                let expected_snap = wave.target_prev_snapshot_id.ok_or_raise(|| {
                    FlockError::new(format!(
                        "compaction-only watermark advance for `{}` requires an existing target snapshot ID",
                        wave.table
                    ))
                })?;
                let mut next_watermarks = catalog
                    .get(&wave.table)
                    .map(|s| s.upstream_watermarks.clone())
                    .unwrap_or_default();
                for src in &wave.pinned_sources {
                    next_watermarks.insert(src.table.clone(), src.to_snapshot_id);
                }
                if let Some(wh) = self.warehouse.as_ref() {
                    wh.advance_watermark_metadata_with_uuids(
                        &wave.table,
                        expected_snap,
                        &next_watermarks,
                        &wave.aligned_root_cut,
                        &wave.query_hash,
                        &wave.upstream_table_uuids,
                    )?;
                }
                let state = catalog.entry(wave.table.clone()).or_default();
                state.upstream_watermarks = next_watermarks;
                if !wave.upstream_table_uuids.is_empty() {
                    state.upstream_table_uuids = wave.upstream_table_uuids.clone();
                }
                state.root_cut = wave.aligned_root_cut.clone();
                advanced_any_compaction = true;
            }
        }
        if advanced_any_compaction {
            on_wave_committed(catalog)?;
        }

        if tick_plan.due_waves.is_empty() {
            let published_views = publish_views(catalog)?;
            let report = FlockTickReport {
                tick,
                now_ms,
                wake_tier: if published_views
                    .iter()
                    .any(|(_, v)| *v != crate::ViewPublishOutcome::Unchanged)
                {
                    WakeTier::L3FullRecompute
                } else if advanced_any_compaction {
                    WakeTier::L1MetadataOnly
                } else {
                    WakeTier::L0Idle
                },
                published_views,
                dry_run: false,
                plan: tick_plan,
                executed: Vec::new(),
            };
            if let Some(metrics) = self.metrics.as_ref() {
                let tick_ms = u64::try_from(tick_started.elapsed().as_millis()).unwrap_or(u64::MAX);
                metrics.record_tick(now_ms, tick_ms, catalog, &report);
            }
            return Ok(report);
        }

        let filtered_plan = CascadePlan {
            topological_order: tick_plan
                .due_waves
                .iter()
                .map(|w| w.table.clone())
                .collect(),
            policies: full_plan.policies,
            locked_root_cut: full_plan.locked_root_cut,
            waves: tick_plan.due_waves.clone(),
        };

        let executed = self.orchestrator.execute_observed_with_mode(
            &filtered_plan,
            ExecutionPublishMode::DirectIceberg {
                models,
                warehouse: self.warehouse.as_ref(),
            },
            |ctx| {
                let table = &ctx.wave.table;
                let Some((snap_id, lineage)) = ctx.published else {
                    // Save diagnostics without touching the published cut or a pending recompute.
                    let state = catalog.entry(table.to_owned()).or_default();
                    state.last_run = Some(ctx.run.clone());
                    on_wave_committed(catalog)?;
                    return Ok(None);
                };

                let transition = match lineage
                    .properties
                    .get("gooseflow.refresh_mode")
                    .map(String::as_str)
                {
                    Some(m)
                        if m.eq_ignore_ascii_case("full")
                            || m.eq_ignore_ascii_case("partition_recompute") =>
                    {
                        UpstreamTransition::FullReplacement
                    }
                    Some(m) if m.eq_ignore_ascii_case("noop") => UpstreamTransition::CompactionOnly,
                    _ => UpstreamTransition::IncrementalDelta,
                };
                let upstream_watermarks = lineage
                    .properties
                    .get("gooseflow.upstream_watermarks")
                    .map(|s| crate::loader::parse_kv_watermarks(s))
                    .unwrap_or_default();
                let root_cut = lineage
                    .properties
                    .get("gooseflow.root_cut")
                    .map(|s| crate::loader::parse_kv_watermarks(s))
                    .unwrap_or_default();
                let upstream_table_uuids = lineage
                    .properties
                    .get("gooseflow.upstream_table_uuids")
                    .map(|s| crate::loader::parse_kv_strings(s))
                    .unwrap_or_default();

                let state = catalog.entry(table.to_owned()).or_default();
                state.last_run = Some(ctx.run.clone());
                state.current_snapshot_id = Some(snap_id);
                state.upstream_watermarks = upstream_watermarks;
                if !upstream_table_uuids.is_empty() {
                    state.upstream_table_uuids = upstream_table_uuids;
                }
                state.root_cut = root_cut;
                state.last_transition = transition;
                state.estimated_change_pct = 0;
                state.last_refresh_ms = Some(
                    state
                        .last_refresh_ms
                        .map_or(now_ms, |prev| prev.max(now_ms)),
                );
                state.force_full_recompute = false;
                state.query_hash = Some(ctx.wave.query_hash.clone());
                if let Some(wh) = self.warehouse.as_ref() {
                    if let Ok(Some(meta)) = wh.load_table_metadata(table) {
                        let live = crate::loader::catalog_state_from_iceberg_metadata(&meta);
                        if live.current_snapshot_id == Some(snap_id) {
                            state.table_uuid = live.table_uuid;
                            state.schema_columns = live.schema_columns;
                            state.active_fields = live.active_fields;
                            state.schema_id = live.schema_id;
                            state.has_float_columns = live.has_float_columns;
                        }
                    }
                    if ctx.wave.recompute_from.is_some()
                        || matches!(
                            ctx.run.mode,
                            CascadeMode::Full | CascadeMode::AffectedPartitions
                        )
                    {
                        let fulfilled = ctx
                            .wave
                            .recompute_from
                            .or(Some(ctx.wave.target_prev_snapshot_id.unwrap_or(0)));
                        wh.clear_recompute(table, fulfilled)?;
                    }
                }
                on_wave_committed(catalog)?;
                Ok(Some(snap_id))
            },
        )?;

        let published_views = publish_views(catalog)?;
        let report = FlockTickReport {
            tick,
            now_ms,
            dry_run: false,
            plan: tick_plan,
            wake_tier: if executed.iter().any(|w| w.mode == CascadeMode::Full) {
                WakeTier::L3FullRecompute
            } else {
                WakeTier::L2Incremental
            },
            published_views,
            executed,
        };
        if let Some(metrics) = self.metrics.as_ref() {
            let tick_ms = u64::try_from(tick_started.elapsed().as_millis()).unwrap_or(u64::MAX);
            metrics.record_tick(now_ms, tick_ms, catalog, &report);
        }
        Ok(report)
    }

    /// Runs the continuous control loop until `max_ticks` is reached or
    /// `stop_when_idle` triggers on a tick with zero executed waves.
    ///
    /// `prepare_tick` is invoked before each tick (e.g. to overlay live
    /// Iceberg warehouse snapshots and supply the tick's UTC `now_ms`), and
    /// `on_commit` is invoked immediately after each committed wave (so even a
    /// mid-cascade wave failure durably persists earlier committed waves).
    pub fn run_loop<P, C>(
        &self,
        base_tables: &[&str],
        models: &[FlowTableModel],
        catalog: &mut BTreeMap<String, TableCatalogState>,
        options: &FlockControlOptions,
        mut prepare_tick: P,
        on_commit: C,
    ) -> Result<Vec<FlockTickReport>>
    where
        P: FnMut(u64, &mut BTreeMap<String, TableCatalogState>) -> Result<i64>,
        C: FnMut(&BTreeMap<String, TableCatalogState>) -> Result<()>,
    {
        self.run_loop_guarded(
            base_tables,
            models,
            catalog,
            options,
            |n, state| prepare_tick(n, state).map(|ms| (ms, ())),
            on_commit,
        )
    }

    /// Keep a catalog guard for one tick, releasing it before sleeping so
    /// operator commands cannot race publication or wait through a cooldown.
    pub fn run_loop_guarded<P, C, G>(
        &self,
        base_tables: &[&str],
        models: &[FlowTableModel],
        catalog: &mut BTreeMap<String, TableCatalogState>,
        options: &FlockControlOptions,
        mut prepare_tick: P,
        mut on_commit: C,
    ) -> Result<Vec<FlockTickReport>>
    where
        P: FnMut(u64, &mut BTreeMap<String, TableCatalogState>) -> Result<(i64, G)>,
        C: FnMut(&BTreeMap<String, TableCatalogState>) -> Result<()>,
    {
        let mut reports = VecDeque::new();
        let mut tick = 1u64;
        loop {
            let (now_ms, guard) = prepare_tick(tick, catalog)?;
            let report = self.run_tick_with_commit_hook(
                tick,
                base_tables,
                models,
                catalog,
                now_ms,
                options,
                &mut on_commit,
            )?;
            drop(guard);
            let idle = report
                .executed
                .iter()
                .all(|wave| wave.committed_snapshot_id.is_none());
            if options.max_ticks.is_none() && reports.len() >= MAX_RETAINED_TICK_REPORTS {
                reports.pop_front();
            }
            reports.push_back(report);

            if let Some(limit) = options.max_ticks
                && tick >= limit
            {
                break;
            }
            if options.stop_when_idle && idle {
                break;
            }
            tick = tick.saturating_add(1);
            if options.poll_interval_ms > 0 {
                std::thread::sleep(Duration::from_millis(options.poll_interval_ms));
            }
        }
        Ok(reports.into_iter().collect())
    }
}
