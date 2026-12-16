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

//! Lag-driven continuous control loop for cascading Dynamic Table refreshes
//! over Flock (`goose serve`), independent of the legacy row-wise engine.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::time::Duration;

use jiff::Timestamp;
use serde::Deserialize;
use serde::Serialize;

use crate::cascade::CascadeMode;
use crate::cascade::CascadeOrchestrator;
use crate::cascade::CascadePlan;
use crate::cascade::CascadeWave;
use crate::cascade::ExecutedWave;
use crate::cascade::ExecutionPublishMode;
use crate::cascade::TableCatalogState;
use crate::cascade::UpstreamTransition;
use crate::cascade::build_cascade_plan;
use crate::client::FlockExecutor;
use crate::error::FlockError;
use crate::error::OptionExt;
use crate::error::Result;
use crate::loader::WarehouseLayout;
use crate::loader::advance_iceberg_watermark_metadata;
use crate::sql_model::DynamicTableModel;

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
    /// Ignore `TARGET_LAG` cooldown and refresh any non-`NoOp` wave immediately.
    pub force_refresh: bool,
}

impl Default for FlockControlOptions {
    fn default() -> Self {
        Self {
            max_ticks: Some(1),
            poll_interval_ms: 5_000,
            dry_run: false,
            stop_when_idle: false,
            force_refresh: false,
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
    pub tick: u64,
    pub now_ms: i64,
    pub dry_run: bool,
    pub plan: FlockTickPlan,
    pub executed: Vec<ExecutedWave>,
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
/// waves whose `TARGET_LAG` (including `DOWNSTREAM` inheritance and diamond
/// `CONSISTENT_ROOT_CUT` upstream dependencies) is due.
pub struct FlockController<E: FlockExecutor> {
    pub orchestrator: CascadeOrchestrator<E>,
    pub warehouse_layout: Option<WarehouseLayout>,
}

impl<E: FlockExecutor> FlockController<E> {
    pub fn new(orchestrator: CascadeOrchestrator<E>) -> Self {
        Self {
            orchestrator,
            warehouse_layout: None,
        }
    }

    pub fn with_warehouse_layout(mut self, layout: WarehouseLayout) -> Self {
        self.warehouse_layout = Some(layout);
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
        models: &[DynamicTableModel],
        catalog: &BTreeMap<String, TableCatalogState>,
        now_ms: i64,
        force_refresh: bool,
    ) -> Result<(CascadePlan, FlockTickPlan)> {
        let full_plan = build_cascade_plan(base_tables, models, catalog)?;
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
                                reason: "within effective TARGET_LAG cooldown".to_owned(),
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
        models: &[DynamicTableModel],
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
        models: &[DynamicTableModel],
        catalog: &mut BTreeMap<String, TableCatalogState>,
        now_ms: i64,
        options: &FlockControlOptions,
        mut on_wave_committed: H,
    ) -> Result<FlockTickReport>
    where
        H: FnMut(&BTreeMap<String, TableCatalogState>) -> Result<()>,
    {
        let (full_plan, tick_plan) =
            Self::plan_tick(base_tables, models, catalog, now_ms, options.force_refresh)?;

        if options.dry_run {
            return Ok(FlockTickReport {
                tick,
                now_ms,
                dry_run: true,
                plan: tick_plan,
                executed: Vec::new(),
            });
        }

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
                if let Some(dir) = self
                    .warehouse_layout
                    .as_ref()
                    .and_then(|l| l.table_dir(&wave.table))
                {
                    advance_iceberg_watermark_metadata(
                        &dir,
                        expected_snap,
                        &next_watermarks,
                        &wave.aligned_root_cut,
                        &wave.query_hash,
                    )?;
                }
                let state = catalog.entry(wave.table.clone()).or_default();
                state.upstream_watermarks = next_watermarks;
                state.root_cut = wave.aligned_root_cut.clone();
                advanced_any_compaction = true;
            }
        }
        if advanced_any_compaction {
            on_wave_committed(catalog)?;
        }

        if tick_plan.due_waves.is_empty() {
            return Ok(FlockTickReport {
                tick,
                now_ms,
                dry_run: false,
                plan: tick_plan,
                executed: Vec::new(),
            });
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
                warehouse_layout: self.warehouse_layout.as_ref(),
            },
            |ctx| {
                let table = &ctx.wave.table;
                let Some((snap_id, lineage)) = ctx.published else {
                    // Save diagnostics without touching the published cut or a pending recompute.
                    let state = catalog.entry(table.to_owned()).or_default();
                    state.last_run = Some(ctx.run.clone());
                    if ctx.terminal_job_failure {
                        state.failed_attempts = state.failed_attempts.saturating_add(1);
                    }
                    on_wave_committed(catalog)?;
                    return Ok(None);
                };

                let transition = match lineage
                    .properties
                    .get("gooseflow.refresh_mode")
                    .map(String::as_str)
                {
                    Some(m) if m.eq_ignore_ascii_case("full") => {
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

                let state = catalog.entry(table.to_owned()).or_default();
                state.last_run = Some(ctx.run.clone());
                state.current_snapshot_id = Some(snap_id);
                state.upstream_watermarks = upstream_watermarks;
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
                state.failed_attempts = 0;
                on_wave_committed(catalog)?;
                Ok(Some(snap_id))
            },
        )?;

        Ok(FlockTickReport {
            tick,
            now_ms,
            dry_run: false,
            plan: tick_plan,
            executed,
        })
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
        models: &[DynamicTableModel],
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
        models: &[DynamicTableModel],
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::InMemoryFlockExecutor;
    use crate::client::TenantPriorityMap;
    use crate::sql_model::parse_models_sql;

    #[test]
    fn flock_controller_respects_target_lag_and_pulls_downstream_dependencies() -> Result<()> {
        let models = parse_models_sql(
            "CREATE DYNAMIC TABLE clean_orders TARGET_LAG = DOWNSTREAM AS \
               SELECT id, amt FROM orders WHERE amt > 0; \
             CREATE DYNAMIC TABLE daily_totals TARGET_LAG = '60 seconds' AS \
               SELECT id, SUM(amt) FROM clean_orders GROUP BY id;",
        )?;
        let exec = InMemoryFlockExecutor::default();
        let ctrl = FlockController::new(CascadeOrchestrator {
            executor: exec,
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        });

        let mut catalog = BTreeMap::new();
        catalog.insert(
            "orders".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(10),
                ..Default::default()
            },
        );
        let opts = FlockControlOptions {
            max_ticks: Some(1),
            poll_interval_ms: 0,
            dry_run: false,
            stop_when_idle: false,
            force_refresh: false,
        };

        // Tick 1 at t=100_000ms: both DTs uninitialized -> both execute immediately.
        let r1 = ctrl.run_tick(1, &["orders"], &models, &mut catalog, 100_000, &opts)?;
        assert_eq!(r1.executed.len(), 2);
        assert_eq!(r1.executed[0].table, "clean_orders");
        assert_eq!(r1.executed[1].table, "daily_totals");
        assert_eq!(catalog["clean_orders"].last_refresh_ms, Some(100_000));
        assert_eq!(catalog["daily_totals"].last_refresh_ms, Some(100_000));

        // Base table advances to snap=11 at t=120_000ms (only 20s elapsed < 60s lag):
        // both waves must be DEFERRED, 0 jobs submitted!
        catalog.get_mut("orders").unwrap().current_snapshot_id = Some(11);
        let r2 = ctrl.run_tick(2, &["orders"], &models, &mut catalog, 120_000, &opts)?;
        assert!(r2.executed.is_empty());
        assert_eq!(r2.plan.deferred.len(), 2);
        assert_eq!(r2.plan.deferred[0].remaining_ms, 40_000);

        // At t=160_000ms (60s elapsed == effective lag): both become due and execute!
        let r3 = ctrl.run_tick(3, &["orders"], &models, &mut catalog, 160_000, &opts)?;
        assert_eq!(r3.executed.len(), 2);
        assert_eq!(r3.executed[0].table, "clean_orders");
        assert_eq!(r3.executed[1].table, "daily_totals");
        assert_eq!(
            catalog["clean_orders"].upstream_watermarks.get("orders"),
            Some(&11)
        );
        Ok(())
    }

    #[test]
    fn flock_controller_downstream_due_pulls_deferred_upstream_intermediate() -> Result<()> {
        // Intermediate DT has a 120s lag of its own, while downstream DT has a 30s lag;
        // suppose intermediate was refreshed at t=100_000 and downstream at t=50_000.
        // At t=110_000 (elapsed 10s for mid, 60s for sink), sink is DUE -> must pull
        // mid so both advance on the same root cut!
        let models = parse_models_sql(
            "CREATE DYNAMIC TABLE mid TARGET_LAG = '120 seconds' AS \
               SELECT id, amt FROM orders WHERE amt > 0; \
             CREATE DYNAMIC TABLE sink TARGET_LAG = '30 seconds' AS \
               SELECT id, SUM(amt) FROM mid GROUP BY id;",
        )?;
        let mut catalog = BTreeMap::new();
        catalog.insert(
            "orders".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(20),
                ..Default::default()
            },
        );
        catalog.insert(
            "mid".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(101),
                upstream_watermarks: BTreeMap::from([("orders".to_owned(), 10)]),
                last_refresh_ms: Some(100_000),
                ..Default::default()
            },
        );
        catalog.insert(
            "sink".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(102),
                upstream_watermarks: BTreeMap::from([("mid".to_owned(), 101)]),
                last_refresh_ms: Some(50_000),
                ..Default::default()
            },
        );

        let (_full, plan) = FlockController::<InMemoryFlockExecutor>::plan_tick(
            &["orders"],
            &models,
            &catalog,
            110_000,
            false,
        )?;
        let due_names: Vec<&str> = plan.due_waves.iter().map(|w| w.table.as_str()).collect();
        assert_eq!(due_names, vec!["mid", "sink"]);
        assert!(plan.deferred.is_empty());
        Ok(())
    }

    #[test]
    fn flock_controller_run_loop_stops_when_idle_and_honors_dry_run() -> Result<()> {
        let models = parse_models_sql(
            "CREATE DYNAMIC TABLE orders_dt TARGET_LAG = '10 seconds' AS \
               SELECT id, amt FROM orders;",
        )?;
        let ctrl = FlockController::new(CascadeOrchestrator {
            executor: InMemoryFlockExecutor::default(),
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        });

        let mut catalog = BTreeMap::from([(
            "orders".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(5),
                ..Default::default()
            },
        )]);

        // Dry run must not mutate catalog.
        let dry_opts = FlockControlOptions {
            max_ticks: Some(2),
            poll_interval_ms: 0,
            dry_run: true,
            stop_when_idle: true,
            force_refresh: false,
        };
        let dry_reports = ctrl.run_loop(
            &["orders"],
            &models,
            &mut catalog,
            &dry_opts,
            |t, _| Ok((t as i64) * 1_000),
            |_| Ok(()),
        )?;
        assert_eq!(dry_reports.len(), 1);
        assert!(dry_reports[0].dry_run);
        assert_eq!(dry_reports[0].plan.due_waves.len(), 1);
        assert!(!catalog.contains_key("orders_dt"));

        // Real run with stop_when_idle: tick 1 executes, tick 2 sees NoOp and stops!
        let live_opts = FlockControlOptions {
            max_ticks: Some(5),
            poll_interval_ms: 0,
            dry_run: false,
            stop_when_idle: true,
            force_refresh: false,
        };
        let mut persisted_commits = 0usize;
        let reports = ctrl.run_loop(
            &["orders"],
            &models,
            &mut catalog,
            &live_opts,
            |t, _| Ok((t as i64) * 10_000),
            |_| {
                persisted_commits += 1;
                Ok(())
            },
        )?;
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0].executed.len(), 1);
        assert!(reports[1].executed.is_empty());
        assert_eq!(reports[1].plan.up_to_date, vec!["orders_dt"]);
        assert_eq!(persisted_commits, 1);
        Ok(())
    }

    #[test]
    fn mid_cascade_failure_persists_wave1_and_does_not_mark_wave2_refreshed() -> Result<()> {
        use crate::client::FlockJobRecord;
        use crate::client::FlockJobRequest;

        struct FailSecondWaveExecutor {
            inner: InMemoryFlockExecutor,
        }
        impl FlockExecutor for FailSecondWaveExecutor {
            fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
                if req.sql.contains("daily_totals") {
                    crate::error::bail!(crate::error::FlockError::new(
                        "simulated downstream Flock job timeout"
                    ));
                }
                self.inner.submit(req)
            }
            fn poll(
                &self,
                job_id: &str,
                wait_ms: u64,
                tenant_id: Option<&str>,
            ) -> Result<FlockJobRecord> {
                self.inner.poll(job_id, wait_ms, tenant_id)
            }
            fn cancel(&self, job_id: &str, tenant_id: Option<&str>) -> Result<FlockJobRecord> {
                self.inner.cancel(job_id, tenant_id)
            }
        }

        let models = parse_models_sql(
            "CREATE DYNAMIC TABLE clean_orders TARGET_LAG = DOWNSTREAM AS \
               SELECT id, amt FROM orders WHERE amt > 0; \
             CREATE DYNAMIC TABLE daily_totals TARGET_LAG = '60 seconds' AS \
               SELECT id, SUM(amt) FROM clean_orders GROUP BY id;",
        )?;
        let ctrl = FlockController::new(CascadeOrchestrator {
            executor: FailSecondWaveExecutor {
                inner: InMemoryFlockExecutor::default(),
            },
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        });

        let dir = tempfile::tempdir().expect("create temporary directory for mid-cascade test");
        let state_path = dir.path().join("state.json");
        let mut catalog = BTreeMap::from([(
            "orders".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(10),
                ..Default::default()
            },
        )]);
        let opts = FlockControlOptions {
            max_ticks: Some(1),
            poll_interval_ms: 0,
            dry_run: false,
            stop_when_idle: false,
            force_refresh: false,
        };

        // Tick 1 fails on wave 2 (`daily_totals`) after wave 1 (`clean_orders`) committed.
        let err = ctrl
            .run_tick_with_commit_hook(1, &["orders"], &models, &mut catalog, 50_000, &opts, |st| {
                crate::loader::save_catalog_state_file_atomic(&state_path, st)
            })
            .unwrap_err();
        assert!(err.to_string().contains("simulated downstream"));

        // Failed attempts persist only diagnostics, never a publication or watermark.
        let persisted = crate::loader::load_catalog_state_file(&state_path)?;
        assert_eq!(
            persisted["clean_orders"].upstream_watermarks.get("orders"),
            Some(&10)
        );
        assert_eq!(persisted["clean_orders"].last_refresh_ms, Some(50_000));
        let failed = &persisted["daily_totals"];
        assert!(failed.current_snapshot_id.is_none() && failed.last_refresh_ms.is_none());
        assert!(failed.upstream_watermarks.is_empty() && failed.root_cut.is_empty());
        assert!(failed.last_run.as_ref().unwrap().error.is_some());

        // Retry from persisted disk state: wave 1 is NoOp, ONLY wave 2 executes!
        let retry_ctrl = FlockController::new(CascadeOrchestrator {
            executor: InMemoryFlockExecutor::default(),
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        });
        let mut resumed = persisted;
        let r2 = retry_ctrl.run_tick(2, &["orders"], &models, &mut resumed, 51_000, &opts)?;
        assert_eq!(r2.plan.up_to_date, vec!["clean_orders"]);
        assert_eq!(r2.executed.len(), 1);
        assert_eq!(r2.executed[0].table, "daily_totals");
        assert_eq!(resumed["daily_totals"].last_refresh_ms, Some(51_000));
        Ok(())
    }

    #[test]
    fn empty_source_table_does_not_block_independent_dag_branch_in_control() -> Result<()> {
        let models = parse_models_sql(
            "CREATE DYNAMIC TABLE empty_dt TARGET_LAG = '30 seconds' AS \
               SELECT id FROM empty_src; \
             CREATE DYNAMIC TABLE active_dt TARGET_LAG = '30 seconds' AS \
               SELECT id, amt FROM active_src;",
        )?;
        let ctrl = FlockController::new(CascadeOrchestrator {
            executor: InMemoryFlockExecutor::default(),
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        });

        let mut catalog = BTreeMap::from([
            (
                "empty_src".to_owned(),
                TableCatalogState {
                    current_snapshot_id: None,
                    ..Default::default()
                },
            ),
            (
                "active_src".to_owned(),
                TableCatalogState {
                    current_snapshot_id: Some(7),
                    ..Default::default()
                },
            ),
        ]);
        let opts = FlockControlOptions {
            max_ticks: Some(1),
            poll_interval_ms: 0,
            dry_run: false,
            stop_when_idle: false,
            force_refresh: false,
        };

        // Tick 1: `empty_dt` stays NoOp waiting on first snapshot; `active_dt` refreshes cleanly!
        let r1 = ctrl.run_tick(
            1,
            &["empty_src", "active_src"],
            &models,
            &mut catalog,
            10_000,
            &opts,
        )?;
        assert_eq!(r1.plan.deferred[0].reason, "missing_source");
        assert_eq!(r1.executed.len(), 1);
        assert_eq!(r1.executed[0].table, "active_dt");

        // Once `empty_src` receives its first snapshot, Tick 2 picks up `empty_dt` immediately!
        catalog.get_mut("empty_src").unwrap().current_snapshot_id = Some(1);
        let r2 = ctrl.run_tick(
            2,
            &["empty_src", "active_src"],
            &models,
            &mut catalog,
            11_000,
            &opts,
        )?;
        assert_eq!(r2.plan.up_to_date, vec!["active_dt"]);
        assert_eq!(r2.executed.len(), 1);
        assert_eq!(r2.executed[0].table, "empty_dt");
        Ok(())
    }
    #[test]
    fn blocked_quality_keeps_cut_and_forced_recompute_until_success() -> Result<()> {
        let models=parse_models_sql("CREATE DYNAMIC TABLE a TARGET_LAG = '60 seconds' CHECK (nonnegative: amt >= 0) AS SELECT amt FROM orders;
        CREATE DYNAMIC TABLE b TARGET_LAG = '60 seconds' AS SELECT amt FROM a;
        CREATE DYNAMIC TABLE c TARGET_LAG = '60 seconds' AS SELECT amt FROM b;
        CREATE DYNAMIC TABLE independent TARGET_LAG = '60 seconds' ASSERT (amt>0) ON FAILURE WARN AS SELECT amt FROM orders;")?;
        let ctrl = FlockController::new(CascadeOrchestrator {
            executor: InMemoryFlockExecutor::default(),
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        });
        let mut state = BTreeMap::from([
            (
                "orders".into(),
                TableCatalogState {
                    current_snapshot_id: Some(20),
                    ..Default::default()
                },
            ),
            (
                "a".into(),
                TableCatalogState {
                    current_snapshot_id: Some(22),
                    last_refresh_ms: Some(50),
                    root_cut: BTreeMap::from([("orders".into(), 18)]),
                    upstream_watermarks: BTreeMap::from([("orders".into(), 18)]),
                    force_full_recompute: true,
                    ..Default::default()
                },
            ),
        ]);
        let report = ctrl.run_tick(1, &["orders"], &models, &mut state, 51, &Default::default())?;
        let a = &state["a"];
        assert_eq!(a.current_snapshot_id, Some(22));
        assert_eq!(a.last_refresh_ms, Some(50));
        assert_eq!(a.root_cut["orders"], 18);
        assert_eq!(a.upstream_watermarks["orders"], 18);
        assert!(a.force_full_recompute);
        assert_eq!(
            a.last_run.as_ref().unwrap().quality_gate[0].violations,
            Some(10)
        );
        assert_eq!(
            report
                .executed
                .iter()
                .filter(|w| w.blocker.as_deref() == Some("quality_blocked"))
                .count(),
            3
        );
        assert!(!state.contains_key("b") && !state.contains_key("c"));
        assert!(state["independent"].current_snapshot_id.is_some());
        let mut fixed = models;
        fixed[0].checks.clear();
        let retry = ctrl.run_tick(2, &["orders"], &fixed, &mut state, 52, &Default::default())?;
        assert_eq!(retry.executed[0].mode, CascadeMode::Full);
        assert!(!state["a"].force_full_recompute);
        assert_eq!(state["a"].root_cut["orders"], 20);
        assert!(state["c"].current_snapshot_id.is_some());
        assert!(
            ctrl.run_tick(3, &["orders"], &fixed, &mut state, 53, &Default::default())?
                .executed
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn paused_ancestor_fences_initialized_descendants_even_with_force() -> Result<()> {
        let models = parse_models_sql(
            "CREATE DYNAMIC TABLE a AS SELECT id FROM src;
            CREATE DYNAMIC TABLE b AS SELECT id FROM a;
            CREATE DYNAMIC TABLE c TARGET_LAG = '10 seconds' AS SELECT id FROM b;",
        )?;
        let mut state = BTreeMap::from([(
            "src".into(),
            TableCatalogState {
                current_snapshot_id: Some(1),
                ..Default::default()
            },
        )]);
        let ctrl = FlockController::new(CascadeOrchestrator {
            executor: InMemoryFlockExecutor::default(),
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        });
        ctrl.run_tick(1, &["src"], &models, &mut state, 0, &Default::default())?;
        state.get_mut("a").unwrap().paused = true;
        state.get_mut("c").unwrap().force_full_recompute = true;
        let before = state.clone();
        let report = ctrl.run_tick(
            2,
            &["src"],
            &models,
            &mut state,
            1,
            &FlockControlOptions {
                force_refresh: true,
                ..Default::default()
            },
        )?;
        assert!(report.executed.is_empty());
        assert_eq!(state, before);
        assert_eq!(
            report
                .plan
                .deferred
                .iter()
                .map(|w| w.reason.as_str())
                .collect::<Vec<_>>(),
            ["paused", "upstream_paused", "upstream_paused"]
        );
        state.get_mut("a").unwrap().paused = false;
        let r = ctrl.run_tick(3, &["src"], &models, &mut state, 2, &Default::default())?;
        assert_eq!(r.executed.len(), 1);
        assert_eq!(r.executed[0].mode, CascadeMode::Full);
        Ok(())
    }
}
