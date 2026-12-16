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

use std::time::Duration;

use gooseflow_plan::DynamicTableSpec;
use gooseflow_plan::LogicalPlan;
use gooseflow_plan::PlanError;
use gooseflow_plan::RefreshMode;
use gooseflow_plan::sim::*;

fn config() -> SimulationConfig {
    SimulationConfig {
        horizon_ms: 50,
        seed: 17,
        workers: 2,
        memory_credit_bytes: 100,
        poll_ms: 1,
        max_observation_age_ms: 5,
        shed_at: None,
    }
}

fn source(name: &str, n: usize, interval_ms: u64) -> Source {
    Source {
        name: name.into(),
        snapshots: n,
        interval_ms,
        ..Default::default()
    }
}

fn add(s: &mut SimulationScenario, name: &str, sources: &[&str], duration: u64) {
    s.tables.push(DynamicTableSpec {
        name: name.into(),
        sources: sources.iter().map(|s| s.to_string()).collect(),
        target_lag: Duration::from_millis(10),
        refresh_mode: RefreshMode::Auto,
        query_plan: LogicalPlan::UnionAll(
            sources
                .iter()
                .map(|s| LogicalPlan::Scan(s.to_string()))
                .collect(),
        ),
        thresholds: Default::default(),
    });
    let model = Cost {
        fixed_ms: duration,
        fixed_bytes: 10,
        ..Default::default()
    };
    s.costs.insert(
        name.into(),
        TableCost {
            full: model,
            incremental: model,
            ..Default::default()
        },
    );
}

fn simple(n: usize, interval: u64) -> SimulationScenario {
    let mut s = SimulationScenario {
        sources: vec![source("x", n, interval)],
        ..Default::default()
    };
    add(&mut s, "a", &["x"], 4);
    s
}

fn run(c: &SimulationConfig, s: &SimulationScenario) -> SimulationReport {
    let r = simulate(c, s).unwrap();
    assert!(r.peak_memory_bytes <= c.memory_credit_bytes);
    // Independently recompute published frontiers and occupied worker time
    // from the trace, ignoring maintenance and unfinished jobs.
    let mut busy = 0;
    for (name, t) in &r.tables {
        let mut latest = None;
        for job in r.jobs.iter().filter(|j| &j.table == name) {
            busy += job.finish_ms.min(c.horizon_ms) - job.start_ms;
            if job.work != Work::Compact && job.finish_ms <= c.horizon_ms {
                latest = Some(&job.cut);
            }
        }
        for (root, ordinal) in &t.committed {
            assert_eq!(*ordinal, latest.map_or(0, |cut| cut[root]));
        }
        let pending: usize = t
            .committed
            .iter()
            .map(|(root, n)| r.observed.get(root).copied().unwrap_or(0) - n)
            .sum();
        assert_eq!(pending, t.pending);
    }
    assert_eq!(busy, r.busy_worker_ms);
    r
}

fn modes(s: &SimulationScenario) -> Vec<Work> {
    run(&config(), s).jobs.into_iter().map(|j| j.work).collect()
}

#[test]
fn steady_state() {
    let r = run(&config(), &simple(5, 10));
    assert_eq!(r.tables["a"].refreshes, 5);
    assert_eq!(r.tables["a"].lag, Lag::Current);
    assert_eq!(r.tables["a"].max_lag_ms, 4);
    assert_eq!(r.busy_worker_ms, 20);
}

#[test]
fn idle_source_no_refresh() {
    let r = run(&config(), &simple(0, 1));
    assert!(r.jobs.is_empty());
    assert_eq!(r.tables["a"].lag, Lag::Current);
}

#[test]
fn burst_coalesces() {
    let r = run(&config(), &simple(1000, 0));
    assert_eq!(r.jobs.len(), 1);
    assert_eq!(r.jobs[0].cut["x"], 1000);
}

#[test]
fn arrival_during_work_does_not_move_pinned_cut() {
    let r = run(&config(), &simple(5, 1));
    assert_eq!(r.jobs[0].cut["x"], 1);
    assert_eq!(r.jobs[1].cut["x"], 5);
    assert_eq!(r.jobs[1].start_ms, 4);
}

#[test]
fn horizon_completion_is_visible() {
    let r = run(
        &SimulationConfig {
            horizon_ms: 4,
            ..config()
        },
        &simple(2, 4),
    );
    assert_eq!(r.jobs.len(), 1);
    assert_eq!(r.tables["a"].committed["x"], 1);
    assert_eq!(r.tables["a"].lag, Lag::Pending(0));
}

#[test]
fn unfinished_work_stays_pending() {
    let r = run(
        &SimulationConfig {
            horizon_ms: 2,
            ..config()
        },
        &simple(1, 0),
    );
    assert_eq!(r.busy_worker_ms, 2);
    assert_eq!(r.tables["a"].lag, Lag::Pending(2));
    assert_eq!(r.tables["a"].refreshes, 0);
}

#[test]
fn continuous_overload() {
    let mut s = simple(100, 1);
    s.costs.get_mut("a").unwrap().incremental.per_snapshot_bytes = 90;
    s.tables[0].refresh_mode = RefreshMode::Incremental;
    let t = &run(&config(), &s).tables["a"];
    assert_eq!(t.pending, 39);
    assert_eq!(t.lag, Lag::Pending(38));
    assert!(t.missed_targets > 0);
}

#[test]
fn deadlines_override_lexical_order() {
    let mut s = simple(1, 0);
    add(&mut s, "z", &["x"], 2);
    s.tables[1].target_lag = Duration::from_millis(1);
    let r = run(
        &SimulationConfig {
            workers: 1,
            ..config()
        },
        &s,
    );
    assert_eq!(r.jobs[0].table, "z");
    assert_eq!(r.tables["z"].missed_targets, 1);
}

#[test]
fn ties_ignore_declaration_order() {
    let mut s = simple(1, 0);
    add(&mut s, "b", &["x"], 1);
    let c = SimulationConfig {
        workers: 1,
        ..config()
    };
    let r = run(&c, &s);
    s.tables.reverse();
    assert_eq!(run(&c, &s), r);
    assert_eq!(r.jobs[0].table, "a");
}

#[test]
fn exact_deadline_is_not_missed() {
    let mut s = simple(1, 0);
    s.tables[0].target_lag = Duration::from_millis(4);
    assert_eq!(run(&config(), &s).tables["a"].missed_targets, 0);
}

fn diamond() -> SimulationScenario {
    let mut s = simple(4, 0);
    add(&mut s, "fast", &["x"], 1);
    add(&mut s, "out", &["a", "fast"], 1);
    s
}

#[test]
fn consistent_root_cut_pins_history() {
    let r = run(&config(), &diamond());
    let outs: Vec<_> = r.jobs.iter().filter(|j| j.table == "out").collect();
    assert_eq!(outs[0].cut["x"], 1);
    assert_eq!(outs.last().unwrap().cut["x"], 4);
    for out in outs {
        for parent in ["a", "fast"] {
            assert!(
                r.jobs
                    .iter()
                    .any(|j| j.table == parent && j.finish_ms <= out.start_ms && j.cut == out.cut)
            );
        }
    }
    assert_eq!(r.tables["out"].committed.len(), 1);
}

#[test]
fn downstream_lag_includes_upstream_time() {
    let mut s = simple(1, 0);
    add(&mut s, "b", &["a"], 8);
    let r = run(&config(), &s);
    assert_eq!(r.tables["b"].max_lag_ms, 12);
    assert_eq!(r.tables["b"].missed_targets, 1);
}

#[test]
fn blocked_branch_prevents_mixed_cut() {
    let mut s = diamond();
    s.costs.get_mut("a").unwrap().full.fixed_bytes = 101;
    let r = run(&config(), &s);
    assert_eq!(r.tables["out"].refreshes, 0);
    assert_eq!(r.tables["out"].pending, 4);
    assert_eq!(r.tables["fast"].pending, 0);
}

#[test]
fn direct_and_indirect_path_share_one_anchor() {
    let mut s = simple(3, 0);
    add(&mut s, "b", &["x", "a"], 1);
    let r = run(&config(), &s);
    assert_eq!(r.tables["b"].committed["x"], 3);
    assert_eq!(r.jobs.iter().find(|j| j.table == "b").unwrap().start_ms, 4);
}

#[test]
fn idle_dimension_does_not_stall_stream() {
    let mut s = simple(3, 10);
    s.sources.push(source("y", 0, 10));
    add(&mut s, "b", &["a", "y"], 1);
    let r = run(&config(), &s);
    assert_eq!(r.tables["b"].committed["x"], 3);
    assert_eq!(r.tables["b"].committed["y"], 0);
}

#[test]
fn partitioned_cuts_preserve_all_changes() {
    let mut s = simple(7, 0);
    let cost = s.costs.get_mut("a").unwrap();
    cost.full.per_snapshot_bytes = 30;
    cost.incremental.per_snapshot_bytes = 30;
    let r = run(&config(), &s);
    assert_eq!(
        r.jobs.iter().map(|j| j.cut["x"]).collect::<Vec<_>>(),
        [3, 6, 7]
    );
    assert_eq!(r.tables["a"].split_cuts, 2);
    assert_eq!(r.peak_memory_bytes, 100);
    assert_eq!(r.tables["a"].pending, 0);
}

#[test]
fn indivisible_memory_infeasible() {
    let r = run(
        &SimulationConfig {
            memory_credit_bytes: 9,
            ..config()
        },
        &simple(3, 0),
    );
    assert!(r.tables["a"].memory_infeasible);
    assert_eq!(r.tables["a"].pending, 3);
    assert!(r.jobs.is_empty());
}

#[test]
fn shared_credit_serializes_workers() {
    let mut s = simple(1, 0);
    add(&mut s, "b", &["x"], 2);
    let r = run(
        &SimulationConfig {
            memory_credit_bytes: 19,
            ..config()
        },
        &s,
    );
    assert_eq!(r.peak_workers, 1);
    assert_eq!(r.jobs[1].start_ms, 4);
    assert!(!r.tables["b"].memory_infeasible);
}

#[test]
fn worker_scale_out() {
    let mut s = simple(1, 0);
    add(&mut s, "b", &["x"], 2);
    s.scale.insert(1, 2);
    let r = run(
        &SimulationConfig {
            workers: 1,
            ..config()
        },
        &s,
    );
    assert_eq!(r.jobs[1].start_ms, 1);
    assert_eq!(r.peak_workers, 2);
}

#[test]
fn downscale_drains_inflight() {
    let mut s = simple(2, 3);
    s.scale.extend([(1, 0), (10, 1)]);
    let r = run(&config(), &s);
    assert_eq!(r.jobs[0].finish_ms, 4);
    assert_eq!(r.jobs[1].start_ms, 10);
}

#[test]
fn zero_workers_measures_demand() {
    let r = run(
        &SimulationConfig {
            workers: 0,
            ..config()
        },
        &simple(20, 1),
    );
    assert_eq!(r.tables["a"].lag, Lag::Pending(50));
    assert_eq!(r.tables["a"].pending, 20);
    assert_eq!(r.busy_worker_ms, 0);
}

fn maintenance() -> SimulationScenario {
    let mut s = simple(3, 5);
    s.costs.get_mut("a").unwrap().compaction = Some(Compaction {
        debt_per_snapshot_bytes: 10,
        threshold_bytes: 20,
        duration_ms: 6,
        memory_bytes: 50,
    });
    s
}

#[test]
fn compaction_clears_only_previous_debt() {
    let r = run(&config(), &maintenance());
    assert_eq!(r.tables["a"].compactions, 1);
    assert_eq!(r.tables["a"].debt_bytes, 10);
    assert_eq!(r.jobs[2].work, Work::Compact);
    assert_eq!(r.jobs[3].start_ms, 15);
}

#[test]
fn unfinished_compaction_preserves_debt() {
    let r = run(
        &SimulationConfig {
            horizon_ms: 13,
            ..config()
        },
        &maintenance(),
    );
    assert_eq!(r.tables["a"].debt_bytes, 20);
    assert_eq!(r.tables["a"].compactions, 0);
}

#[test]
fn maintenance_requires_credit() {
    let r = run(
        &SimulationConfig {
            memory_credit_bytes: 49,
            ..config()
        },
        &maintenance(),
    );
    assert!(r.tables["a"].memory_infeasible);
    assert_eq!(r.tables["a"].debt_bytes, 20);
    assert_eq!(r.tables["a"].pending, 1);
}

#[test]
fn shedding_defers_without_loss() {
    let mut s = simple(5, 0);
    add(&mut s, "optional", &["x"], 1);
    s.costs.get_mut("optional").unwrap().optional = true;
    let r = run(
        &SimulationConfig {
            shed_at: Some(3),
            ..config()
        },
        &s,
    );
    assert_eq!(r.tables["optional"].shed_ms, 4);
    assert_eq!(r.tables["optional"].committed["x"], 5);
}

#[test]
fn required_dependency_cannot_be_shed() {
    let mut s = simple(2, 0);
    s.costs.get_mut("a").unwrap().optional = true;
    add(&mut s, "b", &["a"], 1);
    let r = run(
        &SimulationConfig {
            shed_at: Some(1),
            ..config()
        },
        &s,
    );
    assert_eq!(r.tables["b"].pending, 0);
    assert_eq!(r.tables["a"].shed_ms, 0);
}

#[test]
fn explicit_full_never_uses_incremental() {
    let mut s = simple(3, 10);
    s.tables[0].refresh_mode = RefreshMode::Full;
    assert_eq!(modes(&s), [Work::Full; 3]);
}

#[test]
fn explicit_incremental_bootstraps_once() {
    let mut s = simple(3, 10);
    s.tables[0].refresh_mode = RefreshMode::Incremental;
    s.costs.get_mut("a").unwrap().full.fixed_ms = 1;
    assert_eq!(
        modes(&s),
        [Work::Full, Work::Incremental, Work::Incremental]
    );
}

#[test]
fn strict_incremental_cannot_substitute_full_on_rejection() {
    let mut s = simple(3, 10);
    s.tables[0].refresh_mode = RefreshMode::Incremental;
    s.costs.get_mut("a").unwrap().incremental.fixed_bytes = 101;
    let r = run(&config(), &s);
    assert_eq!(r.tables["a"].pending, 2);
    assert!(r.tables["a"].memory_infeasible);
}

#[test]
fn auto_chooses_faster_feasible_mode_as_base_grows() {
    let mut s = simple(4, 10);
    let c = s.costs.get_mut("a").unwrap();
    c.full.fixed_ms = 0;
    c.full.per_snapshot_ms = 2;
    c.incremental.fixed_ms = 5;
    assert_eq!(
        modes(&s),
        [Work::Full, Work::Full, Work::Incremental, Work::Incremental]
    );
}

#[test]
fn auto_falls_back_when_incremental_wont_fit() {
    let mut s = simple(2, 10);
    s.costs.get_mut("a").unwrap().incremental.fixed_bytes = 101;
    assert_eq!(modes(&s), [Work::Full, Work::Full]);
}

#[test]
fn auto_falls_back_when_full_wont_fit() {
    let mut s = simple(2, 10);
    let c = s.costs.get_mut("a").unwrap();
    c.full.per_snapshot_bytes = 60;
    c.full.fixed_ms = 1;
    assert_eq!(modes(&s), [Work::Full, Work::Incremental]);
}

#[test]
fn unsupported_operator_respects_mode() {
    let mut s = simple(3, 10);
    s.tables[0].query_plan = LogicalPlan::TopK(Box::new(LogicalPlan::Scan("x".into())));
    assert_eq!(modes(&s), [Work::Full; 3]);
    s.tables[0].refresh_mode = RefreshMode::Incremental;
    assert!(matches!(
        simulate(&config(), &s),
        Err(SimulationError::Plan(PlanError::IncrementalRejected(_)))
    ));
}

#[test]
fn stale_observation_never_reports_current() {
    let mut c = SimulationConfig {
        horizon_ms: 5,
        poll_ms: 10,
        ..config()
    };
    let s = simple(1, 0);
    assert_eq!(run(&c, &s).tables["a"].lag, Lag::Current);
    c.horizon_ms = 9;
    let r = run(&c, &s);
    assert_eq!(r.tables["a"].lag, Lag::Unknown);
    assert_eq!(r.tables["a"].unknown_ms, 3);
    c.horizon_ms = 10;
    assert_eq!(run(&c, &s).tables["a"].lag, Lag::Current);
}

#[test]
fn poll_failure_freezes_admission_until_reverified() {
    let mut s = simple(3, 1);
    s.sources[0].outages.push((2, 12));
    let r = run(&config(), &s);
    assert_eq!(r.tables["a"].unknown_ms, 10);
    assert_eq!(r.jobs[1].start_ms, 12);
    assert_eq!(r.tables["a"].max_lag_ms, 15);
}

#[test]
fn observation_starts_at_first_success_not_external_commit() {
    let mut s = simple(2, 5);
    s.sources[0].outages.push((0, 30));
    let r = run(&config(), &s);
    assert_eq!(r.jobs[0].start_ms, 30);
    assert_eq!(r.tables["a"].max_lag_ms, 4);
    assert_eq!(r.jobs.len(), 1);
}

#[test]
fn one_missing_root_marks_only_descendants_unknown() {
    let mut s = simple(1, 0);
    let mut y = source("y", 1, 0);
    y.outages.push((0, 60));
    s.sources.push(y);
    add(&mut s, "b", &["x", "y"], 1);
    let r = run(&config(), &s);
    assert_eq!(r.tables["a"].lag, Lag::Current);
    assert_eq!(r.tables["b"].lag, Lag::Unknown);
    assert_eq!(r.tables["b"].refreshes, 0);
}

#[test]
fn seed_replays_byte_for_byte() {
    let mut s = simple(25, 2);
    s.sources[0].jitter_ms = 7;
    let c = config();
    let r = run(&c, &s);
    let encoded = serde_json::to_vec(&r).unwrap();
    for _ in 0..10 {
        assert_eq!(serde_json::to_vec(&run(&c, &s)).unwrap(), encoded);
    }
    assert_ne!(r.jobs, run(&SimulationConfig { seed: 128, ..c }, &s).jobs);
}

#[test]
fn scenario_and_report_are_portable() {
    let mut s = diamond();
    s.scale.insert(3, 4);
    let c = config();
    let r = run(&c, &s);
    let restored = simulate(
        &serde_json::from_slice(&serde_json::to_vec(&c).unwrap()).unwrap(),
        &serde_json::from_slice(&serde_json::to_vec(&s).unwrap()).unwrap(),
    )
    .unwrap();
    assert_eq!(restored, r);
    assert_eq!(
        serde_json::from_slice::<SimulationReport>(&serde_json::to_vec(&r).unwrap()).unwrap(),
        r
    );
}

#[test]
fn invalid_graph_reuses_dag_error() {
    let mut s = simple(1, 1);
    s.sources.clear();
    assert!(matches!(
        simulate(&config(), &s),
        Err(SimulationError::Plan(PlanError::MissingSource { .. }))
    ));
}

#[test]
fn missing_model_fails_before_dispatch() {
    let mut s = simple(1, 1);
    s.costs.clear();
    assert_eq!(
        simulate(&config(), &s),
        Err(SimulationError::MissingCost("a".into()))
    );
}

#[test]
fn zero_intervals_cannot_spin() {
    let c = SimulationConfig {
        poll_ms: 0,
        ..config()
    };
    assert!(matches!(
        simulate(&c, &simple(1, 0)),
        Err(SimulationError::InvalidConfig(_))
    ));
    let mut s = maintenance();
    s.costs
        .get_mut("a")
        .unwrap()
        .compaction
        .as_mut()
        .unwrap()
        .threshold_bytes = 0;
    assert!(matches!(
        simulate(&config(), &s),
        Err(SimulationError::InvalidConfig(_))
    ));
}

#[test]
fn visibility_percentile_counts_snapshots_not_batches() {
    let mut s = simple(20, 1);
    s.scale.insert(20, 1);
    let r = run(
        &SimulationConfig {
            workers: 0,
            ..config()
        },
        &s,
    );
    // One batch finishes at 24. The twenty visibility latencies range from 5 to 24.
    assert_eq!(r.tables["a"].p95_visibility_ms, Some(23));
    assert_eq!(r.tables["a"].max_lag_ms, 24);
    assert_eq!(r.tables["a"].refreshes, 1);
    assert_eq!(
        run(&config(), &simple(0, 0)).tables["a"].p95_visibility_ms,
        None
    );
}
