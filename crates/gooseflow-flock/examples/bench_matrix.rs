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

use std::collections::BTreeMap;
use std::time::Instant;

use gooseflow_flock::CascadeOrchestrator;
use gooseflow_flock::FlockControlOptions;
use gooseflow_flock::FlockController;
use gooseflow_flock::Result;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::build_cascade_plan;
use gooseflow_flock::parse_models_sql;
use serde::Serialize;
#[derive(Debug, Serialize)]
struct M5Summary {
    tables: usize,
    ticks: usize,
    plan_tick_p50_ms: f64,
    plan_tick_p95_ms: f64,
    plan_tick_p99_ms: f64,
    plan_tick_max_ms: f64,
    status_p50_ms: f64,
    status_p95_ms: f64,
    status_p99_ms: f64,
    state_bytes_tick_100: usize,
    state_bytes_tick_500: usize,
    state_bytes_tick_1000: usize,
    rss_before_mib: f64,
    rss_after_mib: f64,
    rss_delta_mib: f64,
}

fn read_proc_kib(key: &str) -> f64 {
    let Ok(text) = std::fs::read_to_string("/proc/self/status") else {
        return 0.0;
    };
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix(key) {
            let kb = rest
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<f64>().ok())
                .unwrap_or(0.0);
            return kb / 1024.0;
        }
    }
    0.0
}

fn current_rss_mib() -> f64 {
    read_proc_kib("VmRSS:")
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (((sorted.len() - 1) as f64) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn run_m5() -> Result<M5Summary> {
    // 100 Flow Tables across 10 base tables (chains + diamonds + fanouts) x 1,000 ticks
    let mut base_names = Vec::new();
    for b in 0..10 {
        base_names.push(format!("base_{b}"));
    }
    let base_refs: Vec<&str> = base_names.iter().map(String::as_str).collect();

    let mut sql = String::new();
    for g in 0..10 {
        // 10 DTs per base table: 5-step chain + 2 diamond branches + 1 diamond sink + 2 fan-outs
        sql.push_str(&format!(
            "CREATE FLOW TABLE dt_{g}_0 FRESHNESS = DOWNSTREAM AS SELECT id, uid, amt FROM base_{g} WHERE amt > 0;\n"
        ));
        for d in 1..=4 {
            let fresh = if d == 4 { "'60s'" } else { "DOWNSTREAM" };
            sql.push_str(&format!(
                "CREATE FLOW TABLE dt_{g}_{d} FRESHNESS = {fresh} AS SELECT id, uid, amt FROM dt_{g}_{} WHERE amt > {d};\n",
                d - 1
            ));
        }
        sql.push_str(&format!(
            "CREATE FLOW TABLE dt_{g}_5 FRESHNESS = DOWNSTREAM AS SELECT id, uid, amt FROM base_{g} WHERE amt > 10;\n"
        ));
        sql.push_str(&format!(
            "CREATE FLOW TABLE dt_{g}_6 FRESHNESS = DOWNSTREAM AS SELECT uid, COUNT(*) AS cnt FROM base_{g} GROUP BY uid;\n"
        ));
        sql.push_str(&format!(
            "CREATE FLOW TABLE dt_{g}_7 FRESHNESS = '30s' AS SELECT a.id, a.amt, b.cnt FROM dt_{g}_5 a JOIN dt_{g}_6 b ON a.uid = b.uid;\n"
        ));
        sql.push_str(&format!(
            "CREATE FLOW TABLE dt_{g}_8 FRESHNESS = '120s' AS SELECT uid, SUM(amt) AS total FROM dt_{g}_0 GROUP BY uid;\n"
        ));
        sql.push_str(&format!(
            "CREATE FLOW TABLE dt_{g}_9 FRESHNESS = '300s' AS SELECT id, amt FROM dt_{g}_0 WHERE amt > 50;\n"
        ));
    }
    let models = parse_models_sql(&sql)?;
    assert_eq!(models.len(), 100);

    let ctrl = FlockController::new(CascadeOrchestrator {
        executor: gooseflow_flock::InMemoryFlockExecutor::default(),
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    });
    let mut catalog = BTreeMap::new();
    for b in &base_names {
        catalog.insert(
            b.clone(),
            TableCatalogState {
                current_snapshot_id: Some(1),
                ..Default::default()
            },
        );
    }

    let rss_before = current_rss_mib();
    let mut plan_lat = Vec::with_capacity(1_000);
    let mut status_lat = Vec::with_capacity(1_000);
    let mut state_bytes_100 = 0usize;
    let mut state_bytes_500 = 0usize;
    let mut state_bytes_1000 = 0usize;

    let opts = FlockControlOptions {
        max_ticks: Some(1),
        poll_interval_ms: 0,
        dry_run: false,
        stop_when_idle: false,
        force_refresh: false,
        ..Default::default()
    };

    for tick in 1..=1_000u64 {
        let now_ms = (tick as i64) * 15_000;
        // Advance one base table snapshot per tick (realistic rolling ingest)
        let b_idx = (tick as usize) % base_names.len();
        let entry = catalog.get_mut(&base_names[b_idx]).unwrap();
        let next_snap = entry.current_snapshot_id.unwrap_or(0) + 1;
        entry.current_snapshot_id = Some(next_snap);

        let tp = Instant::now();
        let _ = FlockController::<gooseflow_flock::InMemoryFlockExecutor>::plan_tick(
            &base_refs, &models, &catalog, now_ms, false,
        )?;
        plan_lat.push(tp.elapsed().as_secs_f64() * 1000.0);

        // Execute tick (only due waves run)
        ctrl.run_tick(tick, &base_refs, &models, &mut catalog, now_ms, &opts)?;
        // Clear in-memory executor submitted log so RSS reflects controller/state, not test mock
        // Vec
        ctrl.orchestrator.executor.submitted.lock().unwrap().clear();

        let ts = Instant::now();
        let _ = build_cascade_plan(&base_refs, &models, &catalog)?;
        status_lat.push(ts.elapsed().as_secs_f64() * 1000.0);

        if matches!(tick, 100 | 500 | 1_000) {
            let bytes = serde_json::to_vec(&catalog).unwrap().len();
            match tick {
                100 => state_bytes_100 = bytes,
                500 => state_bytes_500 = bytes,
                1_000 => state_bytes_1000 = bytes,
                _ => {}
            }
        }
    }

    let rss_after = current_rss_mib();
    plan_lat.sort_by(|a, b| a.total_cmp(b));
    status_lat.sort_by(|a, b| a.total_cmp(b));

    let summary = M5Summary {
        tables: models.len(),
        ticks: 1_000,
        plan_tick_p50_ms: percentile(&plan_lat, 0.50),
        plan_tick_p95_ms: percentile(&plan_lat, 0.95),
        plan_tick_p99_ms: percentile(&plan_lat, 0.99),
        plan_tick_max_ms: *plan_lat.last().unwrap_or(&0.0),
        status_p50_ms: percentile(&status_lat, 0.50),
        status_p95_ms: percentile(&status_lat, 0.95),
        status_p99_ms: percentile(&status_lat, 0.99),
        state_bytes_tick_100: state_bytes_100,
        state_bytes_tick_500: state_bytes_500,
        state_bytes_tick_1000: state_bytes_1000,
        rss_before_mib: rss_before,
        rss_after_mib: rss_after,
        rss_delta_mib: (rss_after - rss_before).max(0.0),
    };
    eprintln!(
        "[M5] 100 DTs x 1000 ticks: plan_tick p50={:.2}ms p95={:.2}ms p99={:.2}ms max={:.2}ms | status p50={:.2}ms p99={:.2}ms | catalog_bytes={}B->{}B->{}B | rss_delta={:.1}MiB",
        summary.plan_tick_p50_ms,
        summary.plan_tick_p95_ms,
        summary.plan_tick_p99_ms,
        summary.plan_tick_max_ms,
        summary.status_p50_ms,
        summary.status_p99_ms,
        summary.state_bytes_tick_100,
        summary.state_bytes_tick_500,
        summary.state_bytes_tick_1000,
        summary.rss_delta_mib,
    );
    Ok(summary)
}

// Measure planning cost only. Row counts are estimates, never materialized by this client.
fn bench_plan(query: &str, rows: usize) -> Result<serde_json::Value> {
    let models = parse_models_sql(&format!("CREATE FLOW TABLE a FRESHNESS='1s' AS {query};"))?;
    let mut state = BTreeMap::new();
    let start = Instant::now();
    let mut waves = 0;
    for snapshot in 1..=1000 {
        state.insert(
            "orders".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(snapshot),
                ..Default::default()
            },
        );
        let plan = build_cascade_plan(&["orders"], &models, &state)?;
        waves += plan.waves.len();
        std::hint::black_box(plan);
    }
    Ok(
        serde_json::json!({"requested_source_rows":rows,"waves":waves,"planning_ms":start.elapsed().as_secs_f64()*1000.0}),
    )
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut suite = "all".to_owned();
    let mut m1_rows = 1_000_000usize;
    let mut m3_rows = 1_000_000usize;
    let mut json_out: Option<std::path::PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--suite" => {
                i += 1;
                suite = args[i].clone();
            }
            "--m1-rows" => {
                i += 1;
                m1_rows = args[i].parse().expect("valid --m1-rows");
            }
            "--m3-rows" => {
                i += 1;
                m3_rows = args[i].parse().expect("valid --m3-rows");
            }
            "--json" => {
                i += 1;
                json_out = Some(std::path::PathBuf::from(&args[i]));
            }
            other => panic!("unknown arg `{other}`"),
        }
        i += 1;
    }

    let mut report = serde_json::Map::new();
    if suite == "all" || suite == "m1" {
        report.insert(
            "m1_churn".into(),
            bench_plan("SELECT id FROM orders WHERE amt > 0", m1_rows)?,
        );
    }
    if suite == "all" || suite == "m2" {
        report.insert("m2_topology".into(),bench_plan("SELECT id FROM orders; CREATE FLOW TABLE b FRESHNESS='1s' AS SELECT id FROM a; CREATE FLOW TABLE c FRESHNESS='1s' AS SELECT a.id FROM a JOIN b ON a.id=b.id",200_000)?);
    }
    if suite == "all" || suite == "m3" {
        report.insert(
            "m3_operators".into(),
            bench_plan(
                "SELECT uid, COUNT(*) AS n, SUM(amt) AS total FROM orders GROUP BY uid",
                m3_rows,
            )?,
        );
    }
    if suite == "all" || suite == "m4" {
        report.insert("m4_quality_gate".into(),bench_plan("SELECT id FROM orders; CREATE FLOW TABLE quality FRESHNESS='1s' CHECK (positive: id > 0) AS SELECT id FROM a",m3_rows)?);
    }
    if suite == "all" || suite == "m5" {
        report.insert(
            "m5_control_plane".into(),
            serde_json::to_value(run_m5()?).unwrap(),
        );
    }

    let rendered = serde_json::to_string_pretty(&report).unwrap();
    if let Some(path) = json_out {
        std::fs::write(&path, &rendered).expect("write benchmark JSON");
    } else {
        println!("{rendered}");
    }
    Ok(())
}
