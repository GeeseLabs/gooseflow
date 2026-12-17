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

//! End-to-end performance and exact-parity benchmark suite (M1-M5) for GooseFlow
//! running over embedded GooseDB (`SessionContext`) and real Apache Iceberg tables.
//!
//! Usage:
//!   cargo run --release -p gooseflow-flock --example bench_matrix -- [OPTIONS]
//!
//! Options:
//!   --suite all|m1|m2|m3|m4|m5   Benchmark suite to run (default: all)
//!   --m1-rows N                  Base table row count for M1 (default: 1000000)
//!   --m3-rows N                  Base table row count for M3/M4 (default: 1000000)
//!   --json PATH                  Write structured JSON results to PATH

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Instant;

use goose_dataframe::DataType;
use goose_dataframe::Field;
use goose_dataframe::RowVector;
use goose_dataframe::ScalarValue;
use goose_dataframe::Schema;
use goose_dataframe::SessionContext;
use goose_dataframe::SqlOutput;
use goose_dataframe::Vector;
use goose_io::iceberg::writer::IcebergTableWriter;
use goose_io::workspace::TrustPosture;
use gooseflow_flock::CascadeOrchestrator;
use gooseflow_flock::FlockColumnSchema;
use gooseflow_flock::FlockControlOptions;
use gooseflow_flock::FlockController;
use gooseflow_flock::FlockError;
use gooseflow_flock::FlockExecutor;
use gooseflow_flock::FlockJobRecord;
use gooseflow_flock::FlockJobRequest;
use gooseflow_flock::FlockJobState;
use gooseflow_flock::FlockSinkSummary;
use gooseflow_flock::Result;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::WarehouseLayout;
use gooseflow_flock::build_cascade_plan;
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::load_local_iceberg_metadata;
use gooseflow_flock::parse_models_sql;
use serde::Serialize;

#[derive(Debug, Default, Serialize)]
struct BenchReport {
    m1_churn: Vec<M1Row>,
    m2_topology: Vec<M2Row>,
    m3_operators: Vec<M3Row>,
    m4_quality_gate: Vec<M4Row>,
    m5_control_plane: Option<M5Summary>,
}

#[derive(Debug, Serialize)]
struct M1Row {
    base_rows: usize,
    workload: String,
    churn_pct: f64,
    delta_rows: usize,
    full_ms: f64,
    incremental_ms: f64,
    speedup: f64,
    inc_mode: String,
    peak_rss_mib: f64,
    parity_ok: bool,
}

#[derive(Debug, Serialize)]
struct M2Row {
    topology: String,
    tables: usize,
    base_rows: usize,
    delta_rows: usize,
    plan_ms: f64,
    init_full_ms: f64,
    inc_wave_ms: f64,
    parity_ok: bool,
}

#[derive(Debug, Serialize)]
struct M3Row {
    operator: String,
    base_rows: usize,
    delta_rows: usize,
    full_ms: f64,
    incremental_ms: f64,
    speedup: f64,
    inc_mode: String,
    parity_ok: bool,
}

#[derive(Debug, Serialize)]
struct M4Row {
    scenario: String,
    base_rows: usize,
    wall_ms: f64,
    overhead_pct: f64,
    published: bool,
    blocker: Option<String>,
    parity_ok: bool,
}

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

fn peak_rss_mib() -> f64 {
    read_proc_kib("VmHWM:")
}

fn current_rss_mib() -> f64 {
    read_proc_kib("VmRSS:")
}

struct BenchExecutor {
    ctx: Mutex<SessionContext>,
    warehouse_dir: PathBuf,
    next_job_id: AtomicU64,
    results: Mutex<BTreeMap<String, (Schema, Vec<RowVector>)>>,
}

impl BenchExecutor {
    fn new(warehouse_dir: PathBuf) -> Self {
        let mut ctx = SessionContext::new();
        ctx.apply_workspace_text(
            &format!(
                "[defaults]\nuse = \"main\"\n\n[catalogs.main]\ntype = \"directory\"\nuri = \"{}\"\nread_only = false\n",
                warehouse_dir.to_string_lossy().replace('\\', "\\\\")
            ),
            TrustPosture::TrustedHost,
        )
        .expect("mount local warehouse directory");
        Self {
            ctx: Mutex::new(ctx),
            warehouse_dir,
            next_job_id: AtomicU64::new(1),
            results: Mutex::new(BTreeMap::new()),
        }
    }

    fn exec_sql(&self, sql: &str) -> (Schema, Vec<RowVector>) {
        let mut ctx = self.ctx.lock().unwrap();
        let SqlOutput::Rows {
            batches, schema, ..
        } = ctx
            .execute_etl_sql(sql)
            .unwrap_or_else(|e| panic!("SQL failed `{sql}`: {e}"))
        else {
            panic!("expected rows from `{sql}`");
        };
        (schema, batches)
    }

    fn refresh_table(&self, name: &str) {
        let dir = self.warehouse_dir.join(name);
        if dir.join("metadata").exists() {
            self.ctx
                .lock()
                .unwrap()
                .register_iceberg(name, &dir, None)
                .unwrap_or_else(|e| panic!("register_iceberg({name}): {e}"));
        }
    }

    fn load_state(&self, name: &str) -> TableCatalogState {
        let meta = load_local_iceberg_metadata(&self.warehouse_dir.join(name))
            .unwrap()
            .unwrap_or_else(|| panic!("missing Iceberg metadata for `{name}`"));
        catalog_state_from_iceberg_metadata(&meta)
    }

    fn clear_results(&self) {
        self.results.lock().unwrap().clear();
    }
}

impl FlockExecutor for BenchExecutor {
    fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
        let job_id = self.next_job_id.fetch_add(1, Ordering::SeqCst).to_string();
        let mut ctx = self.ctx.lock().unwrap();
        for (alias, input_id) in &req.inputs {
            let (schema, batches) = self.results.lock().unwrap()[input_id].clone();
            ctx.register_memory(alias, schema, batches);
        }
        let output = ctx
            .execute_etl_sql(&req.sql)
            .map_err(|e| FlockError::new(format!("GooseDB SQL failed `{}`: {e}", req.sql)))?;
        let sink_summary = output.sink_summary().map(|s| FlockSinkSummary {
            target_path: Some(s.target_path.to_string_lossy().into_owned()),
            snapshot_id: s.snapshot_id,
            rows_written: s.rows_written,
            files_written: s.files_written,
            bytes_written: s.bytes_written,
            format_version: s.format_version,
        });
        let (schema, batches) = match output {
            SqlOutput::Rows {
                batches, schema, ..
            } => (schema, batches),
            other => {
                return Err(FlockError::new(format!("unexpected output: {other:?}")).into());
            }
        };
        if let Some(ref sink) = sink_summary
            && let Some(ref p) = sink.target_path
        {
            let path = Path::new(p);
            if let Some(name) = path.file_name().and_then(|n| n.to_str())
                && path.join("metadata").exists()
            {
                let _ = ctx.register_iceberg(name, path, None);
            }
        }
        let total_rows: usize = batches.iter().map(RowVector::active_rows).sum();
        let columns = schema
            .fields()
            .iter()
            .map(|f| FlockColumnSchema {
                name: f.name.clone(),
                data_type: None,
            })
            .collect();
        // Retain candidate batches only when needed by subsequent audit/publish steps
        if sink_summary.is_none() {
            self.results
                .lock()
                .unwrap()
                .insert(job_id.clone(), (schema, batches));
        }
        Ok(FlockJobRecord {
            job_id,
            state: FlockJobState::Succeeded,
            tenant_id: req.tenant_id.clone().unwrap_or_default(),
            sql: req.sql.clone(),
            idempotency_key: req.idempotency_key.clone(),
            total_rows,
            bytes_scanned: 0,
            pruned_files: 0,
            needed_workers: 1,
            wall_ms: 1.0,
            columns,
            sink_summary,
            result_uri: None,
            error: None,
            error_code: None,
        })
    }

    fn poll(&self, job_id: &str, _wait_ms: u64, tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        Ok(FlockJobRecord {
            job_id: job_id.to_owned(),
            state: FlockJobState::Succeeded,
            tenant_id: tenant_id.unwrap_or_default().to_owned(),
            sql: String::new(),
            idempotency_key: None,
            total_rows: 0,
            bytes_scanned: 0,
            pruned_files: 0,
            needed_workers: 1,
            wall_ms: 0.0,
            columns: Vec::new(),
            sink_summary: None,
            result_uri: None,
            error: None,
            error_code: None,
        })
    }

    fn cancel(&self, job_id: &str, tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        Ok(FlockJobRecord {
            job_id: job_id.to_owned(),
            state: FlockJobState::Cancelled,
            tenant_id: tenant_id.unwrap_or_default().to_owned(),
            sql: String::new(),
            idempotency_key: None,
            total_rows: 0,
            bytes_scanned: 0,
            pruned_files: 0,
            needed_workers: 1,
            wall_ms: 0.0,
            columns: Vec::new(),
            sink_summary: None,
            result_uri: None,
            error: None,
            error_code: None,
        })
    }
}

/// Order-independent exact multiset fingerprint (`(count, wrapping_sum_hash, xor_hash)`).
fn multiset_checksum(batches: &[RowVector]) -> (u64, u64, u64) {
    let mut count = 0u64;
    let mut sum_h = 0u64;
    let mut xor_h = 0u64;
    for batch in batches {
        let c = batch.compact();
        for r in 0..c.num_rows {
            let mut h = 0xcbf2_9ce4_8422_2325u64;
            for (col, vec) in c.columns.iter().enumerate() {
                let s = vec.get_scalar(r);
                let val_bits: u64 = match s {
                    ScalarValue::Int64(v) => v as u64,
                    ScalarValue::Int32(v) => v as i64 as u64,
                    ScalarValue::UInt64(v) => v,
                    ScalarValue::Boolean(b) => u64::from(b),
                    ScalarValue::Null(_) => 0xdead_beef_cafe_babe,
                    other => {
                        let mut sh = 0x517c_c1b7_2722_0a95u64;
                        for b in format!("{other:?}").as_bytes() {
                            sh ^= u64::from(*b);
                            sh = sh.wrapping_mul(0x0100_0000_01b3);
                        }
                        sh
                    }
                };
                h ^= val_bits.wrapping_add(col as u64);
                h = h.wrapping_mul(0x0100_0000_01b3);
            }
            // Final avalanche mix (splitmix64)
            h ^= h >> 30;
            h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
            h ^= h >> 27;
            h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
            h ^= h >> 31;
            count += 1;
            sum_h = sum_h.wrapping_add(h);
            xor_h ^= h;
        }
    }
    (count, sum_h, xor_h)
}

fn orders_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("uid", DataType::Int64, false),
        Field::new("amt", DataType::Int64, false),
    ])
}

fn make_orders_batches(
    start_id: i64,
    count: usize,
    uid_mod: i64,
    chunk_size: usize,
) -> Vec<RowVector> {
    let schema = Arc::new(orders_schema());
    let mut batches = Vec::new();
    let mut offset = 0usize;
    while offset < count {
        let n = (count - offset).min(chunk_size);
        let mut ids = Vec::with_capacity(n);
        let mut uids = Vec::with_capacity(n);
        let mut amts = Vec::with_capacity(n);
        for i in 0..n {
            let id = start_id + (offset + i) as i64;
            let uid = (id.wrapping_mul(2_654_435_761) & 0x7fff_ffff) % uid_mod;
            let amt = ((id * 37) % 1000) - 100; // ~90% positive, ~10% <= 0
            ids.push(ScalarValue::Int64(id));
            uids.push(ScalarValue::Int64(uid));
            amts.push(ScalarValue::Int64(amt));
        }
        let rv = RowVector::new(
            Arc::clone(&schema),
            vec![
                Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                Vector::from_scalars(&DataType::Int64, &uids).unwrap(),
                Vector::from_scalars(&DataType::Int64, &amts).unwrap(),
            ],
        )
        .unwrap();
        batches.push(rv);
        offset += n;
    }
    batches
}

fn seed_orders_table(wh_dir: &Path, name: &str, rows: usize, uid_mod: i64) {
    let dir = wh_dir.join(name);
    let _ = std::fs::remove_dir_all(&dir);
    let schema = orders_schema();
    // Write in chunks to create a realistic multi-row-group Iceberg table
    let batches = make_orders_batches(1, rows, uid_mod, 65_536);
    IcebergTableWriter::write_table(&dir, &schema, &batches, None, 100_000, &[])
        .expect("write initial Iceberg orders table");
}

fn append_orders_rows(
    exec: &BenchExecutor,
    table: &str,
    start_id: i64,
    count: usize,
    uid_mod: i64,
) {
    let schema = orders_schema();
    let batches = make_orders_batches(start_id, count, uid_mod, 65_536);
    {
        let mut ctx = exec.ctx.lock().unwrap();
        ctx.register_memory("__bench_delta_stage", schema, batches);
        ctx.execute_etl_sql(&format!(
            "INSERT INTO {table} SELECT id, uid, amt FROM __bench_delta_stage"
        ))
        .expect("append delta snapshot");
    }
    exec.refresh_table(table);
}

fn apply_mixed_dml(
    exec: &BenchExecutor,
    table: &str,
    base_rows: usize,
    churn_rows: usize,
    uid_mod: i64,
) {
    // Mixed delete (drop first churn/3 rows) + update (shift amt on next churn/3 rows) +
    // insert (add remaining churn/3 new rows) via deterministic overwrite snapshot.
    let del_n = (churn_rows / 3).max(1) as i64;
    let upd_end = del_n + (churn_rows / 3).max(1) as i64;
    let ins_n = churn_rows.saturating_sub((del_n as usize) * 2).max(1);
    let schema = orders_schema();
    let ins_batches = make_orders_batches(base_rows as i64 + 1, ins_n, uid_mod, 65_536);
    {
        let mut ctx = exec.ctx.lock().unwrap();
        ctx.register_memory("__bench_ins_stage", schema, ins_batches);
        ctx.execute_etl_sql(&format!(
            "INSERT OVERWRITE {table} \
             SELECT id, uid, CASE WHEN id <= {upd_end} THEN amt + 17 ELSE amt END AS amt \
             FROM {table} WHERE id > {del_n} \
             UNION ALL \
             SELECT id, uid, amt FROM __bench_ins_stage"
        ))
        .expect("apply mixed DML snapshot");
    }
    exec.refresh_table(table);
}

fn run_m1(base_rows: usize) -> Result<Vec<M1Row>> {
    let mut rows_out = Vec::new();
    let churn_pcts = [0.01_f64, 0.1, 1.0, 5.0, 10.0, 30.0, 50.0];

    for workload in ["pure_append", "mixed_iud"] {
        for &pct in &churn_pcts {
            let delta_rows = ((base_rows as f64) * pct / 100.0).round().max(1.0) as usize;
            let dir = tempfile::tempdir().unwrap();
            let wh_dir = dir.path().join("wh");
            std::fs::create_dir_all(&wh_dir).unwrap();
            seed_orders_table(&wh_dir, "orders", base_rows, 10_000);

            let layout = WarehouseLayout {
                configured_paths: BTreeMap::new(),
                warehouse_root: Some(wh_dir.clone()),
            };
            let exec = BenchExecutor::new(wh_dir.clone());
            exec.refresh_table("orders");

            let inc_models = parse_models_sql(
                "CREATE FLOW TABLE dt_inc FRESHNESS = '1s' REFRESH_MODE = INCREMENTAL AS \
                 SELECT id, uid, amt FROM orders WHERE amt > 0;",
            )?;
            let full_models = parse_models_sql(
                "CREATE FLOW TABLE dt_full FRESHNESS = '1s' REFRESH_MODE = FULL AS \
                 SELECT id, uid, amt FROM orders WHERE amt > 0;",
            )?;

            let ctrl = FlockController::new(CascadeOrchestrator {
                executor: exec,
                tenant_map: TenantPriorityMap::default(),
                workspace_dsl: None,
            })
            .with_warehouse_layout(layout);

            // Initial FULL materialization for both tables
            let mut inc_state = BTreeMap::from([(
                "orders".to_owned(),
                ctrl.orchestrator.executor.load_state("orders"),
            )]);
            let mut full_state = inc_state.clone();
            let force_opts = FlockControlOptions {
                force_refresh: true,
                ..Default::default()
            };
            ctrl.run_tick(
                1,
                &["orders"],
                &inc_models,
                &mut inc_state,
                10_000,
                &force_opts,
            )?;
            ctrl.run_tick(
                1,
                &["orders"],
                &full_models,
                &mut full_state,
                10_000,
                &force_opts,
            )?;

            // Apply churn to base table `orders`
            if workload == "pure_append" {
                append_orders_rows(
                    &ctrl.orchestrator.executor,
                    "orders",
                    base_rows as i64 + 1,
                    delta_rows,
                    10_000,
                );
            } else {
                apply_mixed_dml(
                    &ctrl.orchestrator.executor,
                    "orders",
                    base_rows,
                    delta_rows,
                    10_000,
                );
            }
            let ord_state = ctrl.orchestrator.executor.load_state("orders");
            inc_state.insert("orders".to_owned(), ord_state.clone());
            full_state.insert("orders".to_owned(), ord_state);

            // Measure FULL refresh
            let t_full = Instant::now();
            let r_full = ctrl.run_tick(
                2,
                &["orders"],
                &full_models,
                &mut full_state,
                20_000,
                &force_opts,
            )?;
            let full_ms = t_full.elapsed().as_secs_f64() * 1000.0;
            assert!(r_full.executed[0].committed_snapshot_id.is_some());

            // Measure INCREMENTAL refresh
            let t_inc = Instant::now();
            let r_inc = ctrl.run_tick(
                2,
                &["orders"],
                &inc_models,
                &mut inc_state,
                20_000,
                &force_opts,
            )?;
            let inc_ms = t_inc.elapsed().as_secs_f64() * 1000.0;
            assert!(r_inc.executed[0].committed_snapshot_id.is_some());
            let inc_mode = format!("{:?}", r_inc.executed[0].mode);

            // Exact multiset checksum parity
            let (_, inc_batches) = ctrl
                .orchestrator
                .executor
                .exec_sql("SELECT id, uid, amt FROM dt_inc");
            let (_, full_batches) = ctrl
                .orchestrator
                .executor
                .exec_sql("SELECT id, uid, amt FROM dt_full");
            let ck_inc = multiset_checksum(&inc_batches);
            let ck_full = multiset_checksum(&full_batches);
            assert_eq!(
                ck_inc, ck_full,
                "M1 parity mismatch ({workload} {pct}%): inc={ck_inc:?} vs full={ck_full:?}"
            );

            let row = M1Row {
                base_rows,
                workload: workload.to_owned(),
                churn_pct: pct,
                delta_rows,
                full_ms,
                incremental_ms: inc_ms,
                speedup: full_ms / inc_ms.max(0.001),
                inc_mode,
                peak_rss_mib: peak_rss_mib(),
                parity_ok: ck_inc == ck_full,
            };
            eprintln!(
                "[M1] rows={base_rows} {workload:<11} churn={pct:>5.2}% (delta={delta_rows:>7}) full={full_ms:>8.1}ms inc={inc_ms:>8.1}ms speedup={:>5.2}x mode={} parity=OK",
                row.speedup, row.inc_mode
            );
            rows_out.push(row);
        }
    }
    Ok(rows_out)
}

fn run_m2(base_rows: usize) -> Result<Vec<M2Row>> {
    let mut out = Vec::new();
    let delta_rows = (base_rows / 100).max(100);
    let force_opts = FlockControlOptions {
        force_refresh: true,
        ..Default::default()
    };

    // 1. Linear chains of depth 2, 5, 10
    for depth in [2usize, 5, 10] {
        let dir = tempfile::tempdir().unwrap();
        let wh_dir = dir.path().join("wh");
        std::fs::create_dir_all(&wh_dir).unwrap();
        seed_orders_table(&wh_dir, "orders", base_rows, 1_000);

        let mut sql = String::new();
        for i in 1..=depth {
            let src = if i == 1 {
                "orders".to_owned()
            } else {
                format!("chain_{}", i - 1)
            };
            let fresh = if i == depth { "'10s'" } else { "DOWNSTREAM" };
            let pred = i * 5;
            sql.push_str(&format!(
                "CREATE FLOW TABLE chain_{i} FRESHNESS = {fresh} AS \
                 SELECT id, uid, amt FROM {src} WHERE amt > {pred};\n"
            ));
        }
        let models = parse_models_sql(&sql)?;
        let ctrl = FlockController::new(CascadeOrchestrator {
            executor: BenchExecutor::new(wh_dir.clone()),
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        })
        .with_warehouse_layout(WarehouseLayout {
            configured_paths: BTreeMap::new(),
            warehouse_root: Some(wh_dir),
        });
        ctrl.orchestrator.executor.refresh_table("orders");
        let mut state = BTreeMap::from([(
            "orders".to_owned(),
            ctrl.orchestrator.executor.load_state("orders"),
        )]);

        let t_init = Instant::now();
        ctrl.run_tick(1, &["orders"], &models, &mut state, 10_000, &force_opts)?;
        let init_full_ms = t_init.elapsed().as_secs_f64() * 1000.0;

        append_orders_rows(
            &ctrl.orchestrator.executor,
            "orders",
            base_rows as i64 + 1,
            delta_rows,
            1_000,
        );
        state.insert(
            "orders".to_owned(),
            ctrl.orchestrator.executor.load_state("orders"),
        );

        let t_plan = Instant::now();
        let _ = build_cascade_plan(&["orders"], &models, &state)?;
        let plan_ms = t_plan.elapsed().as_secs_f64() * 1000.0;

        let t_inc = Instant::now();
        ctrl.run_tick(2, &["orders"], &models, &mut state, 20_000, &force_opts)?;
        let inc_wave_ms = t_inc.elapsed().as_secs_f64() * 1000.0;

        let leaf = format!("chain_{depth}");
        let (_, got) = ctrl
            .orchestrator
            .executor
            .exec_sql(&format!("SELECT id, uid, amt FROM {leaf}"));
        let (_, oracle) = ctrl.orchestrator.executor.exec_sql(&format!(
            "SELECT id, uid, amt FROM orders WHERE amt > {}",
            depth * 5
        ));
        let ok = multiset_checksum(&got) == multiset_checksum(&oracle);
        assert!(ok, "M2 linear_depth_{depth} parity mismatch");

        eprintln!(
            "[M2] linear_depth_{depth:<2} tables={depth:<2} plan={plan_ms:>5.2}ms init={init_full_ms:>8.1}ms inc={inc_wave_ms:>8.1}ms parity=OK"
        );
        out.push(M2Row {
            topology: format!("linear_depth_{depth}"),
            tables: depth,
            base_rows,
            delta_rows,
            plan_ms,
            init_full_ms,
            inc_wave_ms,
            parity_ok: ok,
        });
    }

    // 2. Diamond DAG (`orders -> branch_a, branch_b -> diamond_join`)
    {
        let dir = tempfile::tempdir().unwrap();
        let wh_dir = dir.path().join("wh");
        std::fs::create_dir_all(&wh_dir).unwrap();
        seed_orders_table(&wh_dir, "orders", base_rows, 500);

        let models = parse_models_sql(
            "CREATE FLOW TABLE branch_a FRESHNESS = DOWNSTREAM AS \
               SELECT id, uid, amt FROM orders WHERE amt > 100; \
             CREATE FLOW TABLE branch_b FRESHNESS = DOWNSTREAM AS \
               SELECT uid, COUNT(*) AS cnt FROM orders WHERE amt > 0 GROUP BY uid; \
             CREATE FLOW TABLE diamond_sink FRESHNESS = '10s' AS \
               SELECT a.id, a.uid, a.amt, b.cnt \
               FROM branch_a a JOIN branch_b b ON a.uid = b.uid;",
        )?;
        let ctrl = FlockController::new(CascadeOrchestrator {
            executor: BenchExecutor::new(wh_dir.clone()),
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        })
        .with_warehouse_layout(WarehouseLayout {
            configured_paths: BTreeMap::new(),
            warehouse_root: Some(wh_dir),
        });
        ctrl.orchestrator.executor.refresh_table("orders");
        let mut state = BTreeMap::from([(
            "orders".to_owned(),
            ctrl.orchestrator.executor.load_state("orders"),
        )]);

        let t_init = Instant::now();
        ctrl.run_tick(1, &["orders"], &models, &mut state, 10_000, &force_opts)?;
        let init_full_ms = t_init.elapsed().as_secs_f64() * 1000.0;

        append_orders_rows(
            &ctrl.orchestrator.executor,
            "orders",
            base_rows as i64 + 1,
            delta_rows,
            500,
        );
        state.insert(
            "orders".to_owned(),
            ctrl.orchestrator.executor.load_state("orders"),
        );

        let t_plan = Instant::now();
        let plan = build_cascade_plan(&["orders"], &models, &state)?;
        let plan_ms = t_plan.elapsed().as_secs_f64() * 1000.0;
        assert!(plan.policies["diamond_sink"].is_diamond_sink);

        let t_inc = Instant::now();
        ctrl.run_tick(2, &["orders"], &models, &mut state, 20_000, &force_opts)?;
        let inc_wave_ms = t_inc.elapsed().as_secs_f64() * 1000.0;

        let (_, got) = ctrl
            .orchestrator
            .executor
            .exec_sql("SELECT id, uid, amt, cnt FROM diamond_sink");
        let (_, oracle) = ctrl.orchestrator.executor.exec_sql(
            "WITH a AS (SELECT id, uid, amt FROM orders WHERE amt > 100), \
                  b AS (SELECT uid, COUNT(*) AS cnt FROM orders WHERE amt > 0 GROUP BY uid) \
             SELECT a.id, a.uid, a.amt, b.cnt FROM a JOIN b ON a.uid = b.uid",
        );
        let ok = multiset_checksum(&got) == multiset_checksum(&oracle);
        assert!(ok, "M2 diamond parity mismatch");

        eprintln!(
            "[M2] diamond_dag    tables=3  plan={plan_ms:>5.2}ms init={init_full_ms:>8.1}ms inc={inc_wave_ms:>8.1}ms parity=OK"
        );
        out.push(M2Row {
            topology: "diamond_dag".to_owned(),
            tables: 3,
            base_rows,
            delta_rows,
            plan_ms,
            init_full_ms,
            inc_wave_ms,
            parity_ok: ok,
        });
    }

    // 3. Wide fan-out (1 source -> 10 downstream Flow Tables)
    {
        let dir = tempfile::tempdir().unwrap();
        let wh_dir = dir.path().join("wh");
        std::fs::create_dir_all(&wh_dir).unwrap();
        seed_orders_table(&wh_dir, "orders", base_rows, 1_000);

        let mut sql = String::new();
        for i in 0..10usize {
            let lo = i * 80;
            let hi = (i + 1) * 80;
            sql.push_str(&format!(
                "CREATE FLOW TABLE fanout_{i} FRESHNESS = '10s' AS \
                 SELECT id, uid, amt FROM orders WHERE amt >= {lo} AND amt < {hi};\n"
            ));
        }
        let models = parse_models_sql(&sql)?;
        let ctrl = FlockController::new(CascadeOrchestrator {
            executor: BenchExecutor::new(wh_dir.clone()),
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        })
        .with_warehouse_layout(WarehouseLayout {
            configured_paths: BTreeMap::new(),
            warehouse_root: Some(wh_dir),
        });
        ctrl.orchestrator.executor.refresh_table("orders");
        let mut state = BTreeMap::from([(
            "orders".to_owned(),
            ctrl.orchestrator.executor.load_state("orders"),
        )]);

        let t_init = Instant::now();
        ctrl.run_tick(1, &["orders"], &models, &mut state, 10_000, &force_opts)?;
        let init_full_ms = t_init.elapsed().as_secs_f64() * 1000.0;

        append_orders_rows(
            &ctrl.orchestrator.executor,
            "orders",
            base_rows as i64 + 1,
            delta_rows,
            1_000,
        );
        state.insert(
            "orders".to_owned(),
            ctrl.orchestrator.executor.load_state("orders"),
        );

        let t_plan = Instant::now();
        let _ = build_cascade_plan(&["orders"], &models, &state)?;
        let plan_ms = t_plan.elapsed().as_secs_f64() * 1000.0;

        let t_inc = Instant::now();
        ctrl.run_tick(2, &["orders"], &models, &mut state, 20_000, &force_opts)?;
        let inc_wave_ms = t_inc.elapsed().as_secs_f64() * 1000.0;

        let mut ok = true;
        for i in 0..10usize {
            let lo = i * 80;
            let hi = (i + 1) * 80;
            let (_, got) = ctrl
                .orchestrator
                .executor
                .exec_sql(&format!("SELECT id, uid, amt FROM fanout_{i}"));
            let (_, oracle) = ctrl.orchestrator.executor.exec_sql(&format!(
                "SELECT id, uid, amt FROM orders WHERE amt >= {lo} AND amt < {hi}"
            ));
            if multiset_checksum(&got) != multiset_checksum(&oracle) {
                ok = false;
            }
        }
        assert!(ok, "M2 fanout_1x10 parity mismatch");

        eprintln!(
            "[M2] fanout_1x10    tables=10 plan={plan_ms:>5.2}ms init={init_full_ms:>8.1}ms inc={inc_wave_ms:>8.1}ms parity=OK"
        );
        out.push(M2Row {
            topology: "fanout_1x10".to_owned(),
            tables: 10,
            base_rows,
            delta_rows,
            plan_ms,
            init_full_ms,
            inc_wave_ms,
            parity_ok: ok,
        });
    }

    Ok(out)
}

fn run_m3(base_rows: usize) -> Result<Vec<M3Row>> {
    let mut out = Vec::new();
    let delta_rows = (base_rows / 100).max(100); // 1% churn
    let force_opts = FlockControlOptions {
        force_refresh: true,
        ..Default::default()
    };

    let cases: Vec<(&str, i64, &str, bool, bool)> = vec![
        (
            "filter_project",
            10_000,
            "SELECT id, uid, amt * 2 AS amt2 FROM orders WHERE amt > 100",
            false,
            false,
        ),
        (
            "group_by_low_card_100",
            100,
            "SELECT uid, COUNT(*) AS cnt, SUM(amt) AS total FROM orders WHERE amt > 0 GROUP BY uid",
            false,
            false,
        ),
        (
            "group_by_high_card_100k",
            100_000,
            "SELECT uid, COUNT(*) AS cnt, SUM(amt) AS total FROM orders WHERE amt > 0 GROUP BY uid",
            false,
            false,
        ),
        (
            "equijoin_fact_dim",
            10_000,
            "SELECT o.id, o.uid, o.amt, d.tier FROM orders o JOIN dims d ON o.uid = d.uid WHERE o.amt > 0",
            true,
            false,
        ),
        (
            "union_all",
            10_000,
            "SELECT id, uid, amt FROM orders WHERE amt > 0 UNION ALL SELECT id, uid, amt FROM orders_b WHERE amt > 0",
            false,
            true,
        ),
    ];

    for (name, uid_mod, query, needs_dim, needs_second) in cases {
        let dir = tempfile::tempdir().unwrap();
        let wh_dir = dir.path().join("wh");
        std::fs::create_dir_all(&wh_dir).unwrap();
        let primary_rows = if needs_second {
            base_rows / 2
        } else {
            base_rows
        };
        seed_orders_table(&wh_dir, "orders", primary_rows, uid_mod);
        let mut bases = vec!["orders"];
        if needs_dim {
            let dim_dir = wh_dir.join("dims");
            let dim_schema = Schema::new(vec![
                Field::new("uid", DataType::Int64, false),
                Field::new("tier", DataType::Int64, false),
            ]);
            let uids: Vec<ScalarValue> = (0..uid_mod).map(ScalarValue::Int64).collect();
            let tiers: Vec<ScalarValue> = (0..uid_mod).map(|u| ScalarValue::Int64(u % 5)).collect();
            let rv = RowVector::new(
                Arc::new(dim_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &uids).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &tiers).unwrap(),
                ],
            )
            .unwrap();
            IcebergTableWriter::write_table(&dim_dir, &dim_schema, &[rv], None, 65_536, &[])
                .unwrap();
            bases.push("dims");
        }
        if needs_second {
            seed_orders_table(&wh_dir, "orders_b", primary_rows, uid_mod);
            bases.push("orders_b");
        }

        let exec = BenchExecutor::new(wh_dir.clone());
        for &b in &bases {
            exec.refresh_table(b);
        }
        let inc_models = parse_models_sql(&format!(
            "CREATE FLOW TABLE dt_inc FRESHNESS = '1s' REFRESH_MODE = INCREMENTAL AS {query};"
        ))?;
        let full_models = parse_models_sql(&format!(
            "CREATE FLOW TABLE dt_full FRESHNESS = '1s' REFRESH_MODE = FULL AS {query};"
        ))?;

        let ctrl = FlockController::new(CascadeOrchestrator {
            executor: exec,
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        })
        .with_warehouse_layout(WarehouseLayout {
            configured_paths: BTreeMap::new(),
            warehouse_root: Some(wh_dir),
        });

        let mut inc_state = BTreeMap::new();
        for &b in &bases {
            inc_state.insert(b.to_owned(), ctrl.orchestrator.executor.load_state(b));
        }
        let mut full_state = inc_state.clone();

        ctrl.run_tick(1, &bases, &inc_models, &mut inc_state, 10_000, &force_opts)?;
        ctrl.run_tick(
            1,
            &bases,
            &full_models,
            &mut full_state,
            10_000,
            &force_opts,
        )?;

        append_orders_rows(
            &ctrl.orchestrator.executor,
            "orders",
            primary_rows as i64 + 1,
            delta_rows,
            uid_mod,
        );
        let ord_state = ctrl.orchestrator.executor.load_state("orders");
        inc_state.insert("orders".to_owned(), ord_state.clone());
        full_state.insert("orders".to_owned(), ord_state);

        let t_full = Instant::now();
        ctrl.run_tick(
            2,
            &bases,
            &full_models,
            &mut full_state,
            20_000,
            &force_opts,
        )?;
        let full_ms = t_full.elapsed().as_secs_f64() * 1000.0;

        let t_inc = Instant::now();
        let r_inc = ctrl.run_tick(2, &bases, &inc_models, &mut inc_state, 20_000, &force_opts)?;
        let inc_ms = t_inc.elapsed().as_secs_f64() * 1000.0;

        let (_, got_inc) = ctrl.orchestrator.executor.exec_sql("SELECT * FROM dt_inc");
        let (_, got_full) = ctrl.orchestrator.executor.exec_sql("SELECT * FROM dt_full");
        let ok = multiset_checksum(&got_inc) == multiset_checksum(&got_full);
        assert!(ok, "M3 {name} parity mismatch");

        let row = M3Row {
            operator: name.to_owned(),
            base_rows,
            delta_rows,
            full_ms,
            incremental_ms: inc_ms,
            speedup: full_ms / inc_ms.max(0.001),
            inc_mode: format!("{:?}", r_inc.executed[0].mode),
            parity_ok: ok,
        };
        eprintln!(
            "[M3] {name:<24} full={full_ms:>8.1}ms inc={inc_ms:>8.1}ms speedup={:>5.2}x mode={} parity=OK",
            row.speedup, row.inc_mode
        );
        out.push(row);
    }

    Ok(out)
}

fn run_m4(base_rows: usize) -> Result<Vec<M4Row>> {
    let dir = tempfile::tempdir().unwrap();
    let wh_dir = dir.path().join("wh");
    std::fs::create_dir_all(&wh_dir).unwrap();
    seed_orders_table(&wh_dir, "orders", base_rows, 10_000);
    let force_opts = FlockControlOptions {
        force_refresh: true,
        ..Default::default()
    };

    let exec = BenchExecutor::new(wh_dir.clone());
    exec.refresh_table("orders");
    let ctrl = FlockController::new(CascadeOrchestrator {
        executor: exec,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_warehouse_layout(WarehouseLayout {
        configured_paths: BTreeMap::new(),
        warehouse_root: Some(wh_dir),
    });

    let base_ord = ctrl.orchestrator.executor.load_state("orders");

    // 1. Unchecked baseline (direct CTAS)
    let m_unchecked = parse_models_sql(
        "CREATE FLOW TABLE dt_unchecked FRESHNESS = '1s' AS \
         SELECT id, uid, amt FROM orders WHERE amt > 0;",
    )?;
    let mut st_u = BTreeMap::from([("orders".to_owned(), base_ord.clone())]);
    let t0 = Instant::now();
    let r_u = ctrl.run_tick(1, &["orders"], &m_unchecked, &mut st_u, 10_000, &force_opts)?;
    let base_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert!(r_u.executed[0].committed_snapshot_id.is_some());

    // 2. 5 row-level CHECK + 1 aggregate HAVING ASSERT — PASS path
    let m_pass = parse_models_sql(
        "CREATE FLOW TABLE dt_checked_pass FRESHNESS = '1s' \
           CHECK (c1_id_pos: id > 0) \
           CHECK (c2_uid_nonneg: uid >= 0) \
           CHECK (c3_amt_pos: amt > 0) \
           CHECK (c4_amt_bound: amt < 100000) \
           CHECK (c5_nonnull: id IS NOT NULL AND uid IS NOT NULL AND amt IS NOT NULL) \
           ASSERT (COUNT(*) > 0 AND SUM(amt) > 0) \
         AS SELECT id, uid, amt FROM orders WHERE amt > 0;",
    )?;
    let mut st_p = BTreeMap::from([("orders".to_owned(), base_ord.clone())]);
    ctrl.orchestrator.executor.clear_results();
    let t1 = Instant::now();
    let r_p = ctrl.run_tick(1, &["orders"], &m_pass, &mut st_p, 10_000, &force_opts)?;
    let pass_ms = t1.elapsed().as_secs_f64() * 1000.0;
    assert!(r_p.executed[0].committed_snapshot_id.is_some());

    let (_, ck_u_b) = ctrl
        .orchestrator
        .executor
        .exec_sql("SELECT id, uid, amt FROM dt_unchecked");
    let (_, ck_p_b) = ctrl
        .orchestrator
        .executor
        .exec_sql("SELECT id, uid, amt FROM dt_checked_pass");
    let pass_parity = multiset_checksum(&ck_u_b) == multiset_checksum(&ck_p_b);
    assert!(pass_parity, "M4 checked pass parity mismatch");

    // 3. 5 row-level CHECK + 1 aggregate HAVING ASSERT — BLOCK short-circuit path
    let m_block = parse_models_sql(
        "CREATE FLOW TABLE dt_checked_block FRESHNESS = '1s' \
           CHECK (c1_id_pos: id > 0) \
           CHECK (c2_uid_nonneg: uid >= 0) \
           CHECK (c3_amt_strict: amt > 500) \
           CHECK (c4_amt_bound: amt < 100000) \
           CHECK (c5_nonnull: id IS NOT NULL) \
           ASSERT (COUNT(*) > 0) \
         AS SELECT id, uid, amt FROM orders WHERE amt > 0;",
    )?;
    let mut st_b = BTreeMap::from([("orders".to_owned(), base_ord)]);
    ctrl.orchestrator.executor.clear_results();
    let t2 = Instant::now();
    let r_b = ctrl.run_tick(1, &["orders"], &m_block, &mut st_b, 10_000, &force_opts)?;
    let block_ms = t2.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(r_b.executed[0].blocker.as_deref(), Some("quality_blocked"));
    assert!(r_b.executed[0].committed_snapshot_id.is_none());

    let out = vec![
        M4Row {
            scenario: "unchecked_direct_ctas".to_owned(),
            base_rows,
            wall_ms: base_ms,
            overhead_pct: 0.0,
            published: true,
            blocker: None,
            parity_ok: true,
        },
        M4Row {
            scenario: "5_check_1_having_pass".to_owned(),
            base_rows,
            wall_ms: pass_ms,
            overhead_pct: ((pass_ms - base_ms) / base_ms.max(0.001)) * 100.0,
            published: true,
            blocker: None,
            parity_ok: pass_parity,
        },
        M4Row {
            scenario: "5_check_1_having_block".to_owned(),
            base_rows,
            wall_ms: block_ms,
            overhead_pct: ((block_ms - base_ms) / base_ms.max(0.001)) * 100.0,
            published: false,
            blocker: r_b.executed[0].blocker.clone(),
            parity_ok: true,
        },
    ];
    for row in &out {
        eprintln!(
            "[M4] {:<24} wall={:>8.1}ms overhead={:>+6.1}% published={} blocker={:?}",
            row.scenario, row.wall_ms, row.overhead_pct, row.published, row.blocker
        );
    }
    Ok(out)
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
        "[M5] 100 DTs x 1000 ticks: plan_tick p50={:.2}ms p95={:.2}ms p99={:.2}ms max={:.2}ms | status p50={:.2}ms p99={:.2}ms | state.json={}B->{}B->{}B | rss_delta={:.1}MiB",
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

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut suite = "all".to_owned();
    let mut m1_rows = 1_000_000usize;
    let mut m3_rows = 1_000_000usize;
    let mut json_out: Option<PathBuf> = None;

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
                json_out = Some(PathBuf::from(&args[i]));
            }
            other => panic!("unknown arg `{other}`"),
        }
        i += 1;
    }

    let mut report = BenchReport::default();
    if suite == "all" || suite == "m1" {
        report.m1_churn = run_m1(m1_rows)?;
    }
    if suite == "all" || suite == "m2" {
        report.m2_topology = run_m2(200_000)?;
    }
    if suite == "all" || suite == "m3" {
        report.m3_operators = run_m3(m3_rows)?;
    }
    if suite == "all" || suite == "m4" {
        report.m4_quality_gate = run_m4(m3_rows)?;
    }
    if suite == "all" || suite == "m5" {
        report.m5_control_plane = Some(run_m5()?);
    }

    let rendered = serde_json::to_string_pretty(&report).unwrap();
    if let Some(path) = json_out {
        std::fs::write(&path, &rendered).expect("write benchmark JSON");
    } else {
        println!("{rendered}");
    }
    Ok(())
}
