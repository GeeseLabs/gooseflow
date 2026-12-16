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

//! Randomized deterministic state-machine differential oracle covering 240
//! multi-step Iceberg mutations across 4 DAG topologies (single-hop SQL
//! diversity, bit-exact floating-point tables, 3-hop Flow Table chains, and
//! diamond + fan-in/fan-out DAGs). Every wave is cross-checked for exact
//! multiset parity (including duplicates, typed NULLs, and IEEE-754 float bits)
//! against a fresh from-scratch full recomputation oracle.

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_dataframe::DataType;
use goose_dataframe::Field;
use goose_dataframe::RowVector;
use goose_dataframe::ScalarValue;
use goose_dataframe::Schema;
use goose_dataframe::SessionContext;
use goose_dataframe::SqlOutput;
use goose_dataframe::Vector;
use goose_io::iceberg::writer::IcebergTableWriter;
use gooseflow_flock::CascadeMode;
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
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::load_local_iceberg_metadata;
use gooseflow_flock::parse_models_sql;

type Data = Vec<Vec<ScalarValue>>;
type Cat = BTreeMap<String, TableCatalogState>;
type Bag = BTreeMap<Vec<String>, i64>;
type Triple = (i64, Option<i64>, Option<i64>);

/// Deterministic SplitMix64 PRNG so every state-machine seed is 100% reproducible.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn usize(&mut self, bound: usize) -> usize {
        (self.next_u64() % (bound as u64)) as usize
    }

    fn range_i64(&mut self, lo: i64, hi_inclusive: i64) -> i64 {
        let span = (hi_inclusive - lo + 1) as u64;
        lo + (self.next_u64() % span) as i64
    }

    fn chance(&mut self, num: u64, den: u64) -> bool {
        (self.next_u64() % den) < num
    }
}

struct EmbeddedFlockExecutor {
    ctx: Mutex<SessionContext>,
    warehouse_dir: PathBuf,
    next_job_id: AtomicU64,
    results: Mutex<BTreeMap<String, (Schema, Vec<RowVector>)>>,
}

impl EmbeddedFlockExecutor {
    fn new(warehouse_dir: PathBuf) -> Self {
        let mut ctx = SessionContext::new();
        ctx.apply_workspace_dsl(
            &format!(
                r#"mount main directory "{}"; use main"#,
                warehouse_dir.to_string_lossy().replace('\\', "\\\\")
            ),
            goose_io::workspace::WorkspaceParseMode::Interactive,
            goose_io::workspace::WorkspacePosture::TrustedHost,
        )
        .expect("mount local warehouse directory");
        Self {
            ctx: Mutex::new(ctx),
            warehouse_dir,
            next_job_id: AtomicU64::new(1),
            results: Mutex::new(BTreeMap::new()),
        }
    }

    fn query_rows(&self, sql: &str) -> Data {
        let mut ctx = self.ctx.lock().unwrap();
        let SqlOutput::Rows { batches, .. } = ctx
            .execute_etl_sql(sql)
            .unwrap_or_else(|e| panic!("embedded SQL failed `{sql}`: {e}"))
        else {
            panic!("expected rows from `{sql}`");
        };
        flatten_rows(&batches)
    }

    fn warehouse_layout(&self) -> WarehouseLayout {
        WarehouseLayout {
            configured_paths: BTreeMap::new(),
            warehouse_root: Some(self.warehouse_dir.clone()),
        }
    }
}

impl FlockExecutor for EmbeddedFlockExecutor {
    fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
        let job_id = self.next_job_id.fetch_add(1, Ordering::SeqCst);
        let mut ctx = self.ctx.lock().unwrap();
        for (alias, input) in &req.inputs {
            let (schema, batches) = self.results.lock().unwrap()[input].clone();
            ctx.register_memory(alias, schema, batches);
        }
        let output = ctx.execute_etl_sql(&req.sql).map_err(|e| {
            FlockError::new(format!("embedded execution failed for `{}`: {e}", req.sql))
        })?;
        let sink_summary = output.sink_summary().cloned().map(|summary| {
            let target_path = summary.target_path.to_string_lossy().into_owned();
            FlockSinkSummary {
                target_path: Some(target_path),
                snapshot_id: summary.snapshot_id,
                rows_written: summary.rows_written,
                files_written: summary.files_written,
                bytes_written: summary.bytes_written,
                format_version: summary.format_version,
            }
        });
        match output {
            SqlOutput::Rows {
                batches, schema, ..
            } => {
                let total_rows: usize = if let Some(ref sink) = sink_summary {
                    sink.rows_written as usize
                } else {
                    batches.iter().map(RowVector::active_rows).sum()
                };
                let columns = schema
                    .fields()
                    .iter()
                    .map(|f| FlockColumnSchema {
                        name: f.name.clone(),
                        data_type: None,
                    })
                    .collect();
                if sink_summary.is_none() {
                    self.results
                        .lock()
                        .unwrap()
                        .insert(job_id.to_string(), (schema, batches));
                }
                Ok(FlockJobRecord {
                    job_id: job_id.to_string(),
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
            other => Err(FlockError::new(format!("unexpected SQL output: {other:?}")).into()),
        }
    }

    fn poll(
        &self,
        _job_id: &str,
        _wait_ms: u64,
        _tenant_id: Option<&str>,
    ) -> Result<FlockJobRecord> {
        unreachable!()
    }

    fn cancel(&self, _job_id: &str, _tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        unreachable!()
    }
}

fn flatten_rows(batches: &[RowVector]) -> Data {
    let mut rows = Vec::new();
    for b in batches {
        let c = b.compact();
        for r in 0..c.num_rows {
            rows.push(c.get_row(r));
        }
    }
    rows
}

fn row_key(row: &[ScalarValue]) -> Vec<String> {
    row.iter()
        .map(|s| match s {
            ScalarValue::Float64(v) => format!("d{:016x}", v.to_bits()),
            ScalarValue::Float32(v) => format!("f{:08x}", v.to_bits()),
            _ => format!("{s:?}"),
        })
        .collect()
}

fn bag(rows: &Data) -> Bag {
    let mut out = Bag::new();
    for r in rows {
        *out.entry(row_key(r)).or_default() += 1;
    }
    out
}

fn triple_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("uid", DataType::Int64, true),
        Field::new("amt", DataType::Int64, true),
    ])
}

fn triple_rows(data: &[Triple]) -> Data {
    let opt = |v: Option<i64>| {
        v.map(ScalarValue::Int64)
            .unwrap_or(ScalarValue::Null(DataType::Int64))
    };
    data.iter()
        .map(|&(id, uid, amt)| vec![ScalarValue::Int64(id), opt(uid), opt(amt)])
        .collect()
}

fn batches(schema: &Schema, rows: &Data) -> Vec<RowVector> {
    let vs = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let values: Vec<_> = rows.iter().map(|r| r[i].clone()).collect();
            Arc::new(Vector::from_scalars(&f.data_type, &values).unwrap())
        })
        .collect();
    vec![RowVector::new(Arc::new(schema.clone()), vs).unwrap()]
}

fn save_iceberg(
    ctx: &mut SessionContext,
    dir: &Path,
    name: &str,
    schema: &Schema,
    rows: &Data,
    append: bool,
) -> TableCatalogState {
    let dest = dir.join(name);
    let bs = batches(schema, rows);
    if !dest.exists() {
        IcebergTableWriter::write_table(&dest, schema, &bs, None, 64, &[]).unwrap();
    } else {
        ctx.register_memory("sm_stage", schema.clone(), bs);
        let op = if append { "INTO" } else { "OVERWRITE" };
        ctx.execute_etl_sql(&format!("INSERT {op} {name} SELECT * FROM sm_stage"))
            .unwrap();
    }
    ctx.register_iceberg(name, &dest, None).unwrap();
    catalog_state_from_iceberg_metadata(&load_local_iceberg_metadata(&dest).unwrap().unwrap())
}

fn compact_iceberg(ctx: &mut SessionContext, dir: &Path, name: &str) -> TableCatalogState {
    let dest = dir.join(name);
    ctx.execute_etl_sql(&format!("OPTIMIZE TABLE {name} (DATA, FORCE)"))
        .unwrap();
    ctx.register_iceberg(name, &dest, None).unwrap();
    catalog_state_from_iceberg_metadata(&load_local_iceberg_metadata(&dest).unwrap().unwrap())
}

fn oracle_query(ctx: &mut SessionContext, sql: &str) -> Data {
    let SqlOutput::Rows { batches, .. } = ctx
        .execute_etl_sql(sql)
        .unwrap_or_else(|e| panic!("oracle SQL failed `{sql}`: {e}"))
    else {
        panic!("expected rows from oracle `{sql}`");
    };
    flatten_rows(&batches)
}

fn gen_triple(rng: &mut Rng, next_id: &mut i64, existing: &[Triple]) -> Triple {
    // 25% chance to emit an exact duplicate of an existing row to hammer multiset exactness!
    if !existing.is_empty() && rng.chance(1, 4) {
        return existing[rng.usize(existing.len())];
    }
    *next_id += 1;
    let uid = if rng.chance(1, 5) {
        None
    } else {
        Some(rng.range_i64(1, 5))
    };
    let amt = if rng.chance(1, 5) {
        None
    } else {
        Some(rng.range_i64(-25, 40))
    };
    (*next_id, uid, amt)
}

/// Applies one randomized mutation to `rows` and commits it to Iceberg:
/// INSERT batch, DELETE subset, UPDATE values/keys, INSERT OVERWRITE (low/high churn),
/// pure OPTIMIZE compaction, delete-all-rows empty transition, or refill.
fn mutate_base_table(
    rng: &mut Rng,
    ctx: &mut SessionContext,
    dir: &Path,
    name: &str,
    rows: &mut Vec<Triple>,
    next_id: &mut i64,
    allow_compact: bool,
) -> (TableCatalogState, &'static str) {
    let schema = triple_schema();
    if rows.is_empty() {
        // Refill 2..=5 rows
        let count = rng.range_i64(2, 5) as usize;
        let mut added = Vec::with_capacity(count);
        for _ in 0..count {
            let r = gen_triple(rng, next_id, rows);
            rows.push(r);
            added.push(r);
        }
        let mut st = save_iceberg(ctx, dir, name, &schema, &triple_rows(&added), true);
        st.estimated_change_pct = 100;
        return (st, "refill");
    }

    let op = rng.usize(100);
    if allow_compact && op < 15 {
        let st = compact_iceberg(ctx, dir, name);
        return (st, "optimize");
    }
    if op < 45 {
        // Append 1..=3 rows (native IncrementalDelta)
        let count = rng.range_i64(1, 3) as usize;
        let mut added = Vec::with_capacity(count);
        for _ in 0..count {
            let r = gen_triple(rng, next_id, rows);
            rows.push(r);
            added.push(r);
        }
        let mut st = save_iceberg(ctx, dir, name, &schema, &triple_rows(&added), true);
        if let Some(last) = st.snapshot_history.last_mut() {
            last.estimated_change_pct = 15;
        }
        st.estimated_change_pct = 15;
        (st, "append")
    } else if op < 65 {
        // Delete 1..=2 rows (including potential group zero-out)
        let del_cnt = rng.range_i64(1, 2.min(rows.len() as i64)) as usize;
        for _ in 0..del_cnt {
            if !rows.is_empty() {
                let idx = rng.usize(rows.len());
                rows.swap_remove(idx);
            }
        }
        let mut st = save_iceberg(ctx, dir, name, &schema, &triple_rows(rows), false);
        let pct = if rng.chance(1, 2) { 10 } else { 80 };
        st.estimated_change_pct = pct;
        if let Some(last) = st.snapshot_history.last_mut() {
            last.estimated_change_pct = pct;
        }
        (st, "delete")
    } else if op < 85 {
        // Update 1..=2 rows (changing uid or amt, possibly to/from NULL)
        let upd_cnt = rng.range_i64(1, 2.min(rows.len() as i64)) as usize;
        for _ in 0..upd_cnt {
            let idx = rng.usize(rows.len());
            if rng.chance(1, 2) {
                rows[idx].1 = if rng.chance(1, 4) {
                    None
                } else {
                    Some(rng.range_i64(1, 5))
                };
            }
            rows[idx].2 = if rng.chance(1, 4) {
                None
            } else {
                Some(rng.range_i64(-25, 40))
            };
        }
        let mut st = save_iceberg(ctx, dir, name, &schema, &triple_rows(rows), false);
        let pct = if rng.chance(2, 3) { 12 } else { 75 };
        st.estimated_change_pct = pct;
        if let Some(last) = st.snapshot_history.last_mut() {
            last.estimated_change_pct = pct;
        }
        (st, "update")
    } else if op < 93 {
        // Delete ALL rows -> empty transition!
        rows.clear();
        let mut st = save_iceberg(ctx, dir, name, &schema, &triple_rows(rows), false);
        st.estimated_change_pct = 10;
        if let Some(last) = st.snapshot_history.last_mut() {
            last.estimated_change_pct = 10;
        }
        (st, "empty")
    } else {
        // Full overwrite with fresh rows (exercises IncrementalSnapshotDiff vs FULL threshold)
        rows.clear();
        let count = rng.range_i64(2, 6) as usize;
        for _ in 0..count {
            let r = gen_triple(rng, next_id, rows);
            rows.push(r);
        }
        let mut st = save_iceberg(ctx, dir, name, &schema, &triple_rows(rows), false);
        let pct = if rng.chance(1, 2) { 15 } else { 90 };
        st.estimated_change_pct = pct;
        if let Some(last) = st.snapshot_history.last_mut() {
            last.estimated_change_pct = pct;
        }
        (st, "overwrite")
    }
}

/// 80 randomized state-machine steps across 2 seeds verifying 12 diverse single-hop
/// Flow Table SQL shapes (COUNT/SUM, GROUP BY expr & alias, MIN/MAX, shadowed CTE,
/// IN/EXISTS/scalar subqueries, volatile NOW(), quoted identifiers, non-trailing
/// wildcard, user `_weight` column, and checked audit vs unchecked direct CTAS).
#[test]
fn state_machine_single_hop_sql_diversity_oracle() -> Result<()> {
    let specs: Vec<(&str, &str, &str)> = vec![
        (
            "ft_star",
            "FRESHNESS = '1s'",
            "SELECT * FROM orders WHERE amt > 0",
        ),
        (
            "ft_agg_lin",
            "FRESHNESS = '1s'",
            "SELECT uid, COUNT(*) AS n_all, COUNT(amt) AS n_nn, SUM(amt) AS total FROM orders GROUP BY uid",
        ),
        (
            "ft_agg_alias",
            "FRESHNESS = '1s'",
            "SELECT uid AS grp, COUNT(*) AS cnt, SUM(amt) AS s FROM orders GROUP BY grp",
        ),
        (
            "ft_agg_expr",
            "FRESHNESS = '1s'",
            "SELECT COALESCE(uid, -1) AS k, COUNT(*) AS n, SUM(amt) AS s FROM orders GROUP BY COALESCE(uid, -1)",
        ),
        (
            "ft_minmax",
            "FRESHNESS = '1s'",
            "SELECT uid, MIN(amt) AS lo, MAX(amt) AS hi FROM orders GROUP BY uid",
        ),
        (
            "ft_cte_shadow",
            "FRESHNESS = '1s'",
            "WITH orders AS (SELECT id, uid, amt FROM orders WHERE amt >= 0) SELECT id, uid FROM orders",
        ),
        (
            "ft_subq_in",
            "FRESHNESS = '1s'",
            "SELECT id, amt FROM orders WHERE uid IN (SELECT uid FROM dim)",
        ),
        (
            "ft_subq_exists",
            "FRESHNESS = '1s'",
            "SELECT o.id, o.amt FROM orders o WHERE EXISTS (SELECT 1 FROM dim d WHERE d.uid = o.uid)",
        ),
        (
            "ft_volatile",
            "FRESHNESS = '1s'",
            "SELECT id, NOW() IS NOT NULL AS has_ts FROM orders",
        ),
        (
            "ft_quoted",
            "FRESHNESS = '1s'",
            "SELECT \"o x\".id, \"o x\".uid AS \"group\" FROM orders AS \"o x\"",
        ),
        (
            "ft_union_wild",
            "FRESHNESS = '1s'",
            "SELECT *, 10 AS tag FROM orders UNION ALL SELECT id, uid, amt, 20 AS tag FROM dim",
        ),
        (
            "ft_user_weight",
            "FRESHNESS = '1s'",
            "SELECT id, amt AS _weight FROM orders",
        ),
        (
            "ft_checked",
            "FRESHNESS = '1s' CHECK (bounded: amt IS NULL OR amt >= -100) ASSERT (id > 0) ON FAILURE WARN",
            "SELECT id, uid, amt FROM orders",
        ),
    ];

    let ddl = specs
        .iter()
        .map(|(name, opts, sql)| format!("CREATE FLOW TABLE {name} {opts} AS {sql};"))
        .collect::<Vec<_>>()
        .join("\n");
    let models = parse_models_sql(&ddl)?;

    for seed in [0x51A7_E001u64, 0x51A7_E002u64] {
        let mut rng = Rng::new(seed);
        let dir = tempfile::tempdir().unwrap();
        let exec = EmbeddedFlockExecutor::new(dir.path().to_path_buf());
        let layout = exec.warehouse_layout();
        let controller = FlockController::new(CascadeOrchestrator {
            executor: exec,
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        })
        .with_warehouse_layout(layout);

        let mut oracle = SessionContext::new();
        let mut orders_rows: Vec<Triple> = vec![
            (1, Some(1), Some(10)),
            (1, Some(1), Some(10)),
            (2, None, Some(5)),
            (3, Some(2), None),
        ];
        let mut dim_rows: Vec<Triple> = vec![(100, Some(1), Some(7)), (101, Some(3), Some(9))];
        let mut next_order_id = 10i64;
        let mut next_dim_id = 200i64;

        let mut state = Cat::new();
        let schema = triple_schema();

        for step in 0..40usize {
            let (ord_st, ord_op) = if step == 0 {
                let st = save_iceberg(
                    &mut controller.orchestrator.executor.ctx.lock().unwrap(),
                    dir.path(),
                    "orders",
                    &schema,
                    &triple_rows(&orders_rows),
                    false,
                );
                (st, "init")
            } else {
                mutate_base_table(
                    &mut rng,
                    &mut controller.orchestrator.executor.ctx.lock().unwrap(),
                    dir.path(),
                    "orders",
                    &mut orders_rows,
                    &mut next_order_id,
                    true,
                )
            };
            let (dim_st, dim_op) = if step == 0 {
                let st = save_iceberg(
                    &mut controller.orchestrator.executor.ctx.lock().unwrap(),
                    dir.path(),
                    "dim",
                    &schema,
                    &triple_rows(&dim_rows),
                    false,
                );
                (st, "init")
            } else if rng.chance(1, 2) {
                mutate_base_table(
                    &mut rng,
                    &mut controller.orchestrator.executor.ctx.lock().unwrap(),
                    dir.path(),
                    "dim",
                    &mut dim_rows,
                    &mut next_dim_id,
                    true,
                )
            } else {
                (state["dim"].clone(), "unchanged")
            };

            state.insert("orders".into(), ord_st);
            state.insert("dim".into(), dim_st);
            oracle.register_memory(
                "orders",
                schema.clone(),
                batches(&schema, &triple_rows(&orders_rows)),
            );
            oracle.register_memory(
                "dim",
                schema.clone(),
                batches(&schema, &triple_rows(&dim_rows)),
            );

            // Periodically compact a target Flow Table externally to prove lineage recovery!
            if step > 0 && step % 13 == 0 {
                let dt_st = compact_iceberg(
                    &mut controller.orchestrator.executor.ctx.lock().unwrap(),
                    dir.path(),
                    "ft_agg_lin",
                );
                state.insert("ft_agg_lin".into(), dt_st);
            }

            let now_ms = gooseflow_flock::current_utc_ms() + ((step as i64 + 1) * 5_000);
            controller.run_tick(
                (step + 1) as u64,
                &["orders", "dim"],
                &models,
                &mut state,
                now_ms,
                &FlockControlOptions {
                    force_refresh: true,
                    ..Default::default()
                },
            )?;

            for &(name, _, query_sql) in &specs {
                let got = controller
                    .orchestrator
                    .executor
                    .query_rows(&format!("SELECT * FROM {name}"));
                let expected = oracle_query(&mut oracle, query_sql);
                assert_eq!(
                    bag(&got),
                    bag(&expected),
                    "seed={seed:#x} step={step} ord_op={ord_op} dim_op={dim_op} table={name} diverged!"
                );
            }
        }
    }
    Ok(())
}

/// 40 randomized state-machine steps on a `Float64` Iceberg table mixing `+0.0`,
/// `-0.0`, `NaN`, finite values, NULLs, duplicates, overwrites, appends, empty,
/// and refill — verifying bit-exact IEEE-754 multiset parity after EVERY step.
#[test]
fn state_machine_float_bit_exact_oracle() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let exec = EmbeddedFlockExecutor::new(dir.path().to_path_buf());
    let layout = exec.warehouse_layout();
    let controller = FlockController::new(CascadeOrchestrator {
        executor: exec,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_warehouse_layout(layout);

    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Float64, true),
    ]);
    let models = parse_models_sql(
        "CREATE FLOW TABLE ft_flt FRESHNESS = '1s' AS SELECT id, val FROM metrics;
         CREATE FLOW TABLE ft_flt_pos FRESHNESS = '1s' AS SELECT id, val FROM ft_flt WHERE id > 0;",
    )?;

    let pool: &[Option<f64>] = &[
        Some(0.0),
        Some(-0.0),
        Some(f64::NAN),
        Some(1.5),
        Some(-3.25),
        None,
    ];
    let to_data = |items: &[(i64, Option<f64>)]| -> Data {
        items
            .iter()
            .map(|&(id, v)| {
                vec![
                    ScalarValue::Int64(id),
                    v.map(ScalarValue::Float64)
                        .unwrap_or(ScalarValue::Null(DataType::Float64)),
                ]
            })
            .collect()
    };

    let mut rng = Rng::new(0xF10A_7001);
    let mut oracle = SessionContext::new();
    let mut rows: Vec<(i64, Option<f64>)> =
        vec![(1, Some(0.0)), (2, Some(-0.0)), (3, Some(f64::NAN))];
    let mut next_id = 10i64;
    let mut state = Cat::new();

    for step in 0..40usize {
        let append = step > 0 && !rows.is_empty() && rng.chance(1, 2);
        let write_data = if step == 0 {
            to_data(&rows)
        } else if rows.is_empty() || append {
            let cnt = rng.range_i64(1, 3) as usize;
            let mut added = Vec::with_capacity(cnt);
            for _ in 0..cnt {
                next_id += 1;
                let pair = (next_id, pool[rng.usize(pool.len())]);
                rows.push(pair);
                added.push(pair);
            }
            to_data(&added)
        } else if rng.chance(1, 6) {
            rows.clear();
            to_data(&rows)
        } else {
            // Flip +0.0 <-> -0.0 or replace values
            let idx = rng.usize(rows.len());
            rows[idx].1 = pool[rng.usize(pool.len())];
            to_data(&rows)
        };

        let mut st = save_iceberg(
            &mut controller.orchestrator.executor.ctx.lock().unwrap(),
            dir.path(),
            "metrics",
            &schema,
            &write_data,
            append,
        );
        assert!(st.has_float_columns);
        st.estimated_change_pct = 10;
        if let Some(last) = st.snapshot_history.last_mut() {
            last.estimated_change_pct = 10;
        }
        state.insert("metrics".into(), st);
        oracle.register_memory("metrics", schema.clone(), batches(&schema, &to_data(&rows)));

        let r = controller.run_tick(
            (step + 1) as u64,
            &["metrics"],
            &models,
            &mut state,
            10_000 + (step as i64) * 5_000,
            &FlockControlOptions {
                force_refresh: true,
                ..Default::default()
            },
        )?;
        assert!(
            r.executed.iter().all(|w| w.mode == CascadeMode::Full),
            "float Flow Tables must always degrade to FULL for bit-exact parity"
        );

        let got = controller
            .orchestrator
            .executor
            .query_rows("SELECT id, val FROM ft_flt_pos");
        let exp = oracle_query(&mut oracle, "SELECT id, val FROM metrics WHERE id > 0");
        assert_eq!(
            bag(&got),
            bag(&exp),
            "float bit parity diverged at step {step}"
        );
    }
    Ok(())
}

/// 60 randomized state-machine steps across 2 seeds on a 3-hop Flow Table chain
/// (`orders -> hop1 -> hop2 -> hop3`) mixing appends, deletes, updates, overwrites,
/// base & target `OPTIMIZE TABLE`, empty/refill, AND simulated snapshot expiration.
#[test]
fn state_machine_three_hop_chain_and_compaction_expiry_oracle() -> Result<()> {
    let models = parse_models_sql(
        "CREATE FLOW TABLE hop1 FRESHNESS = DOWNSTREAM AS
           SELECT id, uid, amt AS _weight FROM orders WHERE amt IS NULL OR amt > -20;
         CREATE FLOW TABLE hop2 FRESHNESS = DOWNSTREAM AS
           SELECT id, uid, _weight * 2 AS scaled FROM hop1;
         CREATE FLOW TABLE hop3 FRESHNESS = '1s' AS
           SELECT uid, COUNT(*) AS cnt, SUM(scaled) AS total FROM hop2 GROUP BY uid;",
    )?;
    let hop3_oracle_sql = "SELECT uid, COUNT(*) AS cnt, SUM(amt * 2) AS total FROM orders WHERE amt IS NULL OR amt > -20 GROUP BY uid";

    for seed in [0xC4A1_1001u64, 0xC4A1_1002u64] {
        let mut rng = Rng::new(seed);
        let dir = tempfile::tempdir().unwrap();
        let exec = EmbeddedFlockExecutor::new(dir.path().to_path_buf());
        let layout = exec.warehouse_layout();
        let controller = FlockController::new(CascadeOrchestrator {
            executor: exec,
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        })
        .with_warehouse_layout(layout);

        let mut oracle = SessionContext::new();
        let schema = triple_schema();
        let mut rows: Vec<Triple> = vec![
            (1, Some(1), Some(10)),
            (2, Some(1), Some(20)),
            (3, None, Some(5)),
        ];
        let mut next_id = 10i64;
        let mut state = Cat::new();

        for step in 0..30usize {
            let (mut ord_st, op) = if step == 0 {
                let st = save_iceberg(
                    &mut controller.orchestrator.executor.ctx.lock().unwrap(),
                    dir.path(),
                    "orders",
                    &schema,
                    &triple_rows(&rows),
                    false,
                );
                (st, "init")
            } else {
                mutate_base_table(
                    &mut rng,
                    &mut controller.orchestrator.executor.ctx.lock().unwrap(),
                    dir.path(),
                    "orders",
                    &mut rows,
                    &mut next_id,
                    true,
                )
            };

            // Simulate snapshot expiration on base table every 9th step (truncate history to head)
            if step > 1 && step % 9 == 0 && ord_st.snapshot_history.len() > 1 {
                let head_only = ord_st.snapshot_history.last().cloned().unwrap();
                ord_st.snapshot_history = vec![head_only];
            }

            // Periodically compact an intermediate target table externally!
            if step > 1 && step % 7 == 0 {
                let h1 = compact_iceberg(
                    &mut controller.orchestrator.executor.ctx.lock().unwrap(),
                    dir.path(),
                    "hop1",
                );
                state.insert("hop1".into(), h1);
            }

            state.insert("orders".into(), ord_st);
            oracle.register_memory(
                "orders",
                schema.clone(),
                batches(&schema, &triple_rows(&rows)),
            );

            let now_ms = gooseflow_flock::current_utc_ms() + ((step as i64 + 1) * 5_000);
            controller.run_tick(
                (step + 1) as u64,
                &["orders"],
                &models,
                &mut state,
                now_ms,
                &FlockControlOptions {
                    force_refresh: true,
                    ..Default::default()
                },
            )?;

            let got = controller
                .orchestrator
                .executor
                .query_rows("SELECT uid, cnt, total FROM hop3");
            let exp = oracle_query(&mut oracle, hop3_oracle_sql);
            assert_eq!(
                bag(&got),
                bag(&exp),
                "3-hop chain mismatch seed={seed:#x} step={step} op={op}"
            );
        }
    }
    Ok(())
}

/// 60 randomized state-machine steps across 2 seeds covering BOTH:
/// - Diamond DAG (`orders -> branch_a & branch_b -> diamond_union -> diamond_agg`)
/// - Fan-In / Fan-Out DAG (`orders, dim -> joined (EquiJoin) + orders_agg + dim_clean ->
///   fan_summary`)
#[test]
fn state_machine_diamond_and_fan_in_out_oracle() -> Result<()> {
    let models = parse_models_sql(
        "CREATE FLOW TABLE branch_a FRESHNESS = DOWNSTREAM AS
           SELECT id, uid, amt FROM orders WHERE amt > 0;
         CREATE FLOW TABLE branch_b FRESHNESS = DOWNSTREAM AS
           SELECT id, uid, amt FROM orders WHERE uid IS NOT NULL;
         CREATE FLOW TABLE diamond_union FRESHNESS = DOWNSTREAM AS
           SELECT id, uid, amt FROM branch_a UNION ALL SELECT id, uid, amt FROM branch_b;
         CREATE FLOW TABLE diamond_agg FRESHNESS = '1s' AS
           SELECT uid, COUNT(*) AS n, SUM(amt) AS s FROM diamond_union GROUP BY uid;

         CREATE FLOW TABLE dim_clean FRESHNESS = DOWNSTREAM AS
           SELECT id AS dim_id, uid, amt AS weight FROM dim WHERE uid IS NOT NULL;
         CREATE FLOW TABLE joined_fan FRESHNESS = DOWNSTREAM AS
           SELECT o.id, o.uid, o.amt, d.weight FROM orders o INNER JOIN dim_clean d ON o.uid = d.uid;
         CREATE FLOW TABLE fan_summary FRESHNESS = '1s' AS
           SELECT uid, COUNT(*) AS pairs, SUM(amt + weight) AS score FROM joined_fan GROUP BY uid;",
    )?;

    let diamond_oracle = "SELECT uid, COUNT(*) AS n, SUM(amt) AS s FROM (SELECT id, uid, amt FROM orders WHERE amt > 0 UNION ALL SELECT id, uid, amt FROM orders WHERE uid IS NOT NULL) t GROUP BY uid";
    let fan_oracle = "SELECT o.uid, COUNT(*) AS pairs, SUM(o.amt + d.amt) AS score FROM orders o INNER JOIN dim d ON o.uid = d.uid WHERE d.uid IS NOT NULL GROUP BY o.uid";

    for seed in [0xD1A0_0001u64, 0xD1A0_0002u64] {
        let mut rng = Rng::new(seed);
        let dir = tempfile::tempdir().unwrap();
        let exec = EmbeddedFlockExecutor::new(dir.path().to_path_buf());
        let layout = exec.warehouse_layout();
        let controller = FlockController::new(CascadeOrchestrator {
            executor: exec,
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        })
        .with_warehouse_layout(layout);

        let mut oracle = SessionContext::new();
        let schema = triple_schema();
        let mut orders_rows: Vec<Triple> = vec![
            (1, Some(1), Some(10)),
            (2, Some(2), Some(-5)),
            (3, None, Some(15)),
        ];
        let mut dim_rows: Vec<Triple> = vec![(100, Some(1), Some(4)), (101, Some(2), Some(8))];
        let mut next_order_id = 10i64;
        let mut next_dim_id = 200i64;
        let mut state = Cat::new();

        for step in 0..30usize {
            let (ord_st, ord_op) = if step == 0 {
                let st = save_iceberg(
                    &mut controller.orchestrator.executor.ctx.lock().unwrap(),
                    dir.path(),
                    "orders",
                    &schema,
                    &triple_rows(&orders_rows),
                    false,
                );
                (st, "init")
            } else {
                mutate_base_table(
                    &mut rng,
                    &mut controller.orchestrator.executor.ctx.lock().unwrap(),
                    dir.path(),
                    "orders",
                    &mut orders_rows,
                    &mut next_order_id,
                    true,
                )
            };
            let (dim_st, dim_op) = if step == 0 {
                let st = save_iceberg(
                    &mut controller.orchestrator.executor.ctx.lock().unwrap(),
                    dir.path(),
                    "dim",
                    &schema,
                    &triple_rows(&dim_rows),
                    false,
                );
                (st, "init")
            } else if rng.chance(2, 3) {
                mutate_base_table(
                    &mut rng,
                    &mut controller.orchestrator.executor.ctx.lock().unwrap(),
                    dir.path(),
                    "dim",
                    &mut dim_rows,
                    &mut next_dim_id,
                    true,
                )
            } else {
                (state["dim"].clone(), "unchanged")
            };

            let ord_snap = ord_st.current_snapshot_id.unwrap();
            let dim_snap = dim_st.current_snapshot_id.unwrap();
            state.insert("orders".into(), ord_st);
            state.insert("dim".into(), dim_st);
            oracle.register_memory(
                "orders",
                schema.clone(),
                batches(&schema, &triple_rows(&orders_rows)),
            );
            oracle.register_memory(
                "dim",
                schema.clone(),
                batches(&schema, &triple_rows(&dim_rows)),
            );

            let now_ms = gooseflow_flock::current_utc_ms() + ((step as i64 + 1) * 5_000);
            controller.run_tick(
                (step + 1) as u64,
                &["orders", "dim"],
                &models,
                &mut state,
                now_ms,
                &FlockControlOptions {
                    force_refresh: true,
                    ..Default::default()
                },
            )?;

            // Verify diamond consistent root cut & exact parity
            assert_eq!(state["diamond_agg"].root_cut.get("orders"), Some(&ord_snap));
            let got_d = controller
                .orchestrator
                .executor
                .query_rows("SELECT uid, n, s FROM diamond_agg");
            let exp_d = oracle_query(&mut oracle, diamond_oracle);
            assert_eq!(
                bag(&got_d),
                bag(&exp_d),
                "diamond mismatch seed={seed:#x} step={step} ord={ord_op}"
            );

            // Verify fan-in/fan-out consistent root cut & exact parity
            assert_eq!(state["fan_summary"].root_cut.get("orders"), Some(&ord_snap));
            assert_eq!(state["fan_summary"].root_cut.get("dim"), Some(&dim_snap));
            let got_f = controller
                .orchestrator
                .executor
                .query_rows("SELECT uid, pairs, score FROM fan_summary");
            let exp_f = oracle_query(&mut oracle, fan_oracle);
            assert_eq!(
                bag(&got_f),
                bag(&exp_f),
                "fan-in/out mismatch seed={seed:#x} step={step} ord={ord_op} dim={dim_op}"
            );
        }
    }
    Ok(())
}
