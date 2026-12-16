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

//! End-to-end Dynamic Table cascade integration tests executing GooseFlow's
//! generated SQL natively inside an embedded GooseDB (`goose-dataframe`)
//! session over real local Apache Iceberg tables.

use std::collections::BTreeMap;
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
use gooseflow_flock::FlockController;
use gooseflow_flock::FlockError;
use gooseflow_flock::FlockExecutor;
use gooseflow_flock::FlockJobRecord;
use gooseflow_flock::FlockJobRequest;
use gooseflow_flock::FlockJobState;
use gooseflow_flock::Result;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::UpstreamTransition;
use gooseflow_flock::build_cascade_plan;
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::load_local_iceberg_metadata;
use gooseflow_flock::parse_models_sql;

/// In-process [`FlockExecutor`] backed by embedded GooseDB (`SessionContext`).
///
/// Executes each submitted SQL statement directly against real local Iceberg
/// tables (including `VERSION AS OF <snapshot_id>` time travel and `_weight`
/// two-snapshot Z-set diff queries) and records the resulting `RowVector`
/// batches for Iceberg materialization and oracle parity checks.
struct EmbeddedGooseDbExecutor {
    ctx: Mutex<SessionContext>,
    next_job_id: AtomicU64,
    results: Mutex<BTreeMap<String, (Schema, Vec<RowVector>)>>,
}

impl EmbeddedGooseDbExecutor {
    fn new(ctx: SessionContext) -> Self {
        Self {
            ctx: Mutex::new(ctx),
            next_job_id: AtomicU64::new(1),
            results: Mutex::new(BTreeMap::new()),
        }
    }

    fn take_result(&self, job_id: &str) -> (Schema, Vec<RowVector>) {
        self.results
            .lock()
            .unwrap()
            .remove(job_id)
            .expect("missing embedded GooseDB job output")
    }

    fn register_iceberg(&self, name: &str, dir: &std::path::Path) {
        self.ctx
            .lock()
            .unwrap()
            .register_iceberg(name, dir, None)
            .expect("register Iceberg table in embedded GooseDB");
    }

    fn query_rows(&self, sql: &str) -> Vec<Vec<ScalarValue>> {
        let mut ctx = self.ctx.lock().unwrap();
        let SqlOutput::Rows { batches, .. } = ctx
            .execute_etl_sql(sql)
            .unwrap_or_else(|e| panic!("embedded GooseDB SQL failed `{sql}`: {e}"))
        else {
            panic!("expected rows from `{sql}`");
        };
        flatten_rows(&batches)
    }
}

impl FlockExecutor for EmbeddedGooseDbExecutor {
    fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
        let job_id = self.next_job_id.fetch_add(1, Ordering::SeqCst);
        let mut ctx = self.ctx.lock().unwrap();
        for (alias, input) in &req.inputs {
            let (schema, batches) = self.results.lock().unwrap()[input].clone();
            ctx.register_memory(alias, schema, batches);
        }
        let output = ctx.execute_etl_sql(&req.sql).map_err(|e| {
            FlockError::new(format!(
                "embedded GooseDB execution failed for `{}`: {e}",
                req.sql
            ))
        })?;
        let (schema, batches) = match output {
            SqlOutput::Rows {
                batches, schema, ..
            } => (schema, batches),
            other => {
                return Err(FlockError::new(format!(
                    "expected row output from GooseDB, got {other:?}"
                ))
                .into());
            }
        };
        let total_rows: usize = batches.iter().map(RowVector::active_rows).sum();
        let columns = schema
            .fields()
            .iter()
            .map(|f| gooseflow_flock::FlockColumnSchema {
                name: f.name.clone(),
                data_type: None,
            })
            .collect();
        self.results
            .lock()
            .unwrap()
            .insert(job_id.to_string(), (schema, batches));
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
            sink_summary: None,
            result_uri: None,
            error: None,
            error_code: None,
        })
    }

    fn poll(&self, job_id: &str, _wait_ms: u64, tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        Ok(FlockJobRecord {
            job_id: job_id.to_string(),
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
            job_id: job_id.to_string(),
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

fn flatten_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut rows = Vec::new();
    for b in batches {
        let c = b.compact();
        for r in 0..c.num_rows {
            rows.push(c.get_row(r));
        }
    }
    rows
}

fn make_orders_batch(rows: &[(i64, i64, i64)]) -> (Schema, RowVector) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("uid", DataType::Int64, false),
        Field::new("amt", DataType::Int64, false),
    ]);
    let ids: Vec<ScalarValue> = rows.iter().map(|r| ScalarValue::Int64(r.0)).collect();
    let uids: Vec<ScalarValue> = rows.iter().map(|r| ScalarValue::Int64(r.1)).collect();
    let amts: Vec<ScalarValue> = rows.iter().map(|r| ScalarValue::Int64(r.2)).collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int64, &ids).expect("id vector")),
            Arc::new(Vector::from_scalars(&DataType::Int64, &uids).expect("uid vector")),
            Arc::new(Vector::from_scalars(&DataType::Int64, &amts).expect("amt vector")),
        ],
    )
    .expect("construct orders RowVector");
    (schema, batch)
}

fn read_live_snapshot_id(table_dir: &std::path::Path) -> i64 {
    let meta = load_local_iceberg_metadata(table_dir)
        .expect("read Iceberg metadata")
        .expect("expected Iceberg table metadata");
    catalog_state_from_iceberg_metadata(&meta)
        .current_snapshot_id
        .expect("expected committed Iceberg snapshot id")
}

#[test]
fn embedded_goosedb_executes_dt_on_dt_cascade_and_snapshot_diff_ivm() -> Result<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let orders_dir = dir.path().join("orders");
    let clean_dir = dir.path().join("clean_orders");
    let totals_dir = dir.path().join("user_totals");

    // 1. Seed real Iceberg base table `orders` (snapshot 1) via GooseDB's IcebergTableWriter.
    let (orders_schema, batch1) = make_orders_batch(&[(1, 10, 100), (2, 10, -50), (3, 20, 200)]);
    IcebergTableWriter::write_table(&orders_dir, &orders_schema, &[batch1], None, 64, &[])
        .expect("write initial Iceberg orders table");
    let snap1 = read_live_snapshot_id(&orders_dir);

    let mut ctx = SessionContext::new();
    ctx.register_iceberg("orders", &orders_dir, None)
        .expect("register orders Iceberg table");
    let exec = EmbeddedGooseDbExecutor::new(ctx);

    let models = parse_models_sql(
        "CREATE DYNAMIC TABLE clean_orders \
           TARGET_LAG = DOWNSTREAM \
         AS \
           SELECT id, uid, amt FROM orders WHERE amt > 0; \
         CREATE DYNAMIC TABLE user_totals \
           TARGET_LAG = '30 seconds' \
         AS \
           SELECT uid, SUM(amt) AS total FROM clean_orders GROUP BY uid;",
    )?;

    let mut catalog = BTreeMap::from([(
        "orders".to_owned(),
        TableCatalogState {
            current_snapshot_id: Some(snap1),
            ..Default::default()
        },
    )]);

    // 2. Execute Round 1 cascade natively inside embedded GooseDB, materializing each DT into a
    //    real local Iceberg table so downstream waves read it via `VERSION AS OF`.
    let dt_dirs: BTreeMap<&str, PathBuf> = BTreeMap::from([
        ("clean_orders", clean_dir.clone()),
        ("user_totals", totals_dir.clone()),
    ]);
    let plan1 = build_cascade_plan(&["orders"], &models, &catalog)?;
    let orchestrator = CascadeOrchestrator {
        executor: exec,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    };
    let exec1 = orchestrator.execute_plan(&plan1, |table, rec, lineage| {
        let (schema, batches) = orchestrator.executor.take_result(&rec.job_id);
        let out_dir = &dt_dirs[table];
        let _ = std::fs::remove_dir_all(out_dir);
        IcebergTableWriter::write_table(out_dir, &schema, &batches, None, 64, &[])
            .map_err(|e| FlockError::new(format!("writing DT Iceberg table `{table}`: {e}")))?;
        let new_snap = read_live_snapshot_id(out_dir);
        orchestrator.executor.register_iceberg(table, out_dir);
        let watermarks = lineage
            .properties
            .get("gooseflow.upstream_watermarks")
            .map(|s| gooseflow_flock::parse_kv_watermarks(s))
            .unwrap_or_default();
        let root_cut = lineage
            .properties
            .get("gooseflow.root_cut")
            .map(|s| gooseflow_flock::parse_kv_watermarks(s))
            .unwrap_or_default();
        catalog.insert(
            table.to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(new_snap),
                upstream_watermarks: watermarks,
                root_cut,
                last_transition: UpstreamTransition::FullReplacement,
                estimated_change_pct: 10,
                last_refresh_ms: Some(10_000),
                ..Default::default()
            },
        );
        Ok(new_snap)
    })?;
    assert_eq!(exec1.len(), 2);

    // Verify materialized Iceberg Dynamic Tables match direct GooseDB oracle query!
    let totals_r1 = orchestrator
        .executor
        .query_rows("SELECT uid, total FROM user_totals ORDER BY uid");
    let oracle_r1 = orchestrator.executor.query_rows(
        "SELECT uid, SUM(amt) AS total FROM orders WHERE amt > 0 GROUP BY uid ORDER BY uid",
    );
    assert_eq!(totals_r1, oracle_r1);
    assert_eq!(
        totals_r1,
        vec![
            vec![ScalarValue::Int64(10), ScalarValue::Int64(100)],
            vec![ScalarValue::Int64(20), ScalarValue::Int64(200)],
        ]
    );

    // 3. Append snapshot 2 to `orders` via real GooseDB `INSERT INTO orders`!
    {
        let mut guard = orchestrator.executor.ctx.lock().unwrap();
        let (batch2_schema, batch2) = make_orders_batch(&[(4, 10, 50), (5, 30, 300)]);
        guard.register_memory("orders_delta_stage", batch2_schema, vec![batch2]);
        guard
            .execute_etl_sql("INSERT INTO orders SELECT id, uid, amt FROM orders_delta_stage")
            .expect("append second Iceberg snapshot to orders");
        guard
            .register_iceberg("orders", &orders_dir, None)
            .expect("refresh orders Iceberg catalog registration");
    }
    let snap2 = read_live_snapshot_id(&orders_dir);
    assert_ne!(snap1, snap2);

    // 4. Plan Round 2 with `FullReplacement` + 20% change on `orders` so GooseFlow emits real
    //    two-snapshot Z-set `_weight` diff SQL (`VERSION AS OF snap2` (+1) UNION ALL `VERSION AS OF
    //    snap1` (-1)), and execute that exact SQL natively in embedded GooseDB!
    catalog.insert(
        "orders".to_owned(),
        TableCatalogState {
            current_snapshot_id: Some(snap2),
            last_transition: UpstreamTransition::FullReplacement,
            estimated_change_pct: 20,
            ..Default::default()
        },
    );
    let plan2 = build_cascade_plan(&["orders"], &models, &catalog)?;
    assert_eq!(
        plan2.waves[0].mode.mode,
        CascadeMode::IncrementalSnapshotDiff
    );
    let diff_sql = &plan2.waves[0].sql;
    assert!(diff_sql.contains(&format!("VERSION AS OF {snap2}")));
    assert!(diff_sql.contains(&format!("VERSION AS OF {snap1}")));

    // Execute the exact GooseFlow-generated Z-set `_weight` diff SQL in GooseDB and
    // verify net weights collapse old rows (1, 3) to 0 and emit exact new rows (4, 5) with +1!
    let diff_rows = orchestrator.executor.query_rows(diff_sql);
    let mut net_multiset: BTreeMap<(i64, i64, i64), i64> = BTreeMap::new();
    for row in diff_rows {
        let (
            ScalarValue::Int64(id),
            ScalarValue::Int64(uid),
            ScalarValue::Int64(amt),
            ScalarValue::Int64(w),
        ) = (&row[0], &row[1], &row[2], &row[3])
        else {
            panic!("unexpected Z-set diff row schema: {row:?}");
        };
        let entry = net_multiset.entry((*id, *uid, *amt)).or_insert(0);
        *entry += *w;
        if *entry == 0 {
            net_multiset.remove(&(*id, *uid, *amt));
        }
    }
    assert_eq!(
        net_multiset,
        BTreeMap::from([((4, 10, 50), 1), ((5, 30, 300), 1)]),
        "two-snapshot Z-set diff executed in embedded GooseDB must yield exact net delta"
    );

    // 5. Verify `FlockController::plan_tick` respects TARGET_LAG on Round 2 cleanly: at t=20_000ms
    //    (10s < 30s) both waves defer; at t=40_000ms (30s >= 30s) both are due!
    let (_p_defer, tick_defer) = FlockController::<EmbeddedGooseDbExecutor>::plan_tick(
        &["orders"],
        &models,
        &catalog,
        20_000,
        false,
    )?;
    assert!(tick_defer.due_waves.is_empty());
    assert_eq!(tick_defer.deferred.len(), 2);

    let (_p_due, tick_due) = FlockController::<EmbeddedGooseDbExecutor>::plan_tick(
        &["orders"],
        &models,
        &catalog,
        40_000,
        false,
    )?;
    assert_eq!(tick_due.due_waves.len(), 2);
    Ok(())
}

#[test]
fn quality_gate_isolates_dirty_rows_and_publishes_repaired_candidate() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut state = BTreeMap::new();
    let models=parse_models_sql("CREATE DYNAMIC TABLE checked_orders CHECK (positive: amt > 0) ASSERT (id > 50) ON FAILURE WARN AS SELECT id, amt FROM orders;
        CREATE DYNAMIC TABLE downstream TARGET_LAG = '10 seconds' AS SELECT id, amt FROM checked_orders;")?;
    let orch = CascadeOrchestrator {
        executor: EmbeddedGooseDbExecutor::new(SessionContext::new()),
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    };
    for (source, amount) in [("dirty", -1), ("corrected", 42)] {
        let orders = dir.path().join(source);
        let (schema, batch) = make_orders_batch(&[(1, 10, amount)]);
        IcebergTableWriter::write_table(&orders, &schema, &[batch], None, 64, &[]).unwrap();
        orch.executor.register_iceberg("orders", &orders);
        state.insert(
            "orders".into(),
            TableCatalogState {
                current_snapshot_id: Some(read_live_snapshot_id(&orders)),
                ..Default::default()
            },
        );
        let plan = build_cascade_plan(&["orders"], &models, &state)?;
        let executed = orch.execute_plan(&plan, |name, record, _| {
            let path = dir.path().join(name);
            let (schema, batches) = orch.executor.take_result(&record.job_id);
            IcebergTableWriter::write_table(&path, &schema, &batches, None, 64, &[]).unwrap();
            orch.executor.register_iceberg(name, &path);
            Ok(read_live_snapshot_id(&path))
        })?;
        assert_eq!(executed[0].quality_gate[1].violations, Some(1));
        if amount < 0 {
            assert_eq!(executed[0].quality_gate[0].violations, Some(1));
            assert!(executed.iter().all(|w| w.committed_snapshot_id.is_none()));
            assert!(executed[1].job_id.is_none());
            assert!(!dir.path().join("checked_orders").exists());
            assert!(!dir.path().join("downstream").exists());
        } else {
            assert_eq!(executed[0].quality_gate[0].violations, Some(0));
            assert!(executed.iter().all(|w| w.committed_snapshot_id.is_some()));
            assert_eq!(
                orch.executor.query_rows("SELECT id, amt FROM downstream"),
                orch.executor.query_rows("SELECT id, amt FROM orders")
            );
        }
    }
    let invalid = parse_models_sql(
        "CREATE DYNAMIC TABLE bad TARGET_LAG = '10 seconds' ASSERT (missing_column > 0) AS SELECT id FROM orders;",
    )?;
    let plan = build_cascade_plan(&["orders"], &invalid, &state)?;
    let results = orch.execute_plan(&plan, |_, _, _| panic!("audit errors must not publish"))?;
    assert_eq!(results[0].quality_gate[0].violations, None);
    assert!(results[0].quality_gate[0].reason.is_some());

    // Verify SQL 3-valued NULL rejection on row-level CHECK (`WHERE NOT COALESCE((pred), FALSE)`)
    // AND aggregate ASSERT (`HAVING NOT COALESCE((COUNT(*) > 0), FALSE)`) on empty vs non-empty
    // output!
    let null_model = parse_models_sql(
        "CREATE DYNAMIC TABLE null_checked TARGET_LAG = '10 seconds' CHECK (positive_amt: amt > 0) AS SELECT id, CAST(NULL AS BIGINT) AS amt FROM orders;",
    )?;
    let null_plan = build_cascade_plan(&["orders"], &null_model, &state)?;
    let null_res = orch.execute_plan(&null_plan, |_, _, _| {
        panic!("NULL predicate must be blocked by CHECK, not bypassed by 3-valued logic")
    })?;
    assert_eq!(null_res[0].quality_gate[0].violations, Some(1));
    assert!(null_res[0].committed_snapshot_id.is_none());

    let empty_agg_model = parse_models_sql(
        "CREATE DYNAMIC TABLE empty_checked TARGET_LAG = '10 seconds' CHECK (row_ok: amt > 0) ASSERT (COUNT(*) > 0) AS SELECT id, amt FROM orders WHERE amt < -999;",
    )?;
    let empty_plan = build_cascade_plan(&["orders"], &empty_agg_model, &state)?;
    let empty_res = orch.execute_plan(&empty_plan, |_, _, _| {
        panic!("empty candidate must be blocked by aggregate ASSERT (COUNT(*) > 0)")
    })?;
    assert_eq!(
        empty_res[0].quality_gate[0].violations,
        Some(0),
        "row-level CHECK on 0 rows has 0 violations"
    );
    assert_eq!(
        empty_res[0].quality_gate[1].violations,
        Some(1),
        "aggregate ASSERT (COUNT(*) > 0) on 0 rows must emit 1 violation"
    );
    assert!(empty_res[0].committed_snapshot_id.is_none());

    let nonempty_agg_model = parse_models_sql(
        "CREATE DYNAMIC TABLE nonempty_checked TARGET_LAG = '10 seconds' ASSERT (COUNT(*) > 0) AS SELECT id, amt FROM orders WHERE amt > 0;",
    )?;
    let nonempty_plan = build_cascade_plan(&["orders"], &nonempty_agg_model, &state)?;
    let nonempty_res = orch.execute_plan(&nonempty_plan, |_, _, _| Ok(777))?;
    assert_eq!(nonempty_res[0].quality_gate[0].violations, Some(0));
    assert_eq!(nonempty_res[0].committed_snapshot_id, Some(777));
    Ok(())
}
