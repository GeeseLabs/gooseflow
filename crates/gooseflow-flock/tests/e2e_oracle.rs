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

//! Comprehensive differential oracle, real Apache Iceberg publication,
//! compaction-history, diamond DAG, and protocol fault-injection tests.

use std::collections::BTreeMap;
use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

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
use gooseflow_flock::FlockClientConfig;
use gooseflow_flock::FlockColumnSchema;
use gooseflow_flock::FlockControlOptions;
use gooseflow_flock::FlockController;
use gooseflow_flock::FlockError;
use gooseflow_flock::FlockExecutor;
use gooseflow_flock::FlockJobRecord;
use gooseflow_flock::FlockJobRequest;
use gooseflow_flock::FlockJobState;
use gooseflow_flock::FlockSinkSummary;
use gooseflow_flock::HttpFlockClient;
use gooseflow_flock::IcebergLineageSummary;
use gooseflow_flock::InMemoryFlockExecutor;
use gooseflow_flock::QueryKind;
use gooseflow_flock::Result;
use gooseflow_flock::SnapshotSummaryEntry;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::UpstreamTransition;
use gooseflow_flock::WarehouseLayout;
use gooseflow_flock::advance_iceberg_watermark_metadata;
use gooseflow_flock::build_cascade_plan;
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::commit_iceberg_lineage_summary;
use gooseflow_flock::load_local_iceberg_metadata;
use gooseflow_flock::load_local_iceberg_metadata_versioned;
use gooseflow_flock::parse_models_sql;
use gooseflow_flock::sql_ast::classify_query_ast;
use gooseflow_flock::sql_ast::parse_select_query;

type Data = Vec<Vec<ScalarValue>>;
type Cat = BTreeMap<String, TableCatalogState>;
type Bag = BTreeMap<Vec<String>, i64>;
type Batch = (Schema, Vec<RowVector>);
type Triple = (i64, Option<i64>, Option<i64>);

/// Full embedded GooseDB executor supporting both read queries (`SqlOutput::Rows`)
/// AND real Apache Iceberg sink materialization (`CREATE OR REPLACE TABLE ... USING ICEBERG`).
struct EmbeddedFlockExecutor {
    ctx: Mutex<SessionContext>,
    warehouse_dir: PathBuf,
    next_job_id: AtomicU64,
    results: Mutex<BTreeMap<String, (Schema, Vec<RowVector>)>>,
    submitted: Mutex<Vec<FlockJobRequest>>,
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
            submitted: Mutex::new(Vec::new()),
        }
    }

    fn query_rows(&self, sql: &str) -> Data {
        let mut ctx = self.ctx.lock().unwrap();
        let SqlOutput::Rows { batches, .. } = ctx
            .execute_etl_sql(sql)
            .unwrap_or_else(|e| panic!("embedded GooseDB SQL failed `{sql}`: {e}"))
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
        self.submitted.lock().unwrap().push(req.clone());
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
            other => Err(
                FlockError::new(format!("unexpected SQL output from GooseDB: {other:?}")).into(),
            ),
        }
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

fn triple_rows(data: &[Triple]) -> Data {
    let val = |v: Option<i64>| {
        v.map(ScalarValue::Int64)
            .unwrap_or(ScalarValue::Null(DataType::Int64))
    };
    data.iter()
        .map(|&(i, k, v)| vec![ScalarValue::Int64(i), val(k), val(v)])
        .collect()
}

fn columns() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("uid", DataType::Int64, true),
        Field::new("amt", DataType::Int64, true),
    ])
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

fn read_live_snapshot_id(table_dir: &Path) -> i64 {
    let meta = load_local_iceberg_metadata(table_dir)
        .expect("read Iceberg metadata")
        .expect("expected Iceberg table metadata");
    catalog_state_from_iceberg_metadata(&meta)
        .current_snapshot_id
        .expect("expected committed Iceberg snapshot id")
}

fn save_iceberg(
    ctx: &mut SessionContext,
    dir: &Path,
    name: &str,
    schema: &Schema,
    rows: &Data,
    append: bool,
) -> i64 {
    let dest = dir.join(name);
    let bs = batches(schema, rows);
    if !dest.exists() {
        IcebergTableWriter::write_table(&dest, schema, &bs, None, 64, &[]).unwrap();
    } else {
        ctx.register_memory("test_stage", schema.clone(), bs);
        let op = if append { "INTO" } else { "OVERWRITE" };
        let sql = format!("INSERT {op} {name} SELECT * FROM test_stage");
        ctx.execute_etl_sql(&sql)
            .unwrap_or_else(|e| panic!("fixture {sql}: {e:?}"));
    }
    ctx.register_iceberg(name, &dest, None).unwrap();
    read_live_snapshot_id(&dest)
}

fn execute_rows(ctx: &mut SessionContext, sql: &str) -> std::result::Result<Batch, String> {
    match ctx.execute_etl_sql(sql) {
        Ok(SqlOutput::Rows {
            schema, batches, ..
        }) => Ok((schema, batches)),
        Ok(other) => Err(format!("{other:?}")),
        Err(e) => Err(format!("{e:?}")),
    }
}

fn raw(ctx: &mut SessionContext, sql: &str) -> Data {
    flatten_rows(&execute_rows(ctx, sql).unwrap().1)
}

fn source_state(id: i64) -> TableCatalogState {
    TableCatalogState {
        current_snapshot_id: Some(id),
        ..Default::default()
    }
}

fn target_state(id: i64, up: &[(&str, i64)]) -> TableCatalogState {
    TableCatalogState {
        upstream_watermarks: up.iter().map(|(n, i)| ((*n).to_owned(), *i)).collect(),
        last_refresh_ms: Some(10_000),
        ..source_state(id)
    }
}

fn apply_zset(old: &Data, output: Batch, mode: CascadeMode) -> std::result::Result<Data, String> {
    let (s, b) = output;
    let mut rows = flatten_rows(&b);
    if mode == CascadeMode::Full {
        return Ok(rows);
    }
    let cols: Vec<_> = s.fields().iter().map(|f| f.name.as_str()).collect();
    if cols.last() != Some(&"__gf_zset_weight")
        || cols.iter().filter(|n| **n == "__gf_zset_weight").count() != 1
    {
        return Err(format!("bad_delta_schema={cols:?}"));
    }
    let mut counts: BTreeMap<_, (Vec<ScalarValue>, i64)> = BTreeMap::new();
    for r in old {
        counts.entry(row_key(r)).or_insert((r.clone(), 0)).1 += 1;
    }
    for r in &mut rows {
        let Some(ScalarValue::Int64(w)) = r.pop() else {
            return Err(format!("invalid weight {r:?}"));
        };
        counts.entry(row_key(r)).or_insert((r.clone(), 0)).1 += w;
    }
    let mut out = vec![];
    for (_, (r, n)) in counts {
        if !(0..=10_000).contains(&n) {
            return Err(format!("invalid multiplicity {r:?}={n}"));
        }
        out.extend(std::iter::repeat_n(r, n as usize));
    }
    Ok(out)
}

fn fixture_phases() -> Vec<Vec<Triple>> {
    let mut a = vec![
        (1, Some(10), Some(5)),
        (1, Some(10), Some(5)),
        (2, None, Some(3)),
        (3, Some(20), None),
        (4, Some(11), Some(-3)),
    ];
    let mut out = vec![a.clone()];
    a.extend([(5, Some(10), Some(7)), (6, Some(22), Some(9))]);
    out.push(a.clone());
    a[0].2 = Some(15);
    a[3].2 = Some(2);
    a[4].1 = None;
    out.push(a.clone());
    a.remove(1);
    a.pop();
    out.push(a.clone());
    out.push(a.clone());
    out.push(vec![]);
    out.push(vec![(9, Some(7), Some(99))]);
    out
}

fn plan_query(q: &str, cat: &Cat) -> gooseflow_flock::CascadeWave {
    let sql = format!("CREATE DYNAMIC TABLE dt TARGET_LAG='1 second' AS {q};");
    let m = parse_models_sql(&sql).unwrap();
    build_cascade_plan(&["orders", "dim"], &m, cat)
        .unwrap()
        .waves
        .remove(0)
}

/// Differential oracle covering ALL 12 query shapes (including qualified wildcard,
/// multiplication, LEFT OUTER JOIN, multiline LIMIT, linear GROUP BY COUNT/SUM,
/// native IncrementalDelta append, and full-only operators) across ALL 7 transitions:
/// init, append, update, delete, equiv overwrite, empty, and refill.
#[test]
fn differential_oracle_all_operators_and_transitions() {
    let d = tempfile::tempdir().unwrap();
    let mut c = SessionContext::new();
    let mut oracle = SessionContext::new();
    let mut prev: Cat = Cat::new();
    let queries = [
        (
            "alias",
            "SELECT id AS oid, uid AS k, amt AS amount FROM orders WHERE amt > 0",
        ),
        ("star", "SELECT * FROM orders"),
        ("qstar", "SELECT o.* FROM orders o"),
        ("mul", "SELECT id, amt * 2 AS doubled FROM orders"),
        (
            "union",
            "SELECT id, amt FROM orders WHERE amt > 0 UNION ALL SELECT id, amt FROM orders WHERE uid = 10",
        ),
        (
            "inner",
            "SELECT o.id AS oid, o.amt, d.id AS did FROM orders o INNER JOIN dim d ON o.uid = d.uid",
        ),
        (
            "left",
            "SELECT o.id AS oid, o.amt, d.id AS did FROM orders o LEFT JOIN dim d ON o.uid = d.uid",
        ),
        (
            "outer",
            "SELECT o.id AS oid, o.amt, d.id AS did FROM orders o LEFT OUTER JOIN dim d ON o.uid = d.uid",
        ),
        (
            "group",
            "SELECT uid, COUNT(*) AS n, SUM(amt) AS total FROM orders GROUP BY uid",
        ),
        (
            "stats",
            "SELECT uid, COUNT(amt) AS n, SUM(amt) AS total, AVG(amt) AS av, MIN(amt) AS lo, MAX(amt) AS hi FROM orders GROUP BY uid",
        ),
        ("limit", "SELECT id FROM orders ORDER BY id DESC\nLIMIT 1"),
        ("top", "SELECT id FROM orders ORDER BY id DESC LIMIT 1"),
    ];
    let mut last: BTreeMap<&str, Data> = BTreeMap::new();

    for (i, rows) in fixture_phases().iter().enumerate() {
        let phase = [
            "init", "append", "update", "delete", "equiv", "empty", "refill",
        ][i];
        let mut dim = vec![
            (21, Some(10), Some(99)),
            (22, None, Some(8)),
            (23, Some(10), None),
        ];
        if i == 1 {
            dim.push((31, Some(22), Some(1)));
        }
        if i == 2 {
            dim.push((32, Some(20), Some(2)));
        }
        if i >= 3 {
            dim.remove(0);
        }
        let mut cur = Cat::new();
        for (name, data, cut) in [("orders", rows, 5), ("dim", &dim, 3)] {
            let all = triple_rows(data);
            let part = if i == 1 {
                triple_rows(&data[cut..])
            } else {
                all.clone()
            };
            let id = save_iceberg(&mut c, d.path(), name, &columns(), &part, i == 1);
            oracle.register_memory(name, columns(), batches(&columns(), &all));
            assert_eq!(
                bag(&raw(&mut c, &format!("SELECT * FROM {name}"))),
                bag(&all)
            );
            let mut meta = catalog_state_from_iceberg_metadata(
                &load_local_iceberg_metadata(&d.path().join(name))
                    .unwrap()
                    .unwrap(),
            );
            assert_eq!(meta.current_snapshot_id, Some(id));
            if i > 0 {
                meta.last_transition = UpstreamTransition::FullReplacement;
                meta.estimated_change_pct = 10;
                if let Some(last_snap) = meta.snapshot_history.last_mut() {
                    last_snap.transition = UpstreamTransition::FullReplacement;
                    last_snap.estimated_change_pct = 10;
                }
            }
            cur.insert(name.into(), meta);
        }
        if i > 0 {
            cur.insert(
                "dt".into(),
                target_state(
                    900 + i as i64,
                    &[
                        ("orders", prev["orders"].current_snapshot_id.unwrap()),
                        ("dim", prev["dim"].current_snapshot_id.unwrap()),
                    ],
                ),
            );
        }

        // Verify native IncrementalDelta append (P0-3: zero `iceberg_delta`, executes cleanly!).
        if i == 1 {
            let mut native = cur.clone();
            native.insert(
                "orders".into(),
                catalog_state_from_iceberg_metadata(
                    &load_local_iceberg_metadata(&d.path().join("orders"))
                        .unwrap()
                        .unwrap(),
                ),
            );
            let w = plan_query(queries[0].1, &native);
            assert_eq!(w.mode.mode, CascadeMode::IncrementalDelta);
            assert!(
                !w.sql.contains("iceberg_delta"),
                "must never emit non-existent iceberg_delta: {}",
                w.sql
            );
            let got = execute_rows(&mut c, &w.sql)
                .and_then(|o| apply_zset(&last[queries[0].0], o, w.mode.mode))
                .unwrap_or_else(|e| panic!("native append failed: {e}\nSQL:\n{}", w.sql));
            assert_eq!(bag(&got), bag(&raw(&mut oracle, queries[0].1)));
        }

        for (name, q) in queries {
            let expected = raw(&mut oracle, q);
            let w = plan_query(q, &cur);
            if i > 0 && matches!(name, "outer" | "limit" | "top" | "left" | "stats") {
                assert_eq!(
                    w.mode.mode,
                    CascadeMode::Full,
                    "query `{name}` must degrade to Full"
                );
            }
            if i > 0 && name == "group" {
                assert!(
                    matches!(
                        w.mode.mode,
                        CascadeMode::IncrementalDelta | CascadeMode::IncrementalSnapshotDiff
                    ),
                    "linear COUNT/SUM aggregate must execute incrementally"
                );
            }
            let got = execute_rows(&mut c, &w.sql)
                .and_then(|o| apply_zset(last.get(name).unwrap_or(&vec![]), o, w.mode.mode))
                .unwrap_or_else(|e| panic!("{name}.{phase} failed: {e}\nSQL:\n{}", w.sql));
            assert_eq!(
                bag(&got),
                bag(&expected),
                "multiset mismatch on {name}.{phase}\nSQL:\n{}",
                w.sql
            );
            last.insert(name, expected);
        }
        prev = cur;
    }
}

/// Real Iceberg publication E2E: `FlockController` publishes real Apache Iceberg
/// target tables on disk with atomic `gooseflow.*` snapshot summaries, downstream
/// DT-on-DT children read the real Iceberg parent, incremental Z-set merge
/// updates the physical Iceberg table accurately, and editing model SQL triggers
/// a clean FULL recompute via `query_hash`.
#[test]
fn real_iceberg_publication_cascade_incremental_merge_and_query_edit() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let exec = EmbeddedFlockExecutor::new(dir.path().to_path_buf());
    let layout = exec.warehouse_layout();

    let s1 = save_iceberg(
        &mut exec.ctx.lock().unwrap(),
        dir.path(),
        "orders",
        &columns(),
        &triple_rows(&[
            (1, Some(10), Some(5)),
            (2, Some(10), Some(7)),
            (3, Some(20), Some(-4)),
        ]),
        false,
    );

    let models = parse_models_sql(
        "CREATE DYNAMIC TABLE clean_orders TARGET_LAG = DOWNSTREAM AS \
           SELECT id, uid, amt FROM orders WHERE amt > 0; \
         CREATE DYNAMIC TABLE user_totals TARGET_LAG = '1 second' AS \
           SELECT uid, COUNT(*) AS n, SUM(amt) AS total FROM clean_orders GROUP BY uid;",
    )?;

    let controller = FlockController::new(CascadeOrchestrator {
        executor: exec,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_warehouse_layout(layout);

    let mut cat = Cat::from([(
        "orders".into(),
        catalog_state_from_iceberg_metadata(
            &load_local_iceberg_metadata(&dir.path().join("orders"))?.unwrap(),
        ),
    )]);
    assert_eq!(cat["orders"].current_snapshot_id, Some(s1));

    // Tick 1: initial FULL materialization writes REAL Iceberg tables on disk!
    let r1 = controller.run_tick(
        1,
        &["orders"],
        &models,
        &mut cat,
        10_000,
        &FlockControlOptions::default(),
    )?;
    assert_eq!(r1.executed.len(), 2);

    for dt in ["clean_orders", "user_totals"] {
        let dt_dir = dir.path().join(dt);
        assert!(
            dt_dir.join("metadata/version-hint.text").exists(),
            "physical Iceberg table `{dt}` must exist on disk"
        );
        let meta = load_local_iceberg_metadata(&dt_dir)?.expect("metadata present");
        let on_disk = catalog_state_from_iceberg_metadata(&meta);
        assert_eq!(on_disk.current_snapshot_id, cat[dt].current_snapshot_id);
        assert_eq!(on_disk.upstream_watermarks, cat[dt].upstream_watermarks);
        assert_eq!(on_disk.root_cut, cat[dt].root_cut);
        assert!(
            on_disk.query_hash.is_some(),
            "gooseflow.query_hash must be persisted in Iceberg snapshot summary"
        );
    }

    let got_r1 = controller
        .orchestrator
        .executor
        .query_rows("SELECT uid, n, total FROM user_totals ORDER BY uid");
    assert_eq!(
        got_r1,
        vec![vec![
            ScalarValue::Int64(10),
            ScalarValue::Int64(2),
            ScalarValue::Int64(12)
        ]]
    );

    // Tick 2: append new snapshot to `orders` and verify REAL incremental publish & merge!
    let s2 = save_iceberg(
        &mut controller.orchestrator.executor.ctx.lock().unwrap(),
        dir.path(),
        "orders",
        &columns(),
        &triple_rows(&[(4, Some(10), Some(8)), (5, Some(20), Some(100))]),
        true,
    );
    assert_ne!(s1, s2);
    cat.insert(
        "orders".into(),
        catalog_state_from_iceberg_metadata(
            &load_local_iceberg_metadata(&dir.path().join("orders"))?.unwrap(),
        ),
    );
    let r2 = controller.run_tick(
        2,
        &["orders"],
        &models,
        &mut cat,
        15_000,
        &FlockControlOptions::default(),
    )?;
    assert_eq!(r2.executed.len(), 2);
    assert_eq!(r2.executed[0].mode, CascadeMode::IncrementalDelta);
    assert_eq!(r2.executed[1].mode, CascadeMode::IncrementalDelta);

    let got_r2 = controller
        .orchestrator
        .executor
        .query_rows("SELECT uid, n, total FROM user_totals ORDER BY uid");
    let oracle_r2 = controller.orchestrator.executor.query_rows(
        "SELECT uid, COUNT(*) AS n, SUM(amt) AS total FROM orders WHERE amt > 0 GROUP BY uid ORDER BY uid",
    );
    assert_eq!(got_r2, oracle_r2);

    // Tick 3: edit model SQL (`WHERE amt > 10`) -> must detect query_hash change and run FULL!
    let edited_models = parse_models_sql(
        "CREATE DYNAMIC TABLE clean_orders TARGET_LAG = DOWNSTREAM AS \
           SELECT id, uid, amt FROM orders WHERE amt > 10; \
         CREATE DYNAMIC TABLE user_totals TARGET_LAG = '1 second' AS \
           SELECT uid, COUNT(*) AS n, SUM(amt) AS total FROM clean_orders GROUP BY uid;",
    )?;
    let r3 = controller.run_tick(
        3,
        &["orders"],
        &edited_models,
        &mut cat,
        20_000,
        &FlockControlOptions::default(),
    )?;
    assert_eq!(r3.executed.len(), 2);
    assert_eq!(r3.executed[0].mode, CascadeMode::Full);
    // Same-wave FULL parent must cleanly propagate to child (Full under AUTO, never broken delta!).
    assert_eq!(r3.executed[1].mode, CascadeMode::Full);
    let got_r3 = controller
        .orchestrator
        .executor
        .query_rows("SELECT uid, n, total FROM user_totals ORDER BY uid");
    assert_eq!(
        got_r3,
        vec![vec![
            ScalarValue::Int64(20),
            ScalarValue::Int64(1),
            ScalarValue::Int64(100)
        ]]
    );
    Ok(())
}

/// P0-5: Full compaction history walk on real Iceberg `OPTIMIZE TABLE`!
/// - Pure compaction advances watermark to compaction head with 0 compute jobs.
/// - Insert-then-OPTIMIZE detects the intervening append and executes refresh.
#[test]
fn true_compaction_history_walk_and_watermark_advance() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let exec = EmbeddedFlockExecutor::new(dir.path().to_path_buf());
    let layout = exec.warehouse_layout();

    let a = save_iceberg(
        &mut exec.ctx.lock().unwrap(),
        dir.path(),
        "orders",
        &columns(),
        &triple_rows(&[(1, Some(9), Some(10))]),
        false,
    );
    let b = save_iceberg(
        &mut exec.ctx.lock().unwrap(),
        dir.path(),
        "orders",
        &columns(),
        &triple_rows(&[(2, Some(1), Some(20))]),
        true,
    );
    let orders_dir = dir.path().join("orders");
    {
        let mut ctx = exec.ctx.lock().unwrap();
        ctx.execute_etl_sql("OPTIMIZE TABLE orders (DATA, FORCE)")
            .unwrap();
        ctx.register_iceberg("orders", &orders_dir, None).unwrap();
    }
    let metadata = load_local_iceberg_metadata(&orders_dir)?.unwrap();
    let head = catalog_state_from_iceberg_metadata(&metadata);
    assert_ne!(head.current_snapshot_id, Some(b));
    assert_eq!(head.last_transition, UpstreamTransition::CompactionOnly);
    assert_eq!(head.snapshot_history.len(), 3);

    let model = parse_models_sql(
        "CREATE DYNAMIC TABLE dt TARGET_LAG='1 second' REFRESH_MODE=FULL AS SELECT id FROM orders;",
    )?;
    let controller = FlockController::new(CascadeOrchestrator {
        executor: exec,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_warehouse_layout(layout);

    // First materialize `dt` at snapshot `b` so a real local Iceberg table exists on disk.
    let mut cat_init = Cat::from([("orders".into(), source_state(b))]);
    let r_init = controller.run_tick(
        1,
        &["orders"],
        &model,
        &mut cat_init,
        10_000,
        &FlockControlOptions::default(),
    )?;
    assert_eq!(r_init.executed.len(), 1);
    let dt_snap = cat_init["dt"].current_snapshot_id.unwrap();

    // Case 1: Pure compaction (`prev == b`, only replace snapshot in `(b, head]`)
    let mut cat_pure = Cat::from([
        ("orders".into(), head.clone()),
        ("dt".into(), cat_init["dt"].clone()),
    ]);
    let r1 = controller.run_tick(
        2,
        &["orders"],
        &model,
        &mut cat_pure,
        14_000,
        &FlockControlOptions::default(),
    )?;
    assert!(
        r1.executed.is_empty(),
        "pure compaction must execute zero compute jobs"
    );
    assert_eq!(r1.plan.up_to_date, vec!["dt"]);
    assert_eq!(
        cat_pure["dt"].upstream_watermarks.get("orders").copied(),
        head.current_snapshot_id,
        "pure compaction must advance watermark to compaction head"
    );
    // Verify the on-disk Iceberg metadata of `dt` also persisted the advanced watermark!
    let dt_meta_after = catalog_state_from_iceberg_metadata(
        &load_local_iceberg_metadata(&dir.path().join("dt"))?.unwrap(),
    );
    assert_eq!(dt_meta_after.current_snapshot_id, Some(dt_snap));
    assert_eq!(
        dt_meta_after.upstream_watermarks.get("orders").copied(),
        head.current_snapshot_id
    );

    // Case 2: Unconsumed append hidden before OPTIMIZE (`prev == a`, interval `(a, head]` contains
    // `b`!)
    let mut cat_missed = Cat::from([
        ("orders".into(), head.clone()),
        ("dt".into(), target_state(dt_snap, &[("orders", a)])),
    ]);
    let r2 = controller.run_tick(
        1,
        &["orders"],
        &model,
        &mut cat_missed,
        14_000,
        &FlockControlOptions::default(),
    )?;
    assert_eq!(
        r2.executed.len(),
        1,
        "intervening append before OPTIMIZE must NOT be skipped"
    );
    assert_eq!(
        cat_missed["dt"].upstream_watermarks.get("orders").copied(),
        head.current_snapshot_id
    );
    let actual = controller
        .orchestrator
        .executor
        .query_rows("SELECT id FROM dt ORDER BY id");
    let expected = controller
        .orchestrator
        .executor
        .query_rows("SELECT id FROM orders ORDER BY id");
    assert_eq!(bag(&actual), bag(&expected));
    Ok(())
}

/// Four-table diamond DAG: full, per-wave replan, AND combined joint incremental
/// execution all achieve 100% multiset parity across all 7 transitions!
#[test]
fn diamond_dag_joint_incremental_parity_all_transitions() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let exec = EmbeddedFlockExecutor::new(dir.path().to_path_buf());
    let layout = exec.warehouse_layout();
    let mut oracle = SessionContext::new();

    let a_sql = "SELECT * FROM orders WHERE amt > 0";
    let b_sql = "SELECT id, uid, amt FROM orders WHERE uid IS NOT NULL";
    let combined_sql = format!("{a_sql} UNION ALL {b_sql}");
    let leaf_sql = "SELECT id AS ident, amt AS dollars FROM orders WHERE amt > 0 UNION ALL SELECT id AS ident, amt AS dollars FROM orders WHERE uid IS NOT NULL";
    let models = parse_models_sql(&format!(
        "CREATE DYNAMIC TABLE branch_a TARGET_LAG=DOWNSTREAM WITH (priority='P2') AS {a_sql};
         CREATE DYNAMIC TABLE branch_b TARGET_LAG='90 seconds' AS {b_sql};
         CREATE DYNAMIC TABLE combined TARGET_LAG=DOWNSTREAM AS SELECT * FROM branch_a UNION ALL SELECT id, uid, amt FROM branch_b;
         CREATE DYNAMIC TABLE final_dt TARGET_LAG='3 seconds' WITH (priority='P0') AS SELECT id AS ident, amt AS dollars FROM combined;"
    ))?;

    let controller = FlockController::new(CascadeOrchestrator {
        executor: exec,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_warehouse_layout(layout);

    let mut state = Cat::new();
    for (i, rs) in fixture_phases().iter().enumerate() {
        let rows = triple_rows(rs);
        let write_rows = if i == 1 {
            triple_rows(&rs[5..])
        } else {
            rows.clone()
        };
        let sid = save_iceberg(
            &mut controller.orchestrator.executor.ctx.lock().unwrap(),
            dir.path(),
            "orders",
            &columns(),
            &write_rows,
            i == 1,
        );
        let mut ord_meta = catalog_state_from_iceberg_metadata(
            &load_local_iceberg_metadata(&dir.path().join("orders"))?.unwrap(),
        );
        if i > 0 {
            ord_meta.estimated_change_pct = 10;
            if let Some(last_snap) = ord_meta.snapshot_history.last_mut() {
                last_snap.estimated_change_pct = 10;
            }
        }
        state.insert("orders".into(), ord_meta);
        oracle.register_memory("orders", columns(), batches(&columns(), &rows));

        let report = controller.run_tick(
            (i + 1) as u64,
            &["orders"],
            &models,
            &mut state,
            10_000 + (i as i64) * 5_000,
            &FlockControlOptions::default(),
        )?;
        assert_eq!(report.executed.len(), 4, "step {i} must execute all 4 DTs");
        if i > 0 {
            assert!(
                report.executed.iter().all(|w| matches!(
                    w.mode,
                    CascadeMode::IncrementalDelta | CascadeMode::IncrementalSnapshotDiff
                )),
                "step {i} must execute incrementally across the entire diamond: {:?}",
                report
                    .executed
                    .iter()
                    .map(|w| (&w.table, w.mode))
                    .collect::<Vec<_>>()
            );
        }
        for (name, sql) in [
            ("branch_a", a_sql),
            ("branch_b", b_sql),
            ("combined", combined_sql.as_str()),
            ("final_dt", leaf_sql),
        ] {
            let got = controller
                .orchestrator
                .executor
                .query_rows(&format!("SELECT * FROM {name}"));
            let full = raw(&mut oracle, sql);
            assert_eq!(bag(&got), bag(&full), "diamond mismatch on {name} step {i}");
            assert_eq!(state[name].root_cut["orders"], sid);
        }
    }
    Ok(())
}

/// P1-7 & HTTP framing:
/// - Mismatched `job_id` in poll response MUST fail closed and block quality gate publication.
/// - Truncated HTTP `Content-Length` body MUST be rejected.
#[test]
fn http_protocol_rejects_mismatched_job_id_and_truncated_body() {
    // 1. Mismatched job_id on audit poll -> fail closed, commit callback never runs!
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        // Request 1: candidate job succeeds
        let (mut s1, _) = listener.accept().unwrap();
        let _ = read_http_req(&mut s1);
        write_http_resp(
            &mut s1,
            200,
            r#"{"job_id":"cand_1","state":"SUCCEEDED","total_rows":5,"wall_ms":1.0}"#,
        );
        // Request 2: audit job returns 202 RUNNING with id "audit_1"
        let (mut s2, _) = listener.accept().unwrap();
        let _ = read_http_req(&mut s2);
        write_http_resp(&mut s2, 202, r#"{"job_id":"audit_1","state":"RUNNING"}"#);
        // Request 3: poll for "audit_1" maliciously returns "other_job" with 0 violations!
        let (mut s3, _) = listener.accept().unwrap();
        let _ = read_http_req(&mut s3);
        write_http_resp(
            &mut s3,
            200,
            r#"{"job_id":"other_job","state":"SUCCEEDED","total_rows":0,"wall_ms":1.0}"#,
        );
    });

    let client = HttpFlockClient::new(FlockClientConfig::new(format!("http://{addr}"))).unwrap();
    let orch = CascadeOrchestrator {
        executor: client,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    };
    let models = parse_models_sql(
        "CREATE DYNAMIC TABLE dt TARGET_LAG='1 second' CHECK (pos: amt > 0) AS SELECT id, amt FROM orders;",
    )
    .unwrap();
    let cat = Cat::from([("orders".into(), source_state(10))]);
    let plan = build_cascade_plan(&["orders"], &models, &cat).unwrap();
    let executed = orch
        .execute_plan(&plan, |_, _, _| {
            panic!("mismatched audit job_id MUST block publication!")
        })
        .unwrap();
    server.join().unwrap();
    assert_eq!(executed[0].blocker.as_deref(), Some("quality_blocked"));
    assert!(executed[0].committed_snapshot_id.is_none());
    assert!(executed[0].quality_gate[0].violations.is_none());
    assert!(
        executed[0].quality_gate[0]
            .reason
            .as_deref()
            .unwrap_or("")
            .contains("mismatch")
    );

    // 2. Truncated HTTP response (Content-Length 99 bytes larger than actual body) -> Err!
    let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let server2 = thread::spawn(move || {
        let (mut s, _) = listener2.accept().unwrap();
        let _ = read_http_req(&mut s);
        let body = r#"{"job_id":"1","state":"SUCCEEDED","total_rows":1}"#;
        let declared = body.len() + 99;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {declared}\r\n\r\n{body}"
        );
        s.write_all(resp.as_bytes()).unwrap();
        s.flush().unwrap();
        let _ = s.shutdown(Shutdown::Write);
    });
    let client2 = HttpFlockClient::new(FlockClientConfig::new(format!("http://{addr2}"))).unwrap();
    let err = client2
        .submit(&FlockJobRequest {
            sql: "SELECT 1".into(),
            ..Default::default()
        })
        .unwrap_err();
    server2.join().unwrap();
    assert!(
        err.to_string().contains("truncated"),
        "expected truncated HTTP error, got: {err}"
    );
}

/// P1-5, strict INCREMENTAL rejection, and monotonic `last_refresh_ms` on clock rollback.
#[test]
fn same_wave_full_parent_strict_incremental_and_monotonic_clock() -> Result<()> {
    // 1. Strict INCREMENTAL rejects full-only queries
    let strict_distinct = parse_models_sql(
        "CREATE DYNAMIC TABLE dt REFRESH_MODE=INCREMENTAL TARGET_LAG='1 second' AS SELECT DISTINCT id FROM orders;",
    )?;
    let cat = Cat::from([("orders".into(), source_state(1))]);
    assert!(build_cascade_plan(&["orders"], &strict_distinct, &cat).is_err());

    // 2. Same-wave FULL parent propagates FullReplacement (never broken `iceberg_delta`)
    let parent_child = parse_models_sql(
        "CREATE DYNAMIC TABLE p TARGET_LAG=DOWNSTREAM REFRESH_MODE=FULL AS SELECT id FROM orders;
         CREATE DYNAMIC TABLE c TARGET_LAG='1 second' AS SELECT id FROM p;",
    )?;
    let mut pc_cat = Cat::from([
        ("orders".into(), source_state(2)),
        ("p".into(), target_state(10, &[("orders", 1)])),
        ("c".into(), target_state(20, &[("p", 10)])),
    ]);
    let plan = build_cascade_plan(&["orders"], &parent_child, &pc_cat)?;
    assert_eq!(plan.waves[0].mode.mode, CascadeMode::Full);
    assert_eq!(plan.waves[1].mode.mode, CascadeMode::Full);
    assert!(!plan.waves[1].sql.contains("iceberg_delta"));

    // 3. Monotonic last_refresh_ms when system clock rolls back under forced refresh
    pc_cat.get_mut("p").unwrap().last_refresh_ms = Some(14_000);
    pc_cat.get_mut("c").unwrap().last_refresh_ms = Some(14_000);
    let ctrl = FlockController::new(CascadeOrchestrator {
        executor: gooseflow_flock::InMemoryFlockExecutor::default(),
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    });
    ctrl.run_tick(
        1,
        &["orders"],
        &parent_child,
        &mut pc_cat,
        7_000, // rolled-back clock!
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(pc_cat["p"].last_refresh_ms, Some(14_000));
    assert_eq!(pc_cat["c"].last_refresh_ms, Some(14_000));
    Ok(())
}

/// Regression suite covering P1 findings:
/// - Case-insensitive base-table collision rejection
/// - Expression subqueries (`IN (SELECT ...)`, `EXISTS`) tracked & snapshot-pinned
/// - Empty `snapshot_history` refuses metadata-only `CompactionOnly` skip
/// - `UNION ALL` wildcard-followed-by-expression degrades to `FULL` (exact parity)
/// - User `_weight` column preserved intact; reserved `__gf_zset_weight` degrades to `FULL`
/// - Model edit `A -> B -> A` gets distinct idempotency keys & publishes fresh snapshot
/// - Unchecked refresh runs in ONE direct server-side CTAS job (no `gf_candidate` cap)
/// - Volatile functions (`CURRENT_TIMESTAMP`, `RANDOM()`) degrade to `FULL`
#[test]
fn codex_p1_regressions_collision_subqueries_weight_union_volatile_and_aba_edit() -> Result<()> {
    // 1. Case-insensitive base-table collision rejected!
    let collide = parse_models_sql(
        "CREATE DYNAMIC TABLE ORDERS TARGET_LAG='1 second' AS SELECT id FROM orders;",
    )?;
    let err = build_cascade_plan(&["orders"], &collide, &Cat::new()).unwrap_err();
    assert!(
        err.to_string().contains("collides with base table"),
        "unexpected error: {err}"
    );

    // 2. Expression subqueries (`IN (SELECT ...)`, `EXISTS`, scalar) tracked AND pinned!
    let subq_models = parse_models_sql(
        "CREATE DYNAMIC TABLE dt TARGET_LAG='1 second' AS \
         SELECT id, amt FROM orders WHERE uid IN (SELECT uid FROM dim);",
    )?;
    let subq_cat = Cat::from([
        ("orders".into(), source_state(10)),
        ("dim".into(), source_state(20)),
    ]);
    let subq_plan = build_cascade_plan(&["orders", "dim"], &subq_models, &subq_cat)?;
    assert_eq!(subq_plan.waves[0].pinned_sources.len(), 2);
    assert!(
        subq_plan.waves[0].sql.contains("orders VERSION AS OF 10"),
        "{}",
        subq_plan.waves[0].sql
    );
    assert!(
        subq_plan.waves[0].sql.contains("dim VERSION AS OF 20"),
        "{}",
        subq_plan.waves[0].sql
    );

    // 3. Empty `snapshot_history` MUST NOT authorize metadata-only `CompactionOnly` skip!
    let comp_models = parse_models_sql(
        "CREATE DYNAMIC TABLE dt TARGET_LAG='1 second' AS SELECT id FROM orders;",
    )?;
    let comp_cat = Cat::from([
        (
            "orders".into(),
            TableCatalogState {
                current_snapshot_id: Some(11),
                last_transition: UpstreamTransition::CompactionOnly,
                snapshot_history: Vec::new(),
                ..Default::default()
            },
        ),
        ("dt".into(), target_state(5, &[("orders", 10)])),
    ]);
    let comp_plan = build_cascade_plan(&["orders"], &comp_models, &comp_cat)?;
    assert_ne!(
        comp_plan.waves[0].mode.mode,
        CascadeMode::NoOp,
        "empty snapshot_history must never skip as CompactionOnly"
    );

    // 4. Volatile functions degrade to FULL!
    for volatile_sql in [
        "SELECT id, CURRENT_TIMESTAMP AS ts FROM orders",
        "SELECT id, NOW() AS ts FROM orders",
        "SELECT id, RANDOM() AS r FROM orders",
        "SELECT id, UUID() AS u FROM orders",
    ] {
        let q = parse_select_query(volatile_sql)?;
        assert_eq!(
            classify_query_ast(&q).kind,
            QueryKind::FullOnly,
            "expected FullOnly for volatile query `{volatile_sql}`"
        );
    }

    // 5. Real embedded Iceberg execution:
    //    - User `_weight` column preserved across incremental append!
    //    - Unchecked wave executes in ONE direct CTAS job (empty `inputs`)!
    //    - `UNION ALL` with `SELECT *, 10 AS k` degrades to FULL with exact parity!
    //    - Model edit `A -> B -> A` submits a fresh CTAS with distinct idempotency key!
    let dir = tempfile::tempdir().unwrap();
    let exec = EmbeddedFlockExecutor::new(dir.path().to_path_buf());
    let layout = exec.warehouse_layout();
    let controller = FlockController::new(CascadeOrchestrator {
        executor: exec,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_warehouse_layout(layout);

    let s1 = save_iceberg(
        &mut controller.orchestrator.executor.ctx.lock().unwrap(),
        dir.path(),
        "orders",
        &columns(),
        &triple_rows(&[(1, Some(10), Some(42)), (2, Some(20), Some(99))]),
        false,
    );

    let m_weight = parse_models_sql(
        "CREATE DYNAMIC TABLE dt_w TARGET_LAG='1 second' AS SELECT id, amt AS _weight FROM orders;",
    )?;
    let mut state = Cat::from([("orders".into(), source_state(s1))]);
    let r1 = controller.run_tick(
        1,
        &["orders"],
        &m_weight,
        &mut state,
        10_000,
        &FlockControlOptions::default(),
    )?;
    assert_eq!(r1.executed.len(), 1);
    {
        let submitted = controller.orchestrator.executor.submitted.lock().unwrap();
        assert_eq!(
            submitted.len(),
            1,
            "unchecked wave must submit ONE direct CTAS job"
        );
        assert!(submitted[0].inputs.is_empty());
        assert!(submitted[0].sql.starts_with("CREATE OR REPLACE TABLE dt_w"));
    }

    let s2 = save_iceberg(
        &mut controller.orchestrator.executor.ctx.lock().unwrap(),
        dir.path(),
        "orders",
        &columns(),
        &triple_rows(&[(3, Some(30), Some(77))]),
        true,
    );
    state.insert(
        "orders".into(),
        catalog_state_from_iceberg_metadata(
            &load_local_iceberg_metadata(&dir.path().join("orders"))?.unwrap(),
        ),
    );
    let r2 = controller.run_tick(
        2,
        &["orders"],
        &m_weight,
        &mut state,
        20_000,
        &FlockControlOptions::default(),
    )?;
    assert_eq!(r2.executed[0].mode, CascadeMode::IncrementalDelta);
    {
        let submitted = controller.orchestrator.executor.submitted.lock().unwrap();
        assert_eq!(
            submitted.len(),
            2,
            "unchecked incremental wave must also run as ONE direct CTAS job"
        );
        assert!(submitted[1].inputs.is_empty());
    }
    let got_w = controller
        .orchestrator
        .executor
        .query_rows("SELECT id, _weight FROM dt_w ORDER BY id");
    let exp_w = controller
        .orchestrator
        .executor
        .query_rows("SELECT id, amt AS _weight FROM orders ORDER BY id");
    assert_eq!(bag(&got_w), bag(&exp_w), "user `_weight` column corrupted!");

    // Reserved internal weight column degrades to FULL cleanly
    let q_res = parse_select_query("SELECT id, amt AS __gf_zset_weight FROM orders")?;
    assert_eq!(classify_query_ast(&q_res).kind, QueryKind::FullOnly);

    // `UNION ALL` with `SELECT *, 10 AS k` degrades to FULL and matches exact parity
    let m_union = parse_models_sql(
        "CREATE DYNAMIC TABLE dt_u TARGET_LAG='1 second' AS \
         SELECT *, 10 AS k FROM orders UNION ALL SELECT id, uid, amt, 20 AS k FROM orders;",
    )?;
    assert_eq!(m_union[0].capability.kind, QueryKind::FullOnly);
    let mut u_state = Cat::from([("orders".into(), source_state(s2))]);
    let ru = controller.run_tick(
        1,
        &["orders"],
        &m_union,
        &mut u_state,
        30_000,
        &FlockControlOptions::default(),
    )?;
    assert_eq!(ru.executed[0].mode, CascadeMode::Full);
    let got_u = controller
        .orchestrator
        .executor
        .query_rows("SELECT * FROM dt_u");
    let exp_u = controller.orchestrator.executor.query_rows(
        "SELECT *, 10 AS k FROM orders UNION ALL SELECT id, uid, amt, 20 AS k FROM orders",
    );
    assert_eq!(bag(&got_u), bag(&exp_u));

    // Model edit A -> B -> A must produce distinct idempotency keys and fresh publish
    let m_a = parse_models_sql(
        "CREATE DYNAMIC TABLE dt_aba TARGET_LAG='1 second' AS SELECT id FROM orders WHERE amt > 50;",
    )?;
    let m_b = parse_models_sql(
        "CREATE DYNAMIC TABLE dt_aba TARGET_LAG='1 second' AS SELECT id FROM orders WHERE amt <= 50;",
    )?;
    let mut aba_state = Cat::from([("orders".into(), source_state(s2))]);
    let ra1 = controller.run_tick(
        1,
        &["orders"],
        &m_a,
        &mut aba_state,
        10_000,
        &FlockControlOptions::default(),
    )?;
    let rb = controller.run_tick(
        2,
        &["orders"],
        &m_b,
        &mut aba_state,
        20_000,
        &FlockControlOptions::default(),
    )?;
    let ra2 = controller.run_tick(
        3,
        &["orders"],
        &m_a,
        &mut aba_state,
        30_000,
        &FlockControlOptions::default(),
    )?;
    assert_ne!(
        ra1.executed[0].committed_snapshot_id,
        ra2.executed[0].committed_snapshot_id
    );
    assert_ne!(
        rb.executed[0].committed_snapshot_id,
        ra2.executed[0].committed_snapshot_id
    );
    let key_a1 = ra1.executed[0]
        .lineage
        .as_ref()
        .unwrap()
        .properties
        .get("gooseflow.idempotency_key")
        .unwrap();
    let key_a2 = ra2.executed[0]
        .lineage
        .as_ref()
        .unwrap()
        .properties
        .get("gooseflow.idempotency_key")
        .unwrap();
    assert_ne!(
        key_a1, key_a2,
        "A -> B -> A must not collide idempotency keys"
    );
    let got_aba = controller
        .orchestrator
        .executor
        .query_rows("SELECT id FROM dt_aba ORDER BY id");
    let exp_aba = controller
        .orchestrator
        .executor
        .query_rows("SELECT id FROM orders WHERE amt > 50 ORDER BY id");
    assert_eq!(bag(&got_aba), bag(&exp_aba));
    Ok(())
}

/// Regression suite covering P1 fail-closed publication, CAS, external target
/// `OPTIMIZE` / `INSERT OVERWRITE`, and bit-exact floating-point signed-zero parity.
#[test]
fn codex_p1_fail_closed_remote_sink_receipt_cas_target_optimize_and_signed_zero() -> Result<()> {
    // 1. Remote sink (`s3://...`), missing `snapshot_id`, and unchanged `snapshot_id` all fail
    //    closed!
    struct CustomSinkExec {
        sink: Option<FlockSinkSummary>,
    }
    impl FlockExecutor for CustomSinkExec {
        fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
            Ok(FlockJobRecord {
                job_id: "job-1".into(),
                state: FlockJobState::Succeeded,
                tenant_id: req.tenant_id.clone().unwrap_or_default(),
                sql: req.sql.clone(),
                idempotency_key: req.idempotency_key.clone(),
                total_rows: 1,
                bytes_scanned: 0,
                pruned_files: 0,
                needed_workers: 1,
                wall_ms: 1.0,
                columns: Vec::new(),
                sink_summary: self.sink.clone(),
                result_uri: None,
                error: None,
                error_code: None,
            })
        }
        fn poll(&self, _id: &str, _w: u64, _t: Option<&str>) -> Result<FlockJobRecord> {
            unreachable!()
        }
        fn cancel(&self, _id: &str, _t: Option<&str>) -> Result<FlockJobRecord> {
            unreachable!()
        }
    }

    let model = parse_models_sql(
        "CREATE DYNAMIC TABLE dt TARGET_LAG='1 second' AS SELECT id FROM orders;",
    )?;

    // 1a. Remote `s3://` sink fails closed (never silently skips lineage!)
    let remote_ctrl = FlockController::new(CascadeOrchestrator {
        executor: CustomSinkExec {
            sink: Some(FlockSinkSummary {
                target_path: Some("s3://bucket/warehouse/dt".into()),
                snapshot_id: Some(9001),
                rows_written: 1,
                files_written: 1,
                bytes_written: 100,
                format_version: Some(3),
            }),
        },
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    });
    let mut cat_remote = Cat::from([("orders".into(), source_state(1))]);
    let err_remote = remote_ctrl
        .run_tick(
            1,
            &["orders"],
            &model,
            &mut cat_remote,
            10_000,
            &FlockControlOptions::default(),
        )
        .unwrap_err();
    assert!(
        err_remote.to_string().contains("remote sink"),
        "expected fail-closed remote sink error, got: {err_remote}"
    );
    assert!(cat_remote["dt"].current_snapshot_id.is_none());

    // 1b. Missing `sink_summary.snapshot_id` fails closed!
    let missing_ctrl = FlockController::new(CascadeOrchestrator {
        executor: CustomSinkExec { sink: None },
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    });
    let mut cat_missing = Cat::from([("orders".into(), source_state(1))]);
    let err_missing = missing_ctrl
        .run_tick(
            1,
            &["orders"],
            &model,
            &mut cat_missing,
            10_000,
            &FlockControlOptions::default(),
        )
        .unwrap_err();
    assert!(
        err_missing.to_string().contains("snapshot_id"),
        "expected missing snapshot receipt error, got: {err_missing}"
    );

    // 1c. Unchanged `sink_summary.snapshot_id == target_prev_snapshot_id` fails closed!
    let unchanged_ctrl = FlockController::new(CascadeOrchestrator {
        executor: CustomSinkExec {
            sink: Some(FlockSinkSummary {
                target_path: None,
                snapshot_id: Some(77),
                rows_written: 1,
                files_written: 1,
                bytes_written: 100,
                format_version: Some(3),
            }),
        },
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    });
    let mut cat_unchanged = Cat::from([
        ("orders".into(), source_state(2)),
        (
            "dt".into(),
            TableCatalogState {
                current_snapshot_id: Some(77),
                upstream_watermarks: BTreeMap::from([("orders".into(), 1)]),
                force_full_recompute: true,
                ..Default::default()
            },
        ),
    ]);
    let err_unchanged = unchanged_ctrl
        .run_tick(
            1,
            &["orders"],
            &model,
            &mut cat_unchanged,
            10_000,
            &FlockControlOptions::default(),
        )
        .unwrap_err();
    assert!(
        err_unchanged.to_string().contains("unchanged snapshot ID"),
        "expected unchanged snapshot error, got: {err_unchanged}"
    );

    // 2. Non-overwriting CAS for local metadata & NOOP expected-head check!
    let dir = tempfile::tempdir().unwrap();
    let exec = EmbeddedFlockExecutor::new(dir.path().to_path_buf());
    let layout = exec.warehouse_layout();
    let controller = FlockController::new(CascadeOrchestrator {
        executor: exec,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_warehouse_layout(layout);

    let s1 = save_iceberg(
        &mut controller.orchestrator.executor.ctx.lock().unwrap(),
        dir.path(),
        "orders",
        &columns(),
        &triple_rows(&[(1, Some(10), Some(5)), (2, Some(20), Some(10))]),
        false,
    );
    let mut state = Cat::from([("orders".into(), source_state(s1))]);
    controller.run_tick(
        1,
        &["orders"],
        &model,
        &mut state,
        10_000,
        &FlockControlOptions::default(),
    )?;
    let dt_dir = dir.path().join("dt");
    let (cur_ver, _) = load_local_iceberg_metadata_versioned(&dt_dir)?.unwrap();
    let dt_snap = state["dt"].current_snapshot_id.unwrap();

    // Wrong expected snapshot on NOOP watermark advance MUST fail closed!
    assert!(
        advance_iceberg_watermark_metadata(
            &dt_dir,
            dt_snap + 999,
            &BTreeMap::from([("orders".into(), s1)]),
            &BTreeMap::from([("orders".into(), s1)]),
            &model[0].query_hash(),
        )
        .is_err()
    );

    // Pre-create conflicting `v<cur_ver+1>.metadata.json` -> hard_link CAS MUST NOT overwrite it!
    let conflict_path = dt_dir
        .join("metadata")
        .join(format!("v{}.metadata.json", cur_ver + 1));
    std::fs::write(&conflict_path, b"SENTINEL_CONCURRENT_WRITER").unwrap();
    let dummy_lineage = IcebergLineageSummary::build(
        &BTreeMap::from([("orders".into(), s1)]),
        &BTreeMap::from([("orders".into(), s1)]),
        CascadeMode::Full,
        "j1",
        "k1",
        &model[0].query_hash(),
    );
    assert!(commit_iceberg_lineage_summary(&dt_dir, dt_snap, &dummy_lineage).is_err());
    assert_eq!(
        std::fs::read(&conflict_path).unwrap(),
        b"SENTINEL_CONCURRENT_WRITER",
        "CAS failure must never overwrite existing metadata version file"
    );
    std::fs::remove_file(&conflict_path).unwrap();

    // 3. External `OPTIMIZE TABLE dt (DATA, FORCE)` recovers lineage & refreshes accurately!
    {
        let mut ctx = controller.orchestrator.executor.ctx.lock().unwrap();
        ctx.execute_etl_sql("OPTIMIZE TABLE dt (DATA, FORCE)")
            .unwrap();
        ctx.register_iceberg("dt", &dt_dir, None).unwrap();
    }
    let dt_after_opt =
        catalog_state_from_iceberg_metadata(&load_local_iceberg_metadata(&dt_dir)?.unwrap());
    assert_eq!(
        dt_after_opt.upstream_watermarks.get("orders"),
        Some(&s1),
        "compacted target must recover upstream watermark from pre-compaction ancestor"
    );
    assert_eq!(dt_after_opt.query_hash, Some(model[0].query_hash()));

    let _s2 = save_iceberg(
        &mut controller.orchestrator.executor.ctx.lock().unwrap(),
        dir.path(),
        "orders",
        &columns(),
        &triple_rows(&[(3, Some(30), Some(15))]),
        true,
    );
    let mut state_after_opt = Cat::from([
        (
            "orders".into(),
            catalog_state_from_iceberg_metadata(
                &load_local_iceberg_metadata(&dir.path().join("orders"))?.unwrap(),
            ),
        ),
        ("dt".into(), dt_after_opt),
    ]);
    let r_opt = controller.run_tick(
        2,
        &["orders"],
        &model,
        &mut state_after_opt,
        gooseflow_flock::current_utc_ms() + 10_000,
        &FlockControlOptions::default(),
    )?;
    assert_eq!(r_opt.executed[0].mode, CascadeMode::IncrementalDelta);
    let got_opt = controller
        .orchestrator
        .executor
        .query_rows("SELECT id FROM dt ORDER BY id");
    let exp_opt = controller
        .orchestrator
        .executor
        .query_rows("SELECT id FROM orders ORDER BY id");
    assert_eq!(
        bag(&got_opt),
        bag(&exp_opt),
        "OPTIMIZE TABLE dt must not duplicate rows on subsequent incremental refresh"
    );

    // 4. External `INSERT OVERWRITE dt` invalidates lineage -> forces FULL rebuild!
    {
        let mut ctx = controller.orchestrator.executor.ctx.lock().unwrap();
        ctx.execute_etl_sql("INSERT OVERWRITE dt SELECT CAST(999 AS BIGINT) AS id")
            .unwrap();
        ctx.register_iceberg("dt", &dt_dir, None).unwrap();
    }
    let dt_tampered =
        catalog_state_from_iceberg_metadata(&load_local_iceberg_metadata(&dt_dir)?.unwrap());
    assert!(
        dt_tampered.query_hash.is_none() && dt_tampered.upstream_watermarks.is_empty(),
        "external logical overwrite must invalidate GooseFlow lineage"
    );
    let mut state_tampered = Cat::from([
        (
            "orders".into(),
            catalog_state_from_iceberg_metadata(
                &load_local_iceberg_metadata(&dir.path().join("orders"))?.unwrap(),
            ),
        ),
        ("dt".into(), dt_tampered),
    ]);
    let r_rebuild = controller.run_tick(
        3,
        &["orders"],
        &model,
        &mut state_tampered,
        gooseflow_flock::current_utc_ms() + 20_000,
        &FlockControlOptions::default(),
    )?;
    assert_eq!(
        r_rebuild.executed[0].mode,
        CascadeMode::Full,
        "external overwrite must force FULL rebuild"
    );
    let got_rebuild = controller
        .orchestrator
        .executor
        .query_rows("SELECT id FROM dt ORDER BY id");
    assert_eq!(bag(&got_rebuild), bag(&exp_opt));

    // 5. Floating-point signed-zero (`+0.0` vs `-0.0`) degrades to FULL & preserves exact bits!
    let flt_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("x", DataType::Float64, true),
    ]);
    let f1 = save_iceberg(
        &mut controller.orchestrator.executor.ctx.lock().unwrap(),
        dir.path(),
        "floats",
        &flt_schema,
        &vec![vec![ScalarValue::Int64(1), ScalarValue::Float64(0.0)]],
        false,
    );
    let f_model = parse_models_sql(
        "CREATE DYNAMIC TABLE dt_f TARGET_LAG='1 second' AS SELECT id, x FROM floats;",
    )?;
    let mut f_state = Cat::from([(
        "floats".into(),
        catalog_state_from_iceberg_metadata(
            &load_local_iceberg_metadata(&dir.path().join("floats"))?.unwrap(),
        ),
    )]);
    assert!(f_state["floats"].has_float_columns);
    assert_eq!(f_state["floats"].current_snapshot_id, Some(f1));
    controller.run_tick(
        1,
        &["floats"],
        &f_model,
        &mut f_state,
        10_000,
        &FlockControlOptions::default(),
    )?;
    let _f2 = save_iceberg(
        &mut controller.orchestrator.executor.ctx.lock().unwrap(),
        dir.path(),
        "floats",
        &flt_schema,
        &vec![vec![ScalarValue::Int64(1), ScalarValue::Float64(-0.0)]],
        false,
    );
    let mut f2_meta = catalog_state_from_iceberg_metadata(
        &load_local_iceberg_metadata(&dir.path().join("floats"))?.unwrap(),
    );
    f2_meta.estimated_change_pct = 10;
    if let Some(last) = f2_meta.snapshot_history.last_mut() {
        last.estimated_change_pct = 10;
    }
    f_state.insert("floats".into(), f2_meta);
    let rf2 = controller.run_tick(
        2,
        &["floats"],
        &f_model,
        &mut f_state,
        20_000,
        &FlockControlOptions::default(),
    )?;
    assert_eq!(
        rf2.executed[0].mode,
        CascadeMode::Full,
        "float tables must degrade to FULL for bit-exact signed-zero parity"
    );
    let got_f = controller
        .orchestrator
        .executor
        .query_rows("SELECT id, x FROM dt_f");
    let exp_f = controller
        .orchestrator
        .executor
        .query_rows("SELECT id, x FROM floats");
    assert_eq!(bag(&got_f), bag(&exp_f), "signed-zero bit parity failed!");
    Ok(())
}

/// Regression suite covering P2 findings:
/// - `LEFT(...)` / `RIGHT(...)` scalar functions parse cleanly
/// - CTE shadowing `WITH orders AS (SELECT * FROM orders ...) SELECT * FROM orders`
/// - Self-join `orders a JOIN orders b` degrades to `FULL`
/// - Additional aggregates (`COUNT_IF`, `APPROX_MEDIAN`) degrade to `FULL`
/// - Reserved/spaced identifiers (`"group"`, `"o x"`) execute incrementally accurately
/// - `GROUP BY` projection alias (`SELECT uid AS k, COUNT(*) AS n ... GROUP BY k`)
/// - Pending parent with expired child watermark history triggers safe `FULL`
/// - Uncertain transport failure preserves `failed_attempts == 0` while terminal `Failed` bumps it
#[test]
fn codex_p2_regressions_ast_quoting_self_join_cte_shadow_and_retry_key() -> Result<()> {
    // 1. LEFT() / RIGHT() scalar functions parse cleanly
    let q_lr = parse_select_query("SELECT LEFT(name, 2) AS a, RIGHT(name, 2) AS b FROM orders")?;
    assert_eq!(classify_query_ast(&q_lr).kind, QueryKind::SelectFilter);

    // 2. Self-join degrades to FULL
    let q_self =
        parse_select_query("SELECT a.id, b.amt FROM orders a INNER JOIN orders b ON a.id = b.id")?;
    assert_eq!(classify_query_ast(&q_self).kind, QueryKind::FullOnly);

    // 3. Additional aggregates degrade to FULL
    for agg_sql in [
        "SELECT uid, COUNT_IF(amt > 0) AS c FROM orders GROUP BY uid",
        "SELECT uid, SUM_IF(amt, amt > 0) AS s FROM orders GROUP BY uid",
        "SELECT uid, APPROX_MEDIAN(amt) AS m FROM orders GROUP BY uid",
    ] {
        let q = parse_select_query(agg_sql)?;
        assert_eq!(
            classify_query_ast(&q).kind,
            QueryKind::FullOnly,
            "expected FullOnly for `{agg_sql}`"
        );
    }

    // 4. CTE shadowing `orders` pins ONLY inner physical `orders` and NOT outer CTE ref
    let cte_models = parse_models_sql(
        "CREATE DYNAMIC TABLE dt TARGET_LAG='1 second' AS \
         WITH orders AS (SELECT id FROM orders WHERE amt > 0) SELECT id FROM orders;",
    )?;
    let cte_plan = build_cascade_plan(
        &["orders"],
        &cte_models,
        &Cat::from([("orders".into(), source_state(7))]),
    )?;
    let cte_sql = &cte_plan.waves[0].sql;
    assert_eq!(
        cte_sql.matches("VERSION AS OF 7").count(),
        1,
        "must pin only physical `orders` inside CTE, not shadowing outer CTE ref: {cte_sql}"
    );

    // 5. Pending parent with expired child watermark history forces safe FULL on child
    let pc_models = parse_models_sql(
        "CREATE DYNAMIC TABLE p TARGET_LAG=DOWNSTREAM AS SELECT id, amt FROM orders;
         CREATE DYNAMIC TABLE c TARGET_LAG='1 second' AS SELECT id, amt FROM p;",
    )?;
    let pc_cat = Cat::from([
        (
            "orders".into(),
            TableCatalogState {
                current_snapshot_id: Some(2),
                snapshot_history: vec![
                    SnapshotSummaryEntry {
                        snapshot_id: 1,
                        parent_snapshot_id: None,
                        transition: UpstreamTransition::IncrementalDelta,
                        estimated_change_pct: 10,
                    },
                    SnapshotSummaryEntry {
                        snapshot_id: 2,
                        parent_snapshot_id: Some(1),
                        transition: UpstreamTransition::IncrementalDelta,
                        estimated_change_pct: 10,
                    },
                ],
                ..Default::default()
            },
        ),
        (
            "p".into(),
            TableCatalogState {
                current_snapshot_id: Some(20),
                upstream_watermarks: BTreeMap::from([("orders".into(), 1)]),
                // Note: snapshot 10 (child's watermark) was EXPIRED from p's history!
                snapshot_history: vec![SnapshotSummaryEntry {
                    snapshot_id: 20,
                    parent_snapshot_id: Some(15),
                    transition: UpstreamTransition::IncrementalDelta,
                    estimated_change_pct: 10,
                }],
                query_hash: Some(pc_models[0].query_hash()),
                ..Default::default()
            },
        ),
        (
            "c".into(),
            TableCatalogState {
                current_snapshot_id: Some(30),
                upstream_watermarks: BTreeMap::from([("p".into(), 10)]),
                query_hash: Some(pc_models[1].query_hash()),
                ..Default::default()
            },
        ),
    ]);
    let pc_plan = build_cascade_plan(&["orders"], &pc_models, &pc_cat)?;
    assert_eq!(pc_plan.waves[0].mode.mode, CascadeMode::IncrementalDelta);
    assert_eq!(
        pc_plan.waves[1].mode.mode,
        CascadeMode::Full,
        "child with expired parent watermark must degrade to FULL even when parent wave is incremental"
    );

    // 6. Real embedded Iceberg execution:
    //    - Reserved keyword column `"group"` + spaced table alias `"o x"`!
    //    - `GROUP BY` projection alias (`SELECT uid AS k, COUNT(*) AS n ... GROUP BY k`)!
    let dir = tempfile::tempdir().unwrap();
    let exec = EmbeddedFlockExecutor::new(dir.path().to_path_buf());
    let layout = exec.warehouse_layout();
    let controller = FlockController::new(CascadeOrchestrator {
        executor: exec,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_warehouse_layout(layout);

    let s1 = save_iceberg(
        &mut controller.orchestrator.executor.ctx.lock().unwrap(),
        dir.path(),
        "orders",
        &columns(),
        &triple_rows(&[(1, Some(10), Some(5)), (2, Some(10), Some(7))]),
        false,
    );
    let m_special = parse_models_sql(
        "CREATE DYNAMIC TABLE dt_quoted TARGET_LAG='1 second' AS \
           SELECT \"o x\".id, \"o x\".uid AS \"group\" FROM orders AS \"o x\";
         CREATE DYNAMIC TABLE dt_gb_alias TARGET_LAG='1 second' AS \
           SELECT uid AS k, COUNT(*) AS n, SUM(amt) AS s FROM orders GROUP BY k;",
    )?;
    let mut state = Cat::from([("orders".into(), source_state(s1))]);
    controller.run_tick(
        1,
        &["orders"],
        &m_special,
        &mut state,
        10_000,
        &FlockControlOptions::default(),
    )?;

    let _s2 = save_iceberg(
        &mut controller.orchestrator.executor.ctx.lock().unwrap(),
        dir.path(),
        "orders",
        &columns(),
        &triple_rows(&[(3, Some(10), Some(8)), (4, Some(20), Some(1))]),
        true,
    );
    state.insert(
        "orders".into(),
        catalog_state_from_iceberg_metadata(
            &load_local_iceberg_metadata(&dir.path().join("orders"))?.unwrap(),
        ),
    );
    let r2 = controller.run_tick(
        2,
        &["orders"],
        &m_special,
        &mut state,
        20_000,
        &FlockControlOptions::default(),
    )?;
    assert_eq!(r2.executed[0].mode, CascadeMode::IncrementalDelta);
    assert_eq!(r2.executed[1].mode, CascadeMode::IncrementalDelta);
    let got_q = controller
        .orchestrator
        .executor
        .query_rows("SELECT id, \"group\" FROM dt_quoted");
    let exp_q = controller
        .orchestrator
        .executor
        .query_rows("SELECT \"o x\".id, \"o x\".uid AS \"group\" FROM orders AS \"o x\"");
    assert_eq!(bag(&got_q), bag(&exp_q));

    let got_gb = controller
        .orchestrator
        .executor
        .query_rows("SELECT k, n, s FROM dt_gb_alias");
    let exp_gb = controller
        .orchestrator
        .executor
        .query_rows("SELECT uid AS k, COUNT(*) AS n, SUM(amt) AS s FROM orders GROUP BY uid");
    assert_eq!(bag(&got_gb), bag(&exp_gb));

    // 7. Uncertain transport error on publish preserves `failed_attempts == 0` while confirmed
    //    terminal `Failed` publish job increments `failed_attempts == 1`!
    struct FaultExec {
        terminal_failed: bool,
    }
    impl FlockExecutor for FaultExec {
        fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
            if self.terminal_failed {
                Ok(FlockJobRecord {
                    job_id: "j-fail".into(),
                    state: FlockJobState::Failed,
                    tenant_id: req.tenant_id.clone().unwrap_or_default(),
                    sql: req.sql.clone(),
                    idempotency_key: req.idempotency_key.clone(),
                    total_rows: 0,
                    bytes_scanned: 0,
                    pruned_files: 0,
                    needed_workers: 1,
                    wall_ms: 1.0,
                    columns: Vec::new(),
                    sink_summary: None,
                    result_uri: None,
                    error: Some("syntax error".into()),
                    error_code: None,
                })
            } else {
                Err(FlockError::new("simulated HTTP read timeout").into())
            }
        }
        fn poll(&self, _id: &str, _w: u64, _t: Option<&str>) -> Result<FlockJobRecord> {
            unreachable!()
        }
        fn cancel(&self, _id: &str, _t: Option<&str>) -> Result<FlockJobRecord> {
            unreachable!()
        }
    }

    let simple = parse_models_sql(
        "CREATE DYNAMIC TABLE dt TARGET_LAG='1 second' AS SELECT id FROM orders;",
    )?;
    let mut cat_timeout = Cat::from([("orders".into(), source_state(1))]);
    let timeout_ctrl = FlockController::new(CascadeOrchestrator {
        executor: FaultExec {
            terminal_failed: false,
        },
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    });
    assert!(
        timeout_ctrl
            .run_tick(
                1,
                &["orders"],
                &simple,
                &mut cat_timeout,
                10_000,
                &FlockControlOptions::default(),
            )
            .is_err()
    );
    assert_eq!(
        cat_timeout["dt"].failed_attempts, 0,
        "uncertain transport error must preserve idempotency key (failed_attempts == 0)"
    );

    let failed_ctrl = FlockController::new(CascadeOrchestrator {
        executor: FaultExec {
            terminal_failed: true,
        },
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    });
    assert!(
        failed_ctrl
            .run_tick(
                2,
                &["orders"],
                &simple,
                &mut cat_timeout,
                11_000,
                &FlockControlOptions::default(),
            )
            .is_err()
    );
    assert_eq!(
        cat_timeout["dt"].failed_attempts, 1,
        "confirmed terminal Failed job must bump failed_attempts for fresh retry key"
    );
    let _ = InMemoryFlockExecutor::default();
    Ok(())
}

fn read_http_req(stream: &mut TcpStream) -> String {
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let mut header_end: Option<usize> = None;
    let mut content_length = 0usize;
    loop {
        if let Some(pos) = header_end
            && raw.len() >= pos + 4 + content_length
        {
            break;
        }
        let n = stream.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        raw.extend_from_slice(&buf[..n]);
        if header_end.is_none()
            && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
        {
            header_end = Some(pos);
            let headers = std::str::from_utf8(&raw[..pos]).unwrap();
            for line in headers.lines().skip(1) {
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_length = v.trim().parse::<usize>().unwrap();
                }
            }
        }
    }
    String::from_utf8(raw).unwrap()
}

fn write_http_resp(stream: &mut TcpStream, status: u16, body: &str) {
    let reason = if status == 202 { "Accepted" } else { "OK" };
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(resp.as_bytes()).unwrap();
    stream.flush().unwrap();
    let _ = stream.shutdown(Shutdown::Write);
    let mut drain = [0u8; 64];
    while matches!(stream.read(&mut drain), Ok(n) if n > 0) {}
}
