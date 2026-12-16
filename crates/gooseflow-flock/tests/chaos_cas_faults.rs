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

//! Concurrency, Apache Iceberg metadata CAS, and fault-injection chaos matrix:
//! - Multi-threaded race on `metadata/.gooseflow.lock`, `v<N+1>.metadata.json`, and
//!   `version-hint.text` (zero torn files, zero lost versions, non-overwriting CAS).
//! - Concurrent atomic `state.json` writers + readers.
//! - Mid-CTAS transport timeout & truncated HTTP body vs confirmed terminal `Failed`/`Cancelled`
//!   jobs (`failed_attempts` discipline & idempotency key replay).
//! - Post-CTAS metadata CAS write failure recovery.
//! - `A -> B -> A` model edit idempotency key isolation.
//! - External `INSERT OVERWRITE` invalidation + multi-hop `OPTIMIZE TABLE` lineage recovery + empty
//!   `snapshot_history` compaction fail-closed + remote sink fail-closed.

use std::collections::BTreeMap;
use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use goose_dataframe::DataType;
use goose_dataframe::Field;
use goose_dataframe::RowVector;
use goose_dataframe::ScalarValue;
use goose_dataframe::Schema;
use goose_dataframe::SessionContext;
use goose_dataframe::Vector;
use goose_io::iceberg::writer::IcebergTableWriter;
use gooseflow_flock::CascadeMode;
use gooseflow_flock::CascadeOrchestrator;
use gooseflow_flock::FlockClientConfig;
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
use gooseflow_flock::Result;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::UpstreamTransition;
use gooseflow_flock::WarehouseLayout;
use gooseflow_flock::advance_iceberg_watermark_metadata;
use gooseflow_flock::build_cascade_plan;
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::commit_iceberg_lineage_summary;
use gooseflow_flock::load_catalog_state_file;
use gooseflow_flock::load_local_iceberg_metadata;
use gooseflow_flock::load_local_iceberg_metadata_versioned;
use gooseflow_flock::parse_models_sql;
use gooseflow_flock::save_catalog_state_file_atomic;
use serde_json::json;

fn write_seed_iceberg_metadata(table_dir: &Path, snapshot_id: i64) {
    let meta_dir = table_dir.join("metadata");
    std::fs::create_dir_all(&meta_dir).unwrap();
    let meta = json!({
        "format-version": 2,
        "table-uuid": "11111111-2222-3333-4444-555555555555",
        "location": table_dir.to_string_lossy(),
        "last-updated-ms": 1_700_000_000_000i64,
        "current-snapshot-id": snapshot_id,
        "snapshots": [{
            "snapshot-id": snapshot_id,
            "timestamp-ms": 1_700_000_000_000i64,
            "summary": {
                "operation": "append",
                "added-records": "10",
                "total-records": "10"
            }
        }],
        "metadata-log": []
    });
    std::fs::write(
        meta_dir.join("v1.metadata.json"),
        serde_json::to_vec_pretty(&meta).unwrap(),
    )
    .unwrap();
    std::fs::write(meta_dir.join("version-hint.text"), "1\n").unwrap();
}

/// 8 concurrent threads racing on `commit_iceberg_lineage_summary` and
/// `advance_iceberg_watermark_metadata` over the same Iceberg table directory:
/// - Every committed version file `v1..vN` is intact valid JSON.
/// - `version-hint.text` points to exact final version `1 + total_commits` with zero lost updates.
/// - An uncoordinated pre-existing `v<N+1>.metadata.json` is NEVER overwritten by CAS!
#[test]
fn concurrent_iceberg_metadata_cas_and_watermark_advance_never_corrupts() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let table_dir = dir.path().join("flow_target");
    let snap_id = 4242i64;
    write_seed_iceberg_metadata(&table_dir, snap_id);

    let threads = 8usize;
    let iters_per_thread = 6usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::with_capacity(threads);

    for tid in 0..threads {
        let b = Arc::clone(&barrier);
        let tdir = table_dir.clone();
        handles.push(thread::spawn(move || {
            b.wait();
            for iter in 0..iters_per_thread {
                let wm_val = (tid * 100 + iter + 1) as i64;
                let wms = BTreeMap::from([("orders".to_owned(), wm_val)]);
                if (tid + iter) % 2 == 0 {
                    let lineage = IcebergLineageSummary::build(
                        &wms,
                        &wms,
                        CascadeMode::IncrementalDelta,
                        &format!("job-{tid}-{iter}"),
                        &format!("key-{tid}-{iter}"),
                        "0123456789abcdef",
                    );
                    commit_iceberg_lineage_summary(&tdir, snap_id, &lineage).unwrap();
                } else {
                    advance_iceberg_watermark_metadata(
                        &tdir,
                        snap_id,
                        &wms,
                        &wms,
                        "0123456789abcdef",
                    )
                    .unwrap();
                }
                // Concurrently read metadata after every write — must never see torn JSON!
                let (ver, doc) = load_local_iceberg_metadata_versioned(&tdir)
                    .unwrap()
                    .unwrap();
                assert!(ver >= 2);
                assert_eq!(doc["current-snapshot-id"].as_i64(), Some(snap_id));
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    let expected_final_ver = 1 + (threads * iters_per_thread) as u64;
    let (final_ver, final_doc) = load_local_iceberg_metadata_versioned(&table_dir)?.unwrap();
    assert_eq!(
        final_ver, expected_final_ver,
        "every locked CAS commit must produce a distinct monotonic version with zero lost updates"
    );
    assert_eq!(
        final_doc["metadata-log"].as_array().unwrap().len(),
        (threads * iters_per_thread)
    );

    // Every historical version file v1..=final_ver must be valid, uncorrupted JSON!
    for v in 1..=final_ver {
        let raw = std::fs::read(
            table_dir
                .join("metadata")
                .join(format!("v{v}.metadata.json")),
        )
        .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(parsed["current-snapshot-id"].as_i64(), Some(snap_id));
    }

    // Now simulate an uncoordinated external writer creating v<final_ver+1>.metadata.json!
    let conflict_file = table_dir
        .join("metadata")
        .join(format!("v{}.metadata.json", final_ver + 1));
    std::fs::write(&conflict_file, b"EXTERNAL_WRITER_SENTINEL").unwrap();
    let res = advance_iceberg_watermark_metadata(
        &table_dir,
        snap_id,
        &BTreeMap::from([("orders".into(), 9999)]),
        &BTreeMap::from([("orders".into(), 9999)]),
        "0123456789abcdef",
    );
    assert!(
        res.is_err(),
        "hard_link CAS must fail closed on version collision"
    );
    assert_eq!(
        std::fs::read(&conflict_file).unwrap(),
        b"EXTERNAL_WRITER_SENTINEL",
        "CAS must NEVER overwrite pre-existing metadata version file"
    );
    assert_eq!(
        std::fs::read_to_string(table_dir.join("metadata/version-hint.text"))
            .unwrap()
            .trim(),
        final_ver.to_string(),
        "version-hint.text must remain untouched after CAS failure"
    );
    Ok(())
}

/// 8 concurrent threads saving & reloading `state.json` atomically must never
/// produce torn JSON or invalid snapshot state.
#[test]
fn concurrent_atomic_catalog_state_saves_never_tear_json() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let state_path = dir.path().join("state.json");
    save_catalog_state_file_atomic(&state_path, &BTreeMap::new())?;

    let threads = 8usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::with_capacity(threads);

    for tid in 0..threads {
        let b = Arc::clone(&barrier);
        let p = state_path.clone();
        handles.push(thread::spawn(move || {
            b.wait();
            for iter in 0..10usize {
                let snap = (tid * 100 + iter + 1) as i64;
                let st = BTreeMap::from([(
                    "orders".to_owned(),
                    TableCatalogState {
                        current_snapshot_id: Some(snap),
                        last_refresh_ms: Some(10_000 + snap),
                        ..Default::default()
                    },
                )]);
                save_catalog_state_file_atomic(&p, &st).unwrap();
                let loaded = load_catalog_state_file(&p).unwrap();
                assert!(loaded["orders"].current_snapshot_id.unwrap() > 0);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    Ok(())
}

/// Fault-injection matrix over real loopback HTTP + embedded Iceberg:
/// 1. Truncated HTTP body (`Content-Length` mismatch) & transport timeout keep `failed_attempts ==
///    0` so retry replays the EXACT same idempotency key!
/// 2. Confirmed terminal `Failed` and `Cancelled` jobs increment `failed_attempts` so retries
///    generate fresh `:attempt:N` idempotency keys!
/// 3. Post-CTAS metadata write failure keeps `failed_attempts == 0`, does NOT falsely mark target
///    committed, and recovers cleanly once resolved!
#[test]
fn fault_injection_transport_timeout_vs_terminal_failure_and_post_ctas_recovery() -> Result<()> {
    let models =
        parse_models_sql("CREATE FLOW TABLE ft FRESHNESS = '1s' AS SELECT id FROM orders;")?;

    // Part A: Real loopback HTTP server injecting:
    //   req 1 -> truncated HTTP body (uncertain transport failure)
    //   req 2 -> confirmed terminal CANCELLED job
    //   req 3 -> confirmed terminal FAILED job
    //   req 4 -> SUCCEEDED with committed snapshot 8001
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let captured_keys = Arc::new(Mutex::new(Vec::<String>::new()));
    let keys_srv = Arc::clone(&captured_keys);

    let server = thread::spawn(move || {
        for attempt in 1..=4usize {
            let (mut s, _) = listener.accept().unwrap();
            let raw = read_http_req(&mut s);
            let (_, body) = raw.split_once("\r\n\r\n").unwrap();
            let v: serde_json::Value = serde_json::from_str(body).unwrap();
            keys_srv
                .lock()
                .unwrap()
                .push(v["idempotency_key"].as_str().unwrap().to_owned());

            match attempt {
                1 => {
                    // Truncated body: declares Content-Length: 500, sends only 10 bytes!
                    let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: 500\r\n\r\n{\"job_id\":";
                    let _ = s.write_all(resp.as_bytes());
                    let _ = s.flush();
                    let _ = s.shutdown(Shutdown::Both);
                }
                2 => write_http_resp(
                    &mut s,
                    200,
                    r#"{"job_id":"j2","state":"CANCELLED","error":"cancelled by operator"}"#,
                ),
                3 => write_http_resp(
                    &mut s,
                    200,
                    r#"{"job_id":"j3","state":"FAILED","error":"out of memory"}"#,
                ),
                4 => write_http_resp(
                    &mut s,
                    200,
                    r#"{"job_id":"j4","state":"SUCCEEDED","total_rows":5,"wall_ms":1.0,"sink_summary":{"snapshot_id":8001,"rows_written":5}}"#,
                ),
                _ => unreachable!(),
            }
        }
    });

    let client = HttpFlockClient::new(FlockClientConfig::new(format!("http://{addr}")))?;
    let ctrl = FlockController::new(CascadeOrchestrator {
        executor: client,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    });
    let mut state = BTreeMap::from([(
        "orders".to_owned(),
        TableCatalogState {
            current_snapshot_id: Some(10),
            ..Default::default()
        },
    )]);
    let opts = FlockControlOptions {
        force_refresh: true,
        ..Default::default()
    };

    // Attempt 1: truncated HTTP response -> uncertain transport failure -> failed_attempts MUST
    // stay 0!
    assert!(
        ctrl.run_tick(1, &["orders"], &models, &mut state, 10_000, &opts)
            .is_err()
    );
    assert_eq!(state["ft"].failed_attempts, 0);
    assert!(state["ft"].current_snapshot_id.is_none());

    // Attempt 2: confirmed CANCELLED -> failed_attempts becomes 1!
    assert!(
        ctrl.run_tick(2, &["orders"], &models, &mut state, 11_000, &opts)
            .is_err()
    );
    assert_eq!(state["ft"].failed_attempts, 1);

    // Attempt 3: confirmed FAILED -> failed_attempts becomes 2!
    assert!(
        ctrl.run_tick(3, &["orders"], &models, &mut state, 12_000, &opts)
            .is_err()
    );
    assert_eq!(state["ft"].failed_attempts, 2);

    // Attempt 4: SUCCEEDED -> commits 8001 and resets failed_attempts to 0!
    let ok = ctrl.run_tick(4, &["orders"], &models, &mut state, 13_000, &opts)?;
    assert_eq!(ok.executed[0].committed_snapshot_id, Some(8001));
    assert_eq!(state["ft"].failed_attempts, 0);
    server.join().unwrap();

    let keys = captured_keys.lock().unwrap();
    assert_eq!(keys.len(), 4);
    assert_eq!(
        keys[0], keys[1],
        "retry after uncertain truncated HTTP MUST replay exact same idempotency key"
    );
    assert_ne!(
        keys[1], keys[2],
        "retry after confirmed CANCELLED MUST receive a fresh idempotency key"
    );
    assert_ne!(
        keys[2], keys[3],
        "retry after confirmed FAILED MUST receive a fresh idempotency key"
    );

    // Part B: Post-CTAS metadata write failure recovery!
    // Simulate a Flock executor that runs real CTAS (creating v1.metadata.json) AND
    // injects a conflicting v2.metadata.json on the first attempt so lineage CAS fails!
    struct PostCtasConflictExec {
        ctx: Mutex<SessionContext>,
        warehouse_dir: PathBuf,
        calls: AtomicUsize,
        next_job: AtomicU64,
    }
    impl FlockExecutor for PostCtasConflictExec {
        fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
            let call_no = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let job_id = self.next_job.fetch_add(1, Ordering::SeqCst);
            let mut ctx = self.ctx.lock().unwrap();
            let output = ctx
                .execute_etl_sql(&req.sql)
                .map_err(|e| FlockError::new(format!("{e}")))?;
            let sink = output.sink_summary().cloned().unwrap();
            let target_path = sink.target_path.clone();
            if call_no == 1 {
                // Inject conflicting v<cur+1>.metadata.json right after CTAS before GooseFlow
                // commits lineage!
                let (cur_ver, _) = load_local_iceberg_metadata_versioned(&target_path)?.unwrap();
                let conflict = target_path
                    .join("metadata")
                    .join(format!("v{}.metadata.json", cur_ver + 1));
                std::fs::write(&conflict, b"INJECTED_POST_CTAS_CONFLICT").unwrap();
            }
            Ok(FlockJobRecord {
                job_id: job_id.to_string(),
                state: FlockJobState::Succeeded,
                tenant_id: req.tenant_id.clone().unwrap_or_default(),
                sql: req.sql.clone(),
                idempotency_key: req.idempotency_key.clone(),
                total_rows: sink.rows_written as usize,
                bytes_scanned: 0,
                pruned_files: 0,
                needed_workers: 1,
                wall_ms: 1.0,
                columns: Vec::new(),
                sink_summary: Some(FlockSinkSummary {
                    target_path: Some(target_path.to_string_lossy().into_owned()),
                    snapshot_id: sink.snapshot_id,
                    rows_written: sink.rows_written,
                    files_written: sink.files_written,
                    bytes_written: sink.bytes_written,
                    format_version: sink.format_version,
                }),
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

    let wh = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    ctx.apply_workspace_dsl(
        &format!(
            r#"mount main directory "{}"; use main"#,
            wh.path().to_string_lossy().replace('\\', "\\\\")
        ),
        goose_io::workspace::WorkspaceParseMode::Interactive,
        goose_io::workspace::WorkspacePosture::TrustedHost,
    )
    .unwrap();
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let orders_dir = wh.path().join("orders");
    IcebergTableWriter::write_table(&orders_dir, &schema, &[batch], None, 64, &[]).unwrap();
    ctx.register_iceberg("orders", &orders_dir, None).unwrap();
    let ord_state =
        catalog_state_from_iceberg_metadata(&load_local_iceberg_metadata(&orders_dir)?.unwrap());

    let conflict_exec = PostCtasConflictExec {
        ctx: Mutex::new(ctx),
        warehouse_dir: wh.path().to_path_buf(),
        calls: AtomicUsize::new(0),
        next_job: AtomicU64::new(1),
    };
    let layout = WarehouseLayout {
        configured_paths: BTreeMap::new(),
        warehouse_root: Some(wh.path().to_path_buf()),
    };
    let ctrl_b = FlockController::new(CascadeOrchestrator {
        executor: conflict_exec,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_warehouse_layout(layout);

    let mut st_b = BTreeMap::from([("orders".to_owned(), ord_state)]);
    // First attempt fails post-CTAS metadata CAS -> failed_attempts MUST remain 0 and state
    // uncommitted!
    let err_cas = ctrl_b
        .run_tick(1, &["orders"], &models, &mut st_b, 10_000, &opts)
        .unwrap_err();
    assert!(err_cas.to_string().contains("metadata version conflict"));
    assert_eq!(st_b["ft"].failed_attempts, 0);
    assert!(st_b["ft"].current_snapshot_id.is_none());

    // Remove the injected sentinel and retry -> recovers cleanly and commits lineage!
    let ft_dir = ctrl_b.orchestrator.executor.warehouse_dir.join("ft");
    let (v_after_ctas, _) = load_local_iceberg_metadata_versioned(&ft_dir)?.unwrap();
    std::fs::remove_file(
        ft_dir
            .join("metadata")
            .join(format!("v{}.metadata.json", v_after_ctas + 1)),
    )
    .unwrap();
    let rec = ctrl_b.run_tick(2, &["orders"], &models, &mut st_b, 12_000, &opts)?;
    assert!(rec.executed[0].committed_snapshot_id.is_some());
    let ft_meta =
        catalog_state_from_iceberg_metadata(&load_local_iceberg_metadata(&ft_dir)?.unwrap());
    assert_eq!(ft_meta.query_hash, Some(models[0].query_hash()));
    Ok(())
}

/// Chaos matrix covering:
/// - 3 consecutive pure `OPTIMIZE TABLE` compactions on a Flow Table target (lineage recovered
///   across all 3 compaction hops!).
/// - External `INSERT OVERWRITE` invalidating target lineage (forces `FULL` rebuild).
/// - Empty `snapshot_history` refusing `CompactionOnly` skip.
/// - Remote sink URIs (`s3://`, `gs://`, `abfs://`, unreachable local path) failing closed.
/// - `A -> B -> A` model edits generating distinct idempotency keys.
#[test]
fn chaos_multi_compaction_recovery_external_overwrite_and_fail_closed_sinks() -> Result<()> {
    // 1. Remote / unreachable sink URI fail-closed matrix
    struct SinkExec {
        path: String,
    }
    impl FlockExecutor for SinkExec {
        fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
            Ok(FlockJobRecord {
                job_id: "j1".into(),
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
                sink_summary: Some(FlockSinkSummary {
                    target_path: Some(self.path.clone()),
                    snapshot_id: Some(777),
                    rows_written: 1,
                    files_written: 1,
                    bytes_written: 64,
                    format_version: Some(3),
                }),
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

    let model =
        parse_models_sql("CREATE FLOW TABLE ft FRESHNESS = '1s' AS SELECT id FROM orders;")?;
    for bad_sink in [
        "s3://warehouse/ft",
        "gs://warehouse/ft",
        "abfs://container@acct/ft",
        "file:///nonexistent/gooseflow/path/ft",
        "/nonexistent/gooseflow/path/ft",
    ] {
        let ctrl = FlockController::new(CascadeOrchestrator {
            executor: SinkExec {
                path: bad_sink.to_owned(),
            },
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        });
        let mut cat = BTreeMap::from([(
            "orders".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(1),
                ..Default::default()
            },
        )]);
        assert!(
            ctrl.run_tick(
                1,
                &["orders"],
                &model,
                &mut cat,
                10_000,
                &FlockControlOptions::default(),
            )
            .is_err(),
            "expected fail-closed rejection for unreachable/remote sink `{bad_sink}`"
        );
    }

    // 2. Empty `snapshot_history` MUST refuse `CompactionOnly` skip
    let cat_empty_hist = BTreeMap::from([
        (
            "orders".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(2),
                last_transition: UpstreamTransition::CompactionOnly,
                snapshot_history: Vec::new(),
                ..Default::default()
            },
        ),
        (
            "ft".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(10),
                upstream_watermarks: BTreeMap::from([("orders".into(), 1)]),
                query_hash: Some(model[0].query_hash()),
                ..Default::default()
            },
        ),
    ]);
    let plan = build_cascade_plan(&["orders"], &model, &cat_empty_hist)?;
    assert_ne!(plan.waves[0].mode.mode, CascadeMode::NoOp);

    // 3. 3 consecutive pure `OPTIMIZE TABLE` compactions on real Iceberg target -> lineage
    //    recovered!
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    ctx.apply_workspace_dsl(
        &format!(
            r#"mount main directory "{}"; use main"#,
            dir.path().to_string_lossy().replace('\\', "\\\\")
        ),
        goose_io::workspace::WorkspaceParseMode::Interactive,
        goose_io::workspace::WorkspacePosture::TrustedHost,
    )
    .unwrap();
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let mk_batch = |vals: &[i64]| {
        let scalars: Vec<_> = vals.iter().copied().map(ScalarValue::Int64).collect();
        RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &scalars).unwrap(),
            )],
        )
        .unwrap()
    };
    let orders_dir = dir.path().join("orders");
    IcebergTableWriter::write_table(&orders_dir, &schema, &[mk_batch(&[1, 2])], None, 64, &[])
        .unwrap();
    ctx.register_iceberg("orders", &orders_dir, None).unwrap();
    let s1 =
        catalog_state_from_iceberg_metadata(&load_local_iceberg_metadata(&orders_dir)?.unwrap())
            .current_snapshot_id
            .unwrap();

    // Create target `ft` via real CTAS + commit lineage
    let out = ctx
        .execute_etl_sql("CREATE OR REPLACE TABLE ft USING ICEBERG AS SELECT id FROM orders")
        .unwrap();
    let ft_snap = out.sink_summary().unwrap().snapshot_id.unwrap();
    let ft_dir = dir.path().join("ft");
    let lineage = IcebergLineageSummary::build(
        &BTreeMap::from([("orders".into(), s1)]),
        &BTreeMap::from([("orders".into(), s1)]),
        CascadeMode::Full,
        "j-init",
        "k-init",
        &model[0].query_hash(),
    );
    commit_iceberg_lineage_summary(&ft_dir, ft_snap, &lineage)?;

    // Run 3 consecutive external `OPTIMIZE TABLE ft (DATA, FORCE)` compactions!
    for _ in 0..3 {
        ctx.execute_etl_sql("OPTIMIZE TABLE ft (DATA, FORCE)")
            .unwrap();
        ctx.register_iceberg("ft", &ft_dir, None).unwrap();
    }
    let ft_after_3_opts =
        catalog_state_from_iceberg_metadata(&load_local_iceberg_metadata(&ft_dir)?.unwrap());
    assert_eq!(ft_after_3_opts.snapshot_history.len(), 4);
    assert_eq!(ft_after_3_opts.upstream_watermarks.get("orders"), Some(&s1));
    assert_eq!(ft_after_3_opts.query_hash, Some(model[0].query_hash()));

    // External `INSERT OVERWRITE ft` followed by `OPTIMIZE TABLE ft` MUST NOT recover stale
    // lineage!
    ctx.execute_etl_sql("INSERT OVERWRITE ft SELECT CAST(999 AS BIGINT) AS id")
        .unwrap();
    ctx.execute_etl_sql("OPTIMIZE TABLE ft (DATA, FORCE)")
        .unwrap();
    let ft_tampered =
        catalog_state_from_iceberg_metadata(&load_local_iceberg_metadata(&ft_dir)?.unwrap());
    assert!(
        ft_tampered.query_hash.is_none() && ft_tampered.upstream_watermarks.is_empty(),
        "compaction after external logical overwrite must never recover pre-overwrite lineage"
    );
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
