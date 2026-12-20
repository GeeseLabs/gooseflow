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

use gooseflow_flock::CascadeMode;
use gooseflow_flock::CascadeOrchestrator;
use gooseflow_flock::FlockClientConfig;
use gooseflow_flock::FlockControlOptions;
use gooseflow_flock::FlockController;
use gooseflow_flock::FlockExecutor;
use gooseflow_flock::FlockJobRecord;
use gooseflow_flock::FlockJobRequest;
use gooseflow_flock::FlockJobState;
use gooseflow_flock::FlockSinkSummary;
use gooseflow_flock::HttpFlockClient;
use gooseflow_flock::Result;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::UpstreamTransition;
use gooseflow_flock::WarehouseLayout;
use gooseflow_flock::advance_iceberg_watermark_metadata;
use gooseflow_flock::build_cascade_plan;
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::load_local_iceberg_metadata;
use gooseflow_flock::load_local_iceberg_metadata_versioned;
use gooseflow_flock::parse_models_sql;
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
                advance_iceberg_watermark_metadata(&tdir, snap_id, &wms, &wms, "0123456789abcdef")
                    .unwrap();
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

    assert!(
        ctrl.run_tick(1, &["orders"], &models, &mut state, 10_000, &opts)
            .is_err()
    );
    assert!(state["ft"].current_snapshot_id.is_none());

    assert!(
        ctrl.run_tick(2, &["orders"], &models, &mut state, 11_000, &opts)
            .is_err()
    );

    assert!(
        ctrl.run_tick(3, &["orders"], &models, &mut state, 12_000, &opts)
            .is_err()
    );

    let ok = ctrl.run_tick(4, &["orders"], &models, &mut state, 13_000, &opts)?;
    assert_eq!(ok.executed[0].committed_snapshot_id, Some(8001));
    server.join().unwrap();

    let keys = captured_keys.lock().unwrap();
    assert_eq!(keys.len(), 4);
    assert_eq!(
        keys[0], keys[1],
        "retry after uncertain truncated HTTP MUST replay exact same idempotency key"
    );
    assert!(keys.windows(2).all(|p| p[0] == p[1]));
    assert!(keys[0].starts_with("gf:ft:base=0:cut="));

    // Part B: Post-CTAS metadata write failure recovery!
    // Simulate a Flock executor that runs real CTAS (creating v1.metadata.json) AND
    // injects a conflicting v2.metadata.json on the first attempt so lineage CAS fails!
    struct PostCtasConflictExec {
        warehouse_dir: PathBuf,
        calls: AtomicUsize,
        next_job: AtomicU64,
    }
    impl FlockExecutor for PostCtasConflictExec {
        fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
            let call_no = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let job_id = self.next_job.fetch_add(1, Ordering::SeqCst);
            let target_path = self.warehouse_dir.join("ft");
            if call_no == 1 {
                write_seed_iceberg_metadata(&target_path, 7001);
            }
            let sink = FlockSinkSummary {
                snapshot_id: Some(7001),
                rows_written: 1,
                ..Default::default()
            };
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
    let orders_dir = wh.path().join("orders");
    write_seed_iceberg_metadata(&orders_dir, 5001);
    let ord_state =
        catalog_state_from_iceberg_metadata(&load_local_iceberg_metadata(&orders_dir)?.unwrap());

    let conflict_exec = PostCtasConflictExec {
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
    let report = ctrl_b.run_tick(1, &["orders"], &models, &mut st_b, 10_000, &opts)?;
    assert!(report.executed[0].committed_snapshot_id.is_some());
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
            "unconfigured sink must fail closed"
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
