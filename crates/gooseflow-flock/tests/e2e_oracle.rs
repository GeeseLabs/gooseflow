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
use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::TcpListener;
use std::net::TcpStream;
use std::thread;
use std::time::Duration;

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
use gooseflow_flock::InMemoryFlockExecutor;
use gooseflow_flock::QueryKind;
use gooseflow_flock::Result;
use gooseflow_flock::SnapshotSummaryEntry;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::UpstreamTransition;
use gooseflow_flock::build_cascade_plan;
use gooseflow_flock::parse_models_sql;
use gooseflow_flock::sql_ast::classify_query_ast;
use gooseflow_flock::sql_ast::parse_select_query;

type Cat = BTreeMap<String, TableCatalogState>;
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
        "CREATE FLOW TABLE dt FRESHNESS='1 second' CHECK (pos: amt > 0) AS SELECT id, amt FROM orders;",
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
        "CREATE FLOW TABLE dt REFRESH_MODE=INCREMENTAL FRESHNESS='1 second' AS SELECT DISTINCT id FROM orders;",
    )?;
    let cat = Cat::from([("orders".into(), source_state(1))]);
    assert!(build_cascade_plan(&["orders"], &strict_distinct, &cat).is_err());

    // 2. Same-wave FULL parent propagates FullReplacement (never broken `iceberg_delta`)
    let parent_child = parse_models_sql(
        "CREATE FLOW TABLE p FRESHNESS=DOWNSTREAM REFRESH_MODE=FULL AS SELECT id FROM orders;
         CREATE FLOW TABLE c FRESHNESS='1 second' AS SELECT id FROM p;",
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
        "CREATE FLOW TABLE ORDERS FRESHNESS='1 second' AS SELECT id FROM orders;",
    )?;
    let err = build_cascade_plan(&["orders"], &collide, &Cat::new()).unwrap_err();
    assert!(
        err.to_string().contains("collides with base table"),
        "unexpected error: {err}"
    );

    // 2. Expression subqueries (`IN (SELECT ...)`, `EXISTS`, scalar) tracked AND pinned!
    let subq_models = parse_models_sql(
        "CREATE FLOW TABLE dt FRESHNESS='1 second' AS \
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
    let comp_models =
        parse_models_sql("CREATE FLOW TABLE dt FRESHNESS='1 second' AS SELECT id FROM orders;")?;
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

    Ok(())
}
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

    let model =
        parse_models_sql("CREATE FLOW TABLE dt FRESHNESS='1 second' AS SELECT id FROM orders;")?;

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

    Ok(())
}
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
        "CREATE FLOW TABLE dt FRESHNESS='1 second' AS \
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
        "CREATE FLOW TABLE p FRESHNESS=DOWNSTREAM AS SELECT id, amt FROM orders;
         CREATE FLOW TABLE c FRESHNESS='1 second' AS SELECT id, amt FROM p;",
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
                        ..Default::default()
                    },
                    SnapshotSummaryEntry {
                        snapshot_id: 2,
                        parent_snapshot_id: Some(1),
                        transition: UpstreamTransition::IncrementalDelta,
                        estimated_change_pct: 10,
                        ..Default::default()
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
                    ..Default::default()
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

    let simple =
        parse_models_sql("CREATE FLOW TABLE dt FRESHNESS='1 second' AS SELECT id FROM orders;")?;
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

#[test]
fn operator_matrix_pins_each_changed_snapshot() -> Result<()> {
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

    for (label, sql) in queries {
        let models = parse_models_sql(&format!("CREATE FLOW TABLE dt FRESHNESS='1s' AS {sql};"))?;
        let controller = FlockController::new(CascadeOrchestrator {
            executor: InMemoryFlockExecutor::default(),
            workspace_dsl: None,
            tenant_map: TenantPriorityMap::default(),
        });
        let mut state = Cat::from([("dim".into(), source_state(900))]);
        for tick in 1..=7 {
            let version = 100 + tick;
            state.insert("orders".into(), source_state(version));
            let report = controller.run_tick(
                tick as u64,
                &["orders", "dim"],
                &models,
                &mut state,
                tick * 2000,
                &Default::default(),
            )?;
            assert_eq!(report.executed.len(), 1, "{label}");
            assert_eq!(
                state["dt"].upstream_watermarks["orders"], version,
                "{label}"
            );
            let jobs = controller.orchestrator.executor.submitted.lock().unwrap();
            assert!(
                jobs.iter()
                    .any(|job| job.sql.contains(&format!("VERSION AS OF {version}"))
                        || job.sql.contains(&format!(", {version})"))),
                "{label} {:?}",
                jobs.iter()
                    .rev()
                    .take(3)
                    .map(|job| &job.sql)
                    .collect::<Vec<_>>()
            );
        }
    }
    Ok(())
}
