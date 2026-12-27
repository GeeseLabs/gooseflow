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

mod loader_tests {

    use gooseflow_flock::*;
    use serde_json::json;

    #[test]
    fn loads_models_from_directory_and_rejects_duplicates() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("01_clean.sql"),
            "CREATE FLOW TABLE clean_orders FRESHNESS = DOWNSTREAM AS SELECT id, uid FROM orders;",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("02_summary.sql"),
            "CREATE FLOW TABLE summary FRESHNESS = '1 minute' AS SELECT uid, COUNT(*) AS cnt FROM clean_orders GROUP BY uid;",
        )
        .unwrap();
        // Non-SQL files in the directory are ignored.
        std::fs::write(dir.path().join("README.md"), "# ignored").unwrap();

        let models = load_models_from_path(dir.path()).unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].name, "clean_orders");
        assert_eq!(models[1].name, "summary");

        // Duplicate model across files (case-insensitive) is rejected.
        std::fs::write(
            dir.path().join("03_dup.sql"),
            "CREATE FLOW TABLE CLEAN_ORDERS FRESHNESS = '5 minutes' AS SELECT id FROM orders;",
        )
        .unwrap();
        assert!(load_models_from_path(dir.path()).is_err());
    }

    #[test]
    fn extracts_catalog_state_and_full_snapshot_history_from_iceberg_metadata() {
        let meta = json!({
            "current-snapshot-id": 43,
            "snapshots": [
                {
                    "snapshot-id": 41,
                    "timestamp-ms": 1000,
                    "summary": { "operation": "append", "total-records": "990", "added-records": "990" }
                },
                {
                    "snapshot-id": 42,
                    "parent-snapshot-id": 41,
                    "timestamp-ms": 2000,
                    "summary": {
                        "operation": "append",
                        "total-records": "1000",
                        "added-records": "10"
                    }
                },
                {
                    "snapshot-id": 43,
                    "parent-snapshot-id": 42,
                    "timestamp-ms": 3000,
                    "summary": {
                        "operation": "replace",
                        "gooseflow.query_hash": "0123456789abcdef",
                        "gooseflow.upstream_watermarks": "orders=10, users=20",
                        "gooseflow.root_cut": "orders=10,users=20",
                        "total-records": "1000",
                        "added-records": "100",
                        "deleted-records": "50"
                    }
                }
            ]
        });
        let st = catalog_state_from_iceberg_metadata(&meta);
        assert_eq!(st.current_snapshot_id, Some(43));
        assert_eq!(st.last_transition, UpstreamTransition::CompactionOnly);
        assert_eq!(st.query_hash.as_deref(), Some("0123456789abcdef"));
        assert_eq!(st.upstream_watermarks.get("orders"), Some(&10));
        assert_eq!(st.upstream_watermarks.get("users"), Some(&20));
        assert_eq!(st.root_cut.get("orders"), Some(&10));
        assert_eq!(st.estimated_change_pct, 15);
        assert_eq!(st.snapshot_history.len(), 3);
        assert_eq!(st.snapshot_history[0].snapshot_id, 41);
        assert_eq!(st.snapshot_history[1].snapshot_id, 42);
        assert_eq!(
            st.snapshot_history[1].transition,
            UpstreamTransition::IncrementalDelta
        );
        assert_eq!(st.snapshot_history[2].snapshot_id, 43);
        assert_eq!(
            st.snapshot_history[2].transition,
            UpstreamTransition::CompactionOnly
        );
    }

    #[test]
    fn load_local_iceberg_metadata_prefers_version_hint_and_handles_empty_table() {
        let dir = tempfile::tempdir().unwrap();
        let meta_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&meta_dir).unwrap();

        // 1. Empty freshly created table (current-snapshot-id = -1).
        std::fs::write(
            meta_dir.join("v1.metadata.json"),
            serde_json::to_vec(&json!({
                "current-snapshot-id": -1,
                "snapshots": []
            }))
            .unwrap(),
        )
        .unwrap();
        let empty_meta = load_local_iceberg_metadata(dir.path()).unwrap().unwrap();
        let empty_st = catalog_state_from_iceberg_metadata(&empty_meta);
        assert_eq!(empty_st.current_snapshot_id, None);

        // 2. Multiple versions without version-hint.text -> picks highest v<N>.
        std::fs::write(
            meta_dir.join("v2.metadata.json"),
            serde_json::to_vec(&json!({
                "current-snapshot-id": 200,
                "snapshots": [{"snapshot-id": 200, "timestamp-ms": 20_000}]
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(
            meta_dir.join("v3.metadata.json"),
            serde_json::to_vec(&json!({
                "current-snapshot-id": 300,
                "snapshots": [{"snapshot-id": 300, "timestamp-ms": 30_000}]
            }))
            .unwrap(),
        )
        .unwrap();
        let no_hint = load_local_iceberg_metadata(dir.path()).unwrap().unwrap();
        assert_eq!(
            catalog_state_from_iceberg_metadata(&no_hint).current_snapshot_id,
            Some(300)
        );

        // 3. With version-hint.text pinned to 2 -> must NOT read uncommitted v3!
        std::fs::write(meta_dir.join("version-hint.text"), "2\n").unwrap();
        let hinted = load_local_iceberg_metadata(dir.path()).unwrap().unwrap();
        let hinted_st = catalog_state_from_iceberg_metadata(&hinted);
        assert_eq!(hinted_st.current_snapshot_id, Some(200));
        assert_eq!(hinted_st.last_refresh_ms, Some(20_000));

        // 4. Malformed version-hint.text fails closed instead of silently guessing.
        std::fs::write(meta_dir.join("version-hint.text"), "corrupt").unwrap();
        assert!(load_local_iceberg_metadata(dir.path()).is_err());
    }
}

mod controller_tests {
    use std::collections::BTreeMap;

    use gooseflow_flock::client::InMemoryFlockExecutor;
    use gooseflow_flock::client::TenantPriorityMap;
    use gooseflow_flock::sql_model::parse_models_sql;
    use gooseflow_flock::*;

    #[test]
    fn flock_controller_respects_target_lag_and_pulls_downstream_dependencies() -> Result<()> {
        let models = parse_models_sql(
            "CREATE FLOW TABLE clean_orders FRESHNESS = DOWNSTREAM AS \
               SELECT id, amt FROM orders WHERE amt > 0; \
             CREATE FLOW TABLE daily_totals FRESHNESS = '60 seconds' AS \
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
            ..Default::default()
        };

        // Tick 1 at t=100_000ms: both DTs uninitialized -> both execute immediately.
        let r1 = ctrl.run_tick(1, &["orders"], &models, &mut catalog, 100_000, &opts)?;
        assert_eq!(r1.wake_tier, WakeTier::L3FullRecompute);
        assert_eq!(r1.executed.len(), 2);
        assert_eq!(r1.executed[0].table, "clean_orders");
        assert_eq!(r1.executed[1].table, "daily_totals");
        assert_eq!(catalog["clean_orders"].last_refresh_ms, Some(100_000));
        assert_eq!(catalog["daily_totals"].last_refresh_ms, Some(100_000));

        // Base table advances to snap=11 at t=120_000ms (only 20s elapsed < 60s lag):
        // both waves must be DEFERRED, 0 jobs submitted!
        catalog.get_mut("orders").unwrap().current_snapshot_id = Some(11);
        let r2 = ctrl.run_tick(2, &["orders"], &models, &mut catalog, 120_000, &opts)?;
        assert_eq!(r2.wake_tier, WakeTier::L0Idle);
        assert!(r2.executed.is_empty());
        assert_eq!(r2.plan.deferred.len(), 2);
        assert_eq!(r2.plan.deferred[0].remaining_ms, 40_000);

        // At t=160_000ms (60s elapsed == effective lag): both become due and execute!
        let r3 = ctrl.run_tick(3, &["orders"], &models, &mut catalog, 160_000, &opts)?;
        assert_eq!(r3.wake_tier, WakeTier::L2Incremental);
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
            "CREATE FLOW TABLE mid FRESHNESS = '120 seconds' AS \
               SELECT id, amt FROM orders WHERE amt > 0; \
             CREATE FLOW TABLE sink FRESHNESS = '30 seconds' AS \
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
            "CREATE FLOW TABLE orders_dt FRESHNESS = '10 seconds' AS \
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
            ..Default::default()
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
            ..Default::default()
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
        use gooseflow_flock::client::FlockJobRecord;
        use gooseflow_flock::client::FlockJobRequest;

        struct FailSecondWaveExecutor {
            inner: InMemoryFlockExecutor,
        }
        impl FlockExecutor for FailSecondWaveExecutor {
            fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
                if req.sql.contains("daily_totals") {
                    gooseflow_flock::error::bail!(gooseflow_flock::error::FlockError::new(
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
            "CREATE FLOW TABLE clean_orders FRESHNESS = DOWNSTREAM AS \
               SELECT id, amt FROM orders WHERE amt > 0; \
             CREATE FLOW TABLE daily_totals FRESHNESS = '60 seconds' AS \
               SELECT id, SUM(amt) FROM clean_orders GROUP BY id;",
        )?;
        let ctrl = FlockController::new(CascadeOrchestrator {
            executor: FailSecondWaveExecutor {
                inner: InMemoryFlockExecutor::default(),
            },
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: None,
        });

        let mut persisted = BTreeMap::new();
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
            ..Default::default()
        };

        // Tick 1 fails on wave 2 (`daily_totals`) after wave 1 (`clean_orders`) committed.
        let err = ctrl
            .run_tick_with_commit_hook(1, &["orders"], &models, &mut catalog, 50_000, &opts, |st| {
                persisted = st.clone();
                Ok(())
            })
            .unwrap_err();
        assert!(err.to_string().contains("simulated downstream"));

        // Failed attempts persist only diagnostics, never a publication or watermark.
        assert_eq!(
            persisted["clean_orders"].upstream_watermarks.get("orders"),
            Some(&10)
        );
        assert_eq!(persisted["clean_orders"].last_refresh_ms, Some(50_000));
        let failed = &persisted["daily_totals"];
        assert!(failed.current_snapshot_id.is_none() && failed.last_refresh_ms.is_none());
        assert!(failed.upstream_watermarks.is_empty() && failed.root_cut.is_empty());
        assert!(failed.last_run.as_ref().unwrap().error.is_some());

        // Retry from the committed cut: wave 1 is NoOp, ONLY wave 2 executes!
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
            "CREATE FLOW TABLE empty_dt FRESHNESS = '30 seconds' AS \
               SELECT id FROM empty_src; \
             CREATE FLOW TABLE active_dt FRESHNESS = '30 seconds' AS \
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
            ..Default::default()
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
        let models=parse_models_sql("CREATE FLOW TABLE a FRESHNESS = '60 seconds' CHECK (nonnegative: amt >= 0) AS SELECT amt FROM orders;
        CREATE FLOW TABLE b FRESHNESS = '60 seconds' AS SELECT amt FROM a;
        CREATE FLOW TABLE c FRESHNESS = '60 seconds' AS SELECT amt FROM b;
        CREATE FLOW TABLE independent FRESHNESS = '60 seconds' ASSERT (amt>0) ON FAILURE WARN AS SELECT amt FROM orders;")?;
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
            "CREATE FLOW TABLE a AS SELECT id FROM src;
            CREATE FLOW TABLE b AS SELECT id FROM a;
            CREATE FLOW TABLE c FRESHNESS = '10 seconds' AS SELECT id FROM b;",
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

mod client_tests {

    use std::collections::BTreeMap;
    use std::io::Read;
    use std::io::Write;
    use std::net::Shutdown;
    use std::net::TcpListener;
    use std::net::TcpStream;
    use std::thread;
    use std::time::Duration;

    fn read_http_request(stream: &mut TcpStream) -> String {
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

    fn write_http_response(stream: &mut TcpStream, response: &str) {
        stream.write_all(response.as_bytes()).unwrap();
        stream.flush().unwrap();
        let _ = stream.shutdown(Shutdown::Write);
        let mut drain = [0u8; 64];
        while matches!(stream.read(&mut drain), Ok(n) if n > 0) {}
    }

    use gooseflow_flock::cascade::*;
    use gooseflow_flock::client::*;
    use gooseflow_flock::sql_model::*;

    #[test]
    fn diamond_cascade_lag_inheritance_and_consistent_root_cut() {
        let sql = r#"
            -- Intermediate branch 1 (DOWNSTREAM inherits 30s + P0 from diamond_sink)
            CREATE FLOW TABLE branch_orders
              FRESHNESS = DOWNSTREAM
              REFRESH_MODE = AUTO
              WITH (priority = 'P2')
            AS
            SELECT order_id, region_id, amount FROM raw_orders WHERE amount > 0;

            -- Intermediate branch 2 (also reads raw_orders -> shared root diamond!)
            CREATE FLOW TABLE branch_counts
              FRESHNESS = '5 minutes'
              REFRESH_MODE = AUTO
            AS
            SELECT region_id, COUNT(*) AS cnt FROM raw_orders GROUP BY region_id;

            -- Diamond sink joining both branches
            CREATE FLOW TABLE diamond_sink
              FRESHNESS = '30 seconds'
              REFRESH_MODE = AUTO
              WITH (priority = 'P0', consistent_root_cut = true)
            AS
            SELECT o.order_id, o.amount, c.cnt
            FROM branch_orders o JOIN branch_counts c ON o.region_id = c.region_id;
        "#;
        let models = parse_models_sql(sql).unwrap();
        assert_eq!(models.len(), 3);

        let mut catalog = BTreeMap::new();
        catalog.insert(
            "raw_orders".into(),
            TableCatalogState {
                current_snapshot_id: Some(105),
                ..Default::default()
            },
        );
        catalog.insert(
            "branch_orders".into(),
            TableCatalogState {
                current_snapshot_id: Some(201),
                upstream_watermarks: BTreeMap::from([("raw_orders".into(), 100)]),
                root_cut: BTreeMap::from([("raw_orders".into(), 100)]),
                ..Default::default()
            },
        );
        catalog.insert(
            "branch_counts".into(),
            TableCatalogState {
                current_snapshot_id: Some(301),
                upstream_watermarks: BTreeMap::from([("raw_orders".into(), 100)]),
                root_cut: BTreeMap::from([("raw_orders".into(), 100)]),
                ..Default::default()
            },
        );
        catalog.insert(
            "diamond_sink".into(),
            TableCatalogState {
                current_snapshot_id: Some(401),
                upstream_watermarks: BTreeMap::from([
                    ("branch_orders".into(), 201),
                    ("branch_counts".into(), 301),
                ]),
                root_cut: BTreeMap::from([("raw_orders".into(), 100)]),
                ..Default::default()
            },
        );

        let plan = build_cascade_plan(&["raw_orders"], &models, &catalog).unwrap();
        // Verify DOWNSTREAM lag + P0 priority inheritance
        assert_eq!(
            plan.policies["branch_orders"].effective_lag,
            Duration::from_secs(30)
        );
        assert_eq!(
            plan.policies["branch_orders"].effective_priority,
            PriorityTier::P0
        );
        assert!(plan.policies["branch_orders"].inherited_from_downstream);
        // Verify diamond shared root detection
        assert!(plan.policies["diamond_sink"].is_diamond_sink);
        assert_eq!(
            plan.policies["diamond_sink"].diamond_shared_roots,
            vec!["raw_orders"]
        );
        // Verify synchronized root cut across all 3 waves
        assert_eq!(
            plan.locked_root_cut,
            BTreeMap::from([("raw_orders".into(), 105)])
        );
        let sink_wave = plan
            .waves
            .iter()
            .find(|w| w.table == "diamond_sink")
            .unwrap();
        assert_eq!(sink_wave.mode.mode, CascadeMode::IncrementalDelta);
        assert_eq!(
            sink_wave.depends_on_waves,
            vec!["branch_orders", "branch_counts"]
        );
        assert!(sink_wave.sql.contains("UNION ALL"));
        assert!(sink_wave.sql.contains("${snap:branch_orders}"));
        assert!(sink_wave.sql.contains("${snap:branch_counts}"));

        // Execute end-to-end with InMemoryFlockExecutor and verify placeholder resolution!
        let orch = CascadeOrchestrator {
            executor: InMemoryFlockExecutor::default(),
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: Some("MOUNT iceberg AS lake;".into()),
        };
        let mut next_snap = 500i64;
        let executed = orch
            .execute_plan(&plan, |_table, _job, _lineage| {
                next_snap += 1;
                Ok(next_snap)
            })
            .unwrap();
        assert_eq!(executed.len(), 3);
        let submitted = orch.executor.submitted.lock().unwrap();
        assert_eq!(submitted.len(), 3);
        // The 3rd job (diamond_sink) must reference the newly committed snaps 501 and 502!
        assert!(submitted[2].sql.contains("501"));
        assert!(submitted[2].sql.contains("502"));
        assert!(!submitted[2].sql.contains("${snap:"));
        assert_eq!(submitted[2].tenant_id.as_deref(), Some("gooseflow-p0"));
    }

    #[test]
    fn upstream_full_replacement_isolated_via_snapshot_diff_or_threshold_degrade() {
        let sql = r#"
            CREATE FLOW TABLE downstream_filter
              FRESHNESS = '1 minute'
              REFRESH_MODE = AUTO
              WITH (full_fallback_ratio_pct = 50)
            AS
            SELECT id, total FROM upstream_dt WHERE total > 10;
        "#;
        let models = parse_models_sql(sql).unwrap();

        // Small upstream FULL replacement (15% changed) -> isolated via two-snapshot diff IVM!
        let mut cat_small = BTreeMap::new();
        cat_small.insert(
            "upstream_dt".into(),
            TableCatalogState {
                current_snapshot_id: Some(20),
                last_transition: UpstreamTransition::FullReplacement,
                estimated_change_pct: 15,
                ..Default::default()
            },
        );
        cat_small.insert(
            "downstream_filter".into(),
            TableCatalogState {
                current_snapshot_id: Some(10),
                upstream_watermarks: BTreeMap::from([("upstream_dt".into(), 19)]),
                ..Default::default()
            },
        );
        let plan_small = build_cascade_plan(&["upstream_dt"], &models, &cat_small).unwrap();
        assert_eq!(
            plan_small.waves[0].mode.mode,
            CascadeMode::IncrementalSnapshotDiff
        );
        assert!(
            plan_small.waves[0]
                .sql
                .contains("CAST(-1 AS BIGINT) AS __gf_zset_weight")
        );

        // Large upstream FULL replacement (80% changed >= 50%) -> cleanly degrades to FULL!
        cat_small
            .get_mut("upstream_dt")
            .unwrap()
            .estimated_change_pct = 80;
        let plan_big = build_cascade_plan(&["upstream_dt"], &models, &cat_small).unwrap();
        assert_eq!(plan_big.waves[0].mode.mode, CascadeMode::Full);
        assert!(plan_big.waves[0].sql.contains("AT (VERSION => 20)"));
    }

    #[test]
    fn http_flock_client_roundtrips_real_loopback_jobs_api() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            // 1. Accept POST /api/v1/jobs -> return 202 RUNNING
            let (mut s1, _) = listener.accept().unwrap();
            let req1 = read_http_request(&mut s1);
            assert!(req1.starts_with("POST /api/v1/jobs HTTP/1.1"));
            assert!(
                req1.contains("X-Goose-Tenant: gooseflow-p0"),
                "expected per-request tenant header, got: {req1}"
            );
            let body1 = r#"{"job_id":42,"state":"RUNNING","tenant_id":"gooseflow-p0"}"#;
            write_http_response(
                &mut s1,
                &format!(
                    "HTTP/1.1 202 Accepted\r\nx-GoOsE-Coordinator-ID: node-7\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body1}",
                    body1.len()
                ),
            );
            drop(s1);

            // 2. Accept GET /api/v1/jobs/42?wait_ms=... -> return 200 SUCCEEDED
            let (mut s2, _) = listener.accept().unwrap();
            let req2 = read_http_request(&mut s2);
            assert!(req2.contains("X-Goose-Coordinator-Id: node-7"));
            assert!(req2.contains("X-Goose-Tenant: gooseflow-p0"));
            assert!(req2.starts_with("GET /api/v1/jobs/42?wait_ms="));
            let body2 = r#"{"job_id":42,"state":"SUCCEEDED","tenant_id":"gooseflow-p0","total_rows":128,"wall_ms":12.5}"#;
            write_http_response(
                &mut s2,
                &format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body2}",
                    body2.len()
                ),
            );
        });

        let client =
            HttpFlockClient::new(FlockClientConfig::new(format!("http://{addr}"))).unwrap();
        let rec = client
            .submit_and_wait(&FlockJobRequest {
                sql: "SELECT 1".into(),
                tenant_id: Some("gooseflow-p0".into()),
                idempotency_key: Some("gf:test:1".into()),
                wait_ms: Some(1_000),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(rec.job_id, "42");
        assert_eq!(rec.state, FlockJobState::Succeeded);
        assert_eq!(rec.total_rows, 128);
        server.join().unwrap();
    }

    #[test]
    fn cascade_rejects_cycles_and_leaf_downstream_and_skips_compaction_only() {
        // 1. Cycle rejected
        let cycle_sql = r#"
            CREATE FLOW TABLE a FRESHNESS = '1 minute' AS SELECT * FROM b;
            CREATE FLOW TABLE b FRESHNESS = '1 minute' AS SELECT * FROM a;
        "#;
        let cycle_models = parse_models_sql(cycle_sql).unwrap();
        assert!(build_cascade_plan(&[], &cycle_models, &BTreeMap::new()).is_err());

        // 2. Leaf DOWNSTREAM without consumer rejected
        let leaf_sql = r#"
            CREATE FLOW TABLE leaf_dt FRESHNESS = DOWNSTREAM AS SELECT * FROM base_t;
        "#;
        let leaf_models = parse_models_sql(leaf_sql).unwrap();
        assert!(build_cascade_plan(&["base_t"], &leaf_models, &BTreeMap::new()).is_err());

        // 3. Compaction-only upstream transition produces NoOp (zero compute!) when backed by an
        //    explicit unbroken snapshot ancestry chain.
        let ok_sql = r#"
            CREATE FLOW TABLE filtered FRESHNESS = '1 minute' AS SELECT id FROM base_t WHERE id > 0;
        "#;
        let ok_models = parse_models_sql(ok_sql).unwrap();
        let mut cat = BTreeMap::new();
        cat.insert(
            "base_t".into(),
            TableCatalogState {
                current_snapshot_id: Some(11),
                last_transition: UpstreamTransition::CompactionOnly,
                snapshot_history: vec![
                    gooseflow_flock::cascade::SnapshotSummaryEntry {
                        snapshot_id: 10,
                        parent_snapshot_id: None,
                        transition: UpstreamTransition::IncrementalDelta,
                        estimated_change_pct: 100,
                        ..Default::default()
                    },
                    gooseflow_flock::cascade::SnapshotSummaryEntry {
                        snapshot_id: 11,
                        parent_snapshot_id: Some(10),
                        transition: UpstreamTransition::CompactionOnly,
                        estimated_change_pct: 0,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        );
        cat.insert(
            "filtered".into(),
            TableCatalogState {
                current_snapshot_id: Some(5),
                upstream_watermarks: BTreeMap::from([("base_t".into(), 10)]),
                ..Default::default()
            },
        );
        let plan = build_cascade_plan(&["base_t"], &ok_models, &cat).unwrap();
        assert_eq!(plan.waves[0].mode.mode, CascadeMode::NoOp);
    }

    #[test]
    fn bilinear_join_initial_refresh_avoids_double_count_and_preserves_utf8_and_aliases() {
        let sql = r#"
            CREATE FLOW TABLE joined_dt
              FRESHNESS = '1 minute'
            AS
              SELECT orders.id, users.name, '中文订单' AS label
              -- 中文注释不应被替换 orders
              FROM orders
              JOIN users ON orders.uid = users.id
              /* block comment with users */
              WHERE users.region = '北京';
        "#;
        let models = parse_models_sql(sql).unwrap();

        // 1. Existing target missing `users` watermark MUST safely degrade to FULL in
        //    `build_cascade_plan` (preventing duplicate rows from lost lineage), while direct
        //    `rewrite_refresh_sql` with `B_old = ∅` omits empty branch1 and preserves aliases +
        //    UTF-8.
        let mut init_cat = BTreeMap::new();
        init_cat.insert(
            "orders".into(),
            TableCatalogState {
                current_snapshot_id: Some(10),
                ..Default::default()
            },
        );
        init_cat.insert(
            "users".into(),
            TableCatalogState {
                current_snapshot_id: Some(20),
                ..Default::default()
            },
        );
        init_cat.insert(
            "joined_dt".into(),
            TableCatalogState {
                current_snapshot_id: Some(1),
                upstream_watermarks: BTreeMap::from([("orders".into(), 9)]),
                ..Default::default()
            },
        );
        let init_plan = build_cascade_plan(&["orders", "users"], &models, &init_cat).unwrap();
        assert_eq!(init_plan.waves[0].mode.mode, CascadeMode::Full);

        let init_sql = gooseflow_flock::cascade::rewrite_refresh_sql(
            &models[0],
            CascadeMode::IncrementalDelta,
            &[
                gooseflow_flock::cascade::SnapshotRef {
                    table: "orders".into(),
                    from_snapshot_id: Some(9),
                    to_snapshot_id: 10,
                    transition: UpstreamTransition::IncrementalDelta,
                    ..Default::default()
                },
                gooseflow_flock::cascade::SnapshotRef {
                    table: "users".into(),
                    from_snapshot_id: None,
                    to_snapshot_id: 20,
                    transition: UpstreamTransition::IncrementalDelta,
                    ..Default::default()
                },
            ],
            &[],
            Some(1),
        );
        assert!(
            !init_sql.contains("UNION ALL"),
            "initial bilinear join must omit empty branch1: {init_sql}"
        );
        assert!(init_sql.contains("orders AT (VERSION => 10)"), "{init_sql}");
        assert!(init_sql.contains("__gf_delta_1 AS users"), "{init_sql}");
        assert!(init_sql.contains("orders.uid = users.id"), "{init_sql}");
        assert!(init_sql.contains("'中文订单'"), "{init_sql}");
        assert!(init_sql.contains("'北京'"), "{init_sql}");
        assert!(
            init_sql.contains("/* block comment with users */"),
            "{init_sql}"
        );

        // Also verify `--` single-line SQL comments containing table names & UTF-8 are untouched
        // when a model's query_sql carries them directly.
        let mut raw_models = models.clone();
        raw_models[0].query_sql =
            "SELECT orders.id -- 中文注释 orders\nFROM orders JOIN users ON orders.uid = users.id"
                .into();
        let raw_plan = build_cascade_plan(&["orders", "users"], &raw_models, &init_cat).unwrap();
        assert!(
            raw_plan.waves[0].sql.contains("-- 中文注释 orders\n"),
            "{}",
            raw_plan.waves[0].sql
        );

        // 1b. Both upstreams missing prior watermark on existing target -> safe FULL (no double
        // count):
        let mut both_none_cat = init_cat.clone();
        both_none_cat.insert(
            "joined_dt".into(),
            TableCatalogState {
                current_snapshot_id: Some(1),
                upstream_watermarks: BTreeMap::new(),
                ..Default::default()
            },
        );
        let both_none_plan =
            build_cascade_plan(&["orders", "users"], &models, &both_none_cat).unwrap();
        assert_eq!(both_none_plan.waves[0].mode.mode, CascadeMode::Full);
        assert!(
            !both_none_plan.waves[0].sql.contains("UNION ALL"),
            "initial join with missing watermarks must not double count: {}",
            both_none_plan.waves[0].sql
        );

        // 2. Subsequent incremental refresh (both sides have prior watermarks): Emits both bilinear
        //    branches with preserved table aliases.
        let mut inc_cat = init_cat;
        inc_cat.insert(
            "joined_dt".into(),
            TableCatalogState {
                current_snapshot_id: Some(1),
                upstream_watermarks: BTreeMap::from([("orders".into(), 9), ("users".into(), 19)]),
                ..Default::default()
            },
        );
        let inc_plan = build_cascade_plan(&["orders", "users"], &models, &inc_cat).unwrap();
        let inc_sql = &inc_plan.waves[0].sql;
        assert!(inc_sql.contains("UNION ALL"), "{inc_sql}");
        assert!(inc_sql.contains("__gf_delta_0 AS orders"), "{inc_sql}");
        assert!(inc_sql.contains("users AT (VERSION => 19)"), "{inc_sql}");
        assert!(inc_sql.contains("__gf_delta_1 AS users"), "{inc_sql}");
        assert!(inc_sql.contains("orders AT (VERSION => 10)"), "{inc_sql}");
        assert!(
            inc_sql.contains("orders.__gf_zset_weight AS __gf_zset_weight"),
            "{inc_sql}"
        );
        assert!(
            inc_sql.contains("users.__gf_zset_weight AS __gf_zset_weight"),
            "{inc_sql}"
        );

        // 3. Explicit aliases and SELECT * / UNION ALL weight projection rules:
        let alias_sql = r#"
            CREATE FLOW TABLE aliased_join FRESHNESS = '1 minute' REFRESH_MODE = INCREMENTAL AS
            SELECT o.id, u.name FROM orders o JOIN users u ON o.uid = u.id;
            CREATE FLOW TABLE star_filter FRESHNESS = '1 minute' REFRESH_MODE = INCREMENTAL AS
            SELECT * FROM orders WHERE amt > 0;
            CREATE FLOW TABLE union_proj FRESHNESS = '1 minute' REFRESH_MODE = INCREMENTAL AS
            SELECT id FROM orders UNION ALL SELECT id FROM users;
        "#;
        let extra_models = parse_models_sql(alias_sql).unwrap();
        let mut extra_cat = BTreeMap::new();
        extra_cat.insert(
            "orders".into(),
            TableCatalogState {
                current_snapshot_id: Some(10),
                ..Default::default()
            },
        );
        extra_cat.insert(
            "users".into(),
            TableCatalogState {
                current_snapshot_id: Some(20),
                ..Default::default()
            },
        );
        for (dt, wms) in [
            (
                "aliased_join",
                BTreeMap::from([("orders".into(), 9), ("users".into(), 19)]),
            ),
            ("star_filter", BTreeMap::from([("orders".into(), 9)])),
            (
                "union_proj",
                BTreeMap::from([("orders".into(), 9), ("users".into(), 19)]),
            ),
        ] {
            extra_cat.insert(
                dt.into(),
                TableCatalogState {
                    current_snapshot_id: Some(1),
                    upstream_watermarks: wms,
                    ..Default::default()
                },
            );
        }
        let extra_plan =
            build_cascade_plan(&["orders", "users"], &extra_models, &extra_cat).unwrap();
        let aj = extra_plan
            .waves
            .iter()
            .find(|w| w.table == "aliased_join")
            .unwrap();
        assert!(
            aj.sql.contains("o.__gf_zset_weight AS __gf_zset_weight"),
            "{}",
            aj.sql
        );
        assert!(
            aj.sql.contains("u.__gf_zset_weight AS __gf_zset_weight"),
            "{}",
            aj.sql
        );
        let sf = extra_plan
            .waves
            .iter()
            .find(|w| w.table == "star_filter")
            .unwrap();
        assert!(
            !sf.sql.contains("*, __gf_zset_weight"),
            "SELECT * must not duplicate __gf_zset_weight: {}",
            sf.sql
        );
        let up = extra_plan
            .waves
            .iter()
            .find(|w| w.table == "union_proj")
            .unwrap();
        assert_eq!(
            up.sql.matches(", __gf_zset_weight FROM").count(),
            2,
            "both UNION ALL branches must project __gf_zset_weight: {}",
            up.sql
        );
    }

    #[test]
    fn http_flock_client_decodes_chunked_transfer_encoding() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let _ = read_http_request(&mut s);
            let p1 = r#"{"job_id":99,"state":"#;
            let p2 = r#""SUCCEEDED","total_rows":7,"wall_ms":3.25}"#;
            write_http_response(
                &mut s,
                &format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{p1}\r\n{:x};ext=1\r\n{p2}\r\n0\r\nX-Trailer: ok\r\n\r\n",
                    p1.len(),
                    p2.len()
                ),
            );
        });

        let client =
            HttpFlockClient::new(FlockClientConfig::new(format!("http://{addr}"))).unwrap();
        let rec = client.poll("99", 500, Some("gooseflow-p1")).unwrap();
        assert_eq!(rec.job_id, "99");
        assert_eq!(rec.state, FlockJobState::Succeeded);
        assert_eq!(rec.total_rows, 7);
        server.join().unwrap();
    }

    #[test]
    fn calibrated_auto_churn_crossover_switches_pure_append_at_20pct_and_delete_file_at_5pct() {
        let models = parse_models_sql(
            "CREATE FLOW TABLE clean_orders FRESHNESS = '1m' REFRESH_MODE = AUTO AS \
             SELECT id, amt FROM orders WHERE amt > 0;",
        )
        .unwrap();
        let qh = models[0].query_hash();
        let plan_for = |pct: u8, pure_append: bool, total_records: u64| {
            let cat = BTreeMap::from([
                (
                    "orders".to_owned(),
                    TableCatalogState {
                        current_snapshot_id: Some(2),
                        last_transition: UpstreamTransition::IncrementalDelta,
                        estimated_change_pct: pct,
                        snapshot_history: vec![
                            SnapshotSummaryEntry {
                                snapshot_id: 1,
                                parent_snapshot_id: None,
                                transition: UpstreamTransition::IncrementalDelta,
                                estimated_change_pct: 100,
                                is_pure_append: true,
                                total_records,
                            },
                            SnapshotSummaryEntry {
                                snapshot_id: 2,
                                parent_snapshot_id: Some(1),
                                transition: UpstreamTransition::IncrementalDelta,
                                estimated_change_pct: pct,
                                is_pure_append: pure_append,
                                total_records,
                            },
                        ],
                        ..Default::default()
                    },
                ),
                (
                    "clean_orders".to_owned(),
                    TableCatalogState {
                        current_snapshot_id: Some(10),
                        upstream_watermarks: BTreeMap::from([("orders".to_owned(), 1)]),
                        query_hash: Some(qh.clone()),
                        ..Default::default()
                    },
                ),
            ]);
            build_cascade_plan(&["orders"], &models, &cat)
                .unwrap()
                .waves[0]
                .mode
                .mode
        };

        // 1M-row pure append: < 20% stays IncrementalDelta, >= 20% switches to Full
        assert_eq!(plan_for(10, true, 1_000_000), CascadeMode::IncrementalDelta);
        assert_eq!(plan_for(20, true, 1_000_000), CascadeMode::Full);
        assert_eq!(plan_for(30, true, 1_000_000), CascadeMode::Full);

        // 1M-row MoR (non-pure-append): < 5% stays IncrementalDelta, >= 5% switches to Full
        assert_eq!(plan_for(4, false, 1_000_000), CascadeMode::IncrementalDelta);
        assert_eq!(plan_for(5, false, 1_000_000), CascadeMode::Full);

        // Small tables (< 10k rows) stay IncrementalDelta even at 30% churn
        assert_eq!(plan_for(30, true, 100), CascadeMode::IncrementalDelta);
    }

    #[test]
    fn two_snapshot_diff_projects_explicit_columns_and_guards_historical_schema()
    -> gooseflow_flock::Result<()> {
        use std::collections::BTreeSet;
        let models = parse_models_sql(
            "CREATE FLOW TABLE dst FRESHNESS='1s' AS SELECT k, SUM(v) AS s FROM src GROUP BY k;",
        )?;
        let qh = models[0].query_hash();
        let active = vec![
            (3, "extra".to_owned(), "\"int\"".to_owned(), false),
            (2, "v".to_owned(), "\"long\"".to_owned(), false),
            (1, "k".to_owned(), "\"int\"".to_owned(), false),
        ];
        // Compatible historical schema: columns reordered + old unreferenced column `obsolete`.
        let hist_compat = vec![
            (1, "k".to_owned(), "\"int\"".to_owned(), false),
            (2, "v".to_owned(), "\"long\"".to_owned(), false),
            (9, "obsolete".to_owned(), "\"string\"".to_owned(), false),
        ];
        let mut cat = BTreeMap::from([
            (
                "src".to_owned(),
                TableCatalogState {
                    current_snapshot_id: Some(2),
                    last_transition: UpstreamTransition::FullReplacement,
                    estimated_change_pct: 5,
                    schema_id: Some(1),
                    active_fields: active.clone(),
                    schema_columns: vec!["extra".into(), "v".into(), "k".into()],
                    all_snapshot_ids: BTreeSet::from([1, 2]),
                    schemas_by_id: BTreeMap::from([(0, hist_compat), (1, active.clone())]),
                    snapshot_schemas: BTreeMap::from([(1, 0), (2, 1)]),
                    ..Default::default()
                },
            ),
            (
                "dst".to_owned(),
                TableCatalogState {
                    current_snapshot_id: Some(10),
                    upstream_watermarks: BTreeMap::from([("src".to_owned(), 1)]),
                    query_hash: Some(qh.clone()),
                    ..Default::default()
                },
            ),
        ]);
        // Match effective_query_hash used by build_cascade_plan so query_changed is false.
        let eff_qh = effective_query_hash(&models[0], &cat)?;
        cat.get_mut("dst").unwrap().query_hash = Some(eff_qh.clone());

        let plan = build_cascade_plan(&["src"], &models, &cat)?;
        assert_eq!(
            plan.waves[0].mode.mode,
            CascadeMode::IncrementalSnapshotDiff
        );
        let sql = &plan.waves[0].sql;
        assert!(
            !sql.contains("SELECT *, CAST("),
            "two-snapshot UNION ALL must never use positional SELECT *: {sql}"
        );
        assert!(
            sql.contains("SELECT v, k, CAST(1 AS BIGINT)")
                && sql.contains("SELECT v, k, CAST(-1 AS BIGINT)"),
            "expected explicit projected column list in identical order: {sql}"
        );

        // Incompatible historical schema: referenced column `v` had different Iceberg field id.
        let hist_incompat = vec![
            (1, "k".to_owned(), "\"int\"".to_owned(), false),
            (99, "v".to_owned(), "\"long\"".to_owned(), false),
        ];
        cat.get_mut("src")
            .unwrap()
            .schemas_by_id
            .insert(0, hist_incompat);
        let degraded = build_cascade_plan(&["src"], &models, &cat)?;
        assert_eq!(degraded.waves[0].mode.mode, CascadeMode::Full);

        // Strict INCREMENTAL must fail closed on incompatible historical schema evolution.
        let strict_models = parse_models_sql(
            "CREATE FLOW TABLE dst REFRESH_MODE = INCREMENTAL FRESHNESS='1s' AS SELECT k, SUM(v) AS s FROM src GROUP BY k;",
        )?;
        let strict_qh = effective_query_hash(&strict_models[0], &cat)?;
        cat.get_mut("dst").unwrap().query_hash = Some(strict_qh);
        let err = build_cascade_plan(&["src"], &strict_models, &cat).unwrap_err();
        assert!(
            err.to_string().contains("changed projected column schema"),
            "unexpected error: {err}"
        );
        Ok(())
    }

    #[test]
    fn group_by_shadowing_alias_prefers_input_column_and_disables_lossy_algebraic_merge()
    -> gooseflow_flock::Result<()> {
        use std::collections::BTreeSet;
        for query in [
            "CREATE FLOW TABLE dst FRESHNESS='1s' AS SELECT ABS(k) AS k, SUM(v) AS s FROM src GROUP BY k;",
            "CREATE FLOW TABLE dst FRESHNESS='1s' AS SELECT amt / 10 AS amt, SUM(amt) AS s FROM src GROUP BY amt;",
        ] {
            let models = parse_models_sql(query)?;
            let cols = if query.contains("amt") {
                vec!["amt".to_owned()]
            } else {
                vec!["k".to_owned(), "v".to_owned()]
            };
            let cat = BTreeMap::from([
                (
                    "src".to_owned(),
                    TableCatalogState {
                        current_snapshot_id: Some(2),
                        last_transition: UpstreamTransition::IncrementalDelta,
                        estimated_change_pct: 5,
                        schema_columns: cols.clone(),
                        all_snapshot_ids: BTreeSet::from([1, 2]),
                        snapshot_history: vec![
                            SnapshotSummaryEntry {
                                snapshot_id: 1,
                                parent_snapshot_id: None,
                                transition: UpstreamTransition::IncrementalDelta,
                                estimated_change_pct: 100,
                                is_pure_append: true,
                                total_records: 10,
                            },
                            SnapshotSummaryEntry {
                                snapshot_id: 2,
                                parent_snapshot_id: Some(1),
                                transition: UpstreamTransition::IncrementalDelta,
                                estimated_change_pct: 5,
                                is_pure_append: true,
                                total_records: 20,
                            },
                        ],
                        ..Default::default()
                    },
                ),
                (
                    "dst".to_owned(),
                    TableCatalogState {
                        current_snapshot_id: Some(9),
                        upstream_watermarks: BTreeMap::from([("src".to_owned(), 1)]),
                        schema_columns: vec![cols[0].clone(), "s".into()],
                        query_hash: Some(models[0].query_hash()),
                        ..Default::default()
                    },
                ),
            ]);
            let plan = build_cascade_plan(&["src"], &models, &cat)?;
            let wave = &plan.waves[0];
            assert_eq!(wave.mode.mode, CascadeMode::IncrementalDelta);
            assert!(
                wave.algebraic_publish_sql.is_none(),
                "non-injective shadowed GROUP BY output alias must not use algebraic FULL OUTER JOIN merge"
            );
            let expected_key = format!("src.{}", cols[0]);
            assert!(
                wave.sql.contains(&format!("GROUP BY {expected_key}")),
                "expected qualified input column in GROUP BY, got:\n{}",
                wave.sql
            );
            assert!(
                !wave.sql.contains("GROUP BY ABS(k)") && !wave.sql.contains("GROUP BY amt / 10"),
                "GROUP BY must never rewrite shadowing alias into output expression:\n{}",
                wave.sql
            );
        }
        Ok(())
    }

    #[test]
    fn expired_watermark_degrades_auto_to_full_and_rejects_strict_incremental()
    -> gooseflow_flock::Result<()> {
        use std::collections::BTreeSet;

        use gooseflow_flock::catalog_state_from_iceberg_metadata;
        let auto_models = parse_models_sql(
            "CREATE FLOW TABLE dst FRESHNESS='1s' AS SELECT id, v FROM src WHERE v > 0;",
        )?;
        let strict_models = parse_models_sql(
            "CREATE FLOW TABLE dst REFRESH_MODE = INCREMENTAL FRESHNESS='1s' AS SELECT id, v FROM src WHERE v > 0;",
        )?;
        let mut cat = BTreeMap::from([
            (
                "src".to_owned(),
                TableCatalogState {
                    current_snapshot_id: Some(20),
                    last_transition: UpstreamTransition::IncrementalDelta,
                    estimated_change_pct: 2,
                    schema_columns: vec!["id".into(), "v".into()],
                    // Watermark snapshot 10 has been expired from metadata.
                    all_snapshot_ids: BTreeSet::from([15, 20]),
                    ..Default::default()
                },
            ),
            (
                "dst".to_owned(),
                TableCatalogState {
                    current_snapshot_id: Some(9),
                    upstream_watermarks: BTreeMap::from([("src".to_owned(), 10)]),
                    query_hash: Some(auto_models[0].query_hash()),
                    ..Default::default()
                },
            ),
        ]);
        let auto_plan = build_cascade_plan(&["src"], &auto_models, &cat)?;
        assert_eq!(auto_plan.waves[0].mode.mode, CascadeMode::Full);
        assert!(
            auto_plan.waves[0].mode.reason.contains("expired"),
            "unexpected reason: {}",
            auto_plan.waves[0].mode.reason
        );

        cat.get_mut("dst").unwrap().query_hash = Some(strict_models[0].query_hash());
        let err = build_cascade_plan(&["src"], &strict_models, &cat).unwrap_err();
        assert!(
            err.to_string().contains("expired"),
            "strict INCREMENTAL must reject expired watermark: {err}"
        );

        // Ancestor compaction recovery overlays property-backed lineage anchored to a
        // summary-carrying ancestor so watermark 51 does not regress back to 50.
        let meta = serde_json::json!({
            "format-version": 2,
            "table-uuid": "00000000-0000-0000-0000-000000000001",
            "location": "memory://lake/dst",
            "last-sequence-number": 2,
            "last-updated-ms": 2000,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {
                "gooseflow.lineage_snapshot_id": "100",
                "gooseflow.upstream_watermarks": "src=51",
                "gooseflow.root_cut": "src=51",
                "gooseflow.query_hash": "qh_v1"
            },
            "current-snapshot-id": 101,
            "snapshots": [
                {
                    "snapshot-id": 100,
                    "sequence-number": 1,
                    "timestamp-ms": 1000,
                    "manifest-list": "memory://lake/dst/m100.avro",
                    "summary": {
                        "operation": "overwrite",
                        "total-records": "10",
                        "gooseflow.upstream_watermarks": "src=50",
                        "gooseflow.root_cut": "src=50",
                        "gooseflow.query_hash": "qh_v1"
                    },
                    "schema-id": 0
                },
                {
                    "snapshot-id": 101,
                    "parent-snapshot-id": 100,
                    "sequence-number": 2,
                    "timestamp-ms": 2000,
                    "manifest-list": "memory://lake/dst/m101.avro",
                    "summary": {
                        "operation": "replace",
                        "total-records": "10"
                    },
                    "schema-id": 0
                }
            ]
        });
        let st = catalog_state_from_iceberg_metadata(&meta);
        assert_eq!(st.upstream_watermarks.get("src"), Some(&51));
        assert_eq!(st.all_snapshot_ids, BTreeSet::from([100, 101]));
        Ok(())
    }
}

mod sql_model_tests {
    use std::time::Duration;

    use gooseflow_flock::*;

    #[test]
    fn checks_preserve_expressions_and_reject_ambiguous_rules() -> Result<()> {
        let model = parse_flow_table(
            "CREATE FLOW TABLE t CHECK (positive: coalesce(cast(a AS int),0)>=1) ON FAILURE WARN ASSERT (b <> ');:') AS SELECT a,b FROM src",
        )?;
        assert_eq!(
            model.checks[0].predicate_sql,
            "coalesce(cast(a AS int),0)>=1"
        );
        assert_eq!(model.checks[0].on_failure, FailurePolicy::Warn);
        assert_eq!(model.checks[1].name, "assert_2");
        assert_eq!(model.checks[1].on_failure, FailurePolicy::Block);
        for bad in [
            "ASSERT ()",
            "CHECK (x)",
            "CHECK (: x)",
            "CHECK (x: a) CHECK (X: b)",
            "ASSERT (1;2)",
            "ASSERT (a) ON FAILURE IGNORE",
        ] {
            assert!(
                parse_flow_table(&format!("CREATE FLOW TABLE t {bad} AS SELECT a FROM src"))
                    .is_err()
            );
        }
        Ok(())
    }

    #[test]
    fn query_hash_changes_on_sql_or_check_edits_and_ignores_whitespace() -> Result<()> {
        let m1 = parse_flow_table(
            "CREATE FLOW TABLE t FRESHNESS = '30s' AS SELECT id, amt FROM orders;",
        )?;
        let m2 = parse_flow_table(
            "CREATE FLOW TABLE t FRESHNESS = '30 seconds' AS SELECT  id,\n  amt -- comment\nFROM orders;",
        )?;
        let m3 = parse_flow_table(
            "CREATE FLOW TABLE t FRESHNESS = '30s' AS SELECT id, amt FROM orders WHERE id = 1;",
        )?;
        let m4 = parse_flow_table(
            "CREATE FLOW TABLE t FRESHNESS = '30s' CHECK (pos: amt > 0) AS SELECT id, amt FROM orders;",
        )?;
        assert_eq!(
            m1.freshness,
            FreshnessSpec::Duration(Duration::from_secs(30))
        );
        assert_eq!(m1.freshness, m2.freshness);
        assert_eq!(m1.query_hash(), m2.query_hash());
        assert_ne!(m1.query_hash(), m3.query_hash());
        assert_ne!(m1.query_hash(), m4.query_hash());
        Ok(())
    }

    #[test]
    fn accepts_compact_freshness_initialize_clause_and_rejects_case_insensitive_duplicates() {
        let compact = parse_models_sql(
            "CREATE FLOW TABLE clean_orders FRESHNESS = '1m' INITIALIZE = ON_CREATE AS SELECT id FROM orders;
             CREATE FLOW TABLE hourly_rollup FRESHNESS = '2h' AS SELECT id FROM clean_orders;",
        )
        .unwrap();
        assert_eq!(
            compact[0].freshness,
            FreshnessSpec::Duration(Duration::from_secs(60))
        );
        assert_eq!(
            compact[1].freshness,
            FreshnessSpec::Duration(Duration::from_secs(7200))
        );

        let dup = parse_models_sql(
            "CREATE FLOW TABLE ft FRESHNESS = '30s' AS SELECT id FROM orders;
             CREATE FLOW TABLE FT FRESHNESS = '30s' AS SELECT id FROM orders;",
        );
        assert!(dup.is_err());
    }
}

mod sql_ast_tests {
    use gooseflow_flock::sql_ast::*;
    use gooseflow_flock::sql_model::QueryKind;

    #[test]
    fn rejects_invalid_and_non_select_sql() {
        for bad in [
            "BADSQL * FROM orders",
            "SELECT FROM orders",
            "SELECT id FROM orders WHERE (",
            "DELETE FROM orders",
            "INSERT INTO orders VALUES (1)",
            "UPDATE orders SET amt = 0",
            "DROP TABLE orders",
            "SELECT id FROM orders; DROP TABLE orders",
            "SELECT 'unterminated FROM orders",
            "SELECT /* unterminated FROM orders",
        ] {
            assert!(
                parse_select_query(bad).is_err(),
                "expected invalid SQL to be rejected: `{bad}`"
            );
        }
    }

    #[test]
    fn classifies_outer_joins_multiline_limit_and_multiplication_accurately() {
        let q_outer = parse_select_query(
            "SELECT o.id, d.amt FROM orders o LEFT OUTER JOIN dim d ON o.uid = d.uid",
        )
        .unwrap();
        let cap_outer = classify_query_ast(&q_outer);
        assert_eq!(cap_outer.kind, QueryKind::FullOnly);
        assert!(!cap_outer.incremental_supported);

        let q_limit =
            parse_select_query("SELECT id FROM orders ORDER BY id DESC\nLIMIT 1").unwrap();
        let cap_limit = classify_query_ast(&q_limit);
        assert_eq!(cap_limit.kind, QueryKind::FullOnly);
        assert!(!cap_limit.incremental_supported);

        let q_fetch = parse_select_query("SELECT id FROM orders FETCH FIRST 5 ROWS ONLY").unwrap();
        assert_eq!(classify_query_ast(&q_fetch).kind, QueryKind::FullOnly);

        let q_mul = parse_select_query("SELECT id, amt * 2 AS doubled FROM orders").unwrap();
        let cap_mul = classify_query_ast(&q_mul);
        assert_eq!(cap_mul.kind, QueryKind::SelectFilter);
        let SetExpr::Select(sel_mul) = &q_mul.body else {
            panic!("expected Select");
        };
        assert!(!select_core_projects_weight(sel_mul, Some("orders")));

        let q_qstar = parse_select_query("SELECT o.* FROM orders o").unwrap();
        let SetExpr::Select(sel_qstar) = &q_qstar.body else {
            panic!("expected Select");
        };
        assert!(select_core_projects_weight(sel_qstar, Some("o")));
    }

    #[test]
    fn classifies_linear_aggregates_vs_full_only_aggregates() {
        let q_lin = parse_select_query(
            "SELECT uid, COUNT(*) AS n, SUM(amt) AS total FROM orders GROUP BY uid",
        )
        .unwrap();
        assert_eq!(classify_query_ast(&q_lin).kind, QueryKind::LinearAggregate);

        for full in [
            "SELECT COUNT(*) FROM orders",
            "SELECT uid, AVG(amt) FROM orders GROUP BY uid",
            "SELECT uid, MIN(amt), MAX(amt) FROM orders GROUP BY uid",
            "SELECT uid, COUNT(DISTINCT amt) FROM orders GROUP BY uid",
            "SELECT uid, SUM(amt) FROM orders GROUP BY uid HAVING SUM(amt) > 10",
            "SELECT uid, SUM(amt) OVER (PARTITION BY uid) FROM orders",
        ] {
            let q = parse_select_query(full).unwrap();
            assert_eq!(
                classify_query_ast(&q).kind,
                QueryKind::FullOnly,
                "expected FullOnly for `{full}`"
            );
        }
    }
}

#[test]
fn legacy_job_defaults_to_gooseflow() {
    use gooseflow_flock::client::FlockJobRequest;
    let req: FlockJobRequest = serde_json::from_str(r#"{"sql":"SELECT 1"}"#).unwrap();
    assert_eq!(
        req.write_origin.as_ref().map(|v| v.managed.as_str()),
        Some("gooseflow")
    );
    assert_eq!(req.write_origin, FlockJobRequest::default().write_origin);
}

#[test]
fn active_schema_drives_hash_and_recompute_is_snapshot_scoped() -> gooseflow_flock::Result<()> {
    use gooseflow_flock::cascade::effective_query_hash;
    use gooseflow_flock::catalog_state_from_iceberg_metadata;
    use gooseflow_flock::parse_models_sql;
    use serde_json::json;
    let mut meta = json!({"current-schema-id":1,"current-snapshot-id":21,"properties":{"gooseflow.recompute_after_snapshot":"21","gooseflow.lineage_snapshot_id":"21","gooseflow.query_hash":"before"},"schemas":[{"schema-id":1,"fields":[{"id":1,"name":"id","type":"int"}]}]});
    let hash = |m: &serde_json::Value, projection: &str| {
        let model = parse_models_sql(&format!(
            "CREATE FLOW TABLE dt FRESHNESS='1s' AS SELECT {projection} FROM orders;"
        ))?;
        effective_query_hash(
            &model[0],
            &std::collections::BTreeMap::from([(
                "orders".into(),
                catalog_state_from_iceberg_metadata(m),
            )]),
        )
    };
    assert!(catalog_state_from_iceberg_metadata(&meta).force_full_recompute);
    let star = hash(&meta, "*")?;
    let id = hash(&meta, "id")?;
    meta.as_object_mut().unwrap().remove("current-schema-id");
    assert_eq!(hash(&meta, "id")?, id);
    meta["schemas"][0]["fields"][0]["required"] = json!(true);
    assert_ne!(hash(&meta, "id")?, id);
    meta["schemas"][0]["fields"][0]["required"] = json!(false);
    meta["schemas"][0]["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":2,"name":"amt","type":"double"}));
    assert_ne!(hash(&meta, "*")?, star);
    assert_eq!(hash(&meta, "id")?, id);
    assert!(catalog_state_from_iceberg_metadata(&meta).has_float_columns);
    meta["schemas"][0]["fields"][0]["type"] = json!("long");
    assert_ne!(hash(&meta, "id")?, id);
    meta["current-snapshot-id"] = json!(22);
    let next = catalog_state_from_iceberg_metadata(&meta);
    assert!(!next.force_full_recompute && next.query_hash.is_none());
    Ok(())
}

#[test]
fn untouched_multi_source_missing_schema_id_does_not_block_incremental()
-> gooseflow_flock::Result<()> {
    use std::collections::BTreeMap;
    use std::collections::BTreeSet;

    use gooseflow_flock::cascade::effective_query_hash;
    use gooseflow_flock::*;

    let models = parse_models_sql(
        "CREATE FLOW TABLE joined REFRESH_MODE = INCREMENTAL FRESHNESS = '30s' AS
         SELECT a.id, a.val, b.tag FROM src1 a INNER JOIN src2 b ON a.id = b.id;",
    )?;
    let s0 = vec![
        (1, "id".into(), "long".into(), true),
        (2, "val".into(), "long".into(), false),
    ];
    let mut s1 = s0.clone();
    s1.push((3, "extra".into(), "string".into(), false));
    let src1 = TableCatalogState {
        current_snapshot_id: Some(10),
        all_snapshot_ids: BTreeSet::from([10]),
        schemas_by_id: BTreeMap::from([(0, s0), (1, s1.clone())]),
        active_fields: s1,
        snapshot_schemas: BTreeMap::new(), // snapshot 10 omits schema-id
        ..Default::default()
    };
    let src2_fields = vec![
        (1, "id".into(), "long".into(), true),
        (2, "tag".into(), "string".into(), false),
    ];
    let src2 = TableCatalogState {
        current_snapshot_id: Some(21),
        all_snapshot_ids: BTreeSet::from([20, 21]),
        schemas_by_id: BTreeMap::from([(0, src2_fields.clone())]),
        active_fields: src2_fields,
        snapshot_schemas: BTreeMap::from([(20, 0), (21, 0)]),
        snapshot_history: vec![
            SnapshotSummaryEntry {
                snapshot_id: 20,
                parent_snapshot_id: None,
                transition: UpstreamTransition::IncrementalDelta,
                estimated_change_pct: 100,
                is_pure_append: true,
                total_records: 100,
            },
            SnapshotSummaryEntry {
                snapshot_id: 21,
                parent_snapshot_id: Some(20),
                transition: UpstreamTransition::IncrementalDelta,
                estimated_change_pct: 1,
                is_pure_append: true,
                total_records: 101,
            },
        ],
        ..Default::default()
    };
    let mut cat = BTreeMap::from([("src1".to_owned(), src1), ("src2".to_owned(), src2)]);
    let qh = effective_query_hash(&models[0], &cat)?;
    cat.insert(
        "joined".to_owned(),
        TableCatalogState {
            current_snapshot_id: Some(50),
            upstream_watermarks: BTreeMap::from([("src1".to_owned(), 10), ("src2".to_owned(), 20)]),
            query_hash: Some(qh),
            ..Default::default()
        },
    );
    let plan = build_cascade_plan(&["src1", "src2"], &models, &cat)?;
    assert_eq!(plan.waves.len(), 1);
    assert_eq!(plan.waves[0].mode.mode, CascadeMode::IncrementalDelta);
    Ok(())
}

mod geese45_tests {
    use std::collections::BTreeMap;
    use std::collections::BTreeSet;

    use gooseflow_flock::cascade::effective_query_hash;
    use gooseflow_flock::*;

    #[test]
    fn top_level_order_by_subquery_discovers_sources_pins_snapshots_and_degrades_full() -> Result<()>
    {
        let models = parse_models_sql(
            "CREATE FLOW TABLE ranked FRESHNESS = '1 minute' AS
         SELECT id, amt FROM orders
         ORDER BY (SELECT max(weight) FROM priorities WHERE priorities.id = orders.id) DESC;",
        )?;
        assert_eq!(models.len(), 1);
        let m = &models[0];
        let sources: BTreeSet<String> = m.source_names().into_iter().collect();
        assert!(
            sources.contains("orders") && sources.contains("priorities"),
            "ORDER BY subquery source must be discovered: {sources:?}"
        );
        assert!(
            !m.capability.incremental_supported,
            "ORDER BY subquery must degrade to FullOnly, got {:?}",
            m.capability
        );

        let cat = BTreeMap::from([
            (
                "orders".to_owned(),
                TableCatalogState {
                    current_snapshot_id: Some(11),
                    ..Default::default()
                },
            ),
            (
                "priorities".to_owned(),
                TableCatalogState {
                    current_snapshot_id: Some(22),
                    ..Default::default()
                },
            ),
        ]);
        let plan = build_cascade_plan(&["orders", "priorities"], &models, &cat)?;
        assert_eq!(plan.waves[0].mode.mode, CascadeMode::Full);
        assert!(
            plan.waves[0].sql.contains("orders AT (VERSION => 11)")
                && plan.waves[0].sql.contains("priorities AT (VERSION => 22)"),
            "ORDER BY subquery table must be snapshot-pinned: {}",
            plan.waves[0].sql
        );
        Ok(())
    }

    #[test]
    fn same_wave_upstream_add_column_degrades_downstream_select_star_to_full() -> Result<()> {
        let models = parse_models_sql(
            "CREATE FLOW TABLE mid FRESHNESS = '1 minute' AS SELECT * FROM orders;
         CREATE FLOW TABLE leaf FRESHNESS = '1 minute' AS SELECT * FROM mid;",
        )?;
        let old_fields = vec![
            (1, "id".to_owned(), "\"long\"".to_owned(), true),
            (2, "amt".to_owned(), "\"long\"".to_owned(), true),
        ];
        let new_fields = vec![
            (1, "id".to_owned(), "\"long\"".to_owned(), true),
            (2, "amt".to_owned(), "\"long\"".to_owned(), true),
            (3, "note".to_owned(), "\"string\"".to_owned(), false),
        ];

        let initial_cat = BTreeMap::from([
            (
                "orders".to_owned(),
                TableCatalogState {
                    current_snapshot_id: Some(10),
                    schema_id: Some(0),
                    active_fields: old_fields.clone(),
                    schema_columns: vec!["id".into(), "amt".into()],
                    ..Default::default()
                },
            ),
            (
                "mid".to_owned(),
                TableCatalogState {
                    current_snapshot_id: Some(20),
                    schema_id: Some(0),
                    active_fields: old_fields.clone(),
                    schema_columns: vec!["id".into(), "amt".into()],
                    ..Default::default()
                },
            ),
        ]);
        let mid_old_qh = effective_query_hash(&models[0], &initial_cat)?;
        let leaf_old_qh = effective_query_hash(&models[1], &initial_cat)?;

        // Upstream `orders` evolves schema to add `note` while `mid` and `leaf` still hold old
        // schemas.
        let evolved_cat = BTreeMap::from([
            (
                "orders".to_owned(),
                TableCatalogState {
                    current_snapshot_id: Some(11),
                    schema_id: Some(1),
                    active_fields: new_fields.clone(),
                    schema_columns: vec!["id".into(), "amt".into(), "note".into()],
                    all_snapshot_ids: BTreeSet::from([10, 11]),
                    snapshot_schemas: BTreeMap::from([(10, 0), (11, 1)]),
                    schemas_by_id: BTreeMap::from([(0, old_fields.clone()), (1, new_fields)]),
                    ..Default::default()
                },
            ),
            (
                "mid".to_owned(),
                TableCatalogState {
                    current_snapshot_id: Some(20),
                    upstream_watermarks: BTreeMap::from([("orders".into(), 10)]),
                    query_hash: Some(mid_old_qh),
                    schema_id: Some(0),
                    active_fields: old_fields.clone(),
                    schema_columns: vec!["id".into(), "amt".into()],
                    all_snapshot_ids: BTreeSet::from([20]),
                    ..Default::default()
                },
            ),
            (
                "leaf".to_owned(),
                TableCatalogState {
                    current_snapshot_id: Some(30),
                    upstream_watermarks: BTreeMap::from([("mid".into(), 20)]),
                    query_hash: Some(leaf_old_qh),
                    schema_id: Some(0),
                    active_fields: old_fields,
                    schema_columns: vec!["id".into(), "amt".into()],
                    all_snapshot_ids: BTreeSet::from([30]),
                    ..Default::default()
                },
            ),
        ]);

        let plan = build_cascade_plan(&["orders"], &models, &evolved_cat)?;
        assert_eq!(plan.waves[0].table, "mid");
        assert_eq!(plan.waves[0].mode.mode, CascadeMode::Full);
        assert_eq!(plan.waves[1].table, "leaf");
        assert_eq!(
            plan.waves[1].mode.mode,
            CascadeMode::Full,
            "downstream SELECT * must degrade to Full when upstream evolves schema in the same wave, got {:?} ({})",
            plan.waves[1].mode.mode,
            plan.waves[1].mode.reason
        );
        assert!(
            plan.waves[1]
                .sql
                .contains("SELECT * FROM mid AT (VERSION => ${snap:mid})"),
            "downstream SELECT * Full SQL must preserve wildcard projection: {}",
            plan.waves[1].sql
        );
        Ok(())
    }

    #[test]
    fn recreated_source_table_uuid_invalidates_watermark_even_with_same_snapshot_id() -> Result<()>
    {
        let models = parse_models_sql(
            "CREATE FLOW TABLE out_tbl FRESHNESS = '1 minute' AS SELECT id, amt FROM orders;",
        )?;
        let fields = vec![
            (1, "id".to_owned(), "\"long\"".to_owned(), true),
            (2, "amt".to_owned(), "\"long\"".to_owned(), true),
        ];
        let src_recreated = TableCatalogState {
            table_uuid: Some("22222222-2222-2222-2222-222222222222".to_owned()),
            current_snapshot_id: Some(10), // Same snapshot ID as prior watermark!
            schema_id: Some(0),
            active_fields: fields.clone(),
            schema_columns: vec!["id".into(), "amt".into()],
            all_snapshot_ids: BTreeSet::from([10]),
            ..Default::default()
        };
        let mut cat = BTreeMap::from([("orders".to_owned(), src_recreated)]);
        let qh = effective_query_hash(&models[0], &cat)?;
        cat.insert(
            "out_tbl".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(50),
                upstream_watermarks: BTreeMap::from([("orders".into(), 10)]),
                upstream_table_uuids: BTreeMap::from([(
                    "orders".into(),
                    "11111111-1111-1111-1111-111111111111".to_owned(),
                )]),
                query_hash: Some(qh),
                schema_id: Some(0),
                active_fields: fields,
                schema_columns: vec!["id".into(), "amt".into()],
                ..Default::default()
            },
        );

        let plan = build_cascade_plan(&["orders"], &models, &cat)?;
        assert_eq!(plan.waves[0].mode.mode, CascadeMode::Full);
        assert!(
            plan.waves[0].mode.reason.contains("table-uuid"),
            "expected table-uuid invalidation reason, got {}",
            plan.waves[0].mode.reason
        );
        assert_eq!(
            plan.waves[0]
                .upstream_table_uuids
                .get("orders")
                .map(String::as_str),
            Some("22222222-2222-2222-2222-222222222222")
        );

        // REFRESH_MODE = INCREMENTAL must fail closed when source table-uuid changed.
        let inc_models = parse_models_sql(
            "CREATE FLOW TABLE out_tbl FRESHNESS = '1 minute' REFRESH_MODE = INCREMENTAL AS SELECT id, amt FROM orders;",
        )?;
        let err = build_cascade_plan(&["orders"], &inc_models, &cat).unwrap_err();
        assert!(
            err.to_string().contains("table-uuid"),
            "unexpected err: {err}"
        );
        Ok(())
    }
}
