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

mod flock_cmd_tests {

    use std::io::Read;
    use std::io::Write;
    use std::net::Shutdown;
    use std::net::TcpListener;
    use std::net::TcpStream;
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::thread;
    use std::time::Duration;

    use gooseflow_cli::flock_cmd::*;
    use gooseflow_flock::Result as FlockResult;
    use gooseflow_flock::load_catalog_state_file;
    use gooseflow_flock::load_local_iceberg_metadata;
    use serde_json::Value;
    use serde_json::json;

    fn vec_str(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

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

    fn write_http_json_response(stream: &mut TcpStream, body: &str) {
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        stream.flush().unwrap();
        let _ = stream.shutdown(Shutdown::Write);
        let mut drain = [0u8; 64];
        while matches!(stream.read(&mut drain), Ok(n) if n > 0) {}
    }

    fn write_iceberg_metadata_version(
        table_dir: &Path,
        version: u64,
        snapshot_id: i64,
        timestamp_ms: i64,
    ) {
        let meta_dir = table_dir.join("metadata");
        std::fs::create_dir_all(&meta_dir).unwrap();
        let mut snapshots: Vec<Value> = Vec::new();
        let mut parent_id: Option<i64> = None;
        if let Ok(Some(prev)) = load_local_iceberg_metadata(table_dir) {
            parent_id = prev.get("current-snapshot-id").and_then(Value::as_i64);
            if let Some(arr) = prev.get("snapshots").and_then(Value::as_array) {
                snapshots.extend(arr.iter().cloned());
            }
        }
        let mut new_snap = json!({
            "snapshot-id": snapshot_id,
            "timestamp-ms": timestamp_ms,
            "summary": { "operation": "append" }
        });
        if let Some(pid) = parent_id {
            new_snap["parent-snapshot-id"] = json!(pid);
        }
        snapshots.push(new_snap);
        std::fs::write(
            meta_dir.join(format!("v{version}.metadata.json")),
            serde_json::to_vec(&json!({
                "format-version": 2,
                "current-snapshot-id": snapshot_id,
                "snapshots": snapshots
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(meta_dir.join("version-hint.text"), format!("{version}\n")).unwrap();
    }

    #[test]
    fn flock_cli_validate_plan_and_two_round_diamond_up_over_loopback() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        std::fs::write(
            models_dir.join("01_clean.sql"),
            "CREATE FLOW TABLE clean_orders FRESHNESS = DOWNSTREAM AS SELECT id, uid, amt FROM orders WHERE amt > 0;",
        )
        .unwrap();
        std::fs::write(
            models_dir.join("02_summary.sql"),
            "CREATE FLOW TABLE user_totals FRESHNESS = '30 seconds' AS SELECT uid, SUM(amt) AS total FROM clean_orders GROUP BY uid;",
        )
        .unwrap();
        let goosefile = dir.path().join("Goosefile");
        std::fs::write(&goosefile, "CATALOG lake TYPE ICEBERG;\n").unwrap();
        let state_path = dir.path().join("state.json");
        std::fs::write(
            &state_path,
            serde_json::to_vec_pretty(&json!({
                "orders": {
                    "current_snapshot_id": 10,
                    "last_transition": "IncrementalDelta"
                }
            }))
            .unwrap(),
        )
        .unwrap();

        // 1. Validate + dry-run plan without needing a live Flock server.
        let val = run_flock_cli(
            "validate",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--goosefile",
                goosefile.to_str().unwrap(),
            ]),
        )?;
        assert_eq!(val["valid"].as_bool(), Some(true));
        assert_eq!(val["models"].as_u64(), Some(2));
        assert_eq!(val["topo_order"], json!(["clean_orders", "user_totals"]));

        let dry = run_flock_cli(
            "up",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
                "--dry-run",
            ]),
        )?;
        assert_eq!(dry["dry_run"].as_bool(), Some(true));
        assert_eq!(dry["plan"]["waves"].as_array().map(Vec::len), Some(2));

        // 2. Live loopback mock Flock HTTP server (handles /api/v1/workspaces/validate + 2 direct
        //    CTAS waves).
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let captured_srv = Arc::clone(&captured);
        let dir_srv = dir.path().to_path_buf();
        let server = thread::spawn(move || {
            let mut next_snap = 500i64;
            for seq in 1..=3u64 {
                let (mut s, _) = listener.accept().unwrap();
                let req = read_http_request(&mut s);
                captured_srv.lock().unwrap().push(req.clone());
                let body = if req.starts_with("POST /api/v1/workspaces/validate") {
                    r#"{"valid":true,"declarations":1}"#.to_owned()
                } else if req.contains("CREATE OR REPLACE TABLE") {
                    next_snap += 1;
                    let tbl_name = if req.contains("CREATE OR REPLACE TABLE clean_orders") {
                        "clean_orders"
                    } else {
                        "user_totals"
                    };
                    let tbl_dir = dir_srv.join(tbl_name);
                    write_iceberg_metadata_version(&tbl_dir, 1, next_snap, 1_700_000_000_000);
                    serde_json::to_string(&json!({
                        "job_id": seq,
                        "state": "SUCCEEDED",
                        "total_rows": 42,
                        "wall_ms": 2.0,
                        "sink_summary": {
                            "target_path": tbl_dir.to_string_lossy(),
                            "snapshot_id": next_snap,
                            "rows_written": 42
                        }
                    }))
                    .unwrap()
                } else {
                    format!(
                        r#"{{"job_id":{seq},"state":"SUCCEEDED","total_rows":42,"wall_ms":4.5,"schema":[{{"name":"id"}},{{"name":"uid"}},{{"name":"amt"}}]}}"#
                    )
                };
                write_http_json_response(&mut s, &body);
            }
        });

        let endpoint = format!("http://{addr}");
        let remote_val = run_flock_cli(
            "validate",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--goosefile",
                goosefile.to_str().unwrap(),
                "--endpoint",
                &endpoint,
            ]),
        )?;
        assert_eq!(
            remote_val["workspace_validation"]["valid"].as_bool(),
            Some(true)
        );

        let live = run_flock_cli(
            "up",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--endpoint",
                &endpoint,
                "--goosefile",
                goosefile.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
            ]),
        )?;
        server.join().unwrap();

        assert_eq!(live["dry_run"].as_bool(), Some(false));
        assert_eq!(live["catalog_state_saved"].as_bool(), Some(true));
        let executed = live["executed"].as_array().unwrap();
        assert_eq!(executed.len(), 2);
        assert_eq!(executed[0]["table"].as_str(), Some("clean_orders"));
        assert_eq!(executed[1]["table"].as_str(), Some("user_totals"));

        // Verify Goosefile workspace was sent on direct CTAS jobs and second wave
        // substituted the concrete snapshot ID committed by wave 1!
        let reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 3);
        assert!(reqs[1].contains("CATALOG lake TYPE ICEBERG"));
        for req in &reqs[1..] {
            assert!(req.contains(r#""write_origin":"gooseflow""#));
        }
        assert!(reqs[1].contains("CREATE OR REPLACE TABLE clean_orders USING ICEBERG"));
        assert!(reqs[2].contains("CATALOG lake TYPE ICEBERG"));
        assert!(reqs[2].contains("CREATE OR REPLACE TABLE user_totals USING ICEBERG"));
        let snap1 = executed[0]["committed_snapshot_id"].as_i64().unwrap();
        assert_eq!(snap1, 501);
        assert!(
            reqs[2].contains(&format!("VERSION AS OF {snap1}")),
            "downstream wave must pin concrete upstream snapshot {snap1}: {}",
            reqs[2]
        );

        // 3. Second `plan` with persisted state must report NoOp for both tables!
        let plan2 = run_flock_cli(
            "plan",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
            ]),
        )?;
        assert_eq!(plan2["waves"][0]["mode"]["mode"].as_str(), Some("NoOp"));
        assert_eq!(plan2["waves"][1]["mode"]["mode"].as_str(), Some("NoOp"));
        Ok(())
    }

    #[test]
    fn flock_cli_plan_reads_real_iceberg_warehouse_snapshots() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let orders_dir = dir.path().join("orders");
        write_iceberg_metadata_version(&orders_dir, 1, 1001, 1_700_000_000_000);

        let cfg_path = dir.path().join("warehouse.json");
        std::fs::write(
            &cfg_path,
            serde_json::to_vec(&json!({
                "sources": { "orders": "orders" },
                "tables": []
            }))
            .unwrap(),
        )
        .unwrap();
        let model_path = dir.path().join("orders_dt.sql");
        std::fs::write(
            &model_path,
            "CREATE FLOW TABLE orders_dt FRESHNESS = '1 minute' AS SELECT id, amt FROM orders WHERE amt > 0;",
        )
        .unwrap();

        let planned = run_flock_cli(
            "plan",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--warehouse",
                cfg_path.to_str().unwrap(),
            ]),
        )?;
        let waves = planned["waves"].as_array().unwrap();
        assert_eq!(waves.len(), 1);
        assert_eq!(waves[0]["table"].as_str(), Some("orders_dt"));
        let pinned_snap = waves[0]["pinned_sources"][0]["to_snapshot_id"]
            .as_i64()
            .unwrap();
        assert_eq!(pinned_snap, 1001);
        Ok(())
    }

    #[test]
    fn flock_cli_warehouse_live_snapshot_overrides_stale_catalog_state() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let orders_dir = dir.path().join("orders");
        let snap1 = 2001i64;
        write_iceberg_metadata_version(&orders_dir, 1, snap1, 1_700_000_000_000);

        let cfg_path = dir.path().join("warehouse.json");
        std::fs::write(
            &cfg_path,
            serde_json::to_vec(&json!({
                "sources": { "orders": "orders" },
                "tables": []
            }))
            .unwrap(),
        )
        .unwrap();
        let model_path = dir.path().join("orders_dt.sql");
        std::fs::write(
            &model_path,
            "CREATE FLOW TABLE orders_dt FRESHNESS = '1 minute' AS SELECT id, amt FROM orders WHERE amt > 0;",
        )
        .unwrap();
        let state_path = dir.path().join("catalog_state.json");

        // Round 1: execute `up` against mock Flock server (single direct CTAS job) and persist
        // state.json + real Iceberg lineage metadata.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let dt_dir_srv = dir.path().join("orders_dt");
        let server_thread = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let req = read_http_request(&mut s);
            assert!(req.contains("CREATE OR REPLACE TABLE orders_dt USING ICEBERG"));
            write_iceberg_metadata_version(&dt_dir_srv, 1, 3001, 1_700_000_000_500);
            let body = serde_json::to_string(&json!({
                "job_id": 1,
                "state": "SUCCEEDED",
                "total_rows": 1,
                "wall_ms": 1.0,
                "sink_summary": {
                    "target_path": dt_dir_srv.to_string_lossy(),
                    "snapshot_id": 3001,
                    "rows_written": 1
                }
            }))
            .unwrap();
            write_http_json_response(&mut s, &body);
        });
        let up_res = run_flock_cli(
            "up",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--warehouse",
                cfg_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
                "--endpoint",
                &endpoint,
            ]),
        )?;
        server_thread.join().unwrap();
        assert_eq!(up_res["executed"].as_array().unwrap().len(), 1);

        // Immediately planning again with unchanged warehouse must be NoOp.
        let plan_noop = run_flock_cli(
            "plan",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--warehouse",
                cfg_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
            ]),
        )?;
        assert_eq!(plan_noop["waves"][0]["mode"]["mode"].as_str(), Some("NoOp"));

        // External Iceberg commit advances `orders` past the snapshot stored in state.json.
        let snap2 = 2002i64;
        write_iceberg_metadata_version(&orders_dir, 2, snap2, 1_700_000_060_000);

        // Round 2: live `--warehouse` snapshot must override stale `--catalog-state`.
        let plan_inc = run_flock_cli(
            "plan",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--warehouse",
                cfg_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
            ]),
        )?;
        assert_eq!(
            plan_inc["waves"][0]["mode"]["mode"].as_str(),
            Some("IncrementalDelta")
        );
        assert_eq!(
            plan_inc["waves"][0]["pinned_sources"][0]["from_snapshot_id"].as_i64(),
            Some(snap1)
        );
        assert_eq!(
            plan_inc["waves"][0]["pinned_sources"][0]["to_snapshot_id"].as_i64(),
            Some(snap2)
        );
        Ok(())
    }

    #[test]
    fn flock_cli_control_executes_once_then_stops_when_idle() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let model_path = dir.path().join("orders_dt.sql");
        std::fs::write(
            &model_path,
            "CREATE FLOW TABLE orders_dt FRESHNESS = '60 seconds' AS SELECT id, amt FROM orders WHERE amt > 0;",
        )
        .unwrap();
        let state_path = dir.path().join("state.json");
        std::fs::write(
            &state_path,
            serde_json::to_vec_pretty(&json!({
                "orders": { "current_snapshot_id": 42 }
            }))
            .unwrap(),
        )
        .unwrap();

        // Dry run works without --endpoint and mutates nothing.
        let dry = run_flock_cli(
            "control",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
                "--once",
                "--dry-run",
            ]),
        )?;
        assert_eq!(dry["dry_run"].as_bool(), Some(true));
        assert_eq!(
            dry["ticks"][0]["plan"]["due_waves"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );

        let config = dir.path().join("empty.toml");
        std::fs::write(&config, "[connections]\n").unwrap();
        let args = vec_str(&[
            model_path.to_str().unwrap(),
            "--catalog-state",
            state_path.to_str().unwrap(),
            "--once",
            "--client-config",
            config.to_str().unwrap(),
        ]);
        let err = run_flock_cli("control", &args).unwrap_err();
        assert!(err.to_string().contains("--endpoint"), "{err:?}");

        // Live control loop: tick 1 executes a single direct CTAS job, tick 2 sees NoOp and stops
        // via --stop-when-idle.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let req = read_http_request(&mut s);
            assert!(req.contains("CREATE OR REPLACE TABLE orders_dt USING ICEBERG"));
            write_http_json_response(
                &mut s,
                r#"{"job_id":7,"state":"SUCCEEDED","total_rows":10,"wall_ms":1.5,"sink_summary":{"snapshot_id":4001,"rows_written":10}}"#,
            );
        });

        let live = run_flock_cli(
            "control",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
                "--endpoint",
                &endpoint,
                "--max-ticks",
                "4",
                "--poll-interval-ms",
                "0",
                "--stop-when-idle",
            ]),
        )?;
        server.join().unwrap();
        let ticks = live["ticks"].as_array().unwrap();
        assert_eq!(ticks.len(), 2);
        assert_eq!(ticks[0]["wake_tier"], "L3FullRecompute");
        assert_eq!(ticks[1]["wake_tier"], "L0Idle");
        // Even a missing client config must be invisible when no job is due.
        std::fs::remove_file(config).unwrap();
        assert_eq!(
            run_flock_cli("control", &args)?["ticks"][0]["wake_tier"],
            "L0Idle"
        );
        assert_eq!(ticks[0]["executed"].as_array().map(Vec::len), Some(1));
        assert_eq!(ticks[1]["executed"].as_array().map(Vec::len), Some(0));
        assert_eq!(ticks[1]["plan"]["up_to_date"], json!(["orders_dt"]));
        Ok(())
    }
    #[test]
    fn operations_roundtrip_legacy_state_and_report_transitive_blockers() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("catalog_state.json");
        let sql = dir.path().join("tables.sql");
        std::fs::write(
            &sql,
            "CREATE FLOW TABLE a AS SELECT id FROM src;
        CREATE FLOW TABLE b AS SELECT id FROM a;
        CREATE FLOW TABLE c FRESHNESS = '10 seconds' AS SELECT id FROM b;
        CREATE FLOW TABLE other FRESHNESS = '10 seconds' AS SELECT id FROM src;",
        )
        .unwrap();
        std::fs::write(&path,r#"{"src":{"current_snapshot_id":1},"a":{"current_snapshot_id":2,"last_refresh_ms":1}}"#).unwrap();
        let command = |op: &str, args: &[&str]| {
            let mut params = vec![sql.to_str().unwrap().to_owned()];
            params.extend(vec_str(args));
            params.extend(vec_str(&["--catalog-state", path.to_str().unwrap()]));
            run_flock_cli(op, &params)
        };
        let initial = command("status", &[])?;
        assert_eq!(initial["tables"]["a"]["target_lag_ms"], 10000);
        assert_eq!(initial["tables"]["a"]["sla_breach"], true);
        assert!(initial["tables"]["a"]["blocker"].is_null());
        command("pause", &["a", "--reason", "scheduled maintenance"])?;
        command("recompute", &["a", "--cascade"])?;
        let status = command("status", &[])?;
        let tables = &status["tables"];
        assert_eq!(tables["a"]["pause_reason"], "scheduled maintenance");
        assert_eq!(tables["a"]["blocker"], "paused");
        assert_eq!(tables["c"]["blocker"], "upstream_paused");
        assert_eq!(tables["c"]["force_full_recompute"], true);
        assert_eq!(tables["other"]["force_full_recompute"], false);
        command("resume", &["a"])?;
        let saved = load_catalog_state_file(&path)?;
        assert_eq!(saved["a"].current_snapshot_id, Some(2));
        assert!(saved["a"].pause_reason.is_none() && saved["a"].force_full_recompute);
        assert!(command("pause", &["unknown"]).is_err());
        assert!(command("resume", &["a", "--cascade"]).is_err());
        assert!(command("recompute", &["src"]).is_err());
        assert_eq!(saved, load_catalog_state_file(&path)?);
        Ok(())
    }
    #[test]
    fn missing_audit_count_blocks_publication_and_is_visible_in_status() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let sql = dir.path().join("tables.sql");
        std::fs::write(
            &sql,
            "CREATE FLOW TABLE a CHECK (valid: id > 0) AS SELECT id FROM src;
          CREATE FLOW TABLE b FRESHNESS = '10 seconds' AS SELECT id FROM a;",
        )
        .unwrap();
        std::fs::write(&path, r#"{"src":{"current_snapshot_id":1}}"#).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            for (i, body) in [
                r#"{"job_id":"job_A","state":"SUCCEEDED","total_rows":7}"#,
                r#"{"job_id":"job_B","state":"SUCCEEDED"}"#,
            ]
            .iter()
            .enumerate()
            {
                let (mut socket, _) = listener.accept().unwrap();
                let raw_req = read_http_request(&mut socket);
                let (_, req_body) = raw_req.split_once("\r\n\r\n").unwrap();
                let request: Value = serde_json::from_str(req_body).unwrap();
                if i == 1 {
                    assert_eq!(request["inputs"]["gf_candidate"], "job_A");
                }
                write_http_json_response(&mut socket, body);
            }
        });
        let args = vec_str(&[
            sql.to_str().unwrap(),
            "--catalog-state",
            path.to_str().unwrap(),
        ]);
        let mut up = args.clone();
        up.extend(vec_str(&["--endpoint", &endpoint]));
        let result = run_flock_cli("up", &up)?;
        server.join().unwrap();
        assert_eq!(result["executed"][0]["blocker"], "quality_blocked");
        let status = run_flock_cli("status", &args)?;
        assert_eq!(status["tables"]["b"]["blocker"], "quality_blocked");
        let report = &status["tables"]["a"]["quality_gate"][0];
        assert!(report["violations"].is_null());
        assert!(report["reason"].as_str().unwrap().contains("total_rows"));
        let saved = load_catalog_state_file(&path)?;
        assert!(saved["a"].current_snapshot_id.is_none());
        assert!(!saved.contains_key("b"));
        Ok(())
    }

    #[test]
    fn cli_help_flag_validation_stale_warehouse_and_missing_source_rejection() -> FlockResult<()> {
        // 1. All 8 leaf subcommands provide non-empty help text
        for subcmd in [
            "validate",
            "plan",
            "up",
            "control",
            "status",
            "pause",
            "resume",
            "recompute",
        ] {
            let text = help_for_args(subcmd, &vec_str(&["--help"]));
            assert!(text.is_some(), "missing --help text for `flock {subcmd}`");
            assert!(text.unwrap().contains(&format!("flock {subcmd}")));
        }

        let dir = tempfile::tempdir().unwrap();
        let model_path = dir.path().join("m.sql");
        std::fs::write(
            &model_path,
            "CREATE FLOW TABLE dt FRESHNESS = '30 seconds' AS SELECT id FROM orders;",
        )
        .unwrap();

        // 2. Stray incompatible flags are rejected per subcommand
        assert!(
            run_flock_cli(
                "validate",
                &vec_str(&[model_path.to_str().unwrap(), "--force"])
            )
            .is_err()
        );
        assert!(
            run_flock_cli("plan", &vec_str(&[model_path.to_str().unwrap(), "--once"])).is_err()
        );
        assert!(
            run_flock_cli(
                "status",
                &vec_str(&[model_path.to_str().unwrap(), "--max-ticks", "3"])
            )
            .is_err()
        );

        // 3. Invalid SQL models are rejected during validate
        for bad_sql in [
            "CREATE FLOW TABLE dt FRESHNESS='1 second' AS BADSQL * FROM orders;",
            "CREATE FLOW TABLE dt FRESHNESS='1 second' AS SELECT FROM orders;",
            "CREATE FLOW TABLE dt FRESHNESS='1 second' AS SELECT id FROM orders WHERE (;",
            "CREATE FLOW TABLE dt FRESHNESS='1 second' AS DELETE FROM orders;",
        ] {
            let p = dir.path().join("bad.sql");
            std::fs::write(&p, bad_sql).unwrap();
            assert!(
                run_flock_cli("validate", &vec_str(&[p.to_str().unwrap()])).is_err(),
                "expected validate to reject `{bad_sql}`"
            );
        }

        // 4. Stale warehouse directory removed on disk invalidates cached state.json snapshot
        let orders_dir = dir.path().join("orders");
        write_iceberg_metadata_version(&orders_dir, 1, 55, 1_700_000_000_000);
        let cfg_path = dir.path().join("warehouse.json");
        std::fs::write(
            &cfg_path,
            serde_json::to_vec(&json!({ "sources": { "orders": "orders" }, "tables": [] }))
                .unwrap(),
        )
        .unwrap();
        let state_path = dir.path().join("state.json");
        std::fs::write(&state_path, r#"{"orders":{"current_snapshot_id":55}}"#).unwrap();
        std::fs::remove_dir_all(&orders_dir).unwrap();

        let plan = run_flock_cli(
            "plan",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--warehouse",
                cfg_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
            ]),
        )?;
        assert_eq!(
            plan["waves"][0]["blocker"].as_str(),
            Some("missing_source"),
            "removed warehouse source directory must invalidate cached snapshot"
        );

        // 5. `flock up` fails closed when all sources are missing (instead of silently exiting 0)
        let up_err = run_flock_cli(
            "up",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--warehouse",
                cfg_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
                "--endpoint",
                "http://127.0.0.1:1",
            ]),
        );
        assert!(up_err.is_err());
        Ok(())
    }
}

mod main_cli_tests {
    use gooseflow_cli::run_cli;
    use gooseflow_flock::FlockError;
    use gooseflow_flock::Result;
    use gooseflow_flock::error::ResultExt;

    #[test]
    fn cli_simulate_runs_offline_scenario() -> Result<()> {
        let dir = tempfile::tempdir().or_raise(|| FlockError::new("creating tempdir"))?;
        let path = dir.path().join("scenario.json");
        let payload = serde_json::json!({
            "config": {
                "horizon_ms": 30_000u64,
                "seed": 1u64,
                "workers": 2usize,
                "memory_credit_bytes": 1_073_741_824u64,
                "poll_ms": 1_000u64,
                "max_observation_age_ms": 10_000u64,
                "shed_at": null
            },
            "scenario": {
                "sources": [],
                "tables": [],
                "costs": {},
                "scale": {}
            }
        });
        std::fs::write(&path, serde_json::to_vec_pretty(&payload).unwrap())
            .or_raise(|| FlockError::new("writing scenario"))?;
        let out = run_cli("simulate", path.to_str().unwrap(), &[])?;
        assert!(out.is_object());
        Ok(())
    }

    #[test]
    fn cli_examples_are_valid_and_runnable() -> Result<()> {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let models = root.join("examples/models.sql");
        let goosefile = root.join("examples/Goosefile");
        let scenario = root.join("examples/scenario.json");

        let val = run_cli(
            "flock",
            "validate",
            &[
                models.to_string_lossy().into_owned(),
                "--goosefile".to_owned(),
                goosefile.to_string_lossy().into_owned(),
            ],
        )?;
        assert_eq!(val["valid"].as_bool(), Some(true));
        assert_eq!(val["models"].as_u64(), Some(3));

        let sim = run_cli("simulate", &scenario.to_string_lossy(), &[])?;
        assert!(sim.is_object());

        let s3_models = root.join("examples/iceberg-s3/models.sql");
        let s3_val = run_cli(
            "flock",
            "validate",
            &[s3_models.to_string_lossy().into_owned()],
        )?;
        assert_eq!(s3_val["valid"].as_bool(), Some(true));
        assert_eq!(s3_val["models"].as_u64(), Some(2));
        Ok(())
    }

    #[test]
    fn format_error_chain_preserves_nested_causes() {
        let dir = tempfile::tempdir().unwrap();
        let bad = dir.path().join("bad.sql");
        std::fs::write(
            &bad,
            "CREATE FLOW TABLE bad FRESHNESS = '10s' AS NOT VALID;",
        )
        .unwrap();
        let err = run_cli("flock", "validate", &[bad.to_string_lossy().into_owned()]).unwrap_err();
        let rendered = gooseflow_cli::format_error_chain(&err);
        assert!(
            rendered.contains("caused by:") && rendered.contains("SELECT"),
            "expected nested SQL cause in formatted error, got:\n{rendered}"
        );
    }
}

#[test]
fn validate_mixed_models_across_files() -> gooseflow_flock::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    std::fs::write(dir.path().join("a.sql"),"CREATE FLOW TABLE target FRESHNESS='1 minute' AS SELECT id FROM filtered; CREATE VIEW filtered AS SELECT id FROM src_view WHERE id > 0;").unwrap();
    std::fs::write(
        dir.path().join("b.sql"),
        "CREATE VIEW src_view AS SELECT id FROM orders;",
    )
    .unwrap();
    let args = [path];
    let res = gooseflow_cli::flock_cmd::run_flock_cli("validate", &args)?;
    assert_eq!(res["views"], serde_json::json!(["src_view", "filtered"]));
    assert_eq!(res["models"], 1);
    let state = dir.path().join("state.json");
    std::fs::write(&state, r#"{"orders":{"current_snapshot_id":42}}"#).unwrap();
    let plan = gooseflow_cli::flock_cmd::run_flock_cli(
        "plan",
        &[
            args[0].clone(),
            "--catalog-state".into(),
            state.to_string_lossy().into_owned(),
        ],
    )?;
    assert_eq!(plan["topological_order"], serde_json::json!(["target"]));
    let sql = plan["waves"][0]["sql"].as_str().unwrap();
    assert!(
        sql.contains("VERSION AS OF 42") && sql.contains("id > 0"),
        "{sql}"
    );
    std::fs::write(
        dir.path().join("c.sql"),
        "CREATE VIEW TARGET AS SELECT id FROM orders;",
    )
    .unwrap();
    assert!(gooseflow_cli::flock_cmd::run_flock_cli("validate", &args).is_err());
    Ok(())
}
