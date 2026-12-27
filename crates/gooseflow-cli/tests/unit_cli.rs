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

mod common;
fn workspace(root: &std::path::Path) -> std::path::PathBuf {
    let p = root.join("Goosefile.toml");
    std::fs::write(
        &p,
        "[catalogs.lake]\ntype='iceberg'\nuri='.'\nread_only=false",
    )
    .unwrap();
    p
}
mod flock_cmd_tests {

    use std::io::Read;
    use std::io::Write;
    use std::net::Shutdown;
    use std::net::TcpListener;
    use std::net::TcpStream;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::thread;
    use std::time::Duration;

    use gooseflow_cli::flock_cmd::*;
    use gooseflow_flock::Result as FlockResult;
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
        let goosefile = crate::workspace(dir.path());
        crate::common::seed(dir.path(), "orders", 10, None);

        // 1. Validate + dry-run plan without needing a live Flock server.
        let val = run_flock_cli(
            "validate",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--workspace",
                goosefile.to_str().unwrap(),
            ]),
        )?;
        assert_eq!(val["valid"].as_bool(), Some(true));
        assert_eq!(val["models"].as_u64(), Some(2));
        assert_eq!(
            val["topo_order"],
            json!(["lake.default.clean_orders", "lake.default.user_totals"])
        );

        let dry = run_flock_cli(
            "up",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--workspace",
                goosefile.to_str().unwrap(),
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
            for seq in 1..=2u64 {
                let (mut s, _) = listener.accept().unwrap();
                let req = read_http_request(&mut s);
                captured_srv.lock().unwrap().push(req.clone());
                let body = if req.starts_with("POST /api/v1/workspaces/validate") {
                    r#"{"valid":true,"declarations":1}"#.to_owned()
                } else if req.contains("CREATE OR REPLACE TABLE") {
                    next_snap += 1;
                    let tbl_name = if req
                        .contains("CREATE OR REPLACE TABLE lake.\\\"default\\\".clean_orders")
                    {
                        "clean_orders"
                    } else {
                        "user_totals"
                    };
                    let tbl_dir = dir_srv.join(tbl_name);
                    crate::common::seed(&dir_srv, tbl_name, next_snap, Some(&req));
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
                "--workspace",
                goosefile.to_str().unwrap(),
                "--endpoint",
                &endpoint,
            ]),
        )?;
        assert_eq!(remote_val["valid"].as_bool(), Some(true));

        let live = run_flock_cli(
            "up",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--endpoint",
                &endpoint,
                "--workspace",
                goosefile.to_str().unwrap(),
            ]),
        )?;
        server.join().unwrap();

        assert_eq!(live["dry_run"].as_bool(), Some(false));
        let executed = live["executed"].as_array().unwrap();
        assert_eq!(executed.len(), 2);
        assert_eq!(
            executed[0]["table"].as_str(),
            Some("lake.default.clean_orders")
        );
        assert_eq!(
            executed[1]["table"].as_str(),
            Some("lake.default.user_totals")
        );

        // Verify Goosefile workspace was omitted on direct CTAS jobs and second wave
        // substituted the concrete snapshot ID committed by wave 1!
        let reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        assert!(!reqs[0].contains("CATALOG lake TYPE ICEBERG"));
        for req in &reqs[..] {
            assert!(req.contains(r#""write_origin":{"managed":"gooseflow"}"#));
        }
        assert!(reqs[0].contains(
            "CREATE OR REPLACE TABLE lake.\\\"default\\\".clean_orders USING ICEBERG WITH"
        ));
        assert!(!reqs[1].contains("CATALOG lake TYPE ICEBERG"));
        assert!(reqs[1].contains(
            "CREATE OR REPLACE TABLE lake.\\\"default\\\".user_totals USING ICEBERG WITH"
        ));
        let snap1 = executed[0]["committed_snapshot_id"].as_i64().unwrap();
        assert_eq!(snap1, 501);
        assert!(
            reqs[1].contains(&format!("AT (VERSION => {snap1})")),
            "downstream wave must pin concrete upstream snapshot {snap1}: {}",
            reqs[1]
        );

        // 3. Second `plan` with persisted state must report NoOp for both tables!
        let plan2 = run_flock_cli(
            "plan",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--workspace",
                goosefile.to_str().unwrap(),
            ]),
        )?;
        assert_eq!(plan2["waves"][0]["mode"]["mode"].as_str(), Some("NoOp"));
        assert_eq!(plan2["waves"][1]["mode"]["mode"].as_str(), Some("NoOp"));
        Ok(())
    }

    #[test]
    fn flock_cli_plan_reads_real_iceberg_warehouse_snapshots() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        crate::common::seed(dir.path(), "orders", 1001, None);

        let cfg_path = dir.path().join("Goosefile.toml");
        std::fs::write(
            &cfg_path,
            r#"[catalogs.lake]
type="iceberg"
uri="."
read_only=false
[tables.orders]
uri="orders"
format="iceberg"
read_only=false
"#,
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
                "--workspace",
                cfg_path.to_str().unwrap(),
            ]),
        )?;
        let waves = planned["waves"].as_array().unwrap();
        assert_eq!(waves.len(), 1);
        assert_eq!(waves[0]["table"].as_str(), Some("lake.default.orders_dt"));
        let pinned_snap = waves[0]["pinned_sources"][0]["to_snapshot_id"]
            .as_i64()
            .unwrap();
        assert_eq!(pinned_snap, 1001);
        Ok(())
    }

    #[test]
    fn flock_cli_warehouse_live_snapshot_overrides_stale_catalog_state() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let snap1 = 2001i64;
        crate::common::seed(dir.path(), "orders", snap1, None);

        let cfg_path = dir.path().join("Goosefile.toml");
        std::fs::write(
            &cfg_path,
            r#"[catalogs.lake]
type="iceberg"
uri="."
read_only=false
[tables.orders]
uri="orders"
format="iceberg"
read_only=false
"#,
        )
        .unwrap();
        let model_path = dir.path().join("orders_dt.sql");
        std::fs::write(
            &model_path,
            "CREATE FLOW TABLE orders_dt FRESHNESS = '1 minute' AS SELECT id, amt FROM orders WHERE amt > 0;",
        )
        .unwrap();

        // Round 1: execute `up` against mock Flock server (single direct CTAS job) and persist
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let dt_dir_srv = dir.path().join("orders_dt");
        let server_thread = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let req = read_http_request(&mut s);
            assert!(req.contains(
                "CREATE OR REPLACE TABLE lake.\\\"default\\\".orders_dt USING ICEBERG WITH"
            ));
            crate::common::seed(dt_dir_srv.parent().unwrap(), "orders_dt", 3001, Some(&req));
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
                "--workspace",
                cfg_path.to_str().unwrap(),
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
                "--workspace",
                cfg_path.to_str().unwrap(),
            ]),
        )?;
        assert_eq!(plan_noop["waves"][0]["mode"]["mode"].as_str(), Some("NoOp"));

        // External Iceberg commit advances `orders` past the snapshot recorded by the target.
        let snap2 = 2002i64;
        crate::common::seed(dir.path(), "orders", snap2, None);

        // Round 2: live `--workspace` snapshot must override stale `--workspace`.
        let plan_inc = run_flock_cli(
            "plan",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--workspace",
                cfg_path.to_str().unwrap(),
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
        let state_path = crate::workspace(dir.path());
        crate::common::seed(dir.path(), "orders", 42, None);

        // Dry run works without --endpoint and mutates nothing.
        let dry = run_flock_cli(
            "up",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--workspace",
                state_path.to_str().unwrap(),
                "--watch",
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
            "--workspace",
            state_path.to_str().unwrap(),
            "--watch",
            "--once",
        ]);

        // Live control loop: tick 1 executes a single direct CTAS job, tick 2 sees NoOp and stops
        // via --stop-when-idle.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let root = dir.path().to_owned();
        let server = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let req = read_http_request(&mut s);
            assert!(req.contains(
                "CREATE OR REPLACE TABLE lake.\\\"default\\\".orders_dt USING ICEBERG WITH"
            ));
            crate::common::seed(&root, "orders_dt", 4001, Some(&req));
            write_http_json_response(
                &mut s,
                r#"{"job_id":7,"state":"SUCCEEDED","total_rows":10,"wall_ms":1.5,"sink_summary":{"snapshot_id":4001,"rows_written":10}}"#,
            );
        });

        let live = run_flock_cli(
            "up",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--workspace",
                state_path.to_str().unwrap(),
                "--endpoint",
                &endpoint,
                "--watch",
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
            run_flock_cli("up", &args)?["ticks"][0]["wake_tier"],
            "L0Idle"
        );
        assert_eq!(ticks[0]["executed"].as_array().map(Vec::len), Some(1));
        assert_eq!(ticks[1]["executed"].as_array().map(Vec::len), Some(0));
        assert_eq!(
            ticks[1]["plan"]["up_to_date"],
            json!(["lake.default.orders_dt"])
        );
        Ok(())
    }
    #[test]
    fn operations_roundtrip_catalog_properties_and_report_transitive_blockers() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("Goosefile.toml");
        std::fs::write(&path,"[defaults]\ncatalog='curated.default'\n[catalogs.raw]\ntype='iceberg'\nuri='raw'\nread_only=true\n[catalogs.curated]\ntype='iceberg'\nuri='curated'\nread_only=false").unwrap();
        let sql = dir.path().join("tables.sql");
        std::fs::write(
            &sql,
            "CREATE FLOW TABLE a AS SELECT id FROM raw.default.src;
        CREATE FLOW TABLE b AS SELECT id FROM a;
        CREATE FLOW TABLE c FRESHNESS = '10 seconds' AS SELECT id FROM b;
        CREATE FLOW TABLE other FRESHNESS = '10 seconds' AS SELECT id FROM raw.default.src;",
        )
        .unwrap();
        crate::common::seed(&dir.path().join("raw"), "src", 1, None);
        for name in ["a", "b", "c", "other"] {
            crate::common::seed(&dir.path().join("curated"), name, 2, None);
        }
        let command = |op: &str, args: &[&str]| {
            let mut params = vec![sql.to_str().unwrap().to_owned()];
            params.extend(vec_str(args));
            params.extend(vec_str(&["--workspace", path.to_str().unwrap()]));
            run_flock_cli(op, &params)
        };
        let initial = command("status", &[])?;
        assert_eq!(
            initial["tables"]["curated.default.a"]["target_lag_ms"],
            10000
        );
        assert_eq!(initial["tables"]["curated.default.a"]["sla_breach"], true);
        assert!(initial["tables"]["curated.default.a"]["blocker"].is_null());
        command("pause", &["a", "--reason", "scheduled maintenance"])?;
        command("recompute", &["a", "--cascade"])?;
        let status = command("status", &[])?;
        let tables = &status["tables"];
        assert_eq!(
            tables["curated.default.a"]["pause_reason"],
            "scheduled maintenance"
        );
        assert_eq!(tables["curated.default.a"]["blocker"], "paused");
        assert_eq!(tables["curated.default.c"]["blocker"], "upstream_paused");
        assert_eq!(tables["curated.default.c"]["force_full_recompute"], true);
        assert_eq!(
            tables["curated.default.other"]["force_full_recompute"],
            false
        );
        command("resume", &["a"])?;
        let saved = command("status", &[])?;
        assert!(saved["tables"]["curated.default.a"]["pause_reason"].is_null());
        assert!(
            dir.path()
                .join("curated/_catalog/tables/default/.a.json.lock")
                .exists()
        );
        assert!(command("pause", &["unknown"]).is_err());
        assert!(command("resume", &["a", "--cascade"]).is_err());
        assert!(command("recompute", &["src"]).is_err());
        Ok(())
    }
    #[test]
    fn missing_audit_count_blocks_publication_and_is_visible_in_status() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let path = crate::workspace(dir.path());
        let sql = dir.path().join("tables.sql");
        std::fs::write(
            &sql,
            "CREATE FLOW TABLE a CHECK (valid: id > 0) AS SELECT id FROM src;
          CREATE FLOW TABLE b FRESHNESS = '10 seconds' AS SELECT id FROM a;",
        )
        .unwrap();
        crate::common::seed(dir.path(), "src", 1, None);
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
        let args = vec_str(&[sql.to_str().unwrap(), "--workspace", path.to_str().unwrap()]);
        let mut up = args.clone();
        up.extend(vec_str(&["--endpoint", &endpoint]));
        let result = run_flock_cli("up", &up)?;
        server.join().unwrap();
        assert_eq!(result["executed"][0]["blocker"], "quality_blocked");
        let status = run_flock_cli("status", &args)?;
        assert!(status["tables"]["lake.default.a"]["current_snapshot_id"].is_null());
        assert_eq!(
            status["tables"]["lake.default.a"]["blocker"],
            "quality_blocked"
        );
        assert_eq!(
            status["tables"]["lake.default.a"]["error"],
            "quality_blocked"
        );
        assert!(
            status["tables"]["lake.default.a"]["quality_gate"]
                .as_array()
                .is_some_and(|gates| !gates.is_empty()),
            "persisted quality_gate diagnostics must be visible in `status`: {status}"
        );
        assert_eq!(
            status["tables"]["lake.default.b"]["blocker"],
            "quality_blocked"
        );
        Ok(())
    }

    #[test]
    fn cli_help_flag_validation_stale_warehouse_and_missing_source_rejection() -> FlockResult<()> {
        // 1. All 8 leaf subcommands provide non-empty help text
        for subcmd in [
            "validate",
            "plan",
            "up",
            "status",
            "pause",
            "resume",
            "recompute",
        ] {
            assert!(FLOCK_HELP.contains(subcmd));
        }
        // Help leads with standard SQL models and labels ScopeQL as Experimental.
        for needle in [
            "AS\n    SELECT id, uid, amt FROM orders",
            "AT (VERSION => <snapshot_id>)",
            "ScopeQL bodies (FROM orders WHERE ... SELECT ...) are Experimental",
        ] {
            assert!(FLOCK_HELP.contains(needle), "help is missing `{needle}`");
        }
        assert!(!FLOCK_HELP.contains("AS OF"));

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

        // Removing the catalog pointer invalidates the source.
        crate::common::seed(dir.path(), "orders", 55, None);
        let cfg_path = dir.path().join("Goosefile.toml");
        std::fs::write(
            &cfg_path,
            r#"[catalogs.lake]
type="iceberg"
uri="."
read_only=false
[tables.orders]
uri="orders"
format="iceberg"
read_only=false
"#,
        )
        .unwrap();
        std::fs::remove_file(dir.path().join("_catalog/tables/default/orders.json")).unwrap();

        let plan = run_flock_cli(
            "plan",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--workspace",
                cfg_path.to_str().unwrap(),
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
                "--workspace",
                cfg_path.to_str().unwrap(),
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
        let goosefile = root.join("examples/Goosefile.toml");
        let scenario = root.join("examples/scenario.json");

        let val = run_cli(
            "validate",
            &models.to_string_lossy(),
            &[
                "--workspace".to_owned(),
                goosefile.to_string_lossy().into_owned(),
            ],
        )?;
        assert_eq!(val["valid"].as_bool(), Some(true));
        assert_eq!(val["models"].as_u64(), Some(3));

        let sim = run_cli("simulate", &scenario.to_string_lossy(), &[])?;
        assert!(sim.is_object());

        let s3_models = root.join("examples/iceberg-s3/models.sql");
        let s3_val = run_cli("validate", &s3_models.to_string_lossy(), &[])?;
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
        let err = run_cli("validate", &bad.to_string_lossy(), &[]).unwrap_err();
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
    let state = workspace(dir.path());
    common::seed(dir.path(), "orders", 42, None);
    let plan = gooseflow_cli::flock_cmd::run_flock_cli(
        "plan",
        &[
            args[0].clone(),
            "--workspace".into(),
            state.to_string_lossy().into_owned(),
        ],
    )?;
    assert_eq!(
        plan["topological_order"],
        serde_json::json!(["lake.default.target"])
    );
    let sql = plan["waves"][0]["sql"].as_str().unwrap();
    assert!(
        sql.contains("AT (VERSION => 42)") && sql.contains("id > 0"),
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

#[test]
fn external_control_state_zero_metadata_churn_state_uri_recompute_clear_and_legacy_fallback()
-> gooseflow_flock::Result<()> {
    use std::net::TcpListener;
    use std::process::Command;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::thread;

    use goose_iceberg_catalog::WriteOrigin;
    use goose_iceberg_catalog::s3_cas::Namespace;
    use goose_iceberg_catalog::s3_cas::TableIdent;
    use goose_iceberg_spec::TableMetadata;
    use gooseflow_cli::flock_cmd::run_flock_cli;
    use gooseflow_flock::S3CasWarehouse;
    use gooseflow_flock::control_record_key;
    use gooseflow_flock::encode_control_table_name;
    use serde_json::Value;
    use serde_json::json;

    // 1. Bijective percent-encoding and negative URI / table-name guards.
    assert!(encode_control_table_name("   ").is_err());
    assert!(control_record_key("  ", "lake.default.a").is_err());
    assert_ne!(
        encode_control_table_name("lake.ns.a b")?,
        encode_control_table_name("lake.ns.a%20b")?
    );
    let escaped = encode_control_table_name(".hidden/ns..tbl%1")?;
    assert!(!escaped.starts_with('.') && !escaped.contains('/'));
    assert_eq!(
        control_record_key("s3://bucket/wh/_gooseflow/", "lake.my ns/orders")?,
        "s3://bucket/wh/_gooseflow/control/lake.my%20ns%2Forders.json"
    );

    let dir = tempfile::tempdir().unwrap();
    let raw_dir = dir.path().join("raw");
    let curated_dir = dir.path().join("curated");
    let gf = dir.path().join("Goosefile.toml");
    std::fs::write(
        &gf,
        "[defaults]\ncatalog = 'curated.default'\n\
         [catalogs.raw]\ntype = 'iceberg'\nuri = 'raw'\nread_only = true\n\
         [catalogs.curated]\ntype = 'iceberg'\nuri = 'curated'\nread_only = false\n",
    )
    .unwrap();
    let sql = dir.path().join("models.sql");
    std::fs::write(
        &sql,
        "CREATE FLOW TABLE a FRESHNESS = '60 seconds' AS SELECT id, amt, uid FROM raw.default.src;\n\
         CREATE FLOW TABLE b FRESHNESS = '60 seconds' AS SELECT id, amt, uid FROM a;\n",
    )
    .unwrap();

    common::seed(&raw_dir, "src", 10, None);
    common::seed(&curated_dir, "a", 20, None);
    common::seed(&curated_dir, "b", 30, None);

    let wh = S3CasWarehouse::local(&curated_dir, "curated", "default")?;
    let ident_a = TableIdent::new(Namespace::single("default").unwrap(), "a").unwrap();
    let ident_b = TableIdent::new(Namespace::single("default").unwrap(), "b").unwrap();

    let count_metadata_files = |ident: &TableIdent| -> usize {
        let loc = wh.catalog().default_table_location(ident).unwrap();
        wh.catalog()
            .store()
            .list_prefix(&format!("{}/metadata/", loc.trim_end_matches('/')))
            .unwrap()
            .into_iter()
            .filter(|k| k.ends_with(".metadata.json"))
            .count()
    };

    let a_before = wh.catalog().load_table(&ident_a).unwrap();
    let b_before = wh.catalog().load_table(&ident_b).unwrap();
    let a_meta_files_before = count_metadata_files(&ident_a);
    let b_meta_files_before = count_metadata_files(&ident_b);

    // Reject empty or unsupported `--state-uri` schemes fail-closed.
    for bad_uri in ["", "   ", "http://127.0.0.1:9999/state"] {
        assert!(
            run_flock_cli(
                "pause",
                &[
                    sql.to_str().unwrap().into(),
                    "a".into(),
                    "--workspace".into(),
                    gf.to_str().unwrap().into(),
                    format!("--state-uri={bad_uri}"),
                ],
            )
            .is_err(),
            "expected error for bad --state-uri `{bad_uri}`"
        );
    }

    // 2. Default `<warehouse>/_gooseflow/control/<percent-encoded-table>.json`: `pause`, `recompute
    //    --cascade`, and `resume` perform ZERO mutations to `metadata.json`!
    let run_op = |op: &str, extra: &[&str]| -> gooseflow_flock::Result<Value> {
        let mut args = vec![sql.to_str().unwrap().to_owned()];
        args.extend(extra.iter().map(|s| (*s).to_owned()));
        args.push("--workspace".into());
        args.push(gf.to_str().unwrap().to_owned());
        run_flock_cli(op, &args)
    };

    run_op("pause", &["a", "--reason", "schema freeze"])?;
    let default_ctrl_a = curated_dir.join("_gooseflow/control/curated.default.a.json");
    let default_ctrl_b = curated_dir.join("_gooseflow/control/curated.default.b.json");
    assert!(default_ctrl_a.is_file());

    run_op("recompute", &["a", "--cascade"])?;
    assert!(default_ctrl_a.is_file() && default_ctrl_b.is_file());

    let st_paused = run_op("status", &[])?;
    assert_eq!(st_paused["tables"]["curated.default.a"]["paused"], true);
    assert_eq!(
        st_paused["tables"]["curated.default.a"]["pause_reason"],
        "schema freeze"
    );
    assert_eq!(
        st_paused["tables"]["curated.default.a"]["force_full_recompute"],
        true
    );
    assert_eq!(
        st_paused["tables"]["curated.default.b"]["blocker"],
        "upstream_paused"
    );
    assert_eq!(
        st_paused["tables"]["curated.default.b"]["force_full_recompute"],
        true
    );

    run_op("resume", &["a"])?;
    // `a` still has `recompute_after_snapshot: 20`, so its external record remains until fulfilled;
    // `pause` + `resume` on `b` after clearing recompute deletes a clean record.
    let st_resumed = run_op("status", &[])?;
    assert_eq!(st_resumed["tables"]["curated.default.a"]["paused"], false);
    assert!(st_resumed["tables"]["curated.default.a"]["pause_reason"].is_null());
    assert_eq!(
        st_resumed["tables"]["curated.default.a"]["force_full_recompute"],
        true
    );

    // Assert ZERO metadata version, ETag, or `vNNNN.metadata.json` churn on business tables!
    let a_after_ops = wh.catalog().load_table(&ident_a).unwrap();
    let b_after_ops = wh.catalog().load_table(&ident_b).unwrap();
    assert_eq!(
        a_after_ops.pointer.metadata_version,
        a_before.pointer.metadata_version
    );
    assert_eq!(a_after_ops.etag, a_before.etag);
    assert_eq!(a_after_ops.metadata.json(), a_before.metadata.json());
    assert_eq!(count_metadata_files(&ident_a), a_meta_files_before);
    assert_eq!(
        b_after_ops.pointer.metadata_version,
        b_before.pointer.metadata_version
    );
    assert_eq!(b_after_ops.etag, b_before.etag);
    assert_eq!(count_metadata_files(&ident_b), b_meta_files_before);

    // 3. Fulfilling `recompute` via wave execution clears external control records with ZERO
    //    `gooseflow.recompute_after_snapshot` SQL property mutations, while keeping 1-phase
    //    snapshot summary lineage intact!
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let seen_sql = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_srv = Arc::clone(&seen_sql);
    let curated_srv = curated_dir.clone();
    let server = thread::spawn(move || {
        for (idx, (tbl, snap)) in [("a", 21i64), ("b", 31i64)].into_iter().enumerate() {
            let (mut stream, _) = listener.accept().unwrap();
            let std_req = {
                use std::io::Read;
                let mut raw = Vec::new();
                let mut buf = [0u8; 4096];
                let mut header_end = None;
                let mut len = 0usize;
                loop {
                    if let Some(pos) = header_end
                        && raw.len() >= pos + 4 + len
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
                        for line in std::str::from_utf8(&raw[..pos]).unwrap().lines().skip(1) {
                            if let Some((k, v)) = line.split_once(':')
                                && k.trim().eq_ignore_ascii_case("content-length")
                            {
                                len = v.trim().parse().unwrap();
                            }
                        }
                    }
                }
                String::from_utf8(raw).unwrap()
            };
            let (_, body) = std_req.split_once("\r\n\r\n").unwrap();
            let parsed: Value = serde_json::from_str(body).unwrap();
            seen_srv
                .lock()
                .unwrap()
                .push(parsed["sql"].as_str().unwrap().to_owned());
            common::seed(&curated_srv, tbl, snap, Some(&std_req));
            let target_dir = S3CasWarehouse::local(&curated_srv, "curated", "default")
                .unwrap()
                .catalog()
                .default_table_location(
                    &TableIdent::new(Namespace::single("default").unwrap(), tbl).unwrap(),
                )
                .unwrap();
            let resp = serde_json::to_string(&json!({
                "job_id": format!("job-{idx}"),
                "state": "SUCCEEDED",
                "total_rows": 10,
                "wall_ms": 1.0,
                "sink_summary": {
                    "target_path": target_dir,
                    "snapshot_id": snap,
                    "rows_written": 10
                }
            }))
            .unwrap();
            use std::io::Write;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{resp}",
                resp.len()
            )
            .unwrap();
            stream.flush().unwrap();
        }
    });

    run_op("up", &["--endpoint", &endpoint])?;
    server.join().unwrap();

    assert!(
        !default_ctrl_a.exists() && !default_ctrl_b.exists(),
        "fulfilled recompute waves must clear external control records"
    );
    let sqls = seen_sql.lock().unwrap();
    assert_eq!(sqls.len(), 2);
    for sql_stmt in sqls.iter() {
        assert!(
            !sql_stmt.contains("recompute_after_snapshot"),
            "publish SQL must not mutate table recompute properties: {sql_stmt}"
        );
        for required in [
            "summary.gooseflow.upstream_watermarks",
            "summary.gooseflow.root_cut",
            "summary.gooseflow.query_hash",
            "summary.gooseflow.refresh_mode",
        ] {
            assert!(
                sql_stmt.contains(required),
                "1-phase snapshot summary lineage missing `{required}` in: {sql_stmt}"
            );
        }
    }

    // 4. `--state-uri` and `GOOSEFLOW_STATE_URI` precedence and external isolation.
    let env_state_dir = dir.path().join("env_state");
    let flag_state_dir = dir.path().join("flag_state");
    let run_bin = |sub: &str, cli_args: &[&str]| -> Value {
        let out = Command::new(env!("CARGO_BIN_EXE_gooseflow"))
            .env("GOOSEFLOW_STATE_URI", &env_state_dir)
            .arg(sub)
            .args(cli_args)
            .args(["--workspace", gf.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    };
    run_bin(
        "pause",
        &[sql.to_str().unwrap(), "a", "--reason", "env-uri"],
    );
    assert!(
        env_state_dir
            .join("control/curated.default.a.json")
            .is_file()
    );
    assert!(!default_ctrl_a.exists());

    // Explicit `--state-uri` overrides `GOOSEFLOW_STATE_URI`.
    run_bin(
        "pause",
        &[
            sql.to_str().unwrap(),
            "a",
            "--reason",
            "flag-uri",
            "--state-uri",
            flag_state_dir.to_str().unwrap(),
        ],
    );
    assert!(
        flag_state_dir
            .join("control/curated.default.a.json")
            .is_file()
    );
    let st_flag = run_bin(
        "status",
        &[
            sql.to_str().unwrap(),
            "--state-uri",
            flag_state_dir.to_str().unwrap(),
        ],
    );
    assert_eq!(
        st_flag["tables"]["curated.default.a"]["pause_reason"],
        "flag-uri"
    );
    run_bin("resume", &[sql.to_str().unwrap(), "a"]);
    assert!(
        !env_state_dir
            .join("control/curated.default.a.json")
            .exists()
    );

    // 5. Rolling-upgrade legacy `TableMetadata.properties` read-only fallback + zero-mutation
    //    resume.
    let loaded_b = wh.catalog().load_table(&ident_b).unwrap();
    let mut legacy_json = loaded_b.metadata.json().clone();
    legacy_json["properties"]["gooseflow.paused"] = json!("true");
    legacy_json["properties"]["gooseflow.pause_reason"] = json!("legacy-pre-upgrade");
    legacy_json["properties"]["gooseflow.recompute_after_snapshot"] = json!("31");
    let committed_legacy = wh
        .catalog()
        .commit_table_with_origin(
            &ident_b,
            &loaded_b.etag,
            &TableMetadata::validate(legacy_json).unwrap(),
            &WriteOrigin::managed("gooseflow"),
        )
        .unwrap();

    // Without any external control record, legacy properties are read seamlessly.
    let st_legacy = run_op("status", &[])?;
    assert_eq!(st_legacy["tables"]["curated.default.b"]["paused"], true);
    assert_eq!(
        st_legacy["tables"]["curated.default.b"]["pause_reason"],
        "legacy-pre-upgrade"
    );
    assert_eq!(
        st_legacy["tables"]["curated.default.b"]["force_full_recompute"],
        true
    );

    // Resuming a legacy-paused table writes an external override record (`legacy_override: true`)
    // and preserves the pending legacy recompute WITHOUT bumping `b`'s metadata version!
    run_op("resume", &["b"])?;
    let after_legacy_resume = wh.catalog().load_table(&ident_b).unwrap();
    assert_eq!(
        after_legacy_resume.pointer.metadata_version,
        committed_legacy.pointer.metadata_version
    );
    assert_eq!(after_legacy_resume.etag, committed_legacy.etag);
    let st_legacy_resumed = run_op("status", &[])?;
    assert_eq!(
        st_legacy_resumed["tables"]["curated.default.b"]["paused"],
        false
    );
    assert!(st_legacy_resumed["tables"]["curated.default.b"]["pause_reason"].is_null());
    assert_eq!(
        st_legacy_resumed["tables"]["curated.default.b"]["force_full_recompute"],
        true
    );
    Ok(())
}
