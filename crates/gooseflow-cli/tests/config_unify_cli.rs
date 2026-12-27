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

use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;

use gooseflow_cli::flock_cmd::run_flock_cli;
use gooseflow_flock::Result;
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

fn write_iceberg_metadata(table_dir: &Path, snapshot_id: i64) {
    let meta_dir = table_dir.join("metadata");
    std::fs::create_dir_all(&meta_dir).unwrap();
    let hint = meta_dir.join("version-hint.text");
    let current = std::fs::read_to_string(&hint)
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok());
    let version = current.map_or(1, |v| v + 1);
    let mut meta = current
        .and_then(|v| std::fs::read(meta_dir.join(format!("v{v}.metadata.json"))).ok())
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .unwrap_or_else(|| {
            json!({
                "format-version": 2,
                "current-snapshot-id": snapshot_id,
                "snapshots": [],
            })
        });
    meta["current-snapshot-id"] = json!(snapshot_id);
    if let Some(snaps) = meta["snapshots"].as_array_mut()
        && !snaps.iter().any(|s| s["snapshot-id"] == snapshot_id)
    {
        snaps.push(json!({
            "snapshot-id": snapshot_id,
            "timestamp-ms": 1_700_000_000_000i64,
            "summary": { "operation": "append" }
        }));
    }
    std::fs::write(
        meta_dir.join(format!("v{version}.metadata.json")),
        serde_json::to_vec(&meta).unwrap(),
    )
    .unwrap();
    std::fs::write(&hint, format!("{version}\n")).unwrap();
}

#[test]
fn cli_goosefile_warehouse_and_client_toml_connection_end_to_end() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let wh_dir = dir.path().join("warehouse");
    common::seed(&wh_dir, "orders", 1001, None);

    let model_path = dir.path().join("models.sql");
    std::fs::write(
        &model_path,
        "CREATE FLOW TABLE orders_dt FRESHNESS = '60 seconds' AS SELECT id, amt FROM orders WHERE amt > 0;",
    )
    .unwrap();

    let goosefile = dir.path().join("Goosefile.toml");
    std::fs::write(
        &goosefile,
        r#"
[defaults]
catalog = "lake"

[catalogs.lake]
type = "iceberg"
uri = "./warehouse"
read_only = false
"#,
    )
    .unwrap();

    // 1. Offline validate + plan + status work directly from --workspace (no warehouse.json).
    let val = run_flock_cli(
        "validate",
        &vec_str(&[
            model_path.to_str().unwrap(),
            "--workspace",
            goosefile.to_str().unwrap(),
        ]),
    )?;
    assert_eq!(val["valid"].as_bool(), Some(true));
    assert_eq!(
        val["workspace_validation"]["remote_validated"].as_bool(),
        Some(false)
    );

    let plan = run_flock_cli(
        "plan",
        &vec_str(&[
            model_path.to_str().unwrap(),
            "--workspace",
            goosefile.to_str().unwrap(),
        ]),
    )?;
    assert_eq!(
        plan["waves"][0]["pinned_sources"][0]["to_snapshot_id"].as_i64(),
        Some(1001)
    );

    let st = run_flock_cli(
        "status",
        &vec_str(&[
            model_path.to_str().unwrap(),
            "--workspace",
            goosefile.to_str().unwrap(),
        ]),
    )?;
    assert!(st["tables"]["lake.default.orders_dt"].is_object());

    // 2. Start loopback mock Flock server; wire it into config.toml under [connection.staging] and
    //    [connection.explicit_conn] so we verify [client].connect default and `--connection`
    //    override precedence as well as Authorization header and omission of host-bound workspace
    //    payload.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let client_cfg = dir.path().join("config.toml");
    std::fs::write(
        &client_cfg,
        format!(
            r#"
[client]
connect = "staging"

[connection.staging]
endpoint = "{endpoint}"
bearer_token = "tok-from-staging"

[connection.explicit_conn]
endpoint = "{endpoint}"
bearer_token = "tok-from-explicit"
"#
        ),
    )
    .unwrap();

    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured_srv = Arc::clone(&captured);
    let dt_dir = wh_dir.join("orders_dt");
    let server = thread::spawn(move || {
        for seq in 1..=2u64 {
            let (mut stream, _) = listener.accept().unwrap();
            let req = read_http_request(&mut stream);
            captured_srv.lock().unwrap().push(req.clone());
            let snap = 5000 + seq as i64;
            common::seed(dt_dir.parent().unwrap(), "orders_dt", snap, Some(&req));
            let body = serde_json::to_string(&json!({
                "job_id": seq,
                "state": "SUCCEEDED",
                "total_rows": 5,
                "wall_ms": 1.0,
                "sink_summary": {
                    "target_path": dt_dir.to_string_lossy(),
                    "snapshot_id": snap,
                    "rows_written": 5
                }
            }))
            .unwrap();
            write_http_json_response(&mut stream, &body);
        }
    });

    // 2a. `flock up` without --endpoint or --connection resolves Goosefile `connection =
    // "staging"`.
    let execute = |cmd: &str, args: &[String]| -> gooseflow_flock::Result<Value> {
        let out = Command::new(env!("CARGO_BIN_EXE_gooseflow"))
            .env("GOOSE_CONFIG", &client_cfg)
            .arg(cmd)
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(serde_json::from_slice(&out.stdout).unwrap())
    };
    let up_res = execute(
        "up",
        &vec_str(&[
            model_path.to_str().unwrap(),
            "--workspace",
            goosefile.to_str().unwrap(),
        ]),
    )?;
    assert_eq!(up_res["executed"].as_array().map(Vec::len), Some(1));

    // Advance the upstream source snapshot so the next control tick has a due wave to submit
    // (a `control --force` tick on an unchanged source plans a NoOp wave and submits nothing).
    common::seed(&wh_dir, "orders", 1002, None);
    gooseflow_flock::S3CasWarehouse::local(&wh_dir, "lake", "default")?.control(
        "orders_dt",
        "recompute",
        None,
    )?;

    // 2b. `flock control` with explicit `--connection explicit_conn` overrides Goosefile `compute`.
    let ctrl_res = execute(
        "up",
        &vec_str(&[
            model_path.to_str().unwrap(),
            "--workspace",
            goosefile.to_str().unwrap(),
            "--connection",
            "explicit_conn",
            "--watch",
            "--once",
            "--force",
        ]),
    )?;
    assert_eq!(ctrl_res["ticks"].as_array().map(Vec::len), Some(1));
    server.join().unwrap();

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 2);
    assert!(
        reqs[0].contains("Authorization: Bearer tok-from-staging"),
        "expected staging bearer token, got: {}",
        reqs[0]
    );
    assert!(
        reqs[1].contains("Authorization: Bearer tok-from-explicit"),
        "expected explicit_conn bearer token, got: {}",
        reqs[1]
    );
    // Host-bound local Goosefile must NOT be forwarded in per-request `workspace` JSON.
    assert!(reqs[0].contains("gf:lake.default.orders_dt:base=0:cut="));
    assert!(reqs[0].contains("USING ICEBERG WITH ('expected_snapshot_id' = 'null'"));
    assert!(!reqs[0].contains("gooseflow.recompute_after_snapshot"));
    assert!(!reqs[1].contains("gooseflow.recompute_after_snapshot"));
    assert!(
        !wh_dir
            .join("_gooseflow/control/lake.default.orders_dt.json")
            .exists(),
        "fulfilled recompute must clear external control record without mutating SQL properties"
    );
    assert!(reqs[1].contains("expected_snapshot_id' = '5001"));
    assert!(reqs[1].contains("lake.default.orders=1002"));
    for raw_req in reqs.iter() {
        let (_, body) = raw_req.split_once("\r\n\r\n").unwrap();
        let payload: Value = serde_json::from_str(body).unwrap();
        assert!(
            payload.get("workspace").is_none() || payload["workspace"].is_null(),
            "host-bound Goosefile should not be forwarded in HTTP job payload: {payload}"
        );
    }
    Ok(())
}

#[test]
fn cli_legacy_warehouse_flag_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let orders_dir = dir.path().join("orders");
    write_iceberg_metadata(&orders_dir, 2026);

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
    let model_path = dir.path().join("m.sql");
    std::fs::write(
        &model_path,
        "CREATE FLOW TABLE dt FRESHNESS = '60s' AS SELECT id FROM orders;",
    )
    .unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_gooseflow"))
        .args([
            "plan",
            model_path.to_str().unwrap(),
            "--warehouse",
            cfg_path.to_str().unwrap(),
        ])
        .output()
        .expect("run gooseflow binary");

    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--warehouse"));
}

#[test]
fn cli_up_rejects_read_only_goosefile_catalog_but_plan_and_dry_run_work() {
    let dir = tempfile::tempdir().unwrap();
    let wh_dir = dir.path().join("warehouse");
    common::seed(&wh_dir, "orders", 1001, None);
    let model_path = dir.path().join("models.sql");
    std::fs::write(
        &model_path,
        "CREATE FLOW TABLE orders_dt FRESHNESS = '60 seconds' AS SELECT id FROM orders;",
    )
    .unwrap();
    let goosefile = dir.path().join("Goosefile.toml");
    std::fs::write(
        &goosefile,
        r#"
[defaults]
catalog = "lake"

[catalogs.lake]
type = "iceberg"
uri = "./warehouse"
"#,
    )
    .unwrap();

    // Planning and dry-run never write, so they stay allowed on a read-only catalog.
    let plan = run_flock_cli(
        "plan",
        &vec_str(&[
            model_path.to_str().unwrap(),
            "--workspace",
            goosefile.to_str().unwrap(),
        ]),
    )
    .unwrap();
    assert_eq!(plan["waves"].as_array().map(Vec::len), Some(1));
    let dry = run_flock_cli(
        "up",
        &vec_str(&[
            model_path.to_str().unwrap(),
            "--workspace",
            goosefile.to_str().unwrap(),
            "--dry-run",
        ]),
    )
    .unwrap();
    assert_eq!(dry["dry_run"].as_bool(), Some(true));

    // A live write command fails before touching the warehouse.
    let err = run_flock_cli(
        "up",
        &vec_str(&[
            model_path.to_str().unwrap(),
            "--workspace",
            goosefile.to_str().unwrap(),
            "--endpoint",
            "http://127.0.0.1:9",
        ]),
    )
    .unwrap_err();
    let rendered = format!("{err:?}");
    assert!(
        rendered.contains("read_only"),
        "expected read_only rejection, got: {rendered}"
    );
}

#[cfg(unix)]
#[test]
fn local_server_starts_only_for_compute_and_is_reaped() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let bin = root.join("goose");
    std::fs::write(
        &bin,
        format!(
            r#"#!/bin/sh
echo "$@" > args
echo "$$" > child
echo "Goose temporary client token: temporary" >&2
echo "  Console & HTTP API : http://{address}/" >&2
exec sleep 20
"#
        ),
    )
    .unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(
        root.join("Goosefile.toml"),
        r#"
[defaults]
catalog = "lake.public"
[catalogs.lake]
type = "iceberg"
uri = "./lake"
read_only = true
[profiles.dev.catalogs.lake]
read_only = false
"#,
    )
    .unwrap();
    std::fs::create_dir(root.join("lake")).unwrap();
    std::fs::write(
        root.join("model.sql"),
        "CREATE FLOW TABLE dt FRESHNESS='1s' AS SELECT id FROM missing;",
    )
    .unwrap();
    let run = |extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_gooseflow"))
            .current_dir(root)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("GOOSE_BIN", &bin)
            .env("GOOSE_PROFILE", "dev")
            .env("GOOSE_WORKSPACE", "Goosefile.toml")
            .args(["up", "model.sql"])
            .args(extra)
            .output()
            .unwrap()
    };
    let idle = run(&["--watch", "--once"]);
    assert!(
        idle.status.success(),
        "{}",
        String::from_utf8_lossy(&idle.stderr)
    );
    assert!(!root.join("child").exists());
    std::fs::write(
        root.join("model.sql"),
        "CREATE VIEW v AS SELECT id FROM orders;",
    )
    .unwrap();
    let server = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let req = read_http_request(&mut socket);
        write_http_json_response(
            &mut socket,
            r#"{"job_id":11,"state":"SUCCEEDED","total_rows":0}"#,
        );
        req
    });
    let out = run(&["--tenant", "gateway"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!String::from_utf8_lossy(&out.stderr).contains("temporary"));
    let request = server.join().unwrap();
    assert!(request.contains("Authorization: Bearer temporary"));
    assert!(request.contains("X-Goose-Tenant: gateway"));
    let body: Value = serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert!(
        body["sql"]
            .as_str()
            .unwrap()
            .starts_with(r#"CREATE OR REPLACE VIEW "lake"."public"."v" WITH"#)
    );
    assert_eq!(body["write_origin"]["managed"], "gooseflow");
    assert!(body.get("workspace").is_none());
    assert_eq!(
        std::fs::read_to_string(root.join("args")).unwrap().trim(),
        "serve --dev-token -w Goosefile.toml --profile dev --http 127.0.0.1:0 --idle-exit 300s"
    );
    #[cfg(target_os = "linux")]
    assert!(
        !Path::new("/proc")
            .join(std::fs::read_to_string(root.join("child")).unwrap().trim())
            .exists()
    );
}

#[test]
fn cli_goose_connect_single_file_downstream_view_and_metrics_addr_end_to_end() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let wh_dir = dir.path().join("warehouse");
    common::seed(&wh_dir, "orders", 1001, None);

    // Single models.sql combining a ScopeQL Flow Table AND a downstream ScopeQL CREATE VIEW!
    let model_path = dir.path().join("models.sql");
    std::fs::write(
        &model_path,
        r#"
        CREATE FLOW TABLE clean_orders FRESHNESS = '60 seconds' AS
            FROM orders WHERE amt > 0 SELECT id, amt;
        CREATE OR REPLACE VIEW top_orders AS
            FROM clean_orders WHERE amt > 10 SELECT id, amt;
        "#,
    )
    .unwrap();

    let goosefile = dir.path().join("Goosefile.toml");
    std::fs::write(
        &goosefile,
        r#"
[defaults]
catalog = "lake"

[catalogs.lake]
type = "iceberg"
uri = "./warehouse"
read_only = false
"#,
    )
    .unwrap();

    // 1. Validate succeeds with both Flow Table and downstream View in one file.
    let val = run_flock_cli(
        "validate",
        &vec_str(&[
            model_path.to_str().unwrap(),
            "--workspace",
            goosefile.to_str().unwrap(),
        ]),
    )?;
    assert_eq!(val["valid"].as_bool(), Some(true));
    assert_eq!(val["models"].as_u64(), Some(1));
    assert_eq!(val["views"], json!(["lake.default.top_orders"]));

    // 2. Reject --metrics-addr on non-watch subcommands.
    let bad_metrics = run_flock_cli(
        "plan",
        &vec_str(&[
            model_path.to_str().unwrap(),
            "--workspace",
            goosefile.to_str().unwrap(),
            "--metrics-addr",
            "127.0.0.1:0",
        ]),
    );
    assert!(bad_metrics.is_err());

    // 3. Run `gooseflow up --watch --once --metrics-addr 127.0.0.1:0` using GOOSE_CONNECT +
    //    GOOSE_TOKEN_FILE (matching zero-catalog-lakehouse docker-compose contract!).
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let token_file = dir.path().join("client.token");
    std::fs::write(&token_file, "compose-connect-token\n").unwrap();

    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured_srv = Arc::clone(&captured);
    let dt_dir = wh_dir.join("clean_orders");
    let server = thread::spawn(move || {
        // Request 1: Flow Table CTAS
        let (mut s1, _) = listener.accept().unwrap();
        let r1 = read_http_request(&mut s1);
        captured_srv.lock().unwrap().push(r1.clone());
        common::seed(dt_dir.parent().unwrap(), "clean_orders", 6001, Some(&r1));
        let b1 = serde_json::to_string(&json!({
            "job_id": 1,
            "state": "SUCCEEDED",
            "total_rows": 5,
            "wall_ms": 1.0,
            "sink_summary": {
                "target_path": dt_dir.to_string_lossy(),
                "snapshot_id": 6001,
                "rows_written": 5
            }
        }))
        .unwrap();
        write_http_json_response(&mut s1, &b1);

        // Request 2: Downstream CREATE OR REPLACE VIEW
        let (mut s2, _) = listener.accept().unwrap();
        let r2 = read_http_request(&mut s2);
        captured_srv.lock().unwrap().push(r2);
        write_http_json_response(
            &mut s2,
            r#"{"job_id":2,"state":"SUCCEEDED","total_rows":0,"wall_ms":1.0}"#,
        );
    });

    let out = Command::new(env!("CARGO_BIN_EXE_gooseflow"))
        .env_remove("GOOSE_ENDPOINT")
        .env_remove("GOOSE_CONNECTION")
        .env_remove("GOOSE_TOKEN")
        .env("GOOSE_CONNECT", &endpoint)
        .env("GOOSE_TOKEN_FILE", &token_file)
        .args([
            "up",
            model_path.to_str().unwrap(),
            "--workspace",
            goosefile.to_str().unwrap(),
            "--watch",
            "--once",
            "--metrics-addr",
            "127.0.0.1:0",
        ])
        .output()
        .unwrap();
    server.join().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        parsed["ticks"][0]["executed"].as_array().map(Vec::len),
        Some(1)
    );
    assert_eq!(
        parsed["ticks"][0]["published_views"][0][0].as_str(),
        Some("lake.default.top_orders")
    );

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 2);
    assert!(reqs[0].contains("Authorization: Bearer compose-connect-token"));
    assert!(reqs[0].contains("X-Goose-Tenant: gooseflow-p1"));
    assert!(reqs[1].contains("Authorization: Bearer compose-connect-token"));
    assert!(reqs[1].contains("CREATE OR REPLACE VIEW"));
    assert!(reqs[1].contains("FROM lake.\\\"default\\\".clean_orders"));
    Ok(())
}
mod common;
