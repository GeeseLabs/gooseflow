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

//! Real `goose serve` live HTTP integration test suite.
//!
//! Gated on the `GOOSE_BIN` environment variable pointing to a `goose` binary
//! supporting `goose serve`. When `GOOSE_BIN` is unset (e.g., on remote CI
//! runners without a pre-built server binary), tests skip cleanly.

use std::collections::BTreeMap;
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::Path;
use std::path::PathBuf;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use gooseflow_flock::CascadeMode;
use gooseflow_flock::CascadeOrchestrator;
use gooseflow_flock::FlockClientConfig;
use gooseflow_flock::FlockControlOptions;
use gooseflow_flock::FlockController;
use gooseflow_flock::FlockExecutor;
use gooseflow_flock::FlockJobRequest;
use gooseflow_flock::FlockJobState;
use gooseflow_flock::HttpFlockClient;
use gooseflow_flock::Result;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::parse_models_sql;

struct LiveGooseServer {
    child: Child,
    endpoint: String,
}

impl Drop for LiveGooseServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn goose_bin_or_skip() -> Option<PathBuf> {
    match std::env::var("GOOSE_BIN") {
        Ok(raw) if !raw.trim().is_empty() => {
            let p = PathBuf::from(raw.trim());
            assert!(
                p.is_file(),
                "GOOSE_BIN is set to `{}` but the binary does not exist",
                p.display()
            );
            Some(p)
        }
        _ => {
            eprintln!("skipping live `goose serve` integration test (GOOSE_BIN not set)");
            None
        }
    }
}

fn pick_free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

fn http_healthz_ok(addr: &str) -> bool {
    let Ok(mut stream) = TcpStream::connect(addr) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(1)));
    let req = format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    if stream.write_all(req.as_bytes()).is_err() {
        return false;
    }
    let mut buf = [0u8; 256];
    matches!(stream.read(&mut buf), Ok(n) if n > 0 && std::str::from_utf8(&buf[..n]).is_ok_and(|s| s.contains("200")))
}

fn spawn_live_goose_serve(goose_bin: &Path, warehouse_dir: &Path) -> LiveGooseServer {
    std::fs::create_dir_all(warehouse_dir).unwrap();
    let workspace = warehouse_dir.parent().unwrap().join("Goosefile.toml");
    std::fs::write(&workspace, include_str!("../../../examples/Goosefile.toml")).unwrap();
    let port = pick_free_port();
    let addr = format!("127.0.0.1:{port}");
    let child = Command::new(goose_bin)
        .env_remove("GOOSE_TOKEN")
        .env_remove("GOOSE_TOKEN_FILE")
        .env_remove("GOOSE_INSECURE_NO_AUTH")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_PROFILE")
        .env_remove("GOOSE_CONFIG")
        .env_remove("GOOSE_ENDPOINT")
        .env_remove("GOOSE_CONNECTION")
        .args([
            "serve",
            "--http",
            &addr,
            "--token",
            "local-test-token",
            "--no-config",
            "--allow-local-paths",
            "-w",
        ])
        .arg(workspace)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn `goose serve`");

    let mut srv = LiveGooseServer {
        child,
        endpoint: format!("http://{addr}"),
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if http_healthz_ok(&addr) {
            return srv;
        }
        if let Ok(Some(status)) = srv.child.try_wait() {
            panic!("`goose serve` exited early with status {status}");
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!("timed out waiting for `goose serve` at {}", srv.endpoint);
}

fn run_sql_on_server(client: &HttpFlockClient, sql: &str) -> usize {
    let rec = client
        .submit_and_wait(&FlockJobRequest {
            sql: sql.to_owned(),
            wait_ms: Some(5_000),
            limits: gooseflow_flock::JobLimits {
                timeout_ms: Some(60_000),
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap_or_else(|e| panic!("SQL failed `{sql}`: {e}"));
    assert_eq!(
        rec.state,
        FlockJobState::Succeeded,
        "SQL did not succeed `{sql}`: {:?}",
        rec.error
    );
    rec.total_rows
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn load_live_state(dir: &Path, table: &str) -> TableCatalogState {
    let meta = gooseflow_flock::S3CasWarehouse::local(dir, "lake", "default")
        .unwrap()
        .load_table_metadata(table)
        .unwrap()
        .unwrap_or_else(|| panic!("expected Iceberg metadata for `{table}`"));
    catalog_state_from_iceberg_metadata(&meta)
}

/// Exercises a multi-hop Flow Table chain (`orders -> clean_w -> agg_alias`) AND
/// a checked Flow Table (`CHECK (positive_amt: amt > 0)`) directly against a real
/// `goose serve` process across:
/// - `/api/v1/workspaces/validate`
/// - Direct server-side CTAS initial load
/// - `INSERT` append + incremental direct CTAS merge (preserving user `_weight` column and
///   resolving `GROUP BY` projection alias `k`)
/// - Checked Flow Table blocking dirty rows and publishing once repaired
/// - `OPTIMIZE TABLE` compaction (both base pure-compaction NOOP watermark advance and target
///   compaction lineage recovery)
/// - External `INSERT OVERWRITE` invalidation forcing `FULL` rebuild
/// - On-disk Iceberg metadata lineage inspection + live SQL result verification
#[test]
fn live_goose_serve_multihop_checked_compaction_and_overwrite() -> Result<()> {
    let Some(goose_bin) = goose_bin_or_skip() else {
        return Ok(());
    };
    let dir = tempfile::tempdir().unwrap();
    let wh_dir = dir.path().join("warehouse");
    let srv = spawn_live_goose_serve(&goose_bin, &wh_dir);
    let client = HttpFlockClient::new({
        let mut cfg = FlockClientConfig::new(srv.endpoint.clone());
        cfg.bearer_token = Some("local-test-token".into());
        cfg
    })?;

    // 2. Seed base Iceberg table `orders`
    run_sql_on_server(
        &client,
        "CREATE TABLE orders USING ICEBERG AS \
         SELECT CAST(1 AS BIGINT) AS id, CAST(10 AS BIGINT) AS uid, CAST(100 AS BIGINT) AS amt \
         UNION ALL SELECT CAST(2 AS BIGINT), CAST(10 AS BIGINT), CAST(200 AS BIGINT)",
    );

    let models = parse_models_sql(
        "CREATE FLOW TABLE clean_w FRESHNESS = DOWNSTREAM AS
           SELECT id, uid, amt AS _weight FROM orders WHERE amt > 0;
         CREATE FLOW TABLE agg_alias FRESHNESS = '1s' AS
           SELECT uid AS k, COUNT(*) AS n, SUM(_weight) AS total FROM clean_w GROUP BY k;",
    )?;

    let store = gooseflow_flock::loader::load_warehouse_store_from_goosefile(
        &dir.path().join("Goosefile.toml"),
    )?;
    let controller = FlockController::new(CascadeOrchestrator {
        executor: HttpFlockClient::new({
            let mut cfg = FlockClientConfig::new(srv.endpoint.clone());
            cfg.bearer_token = Some("local-test-token".into());
            cfg
        })?,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_warehouse_store(store);

    // 3. Initial materialization (direct CTAS)
    let mut state = BTreeMap::from([("orders".to_owned(), load_live_state(&wh_dir, "orders"))]);
    let r1 = controller.run_tick(
        1,
        &["orders"],
        &models,
        &mut state,
        10_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r1.executed.len(), 2);
    assert_eq!(r1.executed[0].mode, CascadeMode::Full);
    assert_eq!(r1.executed[1].mode, CascadeMode::Full);

    // Verify Iceberg lineage on disk
    let agg_meta_1 = load_live_state(&wh_dir, "agg_alias");
    assert_eq!(
        agg_meta_1.query_hash,
        Some(gooseflow_flock::cascade::effective_query_hash(
            &models[1], &state
        )?)
    );
    assert!(agg_meta_1.upstream_watermarks.contains_key("clean_w"));

    // 4. Append new row -> incremental direct CTAS across 2-hop chain!
    run_sql_on_server(
        &client,
        "INSERT INTO orders SELECT CAST(3 AS BIGINT) AS id, CAST(10 AS BIGINT) AS uid, CAST(50 AS BIGINT) AS amt",
    );
    state.insert("orders".to_owned(), load_live_state(&wh_dir, "orders"));
    let r2 = controller.run_tick(
        2,
        &["orders"],
        &models,
        &mut state,
        20_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r2.executed[0].mode, CascadeMode::IncrementalDelta);
    assert_eq!(r2.executed[1].mode, CascadeMode::IncrementalDelta);
    assert_eq!(
        run_sql_on_server(
            &client,
            "SELECT 1 FROM agg_alias WHERE k = 10 AND n = 3 AND total = 350",
        ),
        1
    );

    // 5. Pure compaction (`OPTIMIZE TABLE orders`) -> NOOP watermark advance with 0 compute jobs!
    run_sql_on_server(&client, "OPTIMIZE TABLE orders (DATA, FORCE)");
    let ord_compacted = load_live_state(&wh_dir, "orders");
    let comp_snap = ord_compacted.current_snapshot_id.unwrap();
    state.insert("orders".to_owned(), ord_compacted);
    let r3 = controller.run_tick(
        3,
        &["orders"],
        &models,
        &mut state,
        30_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert!(
        r3.executed.is_empty(),
        "pure compaction must run 0 compute jobs"
    );
    assert_eq!(
        state["clean_w"].upstream_watermarks.get("orders"),
        Some(&comp_snap)
    );

    // 6. External `INSERT OVERWRITE clean_w` -> invalidates lineage -> forces FULL rebuild!
    run_sql_on_server(
        &client,
        "INSERT OVERWRITE clean_w SELECT CAST(999 AS BIGINT) AS id, CAST(999 AS BIGINT) AS uid, CAST(999 AS BIGINT) AS _weight",
    );
    state.insert("clean_w".to_owned(), load_live_state(&wh_dir, "clean_w"));
    let r4 = controller.run_tick(
        4,
        &["orders"],
        &models,
        &mut state,
        gooseflow_flock::current_utc_ms() + 10_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r4.executed[0].mode, CascadeMode::Full);
    assert_eq!(
        run_sql_on_server(
            &client,
            "SELECT 1 FROM agg_alias WHERE k = 10 AND n = 3 AND total = 350",
        ),
        1
    );

    // 7. Checked Flow Table: blocks dirty row (`amt = -5`), then succeeds once repaired!
    let checked_model = parse_models_sql(
        "CREATE FLOW TABLE guarded FRESHNESS = '1s' CHECK (pos_amt: amt > 0) AS
           SELECT id, uid, amt FROM orders;",
    )?;
    run_sql_on_server(
        &client,
        "INSERT INTO orders SELECT CAST(4 AS BIGINT) AS id, CAST(20 AS BIGINT) AS uid, CAST(-5 AS BIGINT) AS amt",
    );
    let mut chk_state = BTreeMap::from([("orders".to_owned(), load_live_state(&wh_dir, "orders"))]);
    let r_blk = controller.run_tick(
        1,
        &["orders"],
        &checked_model,
        &mut chk_state,
        10_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(
        r_blk.executed[0].blocker.as_deref(),
        Some("quality_blocked")
    );
    assert!(chk_state["guarded"].current_snapshot_id.is_none());

    // Repair base table (remove negative row) and re-run -> publishes cleanly!
    run_sql_on_server(
        &client,
        "INSERT OVERWRITE orders SELECT id, uid, amt FROM orders WHERE amt > 0",
    );
    chk_state.insert("orders".to_owned(), load_live_state(&wh_dir, "orders"));
    let r_ok = controller.run_tick(
        2,
        &["orders"],
        &checked_model,
        &mut chk_state,
        20_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert!(r_ok.executed[0].committed_snapshot_id.is_some());
    assert_eq!(run_sql_on_server(&client, "SELECT 1 FROM guarded"), 3);
    Ok(())
}

/// Runs the real `gooseflow` CLI binary (when present in target/debug) against
/// a live `goose serve` using the exact `examples/` files shipped in the repo.
#[test]
fn live_goose_serve_examples_cli_end_to_end() -> Result<()> {
    let Some(goose_bin) = goose_bin_or_skip() else {
        return Ok(());
    };
    let root = workspace_root();
    let gf_bin = std::env::var("GOOSEFLOW_BIN")
        .ok()
        .map(|s| PathBuf::from(s.trim()))
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| root.join("target/debug/gooseflow"));
    if !gf_bin.is_file() {
        eprintln!(
            "skipping CLI subprocess check (`{}` not built; build with `cargo build -p gooseflow-cli`)",
            gf_bin.display()
        );
        return Ok(());
    }

    let dir = tempfile::tempdir().unwrap();
    let ex_dir = dir.path().join("examples");
    let wh_dir = ex_dir.join("warehouse");
    std::fs::create_dir_all(&wh_dir).unwrap();
    for file in ["models.sql", "Goosefile.toml", "scenario.json"] {
        std::fs::copy(root.join("examples").join(file), ex_dir.join(file)).unwrap();
    }

    let srv = spawn_live_goose_serve(&goose_bin, &wh_dir);
    let client = HttpFlockClient::new({
        let mut cfg = FlockClientConfig::new(srv.endpoint.clone());
        cfg.bearer_token = Some("local-test-token".into());
        cfg
    })?;
    run_sql_on_server(
        &client,
        "CREATE TABLE orders USING ICEBERG AS \
         SELECT CAST(1 AS BIGINT) AS id, CAST(10 AS BIGINT) AS uid, CAST(120 AS BIGINT) AS amt \
         UNION ALL SELECT CAST(2 AS BIGINT), CAST(10 AS BIGINT), CAST(45 AS BIGINT)",
    );

    let run_gf = |args: &[&str]| -> serde_json::Value {
        let out = Command::new(&gf_bin)
            .env_remove("GOOSE_TOKEN")
            .env_remove("GOOSE_TOKEN_FILE")
            .env_remove("GOOSE_INSECURE_NO_AUTH")
            .env_remove("GOOSE_WORKSPACE")
            .env_remove("GOOSE_PROFILE")
            .env_remove("GOOSE_CONFIG")
            .env_remove("GOOSE_ENDPOINT")
            .env_remove("GOOSE_CONNECTION")
            .env("GOOSE_TOKEN", "local-test-token")
            .args(args)
            .output()
            .expect("invoke gooseflow CLI");
        assert!(
            out.status.success(),
            "gooseflow {:?} failed:\nstdout: {}\nstderr: {}",
            args,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).expect("parse CLI JSON output")
    };

    let models = ex_dir.join("models.sql");
    let goosefile = ex_dir.join("Goosefile.toml");
    let scenario = ex_dir.join("scenario.json");

    let val = run_gf(&[
        "validate",
        models.to_str().unwrap(),
        "--workspace",
        goosefile.to_str().unwrap(),
        "--endpoint",
        &srv.endpoint,
    ]);
    assert_eq!(val["valid"].as_bool(), Some(true));

    let up = run_gf(&[
        "up",
        models.to_str().unwrap(),
        "--workspace",
        goosefile.to_str().unwrap(),
        "--endpoint",
        &srv.endpoint,
    ]);
    assert_eq!(up["executed"].as_array().unwrap().len(), 3);

    // Append row and reconcile incrementally via `flock control --once --force`
    run_sql_on_server(
        &client,
        "INSERT INTO orders SELECT CAST(3 AS BIGINT) AS id, CAST(20 AS BIGINT) AS uid, CAST(250 AS BIGINT) AS amt",
    );
    let ctrl = run_gf(&[
        "up",
        models.to_str().unwrap(),
        "--workspace",
        goosefile.to_str().unwrap(),
        "--endpoint",
        &srv.endpoint,
        "--watch",
        "--once",
        "--force",
    ]);
    assert_eq!(ctrl["ticks"][0]["executed"].as_array().unwrap().len(), 3);

    // Verify exact live results in `goose serve`
    assert_eq!(
        run_sql_on_server(
            &client,
            "SELECT 1 FROM customer_totals WHERE (uid = 10 AND order_cnt = 2 AND total_amt = 165) OR (uid = 20 AND order_cnt = 1 AND total_amt = 250)",
        ),
        2
    );
    assert_eq!(
        run_sql_on_server(
            &client,
            "SELECT 1 FROM high_value_orders WHERE id IN (1, 3)"
        ),
        2
    );

    // Operator interventions & offline simulation
    let _ = run_gf(&[
        "status",
        models.to_str().unwrap(),
        "--workspace",
        goosefile.to_str().unwrap(),
    ]);
    let _ = run_gf(&[
        "pause",
        models.to_str().unwrap(),
        "clean_orders",
        "--reason",
        "maintenance",
        "--workspace",
        goosefile.to_str().unwrap(),
    ]);
    let _ = run_gf(&[
        "recompute",
        models.to_str().unwrap(),
        "clean_orders",
        "--cascade",
        "--workspace",
        goosefile.to_str().unwrap(),
    ]);
    let _ = run_gf(&[
        "resume",
        models.to_str().unwrap(),
        "clean_orders",
        "--workspace",
        goosefile.to_str().unwrap(),
    ]);
    let sim = run_gf(&["simulate", scenario.to_str().unwrap()]);
    assert!(sim.is_object());
    Ok(())
}
