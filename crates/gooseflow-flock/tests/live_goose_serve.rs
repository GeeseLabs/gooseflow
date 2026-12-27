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
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use goose_iceberg_arrow::ParquetCompression;
use goose_iceberg_arrow::arrow_schema;
use goose_iceberg_arrow::write_data_file;
use goose_iceberg_arrow::write_puffin_dv_for_file;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::entries;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Literal;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::Summary;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest;
use goose_iceberg_spec::puffin::Roaring64Bitmap;
use gooseflow_flock::AutoOptimizePolicy;
use gooseflow_flock::CascadeMode;
use gooseflow_flock::CascadeOrchestrator;
use gooseflow_flock::FlockClientConfig;
use gooseflow_flock::FlockControlOptions;
use gooseflow_flock::FlockController;
use gooseflow_flock::FlockExecutor;
use gooseflow_flock::FlockJobRequest;
use gooseflow_flock::FlockJobState;
use gooseflow_flock::HttpFlockClient;
use gooseflow_flock::InPlaceCompactOutcome;
use gooseflow_flock::Result;
use gooseflow_flock::S3CasWarehouse;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::WakeTier;
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::parse_models_sql;
use serde_json::json;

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

fn require_goose_bin() -> PathBuf {
    let raw = std::env::var("GOOSE_BIN")
        .expect("GOOSE_BIN must point to a built `goose` binary; silent skipping is forbidden");
    let trimmed = raw.trim();
    assert!(
        !trimmed.is_empty(),
        "GOOSE_BIN must not be empty; silent skipping is forbidden"
    );
    let p = PathBuf::from(trimmed);
    assert!(
        p.is_file(),
        "GOOSE_BIN is set to `{}` but the binary does not exist",
        p.display()
    );
    p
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
#[ignore = "requires GOOSE_BIN pointing to a live goose binary"]
fn live_goose_serve_multihop_checked_compaction_and_overwrite() -> Result<()> {
    let goose_bin = require_goose_bin();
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
    let pre_compact_snap = state["orders"].current_snapshot_id;
    run_sql_on_server(&client, "OPTIMIZE TABLE orders");
    let ord_compacted = load_live_state(&wh_dir, "orders");
    let comp_snap = ord_compacted.current_snapshot_id.unwrap();
    assert_ne!(
        Some(comp_snap),
        pre_compact_snap,
        "OPTIMIZE TABLE orders must commit a new compaction snapshot"
    );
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
#[ignore = "requires GOOSE_BIN pointing to a live goose binary"]
fn live_goose_serve_examples_cli_end_to_end() -> Result<()> {
    let goose_bin = require_goose_bin();
    let root = workspace_root();
    let gf_bin = std::env::var("GOOSEFLOW_BIN")
        .ok()
        .map(|s| PathBuf::from(s.trim()))
        .filter(|p| !p.as_os_str().is_empty())
        .or_else(|| {
            std::env::var("CARGO_TARGET_DIR")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(|dir| PathBuf::from(dir).join("debug/gooseflow"))
        })
        .unwrap_or_else(|| root.join("target/debug/gooseflow"));
    assert!(
        gf_bin.is_file(),
        "gooseflow CLI binary missing at `{}`; build with `cargo build -p gooseflow-cli --bin gooseflow` or set GOOSEFLOW_BIN",
        gf_bin.display()
    );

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

fn assert_multiset_parity(client: &HttpFlockClient, table: &str, oracle_sql: &str) {
    let extra_in_table = run_sql_on_server(
        client,
        &format!("(SELECT * FROM {table}) EXCEPT ALL ({oracle_sql})"),
    );
    let missing_in_table = run_sql_on_server(
        client,
        &format!("({oracle_sql}) EXCEPT ALL (SELECT * FROM {table})"),
    );
    assert_eq!(
        (extra_in_table, missing_in_table),
        (0, 0),
        "multiset parity mismatch for `{table}` vs `{oracle_sql}`"
    );
}

/// Live differential bit-exact parity oracle over real `goose serve`:
/// verifies non-monotonic Flow Tables (`MIN`/`MAX`/`COUNT(DISTINCT)`/`HAVING` + `ROW_NUMBER()
/// OVER (PARTITION BY region ...)`) upgrade to `CascadeMode::AffectedPartitions` on
/// single-partition appends and Iceberg v3 Puffin Deletion Vectors (preserving untouched partitions
/// AND `NULL` partitions), skip compaction-only `MAINTAIN` replace snapshots with 0 compute jobs,
/// and safely degrade to `CascadeMode::Full` upon schema evolution — matching full-recompute SQL
/// oracles bit-for-bit at every step.
#[test]
#[ignore = "requires GOOSE_BIN pointing to a live goose binary"]
fn live_goose_serve_affected_partition_recompute_bit_exact_parity() -> Result<()> {
    let goose_bin = require_goose_bin();
    let dir = tempfile::tempdir().unwrap();
    let wh_dir = dir.path().join("warehouse");
    let srv = spawn_live_goose_serve(&goose_bin, &wh_dir);
    let client = HttpFlockClient::new({
        let mut cfg = FlockClientConfig::new(srv.endpoint.clone());
        cfg.bearer_token = Some("local-test-token".into());
        cfg
    })?;

    // Seed identity-partitioned Iceberg v3 table `orders_part` directly via S3CasWarehouse.
    let s3 = S3CasWarehouse::local(&wh_dir, "lake", "default").unwrap();
    let ns = Namespace::single("default").unwrap();
    let _ = s3.catalog().create_namespace(&ns, BTreeMap::new());
    let ident = TableIdent::new(ns, "orders_part").unwrap();
    let loc = s3.catalog().default_table_location(&ident).unwrap();
    let fields = vec![
        Field::new(1, "id", "long", true),
        Field::new(2, "region", "string", false),
        Field::new(3, "amt", "long", true),
    ];
    let mut init = TableMetadata::new(
        3,
        "dddd1111-eeee-4fff-8000-111111111111",
        &loc,
        1_000,
        &fields,
    )
    .unwrap()
    .json()
    .clone();
    init["partition-specs"] = json!([{
        "spec-id": 0,
        "fields": [{"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}]
    }]);
    init["default-spec-id"] = json!(0);
    init["last-partition-id"] = json!(1000);
    s3.catalog()
        .create_table(&ident, &TableMetadata::validate(init).unwrap())
        .unwrap();

    let opts = CommitOptions::new().with_write_origin(WriteOrigin::Override);
    let io = s3.catalog().store();
    let append_part = |snap_id: i64, region: Option<&str>, rows: &[(i64, i64)], tag: &str| {
        let loaded = s3.catalog().load_table(&ident).unwrap();
        let seq = loaded.metadata.json()["last-sequence-number"]
            .as_u64()
            .unwrap()
            + 1;
        let cur_fields = loaded.metadata.fields();
        let ids: Vec<i64> = rows.iter().map(|(i, _)| *i).collect();
        let regs: Vec<Option<&str>> = rows.iter().map(|_| region).collect();
        let amts: Vec<i64> = rows.iter().map(|(_, a)| *a).collect();
        let mut cols: Vec<arrow_array::ArrayRef> = vec![
            Arc::new(arrow_array::Int64Array::from(ids)),
            Arc::new(arrow_array::StringArray::from(regs)),
            Arc::new(arrow_array::Int64Array::from(amts)),
        ];
        if cur_fields.len() == 4 {
            let notes: Vec<Option<&str>> = rows.iter().map(|_| Some("v2")).collect();
            cols.push(Arc::new(arrow_array::StringArray::from(notes)));
        }
        let batch =
            arrow_array::RecordBatch::try_new(arrow_schema(cur_fields).unwrap(), cols).unwrap();
        let written = write_data_file(cur_fields, &[batch], ParquetCompression::Zstd).unwrap();
        let path = format!("{loc}/data/{tag}-{snap_id}.parquet");
        io.put(&path, &written.bytes).unwrap();
        let entry = Entry {
            content: 0,
            path,
            spec_id: 0,
            partition: BTreeMap::from([(
                "region".to_owned(),
                region.map_or(Literal::Null, |r| Literal::String(r.to_owned())),
            )]),
            size: written.file_size_in_bytes,
            count: written.record_count,
            snapshot: snap_id,
            sequence: seq,
            file_sequence: seq,
            ..Entry::default()
        };
        let mut prior_mfs = Vec::new();
        let mut total_rec = entry.count;
        let mut total_pos = 0u64;
        if let Some(head) = loaded.metadata.current() {
            prior_mfs = manifest::decode_list(head, &io.get(&head.manifest_list).unwrap()).unwrap();
            for e in entries(io.as_ref(), &loaded.metadata, head).unwrap() {
                if e.content == 0 {
                    total_rec += e.count;
                } else {
                    total_pos += e.count;
                }
            }
        }
        let mut snap = Snapshot {
            snapshot_id: snap_id,
            parent_snapshot_id: loaded.metadata.current().map(|x| x.snapshot_id),
            sequence_number: seq,
            timestamp_ms: 10_000 + snap_id * 1_000,
            manifest_list: format!("{loc}/metadata/app-{snap_id}-{seq}.avro"),
            summary: Summary::from([
                ("operation".to_owned(), "append".to_owned()),
                ("total-records".to_owned(), total_rec.to_string()),
                ("total-position-deletes".to_owned(), total_pos.to_string()),
                ("total-equality-deletes".to_owned(), "0".to_owned()),
            ]),
            schema_id: Some(loaded.metadata.schema_id()),
            first_row_id: None,
            added_rows: None,
        };
        let (mf, mfb) = manifest::encode_manifest(
            &loaded.metadata,
            &snap,
            format!("{loc}/metadata/app-{snap_id}-{seq}-d.avro"),
            std::slice::from_ref(&entry),
            &[],
            [snap_id as u8; 16],
        )
        .unwrap();
        io.put(&mf.manifest_path, &mfb).unwrap();
        let mut alloc = vec![mf];
        manifest::allocate_list(&loaded.metadata, &mut snap, &mut alloc).unwrap();
        prior_mfs.extend(alloc);
        io.put(
            &snap.manifest_list,
            &manifest::encode_list(&snap, &prior_mfs, [0x22; 16]).unwrap(),
        )
        .unwrap();
        let next = loaded.metadata.with_snapshot(&snap).unwrap();
        s3.catalog()
            .commit_table_from_loaded(&ident, &loaded, &next, &opts)
            .unwrap();
        entry
    };

    // Initial partitions: 'us', 'eu', 'ap', AND NULL (verifies IS NULL OR NOT IN preservation!).
    let e_us = append_part(1, Some("us"), &[(1, 100), (2, 200)], "us1");
    let _e_eu = append_part(2, Some("eu"), &[(3, 150), (4, 300)], "eu1");
    let e_ap = append_part(3, Some("ap"), &[(5, 80)], "ap1");
    let _e_null = append_part(4, None, &[(6, 120)], "null1");

    let minmax_oracle = "SELECT region, MIN(amt) AS min_amt, MAX(amt) AS max_amt, COUNT(DISTINCT id) AS uniq_ids FROM orders_part WHERE amt > 0 GROUP BY region HAVING MAX(amt) >= 50";
    let ranked_oracle = "SELECT region, id, amt, ROW_NUMBER() OVER (PARTITION BY region ORDER BY amt DESC, id ASC) AS rn FROM orders_part";
    let models = parse_models_sql(&format!(
        "CREATE FLOW TABLE region_minmax FRESHNESS = '1s' AS {minmax_oracle};
         CREATE FLOW TABLE region_ranked FRESHNESS = '1s' AS {ranked_oracle};"
    ))?;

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

    let mut state = BTreeMap::from([(
        "orders_part".to_owned(),
        load_live_state(&wh_dir, "orders_part"),
    )]);

    // Tick 1: initial Full materialization.
    let r1 = controller.run_tick(
        1,
        &["orders_part"],
        &models,
        &mut state,
        10_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r1.executed[0].mode, CascadeMode::Full);
    assert_eq!(r1.executed[1].mode, CascadeMode::Full);
    assert_multiset_parity(&client, "region_minmax", minmax_oracle);
    assert_multiset_parity(&client, "region_ranked", ranked_oracle);

    // Tick 2: append to 'us' ONLY -> BOTH upgrade to AffectedPartitions (L2Incremental)!
    let e_us2 = append_part(5, Some("us"), &[(7, 500)], "us2");
    state.insert(
        "orders_part".to_owned(),
        load_live_state(&wh_dir, "orders_part"),
    );
    let r2 = controller.run_tick(
        2,
        &["orders_part"],
        &models,
        &mut state,
        20_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r2.wake_tier, WakeTier::L2Incremental);
    assert_eq!(r2.executed[0].mode, CascadeMode::AffectedPartitions);
    assert_eq!(r2.executed[1].mode, CascadeMode::AffectedPartitions);
    assert_multiset_parity(&client, "region_minmax", minmax_oracle);
    assert_multiset_parity(&client, "region_ranked", ranked_oracle);

    // Tick 3: Iceberg v3 Puffin DVs deleting current MAX (id=7 in 'us') AND all rows of 'ap'!
    {
        let loaded = s3.catalog().load_table(&ident).unwrap();
        let head = loaded.metadata.current().unwrap();
        let seq = loaded.metadata.json()["last-sequence-number"]
            .as_u64()
            .unwrap()
            + 1;
        let dv_us = write_puffin_dv_for_file(
            &e_us2.path,
            &[0u64].into_iter().collect::<Roaring64Bitmap>(),
            6,
            seq as i64,
        )
        .unwrap();
        let dv_us_path = format!("{loc}/data/dv-us-6.puffin");
        io.put(&dv_us_path, &dv_us.bytes).unwrap();
        let mut d_us = dv_us.entry;
        d_us.path = dv_us_path;
        d_us.spec_id = 0;
        d_us.partition = e_us.partition.clone();
        d_us.snapshot = 6;
        d_us.sequence = seq;
        d_us.file_sequence = seq;

        let dv_ap = write_puffin_dv_for_file(
            &e_ap.path,
            &[0u64].into_iter().collect::<Roaring64Bitmap>(),
            6,
            seq as i64,
        )
        .unwrap();
        let dv_ap_path = format!("{loc}/data/dv-ap-6.puffin");
        io.put(&dv_ap_path, &dv_ap.bytes).unwrap();
        let mut d_ap = dv_ap.entry;
        d_ap.path = dv_ap_path;
        d_ap.spec_id = 0;
        d_ap.partition = e_ap.partition.clone();
        d_ap.snapshot = 6;
        d_ap.sequence = seq;
        d_ap.file_sequence = seq;

        let total_rec: u64 = entries(io.as_ref(), &loaded.metadata, head)
            .unwrap()
            .into_iter()
            .filter(|e| e.content == 0)
            .map(|e| e.count)
            .sum();
        let mut snap = Snapshot {
            snapshot_id: 6,
            parent_snapshot_id: Some(head.snapshot_id),
            sequence_number: seq,
            timestamp_ms: 25_000,
            manifest_list: format!("{loc}/metadata/dv-6.avro"),
            summary: Summary::from([
                ("operation".to_owned(), "delete".to_owned()),
                ("total-records".to_owned(), total_rec.to_string()),
                ("total-position-deletes".to_owned(), "2".to_owned()),
                ("total-equality-deletes".to_owned(), "0".to_owned()),
                ("total-delete-files".to_owned(), "2".to_owned()),
            ]),
            schema_id: Some(0),
            first_row_id: None,
            added_rows: None,
        };
        let (mf_p, b_p) = manifest::encode_manifest(
            &loaded.metadata,
            &snap,
            format!("{loc}/metadata/dv-6-p.avro"),
            &[d_us, d_ap],
            &[],
            [0x61; 16],
        )
        .unwrap();
        io.put(&mf_p.manifest_path, &b_p).unwrap();
        let mut empty_alloc = Vec::new();
        manifest::allocate_list(&loaded.metadata, &mut snap, &mut empty_alloc).unwrap();
        let mut list = manifest::decode_list(head, &io.get(&head.manifest_list).unwrap()).unwrap();
        list.push(mf_p);
        io.put(
            &snap.manifest_list,
            &manifest::encode_list(&snap, &list, [0x62; 16]).unwrap(),
        )
        .unwrap();
        let next = loaded.metadata.with_snapshot(&snap).unwrap();
        s3.catalog()
            .commit_table_from_loaded(&ident, &loaded, &next, &opts)
            .unwrap();
    }
    state.insert(
        "orders_part".to_owned(),
        load_live_state(&wh_dir, "orders_part"),
    );
    let r3 = controller.run_tick(
        3,
        &["orders_part"],
        &models,
        &mut state,
        30_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r3.wake_tier, WakeTier::L2Incremental);
    assert_eq!(r3.executed[0].mode, CascadeMode::AffectedPartitions);
    assert_eq!(r3.executed[1].mode, CascadeMode::AffectedPartitions);
    assert_multiset_parity(&client, "region_minmax", minmax_oracle);
    assert_multiset_parity(&client, "region_ranked", ranked_oracle);

    // Tick 4: in-place MAINTAIN compaction folds the Puffin DV -> NoOp (0 compute jobs)!
    let comp = s3.compact_in_place_maintain(
        "orders_part",
        &AutoOptimizePolicy::default(),
        40_000,
        Some(&WriteOrigin::Override),
        2,
    )?;
    assert!(matches!(comp, InPlaceCompactOutcome::Compacted { .. }));
    state.insert(
        "orders_part".to_owned(),
        load_live_state(&wh_dir, "orders_part"),
    );
    let r4 = controller.run_tick(
        4,
        &["orders_part"],
        &models,
        &mut state,
        50_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r4.wake_tier, WakeTier::L1MetadataOnly);
    assert!(r4.executed.is_empty());

    // Tick 5: schema evolution on source -> safe automatic Full degradation + bit-exact parity!
    {
        let loaded = s3.catalog().load_table(&ident).unwrap();
        let mut evo = loaded.metadata.json().clone();
        evo["schemas"].as_array_mut().unwrap().push(json!({
            "type": "struct",
            "schema-id": 1,
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "region", "required": false, "type": "string"},
                {"id": 3, "name": "amt", "required": true, "type": "long"},
                {"id": 4, "name": "note", "required": false, "type": "string"}
            ]
        }));
        evo["current-schema-id"] = json!(1);
        evo["last-column-id"] = json!(4);
        evo["last-updated-ms"] = json!(60_000);
        s3.catalog()
            .commit_table_from_loaded(
                &ident,
                &loaded,
                &TableMetadata::validate(evo).unwrap(),
                &opts,
            )
            .unwrap();
    }
    let _e_evo = append_part(70_000, Some("eu"), &[(8, 999)], "eu-evo");
    state.insert(
        "orders_part".to_owned(),
        load_live_state(&wh_dir, "orders_part"),
    );
    let r5 = controller.run_tick(
        5,
        &["orders_part"],
        &models,
        &mut state,
        80_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r5.wake_tier, WakeTier::L3FullRecompute);
    assert_eq!(r5.executed[0].mode, CascadeMode::Full);
    assert_eq!(r5.executed[1].mode, CascadeMode::Full);
    assert_multiset_parity(&client, "region_minmax", minmax_oracle);
    assert_multiset_parity(&client, "region_ranked", ranked_oracle);
    Ok(())
}
