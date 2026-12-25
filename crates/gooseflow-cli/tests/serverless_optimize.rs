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
use std::io::BufRead;
use std::io::BufReader;
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;

use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::Summary;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest;
use gooseflow_cli::lambda::run_lambda_runtime;
use gooseflow_cli::run_cli;
use gooseflow_flock::HEALTH_DELETE_ROW_RATIO_PROP;
use gooseflow_flock::HEALTH_PUFFIN_DV_FILES_PROP;
use gooseflow_flock::HEALTH_SMALL_DATA_FILES_PROP;
use gooseflow_flock::HEALTH_UNCLUSTERED_BYTES_PROP;
use gooseflow_flock::S3CasWarehouse;
use serde_json::Value;
use serde_json::json;

fn seed_postberg_table(root: &Path, unclustered_bytes: u64, read_only: bool) -> String {
    let wh = S3CasWarehouse::local(root, "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns, "orders").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();

    let mut init_json = TableMetadata::new(
        3,
        "77777777-8888-4999-8aaa-bbbbbbbbbbbb",
        &loc,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap()
    .json()
    .clone();
    init_json["properties"][MANAGED_BY_PROPERTY] = json!(MANAGED_BY_POSTBERG);
    wh.catalog()
        .create_table(&ident, &TableMetadata::validate(init_json).unwrap())
        .unwrap();

    let opts = CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG));
    let io = wh.catalog().store();
    let mut loaded = wh.catalog().load_table(&ident).unwrap();
    for step in 1..=4i64 {
        let list_path = format!("{loc}/metadata/snap-{step}.avro");
        let summary = Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), (step * 10).to_string()),
            (HEALTH_SMALL_DATA_FILES_PROP.to_owned(), "2".to_owned()),
            (HEALTH_PUFFIN_DV_FILES_PROP.to_owned(), "1".to_owned()),
            (
                HEALTH_DELETE_ROW_RATIO_PROP.to_owned(),
                "0.050000".to_owned(),
            ),
            (
                HEALTH_UNCLUSTERED_BYTES_PROP.to_owned(),
                unclustered_bytes.to_string(),
            ),
        ]);
        let snap = Snapshot {
            snapshot_id: step,
            parent_snapshot_id: loaded.metadata.current().map(|s| s.snapshot_id),
            sequence_number: step as u64,
            timestamp_ms: step * 10_000,
            manifest_list: list_path.clone(),
            summary,
            schema_id: Some(loaded.metadata.schema_id()),
            first_row_id: loaded.metadata.next_row_id(),
            added_rows: Some(10),
        };
        io.put(
            &list_path,
            &manifest::encode_list(&snap, &[], [step as u8; 16]).unwrap(),
        )
        .unwrap();
        let next = loaded.metadata.with_snapshot(&snap).unwrap();
        loaded = wh
            .catalog()
            .commit_table_from_loaded(&ident, &loaded, &next, &opts)
            .unwrap();
    }

    let goosefile = root.join("Goosefile.toml");
    let wh_uri = root.display().to_string();
    std::fs::write(
        &goosefile,
        format!(
            "[defaults]\nuse = \"lake.public\"\n\n[catalogs.lake]\ntype = \"iceberg\"\nuri = \"{wh_uri}\"\nread_only = {read_only}\n"
        ),
    )
    .unwrap();
    goosefile.display().to_string()
}

type RecordedJobs = Arc<Mutex<Vec<(String, Option<String>)>>>;

fn spawn_mock_flock_jobs_server() -> (String, RecordedJobs, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = seen.clone();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut req_line = String::new();
        reader.read_line(&mut req_line).unwrap();
        let mut content_len = 0usize;
        let mut tenant = None;
        loop {
            let mut h = String::new();
            reader.read_line(&mut h).unwrap();
            if h == "\r\n" || h.is_empty() {
                break;
            }
            if let Some((k, v)) = h.split_once(':') {
                if k.eq_ignore_ascii_case("content-length") {
                    content_len = v.trim().parse().unwrap_or(0);
                } else if k.eq_ignore_ascii_case("x-goose-tenant") {
                    tenant = Some(v.trim().to_owned());
                }
            }
        }
        let mut body = vec![0u8; content_len];
        if content_len > 0 {
            reader.read_exact(&mut body).unwrap();
        }
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        seen_clone
            .lock()
            .unwrap()
            .push((parsed["sql"].as_str().unwrap().to_owned(), tenant));
        let resp_body = serde_json::to_vec(&json!({
            "job_id": "job-opt-1",
            "state": "SUCCEEDED",
            "total_rows": 0
        }))
        .unwrap();
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            resp_body.len()
        );
        stream.write_all(resp.as_bytes()).unwrap();
        stream.write_all(&resp_body).unwrap();
    });
    (format!("http://{addr}"), seen, handle)
}

#[test]
fn optimize_cli_enforces_readonly_ownership_qualifies_tables_and_forwards_tenant() {
    // 1. Read-only catalog blocks DelegateRecluster BEFORE contacting Flock (P0-2).
    let ro_dir = tempfile::tempdir().unwrap();
    let ro_gf = seed_postberg_table(ro_dir.path(), 600 << 20, true);
    let ro_err = run_cli(
        "optimize",
        &format!("--workspace={ro_gf}"),
        &[
            "--table=orders".into(),
            "--override-ownership".into(),
            "--endpoint=http://127.0.0.1:1".into(),
            "--now-ms=100000".into(),
        ],
    )
    .unwrap_err();
    assert!(ro_err.to_string().contains("read_only"), "{ro_err}");

    let dir = tempfile::tempdir().unwrap();
    let gf = seed_postberg_table(dir.path(), 600 << 20, false);

    // 2. Dry-run evaluates metadata only using --flag=value syntax and unqualified table name
    //    (P1-4, P1-5).
    let dry = run_cli(
        "optimize",
        &format!("--workspace={gf}"),
        &[
            "--table=orders".into(),
            "--dry-run".into(),
            "--min-snapshots=2".into(),
            "--max-snapshot-age-ms=15000".into(),
            "--now-ms=100000".into(),
        ],
    )
    .unwrap();
    assert_eq!(dry["tables"][0]["table"], "lake.public.orders");
    assert_eq!(dry["tables"][0]["action_taken"], "dry_run");
    assert_eq!(dry["tables"][0]["decision"]["action"], "delegate_recluster");

    // 3. Without --override-ownership, DelegateRecluster on Postberg table fails locally BEFORE
    //    Flock (P0-2).
    let own_err = run_cli(
        "optimize",
        "-w",
        &[
            gf.clone(),
            "--table=orders".into(),
            "--endpoint=http://127.0.0.1:1".into(),
            "--now-ms=100000".into(),
        ],
    )
    .unwrap_err();
    assert!(own_err.to_string().contains("ownership"), "{own_err}");

    // 4. DelegateRecluster + --override-ownership qualifies SQL, forwards X-Goose-Tenant (P1-1),
    //    and expires.
    let (endpoint, seen, server) = spawn_mock_flock_jobs_server();
    let delegated = run_cli(
        "optimize",
        "-w",
        &[
            gf.clone(),
            "--table=LAKE.public.orders".into(),
            "--override-ownership".into(),
            "--tenant=acme-prod".into(),
            "--endpoint".into(),
            endpoint,
            "--min-snapshots=2".into(),
            "--max-snapshot-age-ms=15000".into(),
            "--now-ms=100000".into(),
        ],
    )
    .unwrap();
    server.join().unwrap();
    assert_eq!(
        delegated["tables"][0]["action_taken"],
        "delegated_recluster"
    );
    assert_eq!(delegated["tables"][0]["delegated_job_id"], "job-opt-1");
    assert_eq!(delegated["tables"][0]["expired_snapshots"], json!([1, 2]));
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        &[(
            "OPTIMIZE TABLE lake.public.orders".to_owned(),
            Some("acme-prod".to_owned())
        )]
    );

    // 5. Subsequent run with recluster threshold disabled is a zero-write NoOp.
    let noop = run_cli(
        "optimize",
        "-w",
        &[
            gf,
            "--table=lake.public.orders".into(),
            "--unclustered-mb=0".into(),
            "--min-snapshots=2".into(),
            "--max-snapshot-age-ms=15000".into(),
            "--now-ms=100000".into(),
        ],
    )
    .unwrap();
    assert_eq!(noop["tables"][0]["action_taken"], "noop");
}

#[test]
fn aws_lambda_custom_runtime_handles_partial_policy_eventbridge_chunked_errors_and_eof() {
    let dir = tempfile::tempdir().unwrap();
    let gf = seed_postberg_table(dir.path(), 1 << 20, false);

    // Partial policy (only 2 of 7 fields) via EventBridge `detail` (P1-2).
    let ev1 = json!({
        "source": "aws.events",
        "detail-type": "Scheduled Event",
        "detail": {
            "workspace": gf,
            "tables": ["orders"],
            "policy": {"min_snapshots_to_keep": 4, "max_snapshot_age_ms": 100_000},
            "now_ms": 100_000
        }
    })
    .to_string();
    // Chunked transfer with partial policy expiring snapshots.
    let ev2 = json!({
        "workspace": gf,
        "tables": ["lake.public.orders"],
        "override_ownership": true,
        "policy": {"min_snapshots_to_keep": 2, "max_snapshot_age_ms": 15_000},
        "now_ms": 100_000
    })
    .to_string();
    // Unknown field (`dryRun` typo) MUST fail closed via deny_unknown_fields -> /error (P1-2).
    let ev3 = json!({
        "workspace": gf,
        "tables": ["lake.public.orders"],
        "dryRun": true
    })
    .to_string();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let recorded = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let rec_clone = recorded.clone();

    let server = thread::spawn(move || {
        let events = [
            ("req-1", ev1, false),
            ("req-2", ev2, true),
            ("req-3", ev3, false),
        ];
        for (req_id, payload, chunked) in events {
            let (mut s, _) = listener.accept().unwrap();
            let mut r = BufReader::new(s.try_clone().unwrap());
            let mut line = String::new();
            r.read_line(&mut line).unwrap();
            assert!(line.starts_with("GET /2018-06-01/runtime/invocation/next "));
            loop {
                let mut h = String::new();
                r.read_line(&mut h).unwrap();
                if h == "\r\n" || h.is_empty() {
                    break;
                }
            }
            if chunked {
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nLambda-Runtime-Aws-Request-Id: {req_id}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
                    payload.len(),
                    payload
                );
                s.write_all(resp.as_bytes()).unwrap();
            } else {
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nLambda-Runtime-Aws-Request-Id: {req_id}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    payload.len(),
                    payload
                );
                s.write_all(resp.as_bytes()).unwrap();
            }
            drop(s);

            let (mut s2, _) = listener.accept().unwrap();
            let mut r2 = BufReader::new(s2.try_clone().unwrap());
            let mut line2 = String::new();
            r2.read_line(&mut line2).unwrap();
            let mut len = 0usize;
            loop {
                let mut h = String::new();
                r2.read_line(&mut h).unwrap();
                if h == "\r\n" || h.is_empty() {
                    break;
                }
                if let Some((k, v)) = h.split_once(':')
                    && k.eq_ignore_ascii_case("content-length")
                {
                    len = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0u8; len];
            r2.read_exact(&mut body).unwrap();
            let path = line2.split_whitespace().nth(1).unwrap().to_owned();
            let parsed: Value = serde_json::from_slice(&body).unwrap();
            rec_clone.lock().unwrap().push((path, parsed));
            s2.write_all(
                b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .unwrap();
        }
    });

    run_lambda_runtime(&addr.to_string(), Some(3)).unwrap();
    server.join().unwrap();

    let got = recorded.lock().unwrap();
    assert_eq!(got.len(), 3);
    assert_eq!(got[0].0, "/2018-06-01/runtime/invocation/req-1/response");
    assert_eq!(got[0].1["tables"][0]["action_taken"], "noop");
    assert_eq!(got[1].0, "/2018-06-01/runtime/invocation/req-2/response");
    assert_eq!(got[1].1["tables"][0]["action_taken"], "expired_snapshots");
    assert_eq!(got[1].1["tables"][0]["expired_snapshots"], json!([1, 2]));
    assert_eq!(got[2].0, "/2018-06-01/runtime/invocation/req-3/error");
    assert_eq!(got[2].1["errorType"], "GooseFlow.OptimizeError");

    // Premature EOF during HTTP headers fails closed instead of running default request (P0-3).
    let eof_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let eof_addr = eof_listener.local_addr().unwrap();
    let eof_server = thread::spawn(move || {
        let (mut s, _) = eof_listener.accept().unwrap();
        s.write_all(b"HTTP/1.1 200 OK\r\nLambda-Runtime-Aws-Request-Id: req-eof\r\n")
            .unwrap();
        drop(s);
        // Best-effort /init/error connection (optional).
        if let Ok((mut s2, _)) = eof_listener.accept() {
            let _ = s2.write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n");
        }
    });
    assert!(run_lambda_runtime(&eof_addr.to_string(), Some(1)).is_err());
    eof_server.join().unwrap();
}
