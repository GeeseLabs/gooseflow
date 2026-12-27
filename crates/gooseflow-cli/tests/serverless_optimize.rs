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

use goose_iceberg_arrow::ParquetCompression;
use goose_iceberg_arrow::arrow_schema;
use goose_iceberg_arrow::write_data_file;
use goose_iceberg_arrow::write_puffin_dv_for_file;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::entries;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::Summary;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest;
use goose_iceberg_spec::puffin::Roaring64Bitmap;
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
            "[defaults]\ncatalog = \"lake.public\"\n\n[catalogs.lake]\ntype = \"iceberg\"\nuri = \"{wh_uri}\"\nread_only = {read_only}\n"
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

    // Premature EOF during HTTP headers fails closed without posting `/runtime/init/error`
    // (AWS Lambda rejects `/init/error` with HTTP 403 once `/invocation/next` has started).
    let eof_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let eof_addr = eof_listener.local_addr().unwrap();
    let unexpected_second_conn = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let unexpected_flag = unexpected_second_conn.clone();
    let eof_server = thread::spawn(move || {
        let (mut s, _) = eof_listener.accept().unwrap();
        s.write_all(b"HTTP/1.1 200 OK\r\nLambda-Runtime-Aws-Request-Id: req-eof\r\n")
            .unwrap();
        drop(s);
        eof_listener.set_nonblocking(true).unwrap();
        thread::sleep(std::time::Duration::from_millis(50));
        if eof_listener.accept().is_ok() {
            unexpected_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    });
    assert!(run_lambda_runtime(&eof_addr.to_string(), Some(1)).is_err());
    eof_server.join().unwrap();
    assert!(
        !unexpected_second_conn.load(std::sync::atomic::Ordering::SeqCst),
        "must not POST /runtime/init/error after /invocation/next"
    );
}

#[test]
fn optimize_cli_executes_in_place_maintain_and_reports_compact_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns, "metrics").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();

    let fields = vec![Field::new(1, "id", "long", true)];
    let init = TableMetadata::new(
        3,
        "99999999-aaaa-4bbb-8ccc-dddddddddddd",
        &loc,
        1_000,
        &fields,
    )
    .unwrap();
    wh.catalog().create_table(&ident, &init).unwrap();

    let opts = CommitOptions::new().with_write_origin(WriteOrigin::Override);
    let io = wh.catalog().store();
    let make_parquet = |vals: &[i64]| {
        let batch = arrow_array::RecordBatch::try_new(
            arrow_schema(&fields).unwrap(),
            vec![Arc::new(arrow_array::Int64Array::from(vals.to_vec()))],
        )
        .unwrap();
        write_data_file(&fields, &[batch], ParquetCompression::Zstd).unwrap()
    };

    // Snapshot 1: file 1 [10, 20]
    let w1 = make_parquet(&[10, 20]);
    let p1 = format!("{loc}/data/f1.parquet");
    io.put(&p1, &w1.bytes).unwrap();
    let e1 = Entry {
        content: 0,
        path: p1.clone(),
        size: w1.file_size_in_bytes,
        count: 2,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let loaded0 = wh.catalog().load_table(&ident).unwrap();
    let mut s1 = Snapshot {
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 10_000,
        manifest_list: format!("{loc}/metadata/s1.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), "2".to_owned()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let (mf1, b1) = manifest::encode_manifest(
        &loaded0.metadata,
        &s1,
        format!("{loc}/metadata/s1-d.avro"),
        std::slice::from_ref(&e1),
        &[],
        [1; 16],
    )
    .unwrap();
    io.put(&mf1.manifest_path, &b1).unwrap();
    let mut l1 = vec![mf1];
    manifest::allocate_list(&loaded0.metadata, &mut s1, &mut l1).unwrap();
    io.put(
        &s1.manifest_list,
        &manifest::encode_list(&s1, &l1, [2; 16]).unwrap(),
    )
    .unwrap();
    let loaded1 = wh
        .catalog()
        .commit_table_from_loaded(
            &ident,
            &loaded0,
            &loaded0.metadata.with_snapshot(&s1).unwrap(),
            &opts,
        )
        .unwrap();

    // Snapshot 2: file 2 [30] + Puffin DV deleting pos 0 (value=10) from file 1.
    let w2 = make_parquet(&[30]);
    let p2 = format!("{loc}/data/f2.parquet");
    io.put(&p2, &w2.bytes).unwrap();
    let e2 = Entry {
        content: 0,
        path: p2,
        size: w2.file_size_in_bytes,
        count: 1,
        snapshot: 2,
        sequence: 2,
        file_sequence: 2,
        ..Entry::default()
    };
    let dv = write_puffin_dv_for_file(&p1, &[0u64].into_iter().collect::<Roaring64Bitmap>(), 2, 2)
        .unwrap();
    let dv_path = format!("{loc}/data/dv1.puffin");
    io.put(&dv_path, &dv.bytes).unwrap();
    let mut e_dv = dv.entry;
    e_dv.path = dv_path;
    e_dv.snapshot = 2;
    e_dv.sequence = 2;
    e_dv.file_sequence = 2;
    let mut s2 = Snapshot {
        snapshot_id: 2,
        parent_snapshot_id: Some(1),
        sequence_number: 2,
        timestamp_ms: 20_000,
        manifest_list: format!("{loc}/metadata/s2.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), "3".to_owned()),
            ("total-position-deletes".to_owned(), "1".to_owned()),
            ("total-delete-files".to_owned(), "1".to_owned()),
            (HEALTH_SMALL_DATA_FILES_PROP.to_owned(), "2".to_owned()),
            (HEALTH_PUFFIN_DV_FILES_PROP.to_owned(), "1".to_owned()),
            (
                HEALTH_DELETE_ROW_RATIO_PROP.to_owned(),
                "0.333333".to_owned(),
            ),
            (HEALTH_UNCLUSTERED_BYTES_PROP.to_owned(), "1024".to_owned()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let (mf2_d, b2_d) = manifest::encode_manifest(
        &loaded1.metadata,
        &s2,
        format!("{loc}/metadata/s2-d.avro"),
        &[e2],
        &[],
        [3; 16],
    )
    .unwrap();
    io.put(&mf2_d.manifest_path, &b2_d).unwrap();
    let (mf2_p, b2_p) = manifest::encode_manifest(
        &loaded1.metadata,
        &s2,
        format!("{loc}/metadata/s2-p.avro"),
        &[e_dv],
        &[],
        [4; 16],
    )
    .unwrap();
    io.put(&mf2_p.manifest_path, &b2_p).unwrap();
    let mut alloc2 = vec![mf2_d];
    manifest::allocate_list(&loaded1.metadata, &mut s2, &mut alloc2).unwrap();
    let l2 = vec![l1[0].clone(), alloc2[0].clone(), mf2_p];
    io.put(
        &s2.manifest_list,
        &manifest::encode_list(&s2, &l2, [5; 16]).unwrap(),
    )
    .unwrap();
    wh.catalog()
        .commit_table_from_loaded(
            &ident,
            &loaded1,
            &loaded1.metadata.with_snapshot(&s2).unwrap(),
            &opts,
        )
        .unwrap();

    let goosefile = dir.path().join("Goosefile.toml");
    std::fs::write(
        &goosefile,
        format!(
            "[defaults]\ncatalog = \"lake.public\"\n\n[catalogs.lake]\ntype = \"iceberg\"\nuri = \"{}\"\nread_only = false\n",
            dir.path().display()
        ),
    )
    .unwrap();

    let out = run_cli(
        "optimize",
        &format!("--workspace={}", goosefile.display()),
        &[
            "--table=metrics".into(),
            "--small-file-threshold=2".into(),
            "--puffin-dv-threshold=1".into(),
            "--min-snapshots=1".into(),
            "--max-snapshot-age-ms=10000".into(),
            "--now-ms=100000".into(),
        ],
    )
    .unwrap();
    assert_eq!(
        out["tables"][0]["action_taken"],
        "compacted_in_place_and_expired_snapshots"
    );
    assert_eq!(out["tables"][0]["compact_outcome"]["status"], "compacted");
    assert_eq!(
        out["tables"][0]["compact_outcome"]["replaced_data_files"],
        2
    );
    assert_eq!(
        out["tables"][0]["compact_outcome"]["folded_delete_files"],
        1
    );
    assert_eq!(out["tables"][0]["compact_outcome"]["live_rows"], 2);
    assert_eq!(out["tables"][0]["expired_snapshots"], json!([1, 2]));

    let loaded_final = wh.catalog().load_table(&ident).unwrap();
    let live_final = entries(
        io.as_ref(),
        &loaded_final.metadata,
        loaded_final.metadata.current().unwrap(),
    )
    .unwrap();
    assert_eq!(live_final.len(), 1);
    assert_eq!(live_final[0].count, 2);
}

#[test]
fn optimize_cli_override_ownership_propagates_override_write_origin_over_http() {
    let dir = tempfile::tempdir().unwrap();
    let gf = seed_postberg_table(dir.path(), 600 << 20, false);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let captured_origin = Arc::new(Mutex::new(Value::Null));
    let captured_clone = captured_origin.clone();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let mut content_len = 0usize;
        loop {
            let mut h = String::new();
            reader.read_line(&mut h).unwrap();
            if h == "\r\n" || h.is_empty() {
                break;
            }
            if let Some((k, v)) = h.split_once(':')
                && k.eq_ignore_ascii_case("content-length")
            {
                content_len = v.trim().parse().unwrap_or(0);
            }
        }
        let mut body = vec![0u8; content_len];
        if content_len > 0 {
            reader.read_exact(&mut body).unwrap();
        }
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        *captured_clone.lock().unwrap() = parsed["write_origin"].clone();
        let resp_body = serde_json::to_vec(&json!({
            "job_id": "job-override-1",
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

    let delegated = run_cli(
        "optimize",
        "-w",
        &[
            gf,
            "--table=orders".into(),
            "--override-ownership".into(),
            "--endpoint".into(),
            format!("http://{addr}"),
            "--now-ms=45000".into(),
        ],
    )
    .unwrap();
    server.join().unwrap();
    assert_eq!(
        delegated["tables"][0]["action_taken"],
        "delegated_recluster"
    );
    assert_eq!(*captured_origin.lock().unwrap(), json!("override"));

    // Without `--override-ownership` on an unowned table, `optimize` sends
    // `{"managed": "gooseflow"}` over HTTP.
    let unowned_dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(unowned_dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns, "events").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();
    let init = TableMetadata::new(
        3,
        "88888888-9999-4aaa-8bbb-cccccccccccc",
        &loc,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap();
    wh.catalog().create_table(&ident, &init).unwrap();
    let loaded = wh.catalog().load_table(&ident).unwrap();
    let list_path = format!("{loc}/metadata/snap-1.avro");
    let snap = Snapshot {
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 10_000,
        manifest_list: list_path.clone(),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), "10".to_owned()),
            (
                HEALTH_UNCLUSTERED_BYTES_PROP.to_owned(),
                (600u64 << 20).to_string(),
            ),
        ]),
        schema_id: Some(0),
        first_row_id: Some(0),
        added_rows: Some(10),
    };
    wh.catalog()
        .store()
        .put(
            &list_path,
            &manifest::encode_list(&snap, &[], [1; 16]).unwrap(),
        )
        .unwrap();
    let next = loaded.metadata.with_snapshot(&snap).unwrap();
    wh.catalog()
        .commit_table_from_loaded(&ident, &loaded, &next, &CommitOptions::new())
        .unwrap();
    let unowned_gf = unowned_dir.path().join("Goosefile.toml");
    std::fs::write(
        &unowned_gf,
        format!(
            "[defaults]\ncatalog = \"lake\"\n\n[catalogs.lake]\ntype = \"iceberg\"\nuri = \"{}\"\nread_only = false\n",
            unowned_dir.path().display()
        ),
    )
    .unwrap();

    let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let captured_origin_2 = Arc::new(Mutex::new(Value::Null));
    let captured_clone_2 = captured_origin_2.clone();
    let server2 = thread::spawn(move || {
        let (mut stream, _) = listener2.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let mut content_len = 0usize;
        loop {
            let mut h = String::new();
            reader.read_line(&mut h).unwrap();
            if h == "\r\n" || h.is_empty() {
                break;
            }
            if let Some((k, v)) = h.split_once(':')
                && k.eq_ignore_ascii_case("content-length")
            {
                content_len = v.trim().parse().unwrap_or(0);
            }
        }
        let mut body = vec![0u8; content_len];
        if content_len > 0 {
            reader.read_exact(&mut body).unwrap();
        }
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        *captured_clone_2.lock().unwrap() = parsed["write_origin"].clone();
        let resp_body = serde_json::to_vec(&json!({
            "job_id": "job-managed-1",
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

    let delegated2 = run_cli(
        "optimize",
        "-w",
        &[
            unowned_gf.display().to_string(),
            "--table=lake.public.events".into(),
            "--endpoint".into(),
            format!("http://{addr2}"),
            "--now-ms=45000".into(),
        ],
    )
    .unwrap();
    server2.join().unwrap();
    assert_eq!(
        delegated2["tables"][0]["action_taken"],
        "delegated_recluster"
    );
    assert_eq!(
        *captured_origin_2.lock().unwrap(),
        json!({"managed": "gooseflow"})
    );
}

#[test]
fn optimize_cli_auto_delegates_requires_delegation_or_fails_closed_without_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns, "big_files").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();

    let fields = vec![Field::new(1, "id", "long", true)];
    let init = TableMetadata::new(
        3,
        "12345678-aaaa-4bbb-8ccc-dddddddddddd",
        &loc,
        1_000,
        &fields,
    )
    .unwrap();
    wh.catalog().create_table(&ident, &init).unwrap();

    let io = wh.catalog().store();
    let batch = arrow_array::RecordBatch::try_new(
        arrow_schema(&fields).unwrap(),
        vec![Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3, 4]))],
    )
    .unwrap();
    let w = write_data_file(&fields, &[batch], ParquetCompression::Zstd).unwrap();
    let p1 = format!("{loc}/data/f1.parquet");
    let p2 = format!("{loc}/data/f2.parquet");
    io.put(&p1, &w.bytes).unwrap();
    io.put(&p2, &w.bytes).unwrap();
    // Mark files as > 1 MiB in manifest so a 1 MiB in-place budget (256 KiB after 4x headroom)
    // triggers `RequiresDelegation`.
    let e1 = Entry {
        content: 0,
        path: p1,
        size: 1 << 20,
        count: 4,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let e2 = Entry {
        content: 0,
        path: p2,
        size: 1 << 20,
        count: 4,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let loaded0 = wh.catalog().load_table(&ident).unwrap();
    let mut s1 = Snapshot {
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 10_000,
        manifest_list: format!("{loc}/metadata/s1.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), "8".to_owned()),
            (HEALTH_SMALL_DATA_FILES_PROP.to_owned(), "2".to_owned()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let (mf1, b1) = manifest::encode_manifest(
        &loaded0.metadata,
        &s1,
        format!("{loc}/metadata/s1-d.avro"),
        &[e1, e2],
        &[],
        [7; 16],
    )
    .unwrap();
    io.put(&mf1.manifest_path, &b1).unwrap();
    let mut l1 = vec![mf1];
    manifest::allocate_list(&loaded0.metadata, &mut s1, &mut l1).unwrap();
    io.put(
        &s1.manifest_list,
        &manifest::encode_list(&s1, &l1, [8; 16]).unwrap(),
    )
    .unwrap();
    wh.catalog()
        .commit_table_from_loaded(
            &ident,
            &loaded0,
            &loaded0.metadata.with_snapshot(&s1).unwrap(),
            &CommitOptions::new(),
        )
        .unwrap();

    let goosefile = dir.path().join("Goosefile.toml");
    std::fs::write(
        &goosefile,
        format!(
            "[defaults]\ncatalog = \"lake\"\n\n[catalogs.lake]\ntype = \"iceberg\"\nuri = \"{}\"\nread_only = false\n",
            dir.path().display()
        ),
    )
    .unwrap();

    // 1. Without a compute endpoint, `RequiresDelegation` MUST fail closed instead of succeeding.
    let err = run_cli(
        "optimize",
        &format!("--workspace={}", goosefile.display()),
        &[
            "--table=lake.public.big_files".into(),
            "--small-file-threshold=2".into(),
            "--memory-budget-mb=1".into(),
            "--now-ms=20000".into(),
        ],
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("requires compute delegation"),
        "{err}"
    );

    // 2. With a compute endpoint, `RequiresDelegation` auto-routes to `OPTIMIZE TABLE` with a
    //    deterministic idempotency key.
    let (endpoint, seen, server) = spawn_mock_flock_jobs_server();
    let out = run_cli(
        "optimize",
        &format!("--workspace={}", goosefile.display()),
        &[
            "--table=lake.public.big_files".into(),
            "--small-file-threshold=2".into(),
            "--memory-budget-mb=1".into(),
            "--endpoint".into(),
            endpoint,
            "--now-ms=20000".into(),
        ],
    )
    .unwrap();
    server.join().unwrap();
    assert_eq!(out["tables"][0]["action_taken"], "delegated_recluster");
    assert_eq!(out["tables"][0]["delegated_job_id"], "job-opt-1");
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        &[("OPTIMIZE TABLE lake.public.big_files".to_owned(), None)]
    );
}

#[test]
fn aws_lambda_enforces_deadline_reserve_and_cancels_slow_flock_job() {
    let dir = tempfile::tempdir().unwrap();
    let gf = seed_postberg_table(dir.path(), 600 << 20, false);

    // Slow mock Flock server: submit returns RUNNING, poll returns RUNNING, cancel succeeds.
    let flock_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let flock_addr = flock_listener.local_addr().unwrap();
    let saw_cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_flock = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let saw_idem = Arc::new(Mutex::new(Option::<String>::None));
    let cancel_flag = saw_cancel.clone();
    let stop_flag = stop_flock.clone();
    let idem_slot = saw_idem.clone();
    let flock_server = thread::spawn(move || {
        for _ in 0..8 {
            let Ok((mut stream, _)) = flock_listener.accept() else {
                break;
            };
            if stop_flag.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                continue;
            }
            let mut content_len = 0usize;
            loop {
                let mut h = String::new();
                reader.read_line(&mut h).unwrap();
                if h == "\r\n" || h.is_empty() {
                    break;
                }
                if let Some((k, v)) = h.split_once(':')
                    && k.eq_ignore_ascii_case("content-length")
                {
                    content_len = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0u8; content_len];
            if content_len > 0 {
                reader.read_exact(&mut body).unwrap();
            }
            let resp_val = if line.starts_with("POST /api/v1/jobs ") {
                let parsed: Value = serde_json::from_slice(&body).unwrap();
                *idem_slot.lock().unwrap() = parsed["idempotency_key"].as_str().map(str::to_owned);
                json!({"job_id": "job-slow-1", "state": "RUNNING"})
            } else if line.starts_with("DELETE /api/v1/jobs/") {
                cancel_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                let resp_body =
                    serde_json::to_vec(&json!({"job_id": "job-slow-1", "state": "CANCELLED"}))
                        .unwrap();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    resp_body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.write_all(&resp_body);
                break;
            } else {
                thread::sleep(std::time::Duration::from_millis(300));
                json!({"job_id": "job-slow-1", "state": "RUNNING"})
            };
            let resp_body = serde_json::to_vec(&resp_val).unwrap();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                resp_body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.write_all(&resp_body);
        }
    });

    let ev_short = json!({
        "workspace": gf,
        "tables": ["orders"],
        "override_ownership": true,
        "endpoint": format!("http://{flock_addr}"),
        "now_ms": 100_000
    })
    .to_string();
    let ev_timeout = ev_short.clone();

    let lambda_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let lambda_addr = lambda_listener.local_addr().unwrap();
    let recorded = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let rec_clone = recorded.clone();
    let lambda_server = thread::spawn(move || {
        let cases = [
            // Inside 2s cleanup reserve -> immediate /error without contacting Flock.
            ("req-short", 500i64, ev_short),
            // ~900 ms usable time after 2s reserve (computed fresh on accept) -> contacts Flock,
            // hits deadline during 300ms polls, cancels job cleanly.
            ("req-timeout", 2_900i64, ev_timeout),
        ];
        for (req_id, offset_ms, payload) in cases {
            let (mut s, _) = lambda_listener.accept().unwrap();
            let mut r = BufReader::new(s.try_clone().unwrap());
            let mut line = String::new();
            r.read_line(&mut line).unwrap();
            loop {
                let mut h = String::new();
                r.read_line(&mut h).unwrap();
                if h == "\r\n" || h.is_empty() {
                    break;
                }
            }
            let deadline_ms = gooseflow_flock::current_utc_ms() + offset_ms;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nLambda-Runtime-Aws-Request-Id: {req_id}\r\nLambda-Runtime-Deadline-Ms: {deadline_ms}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload.len(),
                payload
            );
            s.write_all(resp.as_bytes()).unwrap();
            drop(s);

            let (mut s2, _) = lambda_listener.accept().unwrap();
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

    run_lambda_runtime(&lambda_addr.to_string(), Some(2)).unwrap();
    lambda_server.join().unwrap();
    stop_flock.store(true, std::sync::atomic::Ordering::SeqCst);
    let _ = std::net::TcpStream::connect(flock_addr);
    flock_server.join().unwrap();

    let got = recorded.lock().unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].0, "/2018-06-01/runtime/invocation/req-short/error");
    assert!(
        got[0].1["errorMessage"]
            .as_str()
            .unwrap()
            .contains("cleanup reserve")
    );
    assert_eq!(got[1].0, "/2018-06-01/runtime/invocation/req-timeout/error");
    assert!(
        saw_cancel.load(std::sync::atomic::Ordering::SeqCst),
        "timed-out delegated Flock job must be cancelled before Lambda exits"
    );
    assert!(
        saw_idem
            .lock()
            .unwrap()
            .as_deref()
            .is_some_and(|k| k.starts_with("gf-opt:lake.public.orders:") && k.len() <= 88),
        "delegated job must bind fixed-length deterministic idempotency_key without request_id"
    );
}

#[test]
fn optimize_idempotency_key_avoids_truncation_normalization_and_retry_drift() {
    use goose_iceberg_catalog::WriteOrigin;
    use gooseflow_flock::optimize_idempotency_key;

    let long_prefix = "a".repeat(130);
    let t1 = format!("lake.public.{long_prefix}_alpha");
    let t2 = format!("lake.public.{long_prefix}_beta");
    let k1_s1 = optimize_idempotency_key(&t1, Some(100), None);
    let k1_s2 = optimize_idempotency_key(&t1, Some(101), None);
    let k2_s1 = optimize_idempotency_key(&t2, Some(100), None);
    assert!(k1_s1.len() <= 88 && k1_s2.len() <= 88 && k2_s1.len() <= 88);
    assert_ne!(k1_s1, k1_s2, "snapshot_id must never be truncated away");
    assert_ne!(k1_s1, k2_s1, "long table suffix must never collide");

    let k_dollar = optimize_idempotency_key("lake.public.a$b", Some(7), None);
    let k_under = optimize_idempotency_key("lake.public.a_b", Some(7), None);
    assert_ne!(k_dollar, k_under, "$ vs _ normalization must not collide");

    let k_default = optimize_idempotency_key("lake.public.orders", Some(7), None);
    let k_override =
        optimize_idempotency_key("lake.public.orders", Some(7), Some(&WriteOrigin::Override));
    assert_ne!(k_default, k_override, "origin must differentiate keys");
    assert_eq!(
        k_default,
        optimize_idempotency_key("lake.public.orders", Some(7), None),
        "retries for the same (table, snapshot_id, origin) must reuse the exact key"
    );
}

#[test]
fn flock_http_client_enforces_total_deadline_against_slow_drip_server() {
    use std::time::Duration;
    use std::time::Instant;

    use gooseflow_flock::FlockClientConfig;
    use gooseflow_flock::FlockExecutor;
    use gooseflow_flock::FlockJobRequest;
    use gooseflow_flock::HttpFlockClient;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 512];
            let _ = stream.read(&mut buf);
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4096\r\n\r\n");
            // Drip 1 byte every 40ms for 2 seconds; per-read SO_RCVTIMEO alone would never fire.
            for _ in 0..50 {
                if stream.write_all(b" ").is_err() {
                    break;
                }
                thread::sleep(Duration::from_millis(40));
            }
        }
    });

    let cfg = FlockClientConfig::new(format!("http://{addr}"));
    let client = HttpFlockClient::new(cfg)
        .unwrap()
        .with_deadline(Some(Instant::now() + Duration::from_millis(220)));
    let started = Instant::now();
    let err = client
        .submit(&FlockJobRequest {
            sql: "SELECT 1".into(),
            ..Default::default()
        })
        .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "slow-drip response must terminate at total deadline; elapsed={:?}, err={err:#}",
        started.elapsed()
    );
    srv.join().unwrap();
}

#[test]
fn in_place_maintain_succeeds_when_shared_goosefile_compute_connection_is_unresolvable() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns, "local_small").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();
    let fields = vec![Field::new(1, "id", "long", true)];
    let init = TableMetadata::new(
        3,
        "23456789-aaaa-4bbb-8ccc-dddddddddddd",
        &loc,
        1_000,
        &fields,
    )
    .unwrap();
    wh.catalog().create_table(&ident, &init).unwrap();
    let io = wh.catalog().store();
    let write_small = |name: &str, vals: Vec<i64>| {
        let batch = arrow_array::RecordBatch::try_new(
            arrow_schema(&fields).unwrap(),
            vec![Arc::new(arrow_array::Int64Array::from(vals))],
        )
        .unwrap();
        let w = write_data_file(&fields, &[batch], ParquetCompression::Zstd).unwrap();
        let path = format!("{loc}/data/{name}.parquet");
        io.put(&path, &w.bytes).unwrap();
        (path, w.file_size_in_bytes, w.record_count)
    };
    let (p1, s1, c1) = write_small("s1", vec![1, 2]);
    let (p2, s2, c2) = write_small("s2", vec![3, 4]);
    let loaded0 = wh.catalog().load_table(&ident).unwrap();
    let e1 = Entry {
        content: 0,
        path: p1,
        size: s1,
        count: c1,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let e2 = Entry {
        content: 0,
        path: p2,
        size: s2,
        count: c2,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let mut snap = Snapshot {
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 10_000,
        manifest_list: format!("{loc}/metadata/ls1.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), "4".to_owned()),
            ("total-position-deletes".to_owned(), "0".to_owned()),
            ("total-equality-deletes".to_owned(), "0".to_owned()),
            ("total-delete-files".to_owned(), "0".to_owned()),
            (HEALTH_SMALL_DATA_FILES_PROP.to_owned(), "2".to_owned()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let (mf, mb) = manifest::encode_manifest(
        &loaded0.metadata,
        &snap,
        format!("{loc}/metadata/ls1-d.avro"),
        &[e1, e2],
        &[],
        [9; 16],
    )
    .unwrap();
    io.put(&mf.manifest_path, &mb).unwrap();
    let mut list = vec![mf];
    manifest::allocate_list(&loaded0.metadata, &mut snap, &mut list).unwrap();
    io.put(
        &snap.manifest_list,
        &manifest::encode_list(&snap, &list, [10; 16]).unwrap(),
    )
    .unwrap();
    wh.catalog()
        .commit_table_from_loaded(
            &ident,
            &loaded0,
            &loaded0.metadata.with_snapshot(&snap).unwrap(),
            &CommitOptions::new(),
        )
        .unwrap();

    // Client specifies a named compute connection that does NOT exist in client config;
    // pure local in-place compaction MUST still succeed without failing in Phase 1.
    let gf = dir.path().join("Goosefile.toml");
    std::fs::write(
        &gf,
        format!(
            "[defaults]\ncatalog = \"lake\"\n\n[catalogs.lake]\ntype = \"iceberg\"\nuri = \"{}\"\nread_only = false\n",
            dir.path().display()
        ),
    )
    .unwrap();

    let out = run_cli(
        "optimize",
        &format!("--workspace={}", gf.display()),
        &[
            "--table=lake.public.local_small".into(),
            "--connection=nonexistent_prod_cluster".into(),
            "--small-file-threshold=2".into(),
            "--override-ownership".into(),
            "--now-ms=20000".into(),
        ],
    )
    .unwrap();
    assert_eq!(out["tables"][0]["action_taken"], "compacted_in_place");
}

#[test]
fn external_spark_pyiceberg_standard_summary_commit_triggers_in_place_compaction_and_converges() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns, "spark_events").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();
    let fields = vec![Field::new(1, "id", "long", true)];
    // Unmanaged Iceberg v3 table created by an external engine (no `goose.managed_by` property).
    let init = TableMetadata::new(
        3,
        "99999999-aaaa-4bbb-8ccc-eeeeeeeeeeee",
        &loc,
        1_000,
        &fields,
    )
    .unwrap();
    wh.catalog().create_table(&ident, &init).unwrap();

    let io = wh.catalog().store();
    let mut data_entries = Vec::new();
    let mut total_files_size = 0u64;
    for (idx, rows) in [vec![10i64, 20], vec![30, 40], vec![50, 60], vec![70, 80]]
        .into_iter()
        .enumerate()
    {
        let batch = arrow_array::RecordBatch::try_new(
            arrow_schema(&fields).unwrap(),
            vec![Arc::new(arrow_array::Int64Array::from(rows))],
        )
        .unwrap();
        let written = write_data_file(&fields, &[batch], ParquetCompression::Zstd).unwrap();
        let path = format!("{loc}/data/spark-part-{idx}.parquet");
        io.put(&path, &written.bytes).unwrap();
        total_files_size += written.file_size_in_bytes;
        data_entries.push(Entry {
            content: 0,
            path,
            size: written.file_size_in_bytes,
            count: written.record_count,
            snapshot: 101,
            sequence: 1,
            file_sequence: 1,
            ..Entry::default()
        });
    }

    // Attach 1 Puffin DV deleting row position 1 (value 20) from spark-part-0.parquet.
    let mut bitmap = Roaring64Bitmap::new();
    bitmap.insert(1);
    let puffin = write_puffin_dv_for_file(&data_entries[0].path, &bitmap, 1, 1).unwrap();
    let dv_path = format!("{loc}/data/spark-dv-0.puffin");
    io.put(&dv_path, &puffin.bytes).unwrap();
    total_files_size += puffin.file_size_in_bytes;
    let mut dv_entry = puffin.entry;
    dv_entry.path = dv_path;
    dv_entry.snapshot = 101;
    dv_entry.sequence = 1;
    dv_entry.file_sequence = 1;

    let loaded0 = wh.catalog().load_table(&ident).unwrap();
    // Standard Apache Iceberg snapshot summary ONLY — zero `goose.*` keys!
    let mut spark_snap = Snapshot {
        snapshot_id: 101,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 10_000,
        manifest_list: format!("{loc}/metadata/snap-101.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-data-files".to_owned(), "4".to_owned()),
            ("total-files-size".to_owned(), total_files_size.to_string()),
            ("total-delete-files".to_owned(), "1".to_owned()),
            ("total-position-deletes".to_owned(), "1".to_owned()),
            ("total-records".to_owned(), "8".to_owned()),
        ]),
        schema_id: Some(loaded0.metadata.schema_id()),
        first_row_id: None,
        added_rows: None,
    };
    assert!(
        !spark_snap.summary.keys().any(|k| k.starts_with("goose.")),
        "external Spark commit must contain zero goose.* summary keys"
    );

    let (data_mf, data_mb) = manifest::encode_manifest(
        &loaded0.metadata,
        &spark_snap,
        format!("{loc}/metadata/m-101-data.avro"),
        &data_entries,
        &[],
        [21; 16],
    )
    .unwrap();
    io.put(&data_mf.manifest_path, &data_mb).unwrap();
    let (del_mf, del_mb) = manifest::encode_manifest(
        &loaded0.metadata,
        &spark_snap,
        format!("{loc}/metadata/m-101-del.avro"),
        &[dv_entry],
        &[],
        [22; 16],
    )
    .unwrap();
    io.put(&del_mf.manifest_path, &del_mb).unwrap();
    let mut mlist = vec![data_mf, del_mf];
    manifest::allocate_list(&loaded0.metadata, &mut spark_snap, &mut mlist).unwrap();
    io.put(
        &spark_snap.manifest_list,
        &manifest::encode_list(&spark_snap, &mlist, [23; 16]).unwrap(),
    )
    .unwrap();
    wh.catalog()
        .commit_table_from_loaded(
            &ident,
            &loaded0,
            &loaded0.metadata.with_snapshot(&spark_snap).unwrap(),
            &CommitOptions::new().with_write_origin(WriteOrigin::Adhoc),
        )
        .unwrap();

    let gf = dir.path().join("Goosefile.toml");
    std::fs::write(
        &gf,
        format!(
            "[defaults]\ncatalog = \"lake.public\"\n\n[catalogs.lake]\ntype = \"iceberg\"\nuri = \"{}\"\nread_only = false\n",
            dir.path().display()
        ),
    )
    .unwrap();

    // Pass 1: `gooseflow optimize` derives small_data_files, puffin_dv_files, and
    // delete_row_ratio_bps purely from standard Iceberg summary stats and compacts in place.
    let pass1 = run_cli(
        "optimize",
        &format!("--workspace={}", gf.display()),
        &[
            "--table=spark_events".into(),
            "--small-file-threshold=4".into(),
            "--puffin-dv-threshold=1".into(),
            "--delete-ratio-bps=1000".into(),
            "--now-ms=20000".into(),
        ],
    )
    .unwrap();
    let rep1 = &pass1["tables"][0];
    assert_eq!(rep1["action_taken"], "compacted_in_place");
    assert_eq!(rep1["decision"]["action"], "in_place_maintain");
    assert_eq!(rep1["decision"]["health"]["has_goose_watermarks"], false);
    assert_eq!(rep1["decision"]["health"]["small_data_files"], 4);
    assert_eq!(rep1["decision"]["health"]["puffin_dv_files"], 1);
    assert_eq!(rep1["decision"]["health"]["delete_row_ratio_bps"], 1_250);
    assert_eq!(
        rep1["decision"]["triggers"],
        json!(["small_files", "puffin_dv_files", "delete_row_ratio"])
    );
    assert_eq!(rep1["compact_outcome"]["replaced_data_files"], 4);
    assert_eq!(rep1["compact_outcome"]["folded_delete_files"], 1);
    assert_eq!(rep1["compact_outcome"]["output_data_files"], 1);
    assert_eq!(rep1["compact_outcome"]["live_rows"], 7);

    // Verify exact surviving logical rows after binpack + Puffin DV fold (`20` removed).
    let after = wh.catalog().load_table(&ident).unwrap();
    let head = after.metadata.current().unwrap();
    let list_bytes = io.get(&head.manifest_list).unwrap();
    let mfs = manifest::decode_list(head, &list_bytes).unwrap();
    let mut live_entries = Vec::new();
    for mf in &mfs {
        let mb = io.get(&mf.manifest_path).unwrap();
        let dec = manifest::decode_manifest_one(&after.metadata, head, mf, &mb).unwrap();
        live_entries.extend(dec.entries);
    }
    let batches = goose_iceberg_arrow::scan(&after.metadata, &live_entries, &fields, |p| {
        Ok(io.get(p)?.into())
    })
    .unwrap();
    let mut vals: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            (0..col.len()).map(move |i| col.value(i))
        })
        .collect();
    vals.sort_unstable();
    assert_eq!(vals, vec![10, 30, 40, 50, 60, 70, 80]);

    // Pass 2: Converged single compacted file produces a clean NoOp.
    let pass2 = run_cli(
        "optimize",
        &format!("--workspace={}", gf.display()),
        &[
            "--table=spark_events".into(),
            "--small-file-threshold=4".into(),
            "--puffin-dv-threshold=1".into(),
            "--delete-ratio-bps=1000".into(),
            "--now-ms=25000".into(),
        ],
    )
    .unwrap();
    assert_eq!(pass2["tables"][0]["action_taken"], "noop");
    assert_eq!(pass2["tables"][0]["decision"]["action"], "no_op");
}
