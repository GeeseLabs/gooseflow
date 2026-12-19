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

//! Serverless S3-CAS (`iceberg-s3`) catalog integration tests covering:
//! 1. SQL-to-`TableIdent` resolution (1-part, 2-part, 3-part with `catalog_alias`, explicit
//!    overrides).
//! 2. Hermetic `S3CasCatalog` (`MemoryObjectIO`) lineage commits, pure-compaction NOOP watermark
//!    advances, external compaction lineage recovery, external overwrite invalidation, and
//!    cross-warehouse fail-closed enforcement.
//! 3. End-to-end embedded GooseDB (`type = "iceberg-s3"`) + loopback Mock S3 HTTP server with real
//!    `If-None-Match` / `If-Match` CAS across `FLOW TABLE`, `CHECK BLOCK`, incremental refresh, and
//!    `OPTIMIZE TABLE` pure-compaction watermark advance.

use std::collections::BTreeMap;
use std::io::Read;
use std::io::Write;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_dataframe::RowVector;
use goose_dataframe::ScalarValue;
use goose_dataframe::Schema;
use goose_dataframe::SessionContext;
use goose_dataframe::SqlOutput;
use goose_iceberg_catalog::CatalogError;
use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::S3CasCatalog;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest;
use goose_iceberg_storage::OpendalObjectIO;
use goose_iceberg_storage::S3Builder;
use goose_io::workspace::TrustPosture;
use gooseflow_flock::CascadeMode;
use gooseflow_flock::CascadeOrchestrator;
use gooseflow_flock::FlockColumnSchema;
use gooseflow_flock::FlockControlOptions;
use gooseflow_flock::FlockController;
use gooseflow_flock::FlockError;
use gooseflow_flock::FlockExecutor;
use gooseflow_flock::FlockJobRecord;
use gooseflow_flock::FlockJobRequest;
use gooseflow_flock::FlockJobState;
use gooseflow_flock::FlockSinkSummary;
use gooseflow_flock::IcebergLineageSummary;
use gooseflow_flock::LINEAGE_SNAPSHOT_ID_PROP;
use gooseflow_flock::Result;
use gooseflow_flock::S3CasCatalogConfig;
use gooseflow_flock::S3CasWarehouse;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::UpstreamTransition;
use gooseflow_flock::WarehouseStore;
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::load_warehouse_store;
use gooseflow_flock::parse_models_sql;
use gooseflow_flock::parse_s3_cas_table_ident;
use serde_json::json;

#[test]
fn parses_s3_cas_table_identifiers_and_rejects_paths() -> Result<()> {
    let default_ns = Namespace::single("public").unwrap();
    let single = parse_s3_cas_table_ident("orders", &default_ns, Some("lake"))?;
    assert_eq!(single.namespace.levels(), &["public"]);
    assert_eq!(single.name, "orders");

    let two_part = parse_s3_cas_table_ident("analytics.orders", &default_ns, Some("lake"))?;
    assert_eq!(two_part.namespace.levels(), &["analytics"]);
    assert_eq!(two_part.name, "orders");

    let three_part = parse_s3_cas_table_ident("lake.public.orders", &default_ns, Some("lake"))?;
    assert_eq!(three_part.namespace.levels(), &["public"]);
    assert_eq!(three_part.name, "orders");

    let nested = parse_s3_cas_table_ident("lake.org.sales.orders", &default_ns, Some("lake"))?;
    assert_eq!(nested.namespace.levels(), &["org", "sales"]);
    assert_eq!(nested.name, "orders");

    for bad in ["", "public/orders", "lake..orders", ".orders", "orders."] {
        assert!(
            parse_s3_cas_table_ident(bad, &default_ns, Some("lake")).is_err(),
            "expected `{bad}` to be rejected"
        );
    }
    Ok(())
}

fn append_dummy_snapshot(
    io: &dyn ObjectIO,
    prior: &TableMetadata,
    snapshot_id: i64,
    operation: &str,
    timestamp_ms: i64,
) -> TableMetadata {
    let location = prior.json()["location"].as_str().unwrap();
    let seq = prior.json()["last-sequence-number"].as_u64().unwrap() + 1;
    let base = format!("{location}/metadata/snap-{snapshot_id}");
    let mut summary = BTreeMap::from([
        ("operation".to_owned(), operation.to_owned()),
        ("total-records".to_owned(), "10".to_owned()),
        ("added-records".to_owned(), "10".to_owned()),
    ]);
    if operation == "replace" {
        summary.insert("added-records".to_owned(), "0".to_owned());
    }
    let mut snap = Snapshot {
        snapshot_id,
        parent_snapshot_id: prior.current().map(|s| s.snapshot_id),
        sequence_number: seq,
        timestamp_ms,
        manifest_list: format!("{base}.list"),
        schema_id: Some(prior.schema_id()),
        summary,
        first_row_id: None,
        added_rows: None,
    };
    let data = Entry {
        path: format!("{location}/data/part-{snapshot_id}.parquet"),
        size: 32,
        snapshot: snapshot_id,
        count: 10,
        sequence: seq,
        file_sequence: seq,
        ..Entry::default()
    };
    let (m, manifest_bytes) =
        manifest::encode_manifest(prior, &snap, format!("{base}.avro"), &[data], &[], [3; 16])
            .unwrap();
    io.put(&m.manifest_path, &manifest_bytes).unwrap();
    let mut list = [m];
    manifest::allocate_list(prior, &mut snap, &mut list).unwrap();
    io.put(
        &snap.manifest_list,
        &manifest::encode_list(&snap, &list, [5; 16]).unwrap(),
    )
    .unwrap();
    prior.with_snapshot(&snap).unwrap()
}

#[test]
fn hermetic_s3_cas_lineage_compaction_recovery_and_overwrite_invalidation() -> Result<()> {
    let s3 = MockS3Server::start();
    let warehouse = "s3://lake/warehouse";
    let io = Arc::new(
        OpendalObjectIO::s3(
            warehouse,
            S3Builder::default()
                .region("us-east-1")
                .endpoint(&s3.endpoint())
                .disable_config_load()
                .disable_ec2_metadata()
                .access_key_id("test-ak")
                .secret_access_key("test-sk"),
        )
        .unwrap(),
    );
    let catalog = S3CasCatalog::new(warehouse, io.clone()).unwrap();
    let ns = Namespace::single("public").unwrap();
    catalog.create_namespace(&ns, BTreeMap::new()).unwrap();

    let ident = TableIdent::new(ns.clone(), "clean_orders").unwrap();
    let loc = catalog.default_table_location(&ident).unwrap();
    let initial = TableMetadata::new(
        3,
        "11111111-2222-4333-8444-555555555555",
        &loc,
        1_700_000_000_000,
        &[
            Field::new(1, "id", "long", true),
            Field::new(2, "amt", "long", true),
        ],
    )
    .unwrap();
    let created = catalog.create_table(&ident, &initial).unwrap();
    let snap1_meta = append_dummy_snapshot(io.as_ref(), &created.metadata, 100, "append", 10_000);
    let _committed1 = catalog
        .commit_table(&ident, &created.etag, &snap1_meta)
        .unwrap();

    let s3_wh = S3CasWarehouse::from_catalog(catalog, ns, Some("lake".to_owned()), BTreeMap::new());

    // 1. Inspect schema + snapshot via 3-part SQL name `lake.public.clean_orders`
    assert_eq!(
        s3_wh.schema_column_names("lake.public.clean_orders")?,
        vec!["id", "amt"]
    );
    assert!(
        s3_wh
            .load_table_metadata("lake.public.nonexistent")?
            .is_none()
    );

    // 2. Commit GooseFlow lineage via S3-CAS properties (immutable snapshots preserved!)
    let lineage = IcebergLineageSummary::build(
        &BTreeMap::from([("lake.public.orders".to_owned(), 50)]),
        &BTreeMap::from([("lake.public.orders".to_owned(), 50)]),
        CascadeMode::Full,
        "job-1",
        "key-1",
        "abcd1234abcd1234",
    );
    s3_wh.commit_lineage_summary("lake.public.clean_orders", 100, &lineage)?;

    let meta_after = s3_wh
        .load_table_metadata("lake.public.clean_orders")?
        .expect("metadata exists");
    assert_eq!(
        meta_after["properties"][LINEAGE_SNAPSHOT_ID_PROP].as_str(),
        Some("100")
    );
    assert_eq!(
        meta_after["properties"][MANAGED_BY_PROPERTY],
        MANAGED_BY_GOOSEFLOW
    );
    let st = catalog_state_from_iceberg_metadata(&meta_after);
    assert_eq!(st.current_snapshot_id, Some(100));
    assert_eq!(st.upstream_watermarks.get("lake.public.orders"), Some(&50));
    assert_eq!(st.query_hash.as_deref(), Some("abcd1234abcd1234"));

    // 3. Pure-compaction watermark advance via S3-CAS succeeds for matching snapshot and fails
    //    closed for mismatched snapshot ID.
    assert!(
        s3_wh
            .advance_watermark_metadata(
                "lake.public.clean_orders",
                999,
                &BTreeMap::from([("lake.public.orders".to_owned(), 51)]),
                &BTreeMap::from([("lake.public.orders".to_owned(), 51)]),
                "abcd1234abcd1234",
            )
            .is_err()
    );
    s3_wh.advance_watermark_metadata(
        "lake.public.clean_orders",
        100,
        &BTreeMap::from([("lake.public.orders".to_owned(), 51)]),
        &BTreeMap::from([("lake.public.orders".to_owned(), 51)]),
        "abcd1234abcd1234",
    )?;
    let st_adv = catalog_state_from_iceberg_metadata(
        &s3_wh
            .load_table_metadata("lake.public.clean_orders")?
            .unwrap(),
    );
    assert_eq!(
        st_adv.upstream_watermarks.get("lake.public.orders"),
        Some(&51)
    );

    // 4. External pure compaction (`operation = replace`, snap 101) without touching `properties`:
    //    lineage MUST recover cleanly from ancestor snapshot 100!
    let loaded_before_compact = s3_wh.catalog().load_table(&ident).unwrap();
    assert_eq!(
        loaded_before_compact.metadata.json()["properties"][MANAGED_BY_PROPERTY],
        MANAGED_BY_GOOSEFLOW
    );
    let compacted_meta = append_dummy_snapshot(
        io.as_ref(),
        &loaded_before_compact.metadata,
        101,
        "replace",
        20_000,
    );
    let err = s3_wh
        .catalog()
        .commit_table(&ident, &loaded_before_compact.etag, &compacted_meta)
        .expect_err("adhoc commit should fail");
    assert!(
        matches!(err.downcast_ref::<CatalogError>(), Some(CatalogError::OwnershipConflict { managed_by, .. }) if managed_by == MANAGED_BY_GOOSEFLOW)
    );
    let after_compact = s3_wh
        .catalog()
        .commit_table_with_origin(
            &ident,
            &loaded_before_compact.etag,
            &compacted_meta,
            &WriteOrigin::managed(MANAGED_BY_GOOSEFLOW),
        )
        .unwrap();
    let st_compact = catalog_state_from_iceberg_metadata(after_compact.metadata.json());
    assert_eq!(st_compact.current_snapshot_id, Some(101));
    assert_eq!(
        st_compact.last_transition,
        UpstreamTransition::CompactionOnly
    );
    assert_eq!(
        st_compact.upstream_watermarks.get("lake.public.orders"),
        Some(&51)
    );
    assert_eq!(st_compact.query_hash.as_deref(), Some("abcd1234abcd1234"));

    // 5. External logical `overwrite` (snap 102) without updating `lineage_snapshot_id`: stale
    //    properties MUST be invalidated so GooseFlow forces a FULL rebuild!
    let overwrite_meta = append_dummy_snapshot(
        io.as_ref(),
        &after_compact.metadata,
        102,
        "overwrite",
        30_000,
    );
    let after_overwrite = s3_wh
        .catalog()
        .commit_table_with_origin(
            &ident,
            &after_compact.etag,
            &overwrite_meta,
            &WriteOrigin::Override,
        )
        .unwrap();
    let st_overwrite = catalog_state_from_iceberg_metadata(after_overwrite.metadata.json());
    assert_eq!(st_overwrite.current_snapshot_id, Some(102));
    assert_eq!(st_overwrite.query_hash, None);
    assert!(st_overwrite.upstream_watermarks.is_empty());

    // Exercise adoption on the watermark path independently of lineage adoption.
    for owner in [
        "",
        "  ",
        MANAGED_BY_GOOSEFLOW,
        "postberg",
        "another-manager",
    ] {
        let catalog = s3_wh.catalog();
        let prior = catalog.load_table(&ident).unwrap();
        let mut json = prior.metadata.json().clone();
        json["properties"][MANAGED_BY_PROPERTY] = owner.into();
        let seed = TableMetadata::validate(json).unwrap();
        catalog
            .commit_table_with_origin(&ident, &prior.etag, &seed, &WriteOrigin::Override)
            .unwrap();
        let before = s3.state.lock().unwrap().objects.clone();
        let table = "lake.public.clean_orders";
        let marks = BTreeMap::from([("lake.public.orders".to_owned(), 52)]);
        let advance =
            s3_wh.advance_watermark_metadata(table, 102, &marks, &marks, "abcd1234abcd1234");
        let adopted = catalog.load_table(&ident).unwrap();
        let commit = s3_wh.commit_lineage_summary(table, 102, &lineage);
        if owner.trim().is_empty() || owner == MANAGED_BY_GOOSEFLOW {
            advance?;
            assert_eq!(
                adopted.metadata.json()["properties"][MANAGED_BY_PROPERTY],
                MANAGED_BY_GOOSEFLOW
            );
            assert_eq!(
                catalog_state_from_iceberg_metadata(adopted.metadata.json()).upstream_watermarks,
                marks
            );
            commit?;
            let next = catalog.load_table(&ident).unwrap();
            assert_eq!(
                next.metadata.json()["properties"][MANAGED_BY_PROPERTY],
                MANAGED_BY_GOOSEFLOW
            );
        } else {
            for result in [advance, commit] {
                let message = result.unwrap_err().to_string();
                assert!(
                    message.contains(table) && message.contains(owner),
                    "{message}"
                );
            }
            assert_eq!(s3.state.lock().unwrap().objects, before);
        }
    }

    // 6. Cross-warehouse sink path check fails closed
    s3_wh.check_sink_path_within_warehouse("s3://lake/warehouse/public/clean_orders")?;
    assert!(
        s3_wh
            .check_sink_path_within_warehouse("s3://other/warehouse/public/clean_orders")
            .is_err()
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Minimal loopback HTTP/1.1 Mock S3 server with real If-None-Match / If-Match
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MockS3State {
    objects: BTreeMap<String, (String, Vec<u8>)>,
    next_etag: u64,
    put_requests: u64,
}

struct MockS3Server {
    addr: SocketAddr,
    state: Arc<Mutex<MockS3State>>,
    shutdown: Arc<AtomicBool>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl MockS3Server {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock S3");
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(MockS3State::default()));
        let shutdown = Arc::new(AtomicBool::new(false));
        let s_state = Arc::clone(&state);
        let s_shutdown = Arc::clone(&shutdown);
        let join = std::thread::spawn(move || {
            for incoming in listener.incoming() {
                if s_shutdown.load(Ordering::Acquire) {
                    break;
                }
                let Ok(stream) = incoming else {
                    continue;
                };
                let st = Arc::clone(&s_state);
                std::thread::spawn(move || {
                    let _ = handle_mock_s3_conn(stream, &st);
                });
            }
        });
        Self {
            addr,
            state,
            shutdown,
            join: Some(join),
        }
    }

    fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }
}

impl Drop for MockS3Server {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.join.take() {
            let _ = h.join();
        }
    }
}

fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(v) = u8::from_str_radix(hex, 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

type ParsedHttpReq = (String, String, BTreeMap<String, String>, Vec<u8>);

fn read_http_req(stream: &mut TcpStream) -> std::io::Result<ParsedHttpReq> {
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let mut header_end = None;
    let mut content_length = 0usize;
    let mut is_chunked = false;
    loop {
        if let Some(pos) = header_end {
            if is_chunked {
                if raw[pos + 4..].windows(5).any(|w| w == b"0\r\n\r\n") {
                    break;
                }
            } else if raw.len() >= pos + 4 + content_length {
                break;
            }
        }
        let n = stream.read(&mut buf)?;
        if n == 0 {
            break;
        }
        raw.extend_from_slice(&buf[..n]);
        if header_end.is_none()
            && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
        {
            header_end = Some(pos);
            let head = String::from_utf8_lossy(&raw[..pos]);
            for line in head.lines().skip(1) {
                if let Some((k, v)) = line.split_once(':') {
                    if k.trim().eq_ignore_ascii_case("content-length") {
                        content_length = v.trim().parse().unwrap_or(0);
                    } else if k.trim().eq_ignore_ascii_case("transfer-encoding")
                        && v.to_ascii_lowercase().contains("chunked")
                    {
                        is_chunked = true;
                    }
                }
            }
        }
    }
    let Some(pos) = header_end else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "incomplete HTTP request",
        ));
    };
    let head = String::from_utf8_lossy(&raw[..pos]).into_owned();
    let mut lines = head.lines();
    let req_line = lines.next().unwrap_or("");
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_owned();
    let target = parts.next().unwrap_or("/").to_owned();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    let body_slice = &raw[pos + 4..];
    let body = if is_chunked {
        decode_chunked_body(body_slice)
    } else {
        body_slice[..body_slice.len().min(content_length)].to_vec()
    };
    Ok((method, target, headers, body))
}

fn decode_chunked_body(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut idx = 0usize;
    while idx < raw.len() {
        let Some(rel) = raw[idx..].windows(2).position(|w| w == b"\r\n") else {
            break;
        };
        let size_str = std::str::from_utf8(&raw[idx..idx + rel])
            .unwrap_or("0")
            .split(';')
            .next()
            .unwrap_or("0")
            .trim();
        let size = usize::from_str_radix(size_str, 16).unwrap_or(0);
        idx += rel + 2;
        if size == 0 {
            break;
        }
        let end = (idx + size).min(raw.len());
        out.extend_from_slice(&raw[idx..end]);
        idx = end.saturating_add(2);
    }
    out
}

fn write_s3_resp(
    stream: &mut TcpStream,
    status: u16,
    headers: &[(&str, String)],
    body: &[u8],
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        204 => "No Content",
        206 => "Partial Content",
        404 => "Not Found",
        412 => "Precondition Failed",
        _ => "Status",
    };
    write!(stream, "HTTP/1.1 {status} {reason}\r\n")?;
    for (k, v) in headers {
        write!(stream, "{k}: {v}\r\n")?;
    }
    write!(
        stream,
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
    stream.flush()
}

fn handle_mock_s3_conn(
    mut stream: TcpStream,
    state: &Arc<Mutex<MockS3State>>,
) -> std::io::Result<()> {
    stream.set_read_timeout(Some(std::time::Duration::from_secs(5)))?;
    let (method, target, headers, body) = read_http_req(&mut stream)?;
    let (raw_path, raw_query) = target.split_once('?').unwrap_or((&target, ""));
    let path_trimmed = raw_path.trim_start_matches('/');
    let (bucket, raw_key) = path_trimmed.split_once('/').unwrap_or((path_trimmed, ""));
    let key = percent_decode(raw_key);

    if method == "GET" && (raw_query.contains("list-type=2") || key.is_empty()) {
        let mut prefix = String::new();
        let mut delimiter = String::new();
        for pair in raw_query.split('&') {
            if let Some(v) = pair.strip_prefix("prefix=") {
                prefix = percent_decode(v);
            } else if let Some(v) = pair.strip_prefix("delimiter=") {
                delimiter = percent_decode(v);
            }
        }
        let guard = state.lock().unwrap();
        let mut contents = String::new();
        let mut common_prefixes = std::collections::BTreeSet::new();
        for (k, (etag, data)) in &guard.objects {
            if let Some(rest) = k.strip_prefix(&prefix) {
                if !delimiter.is_empty()
                    && let Some(pos) = rest.find(&delimiter)
                {
                    let cp = format!("{prefix}{}{delimiter}", &rest[..pos]);
                    common_prefixes.insert(cp);
                } else {
                    contents.push_str(&format!(
                        "<Contents><Key>{}</Key><LastModified>2026-12-17T00:00:00.000Z</LastModified><Size>{}</Size><ETag>{}</ETag></Contents>",
                        xml_escape(k),
                        data.len(),
                        xml_escape(etag),
                    ));
                }
            }
        }
        let mut cp_xml = String::new();
        for cp in common_prefixes {
            cp_xml.push_str(&format!(
                "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                xml_escape(&cp)
            ));
        }
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
             <Name>{}</Name><Prefix>{}</Prefix><IsTruncated>false</IsTruncated>{contents}{cp_xml}\
             </ListBucketResult>",
            xml_escape(bucket),
            xml_escape(&prefix)
        );
        return write_s3_resp(
            &mut stream,
            200,
            &[("Content-Type", "application/xml".into())],
            xml.as_bytes(),
        );
    }

    match method.as_str() {
        "HEAD" => {
            let guard = state.lock().unwrap();
            if let Some((etag, data)) = guard.objects.get(&key) {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nETag: {etag}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    data.len()
                )?;
                stream.flush()
            } else {
                write_s3_resp(&mut stream, 404, &[], b"")
            }
        }
        "GET" => {
            let guard = state.lock().unwrap();
            if let Some((etag, data)) = guard.objects.get(&key) {
                if let Some(range) = headers.get("range").and_then(|r| r.strip_prefix("bytes=")) {
                    let (start_s, end_s) = range.split_once('-').unwrap_or(("0", ""));
                    let start: usize = start_s.parse().unwrap_or(0);
                    let end: usize = end_s
                        .parse::<usize>()
                        .map(|e| e.min(data.len().saturating_sub(1)))
                        .unwrap_or_else(|_| data.len().saturating_sub(1));
                    let slice = if start <= end && start < data.len() {
                        &data[start..=end]
                    } else {
                        &[]
                    };
                    write_s3_resp(
                        &mut stream,
                        206,
                        &[
                            ("ETag", etag.clone()),
                            (
                                "Content-Range",
                                format!("bytes {start}-{end}/{}", data.len()),
                            ),
                        ],
                        slice,
                    )
                } else {
                    write_s3_resp(&mut stream, 200, &[("ETag", etag.clone())], data)
                }
            } else {
                write_s3_resp(
                    &mut stream,
                    404,
                    &[],
                    b"<Error><Code>NoSuchKey</Code></Error>",
                )
            }
        }
        "PUT" => {
            state.lock().unwrap().put_requests += 1;
            let mut guard = state.lock().unwrap();
            if headers
                .get("if-none-match")
                .is_some_and(|v| v.trim() == "*")
                && guard.objects.contains_key(&key)
            {
                return write_s3_resp(
                    &mut stream,
                    412,
                    &[],
                    b"<Error><Code>PreconditionFailed</Code></Error>",
                );
            }
            if let Some(expected) = headers.get("if-match") {
                let matched = guard.objects.get(&key).is_some_and(|(cur, _)| {
                    cur == expected || cur.trim_matches('"') == expected.trim_matches('"')
                });
                if !matched {
                    return write_s3_resp(
                        &mut stream,
                        412,
                        &[],
                        b"<Error><Code>PreconditionFailed</Code></Error>",
                    );
                }
            }
            guard.next_etag += 1;
            let etag = format!("\"etag-{}\"", guard.next_etag);
            guard.objects.insert(key, (etag.clone(), body));
            write_s3_resp(&mut stream, 200, &[("ETag", etag)], b"")
        }
        "DELETE" => {
            state.lock().unwrap().objects.remove(&key);
            write_s3_resp(&mut stream, 204, &[], b"")
        }
        "POST" if raw_query.contains("delete") => {
            let xml = String::from_utf8_lossy(&body);
            let mut guard = state.lock().unwrap();
            let mut rest = xml.as_ref();
            while let Some(start) = rest.find("<Key>") {
                let after = &rest[start + 5..];
                let Some(end) = after.find("</Key>") else {
                    break;
                };
                let del_key = after[..end].replace("&amp;", "&");
                guard.objects.remove(&del_key);
                rest = &after[end + 6..];
            }
            write_s3_resp(
                &mut stream,
                200,
                &[],
                b"<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"></DeleteResult>",
            )
        }
        _ => write_s3_resp(&mut stream, 404, &[], b""),
    }
}

struct EmbeddedS3FlockExecutor {
    ctx: Mutex<SessionContext>,
    next_job_id: AtomicU64,
    results: Mutex<BTreeMap<String, (Schema, Vec<RowVector>)>>,
}

impl EmbeddedS3FlockExecutor {
    fn new(workspace_toml: &str) -> Self {
        let mut ctx = SessionContext::new();
        ctx.apply_workspace_text(workspace_toml, TrustPosture::TrustedHost)
            .expect("apply iceberg-s3 workspace");
        Self {
            ctx: Mutex::new(ctx),
            next_job_id: AtomicU64::new(1),
            results: Mutex::new(BTreeMap::new()),
        }
    }

    fn exec_sql(&self, sql: &str) -> Vec<Vec<ScalarValue>> {
        let mut ctx = self.ctx.lock().unwrap();
        let SqlOutput::Rows { batches, .. } = ctx
            .execute_etl_sql(sql)
            .unwrap_or_else(|e| panic!("SQL failed `{sql}`: {e}"))
        else {
            panic!("expected rows from `{sql}`");
        };
        let mut rows = Vec::new();
        for b in &batches {
            let c = b.compact();
            for r in 0..c.num_rows {
                rows.push(c.get_row(r));
            }
        }
        rows
    }
}

impl FlockExecutor for EmbeddedS3FlockExecutor {
    fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
        let job_id = self.next_job_id.fetch_add(1, Ordering::SeqCst).to_string();
        let mut ctx = self.ctx.lock().unwrap();
        for (alias, input_id) in &req.inputs {
            let (schema, batches) = self.results.lock().unwrap()[input_id].clone();
            ctx.register_memory(alias, schema, batches);
        }
        let output = ctx.execute_etl_sql(&req.sql).map_err(|e| {
            FlockError::new(format!("embedded GooseDB SQL failed `{}`: {e}", req.sql))
        })?;
        let sink_summary = output.sink_summary().map(|s| FlockSinkSummary {
            target_path: Some(s.target_path.to_string_lossy().into_owned()),
            snapshot_id: s.snapshot_id,
            rows_written: s.rows_written,
            files_written: s.files_written,
            bytes_written: s.bytes_written,
            format_version: s.format_version,
        });
        let (schema, batches) = match output {
            SqlOutput::Rows {
                batches, schema, ..
            } => (schema, batches),
            other => {
                return Err(FlockError::new(format!("unexpected output: {other:?}")).into());
            }
        };
        let total_rows: usize = batches.iter().map(RowVector::active_rows).sum();
        let columns = schema
            .fields()
            .iter()
            .map(|f| FlockColumnSchema {
                name: f.name.clone(),
                data_type: None,
            })
            .collect();
        self.results
            .lock()
            .unwrap()
            .insert(job_id.clone(), (schema, batches));
        Ok(FlockJobRecord {
            job_id,
            state: FlockJobState::Succeeded,
            tenant_id: req.tenant_id.clone().unwrap_or_default(),
            sql: req.sql.clone(),
            idempotency_key: req.idempotency_key.clone(),
            total_rows,
            bytes_scanned: 0,
            pruned_files: 0,
            needed_workers: 1,
            wall_ms: 1.0,
            columns,
            sink_summary,
            result_uri: None,
            error: None,
            error_code: None,
        })
    }

    fn poll(&self, job_id: &str, _wait_ms: u64, tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        Ok(FlockJobRecord {
            job_id: job_id.to_owned(),
            state: FlockJobState::Succeeded,
            tenant_id: tenant_id.unwrap_or_default().to_owned(),
            sql: String::new(),
            idempotency_key: None,
            total_rows: 0,
            bytes_scanned: 0,
            pruned_files: 0,
            needed_workers: 1,
            wall_ms: 0.0,
            columns: Vec::new(),
            sink_summary: None,
            result_uri: None,
            error: None,
            error_code: None,
        })
    }

    fn cancel(&self, job_id: &str, tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        Ok(FlockJobRecord {
            job_id: job_id.to_owned(),
            state: FlockJobState::Cancelled,
            tenant_id: tenant_id.unwrap_or_default().to_owned(),
            sql: String::new(),
            idempotency_key: None,
            total_rows: 0,
            bytes_scanned: 0,
            pruned_files: 0,
            needed_workers: 1,
            wall_ms: 0.0,
            columns: Vec::new(),
            sink_summary: None,
            result_uri: None,
            error: None,
            error_code: None,
        })
    }
}

#[test]
fn embedded_goosedb_iceberg_s3_end_to_end_flow_table_check_incremental_and_compaction() -> Result<()>
{
    let s3 = MockS3Server::start();
    let workspace_toml = format!(
        r#"[auth.s3_lake]
type = "s3"
region = "us-east-1"
endpoint = "{ep}"
url_style = "path"
access_key_id.literal = "test-ak"
secret_access_key.literal = "test-sk"

[catalogs.lake]
type = "iceberg-s3"
uri = "s3://lake/warehouse"
auth = "s3_lake"
read_only = false
"#,
        ep = s3.endpoint()
    );

    // Build warehouse.json via real config file loader (`kind = "iceberg-s3"`)
    let dir = tempfile::tempdir().unwrap();
    let wh_cfg_path = dir.path().join("warehouse.json");
    let cfg = S3CasCatalogConfig {
        warehouse: "s3://lake/warehouse".to_owned(),
        namespace: "public".to_owned(),
        catalog_alias: Some("lake".to_owned()),
        endpoint: Some(s3.endpoint()),
        region: Some("us-east-1".to_owned()),
        path_style: Some(true),
        access_key_env: None,
        secret_key_env: None,
        session_token_env: None,
    };
    // Write explicit warehouse.json using custom env var names? No, open directly using static
    // S3CasCatalogConfig or test env-free via S3Builder? Wait: S3CasWarehouse::open reads AWS_*
    // env vars; set them via process-safe dedicated test env vars!
    // Use `S3CasWarehouse::open` with dedicated env vars? Note Rust 2024 `set_var` is unsafe,
    // so verify `load_warehouse_store` JSON parsing AND pass explicit credentials via a fresh
    // `OpendalObjectIO::s3`!
    std::fs::write(
        &wh_cfg_path,
        serde_json::to_vec_pretty(&json!({
            "catalog": {
                "kind": "iceberg-s3",
                "warehouse": cfg.warehouse,
                "namespace": cfg.namespace,
                "catalog_alias": cfg.catalog_alias,
                "endpoint": cfg.endpoint,
                "region": cfg.region,
                "path_style": true
            },
            "sources": {
                "lake.public.orders": "public.orders"
            },
            "tables": []
        }))
        .unwrap(),
    )
    .unwrap();
    let _loaded_store = load_warehouse_store(&wh_cfg_path)?;

    let io = Arc::new(
        goose_iceberg_storage::OpendalObjectIO::s3(
            "s3://lake/warehouse",
            goose_iceberg_storage::S3Builder::default()
                .region("us-east-1")
                .endpoint(&s3.endpoint())
                .disable_config_load()
                .disable_ec2_metadata()
                .access_key_id("test-ak")
                .secret_access_key("test-sk"),
        )
        .unwrap(),
    );
    let s3_catalog = S3CasCatalog::new("s3://lake/warehouse", io).unwrap();
    let wh_store = WarehouseStore::S3Cas(Arc::new(S3CasWarehouse::from_catalog(
        s3_catalog,
        Namespace::single("public").unwrap(),
        Some("lake".to_owned()),
        BTreeMap::from([(
            "lake.public.orders".to_owned(),
            TableIdent::new(Namespace::single("public").unwrap(), "orders").unwrap(),
        )]),
    )));

    let exec = EmbeddedS3FlockExecutor::new(&workspace_toml);

    // 1. Seed source Iceberg v3 table `lake.public.orders` in S3-CAS (simulating Postberg CDC)
    exec.exec_sql(
        "CREATE TABLE lake.public.orders USING ICEBERG AS \
         SELECT CAST(1 AS BIGINT) AS id, CAST(10 AS BIGINT) AS uid, CAST(100 AS BIGINT) AS amt \
         UNION ALL SELECT CAST(2 AS BIGINT), CAST(10 AS BIGINT), CAST(200 AS BIGINT) \
         UNION ALL SELECT CAST(3 AS BIGINT), CAST(20 AS BIGINT), CAST(50 AS BIGINT)",
    );

    let models = parse_models_sql(
        "CREATE FLOW TABLE lake.public.clean_orders
           FRESHNESS = DOWNSTREAM
           CHECK (positive_amount: amt > 0)
         AS
         SELECT id, uid, amt FROM lake.public.orders;

         CREATE FLOW TABLE lake.public.customer_totals
           FRESHNESS = '1m'
         AS
         SELECT uid, COUNT(*) AS order_cnt, SUM(amt) AS total_amt
         FROM lake.public.clean_orders
         GROUP BY uid;

         CREATE FLOW TABLE lake.public.fast_orders
           FRESHNESS = '1m'
         AS
         SELECT id, uid, amt FROM lake.public.orders WHERE amt > 0;",
    )?;

    let controller = FlockController::new(CascadeOrchestrator {
        executor: exec,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_warehouse_store(wh_store.clone());

    let refresh_source = |state: &mut BTreeMap<String, TableCatalogState>| -> Result<()> {
        let meta = wh_store
            .load_table_metadata("lake.public.orders")?
            .expect("orders metadata in S3-CAS");
        state.insert(
            "lake.public.orders".to_owned(),
            catalog_state_from_iceberg_metadata(&meta),
        );
        Ok(())
    };

    // 2. Round 1: Initial materialization into S3-CAS + atomic S3-CAS lineage properties!
    let mut state = BTreeMap::new();
    refresh_source(&mut state)?;
    let r1 = controller.run_tick(
        1,
        &["lake.public.orders"],
        &models,
        &mut state,
        10_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r1.executed.len(), 3);
    assert!(
        r1.executed
            .iter()
            .all(|w| w.committed_snapshot_id.is_some())
    );

    // Verify S3-CAS metadata recorded lineage properties on Flow Tables
    let totals_meta = wh_store
        .load_table_metadata("lake.public.customer_totals")?
        .expect("customer_totals committed to S3-CAS");
    let totals_st = catalog_state_from_iceberg_metadata(&totals_meta);
    assert_eq!(
        totals_st.query_hash.as_deref(),
        Some(models[1].query_hash().as_str())
    );
    assert!(
        totals_st
            .upstream_watermarks
            .contains_key("lake.public.clean_orders")
    );

    // Verify GooseDB reads published Flow Tables natively from S3-CAS with exact oracle parity!
    let got_r1 = controller
        .orchestrator
        .executor
        .exec_sql("SELECT uid, order_cnt, total_amt FROM lake.public.customer_totals ORDER BY uid");
    assert_eq!(
        got_r1,
        vec![
            vec![
                ScalarValue::Int64(10),
                ScalarValue::Int64(2),
                ScalarValue::Int64(300),
            ],
            vec![
                ScalarValue::Int64(20),
                ScalarValue::Int64(1),
                ScalarValue::Int64(50),
            ],
        ]
    );

    // 3. Round 2: Append dirty row (`amt = -5`) -> CHECK BLOCKS clean_orders & fences
    //    customer_totals, while independent unchecked `fast_orders` updates incrementally!
    controller.orchestrator.executor.exec_sql(
        "INSERT INTO lake.public.orders \
         SELECT CAST(4 AS BIGINT) AS id, CAST(20 AS BIGINT) AS uid, CAST(-5 AS BIGINT) AS amt",
    );
    refresh_source(&mut state)?;
    let prev_clean_snap = state["lake.public.clean_orders"].current_snapshot_id;
    let r2 = controller.run_tick(
        2,
        &["lake.public.orders"],
        &models,
        &mut state,
        20_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    let clean_r2 = r2
        .executed
        .iter()
        .find(|w| w.table == "lake.public.clean_orders")
        .unwrap();
    let totals_r2 = r2
        .executed
        .iter()
        .find(|w| w.table == "lake.public.customer_totals")
        .unwrap();
    let fast_r2 = r2
        .executed
        .iter()
        .find(|w| w.table == "lake.public.fast_orders")
        .unwrap();
    assert_eq!(clean_r2.blocker.as_deref(), Some("quality_blocked"));
    assert_eq!(totals_r2.blocker.as_deref(), Some("quality_blocked"));
    assert_eq!(
        state["lake.public.clean_orders"].current_snapshot_id,
        prev_clean_snap
    );
    assert_eq!(fast_r2.mode, CascadeMode::IncrementalDelta);
    assert!(fast_r2.committed_snapshot_id.is_some());

    // 4. Round 3: Repair source + append valid row -> clean_orders & customer_totals recover and
    //    publish with exact oracle parity!
    controller.orchestrator.executor.exec_sql(
        "INSERT OVERWRITE lake.public.orders \
         SELECT id, uid, amt FROM lake.public.orders WHERE amt > 0 \
         UNION ALL SELECT CAST(5 AS BIGINT), CAST(20 AS BIGINT), CAST(150 AS BIGINT)",
    );
    refresh_source(&mut state)?;
    let r3 = controller.run_tick(
        3,
        &["lake.public.orders"],
        &models,
        &mut state,
        30_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert!(
        r3.executed
            .iter()
            .all(|w| w.committed_snapshot_id.is_some())
    );

    let got_r3 = controller
        .orchestrator
        .executor
        .exec_sql("SELECT uid, order_cnt, total_amt FROM lake.public.customer_totals ORDER BY uid");
    let oracle_r3 = controller.orchestrator.executor.exec_sql(
        "SELECT uid, COUNT(*) AS order_cnt, SUM(amt) AS total_amt \
         FROM lake.public.orders GROUP BY uid ORDER BY uid",
    );
    assert_eq!(got_r3, oracle_r3);
    assert_eq!(
        got_r3,
        vec![
            vec![
                ScalarValue::Int64(10),
                ScalarValue::Int64(2),
                ScalarValue::Int64(300),
            ],
            vec![
                ScalarValue::Int64(20),
                ScalarValue::Int64(2),
                ScalarValue::Int64(200),
            ],
        ]
    );
    let got_fast_r3 = controller
        .orchestrator
        .executor
        .exec_sql("SELECT id, uid, amt FROM lake.public.fast_orders ORDER BY id");
    let oracle_fast_r3 = controller
        .orchestrator
        .executor
        .exec_sql("SELECT id, uid, amt FROM lake.public.orders WHERE amt > 0 ORDER BY id");
    assert_eq!(got_fast_r3, oracle_fast_r3);

    // 5. Round 4: Pure compaction (`OPTIMIZE TABLE lake.public.orders (DATA, FORCE)`) -> 0 compute
    //    jobs, S3-CAS watermark advances atomically!
    controller
        .orchestrator
        .executor
        .exec_sql("OPTIMIZE TABLE lake.public.orders (DATA, FORCE)");
    refresh_source(&mut state)?;
    let compacted_orders_snap = state["lake.public.orders"].current_snapshot_id.unwrap();
    let r4 = controller.run_tick(
        4,
        &["lake.public.orders"],
        &models,
        &mut state,
        40_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert!(
        r4.executed.is_empty(),
        "pure compaction on S3-CAS source must run 0 compute jobs"
    );
    assert_eq!(
        state["lake.public.clean_orders"]
            .upstream_watermarks
            .get("lake.public.orders"),
        Some(&compacted_orders_snap)
    );
    // Verify persisted in S3-CAS metadata itself!
    let clean_meta_after_noop = wh_store
        .load_table_metadata("lake.public.clean_orders")?
        .unwrap();
    assert_eq!(
        catalog_state_from_iceberg_metadata(&clean_meta_after_noop)
            .upstream_watermarks
            .get("lake.public.orders"),
        Some(&compacted_orders_snap)
    );
    Ok(())
}

#[test]
fn view_tick_binds_metadata_in_order_and_fences_writes() -> Result<()> {
    use gooseflow_flock::*;
    let s3 = MockS3Server::start();
    let warehouse = "s3://lake/warehouse";
    let io = Arc::new(
        OpendalObjectIO::s3(
            warehouse,
            S3Builder::default()
                .region("us-east-1")
                .endpoint(&s3.endpoint())
                .disable_config_load()
                .disable_ec2_metadata()
                .access_key_id("test-ak")
                .secret_access_key("test-sk"),
        )
        .unwrap(),
    );
    let catalog = S3CasCatalog::new(warehouse, io.clone()).unwrap();
    let ns = Namespace::single("public").unwrap();
    catalog.create_namespace(&ns, BTreeMap::new()).unwrap();

    let ident = TableIdent::new(ns.clone(), "clean_orders").unwrap();
    let loc = catalog.default_table_location(&ident).unwrap();
    let initial = TableMetadata::new(
        3,
        "11111111-2222-4333-8444-555555555555",
        &loc,
        1_700_000_000_000,
        &[
            Field::new(1, "id", "long", true),
            Field::new(2, "amt", "long", true),
        ],
    )
    .unwrap();
    let created = catalog.create_table(&ident, &initial).unwrap();
    let snap1_meta = append_dummy_snapshot(io.as_ref(), &created.metadata, 100, "append", 10_000);
    let _committed1 = catalog
        .commit_table(&ident, &created.etag, &snap1_meta)
        .unwrap();

    let s3_wh = S3CasWarehouse::from_catalog(catalog, ns, Some("lake".to_owned()), BTreeMap::new());

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.sql"),"CREATE FLOW TABLE report FRESHNESS='1 minute' AS SELECT id FROM second_view; CREATE VIEW second_view AS SELECT id FROM first_view;").unwrap();
    std::fs::write(
        dir.path().join("b.sql"),
        "CREATE VIEW first_view AS SELECT id FROM clean_orders;",
    )
    .unwrap();
    let (tables, views) = load_model_decls_from_path(dir.path())?;
    assert_eq!(tables[0].source_names(), ["clean_orders"]);
    assert_eq!(views[0].name, "first_view");
    let wh = Arc::new(s3_wh);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let ctrl = FlockController::new(CascadeOrchestrator {
        executor: HttpFlockClient::new(FlockClientConfig::new(format!(
            "http://{}",
            listener.local_addr().unwrap()
        )))?,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_views(views.clone())
    .with_warehouse_store(WarehouseStore::S3Cas(wh.clone()));
    let tick = |i| {
        ctrl.run_tick(
            i,
            &[],
            &[],
            &mut BTreeMap::new(),
            1_700_000_000_000 + i as i64,
            &Default::default(),
        )
    };
    let first = tick(1)?;
    assert_eq!(first.wake_tier, WakeTier::L1MetadataOnly);
    assert_eq!(
        first.published_views,
        vec![
            ("first_view".into(), ViewPublishOutcome::Created),
            ("second_view".into(), ViewPublishOutcome::Created)
        ]
    );
    let puts = || s3.state.lock().unwrap().put_requests;
    let before = puts();
    let idle = tick(2)?;
    assert_eq!(idle.wake_tier, WakeTier::L0Idle);
    assert!(
        idle.published_views
            .iter()
            .all(|(_, o)| *o == ViewPublishOutcome::Unchanged)
    );
    assert_eq!(puts(), before);
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let changed = parse_view("CREATE VIEW first_view AS SELECT id FROM clean_orders WHERE id > 3")?;
    assert_eq!(
        wh.publish_views(std::slice::from_ref(&changed), 1_700_000_000_003)?[0].1,
        ViewPublishOutcome::Replaced { version_id: 2 }
    );
    let meta = wh
        .catalog()
        .load_view(&wh.resolve_ident("first_view")?)
        .unwrap()
        .metadata;
    assert_eq!(meta.versions.len(), 2);
    assert_eq!(
        meta.sql_for_dialect("goose"),
        Some(changed.query_sql.as_str())
    );
    assert_eq!(meta.properties["goose.managed_by"], "gooseflow");
    let mut req = goose_iceberg_catalog::CreateViewRequest::new(
        meta.current_schema().unwrap().clone(),
        vec![goose_iceberg_spec::ViewRepresentation::goose_sql(
            "SELECT id FROM clean_orders",
        )],
        vec!["public".into()],
        1_700_000_000_004,
    );
    req.properties
        .insert("goose.managed_by".into(), "postberg".into());
    wh.catalog()
        .create_view(&wh.resolve_ident("foreign_view")?, req)
        .unwrap();
    let before = puts();
    let other = parse_view("CREATE VIEW foreign_view AS SELECT id FROM clean_orders")?;
    let err = wh
        .publish_views(&[other], 1_700_000_000_005)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("postberg") && err.contains("foreign_view"),
        "{err}"
    );
    assert_eq!(puts(), before);
    Ok(())
}
