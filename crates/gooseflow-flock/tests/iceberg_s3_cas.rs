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
use std::sync::atomic::Ordering;

use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::CatalogError;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::S3CasCatalog;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::IcebergType;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest;
use goose_iceberg_storage::OpendalObjectIO;
use goose_iceberg_storage::S3Builder;
use gooseflow_flock::LINEAGE_SNAPSHOT_ID_PROP;
use gooseflow_flock::Result;
use gooseflow_flock::S3CasWarehouse;
use gooseflow_flock::UpstreamTransition;
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::parse_s3_cas_table_ident;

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

    let marks = BTreeMap::from([("lake.public.orders".to_owned(), 50)]);
    s3_wh.advance_watermark_metadata(
        "lake.public.clean_orders",
        100,
        &marks,
        &marks,
        "abcd1234abcd1234",
    )?;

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
    //    an old table-level anchor must expire.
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
    assert!(st_compact.upstream_watermarks.is_empty());
    assert!(st_compact.query_hash.is_none());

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
        let commit = s3_wh.control(table, "pause", Some("maintenance"));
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

#[cfg(unix)]
#[test]
fn local_warehouse_sink_path_check_resolves_symlinks_and_rejects_escape() -> Result<()> {
    let tmp = tempfile::tempdir().unwrap();
    let real_wh = tmp.path().join("real_warehouse");
    std::fs::create_dir_all(&real_wh).unwrap();
    let link_wh = tmp.path().join("link_warehouse");
    std::os::unix::fs::symlink(&real_wh, &link_wh).unwrap();

    let local_wh = S3CasWarehouse::local(&real_wh, "lake", "default")?;
    let linked_table = link_wh.join("orders_dt");
    local_wh.check_sink_path_within_warehouse(&linked_table.to_string_lossy())?;
    local_wh.check_sink_path_within_warehouse(&format!("file://{}", linked_table.display()))?;

    // Sibling prefix, parent traversal, and remote scheme must all fail closed.
    assert!(
        local_wh
            .check_sink_path_within_warehouse(
                &tmp.path()
                    .join("real_warehouse_other/orders_dt")
                    .to_string_lossy()
            )
            .is_err()
    );
    assert!(
        local_wh
            .check_sink_path_within_warehouse(&format!("{}/../outside", link_wh.display()))
            .is_err()
    );
    assert!(
        local_wh
            .check_sink_path_within_warehouse(&format!(
                "{}/nonexistent/../../outside",
                link_wh.display()
            ))
            .is_err()
    );
    assert!(
        local_wh
            .check_sink_path_within_warehouse("s3://lake/warehouse/orders_dt")
            .is_err()
    );
    assert!(local_wh.check_sink_path_within_warehouse("").is_err());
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
    get_keys: Vec<String>,
    head_keys: Vec<String>,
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
            let mut guard = state.lock().unwrap();
            guard.head_keys.push(key.clone());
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
            let mut guard = state.lock().unwrap();
            guard.get_keys.push(key.clone());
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
    let ctrl = FlockController::new(CascadeOrchestrator {
        executor: InMemoryFlockExecutor::default(),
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
    assert_eq!(first.wake_tier, WakeTier::L3FullRecompute);
    assert_eq!(
        first.published_views,
        vec![
            ("first_view".into(), ViewPublishOutcome::Created),
            ("second_view".into(), ViewPublishOutcome::Created)
        ]
    );
    let exec = &ctrl.orchestrator.executor;
    {
        let jobs = exec.submitted.lock().unwrap();
        assert_eq!(jobs.len(), 2);
        for (job, view) in jobs.iter().zip(&views) {
            assert_eq!(
                job.sql,
                format!(
                    r#"CREATE OR REPLACE VIEW "lake"."public"."{}" WITH ('gooseflow.query_hash' = '{}') AS {}"#,
                    view.name,
                    view.query_hash,
                    view.query_sql.trim()
                )
            );
            let mut req = goose_iceberg_catalog::CreateViewRequest::new(
                goose_iceberg_spec::Schema::new(0, vec![Field::new(1, "id", "long", true)]),
                vec![goose_iceberg_spec::ViewRepresentation::goose_sql(
                    &view.query_sql,
                )],
                vec!["public".into()],
                1_700_000_000_002,
            );
            req.properties
                .insert("gooseflow.query_hash".into(), view.query_hash.clone());
            req.properties
                .insert("goose.managed_by".into(), "gooseflow".into());
            wh.catalog()
                .create_view(&wh.resolve_ident(&view.name)?, req)
                .unwrap();
        }
    }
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
    assert_eq!(exec.submitted.lock().unwrap().len(), 2);
    let changed = parse_view("CREATE VIEW first_view AS SELECT id FROM clean_orders WHERE id > 3")?;
    assert_eq!(
        wh.publish_views(std::slice::from_ref(&changed), exec)?[0].1,
        ViewPublishOutcome::Replaced { version_id: 2 }
    );
    let meta = wh
        .catalog()
        .load_view(&wh.resolve_ident("first_view")?)
        .unwrap()
        .metadata;
    assert_eq!(exec.submitted.lock().unwrap().len(), 3);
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
    let err = wh.publish_views(&[other], exec).unwrap_err().to_string();
    assert!(
        err.contains("postberg") && err.contains("foreign_view"),
        "{err}"
    );
    assert_eq!(puts(), before);
    Ok(())
}

#[test]
fn s3_cas_commit_from_loaded_o1_validation_get_many_and_nested_iceberg_types() -> Result<()> {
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

    // 1. Nested IcebergType schema (struct, list, map, nested double) round-trips cleanly.
    let ident = TableIdent::new(ns.clone(), "nested_events").unwrap();
    let loc = catalog.default_table_location(&ident).unwrap();
    let initial = TableMetadata::new(
        3,
        "22222222-3333-4444-8555-666666666666",
        &loc,
        1_700_000_000_000,
        &[
            Field::new(1, "id", "long", true),
            Field::new(
                2,
                "payload",
                IcebergType::Struct {
                    fields: vec![
                        Field::new(
                            3,
                            "tags",
                            IcebergType::List {
                                element_id: 4,
                                element: Box::new(IcebergType::from("string")),
                                element_required: false,
                            },
                            false,
                        ),
                        Field::new(
                            5,
                            "scores",
                            IcebergType::Map {
                                key_id: 6,
                                key: Box::new(IcebergType::from("string")),
                                value_id: 7,
                                value: Box::new(IcebergType::from("double")),
                                value_required: false,
                            },
                            false,
                        ),
                    ],
                },
                false,
            ),
        ],
    )
    .unwrap();
    let _created = catalog.create_table(&ident, &initial).unwrap();
    let mut loaded = catalog.load_table(&ident).unwrap();

    // 2. Append 5 sequential snapshots retaining prior manifests so Tier 2 O(1) delta validation
    //    applies; verify snapshot 5 does not re-read historical manifests snap-1..=snap-4.
    let mut prior_manifests = Vec::new();
    let origin = WriteOrigin::managed(MANAGED_BY_GOOSEFLOW);
    let options = CommitOptions::new().with_write_origin(origin);
    for step in 1..=5i64 {
        let prior = &loaded.metadata;
        let seq = prior.json()["last-sequence-number"].as_u64().unwrap() + 1;
        let base = format!("{loc}/metadata/snap-{step}");
        let mut snap = Snapshot {
            snapshot_id: 1000 + step,
            parent_snapshot_id: prior.current().map(|s| s.snapshot_id),
            sequence_number: seq,
            timestamp_ms: 1_700_000_000_000 + step * 1_000,
            manifest_list: format!("{base}.list"),
            schema_id: Some(prior.schema_id()),
            summary: BTreeMap::from([
                ("operation".to_owned(), "append".to_owned()),
                ("added-records".to_owned(), "10".to_owned()),
                ("total-records".to_owned(), (step * 10).to_string()),
            ]),
            first_row_id: None,
            added_rows: None,
        };
        let data = Entry {
            path: format!("{loc}/data/part-{step}.parquet"),
            size: 32,
            snapshot: snap.snapshot_id,
            count: 10,
            sequence: seq,
            file_sequence: seq,
            ..Entry::default()
        };
        let (m, manifest_bytes) =
            manifest::encode_manifest(prior, &snap, format!("{base}.avro"), &[data], &[], [3; 16])
                .unwrap();
        io.put(&m.manifest_path, &manifest_bytes).unwrap();
        let mut list = prior_manifests.clone();
        list.push(m);
        manifest::allocate_list(prior, &mut snap, &mut list).unwrap();
        io.put(
            &snap.manifest_list,
            &manifest::encode_list(&snap, &list, [5; 16]).unwrap(),
        )
        .unwrap();
        let next = prior.with_snapshot(&snap).unwrap();

        s3.state.lock().unwrap().get_keys.clear();
        loaded = catalog
            .commit_table_from_loaded(&ident, &loaded, &next, &options)
            .unwrap();
        let gets = s3.state.lock().unwrap().get_keys.clone();
        if step == 5 {
            // Tier-2b O(M_cur + ΔM) validation (goose-iceberg#15 Round-3 circuit breaker):
            // reads parent + new manifest lists and each of the 5 live manifests once without
            // replaying historical manifest lists (`snap-1..3.list`).
            assert_eq!(
                gets.len(),
                7,
                "expected Tier-2b 2 lists + 5 live manifests on commit #5, got: {gets:?}"
            );
            assert!(
                !gets.iter().any(|k| k.contains("snap-1.list")
                    || k.contains("snap-2.list")
                    || k.contains("snap-3.list")),
                "expected zero historical manifest-list replays, got: {gets:?}"
            );
            assert!(
                gets.iter().any(|k| k.ends_with("snap-5.avro")),
                "expected new manifest to be validated, got: {gets:?}"
            );
        }
        prior_manifests = list;
    }

    let s3_wh = S3CasWarehouse::from_catalog(catalog, ns, Some("lake".to_owned()), BTreeMap::new());
    assert_eq!(
        s3_wh.schema_column_names("lake.public.nested_events")?,
        vec!["id", "payload"]
    );
    let meta = s3_wh
        .load_table_metadata("lake.public.nested_events")?
        .expect("nested table metadata");
    let state = catalog_state_from_iceberg_metadata(&meta);
    assert!(
        state.has_float_columns,
        "nested double inside struct->map must flag has_float_columns"
    );

    // 3. Watermark metadata commit via commit_table_from_loaded performs exactly 2 GETs (pointer +
    //    current metadata from load_table) with zero redundant reload or manifest GETs.
    s3.state.lock().unwrap().get_keys.clear();
    let marks = BTreeMap::from([("lake.public.orders".to_owned(), 77)]);
    s3_wh.advance_watermark_metadata(
        "lake.public.nested_events",
        1005,
        &marks,
        &marks,
        "nested-query-hash",
    )?;
    let wm_gets = s3.state.lock().unwrap().get_keys.clone();
    assert_eq!(
        wm_gets.len(),
        2,
        "expected only 1 pointer GET + 1 metadata GET on watermark commit, got: {wm_gets:?}"
    );
    assert!(
        !wm_gets
            .iter()
            .any(|k| k.ends_with(".list") || k.ends_with(".avro")),
        "watermark commit must not read manifest lists or manifests, got: {wm_gets:?}"
    );

    // 4. OpendalObjectIO::get_many preserves order/duplicates and CasObjectStore::exists uses HEAD.
    let p1 = format!("{loc}/metadata/snap-1.avro");
    let p2 = format!("{loc}/metadata/snap-2.avro");
    let batch = io
        .get_many(&[p2.as_str(), p1.as_str(), p2.as_str()])
        .unwrap();
    assert_eq!(batch.len(), 3);
    assert_eq!(batch[0], batch[2]);
    assert_eq!(batch[1], io.get(&p1).unwrap());

    // Run HEAD-only `exists` checks before the error-aborting `get_many` call so no
    // cancelled sibling GET from `JoinSet` can arrive late on the mock S3 server thread.
    s3.state.lock().unwrap().get_keys.clear();
    s3.state.lock().unwrap().head_keys.clear();
    assert!(CasObjectStore::exists(io.as_ref(), &p1).unwrap());
    assert!(!CasObjectStore::exists(io.as_ref(), &format!("{loc}/metadata/missing.avro")).unwrap());
    let exists_gets = s3.state.lock().unwrap().get_keys.clone();
    assert!(
        exists_gets.is_empty(),
        "exists must use HEAD rather than GET, got: {exists_gets:?}"
    );
    assert_eq!(s3.state.lock().unwrap().head_keys.len(), 2);

    assert!(
        io.get_many(&[p1.as_str(), &format!("{loc}/metadata/missing.avro")])
            .is_err()
    );

    // 5. LocalStore::exists and LocalStore::get_many (via S3CasWarehouse::local) preserve order and
    //    deduplicate paths.
    let local_dir = tempfile::tempdir().unwrap();
    let local_wh = S3CasWarehouse::local(local_dir.path(), "lake", "public")?;
    let local_ns = Namespace::single("public").unwrap();
    local_wh
        .catalog()
        .create_namespace(&local_ns, BTreeMap::new())
        .unwrap();
    let local_ident = TableIdent::new(local_ns, "local_tbl").unwrap();
    let local_loc = local_wh
        .catalog()
        .default_table_location(&local_ident)
        .unwrap();
    assert!(!local_wh.catalog().table_exists(&local_ident).unwrap());
    // Directories at a pointer path must not report as existing file objects.
    let dir_ident = TableIdent::new(Namespace::single("public").unwrap(), "dir_collision").unwrap();
    let dir_pointer = local_dir
        .path()
        .join("_catalog/tables/public/dir_collision.json");
    std::fs::create_dir_all(&dir_pointer).unwrap();
    assert!(!local_wh.catalog().table_exists(&dir_ident).unwrap());
    let local_meta = TableMetadata::new(
        3,
        "33333333-4444-4555-8666-777777777777",
        &local_loc,
        1_700_000_000_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap();
    local_wh
        .catalog()
        .create_table(&local_ident, &local_meta)
        .unwrap();
    assert!(local_wh.catalog().table_exists(&local_ident).unwrap());
    let local_handle = local_wh
        .catalog()
        .table_handle(local_ident, &local_loc)
        .unwrap();
    let lp1 = format!("{local_loc}/data/a.bin");
    let lp2 = format!("{local_loc}/data/b.bin");
    local_handle.put(&lp1, b"alpha").unwrap();
    local_handle.put(&lp2, b"beta").unwrap();
    assert_eq!(
        local_handle
            .get_many(&[lp2.as_str(), lp1.as_str(), lp2.as_str()])
            .unwrap(),
        vec![b"beta".to_vec(), b"alpha".to_vec(), b"beta".to_vec()]
    );
    assert!(local_handle.get_many(&[]).unwrap().is_empty());
    assert!(
        local_handle
            .get_many(&[lp1.as_str(), &format!("{local_loc}/data/missing.bin")])
            .is_err()
    );
    Ok(())
}

#[test]
fn s3_cas_control_state_retries_occ_conflicts_preserves_concurrent_edits_and_fails_closed()
-> Result<()> {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use goose_iceberg_catalog::CasObjectStore;
    use goose_iceberg_catalog::ConditionalWrite;
    use goose_iceberg_catalog::S3CasError;
    use goose_iceberg_catalog::VersionedObject;
    use gooseflow_flock::ControlStateStore;
    use gooseflow_flock::WarehouseStore;

    struct RacingControlCasStore {
        inner: Arc<dyn CasObjectStore>,
        inject_conflict_once: AtomicBool,
    }

    impl ObjectIO for RacingControlCasStore {
        fn validate_object_path(&self, path: &str) -> anyhow::Result<()> {
            self.inner.validate_object_path(path)
        }
        fn get(&self, path: &str) -> anyhow::Result<Vec<u8>> {
            self.inner.get(path)
        }
        fn get_many(&self, paths: &[&str]) -> anyhow::Result<Vec<Vec<u8>>> {
            self.inner.get_many(paths)
        }
        fn put(&self, path: &str, bytes: &[u8]) -> anyhow::Result<()> {
            self.inner.put(path, bytes)
        }
    }

    impl CasObjectStore for RacingControlCasStore {
        fn exists(&self, key: &str) -> std::result::Result<bool, S3CasError> {
            self.inner.exists(key)
        }
        fn get_with_etag(&self, key: &str) -> anyhow::Result<Option<VersionedObject>> {
            self.inner.get_with_etag(key)
        }
        fn put_if_not_exists(&self, key: &str, bytes: &[u8]) -> anyhow::Result<ConditionalWrite> {
            if key.contains("/control/") && self.inject_conflict_once.swap(false, Ordering::SeqCst)
            {
                // Simulate a concurrent operator pausing the table just before `recompute` writes!
                let concurrent = serde_json::to_vec(&serde_json::json!({
                    "schema_version": 1,
                    "paused": true,
                    "pause_reason": "concurrent-operator",
                    "updated_utc_ms": 1234
                }))
                .unwrap();
                let _ = self.inner.put_if_not_exists(key, &concurrent)?;
            }
            self.inner.put_if_not_exists(key, bytes)
        }
        fn put_if_match(
            &self,
            key: &str,
            expected_etag: &str,
            bytes: &[u8],
        ) -> anyhow::Result<ConditionalWrite> {
            self.inner.put_if_match(key, expected_etag, bytes)
        }
        fn delete(&self, key: &str) -> anyhow::Result<()> {
            self.inner.delete(key)
        }
        fn delete_if_match(
            &self,
            key: &str,
            expected_etag: &str,
        ) -> anyhow::Result<ConditionalWrite> {
            self.inner.delete_if_match(key, expected_etag)
        }
        fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<String>> {
            self.inner.list_prefix(prefix)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let base_wh = S3CasWarehouse::local(dir.path(), "lake", "public")?;
    let ns = Namespace::single("public").unwrap();
    base_wh
        .catalog()
        .create_namespace(&ns, BTreeMap::new())
        .unwrap();
    let ident = TableIdent::new(ns.clone(), "orders_dt").unwrap();
    let loc = base_wh.catalog().default_table_location(&ident).unwrap();
    let init = TableMetadata::new(
        3,
        "44444444-5555-4666-8777-888888888888",
        &loc,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap();
    let created = base_wh.catalog().create_table(&ident, &init).unwrap();
    let snap_meta = append_dummy_snapshot(
        base_wh.catalog().store().as_ref(),
        &created.metadata,
        100,
        "append",
        10_000,
    );
    let committed = base_wh
        .catalog()
        .commit_table(&ident, &created.etag, &snap_meta)
        .unwrap();

    let racing_store: Arc<dyn CasObjectStore> = Arc::new(RacingControlCasStore {
        inner: Arc::clone(base_wh.catalog().store()),
        inject_conflict_once: AtomicBool::new(true),
    });
    let racing_cat =
        goose_iceberg_catalog::S3CasCatalog::new(base_wh.warehouse(), Arc::clone(&racing_store))
            .unwrap();
    let s3_wh =
        S3CasWarehouse::from_catalog(racing_cat, ns, Some("lake".to_owned()), BTreeMap::new());
    let store = WarehouseStore::S3Cas(Arc::new(s3_wh.clone()));

    // `recompute` encounters injected `put_if_not_exists` race from concurrent `pause`,
    // retries via `get_with_etag` + `put_if_match`, and preserves BOTH `paused` and `recompute`
    // with ZERO business table `metadata.json` mutations!
    store.control("lake.public.orders_dt", "recompute", None)?;
    let loaded_after = base_wh.catalog().load_table(&ident).unwrap();
    assert_eq!(
        loaded_after.pointer.metadata_version,
        committed.pointer.metadata_version
    );
    assert_eq!(loaded_after.etag, committed.etag);

    let st = store
        .load_table_catalog_state("orders_dt")?
        .expect("table state");
    assert!(st.paused);
    assert_eq!(st.pause_reason.as_deref(), Some("concurrent-operator"));
    assert!(st.force_full_recompute);

    // Clearing a stale/non-matching snapshot ID (`99`) leaves `recompute_after_snapshot: 100`
    // intact.
    assert!(!store.clear_recompute("orders_dt", Some(99))?);
    assert!(
        store
            .load_table_catalog_state("orders_dt")?
            .unwrap()
            .force_full_recompute
    );

    // Clearing the matching snapshot ID (`100`) clears `recompute_after_snapshot` while preserving
    // `paused`!
    assert!(store.clear_recompute("orders_dt", Some(100))?);
    let st_after_clear = store
        .load_table_catalog_state("orders_dt")?
        .expect("table state");
    assert!(st_after_clear.paused);
    assert!(!st_after_clear.force_full_recompute);

    // Resuming deletes the clean external control record completely.
    store.control("orders_dt", "resume", None)?;
    assert!(s3_wh.load_control("orders_dt")?.is_none());

    // Corrupt JSON or unsupported `schema_version` in control record fails closed.
    let cs: ControlStateStore = s3_wh.control_state_store();
    let key = cs.record_key("lake.public.orders_dt")?;
    racing_store
        .put(&key, br#"{"schema_version": 99, "paused": true}"#)
        .unwrap();
    assert!(store.load_table_catalog_state("orders_dt").is_err());
    racing_store.delete(&key).unwrap();
    racing_store.put(&key, b"{corrupt").unwrap();
    assert!(store.load_table_catalog_state("orders_dt").is_err());

    Ok(())
}
