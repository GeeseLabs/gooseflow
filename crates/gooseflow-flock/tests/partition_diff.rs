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
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use goose_iceberg_arrow::ParquetCompression;
use goose_iceberg_arrow::arrow_schema;
use goose_iceberg_arrow::write_data_file;
use goose_iceberg_arrow::write_puffin_dv_for_file;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::S3CasCatalog;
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
use gooseflow_flock::DEFAULT_MAX_AFFECTED_PARTITIONS;
use gooseflow_flock::FlockControlOptions;
use gooseflow_flock::FlockController;
use gooseflow_flock::FreshnessSpec;
use gooseflow_flock::InMemoryFlockExecutor;
use gooseflow_flock::InPlaceCompactOutcome;
use gooseflow_flock::PartitionAlignment;
use gooseflow_flock::PartitionKeyValue;
use gooseflow_flock::PartitionScope;
use gooseflow_flock::S3CasWarehouse;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::WakeTier;
use gooseflow_flock::WarehouseStore;
use gooseflow_flock::analyze_partition_alignment;
use gooseflow_flock::build_partition_scoped_recompute_sql;
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::parse_models_sql;
use gooseflow_flock::sql_ast::TableRewrite;
use gooseflow_flock::sql_ast::extract_sources_from_query;
use gooseflow_flock::sql_ast::parse_select_query;
use gooseflow_flock::sql_ast::rewrite_query_spans;
use serde_json::json;

fn create_partitioned_table(
    wh: &S3CasWarehouse,
    ns: &Namespace,
    name: &str,
    transform: &str,
) -> (TableIdent, String, Vec<Field>) {
    let ident = TableIdent::new(ns.clone(), name).unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();
    let fields = vec![
        Field::new(1, "id", "long", true),
        Field::new(2, "region", "string", false),
        Field::new(3, "amt", "long", true),
    ];
    let mut init = TableMetadata::new(
        3,
        "aaaa1111-bbbb-4ccc-8ddd-eeeeeeeeeeee",
        &loc,
        1_000,
        &fields,
    )
    .unwrap()
    .json()
    .clone();
    init["partition-specs"] = json!([{
        "spec-id": 0,
        "fields": [{"source-id": 2, "field-id": 1000, "name": "region", "transform": transform}]
    }]);
    init["default-spec-id"] = json!(0);
    init["last-partition-id"] = json!(1000);
    wh.catalog()
        .create_table(&ident, &TableMetadata::validate(init).unwrap())
        .unwrap();
    (ident, loc, fields)
}

fn append_partition_rows(
    cat: &S3CasCatalog,
    ident: &TableIdent,
    snap_id: i64,
    region: Option<&str>,
    rows: &[(i64, i64)],
    tag: &str,
) -> Entry {
    let loaded = cat.load_table(ident).unwrap();
    let io = cat.store();
    let loc = loaded.metadata.json()["location"].as_str().unwrap();
    let seq = loaded.metadata.json()["last-sequence-number"]
        .as_u64()
        .unwrap()
        + 1;
    let fields = loaded.metadata.fields();
    let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
    let regs: Vec<Option<&str>> = rows.iter().map(|_| region).collect();
    let amts: Vec<i64> = rows.iter().map(|(_, amt)| *amt).collect();
    let mut cols: Vec<arrow_array::ArrayRef> = vec![
        Arc::new(arrow_array::Int64Array::from(ids)),
        Arc::new(arrow_array::StringArray::from(regs)),
        Arc::new(arrow_array::Int64Array::from(amts)),
    ];
    if fields.len() == 4 {
        let notes: Vec<Option<&str>> = rows.iter().map(|_| Some("v2")).collect();
        cols.push(Arc::new(arrow_array::StringArray::from(notes)));
    }
    let batch = arrow_array::RecordBatch::try_new(arrow_schema(fields).unwrap(), cols).unwrap();
    let written = write_data_file(fields, &[batch], ParquetCompression::Zstd).unwrap();
    let path = format!("{loc}/data/{tag}-{snap_id}.parquet");
    io.put(&path, &written.bytes).unwrap();
    let part_lit = match region {
        Some(r) => Literal::String(r.to_owned()),
        None => Literal::Null,
    };
    let entry = Entry {
        content: 0,
        path,
        spec_id: 0,
        partition: BTreeMap::from([("region".to_owned(), part_lit)]),
        size: written.file_size_in_bytes,
        count: written.record_count,
        snapshot: snap_id,
        sequence: seq,
        file_sequence: seq,
        ..Entry::default()
    };

    let mut prior_manifests = Vec::new();
    let mut total_records = entry.count;
    let mut total_pos = 0u64;
    if let Some(head) = loaded.metadata.current() {
        prior_manifests =
            manifest::decode_list(head, &io.get(&head.manifest_list).unwrap()).unwrap();
        for e in entries(io.as_ref(), &loaded.metadata, head).unwrap() {
            if e.content == 0 {
                total_records += e.count;
            } else {
                total_pos += e.count;
            }
        }
    }
    let mut snap = Snapshot {
        snapshot_id: snap_id,
        parent_snapshot_id: loaded.metadata.current().map(|s| s.snapshot_id),
        sequence_number: seq,
        timestamp_ms: 10_000 + snap_id * 1_000,
        manifest_list: format!("{loc}/metadata/app-{snap_id}-{seq}.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), total_records.to_string()),
            ("total-position-deletes".to_owned(), total_pos.to_string()),
            ("total-equality-deletes".to_owned(), "0".to_owned()),
        ]),
        schema_id: Some(loaded.metadata.schema_id()),
        first_row_id: None,
        added_rows: None,
    };
    let (mf, mf_bytes) = manifest::encode_manifest(
        &loaded.metadata,
        &snap,
        format!("{loc}/metadata/app-{snap_id}-{seq}-d.avro"),
        std::slice::from_ref(&entry),
        &[],
        [snap_id as u8; 16],
    )
    .unwrap();
    io.put(&mf.manifest_path, &mf_bytes).unwrap();
    let mut alloc = vec![mf];
    manifest::allocate_list(&loaded.metadata, &mut snap, &mut alloc).unwrap();
    prior_manifests.extend(alloc);
    io.put(
        &snap.manifest_list,
        &manifest::encode_list(&snap, &prior_manifests, [0x99; 16]).unwrap(),
    )
    .unwrap();
    let next = loaded.metadata.with_snapshot(&snap).unwrap();
    cat.commit_table_from_loaded(
        ident,
        &loaded,
        &next,
        &CommitOptions::new().with_write_origin(WriteOrigin::Override),
    )
    .unwrap();
    entry
}

fn attach_partition_dv(
    cat: &S3CasCatalog,
    ident: &TableIdent,
    snap_id: i64,
    target: &Entry,
    positions: &[u64],
    tag: &str,
) {
    let loaded = cat.load_table(ident).unwrap();
    let io = cat.store();
    let loc = loaded.metadata.json()["location"].as_str().unwrap();
    let seq = loaded.metadata.json()["last-sequence-number"]
        .as_u64()
        .unwrap()
        + 1;
    let head = loaded.metadata.current().unwrap();
    let bitmap: Roaring64Bitmap = positions.iter().copied().collect();
    let dv = write_puffin_dv_for_file(&target.path, &bitmap, snap_id, seq as i64).unwrap();
    let dv_path = format!("{loc}/data/{tag}-{snap_id}.puffin");
    io.put(&dv_path, &dv.bytes).unwrap();
    let mut dv_entry = dv.entry;
    dv_entry.path = dv_path;
    dv_entry.spec_id = target.spec_id;
    dv_entry.partition = target.partition.clone();
    dv_entry.snapshot = snap_id;
    dv_entry.sequence = seq;
    dv_entry.file_sequence = seq;

    let mut total_records = 0u64;
    let mut total_pos = dv_entry.count;
    let mut total_del_files = 1u64;
    for e in entries(io.as_ref(), &loaded.metadata, head).unwrap() {
        if e.content == 0 {
            total_records += e.count;
        } else {
            total_pos += e.count;
            total_del_files += 1;
        }
    }
    let mut snap = Snapshot {
        snapshot_id: snap_id,
        parent_snapshot_id: Some(head.snapshot_id),
        sequence_number: seq,
        timestamp_ms: 10_000 + snap_id * 1_000,
        manifest_list: format!("{loc}/metadata/dv-{snap_id}-{seq}.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "delete".to_owned()),
            ("total-records".to_owned(), total_records.to_string()),
            ("total-position-deletes".to_owned(), total_pos.to_string()),
            ("total-equality-deletes".to_owned(), "0".to_owned()),
            ("total-delete-files".to_owned(), total_del_files.to_string()),
        ]),
        schema_id: Some(loaded.metadata.schema_id()),
        first_row_id: None,
        added_rows: None,
    };
    let (mf_p, bytes_p) = manifest::encode_manifest(
        &loaded.metadata,
        &snap,
        format!("{loc}/metadata/dv-{snap_id}-{seq}-p.avro"),
        &[dv_entry],
        &[],
        [0x55; 16],
    )
    .unwrap();
    io.put(&mf_p.manifest_path, &bytes_p).unwrap();
    let mut empty_alloc: Vec<manifest::ManifestFile> = Vec::new();
    manifest::allocate_list(&loaded.metadata, &mut snap, &mut empty_alloc).unwrap();
    let mut list = manifest::decode_list(head, &io.get(&head.manifest_list).unwrap()).unwrap();
    list.push(mf_p);
    io.put(
        &snap.manifest_list,
        &manifest::encode_list(&snap, &list, [0x66; 16]).unwrap(),
    )
    .unwrap();
    let next = loaded.metadata.with_snapshot(&snap).unwrap();
    cat.commit_table_from_loaded(
        ident,
        &loaded,
        &next,
        &CommitOptions::new().with_write_origin(WriteOrigin::Override),
    )
    .unwrap();
}

#[test]
fn freshness_rejects_duplicate_clause_and_parses_durations() {
    let models = parse_models_sql(
        "CREATE FLOW TABLE agg_lag FRESHNESS = '45 seconds' AS
           SELECT region, MAX(amt) AS max_amt FROM orders GROUP BY region;
         CREATE FLOW TABLE ds_lag FRESHNESS = DOWNSTREAM AS
           SELECT id, region FROM orders;",
    )
    .unwrap();
    assert_eq!(models.len(), 2);
    assert_eq!(
        models[0].freshness,
        FreshnessSpec::Duration(Duration::from_secs(45))
    );
    assert_eq!(models[1].freshness, FreshnessSpec::Downstream);

    let err = parse_models_sql(
        "CREATE FLOW TABLE dup FRESHNESS = '10s' FRESHNESS = '20s' AS SELECT id FROM orders;",
    )
    .unwrap_err();
    assert!(err.to_string().contains("duplicate"), "{err}");
}

#[test]
fn diff_affected_partitions_tracks_appends_puffin_dvs_compaction_and_fail_closed_guards() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let (ident, _, _) = create_partitioned_table(&wh, &ns, "orders", "identity");

    // Snap 1: 'us' and 'eu' initial seed; Snap 2: 'eu' seed.
    let e_us = append_partition_rows(
        wh.catalog(),
        &ident,
        1,
        Some("us"),
        &[(1, 100), (2, 200)],
        "us1",
    );
    let _e_eu = append_partition_rows(wh.catalog(), &ident, 2, Some("eu"), &[(3, 50)], "eu1");

    // Initial load (from = None) -> FullTable.
    let init_rep = wh
        .diff_affected_partitions(
            "lake.public.orders",
            None,
            2,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert!(matches!(init_rep.scope, PartitionScope::FullTable { .. }));

    // Same snapshot -> Empty.
    let same_rep = wh
        .diff_affected_partitions(
            "lake.public.orders",
            Some(2),
            2,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert_eq!(same_rep.scope, PartitionScope::Empty);

    // Snap 3: Puffin DV deleting row 0 in partition 'us' ONLY!
    attach_partition_dv(wh.catalog(), &ident, 3, &e_us, &[0], "dv-us");
    let dv_rep = wh
        .diff_affected_partitions(
            "lake.public.orders",
            Some(2),
            3,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert!(!dv_rep.is_pure_replace);
    assert_eq!(dv_rep.added_delete_files, 1);
    assert_eq!(
        dv_rep.scope,
        PartitionScope::Affected {
            source_column: "region".to_owned(),
            partition_field: "region".to_owned(),
            values: vec![PartitionKeyValue::try_string("us").unwrap()],
        }
    );

    // Snap 4: pure MAINTAIN compaction (replace) folding the Puffin DV -> Empty (is_pure_replace)!
    let compact_out = wh
        .compact_in_place_maintain(
            "lake.public.orders",
            &AutoOptimizePolicy::default(),
            30_000,
            Some(&WriteOrigin::Override),
            2,
        )
        .unwrap();
    let InPlaceCompactOutcome::Compacted {
        snapshot_id: comp_snap,
        ..
    } = compact_out
    else {
        panic!("expected compaction, got {compact_out:?}");
    };
    let comp_rep = wh
        .diff_affected_partitions(
            "lake.public.orders",
            Some(3),
            comp_snap,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert!(comp_rep.is_pure_replace);
    assert_eq!(comp_rep.scope, PartitionScope::Empty);

    // Snap 40000: append to 'ap' with apostrophe escaping (`o'reilly`) + check max_partitions cap.
    append_partition_rows(
        wh.catalog(),
        &ident,
        40_000,
        Some("o'reilly"),
        &[(4, 75)],
        "ap1",
    );
    let ap_rep = wh
        .diff_affected_partitions(
            "lake.public.orders",
            Some(comp_snap),
            40_000,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert_eq!(
        ap_rep.scope,
        PartitionScope::Affected {
            source_column: "region".to_owned(),
            partition_field: "region".to_owned(),
            values: vec![PartitionKeyValue::try_string("o'reilly").unwrap()],
        }
    );
    // Cap = 0 forces FullTable fallback.
    let cap_rep = wh
        .diff_affected_partitions("lake.public.orders", Some(comp_snap), 40_000, 0)
        .unwrap();
    assert!(matches!(cap_rep.scope, PartitionScope::FullTable { .. }));

    // Snap 40001: NULL partition value -> fails closed to FullTable (avoiding SQL IN(NULL) trap).
    append_partition_rows(wh.catalog(), &ident, 40_001, None, &[(5, 10)], "nullp");
    let null_rep = wh
        .diff_affected_partitions(
            "lake.public.orders",
            Some(40_000),
            40_001,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert!(matches!(null_rep.scope, PartitionScope::FullTable { .. }));

    // Rollback / reverse snapshot direction -> fails closed to FullTable with schema_evolved=false!
    let rev_rep = wh
        .diff_affected_partitions(
            "lake.public.orders",
            Some(40_001),
            40_000,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert!(!rev_rep.schema_evolved);
    assert!(matches!(rev_rep.scope, PartitionScope::FullTable { .. }));

    // Control characters in string partition value -> fail closed to FullTable (P1-7).
    append_partition_rows(
        wh.catalog(),
        &ident,
        40_002,
        Some("bad\r\nkey"),
        &[(6, 1)],
        "ctrl",
    );
    let ctrl_rep = wh
        .diff_affected_partitions(
            "lake.public.orders",
            Some(40_001),
            40_002,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert!(!ctrl_rep.schema_evolved);
    assert!(matches!(ctrl_rep.scope, PartitionScope::FullTable { .. }));

    // Schema evolution -> schema_evolved = true, scope = FullTable (both from != to AND from ==
    // to!).
    let loaded = wh.catalog().load_table(&ident).unwrap();
    let mut evolved = loaded.metadata.json().clone();
    evolved["schemas"].as_array_mut().unwrap().push(json!({
        "type": "struct",
        "schema-id": 1,
        "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": false, "type": "string"},
            {"id": 3, "name": "amt", "required": true, "type": "long"},
            {"id": 4, "name": "note", "required": false, "type": "string"}
        ]
    }));
    evolved["current-schema-id"] = json!(1);
    evolved["last-column-id"] = json!(4);
    evolved["last-updated-ms"] = json!(90_000);
    wh.catalog()
        .commit_table_from_loaded(
            &ident,
            &loaded,
            &TableMetadata::validate(evolved).unwrap(),
            &CommitOptions::new().with_write_origin(WriteOrigin::Override),
        )
        .unwrap();
    let evo_rep = wh
        .diff_affected_partitions(
            "lake.public.orders",
            Some(40_000),
            40_001,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert!(evo_rep.schema_evolved);
    assert!(matches!(evo_rep.scope, PartitionScope::FullTable { .. }));

    // Metadata-only DDL schema evolution must also be detected when from == to (P1-1).
    let evo_same_rep = wh
        .diff_affected_partitions(
            "lake.public.orders",
            Some(40_002),
            40_002,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert!(evo_same_rep.schema_evolved);
    assert!(matches!(
        evo_same_rep.scope,
        PartitionScope::FullTable { .. }
    ));

    // Non-identity transform (bucket[4]) fails closed to FullTable.
    let (bucket_ident, _, _) = create_partitioned_table(&wh, &ns, "bucketed", "bucket[4]");
    let mut b_loaded = wh.catalog().load_table(&bucket_ident).unwrap();
    for s_id in 1..=2i64 {
        let mut s = Snapshot {
            snapshot_id: s_id,
            parent_snapshot_id: b_loaded.metadata.current().map(|x| x.snapshot_id),
            sequence_number: s_id as u64,
            timestamp_ms: s_id * 1_000,
            manifest_list: format!(
                "{}/metadata/b-{s_id}.avro",
                b_loaded.metadata.json()["location"].as_str().unwrap()
            ),
            summary: Summary::from([
                ("operation".to_owned(), "append".to_owned()),
                ("total-records".to_owned(), "1".to_owned()),
            ]),
            schema_id: Some(0),
            first_row_id: b_loaded.metadata.next_row_id(),
            added_rows: Some(1),
        };
        let e = Entry {
            content: 0,
            path: format!(
                "{}/data/b-{s_id}.parquet",
                b_loaded.metadata.json()["location"].as_str().unwrap()
            ),
            spec_id: 0,
            partition: BTreeMap::from([("region".to_owned(), Literal::Int(1))]),
            size: 100,
            count: 1,
            snapshot: s_id,
            sequence: s_id as u64,
            file_sequence: s_id as u64,
            ..Entry::default()
        };
        let (mf, mfb) = manifest::encode_manifest(
            &b_loaded.metadata,
            &s,
            format!(
                "{}/metadata/bm-{s_id}.avro",
                b_loaded.metadata.json()["location"].as_str().unwrap()
            ),
            &[e],
            &[],
            [s_id as u8; 16],
        )
        .unwrap();
        wh.catalog().store().put(&mf.manifest_path, &mfb).unwrap();
        let mut alloc = vec![mf];
        manifest::allocate_list(&b_loaded.metadata, &mut s, &mut alloc).unwrap();
        wh.catalog()
            .store()
            .put(
                &s.manifest_list,
                &manifest::encode_list(&s, &alloc, [0x77; 16]).unwrap(),
            )
            .unwrap();
        let next = b_loaded.metadata.with_snapshot(&s).unwrap();
        b_loaded = wh
            .catalog()
            .commit_table_from_loaded(
                &bucket_ident,
                &b_loaded,
                &next,
                &CommitOptions::new().with_write_origin(WriteOrigin::Override),
            )
            .unwrap();
    }
    let bucket_rep = wh
        .diff_affected_partitions(
            "lake.public.bucketed",
            Some(1),
            2,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert!(matches!(bucket_rep.scope, PartitionScope::FullTable { .. }));
}

#[test]
fn partition_alignment_proves_safe_non_monotonic_queries_and_rejects_unsafe_ones() {
    let allowed = [
        (
            "SELECT region, MIN(amt) AS lo, MAX(amt) AS hi, COUNT(DISTINCT id) AS uniq FROM orders WHERE amt > 0 GROUP BY region HAVING MAX(amt) > 10",
            "region",
        ),
        (
            "SELECT o.region AS reg, AVG(o.amt) AS avg_amt FROM orders AS o GROUP BY o.region",
            "reg",
        ),
        ("SELECT DISTINCT region, id FROM orders", "region"),
        (
            "SELECT region, id, ROW_NUMBER() OVER (PARTITION BY region ORDER BY amt DESC, id ASC) AS rn FROM orders",
            "region",
        ),
    ];
    for (sql, expected_target_col) in allowed {
        let q = parse_select_query(sql).unwrap();
        let aligned = analyze_partition_alignment(&q, "orders", "region")
            .unwrap_or_else(|| panic!("expected alignment for: {sql}"));
        assert_eq!(
            aligned,
            PartitionAlignment {
                source_column: "region".to_owned(),
                target_column: expected_target_col.to_owned(),
            }
        );
    }

    let rejected = [
        // Ungrouped aggregate crosses partitions
        "SELECT MAX(amt) AS hi FROM orders",
        // Missing partition col in GROUP BY
        "SELECT id, MAX(amt) AS hi FROM orders GROUP BY id",
        // Output-alias shadowing in GROUP BY must fail closed
        "SELECT region AS r, MAX(amt) AS hi FROM orders GROUP BY r",
        // Non-partition SELECT alias shadowing source_partition_col (P1-2)
        "SELECT region AS raw_region, amt AS region, MAX(id) AS hi FROM orders GROUP BY region",
        // DISTINCT ON crosses partitions (P0-1)
        "SELECT DISTINCT ON (id) region, id, amt FROM orders",
        // Unaliased column collision with aliased target_column (P0-2)
        "SELECT amt, region AS amt FROM orders",
        "SELECT (amt), region AS amt FROM orders",
        // Duplicate partition projection (P0-2)
        "SELECT region, region FROM orders",
        "SELECT region, * FROM orders",
        // Conflicting alias shadows partition column under wildcard (P0-2)
        "SELECT *, amt AS region FROM orders",
        // Multi-part QualifiedWildcard breaks alias rewrite (P1-3)
        "SELECT lake.public.orders.* FROM lake.public.orders",
        // Aggregate ORDER BY with subquery / volatile / window (P0-3)
        "SELECT region, ARRAY_AGG(amt ORDER BY (SELECT MAX(x) FROM other_tbl)) AS arr FROM orders GROUP BY region",
        "SELECT region, STRING_AGG(CAST(amt AS VARCHAR), ',' ORDER BY RANDOM()) AS s FROM orders GROUP BY region",
        "SELECT region, ARRAY_AGG(amt ORDER BY SUM(amt) OVER ()) AS arr FROM orders GROUP BY region",
        // LIKE ESCAPE with subquery (P0-3)
        "SELECT region, id FROM orders WHERE region LIKE '%' ESCAPE (SELECT esc FROM other_tbl)",
        // Embedded time travel on source table (P1-4)
        "SELECT region, MAX(amt) AS hi FROM orders AT (VERSION => 1) GROUP BY region",
        // ROLLUP emits cross-partition super-aggregate rows
        "SELECT region, MAX(amt) AS hi FROM orders GROUP BY ROLLUP(region)",
        // Window without PARTITION BY region
        "SELECT region, ROW_NUMBER() OVER (ORDER BY amt DESC) AS rn FROM orders",
        // Volatile function inside window ORDER BY
        "SELECT region, ROW_NUMBER() OVER (PARTITION BY region ORDER BY RANDOM()) AS rn FROM orders",
        // Malformed NULLS without FIRST/LAST inside OVER falls back to unparsed -> None (P1-6)
        "SELECT region, ROW_NUMBER() OVER (PARTITION BY region ORDER BY amt NULLS) AS rn FROM orders",
        // Unparsed window frame clause fails closed
        "SELECT region, SUM(amt) OVER (PARTITION BY region ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM orders",
        // Global LIMIT crosses partitions
        "SELECT region, id FROM orders LIMIT 10",
        // QUALIFY fails closed
        "SELECT region, id FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY region ORDER BY id) = 1",
        // Float expression fails closed
        "SELECT region, MAX(amt * 1.5) AS hi FROM orders GROUP BY region",
        // Partition column not projected unmodified
        "SELECT UPPER(region) AS region, MAX(amt) AS hi FROM orders GROUP BY region",
        // Join query fails closed
        "SELECT a.region, MAX(a.amt) FROM orders a JOIN dims b ON a.id = b.id GROUP BY a.region",
    ];
    for sql in rejected {
        let q = parse_select_query(sql).unwrap();
        let src = if sql.contains("lake.public.orders") {
            "lake.public.orders"
        } else {
            "orders"
        };
        assert!(
            analyze_partition_alignment(&q, src, "region").is_none(),
            "expected fail-closed None for: {sql}"
        );
    }

    // P1-6: OVER parser must NOT regress valid SQL window forms (named window `partition`,
    // `TRIM(BOTH ' ' FROM ...)` inside OVER, empty OVER ()), and must degrade safely to None.
    for valid_over_sql in [
        "SELECT region, SUM(amt) OVER () AS s FROM orders",
        "SELECT region, SUM(amt) OVER (partition) AS s FROM orders",
        "SELECT region, SUM(amt) OVER (partition ORDER BY id) AS s FROM orders",
        "SELECT region, ROW_NUMBER() OVER (PARTITION BY TRIM(BOTH ' ' FROM region)) AS rn FROM orders",
        "SELECT region, ROW_NUMBER() OVER (PARTITION BY region ORDER BY amt DESC NULLS LAST) AS rn FROM orders",
    ] {
        let q = parse_select_query(valid_over_sql).unwrap();
        let expected_some = valid_over_sql.contains("NULLS LAST");
        assert_eq!(
            analyze_partition_alignment(&q, "orders", "region").is_some(),
            expected_some,
            "unexpected alignment result for: {valid_over_sql}"
        );
    }

    // P1-5: Subquery inside OVER ORDER BY must be both extracted as source AND rewritten by
    // rewrite_query_spans for root-cut snapshot pinning!
    let win_sub_sql = "SELECT region, ROW_NUMBER() OVER (PARTITION BY region ORDER BY (SELECT MAX(x) FROM other_tbl)) AS rn FROM orders";
    let win_sub_q = parse_select_query(win_sub_sql).unwrap();
    let srcs: Vec<String> = extract_sources_from_query(&win_sub_q)
        .into_iter()
        .map(|s| s.table)
        .collect();
    assert!(srcs.contains(&"other_tbl".to_owned()), "{srcs:?}");
    let pinned = rewrite_query_spans(
        win_sub_sql,
        &win_sub_q,
        &BTreeMap::from([(
            "other_tbl".to_owned(),
            TableRewrite {
                replacement: "other_tbl AT (VERSION => 77)".to_owned(),
                preserve_alias: false,
                keep_explicit_time_travel: false,
            },
        )]),
        None,
    );
    assert!(pinned.contains("other_tbl AT (VERSION => 77)"), "{pinned}");

    // Verify generated atomic partition-scoped SQL handles untrimmed SQL + trailing semicolon
    // + trailing `-- comment` (P1-A) and rejects mismatched source and duplicate target columns.
    let sql = "  SELECT o.region AS reg, MAX(o.amt) AS max_amt FROM lake.public.orders AS o WHERE o.amt > 0 OR o.amt < -10 GROUP BY o.region ; -- trailing comment\n ";
    let q = parse_select_query(sql).unwrap();
    let align = analyze_partition_alignment(&q, "lake.public.orders", "region").unwrap();
    let us_eu = vec![
        PartitionKeyValue::try_string("us").unwrap(),
        PartitionKeyValue::try_string("eu").unwrap(),
    ];
    let generated = build_partition_scoped_recompute_sql(
        "lake.public.region_stats",
        42,
        &["reg".to_owned(), "max_amt".to_owned()],
        "lake.public.orders",
        45,
        sql,
        &align,
        &us_eu,
    )
    .unwrap();
    assert!(
        generated.contains("CREATE OR REPLACE TABLE lake.public.region_stats USING ICEBERG AS")
    );
    assert!(generated.contains("AT (VERSION => 42)"));
    assert!(generated.contains("WHERE (reg IS NULL OR reg NOT IN ('us', 'eu'))"));
    assert!(generated.contains(
        "(SELECT * FROM lake.public.orders AT (VERSION => 45) WHERE region IN ('us', 'eu')) AS o"
    ));
    assert!(!generated.contains(';'), "{generated}");
    assert!(!generated.contains("-- trailing comment"), "{generated}");

    // P1-A fail-closed checks: empty values, mismatched source, duplicate target columns,
    // wildcard + extra column, duplicate output alias, and PartitionKeyValue serde invariants.
    assert!(
        build_partition_scoped_recompute_sql(
            "lake.public.region_stats",
            42,
            &["reg".to_owned(), "max_amt".to_owned()],
            "lake.public.orders",
            45,
            sql,
            &align,
            &[],
        )
        .is_err()
    );
    assert!(
        build_partition_scoped_recompute_sql(
            "lake.public.region_stats",
            42,
            &["reg".to_owned(), "max_amt".to_owned()],
            "lake.public.wrong_table",
            45,
            sql,
            &align,
            &us_eu[..1],
        )
        .is_err()
    );
    assert!(
        build_partition_scoped_recompute_sql(
            "lake.public.region_stats",
            42,
            &["reg".to_owned(), "REG".to_owned()],
            "lake.public.orders",
            45,
            sql,
            &align,
            &us_eu[..1],
        )
        .is_err()
    );
    for bad_proj in [
        "SELECT id, * FROM orders",
        "SELECT *, id FROM orders",
        "SELECT o.*, id FROM orders o",
        "SELECT region, id AS x, amt AS x FROM orders",
        "SELECT region, id AS X, amt AS x FROM orders",
    ] {
        let bq = parse_select_query(bad_proj).unwrap();
        assert!(
            analyze_partition_alignment(&bq, "orders", "region").is_none(),
            "expected None for non-isomorphic projection: {bad_proj}"
        );
    }
    assert!(PartitionKeyValue::try_string("bad\0str").is_none());
    assert!(PartitionKeyValue::try_string("bad\nstr").is_none());
    assert!(PartitionKeyValue::try_date(i32::MIN).is_none());
    assert!(PartitionKeyValue::try_date(-719_528).is_none());
    assert!(
        serde_json::from_str::<PartitionKeyValue>(r#"{"type":"string","value":"a\nb"}"#).is_err()
    );
    assert!(
        serde_json::from_str::<PartitionKeyValue>(r#"{"type":"date","value":-719528}"#).is_err()
    );
}

#[test]
fn diff_affected_partitions_handles_date_long_min_bool_renamed_part_field_and_equality_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let opts = CommitOptions::new().with_write_origin(WriteOrigin::Override);
    let io = wh.catalog().store();

    let run_case = |tbl: &str, ty: &str, pfield: &str, lit: Literal| {
        let ident = TableIdent::new(ns.clone(), tbl).unwrap();
        let loc = wh.catalog().default_table_location(&ident).unwrap();
        let fields = vec![
            Field::new(1, "id", "long", true),
            Field::new(2, "pk", ty, false),
        ];
        let mut init = TableMetadata::new(
            3,
            "bbbb1111-cccc-4ddd-8eee-ffffffffffff",
            &loc,
            1_000,
            &fields,
        )
        .unwrap()
        .json()
        .clone();
        init["partition-specs"] = json!([{
            "spec-id": 0,
            "fields": [{"source-id": 2, "field-id": 1000, "name": pfield, "transform": "identity"}]
        }]);
        init["default-spec-id"] = json!(0);
        init["last-partition-id"] = json!(1000);
        wh.catalog()
            .create_table(&ident, &TableMetadata::validate(init).unwrap())
            .unwrap();

        let mut loaded = wh.catalog().load_table(&ident).unwrap();
        let mut prior_mfs = Vec::new();
        for (idx, val) in [(1i64, None), (2i64, Some(lit))] {
            let mut snap = Snapshot {
                snapshot_id: idx,
                parent_snapshot_id: loaded.metadata.current().map(|s| s.snapshot_id),
                sequence_number: idx as u64,
                timestamp_ms: idx * 1_000,
                manifest_list: format!("{loc}/metadata/s-{idx}.avro"),
                summary: Summary::from([
                    ("operation".to_owned(), "append".to_owned()),
                    ("total-records".to_owned(), idx.to_string()),
                ]),
                schema_id: Some(0),
                first_row_id: None,
                added_rows: None,
            };
            let mut alloc = Vec::new();
            if let Some(p_lit) = val {
                let e = Entry {
                    content: 0,
                    path: format!("{loc}/data/f-{idx}.parquet"),
                    spec_id: 0,
                    partition: BTreeMap::from([(pfield.to_owned(), p_lit)]),
                    size: 128,
                    count: 1,
                    snapshot: idx,
                    sequence: idx as u64,
                    file_sequence: idx as u64,
                    ..Entry::default()
                };
                let (mf, mfb) = manifest::encode_manifest(
                    &loaded.metadata,
                    &snap,
                    format!("{loc}/metadata/m-{idx}.avro"),
                    &[e],
                    &[],
                    [idx as u8; 16],
                )
                .unwrap();
                io.put(&mf.manifest_path, &mfb).unwrap();
                alloc.push(mf);
            }
            manifest::allocate_list(&loaded.metadata, &mut snap, &mut alloc).unwrap();
            prior_mfs.extend(alloc);
            io.put(
                &snap.manifest_list,
                &manifest::encode_list(&snap, &prior_mfs, [0x44; 16]).unwrap(),
            )
            .unwrap();
            let next = loaded.metadata.with_snapshot(&snap).unwrap();
            loaded = wh
                .catalog()
                .commit_table_from_loaded(&ident, &loaded, &next, &opts)
                .unwrap();
        }
        wh.diff_affected_partitions(
            &format!("lake.public.{tbl}"),
            Some(1),
            2,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap()
    };

    // Valid pre-1970 date (-1 = 1969-12-31) with partition_field != source_column.
    let d_ok = PartitionKeyValue::try_date(-1).unwrap();
    assert_eq!(d_ok.to_sql_literal(), "DATE '1969-12-31'");
    assert_eq!(
        run_case("d_ok", "date", "pk_part", Literal::Date(-1)).scope,
        PartitionScope::Affected {
            source_column: "pk".to_owned(),
            partition_field: "pk_part".to_owned(),
            values: vec![d_ok],
        }
    );
    // Out-of-range i32::MIN / i32::MAX dates MUST fail closed without panicking (P0-4)!
    assert!(matches!(
        run_case("d_min", "date", "pk", Literal::Date(i32::MIN)).scope,
        PartitionScope::FullTable { .. }
    ));
    assert!(matches!(
        run_case("d_max", "date", "pk", Literal::Date(i32::MAX)).scope,
        PartitionScope::FullTable { .. }
    ));
    // Year 0 / BCE date (-719_528 = 0000-01-01) fails closed to FullTable (P0-4).
    assert!(matches!(
        run_case("d_zero", "date", "pk", Literal::Date(-719_528)).scope,
        PartitionScope::FullTable { .. }
    ));
    // i64::MIN formatted safely via CAST (P1-7).
    let l_min = PartitionKeyValue::long(i64::MIN);
    assert_eq!(
        l_min.to_sql_literal(),
        "CAST('-9223372036854775808' AS BIGINT)"
    );
    assert_eq!(
        run_case("l_min", "long", "pk", Literal::Long(i64::MIN)).scope,
        PartitionScope::Affected {
            source_column: "pk".to_owned(),
            partition_field: "pk".to_owned(),
            values: vec![l_min],
        }
    );
    // Boolean literal.
    let b_ok = PartitionKeyValue::boolean(true);
    assert_eq!(b_ok.to_sql_literal(), "TRUE");
    assert_eq!(
        run_case("b_ok", "boolean", "pk", Literal::Boolean(true)).scope,
        PartitionScope::Affected {
            source_column: "pk".to_owned(),
            partition_field: "pk".to_owned(),
            values: vec![b_ok],
        }
    );

    // Equality delete on identity-partitioned table fails closed to FullTable.
    let (eq_ident, eq_loc, _) = create_partitioned_table(&wh, &ns, "eq_del", "identity");
    append_partition_rows(wh.catalog(), &eq_ident, 1, Some("us"), &[(1, 10)], "e1");
    let loaded_eq = wh.catalog().load_table(&eq_ident).unwrap();
    let head_eq = loaded_eq.metadata.current().unwrap();
    let eq_entry = Entry {
        content: 2,
        path: format!("{eq_loc}/data/eq-del.parquet"),
        spec_id: 0,
        partition: BTreeMap::from([("region".to_owned(), Literal::String("us".to_owned()))]),
        size: 100,
        count: 1,
        snapshot: 2,
        sequence: 2,
        file_sequence: 2,
        equality_ids: vec![1],
        ..Entry::default()
    };
    let mut s_eq = Snapshot {
        snapshot_id: 2,
        parent_snapshot_id: Some(1),
        sequence_number: 2,
        timestamp_ms: 20_000,
        manifest_list: format!("{eq_loc}/metadata/s-eq.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "delete".to_owned()),
            ("total-records".to_owned(), "1".to_owned()),
            ("total-equality-deletes".to_owned(), "1".to_owned()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let (mf_eq, mfb_eq) = manifest::encode_manifest(
        &loaded_eq.metadata,
        &s_eq,
        format!("{eq_loc}/metadata/m-eq.avro"),
        &[eq_entry],
        &[],
        [0x88; 16],
    )
    .unwrap();
    io.put(&mf_eq.manifest_path, &mfb_eq).unwrap();
    let mut empty_alloc: Vec<manifest::ManifestFile> = Vec::new();
    manifest::allocate_list(&loaded_eq.metadata, &mut s_eq, &mut empty_alloc).unwrap();
    let mut list_eq =
        manifest::decode_list(head_eq, &io.get(&head_eq.manifest_list).unwrap()).unwrap();
    list_eq.push(mf_eq);
    io.put(
        &s_eq.manifest_list,
        &manifest::encode_list(&s_eq, &list_eq, [0x89; 16]).unwrap(),
    )
    .unwrap();
    let next_eq = loaded_eq.metadata.with_snapshot(&s_eq).unwrap();
    wh.catalog()
        .commit_table_from_loaded(&eq_ident, &loaded_eq, &next_eq, &opts)
        .unwrap();
    let eq_rep = wh
        .diff_affected_partitions(
            "lake.public.eq_del",
            Some(1),
            2,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert!(matches!(eq_rep.scope, PartitionScope::FullTable { .. }));
}

#[test]
fn flock_controller_uses_affected_partitions_for_non_monotonic_queries_and_falls_back_safely() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let (ident, _, _) = create_partitioned_table(&wh, &ns, "orders", "identity");

    let e_us = append_partition_rows(
        wh.catalog(),
        &ident,
        1,
        Some("us"),
        &[(1, 100), (2, 200)],
        "us1",
    );
    append_partition_rows(wh.catalog(), &ident, 2, Some("eu"), &[(3, 50)], "eu1");

    // Pre-create target Iceberg table schemas so `schema_column_names` resolves target columns.
    for (tbl, cols) in [
        (
            "region_stats",
            vec![
                Field::new(1, "region", "string", false),
                Field::new(2, "min_amt", "long", false),
                Field::new(3, "max_amt", "long", false),
                Field::new(4, "uniq_ids", "long", false),
            ],
        ),
        ("global_max", vec![Field::new(1, "hi", "long", false)]),
    ] {
        let t_ident = TableIdent::new(ns.clone(), tbl).unwrap();
        let t_loc = wh.catalog().default_table_location(&t_ident).unwrap();
        let t_meta = TableMetadata::new(
            3,
            "cccc1111-dddd-4eee-8fff-000000000000",
            &t_loc,
            1_000,
            &cols,
        )
        .unwrap();
        wh.catalog().create_table(&t_ident, &t_meta).unwrap();
    }

    let models = parse_models_sql(
        "CREATE FLOW TABLE lake.public.region_stats FRESHNESS = '1s' AS
           SELECT region, MIN(amt) AS min_amt, MAX(amt) AS max_amt, COUNT(DISTINCT id) AS uniq_ids
           FROM lake.public.orders WHERE amt > 0 GROUP BY region HAVING MAX(amt) >= 50;
         CREATE FLOW TABLE lake.public.global_max FRESHNESS = '1s' AS
           SELECT MAX(amt) AS hi FROM lake.public.orders;",
    )
    .unwrap();

    let exec = InMemoryFlockExecutor::default();
    let controller = FlockController::new(CascadeOrchestrator {
        executor: exec,
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_warehouse_store(WarehouseStore::S3Cas(Arc::new(wh.clone())));

    let load_orders = || {
        let m = wh
            .load_table_metadata("lake.public.orders")
            .unwrap()
            .unwrap();
        catalog_state_from_iceberg_metadata(&m)
    };
    let mut state = BTreeMap::from([("lake.public.orders".to_owned(), load_orders())]);

    // Tick 1: initial materialization -> both Full.
    let r1 = controller
        .run_tick(
            1,
            &["lake.public.orders"],
            &models,
            &mut state,
            10_000,
            &FlockControlOptions {
                force_refresh: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(r1.wake_tier, WakeTier::L3FullRecompute);
    assert_eq!(r1.executed[0].mode, CascadeMode::Full);
    assert_eq!(r1.executed[1].mode, CascadeMode::Full);

    // Tick 2: Iceberg v3 Puffin DV deleting row 0 in partition 'us' ONLY!
    attach_partition_dv(wh.catalog(), &ident, 3, &e_us, &[0], "dv-us-only");
    state.insert("lake.public.orders".to_owned(), load_orders());
    let r2 = controller
        .run_tick(
            2,
            &["lake.public.orders"],
            &models,
            &mut state,
            20_000,
            &FlockControlOptions {
                force_refresh: true,
                ..Default::default()
            },
        )
        .unwrap();
    // region_stats upgrades to AffectedPartitions, while unaligned global_max stays Full!
    let r2_region = r2
        .executed
        .iter()
        .find(|w| w.table == "lake.public.region_stats")
        .unwrap();
    let r2_global = r2
        .executed
        .iter()
        .find(|w| w.table == "lake.public.global_max")
        .unwrap();
    assert_eq!(r2_region.mode, CascadeMode::AffectedPartitions);
    assert_eq!(
        r2_region
            .lineage
            .as_ref()
            .unwrap()
            .properties
            .get("gooseflow.refresh_mode")
            .map(String::as_str),
        Some("partition_recompute")
    );
    assert_eq!(r2_global.mode, CascadeMode::Full);
    let submitted = controller.orchestrator.executor.submitted.lock().unwrap();
    let region_sql = submitted
        .iter()
        .rev()
        .find(|r| r.sql.contains("region_stats"))
        .unwrap()
        .sql
        .clone();
    drop(submitted);
    assert!(
        region_sql.contains("WHERE (region IS NULL OR region NOT IN ('us'))"),
        "{region_sql}"
    );
    assert!(
        region_sql.contains(
            "(SELECT * FROM lake.public.orders AT (VERSION => 3) WHERE region IN ('us'))"
        ),
        "{region_sql}"
    );
    assert!(
        region_sql.contains("'summary.gooseflow.refresh_mode' = 'partition_recompute'"),
        "{region_sql}"
    );

    // Verify WakeTier::L2Incremental when only partition-aligned model runs, AND verify P1-1:
    // AffectedPartitions and Full/recompute on the EXACT same snapshot cut emit DISTINCT
    // idempotency keys (preventing `goose serve` 409 Conflict deadlocks on recovery retries!).
    let base_pair = || {
        BTreeMap::from([
            ("lake.public.orders".to_owned(), load_orders()),
            (
                "lake.public.region_stats".to_owned(),
                gooseflow_flock::TableCatalogState {
                    current_snapshot_id: state["lake.public.region_stats"].current_snapshot_id,
                    upstream_watermarks: BTreeMap::from([("lake.public.orders".to_owned(), 2)]),
                    query_hash: state["lake.public.region_stats"].query_hash.clone(),
                    ..Default::default()
                },
            ),
        ])
    };
    let r2_only = controller
        .run_tick(
            20,
            &["lake.public.orders"],
            &models[..1],
            &mut base_pair(),
            25_000,
            &FlockControlOptions {
                force_refresh: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(r2_only.wake_tier, WakeTier::L2Incremental);
    assert_eq!(r2_only.executed[0].mode, CascadeMode::AffectedPartitions);
    let part_key = r2_only.executed[0]
        .lineage
        .as_ref()
        .unwrap()
        .properties
        .get("gooseflow.idempotency_key")
        .unwrap()
        .clone();

    let mut forced_state = base_pair();
    forced_state
        .get_mut("lake.public.region_stats")
        .unwrap()
        .force_full_recompute = true;
    let r2_forced = controller
        .run_tick(
            21,
            &["lake.public.orders"],
            &models[..1],
            &mut forced_state,
            26_000,
            &FlockControlOptions {
                force_refresh: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(r2_forced.executed[0].mode, CascadeMode::Full);
    let forced_key = r2_forced.executed[0]
        .lineage
        .as_ref()
        .unwrap()
        .properties
        .get("gooseflow.idempotency_key")
        .unwrap()
        .clone();
    assert_ne!(
        part_key, forced_key,
        "AffectedPartitions and Full recompute on identical snapshot cut must use distinct idempotency keys"
    );

    // P1-2: table-property `gooseflow.refresh_mode = "partition_recompute"` on a `replace`
    // snapshot must promote `snapshot_history.last().transition` to `FullReplacement` so
    // downstream Flow Tables never skip it as `CompactionOnly`.
    let prop_meta = json!({
        "format-version": 3,
        "current-snapshot-id": 20,
        "properties": {
            "gooseflow.lineage_snapshot_id": "20",
            "gooseflow.refresh_mode": "partition_recompute",
            "gooseflow.upstream_watermarks": "orders=3",
            "gooseflow.root_cut": "orders=3",
            "gooseflow.query_hash": "abcd"
        },
        "snapshots": [
            {"snapshot-id": 10, "timestamp-ms": 1000, "summary": {"operation": "append"}},
            {"snapshot-id": 20, "parent-snapshot-id": 10, "timestamp-ms": 2000, "summary": {"operation": "replace"}}
        ]
    });
    let prop_state = catalog_state_from_iceberg_metadata(&prop_meta);
    assert_eq!(
        prop_state.last_transition,
        gooseflow_flock::UpstreamTransition::FullReplacement
    );
    assert_eq!(
        prop_state.snapshot_history.last().unwrap().transition,
        gooseflow_flock::UpstreamTransition::FullReplacement
    );

    // Tick 3: schema evolution on source table forces safe Full fallback even for region_stats!
    let loaded_src = wh.catalog().load_table(&ident).unwrap();
    let mut evolved = loaded_src.metadata.json().clone();
    evolved["schemas"].as_array_mut().unwrap().push(json!({
        "type": "struct",
        "schema-id": 1,
        "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": false, "type": "string"},
            {"id": 3, "name": "amt", "required": true, "type": "long"},
            {"id": 4, "name": "note", "required": false, "type": "string"}
        ]
    }));
    evolved["current-schema-id"] = json!(1);
    evolved["last-column-id"] = json!(4);
    evolved["last-updated-ms"] = json!(90_000);
    wh.catalog()
        .commit_table_from_loaded(
            &ident,
            &loaded_src,
            &TableMetadata::validate(evolved).unwrap(),
            &CommitOptions::new().with_write_origin(WriteOrigin::Override),
        )
        .unwrap();
    append_partition_rows(wh.catalog(), &ident, 4, Some("us"), &[(9, 999)], "us2");
    state.insert("lake.public.orders".to_owned(), load_orders());
    let r3 = controller
        .run_tick(
            3,
            &["lake.public.orders"],
            &models[..1],
            &mut state,
            30_000,
            &FlockControlOptions {
                force_refresh: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(r3.wake_tier, WakeTier::L3FullRecompute);
    assert_eq!(r3.executed[0].mode, CascadeMode::Full);
}

/// Round-2 `[P0]` + `[P1-B]` regression tests:
/// 1. Multi-hop upstream logical `replace` (e.g. Flow Table `CREATE OR REPLACE` with
///    `gooseflow.refresh_mode = "full"` / `"partition_recompute"` / `"affected_partitions"` /
///    `"incremental"` / `"incremental_snapshot_diff"`, OR external `replace` changing live rows)
///    must NEVER short-circuit to `PartitionScope::Empty` or `CompactionOnly`.
/// 2. Unlisted aggregates with `ORDER BY` / `FILTER` / `DISTINCT` (`fsum(amt ORDER BY id)`,
///    `arbitrary(amt) FILTER (...)`, `custom_agg(DISTINCT amt)`) must classify as `FullOnly`.
/// 3. Subqueries inside `OVER (...)` (including `Err(_)` fallback and frame clauses) must be
///    extracted by `extract_sources_from_query` and rewritten by `rewrite_query_spans`.
#[test]
fn round2_logical_replace_never_short_circuits_and_ast_agg_over_subqueries() {
    use gooseflow_flock::QueryKind;
    use gooseflow_flock::UpstreamTransition;
    use gooseflow_flock::sql_ast::classify_query_ast;

    // 1. `loader.rs` transition classification: only `None` or `"noop"` may be `CompactionOnly`.
    for logical_mode in [
        "full",
        "FULL",
        "partition_recompute",
        "affected_partitions",
        "incremental",
        "incremental_snapshot_diff",
    ] {
        let meta_sum = json!({
            "format-version": 3,
            "current-snapshot-id": 2,
            "snapshots": [
                {"snapshot-id": 1, "timestamp-ms": 1000, "summary": {"operation": "append"}},
                {"snapshot-id": 2, "parent-snapshot-id": 1, "timestamp-ms": 2000, "summary": {
                    "operation": "replace",
                    "gooseflow.refresh_mode": logical_mode
                }}
            ]
        });
        assert_eq!(
            catalog_state_from_iceberg_metadata(&meta_sum).last_transition,
            UpstreamTransition::FullReplacement,
            "summary refresh_mode={logical_mode} must NOT be CompactionOnly"
        );
        let meta_prop = json!({
            "format-version": 3,
            "current-snapshot-id": 2,
            "properties": {
                "gooseflow.lineage_snapshot_id": "2",
                "gooseflow.refresh_mode": logical_mode
            },
            "snapshots": [
                {"snapshot-id": 1, "timestamp-ms": 1000, "summary": {"operation": "append"}},
                {"snapshot-id": 2, "parent-snapshot-id": 1, "timestamp-ms": 2000, "summary": {
                    "operation": "replace"
                }}
            ]
        });
        assert_eq!(
            catalog_state_from_iceberg_metadata(&meta_prop).last_transition,
            UpstreamTransition::FullReplacement,
            "property refresh_mode={logical_mode} must NOT be CompactionOnly"
        );
    }
    let meta_noop = json!({
        "format-version": 3,
        "current-snapshot-id": 2,
        "snapshots": [
            {"snapshot-id": 1, "timestamp-ms": 1000, "summary": {
                "operation": "append",
                "total-records": "10"
            }},
            {"snapshot-id": 2, "parent-snapshot-id": 1, "timestamp-ms": 2000, "summary": {
                "operation": "replace",
                "total-records": "10",
                "gooseflow.refresh_mode": "noop"
            }}
        ]
    });
    assert_eq!(
        catalog_state_from_iceberg_metadata(&meta_noop).last_transition,
        UpstreamTransition::CompactionOnly
    );

    // `[P0-1]`: Multi-hop `(1 -> 2 -> 3]` where snap 2 is a properties-anchored logical `replace`
    // and snap 3 is a subsequent physical compaction preserving table properties -> `loader.rs`
    // MUST still classify snap 2 as `FullReplacement` so `build_cascade_plan` NEVER plans `NoOp`!
    let multihop_prop_meta = json!({
        "format-version": 3,
        "current-snapshot-id": 3,
        "properties": {
            "gooseflow.lineage_snapshot_id": " 2 ",
            "gooseflow.refresh_mode": "partition_recompute"
        },
        "snapshots": [
            {"snapshot-id": 1, "timestamp-ms": 1000, "summary": {
                "operation": "append",
                "total-records": "2",
                "total-position-deletes": "0",
                "total-equality-deletes": "0"
            }},
            {"snapshot-id": 2, "parent-snapshot-id": 1, "timestamp-ms": 2000, "summary": {
                "operation": "replace",
                "total-records": "2",
                "total-position-deletes": "0",
                "total-equality-deletes": "0"
            }},
            {"snapshot-id": 3, "parent-snapshot-id": 2, "timestamp-ms": 3000, "summary": {
                "operation": "replace",
                "total-records": "2",
                "total-position-deletes": "0",
                "total-equality-deletes": "0"
            }}
        ]
    });
    let mh_state = catalog_state_from_iceberg_metadata(&multihop_prop_meta);
    assert_eq!(
        mh_state.snapshot_history[1].transition,
        UpstreamTransition::FullReplacement,
        "properties-anchored logical replace at snap 2 must remain FullReplacement after snap 3 compaction"
    );
    assert_eq!(
        mh_state.snapshot_history[2].transition,
        UpstreamTransition::CompactionOnly
    );
    let dt_models = parse_models_sql(
        "CREATE FLOW TABLE lake.public.dt FRESHNESS = '1s' AS SELECT region, MAX(amt) AS hi FROM lake.public.stage_orders GROUP BY region;",
    )
    .unwrap();
    let mh_catalog = BTreeMap::from([
        ("lake.public.stage_orders".to_owned(), mh_state),
        (
            "lake.public.dt".to_owned(),
            gooseflow_flock::TableCatalogState {
                current_snapshot_id: Some(10),
                upstream_watermarks: BTreeMap::from([("lake.public.stage_orders".to_owned(), 1)]),
                query_hash: Some(dt_models[0].query_hash()),
                ..Default::default()
            },
        ),
    ]);
    let mh_plan =
        gooseflow_flock::build_cascade_plan(&["lake.public.stage_orders"], &dt_models, &mh_catalog)
            .unwrap();
    assert_ne!(
        mh_plan.waves[0].mode.mode,
        CascadeMode::NoOp,
        "multi-hop properties-anchored logical replace + compaction must NEVER plan NoOp"
    );

    // `[P0-2]`: External logical `replace` modifying live rows (without `gooseflow.refresh_mode`)
    // MUST classify as `FullReplacement` in `loader.rs` (preventing both downstream `NoOp` skip
    // AND false target lineage recovery across row-mutating `replace`)!
    let ext_row_mut_meta = json!({
        "format-version": 3,
        "current-snapshot-id": 5,
        "snapshots": [
            {"snapshot-id": 4, "timestamp-ms": 1000, "summary": {
                "operation": "append",
                "total-records": "2",
                "total-position-deletes": "0",
                "total-equality-deletes": "0",
                "gooseflow.query_hash": "deadbeef",
                "gooseflow.upstream_watermarks": "src=1"
            }},
            {"snapshot-id": 5, "parent-snapshot-id": 4, "timestamp-ms": 2000, "summary": {
                "operation": "replace",
                "total-records": "3",
                "total-position-deletes": "0",
                "total-equality-deletes": "0"
            }}
        ]
    });
    let ext_st = catalog_state_from_iceberg_metadata(&ext_row_mut_meta);
    assert_eq!(ext_st.last_transition, UpstreamTransition::FullReplacement);
    assert!(
        ext_st.query_hash.is_none() && ext_st.upstream_watermarks.is_empty(),
        "row-mutating external replace must NOT inherit prior GooseFlow lineage"
    );

    // `[P0-3]`: Omitted prior delete counts when `total-delete-files > 0` MUST fail closed in
    // `loader.rs` / `verify_replace_summary` (never defaulting prior deletes to 0).
    let omitted_prev_del_meta = json!({
        "format-version": 3,
        "current-snapshot-id": 2,
        "snapshots": [
            {"snapshot-id": 1, "timestamp-ms": 1000, "summary": {
                "operation": "delete",
                "total-records": "10",
                "total-delete-files": "1"
            }},
            {"snapshot-id": 2, "parent-snapshot-id": 1, "timestamp-ms": 2000, "summary": {
                "operation": "replace",
                "total-records": "10",
                "total-position-deletes": "0",
                "total-equality-deletes": "0",
                "total-delete-files": "0"
            }}
        ]
    });
    assert_eq!(
        catalog_state_from_iceberg_metadata(&omitted_prev_del_meta).last_transition,
        UpstreamTransition::FullReplacement
    );

    // 2. `diff_affected_partitions` must NEVER return `Empty` on logical `replace` (even when
    //    `total-records` happens to be unchanged!) or external `replace` with changed live rows.
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let (ident, loc, _) = create_partitioned_table(&wh, &ns, "stage_orders", "identity");
    append_partition_rows(wh.catalog(), &ident, 1, Some("us"), &[(1, 10)], "s1-us");
    append_partition_rows(wh.catalog(), &ident, 2, Some("eu"), &[(2, 20)], "s2-eu");

    let commit_replace = |snap_id: i64,
                          region: Option<&str>,
                          rows: &[(i64, i64)],
                          refresh_mode: Option<&str>,
                          prop_mode: Option<&str>,
                          total_records_override: Option<u64>| {
        let loaded = wh.catalog().load_table(&ident).unwrap();
        let io = wh.catalog().store();
        let head = loaded.metadata.current().unwrap();
        let seq = loaded.metadata.json()["last-sequence-number"]
            .as_u64()
            .unwrap()
            + 1;
        let data_path = format!("{loc}/data/rep-{snap_id}.parquet");
        let file_bytes = format!("rows:{rows:?}").into_bytes();
        io.put(&data_path, &file_bytes).unwrap();
        let entry = Entry {
            content: 0,
            path: data_path,
            spec_id: 0,
            partition: BTreeMap::from([(
                "region".to_owned(),
                region.map_or(Literal::Null, |r| Literal::String(r.to_owned())),
            )]),
            size: file_bytes.len() as u64,
            count: rows.len() as u64,
            snapshot: snap_id,
            sequence: seq,
            file_sequence: seq,
            ..Entry::default()
        };
        let mut summary = Summary::from([
            ("operation".to_owned(), "replace".to_owned()),
            (
                "total-records".to_owned(),
                total_records_override
                    .unwrap_or(rows.len() as u64)
                    .to_string(),
            ),
            ("total-position-deletes".to_owned(), "0".to_owned()),
            ("total-equality-deletes".to_owned(), "0".to_owned()),
        ]);
        if let Some(m) = refresh_mode {
            summary.insert("gooseflow.refresh_mode".to_owned(), m.to_owned());
        }
        let mut snap = Snapshot {
            snapshot_id: snap_id,
            parent_snapshot_id: Some(head.snapshot_id),
            sequence_number: seq,
            timestamp_ms: 10_000 + snap_id * 1_000,
            manifest_list: format!("{loc}/metadata/rep-{snap_id}.avro"),
            summary,
            schema_id: Some(0),
            first_row_id: None,
            added_rows: None,
        };
        let (mf, mfb) = manifest::encode_manifest(
            &loaded.metadata,
            &snap,
            format!("{loc}/metadata/rep-m-{snap_id}.avro"),
            &[entry],
            &[],
            [snap_id as u8; 16],
        )
        .unwrap();
        io.put(&mf.manifest_path, &mfb).unwrap();
        let mut list = vec![mf];
        manifest::allocate_list(&loaded.metadata, &mut snap, &mut list).unwrap();
        io.put(
            &snap.manifest_list,
            &manifest::encode_list(&snap, &list, [0x77; 16]).unwrap(),
        )
        .unwrap();
        let mut next = loaded.metadata.with_snapshot(&snap).unwrap();
        if let Some(pm) = prop_mode {
            let mut j = next.json().clone();
            j["properties"]["gooseflow.lineage_snapshot_id"] = json!(snap_id.to_string());
            j["properties"]["gooseflow.refresh_mode"] = json!(pm);
            next = TableMetadata::validate(j).unwrap();
        }
        wh.catalog()
            .commit_table_from_loaded(
                &ident,
                &loaded,
                &next,
                &CommitOptions::new().with_write_origin(WriteOrigin::Override),
            )
            .unwrap();
    };

    // Case A: upstream Flow Table logical CTAS replace with `summary["gooseflow.refresh_mode"] =
    // "full"`, even with identical live row count (2 -> 2): MUST NOT return `Empty`!
    commit_replace(
        3,
        Some("us"),
        &[(1, 999), (3, 50)],
        Some("full"),
        None,
        Some(2),
    );
    let rep_a = wh
        .diff_affected_partitions(
            "lake.public.stage_orders",
            Some(2),
            3,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert!(!rep_a.is_pure_replace);
    assert_eq!(
        rep_a.scope,
        PartitionScope::Affected {
            source_column: "region".to_owned(),
            partition_field: "region".to_owned(),
            values: vec![
                PartitionKeyValue::try_string("eu").unwrap(),
                PartitionKeyValue::try_string("us").unwrap(),
            ],
        }
    );

    // Case B: upstream logical replace marked only in table properties anchored at
    // lineage_snapshot_id!
    commit_replace(
        4,
        Some("us"),
        &[(1, 888), (3, 60)],
        None,
        Some("affected_partitions"),
        Some(2),
    );
    let rep_b = wh
        .diff_affected_partitions(
            "lake.public.stage_orders",
            Some(3),
            4,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert!(!rep_b.is_pure_replace);
    assert_eq!(
        rep_b.scope,
        PartitionScope::Affected {
            source_column: "region".to_owned(),
            partition_field: "region".to_owned(),
            values: vec![PartitionKeyValue::try_string("us").unwrap()],
        }
    );

    // Case C: external logical replace WITHOUT gooseflow.refresh_mode that changes live rows (2 ->
    // 3)!
    commit_replace(
        5,
        Some("ap"),
        &[(1, 1), (2, 2), (3, 3)],
        None,
        None,
        Some(3),
    );
    let rep_c = wh
        .diff_affected_partitions(
            "lake.public.stage_orders",
            Some(4),
            5,
            DEFAULT_MAX_AFFECTED_PARTITIONS,
        )
        .unwrap();
    assert!(!rep_c.is_pure_replace);
    assert_eq!(
        rep_c.scope,
        PartitionScope::Affected {
            source_column: "region".to_owned(),
            partition_field: "region".to_owned(),
            values: vec![
                PartitionKeyValue::try_string("ap").unwrap(),
                PartitionKeyValue::try_string("us").unwrap(),
            ],
        }
    );

    // 3. `[P1-B]` unlisted aggregate with ORDER BY / FILTER / DISTINCT must NOT be SelectFilter.
    for agg_sql in [
        "SELECT fsum(amt ORDER BY id) FROM lake.public.orders",
        "SELECT arbitrary(amt) FILTER (WHERE amt > 0) FROM lake.public.orders",
        "SELECT my_custom_agg(DISTINCT amt) FROM lake.public.orders",
        "SELECT my_custom_agg(amt ORDER BY id) FROM lake.public.orders",
        "SELECT my_custom_agg(amt) FILTER (WHERE amt > 0) FROM lake.public.orders",
        "SELECT argmin(id, amt) FROM lake.public.orders",
        "SELECT approx_top_k(region, 3) FROM lake.public.orders",
    ] {
        let q = parse_select_query(agg_sql).unwrap();
        let cap = classify_query_ast(&q);
        assert!(
            !cap.incremental_supported && cap.kind == QueryKind::FullOnly,
            "expected FullOnly for aggregate SQL `{agg_sql}`, got {cap:?}"
        );
    }

    // 4. `[P1-B]` & `[P1-1]`: `OVER (...)` fallback, frame clauses, named `WINDOW w AS (...)`, and
    //    `QUALIFY` must preserve nested subqueries for source extraction, AT (VERSION => ...)
    //    pinning, and fail-closed alignment/IVM classification.
    for win_sql in [
        "SELECT region, SUM(amt) OVER (w ORDER BY (SELECT MAX(x) FROM lake.public.aux)) AS s FROM lake.public.orders",
        "SELECT region, SUM(amt) OVER (PARTITION BY region ROWS BETWEEN (SELECT MIN(n) FROM lake.public.aux) PRECEDING AND CURRENT ROW) AS s FROM lake.public.orders",
        "SELECT region, SUM(amt) OVER w AS s FROM lake.public.orders WINDOW w AS (PARTITION BY region ORDER BY (SELECT MAX(x) FROM lake.public.aux))",
        "SELECT region, ROW_NUMBER() OVER (PARTITION BY region ORDER BY id) AS rn FROM lake.public.orders QUALIFY rn <= (SELECT MAX(x) FROM lake.public.aux)",
    ] {
        let q = parse_select_query(win_sql).unwrap();
        let srcs: Vec<String> = extract_sources_from_query(&q)
            .into_iter()
            .map(|s| s.table)
            .collect();
        assert!(
            srcs.contains(&"lake.public.aux".to_owned()),
            "missing nested window subquery source for `{win_sql}`: {srcs:?}"
        );
        assert!(
            analyze_partition_alignment(&q, "lake.public.orders", "region").is_none(),
            "nested subquery inside OVER must fail closed in analyze_partition_alignment: {win_sql}"
        );
        let rewritten = rewrite_query_spans(
            win_sql,
            &q,
            &BTreeMap::from([(
                "lake.public.aux".to_owned(),
                TableRewrite {
                    replacement: "lake.public.aux AT (VERSION => 99)".to_owned(),
                    preserve_alias: false,
                    keep_explicit_time_travel: false,
                },
            )]),
            None,
        );
        assert!(
            rewritten.contains("lake.public.aux AT (VERSION => 99)"),
            "failed to pin nested window subquery in `{win_sql}`: {rewritten}"
        );
    }
}

/// Seeded 200-step randomized state-machine differential property test asserting exact multiset
/// parity `AffectedPartitions ≡ FullRefresh` across random multi-partition appends (including
/// apostrophe keys), Puffin DV partial & whole-partition 0-row deletes, `NULL` partition
/// mutations & untouched `NULL` preservation, verified physical compactions, upstream logical
/// `CREATE OR REPLACE` refreshes, and trailing-comment SQL.
#[test]
fn seeded_200_step_state_machine_affected_partitions_equals_full_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let (ident, loc, _) = create_partitioned_table(&wh, &ns, "orders", "identity");

    // Seed initial snapshot 1 with one 'us' row and one NULL-partition row so untouched NULL
    // preservation is exercised throughout all 200 steps!
    #[derive(Clone)]
    struct SimFile {
        entry: Entry,
        region: Option<String>,
        rows: Vec<(i64, i64)>,
        deleted: BTreeSet<u64>,
    }

    let mut files: Vec<SimFile> = Vec::new();
    let e1 = append_partition_rows(
        wh.catalog(),
        &ident,
        1,
        Some("us"),
        &[(1, 10), (2, 20)],
        "init-us",
    );
    files.push(SimFile {
        entry: e1,
        region: Some("us".into()),
        rows: vec![(1, 10), (2, 20)],
        deleted: BTreeSet::new(),
    });
    let e2 = append_partition_rows(wh.catalog(), &ident, 2, None, &[(3, 30)], "init-null");
    files.push(SimFile {
        entry: e2,
        region: None,
        rows: vec![(3, 30)],
        deleted: BTreeSet::new(),
    });

    // Exact multiset oracle for `SELECT region, MIN(amt), MAX(amt), COUNT(DISTINCT id) FROM orders
    // GROUP BY region HAVING MAX(amt) >= 20; -- trailing comment`
    let compute_full = |live_files: &[SimFile]| -> BTreeMap<Option<String>, (i64, i64, usize)> {
        let mut by_reg: BTreeMap<Option<String>, Vec<(i64, i64)>> = BTreeMap::new();
        for f in live_files {
            for (idx, &(id, amt)) in f.rows.iter().enumerate() {
                if !f.deleted.contains(&(idx as u64)) {
                    by_reg.entry(f.region.clone()).or_default().push((id, amt));
                }
            }
        }
        let mut out = BTreeMap::new();
        for (reg, rows) in by_reg {
            let min_amt = rows.iter().map(|&(_, a)| a).min().unwrap();
            let max_amt = rows.iter().map(|&(_, a)| a).max().unwrap();
            let uniq: BTreeSet<i64> = rows.iter().map(|&(id, _)| id).collect();
            if max_amt >= 20 {
                out.insert(reg, (min_amt, max_amt, uniq.len()));
            }
        }
        out
    };

    let model_sql = "SELECT region, MIN(amt) AS min_amt, MAX(amt) AS max_amt, COUNT(DISTINCT id) AS uniq_ids FROM lake.public.orders GROUP BY region HAVING MAX(amt) >= 20; -- trailing comment\n";
    let parsed_model = parse_select_query(model_sql).unwrap();
    let alignment =
        analyze_partition_alignment(&parsed_model, "lake.public.orders", "region").unwrap();

    let mut target_state = compute_full(&files);
    let mut last_snap_id = 2i64;
    let mut next_snap_id = 3i64;
    let mut next_row_id = 4i64;
    let mut rng: u64 = 0xD1FF_2005_F31B_CAFE;
    let mut next_rand = || {
        rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        rng >> 33
    };
    let partitions = [
        Some("us"),
        Some("eu"),
        Some("ap"),
        Some("o'reilly"),
        Some("latam"),
        None,
    ];

    let mut affected_steps = 0usize;
    let mut empty_compaction_steps = 0usize;
    let mut full_fallback_steps = 0usize;

    for step in 0..200usize {
        let action = (next_rand() % 10) as usize;
        match action {
            // 0..=4: Append 1..=3 rows to a random partition (including NULL & apostrophe keys)
            0..=4 => {
                let p = partitions[(next_rand() as usize) % partitions.len()];
                let n = ((next_rand() % 3) + 1) as usize;
                let mut rows = Vec::with_capacity(n);
                for _ in 0..n {
                    let id = next_row_id;
                    next_row_id += 1;
                    let amt = ((next_rand() % 5) * 10) as i64; // 0,10,20,30,40
                    rows.push((id, amt));
                }
                let sid = next_snap_id;
                next_snap_id += 1;
                let entry =
                    append_partition_rows(wh.catalog(), &ident, sid, p, &rows, &format!("s{step}"));
                files.push(SimFile {
                    entry,
                    region: p.map(str::to_owned),
                    rows,
                    deleted: BTreeSet::new(),
                });
            }
            // 5..=6: Attach Puffin DV deleting either 1 row (partial) or ALL live rows (0-row
            // partition drain) in a random live file!
            5 | 6 => {
                let candidates: Vec<usize> = files
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| f.deleted.is_empty() && !f.rows.is_empty())
                    .map(|(i, _)| i)
                    .collect();
                if candidates.is_empty() {
                    continue;
                }
                let idx = candidates[(next_rand() as usize) % candidates.len()];
                let live_positions: Vec<u64> = (0..files[idx].rows.len() as u64)
                    .filter(|pos| !files[idx].deleted.contains(pos))
                    .collect();
                let to_del: Vec<u64> = if action == 5 {
                    vec![live_positions[(next_rand() as usize) % live_positions.len()]]
                } else {
                    live_positions
                };
                for &pos in &to_del {
                    files[idx].deleted.insert(pos);
                }
                let all_deleted: Vec<u64> = files[idx].deleted.iter().copied().collect();
                let sid = next_snap_id;
                next_snap_id += 1;
                attach_partition_dv(
                    wh.catalog(),
                    &ident,
                    sid,
                    &files[idx].entry,
                    &all_deleted,
                    &format!("dv{step}"),
                );
            }
            // 7: Physical compaction (`operation = "replace"`, live-row conservation verified ->
            // Empty)
            7 => {
                let loaded = wh.catalog().load_table(&ident).unwrap();
                let io = wh.catalog().store();
                let head = loaded.metadata.current().unwrap();
                let seq = loaded.metadata.json()["last-sequence-number"]
                    .as_u64()
                    .unwrap()
                    + 1;
                let live_rows: u64 = files
                    .iter()
                    .map(|f| (f.rows.len() - f.deleted.len()) as u64)
                    .sum();
                let sid = next_snap_id;
                next_snap_id += 1;
                let mut new_files = Vec::new();
                let mut new_entries = Vec::new();
                for (fi, f) in files.iter().enumerate() {
                    let kept: Vec<(i64, i64)> = f
                        .rows
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| !f.deleted.contains(&(*i as u64)))
                        .map(|(_, &r)| r)
                        .collect();
                    if kept.is_empty() {
                        continue;
                    }
                    let path = format!("{loc}/data/cmp-{step}-{fi}.parquet");
                    let bytes = format!("cmp:{kept:?}").into_bytes();
                    io.put(&path, &bytes).unwrap();
                    let entry = Entry {
                        content: 0,
                        path,
                        spec_id: 0,
                        partition: BTreeMap::from([(
                            "region".to_owned(),
                            f.region
                                .as_deref()
                                .map_or(Literal::Null, |r| Literal::String(r.to_owned())),
                        )]),
                        size: bytes.len() as u64,
                        count: kept.len() as u64,
                        snapshot: sid,
                        sequence: seq,
                        file_sequence: seq,
                        ..Entry::default()
                    };
                    new_entries.push(entry.clone());
                    new_files.push(SimFile {
                        entry,
                        region: f.region.clone(),
                        rows: kept,
                        deleted: BTreeSet::new(),
                    });
                }
                if new_entries.is_empty() {
                    continue;
                }
                let mut snap = Snapshot {
                    snapshot_id: sid,
                    parent_snapshot_id: Some(head.snapshot_id),
                    sequence_number: seq,
                    timestamp_ms: 10_000 + sid * 1_000,
                    manifest_list: format!("{loc}/metadata/cmp-{step}.avro"),
                    summary: Summary::from([
                        ("operation".to_owned(), "replace".to_owned()),
                        ("total-records".to_owned(), live_rows.to_string()),
                        ("total-position-deletes".to_owned(), "0".to_owned()),
                        ("total-equality-deletes".to_owned(), "0".to_owned()),
                        ("total-delete-files".to_owned(), "0".to_owned()),
                    ]),
                    schema_id: Some(0),
                    first_row_id: None,
                    added_rows: None,
                };
                let (mf, mfb) = manifest::encode_manifest(
                    &loaded.metadata,
                    &snap,
                    format!("{loc}/metadata/cmp-m-{step}.avro"),
                    &new_entries,
                    &[],
                    [0xC1; 16],
                )
                .unwrap();
                io.put(&mf.manifest_path, &mfb).unwrap();
                let mut list = vec![mf];
                manifest::allocate_list(&loaded.metadata, &mut snap, &mut list).unwrap();
                io.put(
                    &snap.manifest_list,
                    &manifest::encode_list(&snap, &list, [0xC2; 16]).unwrap(),
                )
                .unwrap();
                let next = loaded.metadata.with_snapshot(&snap).unwrap();
                wh.catalog()
                    .commit_table_from_loaded(
                        &ident,
                        &loaded,
                        &next,
                        &CommitOptions::new().with_write_origin(WriteOrigin::Override),
                    )
                    .unwrap();
                files = new_files;
            }
            // 8..=9: Upstream logical `CREATE OR REPLACE` (`operation = "replace"`) mutating rows
            // across ALL 3 logical-replace variants: summary `refresh_mode`, properties-anchored
            // `refresh_mode` (even with unchanged live-row count!), and external row-count change
            // WITHOUT `refresh_mode`, over BOTH non-null and `NULL` partitions!
            _ => {
                let p = partitions[(next_rand() as usize) % partitions.len()];
                let loaded = wh.catalog().load_table(&ident).unwrap();
                let io = wh.catalog().store();
                let head = loaded.metadata.current().unwrap();
                let seq = loaded.metadata.json()["last-sequence-number"]
                    .as_u64()
                    .unwrap()
                    + 1;
                let sid = next_snap_id;
                next_snap_id += 1;
                let new_row = (next_row_id, ((next_rand() % 5) * 10 + 20) as i64);
                next_row_id += 1;
                let variant = (next_rand() % 3) as usize;
                // Rewrite all live files AND mutate the selected partition!
                // Variant 2 (external row-modifying replace without `gooseflow.refresh_mode`)
                // always appends `new_row` so live-row count strictly changes.
                let mut new_files = Vec::new();
                let mut new_entries = Vec::new();
                let mut total_live = 0u64;
                let mut mutated = false;
                for (fi, f) in files.iter().enumerate() {
                    let mut kept: Vec<(i64, i64)> = f
                        .rows
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| !f.deleted.contains(&(*i as u64)))
                        .map(|(_, &r)| r)
                        .collect();
                    if f.region.as_deref() == p && !mutated {
                        if variant == 2 || kept.is_empty() {
                            kept.push(new_row);
                        } else {
                            kept[0] = new_row;
                        }
                        mutated = true;
                    }
                    if kept.is_empty() {
                        continue;
                    }
                    total_live += kept.len() as u64;
                    let path = format!("{loc}/data/lrep-{step}-{fi}.parquet");
                    let bytes = format!("lrep:{kept:?}").into_bytes();
                    io.put(&path, &bytes).unwrap();
                    let entry = Entry {
                        content: 0,
                        path,
                        spec_id: 0,
                        partition: BTreeMap::from([(
                            "region".to_owned(),
                            f.region
                                .as_deref()
                                .map_or(Literal::Null, |r| Literal::String(r.to_owned())),
                        )]),
                        size: bytes.len() as u64,
                        count: kept.len() as u64,
                        snapshot: sid,
                        sequence: seq,
                        file_sequence: seq,
                        ..Entry::default()
                    };
                    new_entries.push(entry.clone());
                    new_files.push(SimFile {
                        entry,
                        region: f.region.clone(),
                        rows: kept,
                        deleted: BTreeSet::new(),
                    });
                }
                if !mutated {
                    let path = format!("{loc}/data/lrep-{step}-new.parquet");
                    let bytes = format!("lrep:{new_row:?}").into_bytes();
                    io.put(&path, &bytes).unwrap();
                    total_live += 1;
                    let entry = Entry {
                        content: 0,
                        path,
                        spec_id: 0,
                        partition: BTreeMap::from([(
                            "region".to_owned(),
                            p.map_or(Literal::Null, |r| Literal::String(r.to_owned())),
                        )]),
                        size: bytes.len() as u64,
                        count: 1,
                        snapshot: sid,
                        sequence: seq,
                        file_sequence: seq,
                        ..Entry::default()
                    };
                    new_entries.push(entry.clone());
                    new_files.push(SimFile {
                        entry,
                        region: p.map(str::to_owned),
                        rows: vec![new_row],
                        deleted: BTreeSet::new(),
                    });
                }
                let mode = if action == 8 {
                    "full"
                } else {
                    "partition_recompute"
                };
                let mut summary = Summary::from([
                    ("operation".to_owned(), "replace".to_owned()),
                    ("total-records".to_owned(), total_live.to_string()),
                    ("total-position-deletes".to_owned(), "0".to_owned()),
                    ("total-equality-deletes".to_owned(), "0".to_owned()),
                    ("total-delete-files".to_owned(), "0".to_owned()),
                ]);
                if variant == 0 {
                    summary.insert("gooseflow.refresh_mode".to_owned(), mode.to_owned());
                }
                let mut snap = Snapshot {
                    snapshot_id: sid,
                    parent_snapshot_id: Some(head.snapshot_id),
                    sequence_number: seq,
                    timestamp_ms: 10_000 + sid * 1_000,
                    manifest_list: format!("{loc}/metadata/lrep-{step}.avro"),
                    summary,
                    schema_id: Some(0),
                    first_row_id: None,
                    added_rows: None,
                };
                let (mf, mfb) = manifest::encode_manifest(
                    &loaded.metadata,
                    &snap,
                    format!("{loc}/metadata/lrep-m-{step}.avro"),
                    &new_entries,
                    &[],
                    [0xD1; 16],
                )
                .unwrap();
                io.put(&mf.manifest_path, &mfb).unwrap();
                let mut list = vec![mf];
                manifest::allocate_list(&loaded.metadata, &mut snap, &mut list).unwrap();
                io.put(
                    &snap.manifest_list,
                    &manifest::encode_list(&snap, &list, [0xD2; 16]).unwrap(),
                )
                .unwrap();
                let mut next = loaded.metadata.with_snapshot(&snap).unwrap();
                if variant == 1 {
                    let mut j = next.json().clone();
                    j["properties"]["gooseflow.lineage_snapshot_id"] = json!(sid.to_string());
                    j["properties"]["gooseflow.refresh_mode"] = json!(mode);
                    next = TableMetadata::validate(j).unwrap();
                }
                wh.catalog()
                    .commit_table_from_loaded(
                        &ident,
                        &loaded,
                        &next,
                        &CommitOptions::new().with_write_origin(WriteOrigin::Override),
                    )
                    .unwrap();
                files = new_files;
            }
        }

        // Batch ~25% of steps into multi-hop `(from_id -> mid -> to_id]` windows (except on the
        // final step, which always drains) so multi-hop logical-replace + compaction sequences
        // are thoroughly exercised across BOTH `loader -> build_cascade_plan` AND
        // `diff_affected_partitions`!
        if step < 199 && (next_rand() % 4) == 0 {
            continue;
        }

        let loaded_meta = wh.catalog().load_table(&ident).unwrap().metadata;
        let cur_snap_id = loaded_meta.current().unwrap().snapshot_id;
        let oracle = compute_full(&files);

        // Verify `loader::catalog_state_from_iceberg_metadata -> build_cascade_plan` NEVER plans
        // `NoOp` when logical data actually changed!
        let src_cat_state = catalog_state_from_iceberg_metadata(loaded_meta.json());
        let dt_models = parse_models_sql(&format!(
            "CREATE FLOW TABLE lake.public.region_stats FRESHNESS = '1s' AS {model_sql}"
        ))
        .unwrap();
        let cat_map = BTreeMap::from([
            ("lake.public.orders".to_owned(), src_cat_state),
            (
                "lake.public.region_stats".to_owned(),
                gooseflow_flock::TableCatalogState {
                    current_snapshot_id: Some(last_snap_id),
                    upstream_watermarks: BTreeMap::from([(
                        "lake.public.orders".to_owned(),
                        last_snap_id,
                    )]),
                    query_hash: Some(dt_models[0].query_hash()),
                    ..Default::default()
                },
            ),
        ]);
        let cascade_plan =
            gooseflow_flock::build_cascade_plan(&["lake.public.orders"], &dt_models, &cat_map)
                .unwrap();
        if cascade_plan.waves[0].mode.mode == CascadeMode::NoOp {
            assert_eq!(
                target_state, oracle,
                "step {step} (window {last_snap_id}..={cur_snap_id}): build_cascade_plan planned NoOp despite logical divergence!"
            );
        }

        let rep = wh
            .diff_affected_partitions(
                "lake.public.orders",
                Some(last_snap_id),
                cur_snap_id,
                DEFAULT_MAX_AFFECTED_PARTITIONS,
            )
            .unwrap();

        match &rep.scope {
            PartitionScope::Empty => {
                empty_compaction_steps += 1;
                // NoOp: target_state stays unchanged; MUST equal oracle!
            }
            PartitionScope::Affected { values, .. } => {
                affected_steps += 1;
                // Also assert SQL builder succeeds cleanly with trailing `; -- comment`!
                let sql = build_partition_scoped_recompute_sql(
                    "lake.public.region_stats",
                    last_snap_id,
                    &[
                        "region".to_owned(),
                        "min_amt".to_owned(),
                        "max_amt".to_owned(),
                        "uniq_ids".to_owned(),
                    ],
                    "lake.public.orders",
                    cur_snap_id,
                    model_sql,
                    &alignment,
                    values,
                )
                .unwrap();
                assert!(!sql.contains(';'), "step {step}: {sql}");
                assert!(!sql.contains("-- trailing comment"), "step {step}: {sql}");

                // Execute exact semantics of:
                //   SELECT ... FROM target WHERE (region IS NULL OR region NOT IN (affected))
                //   UNION ALL
                //   SELECT ... FROM (model over source WHERE region IN (affected))
                let affected_set: BTreeSet<String> = values
                    .iter()
                    .map(|v| {
                        let lit = v.to_sql_literal();
                        lit[1..lit.len() - 1].replace("''", "'")
                    })
                    .collect();
                target_state.retain(|k, _| match k {
                    None => true,
                    Some(s) => !affected_set.contains(s),
                });
                let scoped_files: Vec<SimFile> = files
                    .iter()
                    .filter(|f| f.region.as_ref().is_some_and(|r| affected_set.contains(r)))
                    .cloned()
                    .collect();
                for (k, v) in compute_full(&scoped_files) {
                    target_state.insert(k, v);
                }
            }
            PartitionScope::FullTable { .. } => {
                full_fallback_steps += 1;
                target_state = oracle.clone();
            }
        }

        assert_eq!(
            target_state, oracle,
            "step {step} (action={action}, scope={:?}): AffectedPartitions != FullRefresh!",
            rep.scope
        );
        last_snap_id = cur_snap_id;
    }

    assert!(
        affected_steps >= 40,
        "expected >= 40 affected steps, got {affected_steps}"
    );
    assert!(
        empty_compaction_steps >= 5,
        "expected >= 5 compaction empty steps, got {empty_compaction_steps}"
    );
    assert!(
        full_fallback_steps >= 10,
        "expected >= 10 full fallback steps, got {full_fallback_steps}"
    );
}
