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
use std::sync::Arc;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;

use anyhow::Result as AnyResult;
use goose_iceberg_arrow::ParquetCompression;
use goose_iceberg_arrow::arrow_schema;
use goose_iceberg_arrow::lineage_fields;
use goose_iceberg_arrow::position_deletes;
use goose_iceberg_arrow::scan;
use goose_iceberg_arrow::write_data_file;
use goose_iceberg_arrow::write_puffin_dv_for_file;
use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::ConditionalWrite;
use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::S3CasCatalog;
use goose_iceberg_catalog::VersionedObject;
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
use goose_iceberg_spec::puffin::Vectors;
use gooseflow_flock::AutoOptimizePolicy;
use gooseflow_flock::HEALTH_UNCLUSTERED_BYTES_PROP;
use gooseflow_flock::InPlaceCompactOutcome;
use gooseflow_flock::S3CasWarehouse;
use serde_json::json;

fn make_int64_batch(fields: &[Field], values: &[i64]) -> arrow_array::RecordBatch {
    let schema = arrow_schema(fields).unwrap();
    arrow_array::RecordBatch::try_new(
        schema,
        vec![Arc::new(arrow_array::Int64Array::from(values.to_vec()))],
    )
    .unwrap()
}

fn append_values(
    cat: &S3CasCatalog,
    ident: &TableIdent,
    opts: &CommitOptions,
    snap_id: i64,
    values: &[i64],
    tag: &str,
) -> (Entry, i64) {
    let loaded = cat.load_table(ident).unwrap();
    let io = cat.store();
    let loc = loaded.metadata.json()["location"].as_str().unwrap();
    let seq = loaded.metadata.json()["last-sequence-number"]
        .as_u64()
        .unwrap()
        + 1;
    let written = write_data_file(
        loaded.metadata.fields(),
        &[make_int64_batch(loaded.metadata.fields(), values)],
        ParquetCompression::Zstd,
    )
    .unwrap();
    let data_path = format!("{loc}/data/{tag}-{snap_id}.parquet");
    io.put(&data_path, &written.bytes).unwrap();
    let new_entry = Entry {
        content: 0,
        path: data_path,
        size: written.file_size_in_bytes,
        count: written.record_count,
        snapshot: snap_id,
        sequence: seq,
        file_sequence: seq,
        ..Entry::default()
    };

    let mut prior_manifests = Vec::new();
    let mut total_rec = new_entry.count;
    let mut total_pos = 0u64;
    if let Some(head) = loaded.metadata.current() {
        prior_manifests =
            manifest::decode_list(head, &io.get(&head.manifest_list).unwrap()).unwrap();
        for e in entries(io.as_ref(), &loaded.metadata, head).unwrap() {
            if e.content == 0 {
                total_rec += e.count;
            } else {
                total_pos += e.count;
            }
        }
    }
    let summary = Summary::from([
        ("operation".to_owned(), "append".to_owned()),
        ("total-records".to_owned(), total_rec.to_string()),
        ("total-position-deletes".to_owned(), total_pos.to_string()),
        ("total-equality-deletes".to_owned(), "0".to_owned()),
        (
            HEALTH_UNCLUSTERED_BYTES_PROP.to_owned(),
            "123456".to_owned(),
        ),
    ]);
    let base = format!("{loc}/metadata/append-{snap_id}-{seq}");
    let mut snap = Snapshot {
        snapshot_id: snap_id,
        parent_snapshot_id: loaded.metadata.current().map(|s| s.snapshot_id),
        sequence_number: seq,
        timestamp_ms: 10_000 + snap_id * 1_000,
        manifest_list: format!("{base}.avro"),
        summary,
        schema_id: Some(loaded.metadata.schema_id()),
        first_row_id: None,
        added_rows: None,
    };
    let (mf_d, bytes_d) = manifest::encode_manifest(
        &loaded.metadata,
        &snap,
        format!("{base}-d.avro"),
        std::slice::from_ref(&new_entry),
        &[],
        [1; 16],
    )
    .unwrap();
    io.put(&mf_d.manifest_path, &bytes_d).unwrap();
    let mut alloc = vec![mf_d];
    manifest::allocate_list(&loaded.metadata, &mut snap, &mut alloc).unwrap();
    prior_manifests.extend(alloc);
    io.put(
        &snap.manifest_list,
        &manifest::encode_list(&snap, &prior_manifests, [3; 16]).unwrap(),
    )
    .unwrap();
    let next = loaded.metadata.with_snapshot(&snap).unwrap();
    cat.commit_table_from_loaded(ident, &loaded, &next, opts)
        .unwrap();
    (new_entry, snap_id)
}

fn attach_puffin_dv(
    cat: &S3CasCatalog,
    ident: &TableIdent,
    opts: &CommitOptions,
    snap_id: i64,
    target_path: &str,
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
    let bitmap: Roaring64Bitmap = positions.iter().copied().collect();
    let written = write_puffin_dv_for_file(target_path, &bitmap, snap_id, seq as i64).unwrap();
    let dv_path = format!("{loc}/data/{tag}-{snap_id}.puffin");
    io.put(&dv_path, &written.bytes).unwrap();
    let mut del_entry = written.entry;
    del_entry.path = dv_path;
    del_entry.snapshot = snap_id;
    del_entry.sequence = seq;
    del_entry.file_sequence = seq;

    let head = loaded.metadata.current().unwrap();
    let mut live_data = Vec::new();
    let mut live_del = Vec::new();
    for e in entries(io.as_ref(), &loaded.metadata, head).unwrap() {
        if e.content == 0 {
            live_data.push(e);
        } else {
            live_del.push(e);
        }
    }
    live_del.push(del_entry);
    let total_rec: u64 = live_data.iter().map(|e| e.count).sum();
    let total_pos: u64 = live_del.iter().map(|e| e.count).sum();
    let summary = Summary::from([
        ("operation".to_owned(), "delete".to_owned()),
        ("total-records".to_owned(), total_rec.to_string()),
        ("total-position-deletes".to_owned(), total_pos.to_string()),
        ("total-equality-deletes".to_owned(), "0".to_owned()),
        ("total-delete-files".to_owned(), live_del.len().to_string()),
        (
            HEALTH_UNCLUSTERED_BYTES_PROP.to_owned(),
            "123456".to_owned(),
        ),
    ]);
    let base = format!("{loc}/metadata/del-{snap_id}-{seq}");
    let mut snap = Snapshot {
        snapshot_id: snap_id,
        parent_snapshot_id: Some(head.snapshot_id),
        sequence_number: seq,
        timestamp_ms: 10_000 + snap_id * 1_000,
        manifest_list: format!("{base}.avro"),
        summary,
        schema_id: Some(loaded.metadata.schema_id()),
        first_row_id: None,
        added_rows: None,
    };
    let (mut mf_d, bytes_d) = manifest::encode_manifest(
        &loaded.metadata,
        &snap,
        format!("{base}-d.avro"),
        &live_data,
        &[],
        [4; 16],
    )
    .unwrap();
    io.put(&mf_d.manifest_path, &bytes_d).unwrap();
    mf_d.first_row_id = loaded.metadata.next_row_id();
    let (mf_p, bytes_p) = manifest::encode_manifest(
        &loaded.metadata,
        &snap,
        format!("{base}-p.avro"),
        &live_del,
        &[],
        [5; 16],
    )
    .unwrap();
    io.put(&mf_p.manifest_path, &bytes_p).unwrap();
    let mut list = vec![mf_d, mf_p];
    manifest::allocate_list(&loaded.metadata, &mut snap, &mut list).unwrap();
    io.put(
        &snap.manifest_list,
        &manifest::encode_list(&snap, &list, [6; 16]).unwrap(),
    )
    .unwrap();
    let next = loaded.metadata.with_snapshot(&snap).unwrap();
    cat.commit_table_from_loaded(ident, &loaded, &next, opts)
        .unwrap();
}

fn read_rows_with_lineage(cat: &S3CasCatalog, ident: &TableIdent) -> Vec<(i64, i64, i64)> {
    let loaded = cat.load_table(ident).unwrap();
    let io = cat.store();
    let head = loaded.metadata.current().unwrap();
    let live = entries(io.as_ref(), &loaded.metadata, head).unwrap();
    let mut fields = loaded.metadata.fields().to_vec();
    fields.extend(lineage_fields());
    let batches = scan(&loaded.metadata, &live, &fields, |p| Ok(io.get(p)?.into())).unwrap();
    let mut out = Vec::new();
    for b in batches {
        let ids = b
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        let rids = b
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        let seqs = b
            .column(2)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        for i in 0..b.num_rows() {
            out.push((ids.value(i), rids.value(i), seqs.value(i)));
        }
    }
    out.sort_unstable();
    out
}

/// Injects either a disjoint concurrent append (mode=1) or a conflicting DV delete (mode=2) once.
struct RacingCasStore {
    inner: Arc<dyn CasObjectStore>,
    warehouse: String,
    ident: TableIdent,
    conflict_target: String,
    mode: AtomicU8,
}

impl ObjectIO for RacingCasStore {
    fn validate_object_path(&self, path: &str) -> AnyResult<()> {
        self.inner.validate_object_path(path)
    }
    fn get(&self, path: &str) -> AnyResult<Vec<u8>> {
        self.inner.get(path)
    }
    fn put(&self, path: &str, bytes: &[u8]) -> AnyResult<()> {
        self.inner.put(path, bytes)
    }
}

impl CasObjectStore for RacingCasStore {
    fn get_with_etag(&self, path: &str) -> AnyResult<Option<VersionedObject>> {
        self.inner.get_with_etag(path)
    }
    fn put_if_not_exists(&self, path: &str, bytes: &[u8]) -> AnyResult<ConditionalWrite> {
        self.inner.put_if_not_exists(path, bytes)
    }
    fn put_if_match(
        &self,
        path: &str,
        expected_etag: &str,
        bytes: &[u8],
    ) -> AnyResult<ConditionalWrite> {
        let m = self.mode.swap(0, Ordering::AcqRel);
        if m != 0 {
            let raw_cat = S3CasCatalog::new(&self.warehouse, self.inner.clone())?;
            let opts =
                CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG));
            if m == 1 {
                append_values(&raw_cat, &self.ident, &opts, 90, &[900, 901], "concurrent");
            } else if m == 2 {
                attach_puffin_dv(
                    &raw_cat,
                    &self.ident,
                    &opts,
                    91,
                    &self.conflict_target,
                    &[0],
                    "race-dv",
                );
            }
        }
        self.inner.put_if_match(path, expected_etag, bytes)
    }
    fn delete(&self, path: &str) -> AnyResult<()> {
        self.inner.delete(path)
    }
    fn delete_if_match(&self, path: &str, expected_etag: &str) -> AnyResult<ConditionalWrite> {
        self.inner.delete_if_match(path, expected_etag)
    }
    fn list_prefix(&self, prefix: &str) -> AnyResult<Vec<String>> {
        self.inner.list_prefix(prefix)
    }
}

#[test]
fn in_place_maintain_folds_puffin_dv_preserves_v3_lineage_and_rebases_occ() {
    let dir = tempfile::tempdir().unwrap();
    let local_wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    local_wh
        .catalog()
        .create_namespace(&ns, BTreeMap::new())
        .unwrap();
    let ident = TableIdent::new(ns.clone(), "orders").unwrap();
    let loc = local_wh.catalog().default_table_location(&ident).unwrap();

    let mut init_json = TableMetadata::new(
        3,
        "88888888-9999-4aaa-8bbb-cccccccccccc",
        &loc,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap()
    .json()
    .clone();
    init_json["properties"][MANAGED_BY_PROPERTY] = json!(MANAGED_BY_POSTBERG);
    local_wh
        .catalog()
        .create_table(&ident, &TableMetadata::validate(init_json).unwrap())
        .unwrap();

    let pb_opts = CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG));
    let (e1, _) = append_values(local_wh.catalog(), &ident, &pb_opts, 1, &[10, 20, 30], "p1");
    let (e2, _) = append_values(local_wh.catalog(), &ident, &pb_opts, 2, &[40, 50], "p2");
    // Delete row pos 1 (value=20) from p1 via Iceberg v3 Puffin DV.
    attach_puffin_dv(
        local_wh.catalog(),
        &ident,
        &pb_opts,
        3,
        &e1.path,
        &[1],
        "dv1",
    );
    let expected_before = read_rows_with_lineage(local_wh.catalog(), &ident);
    assert_eq!(
        expected_before,
        vec![(10, 0, 1), (30, 2, 1), (40, 3, 2), (50, 4, 2)]
    );

    let racing = Arc::new(RacingCasStore {
        inner: local_wh.catalog().store().clone(),
        warehouse: local_wh.warehouse().to_owned(),
        ident: ident.clone(),
        conflict_target: e2.path.clone(),
        mode: AtomicU8::new(1), // inject disjoint concurrent append [900, 901] on first CAS!
    });
    let race_cat = S3CasCatalog::new(local_wh.warehouse(), racing.clone()).unwrap();
    let wh = S3CasWarehouse::from_catalog(race_cat, ns, Some("lake".to_owned()), BTreeMap::new());
    let policy = AutoOptimizePolicy::default();

    // Default origin fails closed on Postberg table.
    assert!(
        wh.compact_in_place_maintain("lake.public.orders", &policy, 50_000, None, 2)
            .is_err()
    );

    // 1. Disjoint concurrent append triggers zero-rework OCC rebase (rebased_without_rescan =
    //    true).
    let out = wh
        .compact_in_place_maintain(
            "lake.public.orders",
            &policy,
            50_000,
            Some(&WriteOrigin::Override),
            2,
        )
        .unwrap();
    assert!(matches!(
        out,
        InPlaceCompactOutcome::Compacted {
            replaced_data_files: 2,
            folded_delete_files: 1,
            output_data_files: 1,
            live_rows: 4,
            rebased_without_rescan: true,
            retries: 1,
            ..
        }
    ));
    // Verify EVERY surviving row kept its exact v3 (_row_id, _last_updated_sequence_number)
    // AND concurrent append [900, 901] survived intact!
    let after_rebase = read_rows_with_lineage(wh.catalog(), &ident);
    assert_eq!(
        after_rebase,
        vec![
            (10, 0, 1),
            (30, 2, 1),
            (40, 3, 2),
            (50, 4, 2),
            (900, 5, 4),
            (901, 6, 4),
        ]
    );
    // Live delete files dropped to 0 after folding dv1; summary carries forward unclustered bytes
    // and total-equality-deletes; next-row-id advanced only by compacted output_rows (4).
    let loaded_after = wh.catalog().load_table(&ident).unwrap();
    let head_after = loaded_after.metadata.current().unwrap();
    assert_eq!(
        head_after
            .summary
            .get("total-equality-deletes")
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(
        head_after
            .summary
            .get(HEALTH_UNCLUSTERED_BYTES_PROP)
            .map(String::as_str),
        Some("123456")
    );
    assert_eq!(head_after.added_rows, Some(4));
    assert_eq!(loaded_after.metadata.next_row_id(), Some(11));
    let live_after = entries(
        wh.catalog().store().as_ref(),
        &loaded_after.metadata,
        head_after,
    )
    .unwrap();
    assert_eq!(live_after.iter().filter(|e| e.content == 1).count(), 0);
    assert_eq!(live_after.iter().filter(|e| e.content == 0).count(), 2);
    let compacted_output = live_after
        .iter()
        .find(|e| e.content == 0 && e.count == 4)
        .expect("compacted output entry");
    assert_eq!(
        (compacted_output.sequence, compacted_output.file_sequence),
        (2, 5),
        "compacted file must preserve max source data sequence (2) while advancing file_sequence (5)"
    );
    assert_eq!(compacted_output.stats.value_counts.get(&1), Some(&4));

    // 2. Conflicting concurrent DV delete on one of the selected files forces safe full rescan!
    let target_for_race = live_after
        .iter()
        .find(|e| e.content == 0 && e.count == 2)
        .unwrap()
        .path
        .clone();
    let racing2 = Arc::new(RacingCasStore {
        inner: local_wh.catalog().store().clone(),
        warehouse: local_wh.warehouse().to_owned(),
        ident: ident.clone(),
        conflict_target: target_for_race,
        mode: AtomicU8::new(2), // inject DV deleting pos 0 (value=900) from concurrent file!
    });
    let race_cat2 = S3CasCatalog::new(local_wh.warehouse(), racing2).unwrap();
    let wh2 = S3CasWarehouse::from_catalog(
        race_cat2,
        Namespace::single("public").unwrap(),
        Some("lake".to_owned()),
        BTreeMap::new(),
    );
    let out2 = wh2
        .compact_in_place_maintain(
            "lake.public.orders",
            &policy,
            60_000,
            Some(&WriteOrigin::Override),
            2,
        )
        .unwrap();
    assert!(matches!(
        out2,
        InPlaceCompactOutcome::Compacted {
            replaced_data_files: 2,
            folded_delete_files: 1,
            output_data_files: 1,
            live_rows: 5,
            rebased_without_rescan: false,
            retries: 1,
            ..
        }
    ));
    // Value 900 deleted by racing DV MUST NOT resurrect!
    let after_conflict = read_rows_with_lineage(wh2.catalog(), &ident);
    assert_eq!(
        after_conflict,
        vec![(10, 0, 1), (30, 2, 1), (40, 3, 2), (50, 4, 2), (901, 6, 4)]
    );

    // 3. Single compacted file with 0 deletes -> NoOp.
    assert_eq!(
        wh2.compact_in_place_maintain(
            "lake.public.orders",
            &policy,
            70_000,
            Some(&WriteOrigin::Override),
            1,
        )
        .unwrap(),
        InPlaceCompactOutcome::NoOp
    );
}

#[test]
fn in_place_maintain_retains_untouched_multi_spec_manifests_and_handles_all_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns, "events").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();

    // Schema 0 has (id, region) partitioned by identity(region) under spec 0.
    let fields_v0 = vec![
        Field::new(1, "id", "long", true),
        Field::new(2, "region", "string", false),
    ];
    let mut init_json = TableMetadata::new(
        3,
        "11111111-2222-4333-8444-555555555555",
        &loc,
        1_000,
        &fields_v0,
    )
    .unwrap()
    .json()
    .clone();
    init_json["partition-specs"] = json!([{
        "spec-id": 0,
        "fields": [{"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}]
    }]);
    init_json["default-spec-id"] = json!(0);
    init_json["last-partition-id"] = json!(1000);
    wh.catalog()
        .create_table(&ident, &TableMetadata::validate(init_json).unwrap())
        .unwrap();

    let opts = CommitOptions::new().with_write_origin(WriteOrigin::Override);
    let io = wh.catalog().store();

    // Snapshot 1: historical manifest under spec 0 (region="us") with 2 rows.
    let loaded0 = wh.catalog().load_table(&ident).unwrap();
    let batch_v0 = arrow_array::RecordBatch::try_new(
        arrow_schema(&fields_v0).unwrap(),
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![1, 2])),
            Arc::new(arrow_array::StringArray::from(vec![Some("us"), Some("us")])),
        ],
    )
    .unwrap();
    let w0 = write_data_file(&fields_v0, &[batch_v0], ParquetCompression::Zstd).unwrap();
    let p0 = format!("{loc}/data/hist-spec0.parquet");
    io.put(&p0, &w0.bytes).unwrap();
    let hist_entry = Entry {
        content: 0,
        path: p0,
        spec_id: 0,
        partition: BTreeMap::from([("region".to_owned(), Literal::String("us".to_owned()))]),
        size: w0.file_size_in_bytes,
        count: w0.record_count,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let mut snap1 = Snapshot {
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 2_000,
        manifest_list: format!("{loc}/metadata/s1-list.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), "2".to_owned()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let (mf_hist, mf_hist_bytes) = manifest::encode_manifest(
        &loaded0.metadata,
        &snap1,
        format!("{loc}/metadata/s1-hist.avro"),
        &[hist_entry],
        &[],
        [0x01; 16],
    )
    .unwrap();
    io.put(&mf_hist.manifest_path, &mf_hist_bytes).unwrap();
    let mut list1 = vec![mf_hist.clone()];
    manifest::allocate_list(&loaded0.metadata, &mut snap1, &mut list1).unwrap();
    let hist_manifest_path = list1[0].manifest_path.clone();
    let hist_manifest_with_row_id = list1[0].clone();
    io.put(
        &snap1.manifest_list,
        &manifest::encode_list(&snap1, &list1, [0x02; 16]).unwrap(),
    )
    .unwrap();
    let meta1 = loaded0.metadata.with_snapshot(&snap1).unwrap();
    let loaded1 = wh
        .catalog()
        .commit_table_from_loaded(&ident, &loaded0, &meta1, &opts)
        .unwrap();

    // Evolve schema to schema-id 1 dropping `region` and adding unpartitioned spec-id 1.
    let mut evolved_json = loaded1.metadata.json().clone();
    evolved_json["schemas"].as_array_mut().unwrap().push(json!({
        "type": "struct",
        "schema-id": 1,
        "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
    }));
    evolved_json["current-schema-id"] = json!(1);
    evolved_json["partition-specs"]
        .as_array_mut()
        .unwrap()
        .push(json!({"spec-id": 1, "fields": []}));
    evolved_json["default-spec-id"] = json!(1);
    evolved_json["last-updated-ms"] = json!(3_000);
    let loaded2 = wh
        .catalog()
        .commit_table_from_loaded(
            &ident,
            &loaded1,
            &TableMetadata::validate(evolved_json).unwrap(),
            &opts,
        )
        .unwrap();

    // Snapshot 2: add two small spec-1 files (retaining untouched spec-0 manifest verbatim).
    let f1 = write_data_file(
        loaded2.metadata.fields(),
        &[make_int64_batch(loaded2.metadata.fields(), &[100])],
        ParquetCompression::Zstd,
    )
    .unwrap();
    let f2 = write_data_file(
        loaded2.metadata.fields(),
        &[make_int64_batch(loaded2.metadata.fields(), &[200])],
        ParquetCompression::Zstd,
    )
    .unwrap();
    let p1 = format!("{loc}/data/spec1-a.parquet");
    let p2 = format!("{loc}/data/spec1-b.parquet");
    io.put(&p1, &f1.bytes).unwrap();
    io.put(&p2, &f2.bytes).unwrap();
    let e_a = Entry {
        content: 0,
        path: p1.clone(),
        spec_id: 1,
        size: f1.file_size_in_bytes,
        count: 1,
        snapshot: 2,
        sequence: 2,
        file_sequence: 2,
        ..Entry::default()
    };
    let e_b = Entry {
        content: 0,
        path: p2,
        spec_id: 1,
        size: f2.file_size_in_bytes,
        count: 1,
        snapshot: 2,
        sequence: 2,
        file_sequence: 2,
        ..Entry::default()
    };
    let mut snap2 = Snapshot {
        snapshot_id: 2,
        parent_snapshot_id: Some(1),
        sequence_number: 2,
        timestamp_ms: 4_000,
        manifest_list: format!("{loc}/metadata/s2-list.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), "4".to_owned()),
        ]),
        schema_id: Some(1),
        first_row_id: None,
        added_rows: None,
    };
    let (mf_s2, mf_s2_bytes) = manifest::encode_manifest(
        &loaded2.metadata,
        &snap2,
        format!("{loc}/metadata/s2-spec1.avro"),
        &[e_a, e_b],
        &[],
        [0x03; 16],
    )
    .unwrap();
    io.put(&mf_s2.manifest_path, &mf_s2_bytes).unwrap();
    let mut alloc2 = vec![mf_s2];
    manifest::allocate_list(&loaded2.metadata, &mut snap2, &mut alloc2).unwrap();
    let list2 = vec![hist_manifest_with_row_id, alloc2[0].clone()];
    io.put(
        &snap2.manifest_list,
        &manifest::encode_list(&snap2, &list2, [0x04; 16]).unwrap(),
    )
    .unwrap();
    let meta2 = loaded2.metadata.with_snapshot(&snap2).unwrap();
    wh.catalog()
        .commit_table_from_loaded(&ident, &loaded2, &meta2, &opts)
        .unwrap();

    // Compact spec-1 files while retaining untouched spec-0 (dropped-column) manifest verbatim!
    let policy = AutoOptimizePolicy::default();
    let out = wh
        .compact_in_place_maintain(
            "lake.public.events",
            &policy,
            10_000,
            Some(&WriteOrigin::Override),
            2,
        )
        .unwrap();
    assert!(matches!(
        out,
        InPlaceCompactOutcome::Compacted {
            replaced_data_files: 2,
            output_data_files: 1,
            live_rows: 2,
            ..
        }
    ));
    let loaded3 = wh.catalog().load_table(&ident).unwrap();
    let head3 = loaded3.metadata.current().unwrap();
    let head3_id = head3.snapshot_id;
    // next-row-id advanced ONLY by output_rows (2), NOT by untouched spec-0 historical rows!
    assert_eq!(head3.added_rows, Some(2));
    assert_eq!(loaded3.metadata.next_row_id(), Some(6));
    let list3 = manifest::decode_list(head3, &io.get(&head3.manifest_list).unwrap()).unwrap();
    assert!(
        list3.iter().any(|m| m.manifest_path == hist_manifest_path),
        "untouched historical spec-0 manifest must be retained verbatim"
    );
    assert_eq!(
        read_rows_with_lineage(wh.catalog(), &ident),
        vec![(1, 0, 1), (2, 1, 1), (100, 2, 2), (200, 3, 2)]
    );

    // Now delete ALL rows of the compacted spec-1 file via Puffin DV -> output_rows == 0,
    // output_data_files == 0!
    let spec1_compacted = entries(io.as_ref(), &loaded3.metadata, head3)
        .unwrap()
        .into_iter()
        .find(|e| e.spec_id == 1 && e.content == 0)
        .unwrap();
    let mut del_loaded = loaded3;
    let seq = del_loaded.metadata.json()["last-sequence-number"]
        .as_u64()
        .unwrap()
        + 1;
    let dv = write_puffin_dv_for_file(
        &spec1_compacted.path,
        &[0u64, 1u64].into_iter().collect::<Roaring64Bitmap>(),
        20_000,
        seq as i64,
    )
    .unwrap();
    let dv_path = format!("{loc}/data/del-all.puffin");
    io.put(&dv_path, &dv.bytes).unwrap();
    let mut dv_entry = dv.entry;
    dv_entry.path = dv_path;
    dv_entry.spec_id = 1;
    dv_entry.snapshot = 20_000;
    dv_entry.sequence = seq;
    dv_entry.file_sequence = seq;
    let mut snap_del = Snapshot {
        snapshot_id: 20_000,
        parent_snapshot_id: Some(head3_id),
        sequence_number: seq,
        timestamp_ms: 20_000,
        manifest_list: format!("{loc}/metadata/sdel-list.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "delete".to_owned()),
            ("total-records".to_owned(), "4".to_owned()),
            ("total-position-deletes".to_owned(), "2".to_owned()),
            ("total-delete-files".to_owned(), "1".to_owned()),
        ]),
        schema_id: Some(1),
        first_row_id: None,
        added_rows: None,
    };
    let (mf_dv, mf_dv_bytes) = manifest::encode_manifest(
        &del_loaded.metadata,
        &snap_del,
        format!("{loc}/metadata/sdel-dv.avro"),
        &[dv_entry],
        &[],
        [0x05; 16],
    )
    .unwrap();
    io.put(&mf_dv.manifest_path, &mf_dv_bytes).unwrap();
    let mut empty_alloc: Vec<manifest::ManifestFile> = Vec::new();
    manifest::allocate_list(&del_loaded.metadata, &mut snap_del, &mut empty_alloc).unwrap();
    let mut list_del = list3;
    list_del.push(mf_dv);
    io.put(
        &snap_del.manifest_list,
        &manifest::encode_list(&snap_del, &list_del, [0x06; 16]).unwrap(),
    )
    .unwrap();
    let next_del = del_loaded.metadata.with_snapshot(&snap_del).unwrap();
    del_loaded = wh
        .catalog()
        .commit_table_from_loaded(&ident, &del_loaded, &next_del, &opts)
        .unwrap();
    assert_eq!(del_loaded.metadata.current().unwrap().snapshot_id, 20_000);

    let out_zero = wh
        .compact_in_place_maintain(
            "lake.public.events",
            &policy,
            30_000,
            Some(&WriteOrigin::Override),
            2,
        )
        .unwrap();
    assert!(matches!(
        out_zero,
        InPlaceCompactOutcome::Compacted {
            replaced_data_files: 1,
            folded_delete_files: 1,
            output_data_files: 0,
            live_rows: 0,
            ..
        }
    ));
    assert_eq!(
        read_rows_with_lineage(wh.catalog(), &ident),
        vec![(1, 0, 1), (2, 1, 1)]
    );
}

struct SchemaEvolveRaceStore {
    inner: Arc<dyn CasObjectStore>,
    warehouse: String,
    ident: TableIdent,
    fired: AtomicU8,
}

impl ObjectIO for SchemaEvolveRaceStore {
    fn validate_object_path(&self, path: &str) -> AnyResult<()> {
        self.inner.validate_object_path(path)
    }
    fn get(&self, path: &str) -> AnyResult<Vec<u8>> {
        self.inner.get(path)
    }
    fn put(&self, path: &str, bytes: &[u8]) -> AnyResult<()> {
        self.inner.put(path, bytes)
    }
}

impl CasObjectStore for SchemaEvolveRaceStore {
    fn get_with_etag(&self, path: &str) -> AnyResult<Option<VersionedObject>> {
        self.inner.get_with_etag(path)
    }
    fn put_if_not_exists(&self, path: &str, bytes: &[u8]) -> AnyResult<ConditionalWrite> {
        self.inner.put_if_not_exists(path, bytes)
    }
    fn put_if_match(
        &self,
        path: &str,
        expected_etag: &str,
        bytes: &[u8],
    ) -> AnyResult<ConditionalWrite> {
        if self.fired.swap(0, Ordering::AcqRel) == 1 {
            let cat = S3CasCatalog::new(&self.warehouse, self.inner.clone())?;
            let loaded = cat.load_table(&self.ident)?;
            let mut evolved = loaded.metadata.json().clone();
            evolved["schemas"].as_array_mut().unwrap().push(json!({
                "type": "struct",
                "schema-id": 1,
                "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"},
                    {"id": 2, "name": "note", "required": false, "type": "string"}
                ]
            }));
            evolved["current-schema-id"] = json!(1);
            evolved["last-column-id"] = json!(2);
            evolved["last-updated-ms"] = json!(15_000);
            cat.commit_table_from_loaded(
                &self.ident,
                &loaded,
                &TableMetadata::validate(evolved)?,
                &CommitOptions::new().with_write_origin(WriteOrigin::Override),
            )?;
        }
        self.inner.put_if_match(path, expected_etag, bytes)
    }
    fn delete(&self, path: &str) -> AnyResult<()> {
        self.inner.delete(path)
    }
    fn delete_if_match(&self, path: &str, expected_etag: &str) -> AnyResult<ConditionalWrite> {
        self.inner.delete_if_match(path, expected_etag)
    }
    fn list_prefix(&self, prefix: &str) -> AnyResult<Vec<String>> {
        self.inner.list_prefix(prefix)
    }
}

#[test]
fn in_place_maintain_invalidates_stale_rebase_on_schema_evolution() {
    let dir = tempfile::tempdir().unwrap();
    let base_wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    base_wh
        .catalog()
        .create_namespace(&ns, BTreeMap::new())
        .unwrap();
    let ident = TableIdent::new(ns.clone(), "evolve").unwrap();
    let loc = base_wh.catalog().default_table_location(&ident).unwrap();
    let init = TableMetadata::new(
        3,
        "22222222-3333-4444-8555-666666666666",
        &loc,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap();
    base_wh.catalog().create_table(&ident, &init).unwrap();
    let opts = CommitOptions::new().with_write_origin(WriteOrigin::Override);
    append_values(base_wh.catalog(), &ident, &opts, 1, &[1, 2], "a");
    append_values(base_wh.catalog(), &ident, &opts, 2, &[3, 4], "b");

    let race_store = Arc::new(SchemaEvolveRaceStore {
        inner: base_wh.catalog().store().clone(),
        warehouse: base_wh.warehouse().to_owned(),
        ident: ident.clone(),
        fired: AtomicU8::new(1),
    });
    let race_cat = S3CasCatalog::new(base_wh.warehouse(), race_store).unwrap();
    let wh = S3CasWarehouse::from_catalog(race_cat, ns, Some("lake".to_owned()), BTreeMap::new());
    let out = wh
        .compact_in_place_maintain(
            "lake.public.evolve",
            &AutoOptimizePolicy::default(),
            20_000,
            Some(&WriteOrigin::Override),
            2,
        )
        .unwrap();
    assert!(matches!(
        out,
        InPlaceCompactOutcome::Compacted {
            rebased_without_rescan: false,
            retries: 1,
            live_rows: 4,
            ..
        }
    ));
    let final_loaded = wh.catalog().load_table(&ident).unwrap();
    assert_eq!(final_loaded.metadata.schema_id(), 1);
    assert_eq!(final_loaded.metadata.current().unwrap().schema_id, Some(1));
    // Orphan Parquet from aborted pre-evolution attempt must have been cleaned up.
    let maintain_parquets: Vec<String> = base_wh
        .catalog()
        .store()
        .list_prefix(&format!("{loc}/data/maintain-"))
        .unwrap();
    assert_eq!(maintain_parquets.len(), 1);
}

#[test]
fn in_place_maintain_delegates_on_overlapping_v2_deletes_non_parquet_and_over_budget() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let opts = CommitOptions::new().with_write_origin(WriteOrigin::Override);
    let io = wh.catalog().store();

    // 1. Iceberg v2 overlapping position deletes -> RequiresDelegation without uploading orphan!
    let ident_v2 = TableIdent::new(ns.clone(), "v2_overlap").unwrap();
    let loc_v2 = wh.catalog().default_table_location(&ident_v2).unwrap();
    let init_v2 = TableMetadata::new(
        2,
        "33333333-4444-4555-8666-777777777777",
        &loc_v2,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap();
    wh.catalog().create_table(&ident_v2, &init_v2).unwrap();
    let (data_e, _) = append_values(wh.catalog(), &ident_v2, &opts, 1, &[10, 20, 30], "d1");

    // Attach TWO overlapping v2 position-delete files both deleting row position 1!
    let loaded_v2 = wh.catalog().load_table(&ident_v2).unwrap();
    let mask = Vectors::from([(data_e.path.clone(), [1u64].into_iter().collect())]);
    let del_bytes = position_deletes(&mask).unwrap();
    let del1_path = format!("{loc_v2}/data/pos-del-1.parquet");
    let del2_path = format!("{loc_v2}/data/pos-del-2.parquet");
    io.put(&del1_path, &del_bytes).unwrap();
    io.put(&del2_path, &del_bytes).unwrap();
    let del1 = Entry {
        content: 1,
        path: del1_path,
        reference: Some(data_e.path.clone()),
        size: del_bytes.len() as u64,
        count: 1,
        snapshot: 2,
        sequence: 2,
        file_sequence: 2,
        ..Entry::default()
    };
    let del2 = Entry {
        content: 1,
        path: del2_path,
        reference: Some(data_e.path.clone()),
        size: del_bytes.len() as u64,
        count: 1,
        snapshot: 2,
        sequence: 2,
        file_sequence: 2,
        ..Entry::default()
    };
    let snap2 = Snapshot {
        snapshot_id: 2,
        parent_snapshot_id: Some(1),
        sequence_number: 2,
        timestamp_ms: 5_000,
        manifest_list: format!("{loc_v2}/metadata/v2-del-list.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "delete".to_owned()),
            ("total-records".to_owned(), "3".to_owned()),
            ("total-position-deletes".to_owned(), "2".to_owned()),
            ("total-delete-files".to_owned(), "2".to_owned()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let live_d = entries(
        io.as_ref(),
        &loaded_v2.metadata,
        loaded_v2.metadata.current().unwrap(),
    )
    .unwrap();
    let (mf_d, bytes_d) = manifest::encode_manifest(
        &loaded_v2.metadata,
        &snap2,
        format!("{loc_v2}/metadata/v2-d.avro"),
        &live_d,
        &[],
        [0x71; 16],
    )
    .unwrap();
    io.put(&mf_d.manifest_path, &bytes_d).unwrap();
    let (mf_p, bytes_p) = manifest::encode_manifest(
        &loaded_v2.metadata,
        &snap2,
        format!("{loc_v2}/metadata/v2-p.avro"),
        &[del1, del2],
        &[],
        [0x72; 16],
    )
    .unwrap();
    io.put(&mf_p.manifest_path, &bytes_p).unwrap();
    io.put(
        &snap2.manifest_list,
        &manifest::encode_list(&snap2, &[mf_d, mf_p], [0x73; 16]).unwrap(),
    )
    .unwrap();
    let next_v2 = loaded_v2.metadata.with_snapshot(&snap2).unwrap();
    wh.catalog()
        .commit_table_from_loaded(&ident_v2, &loaded_v2, &next_v2, &opts)
        .unwrap();

    let out_overlap = wh
        .compact_in_place_maintain(
            "lake.public.v2_overlap",
            &AutoOptimizePolicy::default(),
            10_000,
            Some(&WriteOrigin::Override),
            1,
        )
        .unwrap();
    assert!(matches!(
        out_overlap,
        InPlaceCompactOutcome::RequiresDelegation { .. }
    ));
    assert!(
        io.list_prefix(&format!("{loc_v2}/data/maintain-"))
            .unwrap()
            .is_empty(),
        "overlapping v2 deletes must delegate before uploading any orphan Parquet"
    );

    // 2. Non-Parquet (`GOOSE`) small files -> RequiresDelegation.
    let ident_goose = TableIdent::new(ns.clone(), "goose_fmt").unwrap();
    let loc_goose = wh.catalog().default_table_location(&ident_goose).unwrap();
    let init_goose = TableMetadata::new(
        3,
        "44444444-5555-4666-8777-888888888888",
        &loc_goose,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap();
    wh.catalog()
        .create_table(&ident_goose, &init_goose)
        .unwrap();
    let loaded_g = wh.catalog().load_table(&ident_goose).unwrap();
    let g1 = Entry {
        content: 0,
        path: format!("{loc_goose}/data/a.goose"),
        file_format: Some("GOOSE".to_owned()),
        size: 128,
        count: 2,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let g2 = Entry {
        content: 0,
        path: format!("{loc_goose}/data/b.goose"),
        file_format: Some("GOOSE".to_owned()),
        size: 128,
        count: 2,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        ..Entry::default()
    };
    let mut snap_g = Snapshot {
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 2_000,
        manifest_list: format!("{loc_goose}/metadata/g-list.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), "4".to_owned()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let (mf_g, bytes_g) = manifest::encode_manifest(
        &loaded_g.metadata,
        &snap_g,
        format!("{loc_goose}/metadata/g-d.avro"),
        &[g1, g2],
        &[],
        [0x81; 16],
    )
    .unwrap();
    io.put(&mf_g.manifest_path, &bytes_g).unwrap();
    let mut list_g = vec![mf_g];
    manifest::allocate_list(&loaded_g.metadata, &mut snap_g, &mut list_g).unwrap();
    io.put(
        &snap_g.manifest_list,
        &manifest::encode_list(&snap_g, &list_g, [0x82; 16]).unwrap(),
    )
    .unwrap();
    let next_g = loaded_g.metadata.with_snapshot(&snap_g).unwrap();
    wh.catalog()
        .commit_table_from_loaded(&ident_goose, &loaded_g, &next_g, &opts)
        .unwrap();
    let out_goose = wh
        .compact_in_place_maintain(
            "lake.public.goose_fmt",
            &AutoOptimizePolicy::default(),
            10_000,
            Some(&WriteOrigin::Override),
            1,
        )
        .unwrap();
    assert!(matches!(
        out_goose,
        InPlaceCompactOutcome::RequiresDelegation { .. }
    ));

    // 3. Over-budget (smaller than 4x decompression headroom) -> RequiresDelegation.
    let ident_tiny = TableIdent::new(ns, "over_budget").unwrap();
    let loc_tiny = wh.catalog().default_table_location(&ident_tiny).unwrap();
    let init_tiny = TableMetadata::new(
        3,
        "55555555-6666-4777-8888-999999999999",
        &loc_tiny,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap();
    wh.catalog().create_table(&ident_tiny, &init_tiny).unwrap();
    append_values(wh.catalog(), &ident_tiny, &opts, 1, &[1, 2], "t1");
    append_values(wh.catalog(), &ident_tiny, &opts, 2, &[3, 4], "t2");
    let tiny_policy = AutoOptimizePolicy {
        in_place_memory_budget_bytes: 512,
        ..Default::default()
    };
    let out_budget = wh
        .compact_in_place_maintain(
            "lake.public.over_budget",
            &tiny_policy,
            10_000,
            Some(&WriteOrigin::Override),
            1,
        )
        .unwrap();
    assert!(matches!(
        out_budget,
        InPlaceCompactOutcome::RequiresDelegation { .. }
    ));
}

struct UncertainCommitStore {
    inner: Arc<dyn CasObjectStore>,
}

impl ObjectIO for UncertainCommitStore {
    fn validate_object_path(&self, path: &str) -> AnyResult<()> {
        self.inner.validate_object_path(path)
    }
    fn get(&self, path: &str) -> AnyResult<Vec<u8>> {
        self.inner.get(path)
    }
    fn put(&self, path: &str, bytes: &[u8]) -> AnyResult<()> {
        self.inner.put(path, bytes)
    }
}

impl CasObjectStore for UncertainCommitStore {
    fn get_with_etag(&self, path: &str) -> AnyResult<Option<VersionedObject>> {
        self.inner.get_with_etag(path)
    }
    fn put_if_not_exists(&self, path: &str, bytes: &[u8]) -> AnyResult<ConditionalWrite> {
        self.inner.put_if_not_exists(path, bytes)
    }
    fn put_if_match(
        &self,
        path: &str,
        expected_etag: &str,
        bytes: &[u8],
    ) -> AnyResult<ConditionalWrite> {
        // S3 commits the pointer swap, then the response drops in flight -> S3CasError::Uncertain.
        let _ = self.inner.put_if_match(path, expected_etag, bytes)?;
        anyhow::bail!("simulated transport timeout after S3 If-Match commit")
    }
    fn delete(&self, path: &str) -> AnyResult<()> {
        self.inner.delete(path)
    }
    fn delete_if_match(&self, path: &str, expected_etag: &str) -> AnyResult<ConditionalWrite> {
        self.inner.delete_if_match(path, expected_etag)
    }
    fn list_prefix(&self, prefix: &str) -> AnyResult<Vec<String>> {
        self.inner.list_prefix(prefix)
    }
}

#[test]
fn in_place_maintain_preserves_objects_on_uncertain_cas_commit() {
    let dir = tempfile::tempdir().unwrap();
    let base_wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    base_wh
        .catalog()
        .create_namespace(&ns, BTreeMap::new())
        .unwrap();
    let ident = TableIdent::new(ns.clone(), "uncertain").unwrap();
    let loc = base_wh.catalog().default_table_location(&ident).unwrap();
    let init = TableMetadata::new(
        3,
        "66666666-7777-4888-8999-aaaaaaaaaaaa",
        &loc,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap();
    base_wh.catalog().create_table(&ident, &init).unwrap();
    let opts = CommitOptions::new().with_write_origin(WriteOrigin::Override);
    let (e1, _) = append_values(base_wh.catalog(), &ident, &opts, 1, &[10, 20], "u1");
    append_values(base_wh.catalog(), &ident, &opts, 2, &[30], "u2");
    attach_puffin_dv(base_wh.catalog(), &ident, &opts, 3, &e1.path, &[0], "udv");

    let flaky = Arc::new(UncertainCommitStore {
        inner: base_wh.catalog().store().clone(),
    });
    let flaky_cat = S3CasCatalog::new(base_wh.warehouse(), flaky).unwrap();
    let flaky_wh =
        S3CasWarehouse::from_catalog(flaky_cat, ns, Some("lake".to_owned()), BTreeMap::new());

    let err = flaky_wh
        .compact_in_place_maintain(
            "lake.public.uncertain",
            &AutoOptimizePolicy::default(),
            20_000,
            Some(&WriteOrigin::Override),
            2,
        )
        .unwrap_err();
    assert!(err.to_string().contains("timeout"), "{err}");

    // The committed compacted snapshot, manifests, manifest list, and Parquet MUST remain intact!
    let loaded = base_wh.catalog().load_table(&ident).unwrap();
    let head = loaded.metadata.current().unwrap();
    assert_eq!(
        head.summary.get("operation").map(String::as_str),
        Some("replace")
    );
    assert_eq!(
        read_rows_with_lineage(base_wh.catalog(), &ident),
        vec![(20, 1, 1), (30, 2, 2)]
    );
}

#[test]
fn compaction_preserves_property_lineage_float_stats_and_delegates_missing_counters() {
    use arrow_array::Float64Array;
    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use goose_iceberg_arrow::ParquetCompression;
    use goose_iceberg_arrow::arrow_schema;
    use goose_iceberg_arrow::write_data_file;
    use gooseflow_flock::catalog_state_from_iceberg_metadata;

    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns.clone(), "floats_and_lineage").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();
    let fields = vec![
        Field::new(1, "id", "long", true),
        Field::new(2, "score", "double", false),
    ];
    let init = TableMetadata::new(
        2,
        "77777777-8888-4999-8aaa-bbbbbbbbbbbb",
        &loc,
        1_000,
        &fields,
    )
    .unwrap();
    wh.catalog().create_table(&ident, &init).unwrap();
    let opts = CommitOptions::new().with_write_origin(WriteOrigin::Override);
    let schema = arrow_schema(&fields).unwrap();

    // Append two small files with -0.0, +0.0, and NaN so compaction runs with float stats.
    for (snap_id, ids, scores) in [
        (1i64, vec![1i64, 2], vec![-0.0_f64, f64::NAN]),
        (2i64, vec![3i64], vec![0.0_f64]),
    ] {
        let loaded = wh.catalog().load_table(&ident).unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Float64Array::from(scores)),
            ],
        )
        .unwrap();
        let written = write_data_file(&fields, &[batch], ParquetCompression::Zstd).unwrap();
        let data_path = format!("{loc}/data/f{snap_id}.parquet");
        wh.catalog()
            .store()
            .put(&data_path, &written.bytes)
            .unwrap();
        let seq = loaded.metadata.json()["last-sequence-number"]
            .as_u64()
            .unwrap()
            + 1;
        let mut prior_list = loaded
            .metadata
            .current()
            .map(|h| {
                let b = wh.catalog().store().get(&h.manifest_list).unwrap();
                manifest::decode_list(h, &b).unwrap()
            })
            .unwrap_or_default();
        let prev_total: u64 = loaded
            .metadata
            .current()
            .and_then(|h| h.summary.get("total-records"))
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let entry = Entry {
            content: 0,
            path: data_path,
            size: written.file_size_in_bytes,
            count: written.record_count,
            snapshot: snap_id,
            sequence: seq,
            file_sequence: seq,
            ..Entry::default()
        };
        let mut snap = Snapshot {
            snapshot_id: snap_id,
            parent_snapshot_id: loaded.metadata.current().map(|h| h.snapshot_id),
            sequence_number: seq,
            timestamp_ms: 2_000 + snap_id * 1_000,
            manifest_list: format!("{loc}/metadata/snap-{snap_id}-list.avro"),
            summary: Summary::from([
                ("operation".to_owned(), "append".to_owned()),
                (
                    "total-records".to_owned(),
                    (prev_total + written.record_count).to_string(),
                ),
                ("total-position-deletes".to_owned(), "0".to_owned()),
                ("total-equality-deletes".to_owned(), "0".to_owned()),
                ("total-delete-files".to_owned(), "0".to_owned()),
            ]),
            schema_id: Some(0),
            first_row_id: None,
            added_rows: None,
        };
        let (m, mb) = manifest::encode_manifest(
            &loaded.metadata,
            &snap,
            format!("{loc}/metadata/snap-{snap_id}-m.avro"),
            &[entry],
            &[],
            [snap_id as u8; 16],
        )
        .unwrap();
        wh.catalog().store().put(&m.manifest_path, &mb).unwrap();
        prior_list.push(m);
        manifest::allocate_list(&loaded.metadata, &mut snap, &mut prior_list).unwrap();
        let mlb = manifest::encode_list(&snap, &prior_list, [9; 16]).unwrap();
        wh.catalog().store().put(&snap.manifest_list, &mlb).unwrap();
        let next = loaded.metadata.with_snapshot(&snap).unwrap();
        wh.catalog()
            .commit_table_from_loaded(&ident, &loaded, &next, &opts)
            .unwrap();
    }

    // Record property-backed GooseFlow lineage anchored to snapshot 2 (simulating watermark
    // advance).
    let loaded2 = wh.catalog().load_table(&ident).unwrap();
    let mut meta_props = loaded2.metadata.json().clone();
    meta_props["properties"] = serde_json::json!({
        "goose.managed_by": "gooseflow",
        "gooseflow.lineage_snapshot_id": "2",
        "gooseflow.upstream_watermarks": "src=90",
        "gooseflow.root_cut": "src=90",
        "gooseflow.query_hash": "qh_abc123"
    });
    let updated = TableMetadata::validate(meta_props).unwrap();
    wh.catalog()
        .commit_table_from_loaded(&ident, &loaded2, &updated, &opts)
        .unwrap();

    let policy = AutoOptimizePolicy {
        small_file_threshold: 2,
        ..AutoOptimizePolicy::default()
    };
    let out = wh
        .compact_in_place_maintain(
            "lake.public.floats_and_lineage",
            &policy,
            20_000,
            Some(&WriteOrigin::Override),
            2,
        )
        .unwrap();
    assert!(matches!(
        out,
        InPlaceCompactOutcome::Compacted { live_rows: 3, .. }
    ));

    let after = wh.catalog().load_table(&ident).unwrap();
    let head_after = after.metadata.current().unwrap();
    assert_eq!(
        head_after
            .summary
            .get("gooseflow.upstream_watermarks")
            .map(String::as_str),
        Some("src=90")
    );
    assert_eq!(
        head_after
            .summary
            .get("gooseflow.query_hash")
            .map(String::as_str),
        Some("qh_abc123")
    );
    let st = catalog_state_from_iceberg_metadata(after.metadata.json());
    assert_eq!(st.upstream_watermarks.get("src"), Some(&90));

    let live = entries(wh.catalog().store().as_ref(), &after.metadata, head_after).unwrap();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].stats.value_counts.get(&2), Some(&3));
    assert_eq!(live[0].stats.nan_value_counts.get(&2), Some(&1));

    // Missing `total-records` on a newly committed head must return RequiresDelegation cleanly
    // before uploading any compacted Parquet object.
    let next_seq = after.metadata.json()["last-sequence-number"]
        .as_u64()
        .unwrap()
        + 1;
    let prior_list_bytes = wh.catalog().store().get(&head_after.manifest_list).unwrap();
    let prior_list = manifest::decode_list(head_after, &prior_list_bytes).unwrap();
    let bad_ml_path = format!("{loc}/metadata/snap-25000-list.avro");
    let bad_snap = Snapshot {
        snapshot_id: 25_000,
        parent_snapshot_id: Some(head_after.snapshot_id),
        sequence_number: next_seq,
        timestamp_ms: 25_000,
        manifest_list: bad_ml_path.clone(),
        summary: Summary::from([("operation".to_owned(), "append".to_owned())]),
        schema_id: head_after.schema_id,
        first_row_id: None,
        added_rows: None,
    };
    let bad_ml_bytes = manifest::encode_list(&bad_snap, &prior_list, [11; 16]).unwrap();
    wh.catalog()
        .store()
        .put(&bad_ml_path, &bad_ml_bytes)
        .unwrap();
    let bad_validated = after.metadata.with_snapshot(&bad_snap).unwrap();
    wh.catalog()
        .commit_table_from_loaded(&ident, &after, &bad_validated, &opts)
        .unwrap();
    let delegated = wh
        .compact_in_place_maintain(
            "lake.public.floats_and_lineage",
            &policy,
            30_000,
            Some(&WriteOrigin::Override),
            2,
        )
        .unwrap();
    assert!(
        matches!(delegated, InPlaceCompactOutcome::RequiresDelegation { .. }),
        "expected RequiresDelegation when prior head omits total-records, got {delegated:?}"
    );
}

#[test]
fn compaction_v3_timestamp_ns_and_timestamptz_ns_pass_multiset_hash() {
    use arrow_array::Array;
    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use arrow_array::TimestampNanosecondArray;
    use goose_iceberg_arrow::ParquetCompression;
    use goose_iceberg_arrow::arrow_schema;
    use goose_iceberg_arrow::scan;
    use goose_iceberg_arrow::write_data_file;

    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns.clone(), "v3_ts_ns").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();
    let fields = vec![
        Field::new(1, "id", "long", true),
        Field::new(2, "ts_ns", "timestamp_ns", false),
        Field::new(3, "tstz_ns", "timestamptz_ns", false),
    ];
    let init = TableMetadata::new(
        3,
        "88888888-9999-4aaa-8bbb-cccccccccccc",
        &loc,
        1_000,
        &fields,
    )
    .unwrap();
    wh.catalog().create_table(&ident, &init).unwrap();
    let opts = CommitOptions::new().with_write_origin(WriteOrigin::Override);
    let schema = arrow_schema(&fields).unwrap();

    for (snap_id, ids, ts_vals, tstz_vals) in [
        (
            1i64,
            vec![1i64, 2],
            vec![Some(-1i64), None],
            vec![Some(1_700_000_000_123_456_789i64), Some(0i64)],
        ),
        (
            2i64,
            vec![3i64],
            vec![Some(1_700_000_001_999_999_999i64)],
            vec![None],
        ),
    ] {
        let loaded = wh.catalog().load_table(&ident).unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(TimestampNanosecondArray::from(ts_vals)),
                Arc::new(TimestampNanosecondArray::from(tstz_vals).with_timezone("UTC")),
            ],
        )
        .unwrap();
        let written = write_data_file(&fields, &[batch], ParquetCompression::Zstd).unwrap();
        let data_path = format!("{loc}/data/ns{snap_id}.parquet");
        wh.catalog()
            .store()
            .put(&data_path, &written.bytes)
            .unwrap();
        let seq = loaded.metadata.json()["last-sequence-number"]
            .as_u64()
            .unwrap()
            + 1;
        let mut prior_list = loaded
            .metadata
            .current()
            .map(|h| {
                let b = wh.catalog().store().get(&h.manifest_list).unwrap();
                manifest::decode_list(h, &b).unwrap()
            })
            .unwrap_or_default();
        let prev_total: u64 = loaded
            .metadata
            .current()
            .and_then(|h| h.summary.get("total-records"))
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let entry = Entry {
            content: 0,
            path: data_path,
            size: written.file_size_in_bytes,
            count: written.record_count,
            snapshot: snap_id,
            sequence: seq,
            file_sequence: seq,
            ..Entry::default()
        };
        let mut snap = Snapshot {
            snapshot_id: snap_id,
            parent_snapshot_id: loaded.metadata.current().map(|h| h.snapshot_id),
            sequence_number: seq,
            timestamp_ms: 2_000 + snap_id * 1_000,
            manifest_list: format!("{loc}/metadata/snap-{snap_id}-list.avro"),
            summary: Summary::from([
                ("operation".to_owned(), "append".to_owned()),
                (
                    "total-records".to_owned(),
                    (prev_total + written.record_count).to_string(),
                ),
                ("total-position-deletes".to_owned(), "0".to_owned()),
                ("total-equality-deletes".to_owned(), "0".to_owned()),
                ("total-delete-files".to_owned(), "0".to_owned()),
            ]),
            schema_id: Some(0),
            first_row_id: None,
            added_rows: None,
        };
        let (m, mb) = manifest::encode_manifest(
            &loaded.metadata,
            &snap,
            format!("{loc}/metadata/snap-{snap_id}-m.avro"),
            &[entry],
            &[],
            [snap_id as u8; 16],
        )
        .unwrap();
        wh.catalog().store().put(&m.manifest_path, &mb).unwrap();
        prior_list.push(m);
        manifest::allocate_list(&loaded.metadata, &mut snap, &mut prior_list).unwrap();
        let mlb = manifest::encode_list(&snap, &prior_list, [12; 16]).unwrap();
        wh.catalog().store().put(&snap.manifest_list, &mlb).unwrap();
        let next = loaded.metadata.with_snapshot(&snap).unwrap();
        wh.catalog()
            .commit_table_from_loaded(&ident, &loaded, &next, &opts)
            .unwrap();
    }

    let policy = AutoOptimizePolicy {
        small_file_threshold: 2,
        ..AutoOptimizePolicy::default()
    };
    let out = wh
        .compact_in_place_maintain(
            "lake.public.v3_ts_ns",
            &policy,
            20_000,
            Some(&WriteOrigin::Override),
            2,
        )
        .unwrap();
    assert!(matches!(
        out,
        InPlaceCompactOutcome::Compacted {
            replaced_data_files: 2,
            output_data_files: 1,
            live_rows: 3,
            ..
        }
    ));

    let after = wh.catalog().load_table(&ident).unwrap();
    let head = after.metadata.current().unwrap();
    let live = entries(wh.catalog().store().as_ref(), &after.metadata, head).unwrap();
    let batches = scan(&after.metadata, &live, &fields, |p| {
        Ok(wh.catalog().store().get(p)?.into())
    })
    .unwrap();
    let mut rows = Vec::new();
    for b in batches {
        let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let ts = b
            .column(1)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();
        let tstz = b
            .column(2)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();
        for r in 0..b.num_rows() {
            rows.push((
                ids.value(r),
                (!ts.is_null(r)).then(|| ts.value(r)),
                (!tstz.is_null(r)).then(|| tstz.value(r)),
            ));
        }
    }
    rows.sort_unstable();
    assert_eq!(
        rows,
        vec![
            (1, Some(-1), Some(1_700_000_000_123_456_789)),
            (2, None, Some(0)),
            (3, Some(1_700_000_001_999_999_999), None),
        ]
    );

    // Expired deadline aborts `compact_in_place_maintain_until` immediately without mutating head.
    let err = wh
        .compact_in_place_maintain_until(
            "lake.public.v3_ts_ns",
            &policy,
            30_000,
            Some(&WriteOrigin::Override),
            2,
            Some(std::time::Instant::now()),
        )
        .unwrap_err();
    assert!(err.to_string().contains("deadline expired"), "{err}");

    // `commit_table_lineage` prunes `metadata-log` per `write.metadata.previous-versions-max`.
    let mut cur = wh.catalog().load_table(&ident).unwrap();
    let mut patched = cur.metadata.json().clone();
    patched["properties"]["write.metadata.previous-versions-max"] = json!("2");
    cur = wh
        .catalog()
        .commit_table_from_loaded(
            &ident,
            &cur,
            &TableMetadata::validate(patched).unwrap(),
            &opts,
        )
        .unwrap();
    let head_id = cur.metadata.current().unwrap().snapshot_id;
    for i in 1..=4i64 {
        let wms = BTreeMap::from([("orders".to_owned(), i)]);
        wh.advance_watermark_metadata("lake.public.v3_ts_ns", head_id, &wms, &wms, "deadbeef")
            .unwrap();
    }
    let after_wm = wh.catalog().load_table(&ident).unwrap();
    assert_eq!(
        after_wm.metadata.json()["metadata-log"]
            .as_array()
            .unwrap()
            .len(),
        2,
        "commit_table_lineage must prune metadata-log to previous-versions-max"
    );
}

#[test]
fn load_head_manifests_rejects_duplicate_live_file_across_manifests() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns, "dup_live").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();
    let init = TableMetadata::new(
        2,
        "99999999-aaaa-4bbb-8ccc-dddddddddddd",
        &loc,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap();
    wh.catalog().create_table(&ident, &init).unwrap();
    let opts = CommitOptions::new().with_write_origin(WriteOrigin::Override);
    let io = wh.catalog().store();
    let (e1, _) = append_values(wh.catalog(), &ident, &opts, 1, &[10, 20], "dup");

    // Craft a corrupted snapshot listing the exact same live data file in TWO manifests.
    let loaded = wh.catalog().load_table(&ident).unwrap();
    let snap2 = Snapshot {
        snapshot_id: 2,
        parent_snapshot_id: Some(1),
        sequence_number: 2,
        timestamp_ms: 4_000,
        manifest_list: format!("{loc}/metadata/dup-list.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), "4".to_owned()),
            ("total-position-deletes".to_owned(), "0".to_owned()),
            ("total-equality-deletes".to_owned(), "0".to_owned()),
            ("total-delete-files".to_owned(), "0".to_owned()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let (m1, b1) = manifest::encode_manifest(
        &loaded.metadata,
        &snap2,
        format!("{loc}/metadata/dup-m1.avro"),
        std::slice::from_ref(&e1),
        &[],
        [0x91; 16],
    )
    .unwrap();
    let (m2, b2) = manifest::encode_manifest(
        &loaded.metadata,
        &snap2,
        format!("{loc}/metadata/dup-m2.avro"),
        std::slice::from_ref(&e1),
        &[],
        [0x92; 16],
    )
    .unwrap();
    io.put(&m1.manifest_path, &b1).unwrap();
    io.put(&m2.manifest_path, &b2).unwrap();
    io.put(
        &snap2.manifest_list,
        &manifest::encode_list(&snap2, &[m1, m2], [0x93; 16]).unwrap(),
    )
    .unwrap();
    let next = loaded.metadata.with_snapshot(&snap2).unwrap();
    // Simulate a buggy external Iceberg writer publishing the corrupted snapshot directly
    // to metadata storage (bypassing `S3CasCatalog`'s write-side validation).
    io.delete(&loaded.pointer.metadata_location).unwrap();
    io.put(
        &loaded.pointer.metadata_location,
        &serde_json::to_vec(next.json()).unwrap(),
    )
    .unwrap();

    let err = wh
        .compact_in_place_maintain(
            "lake.public.dup_live",
            &AutoOptimizePolicy::default(),
            10_000,
            Some(&WriteOrigin::Override),
            1,
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("duplicate live file")
            || err.to_string().contains("inconsistent live file"),
        "expected duplicate/inconsistent live file rejection, got: {err:#}"
    );
}

#[test]
fn compaction_omits_puffin_dv_files_on_v3_table_with_mixed_legacy_v2_position_deletes() {
    use gooseflow_flock::HEALTH_PUFFIN_DV_FILES_PROP;

    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns, "v3_mixed_del").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();
    let fields = vec![
        Field::new(1, "id", "long", true),
        Field::new(2, "grp", "long", true),
    ];
    let mut init_json = TableMetadata::new(
        2,
        "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
        &loc,
        1_000,
        &fields,
    )
    .unwrap()
    .json()
    .clone();
    init_json["partition-specs"] = json!([{
        "spec-id": 0,
        "fields": [{"source-id": 2, "field-id": 1000, "name": "grp", "transform": "identity"}]
    }]);
    init_json["last-partition-id"] = json!(1000);
    wh.catalog()
        .create_table(&ident, &TableMetadata::validate(init_json).unwrap())
        .unwrap();
    let opts = CommitOptions::new().with_write_origin(WriteOrigin::Override);
    let io = wh.catalog().store();

    // Helper to write a 2-column (id, grp) file.
    let write_part = |name: &str, ids: &[i64], grp: i64| -> (String, u64, u64) {
        use arrow_array::Int64Array;
        use arrow_array::RecordBatch;
        use goose_iceberg_arrow::ParquetCompression;
        use goose_iceberg_arrow::arrow_schema;
        use goose_iceberg_arrow::write_data_file;
        let schema = arrow_schema(&fields).unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Int64Array::from(vec![grp; ids.len()])),
            ],
        )
        .unwrap();
        let written = write_data_file(&fields, &[batch], ParquetCompression::Zstd).unwrap();
        let path = format!("{loc}/data/{name}.parquet");
        io.put(&path, &written.bytes).unwrap();
        (path, written.file_size_in_bytes, written.record_count)
    };

    let (p_a1, s_a1, c_a1) = write_part("a1", &[1, 2], 1);
    let (p_a2, s_a2, c_a2) = write_part("a2", &[3, 4], 1);
    let (p_b1, _s_b1, c_b1) = write_part("b1", &[10, 20, 30], 2);
    let (p_b2, _s_b2, c_b2) = write_part("b2", &[40, 50], 2);

    // Snapshot 1 (v2): write b1+b2 in grp=2 (kept above memory budget so grp=2 stays live).
    let loaded = wh.catalog().load_table(&ident).unwrap();
    let part1 = BTreeMap::from([("grp".to_owned(), Literal::Long(1))]);
    let part2 = BTreeMap::from([("grp".to_owned(), Literal::Long(2))]);
    let e_b1 = Entry {
        content: 0,
        path: p_b1.clone(),
        size: 4 * 1024 * 1024,
        count: c_b1,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        partition: part2.clone(),
        ..Entry::default()
    };
    let e_b2 = Entry {
        content: 0,
        path: p_b2.clone(),
        size: 4 * 1024 * 1024,
        count: c_b2,
        snapshot: 1,
        sequence: 1,
        file_sequence: 1,
        partition: part2.clone(),
        ..Entry::default()
    };
    let snap1 = Snapshot {
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 2_000,
        manifest_list: format!("{loc}/metadata/m-s1-list.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), "5".to_owned()),
            ("total-position-deletes".to_owned(), "0".to_owned()),
            ("total-equality-deletes".to_owned(), "0".to_owned()),
            ("total-delete-files".to_owned(), "0".to_owned()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let (m_d1, b_d1) = manifest::encode_manifest(
        &loaded.metadata,
        &snap1,
        format!("{loc}/metadata/m-s1-d.avro"),
        &[e_b1, e_b2],
        &[],
        [0xa1; 16],
    )
    .unwrap();
    io.put(&m_d1.manifest_path, &b_d1).unwrap();
    let l1 = vec![m_d1];
    io.put(
        &snap1.manifest_list,
        &manifest::encode_list(&snap1, &l1, [0xa2; 16]).unwrap(),
    )
    .unwrap();
    let next1 = loaded.metadata.with_snapshot(&snap1).unwrap();
    wh.catalog()
        .commit_table_from_loaded(&ident, &loaded, &next1, &opts)
        .unwrap();

    // Snapshot 2 (v2): attach a legacy v2 position delete (length=None) on b1.
    let loaded2 = wh.catalog().load_table(&ident).unwrap();
    let v2_mask = Vectors::from([(p_b1.clone(), [0u64].into_iter().collect())]);
    let v2_del_bytes = position_deletes(&v2_mask).unwrap();
    let v2_del_path = format!("{loc}/data/legacy-v2-del.parquet");
    io.put(&v2_del_path, &v2_del_bytes).unwrap();
    let v2_del = Entry {
        content: 1,
        path: v2_del_path,
        reference: Some(p_b1),
        size: v2_del_bytes.len() as u64,
        count: 1,
        snapshot: 2,
        sequence: 2,
        file_sequence: 2,
        partition: part2.clone(),
        ..Entry::default()
    };
    let snap2 = Snapshot {
        snapshot_id: 2,
        parent_snapshot_id: Some(1),
        sequence_number: 2,
        timestamp_ms: 3_000,
        manifest_list: format!("{loc}/metadata/m-s2-list.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "delete".to_owned()),
            ("total-records".to_owned(), "5".to_owned()),
            ("total-position-deletes".to_owned(), "1".to_owned()),
            ("total-equality-deletes".to_owned(), "0".to_owned()),
            ("total-delete-files".to_owned(), "1".to_owned()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let (m_v2_del, b_v2_del) = manifest::encode_manifest(
        &loaded2.metadata,
        &snap2,
        format!("{loc}/metadata/m-s2-del.avro"),
        &[v2_del],
        &[],
        [0xa3; 16],
    )
    .unwrap();
    io.put(&m_v2_del.manifest_path, &b_v2_del).unwrap();
    let mut l2 = l1;
    l2.push(m_v2_del);
    io.put(
        &snap2.manifest_list,
        &manifest::encode_list(&snap2, &l2, [0xa4; 16]).unwrap(),
    )
    .unwrap();
    let next2 = loaded2.metadata.with_snapshot(&snap2).unwrap();
    wh.catalog()
        .commit_table_from_loaded(&ident, &loaded2, &next2, &opts)
        .unwrap();

    // Upgrade table format 2 -> 3, then commit Snapshot 3 (v3) adding small files a1+a2 in grp=1
    // (with v3 row-ID allocation) AND a v3 Puffin DV on b2 in grp=2.
    let loaded3 = wh.catalog().load_table(&ident).unwrap();
    let mut upgraded_json = loaded3.metadata.json().clone();
    upgraded_json["format-version"] = json!(3);
    upgraded_json["next-row-id"] = json!(0);
    let upgraded_meta = TableMetadata::validate(upgraded_json).unwrap();
    let e_a1 = Entry {
        content: 0,
        path: p_a1,
        size: s_a1,
        count: c_a1,
        snapshot: 3,
        sequence: 3,
        file_sequence: 3,
        partition: part1.clone(),
        ..Entry::default()
    };
    let e_a2 = Entry {
        content: 0,
        path: p_a2,
        size: s_a2,
        count: c_a2,
        snapshot: 3,
        sequence: 3,
        file_sequence: 3,
        partition: part1,
        ..Entry::default()
    };
    let bitmap: Roaring64Bitmap = [0u64].into_iter().collect();
    let written_dv = write_puffin_dv_for_file(&p_b2, &bitmap, 3, 3).unwrap();
    let dv_path = format!("{loc}/data/mixed-dv.puffin");
    io.put(&dv_path, &written_dv.bytes).unwrap();
    let mut dv_entry = written_dv.entry;
    dv_entry.path = dv_path;
    dv_entry.snapshot = 3;
    dv_entry.sequence = 3;
    dv_entry.file_sequence = 3;
    dv_entry.partition = part2;
    let mut snap3 = Snapshot {
        snapshot_id: 3,
        parent_snapshot_id: Some(2),
        sequence_number: 3,
        timestamp_ms: 4_000,
        manifest_list: format!("{loc}/metadata/m-s3-list.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), "9".to_owned()),
            ("total-position-deletes".to_owned(), "2".to_owned()),
            ("total-equality-deletes".to_owned(), "0".to_owned()),
            ("total-delete-files".to_owned(), "2".to_owned()),
        ]),
        schema_id: Some(0),
        first_row_id: None,
        added_rows: None,
    };
    let (m_d3, b_d3) = manifest::encode_manifest(
        &upgraded_meta,
        &snap3,
        format!("{loc}/metadata/m-s3-d.avro"),
        &[e_a1, e_a2],
        &[],
        [0xa5; 16],
    )
    .unwrap();
    io.put(&m_d3.manifest_path, &b_d3).unwrap();
    let (m_dv3, b_dv3) = manifest::encode_manifest(
        &upgraded_meta,
        &snap3,
        format!("{loc}/metadata/m-s3-dv.avro"),
        &[dv_entry],
        &[],
        [0xa6; 16],
    )
    .unwrap();
    io.put(&m_dv3.manifest_path, &b_dv3).unwrap();
    let mut l3 = l2;
    l3.push(m_d3);
    l3.push(m_dv3);
    manifest::allocate_list(&upgraded_meta, &mut snap3, &mut l3).unwrap();
    io.put(
        &snap3.manifest_list,
        &manifest::encode_list(&snap3, &l3, [0xa7; 16]).unwrap(),
    )
    .unwrap();
    let next3 = upgraded_meta.with_snapshot(&snap3).unwrap();
    wh.catalog()
        .commit_table_from_loaded(&ident, &loaded3, &next3, &opts)
        .unwrap();

    // Compact grp=1 (a1+a2); grp=2's mixed legacy v2 position delete + Puffin DV stay live.
    // The resulting snapshot MUST omit `goose.puffin_dv_files` so legacy v2 deletes are not masked.
    let policy = AutoOptimizePolicy {
        small_file_threshold: 2,
        in_place_memory_budget_bytes: 2 * 1024 * 1024,
        ..Default::default()
    };
    let out = wh
        .compact_in_place_maintain(
            "lake.public.v3_mixed_del",
            &policy,
            10_000,
            Some(&WriteOrigin::Override),
            1,
        )
        .unwrap();
    assert!(matches!(
        out,
        InPlaceCompactOutcome::Compacted {
            replaced_data_files: 2,
            ..
        }
    ));
    let final_loaded = wh.catalog().load_table(&ident).unwrap();
    let head = final_loaded.metadata.current().unwrap();
    assert_eq!(
        head.summary.get("total-delete-files").map(String::as_str),
        Some("2")
    );
    assert!(
        !head.summary.contains_key(HEALTH_PUFFIN_DV_FILES_PROP),
        "mixed legacy v2 + Puffin DV table must omit goose.puffin_dv_files, got {:?}",
        head.summary
    );
}

#[test]
fn compact_in_place_delegates_before_downloading_manifests_over_memory_budget() {
    struct CountingGetManyStore {
        inner: Arc<dyn CasObjectStore>,
        get_many_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl ObjectIO for CountingGetManyStore {
        fn validate_object_path(&self, key: &str) -> AnyResult<()> {
            self.inner.validate_object_path(key)
        }
        fn get(&self, key: &str) -> AnyResult<Vec<u8>> {
            self.inner.get(key)
        }
        fn get_many(&self, keys: &[&str]) -> AnyResult<Vec<Vec<u8>>> {
            self.get_many_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.get_many(keys)
        }
        fn put(&self, key: &str, bytes: &[u8]) -> AnyResult<()> {
            self.inner.put(key, bytes)
        }
    }

    impl CasObjectStore for CountingGetManyStore {
        fn get_with_etag(&self, key: &str) -> AnyResult<Option<VersionedObject>> {
            self.inner.get_with_etag(key)
        }
        fn put_if_not_exists(&self, key: &str, bytes: &[u8]) -> AnyResult<ConditionalWrite> {
            self.inner.put_if_not_exists(key, bytes)
        }
        fn put_if_match(&self, key: &str, etag: &str, bytes: &[u8]) -> AnyResult<ConditionalWrite> {
            self.inner.put_if_match(key, etag, bytes)
        }
        fn delete(&self, key: &str) -> AnyResult<()> {
            self.inner.delete(key)
        }
        fn delete_if_match(&self, key: &str, expected_etag: &str) -> AnyResult<ConditionalWrite> {
            self.inner.delete_if_match(key, expected_etag)
        }
        fn list_prefix(&self, prefix: &str) -> AnyResult<Vec<String>> {
            self.inner.list_prefix(prefix)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let local_wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    local_wh
        .catalog()
        .create_namespace(&ns, BTreeMap::new())
        .unwrap();
    let ident = TableIdent::new(ns.clone(), "big_manifests").unwrap();
    let loc = local_wh.catalog().default_table_location(&ident).unwrap();
    let init = TableMetadata::new(
        3,
        "77777777-8888-4999-aaaa-bbbbbbbbbbbb",
        &loc,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap();
    local_wh.catalog().create_table(&ident, &init).unwrap();
    let opts = CommitOptions::new().with_write_origin(WriteOrigin::Override);
    append_values(local_wh.catalog(), &ident, &opts, 1, &[1, 2], "m1");
    append_values(local_wh.catalog(), &ident, &opts, 2, &[3, 4], "m2");

    let raw_store = local_wh.catalog().store().clone();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counting: Arc<dyn CasObjectStore> = Arc::new(CountingGetManyStore {
        inner: raw_store.clone(),
        get_many_calls: calls.clone(),
    });
    let cat = S3CasCatalog::new(local_wh.warehouse(), counting).unwrap();
    let wh = S3CasWarehouse::from_catalog(cat, ns, Some("lake".into()), BTreeMap::new());

    // Find the manifest list byte length so the budget fits the list itself but NOT the manifests.
    let loaded = wh.catalog().load_table(&ident).unwrap();
    let head = loaded.metadata.current().unwrap();
    let list_len = raw_store.get(&head.manifest_list).unwrap().len() as u64;
    let tight_policy = AutoOptimizePolicy {
        in_place_memory_budget_bytes: list_len.saturating_add(16),
        ..Default::default()
    };
    calls.store(0, std::sync::atomic::Ordering::SeqCst);
    let out = wh
        .compact_in_place_maintain(
            "lake.public.big_manifests",
            &tight_policy,
            10_000,
            Some(&WriteOrigin::Override),
            1,
        )
        .unwrap();
    assert!(
        matches!(
            out,
            InPlaceCompactOutcome::RequiresDelegation { ref reason }
                if reason.contains("manifests") && reason.contains("in_place_memory_budget_bytes")
        ),
        "expected manifest memory-budget delegation, got {out:?}"
    );
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "oversized manifests must trigger RequiresDelegation before calling get_many"
    );
}
