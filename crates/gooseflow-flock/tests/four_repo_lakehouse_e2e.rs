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

//! Four-repo zero-daemon Lakehouse E2E deterministic regression suite (`GEESE-7`):
//!
//! Exercises the complete autonomous closed loop:
//! `Postberg (CDC Parquet + Iceberg v3 Puffin DVs + goose.* health watermarks)`
//! -> `S3-CAS Iceberg v3 (goose-iceberg)`
//! -> `GooseFlow (Auto-Optimize MAINTAIN + OCC Rebase + Incremental & Affected-Partition FLOW
//! TABLE)` -> `GooseDB (live SQL / iceberg_diff / OPTIMIZE TABLE bit-exact parity)`.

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
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use anyhow::Result as AnyResult;
use arrow_array::Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use goose_iceberg_arrow::ParquetCompression;
use goose_iceberg_arrow::arrow_schema;
use goose_iceberg_arrow::lineage_fields;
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
use gooseflow_flock::AutoOptimizeDecision;
use gooseflow_flock::AutoOptimizePolicy;
use gooseflow_flock::CascadeMode;
use gooseflow_flock::CascadeOrchestrator;
use gooseflow_flock::ExpireMaintainOutcome;
use gooseflow_flock::FlockClientConfig;
use gooseflow_flock::FlockControlOptions;
use gooseflow_flock::FlockController;
use gooseflow_flock::FlockExecutor;
use gooseflow_flock::FlockJobRequest;
use gooseflow_flock::FlockJobState;
use gooseflow_flock::HEALTH_DELETE_ROW_RATIO_PROP;
use gooseflow_flock::HEALTH_PUFFIN_DV_FILES_PROP;
use gooseflow_flock::HEALTH_SMALL_DATA_FILES_PROP;
use gooseflow_flock::HEALTH_UNCLUSTERED_BYTES_PROP;
use gooseflow_flock::HttpFlockClient;
use gooseflow_flock::InMemoryFlockExecutor;
use gooseflow_flock::InPlaceCompactOutcome;
use gooseflow_flock::JobLimits;
use gooseflow_flock::OptimizeTrigger;
use gooseflow_flock::Result;
use gooseflow_flock::S3CasWarehouse;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::WakeTier;
use gooseflow_flock::WarehouseStore;
use gooseflow_flock::build_cascade_plan;
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::dispatch_recluster;
use gooseflow_flock::dispatch_recluster_with_origin;
use gooseflow_flock::evaluate_table_health_json;
use gooseflow_flock::parse_models_sql;
use gooseflow_flock::plan_auto_optimize;
use gooseflow_flock::verify_maintain_transition;
use gooseflow_flock::verify_metadata_write_ownership;
use serde_json::json;

const POSTBERG_TABLE: &str = "cdc_orders";
const SMALL_DATA_FILE_BYTES: u64 = 64 << 20;

fn format_ratio_micros(deleted: u64, total: u64) -> String {
    if total == 0 || deleted == 0 {
        return "0.000000".to_owned();
    }
    let d = u128::from(deleted.min(total));
    let t = u128::from(total);
    let micros = d.saturating_mul(1_000_000).saturating_add(t / 2) / t;
    let clamped = u32::try_from(micros.min(1_000_000)).unwrap_or(1_000_000);
    format!("{}.{:06}", clamped / 1_000_000, clamped % 1_000_000)
}

fn postberg_opts() -> CommitOptions {
    CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG))
}

fn make_order_batch(fields: &[Field], region: Option<&str>, rows: &[(i64, i64)]) -> RecordBatch {
    let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
    let regs: Vec<Option<&str>> = rows.iter().map(|_| region).collect();
    let amts: Vec<i64> = rows.iter().map(|(_, amt)| *amt).collect();
    let mut cols: Vec<arrow_array::ArrayRef> = vec![
        Arc::new(Int64Array::from(ids)),
        Arc::new(StringArray::from(regs)),
        Arc::new(Int64Array::from(amts)),
    ];
    if fields.len() == 4 {
        let notes: Vec<Option<&str>> = rows.iter().map(|_| Some("schema-v2")).collect();
        cols.push(Arc::new(StringArray::from(notes)));
    }
    RecordBatch::try_new(arrow_schema(fields).unwrap(), cols).unwrap()
}

fn seed_postberg_cdc_table(cat: &S3CasCatalog) -> TableIdent {
    let ns = Namespace::single("default").unwrap();
    let _ = cat.create_namespace(&ns, BTreeMap::new());
    let ident = TableIdent::new(ns, POSTBERG_TABLE).unwrap();
    let loc = cat.default_table_location(&ident).unwrap();
    let fields = vec![
        Field::new(1, "id", "long", true),
        Field::new(2, "region", "string", false),
        Field::new(3, "amt", "long", true),
    ];
    let mut init = TableMetadata::new(
        3,
        "44444444-5555-4666-8777-888888888888",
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
    init["properties"][MANAGED_BY_PROPERTY] = json!(MANAGED_BY_POSTBERG);
    cat.create_table(&ident, &TableMetadata::validate(init).unwrap())
        .unwrap();
    ident
}

#[expect(
    clippy::too_many_arguments,
    reason = "Postberg CDC commit fixture builder"
)]
fn postberg_append_cdc(
    cat: &S3CasCatalog,
    ident: &TableIdent,
    snap_id: i64,
    timestamp_ms: i64,
    region: Option<&str>,
    rows: &[(i64, i64)],
    unclustered_override: Option<u64>,
    tag: &str,
) -> Entry {
    let loaded = cat.load_table(ident).unwrap();
    let io = cat.store();
    let loc = loaded.metadata.json()["location"].as_str().unwrap();
    let seq = loaded.metadata.json()["last-sequence-number"]
        .as_u64()
        .unwrap()
        + 1;
    let cur_fields = loaded.metadata.fields();
    let batch = make_order_batch(cur_fields, region, rows);
    let written = write_data_file(cur_fields, &[batch], ParquetCompression::Zstd).unwrap();
    let path = format!("{loc}/data/postberg-{tag}-{snap_id}.parquet");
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
    let mut small_files = u64::from(entry.size < SMALL_DATA_FILE_BYTES);
    let mut dv_paths = std::collections::BTreeSet::new();
    let mut unclustered_bytes = entry.size;
    if let Some(head) = loaded.metadata.current() {
        prior_mfs = manifest::decode_list(head, &io.get(&head.manifest_list).unwrap()).unwrap();
        for e in entries(io.as_ref(), &loaded.metadata, head).unwrap() {
            if e.content == 0 {
                total_rec += e.count;
                small_files += u64::from(e.size < SMALL_DATA_FILE_BYTES);
                unclustered_bytes += e.size;
            } else {
                total_pos += e.count;
                if e.length.is_some() {
                    dv_paths.insert(e.path);
                }
            }
        }
    }
    let unclustered = unclustered_override.unwrap_or(unclustered_bytes);
    let mut snap = Snapshot {
        snapshot_id: snap_id,
        parent_snapshot_id: loaded.metadata.current().map(|s| s.snapshot_id),
        sequence_number: seq,
        timestamp_ms,
        manifest_list: format!("{loc}/metadata/postberg-app-{snap_id}-{seq}.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "append".to_owned()),
            ("total-records".to_owned(), total_rec.to_string()),
            ("total-position-deletes".to_owned(), total_pos.to_string()),
            ("total-equality-deletes".to_owned(), "0".to_owned()),
            ("total-delete-files".to_owned(), dv_paths.len().to_string()),
            (
                HEALTH_SMALL_DATA_FILES_PROP.to_owned(),
                small_files.to_string(),
            ),
            (
                HEALTH_PUFFIN_DV_FILES_PROP.to_owned(),
                dv_paths.len().to_string(),
            ),
            (
                HEALTH_DELETE_ROW_RATIO_PROP.to_owned(),
                format_ratio_micros(total_pos, total_rec),
            ),
            (
                HEALTH_UNCLUSTERED_BYTES_PROP.to_owned(),
                unclustered.to_string(),
            ),
        ]),
        schema_id: Some(loaded.metadata.schema_id()),
        first_row_id: None,
        added_rows: None,
    };
    let (mf, mfb) = manifest::encode_manifest(
        &loaded.metadata,
        &snap,
        format!("{loc}/metadata/postberg-app-{snap_id}-{seq}-d.avro"),
        std::slice::from_ref(&entry),
        &[],
        [(snap_id & 0xff) as u8; 16],
    )
    .unwrap();
    io.put(&mf.manifest_path, &mfb).unwrap();
    let mut alloc = vec![mf];
    manifest::allocate_list(&loaded.metadata, &mut snap, &mut alloc).unwrap();
    prior_mfs.extend(alloc);
    io.put(
        &snap.manifest_list,
        &manifest::encode_list(&snap, &prior_mfs, [0x41; 16]).unwrap(),
    )
    .unwrap();
    let next = loaded.metadata.with_snapshot(&snap).unwrap();
    cat.commit_table_from_loaded(ident, &loaded, &next, &postberg_opts())
        .unwrap();
    entry
}

fn postberg_commit_puffin_dvs(
    cat: &S3CasCatalog,
    ident: &TableIdent,
    snap_id: i64,
    timestamp_ms: i64,
    targets: &[(&Entry, &[u64])],
) {
    let loaded = cat.load_table(ident).unwrap();
    let head = loaded.metadata.current().unwrap();
    let io = cat.store();
    let loc = loaded.metadata.json()["location"].as_str().unwrap();
    let seq = loaded.metadata.json()["last-sequence-number"]
        .as_u64()
        .unwrap()
        + 1;

    let mut dv_entries = Vec::with_capacity(targets.len());
    let mut added_pos = 0u64;
    for (idx, (data_entry, positions)) in targets.iter().enumerate() {
        let bitmap: Roaring64Bitmap = positions.iter().copied().collect();
        let dv = write_puffin_dv_for_file(&data_entry.path, &bitmap, snap_id, seq as i64).unwrap();
        let dv_path = format!("{loc}/data/postberg-dv-{snap_id}-{idx}.puffin");
        io.put(&dv_path, &dv.bytes).unwrap();
        let mut e = dv.entry;
        e.path = dv_path;
        e.spec_id = data_entry.spec_id;
        e.partition = data_entry.partition.clone();
        e.snapshot = snap_id;
        e.sequence = seq;
        e.file_sequence = seq;
        added_pos += e.count;
        dv_entries.push(e);
    }

    let mut total_rec = 0u64;
    let mut total_pos = added_pos;
    let mut small_files = 0u64;
    let mut unclustered = 0u64;
    let mut dv_paths: std::collections::BTreeSet<String> =
        dv_entries.iter().map(|e| e.path.clone()).collect();
    for e in entries(io.as_ref(), &loaded.metadata, head).unwrap() {
        if e.content == 0 {
            total_rec += e.count;
            small_files += u64::from(e.size < SMALL_DATA_FILE_BYTES);
            unclustered += e.size;
        } else {
            total_pos += e.count;
            if e.length.is_some() {
                dv_paths.insert(e.path);
            }
        }
    }

    let mut snap = Snapshot {
        snapshot_id: snap_id,
        parent_snapshot_id: Some(head.snapshot_id),
        sequence_number: seq,
        timestamp_ms,
        manifest_list: format!("{loc}/metadata/postberg-dv-{snap_id}-{seq}.avro"),
        summary: Summary::from([
            ("operation".to_owned(), "delete".to_owned()),
            ("total-records".to_owned(), total_rec.to_string()),
            ("total-position-deletes".to_owned(), total_pos.to_string()),
            ("total-equality-deletes".to_owned(), "0".to_owned()),
            ("total-delete-files".to_owned(), dv_paths.len().to_string()),
            (
                HEALTH_SMALL_DATA_FILES_PROP.to_owned(),
                small_files.to_string(),
            ),
            (
                HEALTH_PUFFIN_DV_FILES_PROP.to_owned(),
                dv_paths.len().to_string(),
            ),
            (
                HEALTH_DELETE_ROW_RATIO_PROP.to_owned(),
                format_ratio_micros(total_pos, total_rec),
            ),
            (
                HEALTH_UNCLUSTERED_BYTES_PROP.to_owned(),
                unclustered.to_string(),
            ),
        ]),
        schema_id: Some(loaded.metadata.schema_id()),
        first_row_id: None,
        added_rows: None,
    };
    let (mf, mfb) = manifest::encode_manifest(
        &loaded.metadata,
        &snap,
        format!("{loc}/metadata/postberg-dv-{snap_id}-{seq}-p.avro"),
        &dv_entries,
        &[],
        [0x51; 16],
    )
    .unwrap();
    io.put(&mf.manifest_path, &mfb).unwrap();
    let mut empty_alloc = Vec::new();
    manifest::allocate_list(&loaded.metadata, &mut snap, &mut empty_alloc).unwrap();
    let mut list = manifest::decode_list(head, &io.get(&head.manifest_list).unwrap()).unwrap();
    list.push(mf);
    io.put(
        &snap.manifest_list,
        &manifest::encode_list(&snap, &list, [0x52; 16]).unwrap(),
    )
    .unwrap();
    let next = loaded.metadata.with_snapshot(&snap).unwrap();
    cat.commit_table_from_loaded(ident, &loaded, &next, &postberg_opts())
        .unwrap();
}

/// Scans all live rows of an Iceberg v3 table via `goose_iceberg_arrow::scan`,
/// returning sorted `(id, region, amt, _row_id)` tuples with Puffin DVs applied.
fn scan_v3_rows_with_lineage(
    cat: &S3CasCatalog,
    ident: &TableIdent,
) -> Vec<(i64, Option<String>, i64, i64)> {
    let loaded = cat.load_table(ident).unwrap();
    let head = loaded.metadata.current().unwrap();
    let io = cat.store();
    let live = entries(io.as_ref(), &loaded.metadata, head).unwrap();
    let mut projected = loaded.metadata.fields().to_vec();
    projected.extend(lineage_fields());
    let batches = scan(&loaded.metadata, &live, &projected, |p| {
        Ok(io.get(p)?.into())
    })
    .unwrap();

    let mut out = Vec::new();
    for b in batches {
        let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let regs = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        let amts = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        let rids = b
            .column(loaded.metadata.fields().len())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..b.num_rows() {
            let reg = (!regs.is_null(i)).then(|| regs.value(i).to_owned());
            out.push((ids.value(i), reg, amts.value(i), rids.value(i)));
        }
    }
    out.sort();
    out
}

/// Deterministic OCC race injector: on the next `put_if_match`, commits a concurrent
/// Postberg CDC append before delegating the caller's stale-ETag CAS to fail with
/// `PreconditionFailed`, forcing GooseFlow `MAINTAIN` to rebase over the concurrent write.
struct RacingPostbergCdcStore {
    inner: Arc<dyn CasObjectStore>,
    warehouse_uri: String,
    ident: TableIdent,
    arm: AtomicBool,
    next_snap_id: AtomicI64,
    next_ts_ms: AtomicI64,
    race_region: Mutex<Option<String>>,
    race_rows: Mutex<Vec<(i64, i64)>>,
    injected_snap_ids: Mutex<Vec<i64>>,
}

impl RacingPostbergCdcStore {
    fn arm_race(&self, snap_id: i64, ts_ms: i64, region: Option<&str>, rows: &[(i64, i64)]) {
        self.next_snap_id.store(snap_id, Ordering::Release);
        self.next_ts_ms.store(ts_ms, Ordering::Release);
        *self.race_region.lock().unwrap() = region.map(str::to_owned);
        *self.race_rows.lock().unwrap() = rows.to_vec();
        self.arm.store(true, Ordering::Release);
    }
}

impl ObjectIO for RacingPostbergCdcStore {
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

impl CasObjectStore for RacingPostbergCdcStore {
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
        if self.arm.swap(false, Ordering::AcqRel) {
            let raw_cat = S3CasCatalog::new(&self.warehouse_uri, self.inner.clone())?;
            let snap_id = self.next_snap_id.load(Ordering::Acquire);
            let ts_ms = self.next_ts_ms.load(Ordering::Acquire);
            let region = self.race_region.lock().unwrap().clone();
            let rows = self.race_rows.lock().unwrap().clone();
            postberg_append_cdc(
                &raw_cat,
                &self.ident,
                snap_id,
                ts_ms,
                region.as_deref(),
                &rows,
                None,
                "occ-race",
            );
            self.injected_snap_ids.lock().unwrap().push(snap_id);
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

fn load_table_state(wh: &S3CasWarehouse, table: &str) -> TableCatalogState {
    let meta = wh
        .load_table_metadata(table)
        .unwrap()
        .unwrap_or_else(|| panic!("expected Iceberg metadata for `{table}`"));
    catalog_state_from_iceberg_metadata(&meta)
}

/// Always-on deterministic four-repo zero-daemon regression test:
/// 1. Postberg CDC Parquet + Iceberg v3 Puffin Roaring64 DVs + `goose.*` health watermarks
/// 2. `MAINTAIN` out-of-bounds write rejection (ownership fencing + 6 equivalence violations)
/// 3. Concurrent OCC rebase of GooseFlow in-place `MAINTAIN` compaction & expiration against live
///    racing Postberg CDC appends (preserving v3 `_row_id` lineage and concurrent rows)
/// 4. Mixed `[append, replace]` non-pure-append safety guard (single-hop and multi-hop)
/// 5. GooseFlow Incremental (`iceberg_diff`), Affected-Partition (`SnapshotDiff`), compaction
///    `NoOp`, `DelegateRecluster`, and schema-evolution `Full` fallback.
#[test]
fn four_repo_zero_daemon_e2e_postberg_maintain_occ_and_flow_tables() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let base_wh = S3CasWarehouse::local(dir.path(), "lake", "default").unwrap();
    let inner: Arc<dyn CasObjectStore> = base_wh.catalog().store().clone();
    let warehouse_uri = base_wh.catalog().warehouse().to_owned();
    let seed_cat = S3CasCatalog::new(&warehouse_uri, inner.clone()).unwrap();
    let ident = seed_postberg_cdc_table(&seed_cat);

    let racing = Arc::new(RacingPostbergCdcStore {
        inner: inner.clone(),
        warehouse_uri: warehouse_uri.clone(),
        ident: ident.clone(),
        arm: AtomicBool::new(false),
        next_snap_id: AtomicI64::new(0),
        next_ts_ms: AtomicI64::new(0),
        race_region: Mutex::new(None),
        race_rows: Mutex::new(Vec::new()),
        injected_snap_ids: Mutex::new(Vec::new()),
    });
    let race_cat = S3CasCatalog::new(&warehouse_uri, racing.clone()).unwrap();
    let wh = S3CasWarehouse::from_catalog(
        race_cat,
        Namespace::single("default").unwrap(),
        Some("lake".to_owned()),
        BTreeMap::new(),
    );

    // 1. Seed Postberg CDC partitions ('us', 'eu', 'ap', NULL) with exact health watermarks.
    let e_us1 = postberg_append_cdc(
        &seed_cat,
        &ident,
        1,
        10_000,
        Some("us"),
        &[(1, 100), (2, 200)],
        None,
        "us1",
    );
    let _e_eu1 = postberg_append_cdc(
        &seed_cat,
        &ident,
        2,
        20_000,
        Some("eu"),
        &[(3, 150), (4, 300)],
        None,
        "eu1",
    );
    let e_ap1 = postberg_append_cdc(
        &seed_cat,
        &ident,
        3,
        30_000,
        Some("ap"),
        &[(5, 80)],
        None,
        "ap1",
    );
    let _e_null = postberg_append_cdc(
        &seed_cat,
        &ident,
        4,
        40_000,
        None,
        &[(6, 120)],
        None,
        "null1",
    );

    let policy = AutoOptimizePolicy {
        small_file_threshold: 16,
        puffin_dv_file_threshold: 2,
        delete_row_ratio_bps: 2_000,
        unclustered_bytes_threshold: 512 << 20,
        in_place_memory_budget_bytes: 64 << 20,
        min_snapshots_to_keep: 2,
        max_snapshot_age_ms: 15_000,
    };

    // Below thresholds (before retention window expires) -> metadata-only NoOp.
    let meta_s4 = wh.load_table_metadata(POSTBERG_TABLE)?.unwrap();
    let health_s4 = evaluate_table_health_json(&meta_s4, 24_000, &policy)?;
    assert!(health_s4.has_goose_watermarks);
    assert_eq!(health_s4.small_data_files, 4);
    assert_eq!(health_s4.puffin_dv_files, 0);
    assert_eq!(health_s4.delete_row_ratio_bps, 0);
    assert!(matches!(
        plan_auto_optimize(POSTBERG_TABLE, &health_s4, &policy)?,
        AutoOptimizeDecision::NoOp { .. }
    ));

    // Postberg commits Puffin Roaring64 DVs deleting id=2 ('us') and id=5 ('ap') -> 2/6 = 33.33%.
    postberg_commit_puffin_dvs(
        &seed_cat,
        &ident,
        5,
        50_000,
        &[(&e_us1, &[1]), (&e_ap1, &[0])],
    );
    let before_rows = scan_v3_rows_with_lineage(&seed_cat, &ident);
    assert_eq!(
        before_rows,
        vec![
            (1, Some("us".to_owned()), 100, 0),
            (3, Some("eu".to_owned()), 150, 2),
            (4, Some("eu".to_owned()), 300, 3),
            (6, None, 120, 5),
        ]
    );

    let meta_s5 = wh.load_table_metadata(POSTBERG_TABLE)?.unwrap();
    let health_s5 = evaluate_table_health_json(&meta_s5, 55_000, &policy)?;
    assert_eq!(health_s5.puffin_dv_files, 2);
    assert_eq!(health_s5.delete_row_ratio_bps, 3_333);
    match plan_auto_optimize(POSTBERG_TABLE, &health_s5, &policy)? {
        AutoOptimizeDecision::InPlaceMaintain { triggers, .. } => {
            assert!(triggers.contains(&OptimizeTrigger::PuffinDvFiles));
            assert!(triggers.contains(&OptimizeTrigger::DeleteRowRatio));
        }
        other => panic!("expected InPlaceMaintain, got {other:?}"),
    }

    // 2. MAINTAIN out-of-bounds write rejection matrix.
    // 2a. Cross-manager ownership fencing: GooseFlow cannot mutate Postberg-owned table without
    // Override.
    assert!(
        verify_metadata_write_ownership(POSTBERG_TABLE, &meta_s5, None)
            .unwrap_err()
            .to_string()
            .contains("ownership")
    );
    assert!(
        wh.compact_in_place_maintain(POSTBERG_TABLE, &policy, 55_000, None, 2)
            .is_err()
    );
    assert!(
        wh.expire_snapshots_maintain(POSTBERG_TABLE, &policy, 80_000, None, 2)
            .is_err()
    );

    // 2b. Six physical-equivalence contract violations rejected by `verify_maintain_transition`.
    let prior_table = TableMetadata::validate(meta_s5.clone()).unwrap();
    let make_candidate = |op: &str, total_rec: &str, total_pos: &str, added_eq: &str| {
        let mut next = prior_table.json().clone();
        let new_snap = json!({
            "snapshot-id": 99,
            "parent-snapshot-id": 5,
            "sequence-number": 6,
            "timestamp-ms": 56_000,
            "manifest-list": prior_table.current().unwrap().manifest_list,
            "summary": {
                "operation": op,
                "total-records": total_rec,
                "total-position-deletes": total_pos,
                "total-equality-deletes": "0",
                "added-equality-deletes": added_eq,
                "total-delete-files": "0",
                "added-position-deletes": "0",
                "removed-position-deletes": "2"
            },
            "schema-id": 0,
            "first-row-id": prior_table.next_row_id().unwrap_or(0),
            "added-rows": 0
        });
        next["snapshots"].as_array_mut().unwrap().push(new_snap);
        next["current-snapshot-id"] = json!(99);
        next["refs"]["main"]["snapshot-id"] = json!(99);
        next["last-sequence-number"] = json!(6);
        next["last-updated-ms"] = json!(56_000);
        next["snapshot-log"]
            .as_array_mut()
            .unwrap()
            .push(json!({"snapshot-id": 99, "timestamp-ms": 56_000}));
        TableMetadata::validate(next).unwrap()
    };
    // (i) non-replace op
    assert!(
        verify_maintain_transition(&prior_table, &make_candidate("append", "4", "0", "0")).is_err()
    );
    // (ii) logical row injection (+1 live row: 5 vs 4)
    assert!(
        verify_maintain_transition(&prior_table, &make_candidate("replace", "5", "0", "0"))
            .is_err()
    );
    // (iii) logical row silent drop (-1 live row: 3 vs 4)
    assert!(
        verify_maintain_transition(&prior_table, &make_candidate("replace", "3", "0", "0"))
            .is_err()
    );
    // (iv) equality delete injection
    assert!(
        verify_maintain_transition(&prior_table, &make_candidate("replace", "4", "0", "1"))
            .is_err()
    );
    // (v) schema tampering under MAINTAIN
    let mut bad_schema = make_candidate("replace", "4", "0", "0").json().clone();
    bad_schema["schemas"].as_array_mut().unwrap().push(json!({
        "type": "struct",
        "schema-id": 1,
        "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
    }));
    bad_schema["current-schema-id"] = json!(1);
    assert!(
        verify_maintain_transition(&prior_table, &TableMetadata::validate(bad_schema).unwrap())
            .is_err()
    );
    // (vi) property tampering under MAINTAIN (`goose.managed_by` altered)
    let mut bad_prop = make_candidate("replace", "4", "0", "0").json().clone();
    bad_prop["properties"][MANAGED_BY_PROPERTY] = json!("gooseflow");
    assert!(
        verify_maintain_transition(&prior_table, &TableMetadata::validate(bad_prop).unwrap())
            .is_err()
    );
    // Legitimate DV-folding `replace` (6 records - 2 pos deletes == 4 records - 0 pos deletes)
    // passes!
    verify_maintain_transition(&prior_table, &make_candidate("replace", "4", "0", "0"))?;

    // 3. Concurrent OCC rebase: Postberg CDC appends to 'eu' while GooseFlow compacts in-place.
    racing.arm_race(6, 56_000, Some("eu"), &[(7, 450)]);
    let compact_out = wh.compact_in_place_maintain(
        POSTBERG_TABLE,
        &policy,
        60_000,
        Some(&WriteOrigin::Override),
        3,
    )?;
    let (_compact_snap_1, retries, rebased) = match compact_out {
        InPlaceCompactOutcome::Compacted {
            snapshot_id,
            retries,
            rebased_without_rescan,
            ..
        } => (snapshot_id, retries, rebased_without_rescan),
        other => panic!("expected Compacted with OCC rebase, got {other:?}"),
    };
    assert_eq!(retries, 1);
    assert!(
        rebased,
        "expected zero-rescan OCC rebase over Postberg CDC append"
    );
    assert_eq!(*racing.injected_snap_ids.lock().unwrap(), vec![6]);

    // Verify exact logical rows AND preserved v3 `_row_id` lineage + racing Postberg row (id=7)!
    let after_rows = scan_v3_rows_with_lineage(&seed_cat, &ident);
    assert_eq!(
        after_rows,
        vec![
            (1, Some("us".to_owned()), 100, 0),
            (3, Some("eu".to_owned()), 150, 2),
            (4, Some("eu".to_owned()), 300, 3),
            (6, None, 120, 5),
            (7, Some("eu".to_owned()), 450, 6),
        ]
    );
    // Batch 1 compacted one bounded partition group while rebasing over the concurrent 'eu'
    // append (`puffin_dv_files: 2 -> 1`); Batch 2 folds the remaining partition's Puffin DV
    // (`1 -> 0`, `delete_row_ratio_bps == 0`).
    let meta_after_b1 = wh.load_table_metadata(POSTBERG_TABLE)?.unwrap();
    let health_b1 = evaluate_table_health_json(&meta_after_b1, 61_000, &policy)?;
    assert_eq!(health_b1.puffin_dv_files, 1);

    let compact_out_2 = wh.compact_in_place_maintain(
        POSTBERG_TABLE,
        &policy,
        62_000,
        Some(&WriteOrigin::Override),
        3,
    )?;
    let compact_snap_id = match compact_out_2 {
        InPlaceCompactOutcome::Compacted { snapshot_id, .. } => snapshot_id,
        other => panic!("expected Batch 2 Compacted, got {other:?}"),
    };
    let meta_after_compact = wh.load_table_metadata(POSTBERG_TABLE)?.unwrap();
    let health_after = evaluate_table_health_json(&meta_after_compact, 63_000, &policy)?;
    assert_eq!(health_after.puffin_dv_files, 0);
    assert_eq!(health_after.delete_row_ratio_bps, 0);
    assert_eq!(scan_v3_rows_with_lineage(&seed_cat, &ident), after_rows);

    // 4. Verify mixed `[append (snap 6), replace (compact_snap_id)]` is NOT classified pure-append!
    let models = parse_models_sql(
        "CREATE FLOW TABLE clean_orders FRESHNESS = '1s' AS
           SELECT id, region, amt FROM cdc_orders WHERE amt > 0;
         CREATE FLOW TABLE agg_from_clean FRESHNESS = '1s' AS
           SELECT region, COUNT(*) AS cnt, SUM(amt) AS total FROM clean_orders GROUP BY region;
         CREATE FLOW TABLE region_totals FRESHNESS = '1s' AS
           SELECT region, COUNT(*) AS order_cnt, SUM(amt) AS total_amt FROM cdc_orders WHERE amt > 0 GROUP BY region;
         CREATE FLOW TABLE region_ranked FRESHNESS = '1s' AS
           SELECT region, id, amt, ROW_NUMBER() OVER (PARTITION BY region ORDER BY amt DESC, id ASC) AS rn FROM cdc_orders;",
    )?;
    let mixed_catalog = BTreeMap::from([
        (
            POSTBERG_TABLE.to_owned(),
            load_table_state(&wh, POSTBERG_TABLE),
        ),
        (
            "clean_orders".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(100),
                upstream_watermarks: BTreeMap::from([(POSTBERG_TABLE.to_owned(), 5)]),
                schema_columns: vec!["id".into(), "region".into(), "amt".into()],
                ..Default::default()
            },
        ),
        (
            "agg_from_clean".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(101),
                upstream_watermarks: BTreeMap::from([("clean_orders".to_owned(), 100)]),
                schema_columns: vec!["region".into(), "cnt".into(), "total".into()],
                ..Default::default()
            },
        ),
        (
            "region_totals".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(102),
                upstream_watermarks: BTreeMap::from([(POSTBERG_TABLE.to_owned(), 5)]),
                schema_columns: vec!["region".into(), "order_cnt".into(), "total_amt".into()],
                ..Default::default()
            },
        ),
        (
            "region_ranked".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(103),
                upstream_watermarks: BTreeMap::from([(POSTBERG_TABLE.to_owned(), 5)]),
                schema_columns: vec!["region".into(), "id".into(), "amt".into(), "rn".into()],
                ..Default::default()
            },
        ),
    ]);
    let mixed_plan = build_cascade_plan(&[POSTBERG_TABLE], &models, &mixed_catalog)?;
    let clean_w = mixed_plan
        .waves
        .iter()
        .find(|w| w.table == "clean_orders")
        .unwrap();
    assert_eq!(clean_w.mode.mode, CascadeMode::IncrementalDelta);
    assert!(
        !clean_w.pure_append_publish,
        "mixed [append, replace] must NOT use pure_append_publish (iceberg_diff emits -1/+1 pairs)"
    );
    let totals_w = mixed_plan
        .waves
        .iter()
        .find(|w| w.table == "region_totals")
        .unwrap();
    assert_eq!(totals_w.mode.mode, CascadeMode::IncrementalDelta);
    assert!(
        totals_w.algebraic_publish_sql.is_none(),
        "mixed [append, replace] must NOT use algebraic pure-append SQL"
    );
    let ranked_w = mixed_plan
        .waves
        .iter()
        .find(|w| w.table == "region_ranked")
        .unwrap();
    assert!(ranked_w.partition_recompute_eligible);
    assert_eq!(ranked_w.pinned_sources[0].to_snapshot_id, compact_snap_id);

    // 4b. Multi-hop `[replace on upstream clean_orders, planned pure-append]` safety guard!
    let mut multi_hop_catalog = mixed_catalog.clone();
    let agg_hash = mixed_plan
        .waves
        .iter()
        .find(|w| w.table == "agg_from_clean")
        .unwrap()
        .query_hash
        .clone();
    // Advance cdc_orders with a pure append snap 70_000 (parent = compact_snap_id).
    let _e_us2 = postberg_append_cdc(
        &seed_cat,
        &ident,
        70_000,
        70_000,
        Some("us"),
        &[(8, 500)],
        None,
        "us2",
    );
    multi_hop_catalog.insert(
        POSTBERG_TABLE.to_owned(),
        load_table_state(&wh, POSTBERG_TABLE),
    );
    let clean_st = multi_hop_catalog.get_mut("clean_orders").unwrap();
    clean_st.upstream_watermarks = BTreeMap::from([(POSTBERG_TABLE.to_owned(), compact_snap_id)]);
    clean_st.current_snapshot_id = Some(201);
    clean_st.query_hash = Some(clean_w.query_hash.clone());
    clean_st.snapshot_history = vec![
        gooseflow_flock::SnapshotSummaryEntry {
            snapshot_id: 200,
            parent_snapshot_id: None,
            transition: gooseflow_flock::UpstreamTransition::IncrementalDelta,
            estimated_change_pct: 10,
            total_records: 5,
            is_pure_append: true,
        },
        gooseflow_flock::SnapshotSummaryEntry {
            snapshot_id: 201,
            parent_snapshot_id: Some(200),
            transition: gooseflow_flock::UpstreamTransition::CompactionOnly,
            estimated_change_pct: 0,
            total_records: 5,
            is_pure_append: false,
        },
    ];
    let agg_st = multi_hop_catalog.get_mut("agg_from_clean").unwrap();
    agg_st.upstream_watermarks = BTreeMap::from([("clean_orders".to_owned(), 200)]);
    agg_st.query_hash = Some(agg_hash);
    let mh_plan = build_cascade_plan(&[POSTBERG_TABLE], &models, &multi_hop_catalog)?;
    let mh_clean = mh_plan
        .waves
        .iter()
        .find(|w| w.table == "clean_orders")
        .unwrap();
    assert!(
        mh_clean.pure_append_publish,
        "pure append on cdc_orders uses pure_append_publish"
    );
    assert!(mh_clean.pinned_sources[0].use_iceberg_diff);
    assert!(mh_clean.sql.contains("iceberg_diff("));
    let mh_agg = mh_plan
        .waves
        .iter()
        .find(|w| w.table == "agg_from_clean")
        .unwrap();
    assert_eq!(mh_agg.mode.mode, CascadeMode::IncrementalDelta);
    assert!(
        mh_agg.algebraic_publish_sql.is_none(),
        "multi-hop [CompactionOnly on parent, planned pure-append] must NOT use algebraic pure-append SQL"
    );

    // 4c. Single-hop `[replace (compact_snap_id), append (70_000)]` must ALSO refuse pure-append!
    let mut rev_mixed_catalog = multi_hop_catalog.clone();
    rev_mixed_catalog
        .get_mut("clean_orders")
        .unwrap()
        .upstream_watermarks = BTreeMap::from([(POSTBERG_TABLE.to_owned(), 6)]);
    let rev_plan = build_cascade_plan(&[POSTBERG_TABLE], &models, &rev_mixed_catalog)?;
    let rev_clean = rev_plan
        .waves
        .iter()
        .find(|w| w.table == "clean_orders")
        .unwrap();
    assert_eq!(rev_clean.mode.mode, CascadeMode::IncrementalDelta);
    assert!(
        !rev_clean.pure_append_publish,
        "single-hop [replace, append] must NOT use pure_append_publish"
    );

    // 5. Concurrent OCC rebase on `expire_snapshots_maintain` + DelegateRecluster dispatch.
    racing.arm_race(80_000, 90_000, Some("ap"), &[(9, 90)]);
    let exp_out = wh.expire_snapshots_maintain(
        POSTBERG_TABLE,
        &policy,
        100_000,
        Some(&WriteOrigin::Override),
        3,
    )?;
    match exp_out {
        ExpireMaintainOutcome::Expired {
            removed_snapshot_ids,
            retries,
            ..
        } => {
            assert_eq!(retries, 1);
            assert!(!removed_snapshot_ids.is_empty());
            assert!(!removed_snapshot_ids.contains(&80_000));
        }
        other => panic!("expected Expired with OCC rebase, got {other:?}"),
    }

    // Heavy unclustered watermark spike -> DelegateRecluster emits `OPTIMIZE TABLE`.
    let _e_heavy = postberg_append_cdc(
        &seed_cat,
        &ident,
        90_000,
        110_000,
        Some("us"),
        &[(10, 600)],
        Some(600 << 20),
        "heavy",
    );
    let meta_heavy = wh.load_table_metadata(POSTBERG_TABLE)?.unwrap();
    let health_heavy = evaluate_table_health_json(&meta_heavy, 111_000, &policy)?;
    let recluster_sql = match plan_auto_optimize(POSTBERG_TABLE, &health_heavy, &policy)? {
        AutoOptimizeDecision::DelegateRecluster { sql, .. } => sql,
        other => panic!("expected DelegateRecluster, got {other:?}"),
    };
    let exec = InMemoryFlockExecutor::default();
    let job = dispatch_recluster_with_origin(
        &exec,
        POSTBERG_TABLE,
        &recluster_sql,
        JobLimits::default(),
        Some(&WriteOrigin::Override),
    )?;
    assert_eq!(job.state, FlockJobState::Succeeded);
    let submitted_req = exec.submitted.lock().unwrap()[0].clone();
    assert!(
        submitted_req.sql.contains("OPTIMIZE TABLE"),
        "expected OPTIMIZE TABLE delegation SQL"
    );
    assert_eq!(
        serde_json::to_value(&submitted_req).unwrap()["write_origin"],
        json!("override")
    );
    // Verify wire round-trip & invariants across all 3 GooseDB WriteOriginWire variants.
    let round_trip: gooseflow_flock::FlockJobRequest =
        serde_json::from_value(serde_json::to_value(&submitted_req).unwrap()).unwrap();
    let mut ov = round_trip.write_origin.clone().unwrap();
    assert!(ov.is_override());
    assert_eq!(ov.managed_owner(), None);
    assert_ne!(ov, gooseflow_flock::ManagedOrigin::managed("override"));
    ov.managed = "tampered".to_owned();
    assert_eq!(ov, gooseflow_flock::ManagedOrigin::override_origin());
    assert_eq!(
        serde_json::from_value::<gooseflow_flock::ManagedOrigin>(
            serde_json::to_value(&ov).unwrap()
        )
        .unwrap(),
        ov
    );

    let adhoc_job = dispatch_recluster_with_origin(
        &exec,
        POSTBERG_TABLE,
        &recluster_sql,
        JobLimits::default(),
        Some(&WriteOrigin::Adhoc),
    )?;
    assert_eq!(adhoc_job.state, FlockJobState::Succeeded);
    let adhoc_req = exec.submitted.lock().unwrap()[1].clone();
    let adhoc_json = serde_json::to_value(&adhoc_req).unwrap();
    assert_eq!(adhoc_json["write_origin"], json!("adhoc"));
    let adhoc_rt: gooseflow_flock::FlockJobRequest = serde_json::from_value(adhoc_json).unwrap();
    assert!(adhoc_rt.write_origin.as_ref().unwrap().is_adhoc());
    assert_eq!(
        adhoc_rt.write_origin.as_ref().unwrap().managed_owner(),
        None
    );

    let managed_job = dispatch_recluster_with_origin(
        &exec,
        POSTBERG_TABLE,
        &recluster_sql,
        JobLimits::default(),
        Some(&WriteOrigin::managed(MANAGED_BY_POSTBERG)),
    )?;
    assert_eq!(managed_job.state, FlockJobState::Succeeded);
    let managed_req = exec.submitted.lock().unwrap()[2].clone();
    assert_eq!(
        serde_json::to_value(&managed_req).unwrap()["write_origin"],
        json!({"managed": MANAGED_BY_POSTBERG})
    );
    assert_eq!(
        managed_req.write_origin.as_ref().unwrap().managed_owner(),
        Some(MANAGED_BY_POSTBERG)
    );

    assert!(
        serde_json::from_str::<gooseflow_flock::FlockJobRequest>(
            r#"{"sql":"SELECT 1","write_origin":"bogus"}"#
        )
        .is_err(),
        "unsupported write_origin string must fail closed"
    );

    // 6. Pure MAINTAIN compaction -> FlockController takes WakeTier::L1MetadataOnly (0 jobs)
    // and atomically advances `region_ranked` S3-CAS watermarks!
    let ranked_ident =
        TableIdent::new(Namespace::single("default").unwrap(), "region_ranked").unwrap();
    let ranked_loc = seed_cat.default_table_location(&ranked_ident).unwrap();
    let ranked_fields = vec![
        Field::new(1, "region", "string", false),
        Field::new(2, "id", "long", true),
        Field::new(3, "amt", "long", true),
        Field::new(4, "rn", "long", true),
    ];
    let ranked_init = TableMetadata::new(
        3,
        "55555555-6666-4777-8888-999999999999",
        &ranked_loc,
        1_000,
        &ranked_fields,
    )
    .unwrap();
    seed_cat.create_table(&ranked_ident, &ranked_init).unwrap();
    {
        let loaded = seed_cat.load_table(&ranked_ident).unwrap();
        let snap = Snapshot {
            snapshot_id: 500,
            parent_snapshot_id: None,
            sequence_number: 1,
            timestamp_ms: 115_000,
            manifest_list: format!("{ranked_loc}/metadata/snap-500.avro"),
            summary: Summary::from([
                ("operation".to_owned(), "overwrite".to_owned()),
                ("total-records".to_owned(), "0".to_owned()),
            ]),
            schema_id: Some(0),
            first_row_id: Some(0),
            added_rows: Some(0),
        };
        seed_cat
            .store()
            .put(
                &snap.manifest_list,
                &manifest::encode_list(&snap, &[], [0x71; 16]).unwrap(),
            )
            .unwrap();
        let next = loaded.metadata.with_snapshot(&snap).unwrap();
        seed_cat
            .commit_table_from_loaded(
                &ranked_ident,
                &loaded,
                &next,
                &CommitOptions::new().with_write_origin(WriteOrigin::Override),
            )
            .unwrap();
    }
    let single_models = parse_models_sql(
        "CREATE FLOW TABLE region_ranked FRESHNESS = '1s' AS
           SELECT region, id, amt, ROW_NUMBER() OVER (PARTITION BY region ORDER BY amt DESC, id ASC) AS rn FROM cdc_orders;",
    )?;
    let controller = FlockController::new(CascadeOrchestrator {
        executor: InMemoryFlockExecutor::default(),
        tenant_map: TenantPriorityMap::default(),
        workspace_dsl: None,
    })
    .with_warehouse_store(WarehouseStore::S3Cas(Arc::new(wh.clone())));
    let mut cat_state = BTreeMap::from([
        (
            POSTBERG_TABLE.to_owned(),
            load_table_state(&wh, POSTBERG_TABLE),
        ),
        (
            "region_ranked".to_owned(),
            TableCatalogState {
                current_snapshot_id: Some(500),
                upstream_watermarks: BTreeMap::from([(POSTBERG_TABLE.to_owned(), 90_000)]),
                schema_columns: vec!["region".into(), "id".into(), "amt".into(), "rn".into()],
                ..Default::default()
            },
        ),
    ]);
    // Pure compaction via in-place MAINTAIN on small files (`small_file_threshold = 1`).
    let mut small_policy = policy;
    small_policy.small_file_threshold = 1;
    let c2 = wh.compact_in_place_maintain(
        POSTBERG_TABLE,
        &small_policy,
        120_000,
        Some(&WriteOrigin::Override),
        2,
    )?;
    let compacted_snap_id = match c2 {
        InPlaceCompactOutcome::Compacted { snapshot_id, .. } => snapshot_id,
        other => panic!("expected Compacted, got {other:?}"),
    };
    cat_state.insert(
        POSTBERG_TABLE.to_owned(),
        load_table_state(&wh, POSTBERG_TABLE),
    );
    let noop_rep = controller.run_tick(
        1,
        &[POSTBERG_TABLE],
        &single_models,
        &mut cat_state,
        125_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(noop_rep.wake_tier, WakeTier::L1MetadataOnly);
    assert!(noop_rep.executed.is_empty());
    assert!(
        controller
            .orchestrator
            .executor
            .submitted
            .lock()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        load_table_state(&wh, "region_ranked")
            .upstream_watermarks
            .get(POSTBERG_TABLE),
        Some(&compacted_snap_id),
        "S3-CAS persisted watermarks on `region_ranked` must advance to the compaction snapshot"
    );

    // 7. Schema evolution on Postberg CDC source -> safe automatic Full degradation!
    {
        let loaded = seed_cat.load_table(&ident).unwrap();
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
        evo["last-updated-ms"] = json!(130_000);
        seed_cat
            .commit_table_from_loaded(
                &ident,
                &loaded,
                &TableMetadata::validate(evo).unwrap(),
                &postberg_opts(),
            )
            .unwrap();
    }
    let _e_evo = postberg_append_cdc(
        &seed_cat,
        &ident,
        140_000,
        140_000,
        Some("eu"),
        &[(11, 888)],
        None,
        "evo",
    );
    cat_state.insert(
        POSTBERG_TABLE.to_owned(),
        load_table_state(&wh, POSTBERG_TABLE),
    );
    let evo_plan = build_cascade_plan(&[POSTBERG_TABLE], &single_models, &cat_state)?;
    assert_eq!(evo_plan.waves[0].mode.mode, CascadeMode::Full);
    assert!(
        !evo_plan.waves[0].partition_recompute_eligible
            || cat_state[POSTBERG_TABLE].schema_id == Some(1)
    );
    let evo_rep = controller.run_tick(
        2,
        &[POSTBERG_TABLE],
        &single_models,
        &mut cat_state,
        145_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(evo_rep.wake_tier, WakeTier::L3FullRecompute);
    assert_eq!(evo_rep.executed[0].mode, CascadeMode::Full);

    Ok(())
}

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
    matches!(
        stream.read(&mut buf),
        Ok(n) if n > 0
            && std::str::from_utf8(&buf[..n])
                .ok()
                .and_then(|s| s.lines().next())
                .is_some_and(|line| line.starts_with("HTTP/1.") && line.contains(" 200 "))
    )
}

fn spawn_live_goose_serve(goose_bin: &Path, workspace: &Path) -> LiveGooseServer {
    let port = pick_free_port();
    let addr = format!("127.0.0.1:{port}");
    let stderr_path = workspace.parent().unwrap().join("goose-serve.stderr.log");
    let stderr_file = std::fs::File::create(&stderr_path).expect("create stderr log");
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
        .stderr(Stdio::from(stderr_file))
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
            let err = std::fs::read_to_string(&stderr_path).unwrap_or_default();
            panic!("`goose serve` exited early with status {status}\nstderr:\n{err}");
        }
        thread::sleep(Duration::from_millis(100));
    }
    let err = std::fs::read_to_string(&stderr_path).unwrap_or_default();
    panic!(
        "timed out waiting for `goose serve` at {}\nstderr:\n{err}",
        srv.endpoint
    );
}

fn run_sql_on_server(client: &HttpFlockClient, sql: &str) -> usize {
    let rec = client
        .submit_and_wait(&FlockJobRequest {
            sql: sql.to_owned(),
            wait_ms: Some(5_000),
            limits: JobLimits {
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

fn assert_multiset_parity(client: &HttpFlockClient, table: &str, oracle_sql: &str) {
    let extra = run_sql_on_server(
        client,
        &format!("(SELECT * FROM {table}) EXCEPT ALL ({oracle_sql})"),
    );
    let missing = run_sql_on_server(
        client,
        &format!("({oracle_sql}) EXCEPT ALL (SELECT * FROM {table})"),
    );
    assert_eq!(
        (extra, missing),
        (0, 0),
        "live bit-exact parity mismatch for `{table}` vs `{oracle_sql}`"
    );
}

/// Live four-repo zero-daemon E2E test over real `goose serve` (gated on `GOOSE_BIN`):
/// verifies bit-exact SQL parity (`EXCEPT ALL == 0`) across:
/// - Initial `Full` load from Postberg CDC Iceberg v3 table (`'us'`, `'eu'`, `'ap'`, `NULL`)
/// - Pure Postberg CDC append (`iceberg_diff` + `pure_append_publish` + `algebraic_publish_sql`
///   + `AffectedPartitions`)
/// - Postberg Iceberg v3 Puffin Roaring64 DV deletes (`IncrementalDelta` + `AffectedPartitions`)
/// - Concurrent Postberg CDC append racing against GooseFlow in-place `MAINTAIN` compaction (OCC
///   rebase `retries == 1, rebased_without_rescan == true` followed by mixed `[append, replace]`
///   Flow Table tick proving ZERO row duplication!)
/// - Clean `MAINTAIN` compaction -> `WakeTier::L1MetadataOnly` (0 compute jobs)
/// - Live `OPTIMIZE TABLE` delegation to `goose serve` `/api/v1/jobs`.
#[test]
#[ignore = "requires GOOSE_BIN pointing to a live goose binary"]
fn live_four_repo_zero_daemon_e2e_bit_exact_parity() -> Result<()> {
    let goose_bin = require_goose_bin();
    let dir = tempfile::tempdir().unwrap();
    let wh_dir = dir.path().join("warehouse");
    std::fs::create_dir_all(&wh_dir).unwrap();
    let wh_dir = std::fs::canonicalize(&wh_dir).unwrap();
    let goosefile = dir.path().join("Goosefile.toml");
    std::fs::write(
        &goosefile,
        format!(
            "[defaults]\ncatalog = \"lake\"\n\n[catalogs.lake]\ntype = \"iceberg\"\nuri = \"{}\"\nread_only = false\n",
            wh_dir.display()
        ),
    )
    .unwrap();

    let srv = spawn_live_goose_serve(&goose_bin, &goosefile);
    let client = HttpFlockClient::new({
        let mut cfg = FlockClientConfig::new(srv.endpoint.clone());
        cfg.bearer_token = Some("local-test-token".into());
        cfg
    })?;

    let base_wh = S3CasWarehouse::local(&wh_dir, "lake", "default").unwrap();
    let inner: Arc<dyn CasObjectStore> = base_wh.catalog().store().clone();
    let warehouse_uri = base_wh.catalog().warehouse().to_owned();
    let seed_cat = S3CasCatalog::new(&warehouse_uri, inner.clone()).unwrap();
    let ident = seed_postberg_cdc_table(&seed_cat);

    let racing = Arc::new(RacingPostbergCdcStore {
        inner: inner.clone(),
        warehouse_uri: warehouse_uri.clone(),
        ident: ident.clone(),
        arm: AtomicBool::new(false),
        next_snap_id: AtomicI64::new(0),
        next_ts_ms: AtomicI64::new(0),
        race_region: Mutex::new(None),
        race_rows: Mutex::new(Vec::new()),
        injected_snap_ids: Mutex::new(Vec::new()),
    });
    let wh = S3CasWarehouse::from_catalog(
        S3CasCatalog::new(&warehouse_uri, racing.clone()).unwrap(),
        Namespace::single("default").unwrap(),
        Some("lake".to_owned()),
        BTreeMap::new(),
    );

    let _e_us1 = postberg_append_cdc(
        &seed_cat,
        &ident,
        1,
        10_000,
        Some("us"),
        &[(1, 100), (2, 200)],
        None,
        "us1",
    );
    let _e_eu1 = postberg_append_cdc(
        &seed_cat,
        &ident,
        2,
        20_000,
        Some("eu"),
        &[(3, 150), (4, 300)],
        None,
        "eu1",
    );
    let e_ap1 = postberg_append_cdc(
        &seed_cat,
        &ident,
        3,
        30_000,
        Some("ap"),
        &[(5, 80)],
        None,
        "ap1",
    );
    let _e_null = postberg_append_cdc(
        &seed_cat,
        &ident,
        4,
        40_000,
        None,
        &[(6, 120)],
        None,
        "null1",
    );

    let clean_oracle = "SELECT id, region, amt FROM cdc_orders WHERE amt > 0";
    let totals_oracle = "SELECT region, COUNT(*) AS order_cnt, SUM(amt) AS total_amt FROM cdc_orders WHERE amt > 0 GROUP BY region";
    let ranked_oracle = "SELECT region, id, amt, ROW_NUMBER() OVER (PARTITION BY region ORDER BY amt DESC, id ASC) AS rn FROM cdc_orders";
    let models = parse_models_sql(&format!(
        "CREATE FLOW TABLE clean_orders FRESHNESS = '1s' AS {clean_oracle};
         CREATE FLOW TABLE region_totals FRESHNESS = '1s' AS {totals_oracle};
         CREATE FLOW TABLE region_ranked FRESHNESS = '1s' AS {ranked_oracle};"
    ))?;

    let store = gooseflow_flock::loader::load_warehouse_store_from_goosefile(&goosefile)?;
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
        POSTBERG_TABLE.to_owned(),
        load_table_state(&wh, POSTBERG_TABLE),
    )]);
    let assert_all_parity = || {
        assert_multiset_parity(&client, "clean_orders", clean_oracle);
        assert_multiset_parity(&client, "region_totals", totals_oracle);
        assert_multiset_parity(&client, "region_ranked", ranked_oracle);
    };

    // Tick 1: Initial Full materialization.
    let r1 = controller.run_tick(
        1,
        &[POSTBERG_TABLE],
        &models,
        &mut state,
        45_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r1.executed.len(), 3);
    assert!(r1.executed.iter().all(|w| w.mode == CascadeMode::Full));
    assert_all_parity();

    // Tick 2: Pure Postberg CDC append to 'us' -> IncrementalDelta (iceberg_diff) +
    // AffectedPartitions!
    let e_us2 = postberg_append_cdc(
        &seed_cat,
        &ident,
        5,
        50_000,
        Some("us"),
        &[(7, 500)],
        None,
        "us2",
    );
    state.insert(
        POSTBERG_TABLE.to_owned(),
        load_table_state(&wh, POSTBERG_TABLE),
    );
    let r2 = controller.run_tick(
        2,
        &[POSTBERG_TABLE],
        &models,
        &mut state,
        55_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r2.wake_tier, WakeTier::L2Incremental);
    assert_eq!(
        r2.executed
            .iter()
            .find(|w| w.table == "clean_orders")
            .unwrap()
            .mode,
        CascadeMode::IncrementalDelta
    );
    assert_eq!(
        r2.executed
            .iter()
            .find(|w| w.table == "region_totals")
            .unwrap()
            .mode,
        CascadeMode::IncrementalDelta
    );
    assert_eq!(
        r2.executed
            .iter()
            .find(|w| w.table == "region_ranked")
            .unwrap()
            .mode,
        CascadeMode::AffectedPartitions
    );
    assert_all_parity();

    // Tick 3: Postberg Puffin Roaring64 DV deletes on 'us' (id=7) and 'ap' (id=5).
    postberg_commit_puffin_dvs(
        &seed_cat,
        &ident,
        6,
        60_000,
        &[(&e_us2, &[0]), (&e_ap1, &[0])],
    );
    state.insert(
        POSTBERG_TABLE.to_owned(),
        load_table_state(&wh, POSTBERG_TABLE),
    );
    let r3 = controller.run_tick(
        3,
        &[POSTBERG_TABLE],
        &models,
        &mut state,
        65_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r3.wake_tier, WakeTier::L2Incremental);
    assert_eq!(
        r3.executed
            .iter()
            .find(|w| w.table == "region_ranked")
            .unwrap()
            .mode,
        CascadeMode::AffectedPartitions
    );
    assert_all_parity();

    // Tick 4: LIVE concurrent OCC race — Postberg CDC append ('eu') races GooseFlow in-place
    // MAINTAIN compaction; Flow Table tick consumes mixed [append, replace] with ZERO duplication!
    let policy = AutoOptimizePolicy {
        small_file_threshold: 1,
        puffin_dv_file_threshold: 1,
        delete_row_ratio_bps: 100,
        unclustered_bytes_threshold: 512 << 20,
        in_place_memory_budget_bytes: 64 << 20,
        min_snapshots_to_keep: 2,
        max_snapshot_age_ms: 15_000,
    };
    racing.arm_race(7, 70_000, Some("eu"), &[(8, 420)]);
    let comp = wh.compact_in_place_maintain(
        POSTBERG_TABLE,
        &policy,
        75_000,
        Some(&WriteOrigin::Override),
        3,
    )?;
    assert!(matches!(
        comp,
        InPlaceCompactOutcome::Compacted {
            retries: 1,
            rebased_without_rescan: true,
            ..
        }
    ));
    state.insert(
        POSTBERG_TABLE.to_owned(),
        load_table_state(&wh, POSTBERG_TABLE),
    );
    let r4 = controller.run_tick(
        4,
        &[POSTBERG_TABLE],
        &models,
        &mut state,
        80_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r4.wake_tier, WakeTier::L2Incremental);
    assert_eq!(r4.executed.len(), 3);
    assert_eq!(
        r4.executed
            .iter()
            .find(|w| w.table == "clean_orders")
            .unwrap()
            .mode,
        CascadeMode::IncrementalDelta
    );
    assert_eq!(
        r4.executed
            .iter()
            .find(|w| w.table == "region_totals")
            .unwrap()
            .mode,
        CascadeMode::IncrementalDelta
    );
    assert_eq!(
        r4.executed
            .iter()
            .find(|w| w.table == "region_ranked")
            .unwrap()
            .mode,
        CascadeMode::AffectedPartitions
    );
    assert_all_parity();

    // Tick 5: Clean MAINTAIN compaction without concurrent writes -> WakeTier::L1MetadataOnly (0
    // jobs)!
    let comp2 = wh.compact_in_place_maintain(
        POSTBERG_TABLE,
        &policy,
        90_000,
        Some(&WriteOrigin::Override),
        2,
    )?;
    assert!(matches!(comp2, InPlaceCompactOutcome::Compacted { .. }));
    state.insert(
        POSTBERG_TABLE.to_owned(),
        load_table_state(&wh, POSTBERG_TABLE),
    );
    let r5 = controller.run_tick(
        5,
        &[POSTBERG_TABLE],
        &models,
        &mut state,
        95_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r5.wake_tier, WakeTier::L1MetadataOnly);
    assert!(r5.executed.is_empty());
    assert_all_parity();

    // Tick 6: Heavy unclustered watermark -> DelegateRecluster executes live `OPTIMIZE TABLE`
    // directly on `goose serve` `/api/v1/jobs`!
    let _e_heavy = postberg_append_cdc(
        &seed_cat,
        &ident,
        30,
        100_000,
        Some("us"),
        &[(9, 777)],
        Some(600 << 20),
        "heavy",
    );
    let meta_heavy = wh.load_table_metadata(POSTBERG_TABLE)?.unwrap();
    let health_heavy = evaluate_table_health_json(&meta_heavy, 105_000, &policy)?;
    let recluster_sql = match plan_auto_optimize(POSTBERG_TABLE, &health_heavy, &policy)? {
        AutoOptimizeDecision::DelegateRecluster { sql, .. } => sql,
        other => panic!("expected DelegateRecluster, got {other:?}"),
    };
    // Without override, live `goose serve` MUST reject delegated OPTIMIZE on Postberg-owned table!
    let rejected_err = dispatch_recluster(
        &client,
        POSTBERG_TABLE,
        &recluster_sql,
        JobLimits::default(),
    )
    .unwrap_err()
    .to_string();
    assert!(
        rejected_err.contains("ownership conflict") && rejected_err.contains("postberg"),
        "expected live GooseDB ownership rejection without override, got: {rejected_err}"
    );
    // With explicit `WriteOrigin::Override`, live `goose serve` executes `OPTIMIZE TABLE`
    // and commits a genuine `replace` compaction snapshot!
    let opt_job = dispatch_recluster_with_origin(
        &client,
        POSTBERG_TABLE,
        &recluster_sql,
        JobLimits::default(),
        Some(&WriteOrigin::Override),
    )?;
    assert_eq!(opt_job.state, FlockJobState::Succeeded);
    let post_opt_meta = TableMetadata::validate(
        wh.load_table_metadata(POSTBERG_TABLE)?
            .expect("post-optimize metadata"),
    )
    .unwrap();
    let opt_head = post_opt_meta
        .current()
        .expect("post-optimize head snapshot");
    assert_ne!(
        opt_head.snapshot_id, 30,
        "live OPTIMIZE TABLE must commit a new snapshot past snap 30"
    );
    assert_eq!(
        opt_head.summary.get("operation").map(String::as_str),
        Some("replace"),
        "live OPTIMIZE TABLE head snapshot must record `operation = replace`"
    );
    // Verify live Flow Tables remain bit-exact after live `OPTIMIZE TABLE` + next tick!
    state.insert(
        POSTBERG_TABLE.to_owned(),
        load_table_state(&wh, POSTBERG_TABLE),
    );
    let r6 = controller.run_tick(
        6,
        &[POSTBERG_TABLE],
        &models,
        &mut state,
        110_000,
        &FlockControlOptions {
            force_refresh: true,
            ..Default::default()
        },
    )?;
    assert_eq!(r6.wake_tier, WakeTier::L2Incremental);
    assert_all_parity();

    Ok(())
}
