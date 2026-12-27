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
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use anyhow::Result as AnyResult;
use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::ConditionalWrite;
use goose_iceberg_catalog::MANAGED_BY_POSTBERG;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::S3CasCatalog;
use goose_iceberg_catalog::VersionedObject;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::Summary;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::manifest;
use gooseflow_flock::AutoOptimizePolicy;
use gooseflow_flock::ExpireMaintainOutcome;
use gooseflow_flock::InMemoryFlockExecutor;
use gooseflow_flock::JobLimits;
use gooseflow_flock::S3CasWarehouse;
use gooseflow_flock::dispatch_recluster;
use gooseflow_flock::verify_maintain_transition;
use serde_json::json;

struct ConcurrentAppendOnFirstCas {
    inner: Arc<dyn CasObjectStore>,
    warehouse: String,
    ident: TableIdent,
    inject_once: AtomicBool,
    always_conflict: AtomicBool,
    cas_calls: AtomicUsize,
    injected_snap_id: Mutex<Option<i64>>,
}

impl ObjectIO for ConcurrentAppendOnFirstCas {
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

impl CasObjectStore for ConcurrentAppendOnFirstCas {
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
        self.cas_calls.fetch_add(1, Ordering::AcqRel);
        if self.always_conflict.load(Ordering::Acquire) {
            return Ok(ConditionalWrite::PreconditionFailed);
        }
        if self.inject_once.swap(false, Ordering::AcqRel) {
            let raw_cat = S3CasCatalog::new(&self.warehouse, self.inner.clone())?;
            let loaded = raw_cat.load_table(&self.ident)?;
            let next_id = loaded.metadata.current().map_or(1, |s| s.snapshot_id + 1);
            let next = with_snap(
                self.inner.as_ref(),
                &loaded.metadata,
                next_id,
                "append",
                99_000,
                10,
                ("50", "0"),
                None,
            );
            let opts =
                CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG));
            raw_cat.commit_table_from_loaded(&self.ident, &loaded, &next, &opts)?;
            *self.injected_snap_id.lock().unwrap() = Some(next_id);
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

#[expect(clippy::too_many_arguments, reason = "compact test fixture builder")]
fn with_snap(
    io: &dyn ObjectIO,
    prior: &TableMetadata,
    snap_id: i64,
    op: &str,
    ts_ms: i64,
    added_rows: u64,
    totals: (&str, &str),
    data_entry: Option<Entry>,
) -> TableMetadata {
    let (total_records, total_pos_deletes) = totals;
    let seq = prior.json()["last-sequence-number"].as_u64().unwrap_or(0) + 1;
    let loc = prior.json()["location"].as_str().unwrap();
    let list_path = format!("{loc}/metadata/snap-{snap_id}-seq-{seq}.avro");
    let summary = Summary::from([
        ("operation".to_owned(), op.to_owned()),
        ("total-records".to_owned(), total_records.to_owned()),
        (
            "total-position-deletes".to_owned(),
            total_pos_deletes.to_owned(),
        ),
    ]);
    let mut snap = Snapshot {
        snapshot_id: snap_id,
        parent_snapshot_id: prior.current().map(|s| s.snapshot_id),
        sequence_number: seq,
        timestamp_ms: ts_ms,
        manifest_list: list_path.clone(),
        summary,
        schema_id: Some(prior.schema_id()),
        first_row_id: prior.next_row_id(),
        added_rows: Some(added_rows),
    };
    let mut manifests = Vec::new();
    if let Some(mut entry) = data_entry {
        entry.snapshot = snap_id;
        entry.sequence = seq;
        entry.file_sequence = seq;
        let m_path = format!("{loc}/metadata/m-{snap_id}-{seq}.avro");
        let (mf, m_bytes) =
            manifest::encode_manifest(prior, &snap, m_path.clone(), &[entry], &[], [1; 16])
                .unwrap();
        io.put(&m_path, &m_bytes).unwrap();
        manifests.push(mf);
        snap.first_row_id = None;
        snap.added_rows = None;
        manifest::allocate_list(prior, &mut snap, &mut manifests).unwrap();
    }
    let list_bytes = manifest::encode_list(&snap, &manifests, [2; 16]).unwrap();
    io.put(&list_path, &list_bytes).unwrap();
    prior.with_snapshot(&snap).unwrap()
}

#[test]
fn maintain_contract_allows_real_v3_replace_and_blocks_all_bypasses() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns, "t").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();
    let init = TableMetadata::new(
        3,
        "22222222-3333-4444-8555-666666666666",
        &loc,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap();
    wh.catalog().create_table(&ident, &init).unwrap();
    let io = wh.catalog().store().as_ref();

    // Commit real v3 data manifest (100 rows, 20 pos-deletes).
    let d1 = Entry {
        content: 0,
        path: format!("{loc}/data/0001.parquet"),
        count: 100,
        size: 4096,
        ..Entry::default()
    };
    let loaded0 = wh.catalog().load_table(&ident).unwrap();
    let s1 = with_snap(
        io,
        &loaded0.metadata,
        1,
        "append",
        2_000,
        100,
        ("100", "20"),
        Some(d1),
    );
    let loaded1 = wh
        .catalog()
        .commit_table_from_loaded(&ident, &loaded0, &s1, &CommitOptions::new())
        .unwrap();

    // Real v3 Puffin DV-fold replace (80 live rows written via encode_manifest + allocate_list)
    // must pass BOTH verify_maintain_transition AND S3CasCatalog::commit_table_from_loaded!
    let d2 = Entry {
        content: 0,
        path: format!("{loc}/data/0002.parquet"),
        count: 80,
        size: 3072,
        ..Entry::default()
    };
    let dv_fold = with_snap(
        io,
        &loaded1.metadata,
        2,
        "replace",
        3_000,
        80,
        ("80", "0"),
        Some(d2),
    );
    verify_maintain_transition(&loaded1.metadata, &dv_fold).unwrap();
    let mut wrong_removed = dv_fold.json().clone();
    wrong_removed["snapshots"][1]["summary"]["removed-position-deletes"] = json!("1");
    assert!(
        verify_maintain_transition(
            &loaded1.metadata,
            &TableMetadata::validate(wrong_removed).unwrap()
        )
        .is_err(),
        "inconsistent removed-position-deletes (20 - 1 + 0 != 0) must be rejected"
    );
    wh.catalog()
        .commit_table_from_loaded(&ident, &loaded1, &dv_fold, &CommitOptions::new())
        .unwrap();

    // Pure binpack replace (100 - 20 == 100 - 20) also passes.
    let binpack = with_snap(io, &s1, 12, "replace", 3_000, 100, ("100", "20"), None);
    verify_maintain_transition(&s1, &binpack).unwrap();

    // Reject append, overwrite, live-row drop, live-row add, delete increase, and over-allocation.
    for bad in [
        with_snap(io, &s1, 3, "append", 3_000, 0, ("100", "20"), None),
        with_snap(io, &s1, 4, "overwrite", 3_000, 0, ("100", "20"), None),
        with_snap(io, &s1, 5, "replace", 3_000, 79, ("79", "0"), None),
        with_snap(io, &s1, 6, "replace", 3_000, 81, ("81", "0"), None),
        with_snap(io, &s1, 7, "replace", 3_000, 100, ("105", "25"), None),
        with_snap(io, &s1, 8, "replace", 3_000, 101, ("100", "20"), None),
    ] {
        assert!(verify_maintain_transition(&s1, &bad).is_err());
    }

    // Reject in-place mutation of retained snapshot (P0-2).
    let mut mutated_snap = s1.json().clone();
    mutated_snap["snapshots"][0]["summary"]["total-records"] = json!("0");
    assert!(
        verify_maintain_transition(&s1, &TableMetadata::validate(mutated_snap).unwrap()).is_err()
    );

    // Reject arbitrary table property tampering (P0-3).
    let mut bad_prop = binpack.json().clone();
    bad_prop["properties"]["gooseflow.paused"] = json!("true");
    assert!(verify_maintain_transition(&s1, &TableMetadata::validate(bad_prop).unwrap()).is_err());

    // Reject omitted total-records and omitted total-position-deletes (P0-4).
    let mut omit_total = binpack.json().clone();
    omit_total["snapshots"][1]["summary"]
        .as_object_mut()
        .unwrap()
        .remove("total-records");
    assert!(
        verify_maintain_transition(&s1, &TableMetadata::validate(omit_total).unwrap()).is_err()
    );

    let mut omit_pos = dv_fold.json().clone();
    omit_pos["snapshots"][1]["summary"]
        .as_object_mut()
        .unwrap()
        .remove("total-position-deletes");
    assert!(verify_maintain_transition(&s1, &TableMetadata::validate(omit_pos).unwrap()).is_err());

    // Reject main ref retention stripping (P1-2).
    let mut strip_main = binpack.json().clone();
    strip_main["refs"]["main"]["min-snapshots-to-keep"] = json!(1);
    assert!(
        verify_maintain_transition(&s1, &TableMetadata::validate(strip_main).unwrap()).is_err()
    );
}

#[test]
fn expire_snapshots_maintain_rebases_prunes_snapshot_log_and_enforces_ownership() {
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
        "55555555-6666-4777-8888-999999999999",
        &loc,
        10_000,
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

    let postberg_opts =
        CommitOptions::new().with_write_origin(WriteOrigin::managed(MANAGED_BY_POSTBERG));
    let mut loaded = local_wh.catalog().load_table(&ident).unwrap();
    for step in 1..=4i64 {
        let next = with_snap(
            local_wh.catalog().store().as_ref(),
            &loaded.metadata,
            step,
            "append",
            step * 10_000,
            10,
            (&(step * 10).to_string(), "0"),
            None,
        );
        loaded = local_wh
            .catalog()
            .commit_table_from_loaded(&ident, &loaded, &next, &postberg_opts)
            .unwrap();
    }

    let racing_store = Arc::new(ConcurrentAppendOnFirstCas {
        inner: local_wh.catalog().store().clone(),
        warehouse: local_wh.warehouse().to_owned(),
        ident: ident.clone(),
        inject_once: AtomicBool::new(false),
        always_conflict: AtomicBool::new(false),
        cas_calls: AtomicUsize::new(0),
        injected_snap_id: Mutex::new(None),
    });
    let catalog = S3CasCatalog::new(local_wh.warehouse(), racing_store.clone()).unwrap();
    let wh = S3CasWarehouse::from_catalog(catalog, ns, Some("lake".to_owned()), BTreeMap::new());
    let policy = AutoOptimizePolicy {
        min_snapshots_to_keep: 2,
        max_snapshot_age_ms: 15_000,
        ..Default::default()
    };

    // Unauthorized origin fails fast even when 0 snapshots are expirable (P2-1).
    assert!(
        wh.expire_snapshots_maintain("lake.public.orders", &policy, 45_000, None, 2)
            .is_err()
    );

    // Retry exhaustion produces exact OCC retries error (P1-4).
    racing_store.always_conflict.store(true, Ordering::Release);
    let err = wh
        .expire_snapshots_maintain(
            "lake.public.orders",
            &policy,
            100_000,
            Some(&WriteOrigin::Override),
            1,
        )
        .unwrap_err();
    assert!(err.to_string().contains("exceeded 1 OCC retries"), "{err}");
    racing_store.always_conflict.store(false, Ordering::Release);

    // Explicit Override rebases across a real concurrent Postberg append (snap 5), prunes
    // snapshot-log.
    racing_store.inject_once.store(true, Ordering::Release);
    racing_store.cas_calls.store(0, Ordering::Release);
    let out = wh
        .expire_snapshots_maintain(
            "lake.public.orders",
            &policy,
            100_000,
            Some(&WriteOrigin::Override),
            2,
        )
        .unwrap();
    assert_eq!(*racing_store.injected_snap_id.lock().unwrap(), Some(5));
    assert_eq!(racing_store.cas_calls.load(Ordering::Acquire), 2);
    assert!(matches!(
        out,
        ExpireMaintainOutcome::Expired { removed_snapshot_ids, retries: 1, .. }
            if removed_snapshot_ids == vec![1, 2, 3]
    ));
    let final_tbl = wh.catalog().load_table(&ident).unwrap();
    assert_eq!(
        final_tbl.metadata.json()["properties"][MANAGED_BY_PROPERTY],
        MANAGED_BY_POSTBERG
    );
    assert_eq!(
        final_tbl
            .metadata
            .snapshots()
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        vec![4, 5]
    );
    let log_ids: Vec<i64> = final_tbl.metadata.json()["snapshot-log"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["snapshot-id"].as_i64().unwrap())
        .collect();
    assert_eq!(log_ids, vec![4, 5]);
    assert_eq!(
        wh.expire_snapshots_maintain(
            "lake.public.orders",
            &policy,
            100_000,
            Some(&WriteOrigin::Override),
            1
        )
        .unwrap(),
        ExpireMaintainOutcome::NoOp
    );
}

#[test]
fn dispatch_recluster_blocks_injections_comments_and_target_mismatches() {
    let exec = InMemoryFlockExecutor::default();
    for bad in [
        "DROP TABLE lake.public.orders",
        "OPTIMIZE TABLE lake.public.other",
        "OPTIMIZE TABLE lake.public.orders; DROP TABLE x",
        "OPTIMIZE TABLE lake.public.orders -- comment",
        "OPTIMIZE TABLE lake.public.orders /* comment */",
        "OPTIMIZE TABLE lake.public.orders WHERE 1=1",
        "OPTIMIZE TABLE lake.public.orders;;",
        "OPTIMIZE TABLE lake.public.orders\u{2028}DROP TABLE x",
    ] {
        assert!(
            dispatch_recluster(&exec, "lake.public.orders", bad, JobLimits::default()).is_err(),
            "expected rejection for `{bad}`"
        );
    }
    let job = dispatch_recluster(
        &exec,
        "lake.public.orders",
        "OPTIMIZE TABLE lake.public.orders;",
        JobLimits::default(),
    )
    .unwrap();
    assert_eq!(job.state, gooseflow_flock::FlockJobState::Succeeded);
    assert_eq!(exec.submitted.lock().unwrap().len(), 1);
}

#[test]
fn expire_preserves_live_snapshot_log_after_rollback_and_lineage_prunes_metadata_log() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns, "rolled").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();

    let mut init_json = TableMetadata::new(
        3,
        "22222222-3333-4444-8555-666666666666",
        &loc,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap()
    .json()
    .clone();
    init_json["properties"]["write.metadata.previous-versions-max"] = json!("2");
    wh.catalog()
        .create_table(&ident, &TableMetadata::validate(init_json).unwrap())
        .unwrap();

    let opts = CommitOptions::new();
    let mut loaded = wh.catalog().load_table(&ident).unwrap();
    for step in 1..=3i64 {
        let next = with_snap(
            wh.catalog().store().as_ref(),
            &loaded.metadata,
            step,
            "append",
            step * 10_000,
            10,
            (&(step * 10).to_string(), "0"),
            None,
        );
        loaded = wh
            .catalog()
            .commit_table_from_loaded(&ident, &loaded, &next, &opts)
            .unwrap();
    }
    // Simulate a rolled-back orphan snapshot 4 followed by rollback entry back to snapshot 3:
    // snapshot-log is [1, 2, 3, 4, 3]. Expiring orphan 4 (old) while keeping [2, 3] MUST retain
    // `[2, 3, 3]` rather than wiping `2, 3` via `rposition + drain`.
    let with_orphan = with_snap(
        wh.catalog().store().as_ref(),
        &loaded.metadata,
        4,
        "append",
        5_000,
        10,
        ("40", "0"),
        None,
    );
    let mut rolled_json = with_orphan.json().clone();
    rolled_json["current-snapshot-id"] = json!(3);
    rolled_json["refs"] = json!({"main": {"snapshot-id": 3, "type": "branch"}});
    rolled_json["snapshot-log"]
        .as_array_mut()
        .unwrap()
        .push(json!({"timestamp-ms": 35_000, "snapshot-id": 3}));
    let rolled_meta = TableMetadata::validate(rolled_json).unwrap();
    wh.catalog()
        .commit_table_from_loaded(&ident, &loaded, &rolled_meta, &opts)
        .unwrap();

    let policy = AutoOptimizePolicy {
        min_snapshots_to_keep: 2,
        max_snapshot_age_ms: 10_000,
        ..Default::default()
    };
    let out = wh
        .expire_snapshots_maintain("lake.public.rolled", &policy, 100_000, None, 1)
        .unwrap();
    assert!(matches!(
        out,
        ExpireMaintainOutcome::Expired { removed_snapshot_ids, .. }
            if removed_snapshot_ids == vec![1, 4]
    ));
    let after = wh.catalog().load_table(&ident).unwrap();
    let log_ids: Vec<i64> = after.metadata.json()["snapshot-log"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["snapshot-id"].as_i64().unwrap())
        .collect();
    assert_eq!(
        log_ids,
        vec![2, 3, 3],
        "rollback snapshot-log must retain live snapshot 2 & 3 entries before expired orphan 4"
    );
}
