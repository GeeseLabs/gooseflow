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

use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_spec::Field;
use goose_iceberg_spec::TableMetadata;
use gooseflow_flock::AutoOptimizeDecision;
use gooseflow_flock::AutoOptimizePolicy;
use gooseflow_flock::HEALTH_DELETE_ROW_RATIO_PROP;
use gooseflow_flock::HEALTH_PUFFIN_DV_FILES_PROP;
use gooseflow_flock::HEALTH_SMALL_DATA_FILES_PROP;
use gooseflow_flock::HEALTH_UNCLUSTERED_BYTES_PROP;
use gooseflow_flock::OptimizeTrigger;
use gooseflow_flock::S3CasWarehouse;
use gooseflow_flock::SMALL_DATA_FILE_BYTES;
use gooseflow_flock::evaluate_table_health_json;
use gooseflow_flock::parse_ratio_to_bps;
use gooseflow_flock::plan_auto_optimize;
use serde_json::Value;
use serde_json::json;

fn base_meta(snaps: Vec<Value>, head: Option<i64>, last_seq: u64, refs: Option<Value>) -> Value {
    let mut m = TableMetadata::new(
        2,
        "11111111-2222-4333-8444-555555555555",
        "memory://lake/wh/public/orders",
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap()
    .json()
    .clone();
    m["last-sequence-number"] = json!(last_seq);
    m["snapshots"] = json!(snaps);
    if let Some(h) = head {
        m["current-snapshot-id"] = json!(h);
    }
    if let Some(r) = refs {
        m["refs"] = r;
    } else {
        m.as_object_mut().unwrap().remove("refs");
    }
    m
}

fn snap(id: i64, parent: Option<i64>, seq: u64, ts: i64, summary: Value) -> Value {
    let mut obj = json!({
        "snapshot-id": id,
        "sequence-number": seq,
        "timestamp-ms": ts,
        "manifest-list": format!("memory://lake/wh/public/orders/metadata/snap-{id}.avro"),
        "summary": summary
    });
    if let Some(p) = parent {
        obj["parent-snapshot-id"] = json!(p);
    }
    obj
}

#[test]
fn ratio_and_policy_validation_handle_exact_boundaries() {
    assert_eq!(parse_ratio_to_bps("0").unwrap(), 0);
    assert_eq!(parse_ratio_to_bps("0.25").unwrap(), 2_500);
    assert_eq!(parse_ratio_to_bps("0.19995").unwrap(), 2_000);
    assert_eq!(parse_ratio_to_bps("0.19994").unwrap(), 1_999);
    assert_eq!(parse_ratio_to_bps("1.000000").unwrap(), 10_000);
    for bad in [
        "",
        "-0.1",
        "+0.1",
        "00.5",
        "01.0",
        "1.000001",
        "9999999999999999999999",
        "0.",
        "nan",
    ] {
        assert!(parse_ratio_to_bps(bad).is_err(), "expected err for `{bad}`");
    }
    let bad_ratio = AutoOptimizePolicy {
        delete_row_ratio_bps: 10_001,
        ..Default::default()
    };
    let bad_budget = AutoOptimizePolicy {
        in_place_memory_budget_bytes: 0,
        ..Default::default()
    };
    let bad_keep = AutoOptimizePolicy {
        min_snapshots_to_keep: 0,
        ..Default::default()
    };
    assert!(bad_ratio.validate().is_err());
    assert!(bad_budget.validate().is_err());
    assert!(bad_keep.validate().is_err());
}

#[test]
fn evaluator_respects_iceberg_branch_retention_clock_boundaries_and_fail_closed_checks() {
    let policy = AutoOptimizePolicy {
        small_file_threshold: 10,
        puffin_dv_file_threshold: 4,
        delete_row_ratio_bps: 2_000,
        unclustered_bytes_threshold: 100 << 20,
        in_place_memory_budget_bytes: 256 << 20,
        min_snapshots_to_keep: 2,
        max_snapshot_age_ms: 10_000,
    };

    // Multi-branch inheritance + rolled-back orphan: main rolled back to 3 (3->2->1),
    // branch `release` inherits min_keep=2 on (5->4->1), orphan 6 has high seq (old -> expirable),
    // orphan 7 is at exact boundary age==10_000 (retained), orphan 8 is future ts (retained).
    let meta = base_meta(
        vec![
            snap(1, None, 1, 1_000, json!({"operation": "append"})),
            snap(2, Some(1), 2, 2_000, json!({"operation": "append"})),
            snap(
                3,
                Some(2),
                3,
                95_000,
                json!({
                    "operation": "append",
                    HEALTH_SMALL_DATA_FILES_PROP: "3",
                    HEALTH_PUFFIN_DV_FILES_PROP: "1",
                    HEALTH_DELETE_ROW_RATIO_PROP: "0.050000",
                    HEALTH_UNCLUSTERED_BYTES_PROP: "1048576"
                }),
            ),
            snap(4, Some(1), 4, 3_000, json!({"operation": "append"})),
            snap(5, Some(4), 5, 4_000, json!({"operation": "append"})),
            snap(6, Some(3), 6, 5_000, json!({"operation": "append"})),
            snap(7, Some(3), 7, 90_000, json!({"operation": "append"})),
            snap(8, Some(3), 8, 105_000, json!({"operation": "append"})),
        ],
        Some(3),
        8,
        Some(json!({
            "main": {"snapshot-id": 3, "type": "branch"},
            "release": {"snapshot-id": 5, "type": "branch"}
        })),
    );
    let h = evaluate_table_health_json(&meta, 100_000, &policy).unwrap();
    assert!(h.has_goose_watermarks);
    // Retained: main {3,2}, release {5,4}, age<=10_000 {7}, future {8}; expirable: {1, 6}.
    assert_eq!(h.expirable_snapshot_ids, vec![1, 6]);
    assert!(matches!(
        plan_auto_optimize("lake.public.orders", &h, &policy).unwrap(),
        AutoOptimizeDecision::ExpireSnapshots { expire_snapshot_ids, .. }
            if expire_snapshot_ids == vec![1, 6]
    ));

    // Negative clock, cyclic ancestry, malformed refs, and "+5" summary integers fail closed.
    assert!(evaluate_table_health_json(&meta, -1, &policy).is_err());
    let mut bad_refs = meta.clone();
    bad_refs["refs"] = json!([]);
    assert!(evaluate_table_health_json(&bad_refs, 100_000, &policy).is_err());
    let bad_plus = base_meta(
        vec![snap(
            1,
            None,
            1,
            10,
            json!({"operation": "append", HEALTH_SMALL_DATA_FILES_PROP: "+5"}),
        )],
        Some(1),
        1,
        None,
    );
    assert!(evaluate_table_health_json(&bad_plus, 100, &policy).is_err());
    let cyclic = base_meta(
        vec![snap(1, Some(1), 1, 10, json!({"operation": "append"}))],
        Some(1),
        1,
        None,
    );
    assert!(evaluate_table_health_json(&cyclic, 100, &policy).is_err());
}

#[test]
fn planner_routes_tiers_fallback_and_sql_relation_validation() {
    let policy = AutoOptimizePolicy {
        small_file_threshold: 0, // disabled
        puffin_dv_file_threshold: 4,
        delete_row_ratio_bps: 2_000,
        unclustered_bytes_threshold: 100 << 20,
        in_place_memory_budget_bytes: 256 << 20,
        min_snapshots_to_keep: 2,
        max_snapshot_age_ms: 10_000,
    };
    let std_meta = base_meta(
        vec![snap(
            10,
            None,
            1,
            99_000,
            json!({
                "operation": "overwrite",
                "total-delete-files": "5",
                "total-position-deletes": "250",
                "total-records": "1000"
            }),
        )],
        Some(10),
        1,
        None,
    );
    let mut h = evaluate_table_health_json(&std_meta, 100_000, &policy).unwrap();
    assert!(!h.has_goose_watermarks && h.puffin_dv_files == 5 && h.delete_row_ratio_bps == 2_500);
    // SmallFiles disabled (threshold=0), unclustered below threshold -> estimated_bytes stays 0.
    h.small_data_files = 999;
    h.unclustered_bytes = 50 << 20;
    assert!(matches!(
        plan_auto_optimize("lake.public.orders", &h, &policy).unwrap(),
        AutoOptimizeDecision::InPlaceMaintain { triggers, estimated_bytes: 0, .. }
            if triggers == vec![OptimizeTrigger::PuffinDvFiles, OptimizeTrigger::DeleteRowRatio]
    ));
    // Recluster above budget -> DelegateRecluster with trimmed/quoted SQL relation.
    h.unclustered_bytes = (256 << 20) + 1;
    assert!(matches!(
        plan_auto_optimize(" lake.public.select ", &h, &policy).unwrap(),
        AutoOptimizeDecision::DelegateRecluster { sql, .. }
            if sql == "OPTIMIZE TABLE lake.public.\"select\""
    ));
    for bad_rel in ["", ".", "lake..orders", ".orders", "orders.", "a\nb"] {
        assert!(
            plan_auto_optimize(bad_rel, &h, &policy).is_err(),
            "bad `{bad_rel}`"
        );
    }
}

#[test]
fn warehouse_evaluate_health_validates_upfront_and_reads_metadata_only() {
    let dir = tempfile::tempdir().unwrap();
    let wh = S3CasWarehouse::local(dir.path(), "lake", "public").unwrap();
    let ns = Namespace::single("public").unwrap();
    wh.catalog().create_namespace(&ns, BTreeMap::new()).unwrap();
    let ident = TableIdent::new(ns, "events").unwrap();
    let loc = wh.catalog().default_table_location(&ident).unwrap();
    let init = TableMetadata::new(
        3,
        "11111111-2222-4333-8444-555555555555",
        &loc,
        1_000,
        &[Field::new(1, "id", "long", true)],
    )
    .unwrap();
    wh.catalog().create_table(&ident, &init).unwrap();

    let policy = AutoOptimizePolicy::default();
    assert!(
        wh.evaluate_health("lake.public.missing", -1, &policy)
            .is_err()
    );
    assert!(
        wh.evaluate_health("lake.public.missing", 5_000, &policy)
            .unwrap()
            .is_none()
    );
    let h = wh
        .evaluate_health("lake.public.events", 5_000, &policy)
        .unwrap()
        .unwrap();
    assert!(matches!(
        plan_auto_optimize("lake.public.events", &h, &policy).unwrap(),
        AutoOptimizeDecision::NoOp { .. }
    ));
}

#[test]
fn v2_zero_puffin_watermark_does_not_mask_delete_files_and_recluster_always_delegates() {
    let policy = AutoOptimizePolicy {
        small_file_threshold: 10,
        puffin_dv_file_threshold: 3,
        delete_row_ratio_bps: 2_000,
        unclustered_bytes_threshold: 100 << 20,
        in_place_memory_budget_bytes: 256 << 20,
        min_snapshots_to_keep: 1,
        max_snapshot_age_ms: 10_000,
    };
    // v2 table where a writer emitted `"goose.puffin_dv_files": "0"` while 5 v2 delete files exist.
    let v2_meta = base_meta(
        vec![snap(
            1,
            None,
            1,
            99_000,
            json!({
                "operation": "replace",
                "total-delete-files": "5",
                "total-position-deletes": "50",
                "total-records": "1000",
                HEALTH_PUFFIN_DV_FILES_PROP: "0",
                HEALTH_UNCLUSTERED_BYTES_PROP: (150u64 << 20).to_string()
            }),
        )],
        Some(1),
        1,
        None,
    );
    let h = evaluate_table_health_json(&v2_meta, 100_000, &policy).unwrap();
    assert_eq!(
        h.puffin_dv_files, 5,
        "v2 total-delete-files must not be masked by goose.puffin_dv_files=0"
    );
    // Unclustered bytes (150 MiB) >= threshold (100 MiB) MUST delegate even when <= budget (256
    // MiB) because unsorted in-place binpack never reduces unclustered_bytes.
    assert!(matches!(
        plan_auto_optimize("lake.public.orders", &h, &policy).unwrap(),
        AutoOptimizeDecision::DelegateRecluster { unclustered_bytes, .. }
            if unclustered_bytes == (150 << 20)
    ));
}

#[test]
fn standard_iceberg_summary_fallback_and_goose_fast_path_threshold_matrix() {
    let policy = AutoOptimizePolicy {
        small_file_threshold: 4,
        puffin_dv_file_threshold: 3,
        delete_row_ratio_bps: 2_000,
        unclustered_bytes_threshold: 100 << 20,
        in_place_memory_budget_bytes: 256 << 20,
        min_snapshots_to_keep: 1,
        max_snapshot_age_ms: 10_000,
    };

    // Matrix over pure standard Apache Iceberg summaries (ZERO `goose.*` keys):
    // (total_data_files, total_files_size, expected_small_files, should_trigger_small)
    let target = SMALL_DATA_FILE_BYTES;
    for (files, bytes, expected_small, expect_trigger) in [
        (0u64, 0u64, 0u64, false),
        (3, 3 * 1024, 0, false),   // below small_file_threshold (3 < 4)
        (4, 4 * target, 0, false), // exact 64 MiB avg -> not small
        (4, 4 * target + 1_048_576, 0, false), // > 64 MiB avg -> not small
        (4, 4 * target - 1, 4, true), // (4*64MiB - 1)/4 == 64MiB - 1 < 64 MiB -> small!
        (4, 0, 4, true),           // 4 zero-byte files -> small!
        (20, 20 * (2 << 20), 20, true), // 20 files @ 2 MiB avg -> small!
    ] {
        let meta = base_meta(
            vec![snap(
                1,
                None,
                1,
                99_000,
                json!({
                    "operation": "append",
                    "total-data-files": files.to_string(),
                    "total-files-size": bytes.to_string(),
                    "total-records": "1000"
                }),
            )],
            Some(1),
            1,
            None,
        );
        let h = evaluate_table_health_json(&meta, 100_000, &policy).unwrap();
        assert!(!h.has_goose_watermarks);
        assert_eq!(
            h.small_data_files, expected_small,
            "files={files}, bytes={bytes}"
        );
        let decision = plan_auto_optimize("lake.public.events", &h, &policy).unwrap();
        if expect_trigger {
            assert!(
                matches!(
                    decision,
                    AutoOptimizeDecision::InPlaceMaintain { ref triggers, .. }
                        if triggers == &[OptimizeTrigger::SmallFiles]
                ),
                "expected SmallFiles trigger for files={files}, bytes={bytes}, got {decision:?}"
            );
        } else {
            assert!(
                matches!(decision, AutoOptimizeDecision::NoOp { .. }),
                "expected NoOp for files={files}, bytes={bytes}, got {decision:?}"
            );
        }
    }

    // Combined standard Spark/Flink commit with small data files, delete files, and
    // position + equality deletes (plus clamping when overlapping deletes exceed total-records).
    let combined_std = base_meta(
        vec![snap(
            2,
            None,
            1,
            99_000,
            json!({
                "operation": "overwrite",
                "total-data-files": "6",
                "total-files-size": (6u64 << 20).to_string(),
                "total-delete-files": "4",
                "total-position-deletes": "150",
                "total-equality-deletes": "100",
                "total-records": "1000"
            }),
        )],
        Some(2),
        1,
        None,
    );
    let h_comb = evaluate_table_health_json(&combined_std, 100_000, &policy).unwrap();
    assert!(!h_comb.has_goose_watermarks);
    assert_eq!(h_comb.small_data_files, 6);
    assert_eq!(h_comb.puffin_dv_files, 4);
    assert_eq!(h_comb.delete_row_ratio_bps, 2_500);
    assert!(matches!(
        plan_auto_optimize("lake.public.events", &h_comb, &policy).unwrap(),
        AutoOptimizeDecision::InPlaceMaintain { triggers, .. }
            if triggers == vec![
                OptimizeTrigger::SmallFiles,
                OptimizeTrigger::PuffinDvFiles,
                OptimizeTrigger::DeleteRowRatio,
            ]
    ));

    let clamped_std = base_meta(
        vec![snap(
            3,
            None,
            1,
            99_000,
            json!({
                "operation": "overwrite",
                "total-position-deletes": "800",
                "total-equality-deletes": "500",
                "total-records": "1000"
            }),
        )],
        Some(3),
        1,
        None,
    );
    assert_eq!(
        evaluate_table_health_json(&clamped_std, 100_000, &policy)
            .unwrap()
            .delete_row_ratio_bps,
        10_000
    );

    // Fast-path `goose.small_data_files` hint takes exact precedence over average file size.
    let fast_path = base_meta(
        vec![snap(
            4,
            None,
            1,
            99_000,
            json!({
                "operation": "append",
                "total-data-files": "10",
                "total-files-size": "10240",
                "total-records": "100",
                HEALTH_SMALL_DATA_FILES_PROP: "1"
            }),
        )],
        Some(4),
        1,
        None,
    );
    let h_fast = evaluate_table_health_json(&fast_path, 100_000, &policy).unwrap();
    assert!(h_fast.has_goose_watermarks);
    assert_eq!(h_fast.small_data_files, 1);
    assert!(matches!(
        plan_auto_optimize("lake.public.events", &h_fast, &policy).unwrap(),
        AutoOptimizeDecision::NoOp { .. }
    ));

    // Malformed standard summary integers fail closed.
    for (key, bad_val) in [
        ("total-data-files", "+4"),
        ("total-data-files", "-1"),
        ("total-files-size", "abc"),
        ("total-files-size", "9999999999999999999999999999"),
    ] {
        let bad = base_meta(
            vec![snap(
                5,
                None,
                1,
                99_000,
                json!({
                    "operation": "append",
                    key: bad_val,
                    "total-records": "10"
                }),
            )],
            Some(5),
            1,
            None,
        );
        assert!(
            evaluate_table_health_json(&bad, 100_000, &policy).is_err(),
            "expected error for {key}={bad_val}"
        );
    }
}
