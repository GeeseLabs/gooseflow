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
use std::fmt::Debug;
use std::time::Duration;

use gooseflow_plan::LogicalPlan::*;
use gooseflow_plan::RefreshDecision::*;
use gooseflow_plan::RefreshReason as Reason;
use gooseflow_plan::SourceOperation::*;
use gooseflow_plan::SourceWatermark::*;
use gooseflow_plan::*;
use serde::Serialize;
use serde::de::DeserializeOwned;

fn table(name: &str, sources: &[&str]) -> DynamicTableSpec {
    DynamicTableSpec {
        name: name.into(),
        sources: sources.iter().map(|s| s.to_string()).collect(),
        target_lag: Duration::from_secs(30),
        refresh_mode: RefreshMode::Auto,
        query_plan: UnionAll(sources.iter().map(|s| Scan(s.to_string())).collect()),
        thresholds: AutoThresholds::default(),
    }
}

fn summary(name: &str) -> SourceDeltaSummary {
    SourceDeltaSummary {
        source_name: name.into(),
        from_watermark: Some(Snapshot(41)),
        to_watermark: Snapshot(42),
        metadata_invalidation: None,
        operations: vec![Append],
        base_bytes: 64 * 1024 * 1024,
        total_files: 100,
        touched_files: 30,
        base_rows: 100,
        delta_rows: 20,
    }
}

fn roundtrip<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: &T) {
    let json = serde_json::to_string(value).unwrap();
    assert_eq!(&serde_json::from_str::<T>(&json).unwrap(), value);
}

fn decide(spec: &DynamicTableSpec, source: &SourceDeltaSummary) -> RefreshDecision {
    let decision = RefreshPlanner::plan(spec, std::slice::from_ref(source)).unwrap();
    roundtrip(&decision);
    decision
}

const WITHIN: RefreshDecision = Incremental {
    reason: Reason::WithinIncrementalThresholds,
};
const NOOP: RefreshDecision = Noop {
    reason: Reason::AllSourcesUnchangedOrReplace,
};

#[test]
fn diamond_is_lexicographic_and_compaction_propagates() {
    let mut tables = [
        table("end", &["right", "left"]),
        table("right", &["root"]),
        table("root", &["base"]),
        table("left", &["root"]),
        table("side", &["base"]),
    ];
    for _ in 0..2 {
        let dag = TableDag::new(&["base"], &tables).unwrap();
        let order = dag.topological_order();
        assert_eq!(
            order.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
            ["root", "left", "right", "end", "side"]
        );
        let mut compacted = summary("base");
        compacted.operations = vec![Replace, Replace];
        compacted.delta_rows = 0;
        let mut lineage = BTreeMap::from([("base", compacted)]);
        for spec in order {
            let inputs = spec
                .sources
                .iter()
                .map(|name| lineage[name.as_str()].clone())
                .collect::<Vec<_>>();
            let decision = RefreshPlanner::plan(spec, &inputs).unwrap();
            assert_eq!(decision, NOOP);
            let mut downstream = summary(&spec.name);
            // Advancing this table's watermark produced no new logical rows.
            if matches!(decision, Noop { .. }) {
                downstream.operations = vec![Replace];
                downstream.delta_rows = 0;
            }
            lineage.insert(&spec.name, downstream);
        }
        tables.reverse();
    }
}

#[test]
fn cycles_report_a_closed_path_without_blocked_consumers() {
    let cycle = [
        table("a", &["b"]),
        table("b", &["c"]),
        table("c", &["d"]),
        table("d", &["b"]),
    ];
    let error = TableDag::new(&[], &cycle).unwrap_err();
    assert_eq!(
        error,
        PlanError::Cycle(vec!["b".into(), "c".into(), "d".into(), "b".into()])
    );
    assert!(error.to_string().contains("b -> c -> d -> b"));
    assert_eq!(
        TableDag::new(&[], &[table("x", &["x"])]).unwrap_err(),
        PlanError::Cycle(vec!["x".into(), "x".into()])
    );
}

#[test]
fn declarations_and_lineage_are_validated_before_noop() {
    let spec = table("view", &["src"]);
    for bases in [["src", "src"], ["src", "view"]] {
        assert_eq!(
            TableDag::new(&bases, std::slice::from_ref(&spec)).unwrap_err(),
            PlanError::DuplicateTable(bases[1].into())
        );
    }
    let missing = PlanError::MissingSource {
        table: "view".into(),
        source: "src".into(),
    };
    assert_eq!(
        TableDag::new(&[], std::slice::from_ref(&spec)).unwrap_err(),
        missing
    );
    assert_eq!(
        TableDag::new(&["src"], &[spec.clone(), spec.clone()]).unwrap_err(),
        PlanError::DuplicateTable("view".into())
    );
    assert_eq!(RefreshPlanner::plan(&spec, &[]), Err(missing));
    let mut changed = summary("src");
    changed.operations.clear();
    assert_eq!(
        RefreshPlanner::plan(&spec, &[changed.clone()]),
        Err(PlanError::MissingOperations("src".into()))
    );
    changed.to_watermark = Snapshot(41);
    changed.delta_rows = 0;
    changed.touched_files = 0;
    assert_eq!(decide(&spec, &changed), NOOP);
    assert_eq!(
        RefreshPlanner::plan(&spec, &[changed.clone(), changed.clone()]),
        Err(PlanError::DuplicateSource("src".into()))
    );
    assert_eq!(
        RefreshPlanner::plan(&spec, &[changed, summary("extra")]),
        Err(PlanError::UnexpectedSource("extra".into()))
    );
    assert_eq!(
        RefreshPlanner::plan(&table("view", &[]), &[]),
        Err(PlanError::NoSources("view".into()))
    );
    assert_eq!(
        RefreshPlanner::plan(&table("view", &["src", "src"]), &[]),
        Err(PlanError::DuplicateSource("src".into()))
    );
    let mut bad = spec;
    bad.query_plan = Window(Box::new(Scan("undeclared".into())));
    assert_eq!(
        RefreshPlanner::plan(&bad, &[]),
        Err(PlanError::MissingSource {
            table: "view".into(),
            source: "undeclared".into()
        })
    );
}

fn unchanged(name: &str, watermark: SourceWatermark) -> SourceDeltaSummary {
    SourceDeltaSummary {
        from_watermark: Some(watermark),
        to_watermark: watermark,
        operations: vec![],
        delta_rows: 0,
        touched_files: 0,
        ..summary(name)
    }
}

#[test]
fn equal_watermarks_reject_data_changes_even_during_invalidation() {
    let spec = table("view", &["src"]);
    let error = PlanError::InvalidLineage("src".into());
    roundtrip(&error);
    for watermark in [Snapshot(42), Empty] {
        for (operations, delta_rows, touched_files) in [
            (vec![Append], 0, 0),
            (vec![OverwriteWithDeletes], 0, 0),
            (vec![Replace], 0, 0),
            (vec![FullOverwrite], 0, 0),
            (vec![ForceFullRefresh], 0, 0),
            (vec![], 1, 0),
            (vec![], 0, 1),
            (vec![Append], 100, 1),
        ] {
            let mut source = SourceDeltaSummary {
                operations,
                delta_rows,
                touched_files,
                ..unchanged("src", watermark)
            };
            for invalidation in [None, Some(MetadataInvalidation::SchemaBreaking)] {
                source.metadata_invalidation = invalidation;
                assert_eq!(
                    RefreshPlanner::plan(&spec, std::slice::from_ref(&source)),
                    Err(error.clone())
                );
            }
        }
    }
}

#[test]
fn metadata_changes_are_independent_of_snapshot_history() {
    let mut spec = table("view", &["src"]);
    for mut source in [
        unchanged("src", Snapshot(42)),
        unchanged("src", Empty),
        summary("src"),
    ] {
        for invalidation in [
            MetadataInvalidation::SchemaBreaking,
            MetadataInvalidation::ForceFullRefresh,
        ] {
            source.metadata_invalidation = Some(invalidation);
            roundtrip(&source);
            let reason = Reason::MetadataInvalidated {
                source: "src".into(),
                invalidation,
            };
            for mode in [RefreshMode::Auto, RefreshMode::Full] {
                spec.refresh_mode = mode;
                assert_eq!(
                    decide(&spec, &source),
                    Full {
                        reason: reason.clone()
                    }
                );
            }
            spec.refresh_mode = RefreshMode::Incremental;
            assert_eq!(
                RefreshPlanner::plan(&spec, std::slice::from_ref(&source)),
                Err(PlanError::IncrementalRejected(reason))
            );
        }
    }
}

#[test]
fn empty_watermark_is_distinct_from_uninitialized_and_snapshot() {
    let mut spec = table("view", &["src"]);
    let mut source = unchanged("src", Empty);
    source.from_watermark = None;
    let mut json = serde_json::to_value(&source).unwrap();
    assert!(json["from_watermark"].is_null());
    assert_eq!(json["to_watermark"], "Empty");
    roundtrip(&source);
    json["to_watermark"] = serde_json::Value::Null;
    assert!(serde_json::from_value::<SourceDeltaSummary>(json).is_err());
    for mode in [
        RefreshMode::Auto,
        RefreshMode::Full,
        RefreshMode::Incremental,
    ] {
        spec.refresh_mode = mode;
        source.from_watermark = None;
        assert_eq!(
            decide(&spec, &source),
            Full {
                reason: Reason::InitialLoad
            }
        );
        source.from_watermark = Some(Empty);
        assert_eq!(decide(&spec, &source), NOOP);
        source.from_watermark = Some(Snapshot(42));
        let reason = Reason::UpstreamForceFullRefresh {
            source: "src".into(),
            operation: ForceFullRefresh,
        };
        if mode == RefreshMode::Incremental {
            assert_eq!(
                RefreshPlanner::plan(&spec, std::slice::from_ref(&source)),
                Err(PlanError::IncrementalRejected(reason))
            );
        } else {
            assert_eq!(decide(&spec, &source), Full { reason });
        }
    }

    spec.refresh_mode = RefreshMode::Auto;
    source.from_watermark = Some(Empty);
    source.to_watermark = Snapshot(1);
    let json = serde_json::to_value(&source).unwrap();
    assert_eq!(json["from_watermark"], "Empty");
    assert_eq!(json["to_watermark"], serde_json::json!({"Snapshot": 1}));
    roundtrip(&source);
    assert_eq!(
        RefreshPlanner::plan(&spec, std::slice::from_ref(&source)),
        Err(PlanError::MissingOperations("src".into()))
    );
    source.operations.push(Append);
    source.base_bytes = 0;
    source.base_rows = 0;
    source.delta_rows = 1;
    assert_eq!(
        decide(&spec, &source),
        Full {
            reason: Reason::BelowMinBaseBytes
        }
    );
    spec.refresh_mode = RefreshMode::Incremental;
    assert_eq!(
        decide(&spec, &source),
        Incremental {
            reason: Reason::ExplicitIncrementalMode
        }
    );
}

#[test]
fn compaction_requires_proof_for_every_opaque_subtree() {
    let mut spec = table("view", &["sales", "other"]);
    let opaque: LogicalPlan = serde_json::from_value(serde_json::json!({
        "OpaqueSql": {"sql": "SELECT _file, _pos FROM sales"}
    }))
    .unwrap();
    assert!(!opaque.is_compaction_invariant());
    spec.query_plan = Window(Box::new(EquiJoin(
        Box::new(Scan("other".into())),
        Box::new(UnionAll(vec![Project(Box::new(opaque))])),
    )));
    assert!(!spec.query_plan.is_compaction_invariant());
    roundtrip(&spec);
    for mode in [RefreshMode::Auto, RefreshMode::Full] {
        spec.refresh_mode = mode;
        let mut inputs = [unchanged("sales", Snapshot(41)), unchanged("other", Empty)];
        assert_eq!(RefreshPlanner::plan(&spec, &inputs), Ok(NOOP));
        inputs[0].to_watermark = Snapshot(42);
        for operations in [vec![Replace], vec![Replace, Append]] {
            inputs[0].operations = operations;
            assert_eq!(
                RefreshPlanner::plan(&spec, &inputs),
                Ok(Full {
                    reason: Reason::CompactionSensitivePlan
                })
            );
        }
    }
}

#[test]
fn nested_operators_and_strict_mode() {
    let mut spec = table("view", &["src"]);
    let source = summary("src");
    let input = Box::new(Scan("src".into()));
    let supported = LinearAggregate(Box::new(EquiJoin(
        Box::new(Project(Box::new(Filter(input.clone())))),
        Box::new(UnionAll(vec![Scan("src".into())])),
    )));
    spec.query_plan = supported.clone();
    roundtrip(&spec);
    assert_eq!(decide(&spec, &source), WITHIN);
    for (node, op) in [
        (Window(input.clone()), UnsupportedOperator::Window),
        (TopK(input.clone()), UnsupportedOperator::TopK),
        (
            NonRetractableAggregate(input),
            UnsupportedOperator::NonRetractableAggregate,
        ),
        (
            OpaqueSql {
                sql: "select * from src".into(),
                compaction_invariant: true,
            },
            UnsupportedOperator::OpaqueSql,
        ),
    ] {
        spec.query_plan = UnionAll(vec![supported.clone(), Project(Box::new(node))]);
        spec.refresh_mode = RefreshMode::Auto;
        roundtrip(&spec);
        assert_eq!(
            decide(&spec, &source),
            Full {
                reason: Reason::UnsupportedOperator(op)
            }
        );
        let mut compact = source.clone();
        compact.operations = vec![Replace];
        compact.delta_rows = 0;
        assert!(spec.query_plan.is_compaction_invariant());
        assert_eq!(decide(&spec, &compact), NOOP);
        spec.refresh_mode = RefreshMode::Incremental;
        let error =
            PlanError::IncrementalRejected(Reason::ExplicitIncrementalRejectedUnsupportedOp(op));
        roundtrip(&error);
        for delta in [source.clone(), compact] {
            assert_eq!(RefreshPlanner::plan(&spec, &[delta]), Err(error.clone()));
        }
    }
}

#[test]
fn unsafe_lineage_always_blocks_strict_incremental() {
    for operation in [FullOverwrite, ForceFullRefresh] {
        let mut spec = table("view", &["a", "b"]);
        let mut b = summary("b");
        b.operations = vec![Replace, operation, Append];
        roundtrip(&b);
        let deltas = [summary("a"), b];
        let reason = Reason::UpstreamForceFullRefresh {
            source: "b".into(),
            operation,
        };
        assert_eq!(
            RefreshPlanner::plan(&spec, &deltas),
            Ok(Full {
                reason: reason.clone()
            })
        );
        spec.refresh_mode = RefreshMode::Incremental;
        assert_eq!(
            RefreshPlanner::plan(&spec, &deltas),
            Err(PlanError::IncrementalRejected(reason))
        );
    }
}

#[test]
fn explicit_modes_and_initialization() {
    let mut spec = table("view", &["src"]);
    let mut source = summary("src");
    source.base_bytes = 0;
    for mode in [
        RefreshMode::Auto,
        RefreshMode::Incremental,
        RefreshMode::Full,
    ] {
        spec.refresh_mode = mode;
        source.operations = vec![Replace];
        source.delta_rows = 0;
        source.from_watermark = Some(Snapshot(41));
        assert_eq!(decide(&spec, &source), NOOP);
        source.from_watermark = None;
        assert_eq!(
            decide(&spec, &source),
            Full {
                reason: Reason::InitialLoad
            }
        );
    }
    source.from_watermark = Some(Snapshot(41));
    source.operations = vec![Append];
    source.delta_rows = 1;
    assert_eq!(
        decide(&spec, &source),
        Full {
            reason: Reason::ExplicitFullMode
        }
    );
    spec.refresh_mode = RefreshMode::Incremental;
    assert_eq!(
        decide(&spec, &source),
        Incremental {
            reason: Reason::ExplicitIncrementalMode
        }
    );
}

#[test]
fn default_cost_boundaries_and_mixed_lineage() {
    let spec = table("view", &["src"]);
    let mut source = summary("src");
    assert_eq!(decide(&spec, &source), WITHIN);
    source.base_bytes -= 1;
    assert_eq!(
        decide(&spec, &source),
        Full {
            reason: Reason::BelowMinBaseBytes
        }
    );
    source.base_bytes += 1;
    source.touched_files += 1;
    let files = Full {
        reason: Reason::TouchedFileRatioExceeded {
            source: "src".into(),
        },
    };
    assert_eq!(decide(&spec, &source), files);
    source.touched_files -= 1;
    source.delta_rows += 1;
    let churn = Full {
        reason: Reason::ChurnRatioExceeded {
            source: "src".into(),
        },
    };
    assert_eq!(decide(&spec, &source), churn);
    source.operations = vec![Replace, Append, OverwriteWithDeletes];
    source.delta_rows = 6;
    assert_eq!(decide(&spec, &source), churn);
    source.delta_rows = 5;
    assert_eq!(decide(&spec, &source), WITHIN);
    source.total_files = 0;
    assert_eq!(decide(&spec, &source), files);
    source.touched_files = 0;
    source.base_rows = 0;
    assert_eq!(decide(&spec, &source), churn);
    source.delta_rows = 0;
    assert_eq!(decide(&spec, &source), WITHIN);
}

#[test]
fn combined_bytes_but_per_source_costs() {
    let mut spec = table("view", &["src", "other"]);
    let mut a = summary("src");
    let mut b = summary("other");
    a.base_bytes /= 2;
    b.base_bytes /= 2;
    b.touched_files = 100;
    b.operations = vec![Replace];
    b.delta_rows = 0;
    let mut inputs = [a, b];
    assert_eq!(RefreshPlanner::plan(&spec, &inputs), Ok(WITHIN));
    inputs[1].operations.push(Append);
    let expected = Full {
        reason: Reason::TouchedFileRatioExceeded {
            source: "other".into(),
        },
    };
    assert_eq!(RefreshPlanner::plan(&spec, &inputs), Ok(expected.clone()));
    inputs.reverse();
    assert_eq!(RefreshPlanner::plan(&spec, &inputs), Ok(expected));
    spec.thresholds.max_touched_file_bps = 10_000;
    assert_eq!(RefreshPlanner::plan(&spec, &inputs), Ok(WITHIN));
}

#[test]
fn thresholds_are_validated_during_deserialization() {
    let mut json = serde_json::to_value(table("view", &["src"])).unwrap();
    for field in [
        "max_touched_file_bps",
        "max_append_churn_bps",
        "max_merge_on_read_churn_bps",
    ] {
        for invalid in [-1, 10_001, 65_535] {
            json["thresholds"][field] = invalid.into();
            assert!(serde_json::from_value::<AutoThresholds>(json["thresholds"].clone()).is_err());
            assert!(serde_json::from_value::<DynamicTableSpec>(json.clone()).is_err());
        }
        json["thresholds"][field] = 10_000.into();
    }
    let spec = serde_json::from_value::<DynamicTableSpec>(json).unwrap();
    roundtrip(&spec);
}

#[test]
fn invalid_thresholds_preempt_all_planning_shortcuts() {
    let mut spec = table("view", &["src"]);
    let mut initial = summary("src");
    initial.from_watermark = None;
    let mut compacted = summary("src");
    compacted.operations = vec![Replace];
    let mut forced = summary("src");
    forced.operations = vec![ForceFullRefresh];
    let append = summary("src");
    let defaults = AutoThresholds::default();
    for thresholds in [
        AutoThresholds {
            max_touched_file_bps: 10_001,
            ..defaults
        },
        AutoThresholds {
            max_append_churn_bps: 10_001,
            ..defaults
        },
        AutoThresholds {
            max_merge_on_read_churn_bps: u16::MAX,
            ..defaults
        },
    ] {
        spec.thresholds = thresholds;
        assert_eq!(
            TableDag::new(&["src"], std::slice::from_ref(&spec)).unwrap_err(),
            PlanError::InvalidThresholds
        );
        for mode in [
            RefreshMode::Auto,
            RefreshMode::Full,
            RefreshMode::Incremental,
        ] {
            spec.refresh_mode = mode;
            for source in [&initial, &compacted, &forced, &append] {
                assert_eq!(
                    RefreshPlanner::plan(&spec, std::slice::from_ref(source)),
                    Err(PlanError::InvalidThresholds),
                    "{mode:?} {source:?}"
                );
            }
        }
    }
}

#[test]
fn exact_cost_limits_across_the_u64_range() {
    let mut spec = table("view", &["src"]);
    let mut source = summary("src");
    for (changed, total, limit_bps, exceeded) in [
        (9_007_199_254_740_992, 18_014_398_509_481_984, 5_000, false),
        (9_007_199_254_740_993, 18_014_398_509_481_984, 5_000, true),
        (u64::MAX / 2, u64::MAX, 5_000, false),
        (u64::MAX / 2 + 1, u64::MAX, 5_000, true),
        (u64::MAX, u64::MAX, 10_000, false),
        (u64::MAX, u64::MAX - 1, 10_000, true),
        (0, u64::MAX, 0, false),
        (1, u64::MAX, 0, true),
    ] {
        spec.thresholds.max_touched_file_bps = limit_bps;
        spec.thresholds.max_append_churn_bps = limit_bps;
        source.total_files = total;
        source.base_rows = total;
        source.touched_files = changed;
        source.delta_rows = 0;
        let expected = |reason| if exceeded { Full { reason } } else { WITHIN };
        assert_eq!(
            decide(&spec, &source),
            expected(Reason::TouchedFileRatioExceeded {
                source: "src".into()
            })
        );
        source.touched_files = 0;
        source.delta_rows = changed;
        assert_eq!(
            decide(&spec, &source),
            expected(Reason::ChurnRatioExceeded {
                source: "src".into()
            })
        );
    }
}
