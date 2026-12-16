// Copyright 2026 GooseFlow Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeMap;
use std::time::Duration;

use gooseflow_plan::DynamicTableSpec;
use gooseflow_plan::LogicalPlan;
use gooseflow_plan::MetadataInvalidation;
use gooseflow_plan::PlanError;
use gooseflow_plan::RefreshDecision;
use gooseflow_plan::RefreshMode;
use gooseflow_plan::RefreshPlanner;
use gooseflow_plan::RefreshReason;
use gooseflow_plan::SourceDeltaSummary;
use gooseflow_plan::SourceOperation;
use gooseflow_plan::SourceWatermark;
use gooseflow_plan::UnsupportedOperator;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct AggregateOutput {
    count: u64,
    sum: i128,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct ZSet<T: Ord>(BTreeMap<T, i64>);

impl<T: Ord> ZSet<T> {
    fn new() -> Self {
        Self(BTreeMap::new())
    }

    fn from_iter(items: impl IntoIterator<Item = (T, i64)>) -> Result<Self, &'static str> {
        let mut out = Self::new();
        for (k, w) in items {
            if w == 0 {
                continue;
            }
            match out.0.entry(k) {
                std::collections::btree_map::Entry::Vacant(v) => {
                    v.insert(w);
                }
                std::collections::btree_map::Entry::Occupied(mut o) => {
                    let next = o.get().checked_add(w).ok_or("weight overflow")?;
                    if next == 0 {
                        o.remove();
                    } else {
                        *o.get_mut() = next;
                    }
                }
            }
        }
        Ok(out)
    }

    fn add_assign(&mut self, other: &Self) -> Result<(), &'static str>
    where
        T: Clone,
    {
        for (k, &w) in &other.0 {
            if w == 0 {
                continue;
            }
            match self.0.entry(k.clone()) {
                std::collections::btree_map::Entry::Vacant(v) => {
                    v.insert(w);
                }
                std::collections::btree_map::Entry::Occupied(mut o) => {
                    let next = o.get().checked_add(w).ok_or("weight overflow")?;
                    if next == 0 {
                        o.remove();
                    } else {
                        *o.get_mut() = next;
                    }
                }
            }
        }
        Ok(())
    }

    fn iter(&self) -> impl Iterator<Item = (&T, i64)> {
        self.0.iter().map(|(k, &w)| (k, w))
    }
}

struct LinearAggregateState<K, V, F> {
    measure: F,
    groups: BTreeMap<K, (i64, i128)>,
    _marker: std::marker::PhantomData<V>,
}

impl<K: Ord + Clone, V: Ord, F: Fn(&V) -> i128> LinearAggregateState<K, V, F> {
    fn new(measure: F) -> Self {
        Self {
            measure,
            groups: BTreeMap::new(),
            _marker: std::marker::PhantomData,
        }
    }

    fn step(&mut self, delta: &ZSet<(K, V)>) -> Result<ZSet<(K, AggregateOutput)>, &'static str> {
        let mut touched = std::collections::BTreeSet::new();
        let mut prev_out = BTreeMap::new();
        for ((k, _), _) in delta.iter() {
            if touched.insert(k.clone())
                && let Some(&(cnt, sum)) = self.groups.get(k)
                && cnt > 0
            {
                prev_out.insert(
                    k.clone(),
                    AggregateOutput {
                        count: cnt as u64,
                        sum,
                    },
                );
            }
        }
        for ((k, v), w) in delta.iter() {
            let entry = self.groups.entry(k.clone()).or_insert((0, 0));
            entry.0 += w;
            entry.1 += i128::from(w) * (self.measure)(v);
            if entry.0 == 0 {
                self.groups.remove(k);
            }
        }
        let mut out = Vec::new();
        for k in touched {
            if let Some(old) = prev_out.remove(&k) {
                out.push(((k.clone(), old), -1));
            }
            if let Some(&(cnt, sum)) = self.groups.get(&k)
                && cnt > 0
            {
                out.push((
                    (
                        k,
                        AggregateOutput {
                            count: cnt as u64,
                            sum,
                        },
                    ),
                    1,
                ));
            }
        }
        ZSet::from_iter(out)
    }
}

fn sales_table(query_plan: LogicalPlan) -> DynamicTableSpec {
    DynamicTableSpec {
        name: "totals".into(),
        sources: vec!["sales".into()],
        target_lag: Duration::from_secs(10),
        refresh_mode: RefreshMode::Auto,
        query_plan,
        thresholds: Default::default(),
    }
}

#[test]
fn planned_refreshes_match_full_scan_across_mode_changes() {
    let mut spec = sales_table(LogicalPlan::LinearAggregate(Box::new(LogicalPlan::Scan(
        "sales".into(),
    ))));
    let measure = |amount: &i64| i128::from(*amount);
    let mut state = LinearAggregateState::new(measure);
    let mut target = ZSet::new();
    let mut sales = Vec::new();
    let mut watermark = None;

    for snapshot in 0_i64..300 {
        let base_rows = sales.len() as u64;
        let mut changes = Vec::new();
        let phase = snapshot % 10;
        spec.refresh_mode = match phase {
            7 => RefreshMode::Full,
            8 => RefreshMode::Incremental,
            _ => RefreshMode::Auto,
        };
        let operation = match phase {
            0 => {
                sales = (0..100).map(|i| (i % 5, i + snapshot)).collect();
                if snapshot == 0 {
                    SourceOperation::Append
                } else {
                    SourceOperation::FullOverwrite
                }
            }
            2 | 9 => SourceOperation::Replace,
            3 => {
                let old = sales.remove(0);
                let new = (old.0, -old.1 - 1);
                sales.push(new);
                changes.extend([(old, -1), (new, 1)]);
                SourceOperation::OverwriteWithDeletes
            }
            _ => {
                let copies = if phase == 4 || phase == 8 { 80 } else { 1 };
                let row = (snapshot % 5, snapshot);
                sales.extend(std::iter::repeat_n(row, copies));
                changes.push((row, copies as i64));
                SourceOperation::Append
            }
        };
        let summary = SourceDeltaSummary {
            source_name: "sales".into(),
            from_watermark: watermark,
            to_watermark: SourceWatermark::Snapshot(snapshot),
            metadata_invalidation: None,
            operations: vec![operation],
            base_bytes: 100 << 20,
            total_files: 10,
            touched_files: u64::from(phase == 3),
            base_rows,
            delta_rows: changes.iter().map(|(_, w)| w.unsigned_abs()).sum(),
        };
        match RefreshPlanner::plan(&spec, &[summary]).unwrap() {
            RefreshDecision::Full { .. } => {
                assert!(matches!(phase, 0 | 4 | 7));
                state = LinearAggregateState::new(measure);
                let all = ZSet::from_iter(sales.iter().map(|&row| (row, 1))).unwrap();
                target = state.step(&all).unwrap();
            }
            RefreshDecision::Incremental { .. } => {
                assert!(matches!(phase, 1 | 3 | 5 | 6 | 8));
                let delta = ZSet::from_iter(changes).unwrap();
                target.add_assign(&state.step(&delta).unwrap()).unwrap();
            }
            RefreshDecision::Noop { .. } => assert!(matches!(phase, 2 | 9)),
        }
        watermark = Some(SourceWatermark::Snapshot(snapshot));

        let mut oracle = BTreeMap::<_, AggregateOutput>::new();
        for &(key, amount) in &sales {
            let row = oracle.entry(key).or_default();
            row.count += 1;
            row.sum += i128::from(amount);
        }
        let actual: Vec<_> = target.iter().map(|(&row, w)| (row, w)).collect();
        let expected: Vec<_> = oracle.into_iter().map(|row| (row, 1)).collect();
        assert_eq!(actual, expected, "snapshot {snapshot}");
    }
}

#[test]
fn physical_projection_matches_full_scan_after_compaction() {
    let mut spec = sales_table(LogicalPlan::OpaqueSql {
        sql: "SELECT _file, _pos FROM sales".into(),
        compaction_invariant: false,
    });
    let compacted = SourceDeltaSummary {
        source_name: "sales".into(),
        from_watermark: Some(SourceWatermark::Snapshot(41)),
        to_watermark: SourceWatermark::Snapshot(42),
        operations: vec![SourceOperation::Replace],
        metadata_invalidation: None,
        base_bytes: 100 << 20,
        total_files: 1,
        touched_files: 1,
        base_rows: 1,
        delta_rows: 0,
    };
    let inputs = std::slice::from_ref(&compacted);
    // The same sale was rewritten at a different file and position.
    let before = [("a.parquet", 7, 120)];
    let after = [("b.parquet", 2, 120)];
    let project = |rows: &[(&'static str, i64, i64)]| {
        ZSet::from_iter(rows.iter().map(|&(file, pos, _)| ((file, pos), 1))).unwrap()
    };
    assert_eq!(before[0].2, after[0].2);
    for mode in [RefreshMode::Auto, RefreshMode::Full] {
        spec.refresh_mode = mode;
        let mut target = project(&before);
        let decision = RefreshPlanner::plan(&spec, inputs).unwrap();
        match decision {
            RefreshDecision::Full { .. } => target = project(&after),
            RefreshDecision::Noop { .. } => {}
            RefreshDecision::Incremental { .. } => panic!("opaque SQL requires full execution"),
        }
        assert_eq!(target, ZSet::from_iter([(("b.parquet", 2), 1)]).unwrap());
        assert_eq!(
            decision,
            RefreshDecision::Full {
                reason: RefreshReason::CompactionSensitivePlan
            }
        );
    }
    spec.refresh_mode = RefreshMode::Incremental;
    assert_eq!(
        RefreshPlanner::plan(&spec, inputs),
        Err(PlanError::IncrementalRejected(
            RefreshReason::ExplicitIncrementalRejectedUnsupportedOp(UnsupportedOperator::OpaqueSql)
        ))
    );
}

#[test]
fn empty_source_first_append_schema_change_and_reset_match_full_scan() {
    use SourceWatermark::*;
    let mut spec = sales_table(LogicalPlan::Project(Box::new(LogicalPlan::Scan(
        "sales".into(),
    ))));
    let mut target = ZSet::new();
    let mut watermark = None;
    let mut projected_column = 0;
    // A schema change rebinds the projected column while the data files stay fixed.
    let rows = [[7, 10], [7, 20]];
    let transitions = [
        (Empty, 0),
        (Empty, 0),
        (Snapshot(1), 0),
        (Snapshot(1), 1),
        (Empty, 1),
        (Empty, 1),
    ];
    for (step, (to, column)) in transitions.into_iter().enumerate() {
        let append = watermark == Some(Empty) && to == Snapshot(1);
        let had_rows = watermark == Some(Snapshot(1));
        let visible = if to == Empty { &[][..] } else { &rows[..] };
        spec.refresh_mode = if append {
            RefreshMode::Incremental
        } else {
            RefreshMode::Auto
        };
        let source = SourceDeltaSummary {
            source_name: "sales".into(),
            from_watermark: watermark,
            to_watermark: to,
            operations: if append {
                vec![SourceOperation::Append]
            } else {
                vec![]
            },
            metadata_invalidation: (column != projected_column)
                .then_some(MetadataInvalidation::SchemaBreaking),
            base_bytes: if had_rows { 100 << 20 } else { 0 },
            total_files: u64::from(had_rows),
            touched_files: u64::from(append),
            base_rows: if had_rows { rows.len() as u64 } else { 0 },
            delta_rows: if append { rows.len() as u64 } else { 0 },
        };
        match RefreshPlanner::plan(&spec, &[source]).unwrap() {
            RefreshDecision::Full { .. } => {
                assert!(matches!(step, 0 | 3 | 4));
                target = ZSet::from_iter(visible.iter().map(|row| (row[column], 1))).unwrap();
            }
            RefreshDecision::Incremental { .. } => {
                assert_eq!(step, 2);
                target
                    .add_assign(&ZSet::from_iter([(7, 2)]).unwrap())
                    .unwrap();
            }
            RefreshDecision::Noop { .. } => assert!(matches!(step, 1 | 5)),
        }
        watermark = Some(to);
        projected_column = column;
        let mut oracle = BTreeMap::new();
        for row in visible {
            *oracle.entry(row[column]).or_insert(0) += 1;
        }
        assert_eq!(
            target
                .iter()
                .map(|(&row, w)| (row, w))
                .collect::<BTreeMap<_, _>>(),
            oracle,
            "step {step}"
        );
    }
}
