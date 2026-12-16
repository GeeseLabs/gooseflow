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

use serde::Deserialize;
use serde::Serialize;

use crate::DynamicTableSpec;
use crate::PlanError;
use crate::RefreshMode;
use crate::UnsupportedOperator;

const BASIS_POINTS: u16 = 10_000;

/// Inclusive AUTO limits in whole basis points (10,000 = 100%).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawThresholds")]
pub struct AutoThresholds {
    pub min_base_bytes: u64,
    pub max_touched_file_bps: u16,
    pub max_append_churn_bps: u16,
    pub max_merge_on_read_churn_bps: u16,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawThresholds {
    min_base_bytes: u64,
    max_touched_file_bps: u16,
    max_append_churn_bps: u16,
    max_merge_on_read_churn_bps: u16,
}

impl TryFrom<RawThresholds> for AutoThresholds {
    type Error = PlanError;

    fn try_from(raw: RawThresholds) -> Result<Self, Self::Error> {
        let thresholds = Self {
            min_base_bytes: raw.min_base_bytes,
            max_touched_file_bps: raw.max_touched_file_bps,
            max_append_churn_bps: raw.max_append_churn_bps,
            max_merge_on_read_churn_bps: raw.max_merge_on_read_churn_bps,
        };
        thresholds.validate()?;
        Ok(thresholds)
    }
}

impl Default for AutoThresholds {
    fn default() -> Self {
        Self {
            min_base_bytes: 64 * 1024 * 1024,
            max_touched_file_bps: 3_000,
            max_append_churn_bps: 2_000,
            max_merge_on_read_churn_bps: 500,
        }
    }
}

/// An initialized source can have no current snapshot, even after a successful refresh.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum SourceWatermark {
    Empty,
    Snapshot(i64),
}

/// A reason to rebuild independently of the data snapshot history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetadataInvalidation {
    SchemaBreaking,
    /// Other metadata changes whose effect on the result cannot be ruled out.
    ForceFullRefresh,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SourceOperation {
    Append,
    OverwriteWithDeletes,
    Replace,
    FullOverwrite,
    /// Extractor fallback for other unsafe transitions such as non-linear ancestry.
    ForceFullRefresh,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceDeltaSummary {
    pub source_name: String,
    /// None means this source has never been consumed. Some(Empty) is initialized.
    pub from_watermark: Option<SourceWatermark>,
    pub to_watermark: SourceWatermark,
    /// Equal watermarks require an empty history, zero touched files and zero row churn.
    pub operations: Vec<SourceOperation>,
    /// Extractors must check metadata even when the current snapshot did not change.
    pub metadata_invalidation: Option<MetadataInvalidation>,
    pub base_bytes: u64,
    pub total_files: u64,
    pub touched_files: u64,
    pub base_rows: u64,
    /// Absolute row churn, including both insertions and retractions.
    pub delta_rows: u64,
}

impl SourceDeltaSummary {
    fn validate_lineage(&self) -> Result<(), PlanError> {
        let Some(from) = self.from_watermark else {
            return Ok(());
        };
        if from == self.to_watermark {
            if !self.operations.is_empty() || self.delta_rows > 0 || self.touched_files > 0 {
                return Err(PlanError::InvalidLineage(self.source_name.clone()));
            }
        } else if self.to_watermark != SourceWatermark::Empty && self.operations.is_empty() {
            return Err(PlanError::MissingOperations(self.source_name.clone()));
        }
        Ok(())
    }

    /// Used only after ruling out initialization, invalidations and resets to Empty.
    fn has_logical_changes(&self) -> bool {
        self.operations
            .iter()
            .any(|op| *op != SourceOperation::Replace)
    }

    fn force_full(&self) -> Option<RefreshReason> {
        // Losing the current snapshot has no destination snapshot operation to report.
        if matches!(self.from_watermark, Some(SourceWatermark::Snapshot(_)))
            && self.to_watermark == SourceWatermark::Empty
        {
            return Some(RefreshReason::UpstreamForceFullRefresh {
                source: self.source_name.clone(),
                operation: SourceOperation::ForceFullRefresh,
            });
        }
        if let Some(invalidation) = self.metadata_invalidation {
            return Some(RefreshReason::MetadataInvalidated {
                source: self.source_name.clone(),
                invalidation,
            });
        }
        let &operation = self.operations.iter().find(|op| {
            matches!(
                op,
                SourceOperation::FullOverwrite | SourceOperation::ForceFullRefresh
            )
        })?;
        Some(RefreshReason::UpstreamForceFullRefresh {
            source: self.source_name.clone(),
            operation,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RefreshReason {
    AllSourcesUnchangedOrReplace,
    CompactionSensitivePlan,
    MetadataInvalidated {
        source: String,
        invalidation: MetadataInvalidation,
    },
    ExplicitFullMode,
    ExplicitIncrementalMode,
    ExplicitIncrementalRejectedUnsupportedOp(UnsupportedOperator),
    UnsupportedOperator(UnsupportedOperator),
    UpstreamForceFullRefresh {
        source: String,
        operation: SourceOperation,
    },
    InitialLoad,
    BelowMinBaseBytes,
    TouchedFileRatioExceeded {
        source: String,
    },
    ChurnRatioExceeded {
        source: String,
    },
    WithinIncrementalThresholds,
    /// Selected by `AUTO` when only one legal candidate satisfies the hard `memory_credit_bytes`
    /// constraint while `static_v1` would have preferred the infeasible candidate.
    MemoryCreditConstrained,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RefreshDecision {
    Noop { reason: RefreshReason },
    Incremental { reason: RefreshReason },
    Full { reason: RefreshReason },
}

/// Separation of mandatory/explicit legal-mode resolution from `AUTO` `static_v1` cost selection
/// (RFC-0002 §4.2), allowing the execution engine to apply hard memory credit filtering to legal
/// candidates before `static_v1` thresholds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RefreshCandidates {
    Mandatory(RefreshDecision),
    AutoChoice {
        static_v1_preferred: RefreshDecision,
    },
}

pub struct RefreshPlanner;

impl RefreshPlanner {
    /// Validate thresholds in all modes and require one lineage summary per declared dependency.
    /// Strict mode rejects unsafe transitions before the NOOP shortcut.
    /// An initial materialization always needs a full base scan.
    pub fn plan(
        spec: &DynamicTableSpec,
        source_deltas: &[SourceDeltaSummary],
    ) -> Result<RefreshDecision, PlanError> {
        match Self::plan_candidates(spec, source_deltas)? {
            RefreshCandidates::Mandatory(decision)
            | RefreshCandidates::AutoChoice {
                static_v1_preferred: decision,
            } => Ok(decision),
        }
    }

    /// Resolve mandatory decisions and legal execution candidates before applying `AUTO` cost
    /// thresholds so hard memory credit filtering runs strictly ahead of `static_v1`.
    pub fn plan_candidates(
        spec: &DynamicTableSpec,
        source_deltas: &[SourceDeltaSummary],
    ) -> Result<RefreshCandidates, PlanError> {
        use RefreshCandidates::*;
        use RefreshDecision::*;
        use RefreshReason::*;

        let unsupported = spec.inspect()?;
        let sources = validate_sources(spec, source_deltas)?;
        if spec.refresh_mode == RefreshMode::Incremental
            && let Some(op) = unsupported
        {
            return Err(PlanError::IncrementalRejected(
                ExplicitIncrementalRejectedUnsupportedOp(op),
            ));
        }
        if let Some(reason) = sources.iter().find_map(|source| source.force_full()) {
            if spec.refresh_mode == RefreshMode::Incremental {
                return Err(PlanError::IncrementalRejected(reason));
            }
            return Ok(Mandatory(Full { reason }));
        }
        if sources
            .iter()
            .any(|source| source.operations.contains(&SourceOperation::Replace))
            && !spec.query_plan.is_compaction_invariant()
        {
            return Ok(Mandatory(Full {
                reason: CompactionSensitivePlan,
            }));
        }
        if sources.iter().any(|source| source.from_watermark.is_none()) {
            return Ok(Mandatory(Full {
                reason: InitialLoad,
            }));
        }
        if !sources.iter().any(|source| source.has_logical_changes()) {
            return Ok(Mandatory(Noop {
                reason: AllSourcesUnchangedOrReplace,
            }));
        }
        if spec.refresh_mode == RefreshMode::Full {
            return Ok(Mandatory(Full {
                reason: ExplicitFullMode,
            }));
        }
        if let Some(op) = unsupported {
            return Ok(Mandatory(Full {
                reason: UnsupportedOperator(op),
            }));
        }
        if spec.refresh_mode == RefreshMode::Incremental {
            return Ok(Mandatory(Incremental {
                reason: ExplicitIncrementalMode,
            }));
        }

        Ok(AutoChoice {
            static_v1_preferred: spec.thresholds.decide(&sources),
        })
    }
}

/// Match by name so costs and diagnostics are independent of summary ordering.
fn validate_sources<'a>(
    spec: &DynamicTableSpec,
    deltas: &'a [SourceDeltaSummary],
) -> Result<Vec<&'a SourceDeltaSummary>, PlanError> {
    let mut slots: BTreeMap<_, _> = spec
        .sources
        .iter()
        .map(|name| (name.as_str(), None))
        .collect();
    for delta in deltas {
        let slot = slots
            .get_mut(delta.source_name.as_str())
            .ok_or_else(|| PlanError::UnexpectedSource(delta.source_name.clone()))?;
        if slot.replace(delta).is_some() {
            return Err(PlanError::DuplicateSource(delta.source_name.clone()));
        }
    }
    slots
        .into_iter()
        .map(|(name, slot)| {
            let source = slot.ok_or_else(|| spec.missing(name))?;
            source.validate_lineage()?;
            Ok(source)
        })
        .collect()
}

impl AutoThresholds {
    pub fn validate(&self) -> Result<(), PlanError> {
        if self.max_touched_file_bps > BASIS_POINTS
            || self.max_append_churn_bps > BASIS_POINTS
            || self.max_merge_on_read_churn_bps > BASIS_POINTS
        {
            return Err(PlanError::InvalidThresholds);
        }
        Ok(())
    }

    fn decide(self, sources: &[&SourceDeltaSummary]) -> RefreshDecision {
        use RefreshDecision::*;
        use RefreshReason::*;

        let bytes = sources
            .iter()
            .fold(0_u64, |sum, s| sum.saturating_add(s.base_bytes));
        if bytes < self.min_base_bytes {
            return Full {
                reason: BelowMinBaseBytes,
            };
        }
        for source in sources.iter().filter(|s| s.has_logical_changes()) {
            if exceeds(
                source.touched_files,
                source.total_files,
                self.max_touched_file_bps,
            ) {
                return Full {
                    reason: TouchedFileRatioExceeded {
                        source: source.source_name.clone(),
                    },
                };
            }
            let churn_limit = if source
                .operations
                .contains(&SourceOperation::OverwriteWithDeletes)
            {
                self.max_merge_on_read_churn_bps
            } else {
                self.max_append_churn_bps
            };
            if exceeds(source.delta_rows, source.base_rows, churn_limit) {
                return Full {
                    reason: ChurnRatioExceeded {
                        source: source.source_name.clone(),
                    },
                };
            }
        }
        Incremental {
            reason: WithinIncrementalThresholds,
        }
    }
}

fn exceeds(changed: u64, total: u64, limit_bps: u16) -> bool {
    // Both products fit in 80 bits. With total == 0 only positive changes exceed the limit.
    u128::from(changed) * u128::from(BASIS_POINTS) > u128::from(total) * u128::from(limit_bps)
}
