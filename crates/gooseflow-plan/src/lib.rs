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

//! Dynamic Table dependencies and refresh planning over Iceberg lineage summaries.

mod dag;
mod refresh;
pub mod sim;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::fmt;
use std::time::Duration;

pub use dag::TableDag;
pub use refresh::*;
use serde::Deserialize;
use serde::Serialize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DynamicTableSpec {
    pub name: String,
    /// Unique direct dependencies, including any sources hidden inside opaque SQL.
    pub sources: Vec<String>,
    pub target_lag: Duration,
    pub refresh_mode: RefreshMode,
    pub query_plan: LogicalPlan,
    #[serde(default)]
    pub thresholds: AutoThresholds,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RefreshMode {
    Auto,
    Incremental,
    Full,
}

/// Operator tree for deterministic queries over the declared sources.
///
/// Structured operators depend only on logical user rows, including deterministic
/// tie-breaking for windows and top-k. Represent layout-dependent expressions
/// such as Iceberg's `_file` and `_pos` with [`Self::OpaqueSql`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LogicalPlan {
    Scan(String),
    Filter(Box<Self>),
    Project(Box<Self>),
    UnionAll(Vec<Self>),
    EquiJoin(Box<Self>, Box<Self>),
    LinearAggregate(Box<Self>),
    Window(Box<Self>),
    TopK(Box<Self>),
    NonRetractableAggregate(Box<Self>),
    OpaqueSql {
        sql: String,
        /// Set only when the caller has proved that rewriting files preserves
        /// the exact output multiset. This does not imply incremental support.
        #[serde(default)]
        compaction_invariant: bool,
    },
}

impl LogicalPlan {
    /// A physical rewrite can be skipped only if every subtree preserves its result.
    pub fn is_compaction_invariant(&self) -> bool {
        self.nodes().all(|node| match node {
            Self::OpaqueSql {
                compaction_invariant,
                ..
            } => *compaction_invariant,
            _ => true,
        })
    }

    /// Preorder traversal shared by capability checks and scan validation.
    fn nodes(&self) -> impl Iterator<Item = &Self> {
        use LogicalPlan::*;
        let mut pending = vec![self];
        std::iter::from_fn(move || {
            let node = pending.pop()?;
            match node {
                Scan(_) | OpaqueSql { .. } => {}
                Filter(input)
                | Project(input)
                | LinearAggregate(input)
                | Window(input)
                | TopK(input)
                | NonRetractableAggregate(input) => pending.push(input),
                UnionAll(inputs) => pending.extend(inputs.iter().rev()),
                EquiJoin(left, right) => {
                    pending.push(right);
                    pending.push(left);
                }
            }
            Some(node)
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum UnsupportedOperator {
    Window,
    TopK,
    NonRetractableAggregate,
    OpaqueSql,
}

impl DynamicTableSpec {
    /// Validate thresholds in every mode and all scans, even beneath an unsupported operator.
    pub fn inspect(&self) -> Result<Option<UnsupportedOperator>, PlanError> {
        self.thresholds.validate()?;
        if self.sources.is_empty() {
            return Err(PlanError::NoSources(self.name.clone()));
        }
        let mut sources = BTreeSet::new();
        for source in &self.sources {
            if !sources.insert(source.as_str()) {
                return Err(PlanError::DuplicateSource(source.clone()));
            }
        }

        use LogicalPlan::*;
        let mut unsupported = None;
        for node in self.query_plan.nodes() {
            match node {
                Scan(name) => {
                    if !sources.contains(name.as_str()) {
                        return Err(self.missing(name));
                    }
                }
                Filter(_) | Project(_) | LinearAggregate(_) | UnionAll(_) | EquiJoin(..) => {}
                Window(_) => {
                    unsupported.get_or_insert(UnsupportedOperator::Window);
                }
                TopK(_) => {
                    unsupported.get_or_insert(UnsupportedOperator::TopK);
                }
                NonRetractableAggregate(_) => {
                    unsupported.get_or_insert(UnsupportedOperator::NonRetractableAggregate);
                }
                OpaqueSql { .. } => {
                    unsupported.get_or_insert(UnsupportedOperator::OpaqueSql);
                }
            }
        }
        Ok(unsupported)
    }

    fn missing(&self, source: &str) -> PlanError {
        PlanError::MissingSource {
            table: self.name.clone(),
            source: source.to_owned(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlanError {
    DuplicateTable(String),
    NoSources(String),
    MissingSource { table: String, source: String },
    DuplicateSource(String),
    UnexpectedSource(String),
    Cycle(Vec<String>),
    MissingOperations(String),
    InvalidLineage(String),
    InvalidThresholds,
    IncrementalRejected(RefreshReason),
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateTable(name) => write!(f, "duplicate table {name}"),
            Self::NoSources(table) => write!(f, "{table} has no sources"),
            Self::MissingSource { table, source } => {
                write!(f, "{table} is missing source {source}")
            }
            Self::DuplicateSource(name) => write!(f, "duplicate source {name}"),
            Self::UnexpectedSource(name) => write!(f, "unexpected source {name}"),
            Self::Cycle(path) => write!(f, "dependency cycle through {}", path.join(" -> ")),
            Self::MissingOperations(name) => {
                write!(f, "missing operations for changed source {name}")
            }
            Self::InvalidLineage(name) => {
                write!(
                    f,
                    "source {name} reports data changes at an unchanged watermark"
                )
            }
            Self::InvalidThresholds => write!(f, "AUTO limits must be in 0..=10000 basis points"),
            Self::IncrementalRejected(reason) => {
                write!(f, "incremental refresh rejected due to {reason:?}")
            }
        }
    }
}

impl std::error::Error for PlanError {}
