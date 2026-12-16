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

//! Offline, single-clock capacity model. No catalog, timers or executor.
//!
//! One arrival represents one immutable root snapshot. Polls discover a
//! totally ordered stream (poll time, root name, ordinal). Every intermediate
//! table publishes each relevant prefix so a downstream consumer can pin
//! historical versions even when one branch of a diamond runs ahead. Sinks
//! may batch those prefixes. History is retained for the whole simulation.
//!
//! At equal timestamps finish work, apply capacity changes, poll, then dispatch.
//! Downscaling drains running jobs. The inclusive horizon truncates accounting,
//! never publishing an unfinished cut. Costs model work, not query results.
//!
//! This models append-only streams. AUTO chooses the largest feasible cut,
//! then the shortest predicted duration (incremental wins ties). Explicit
//! modes and unsupported operators follow the planner's eligibility rules.
//! Optional sinks can be deferred under pressure. They retain their backlog.
//! Maintenance takes a worker and blocks refresh of that table until completion.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;

use crate::DynamicTableSpec;
use crate::PlanError;
use crate::RefreshMode;
use crate::RefreshReason;
use crate::TableDag;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulationConfig {
    pub horizon_ms: u64,
    pub seed: u64,
    pub workers: usize,
    /// Shared across all concurrently running jobs.
    pub memory_credit_bytes: u64,
    pub poll_ms: u64,
    pub max_observation_age_ms: u64,
    /// Defer optional work while a required table has this many pending snapshots.
    pub shed_at: Option<usize>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SimulationScenario {
    pub sources: Vec<Source>,
    pub tables: Vec<DynamicTableSpec>,
    pub costs: BTreeMap<String, TableCost>,
    /// Absolute worker count by monotonic timestamp.
    pub scale: BTreeMap<u64, usize>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Source {
    pub name: String,
    pub first_ms: u64,
    /// With no jitter, zero emits the whole burst at first_ms.
    pub interval_ms: u64,
    pub snapshots: usize,
    /// Seeded, nonnegative jitter on each interarrival interval.
    pub jitter_ms: u64,
    /// Half-open intervals during which polls fail.
    pub outages: Vec<(u64, u64)>,
}

/// Affine cost in changed snapshots (incremental) or all snapshots through
/// the selected cut (full). An indivisible task always takes at least 1 ms.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Cost {
    pub fixed_ms: u64,
    pub per_snapshot_ms: u64,
    pub fixed_bytes: u64,
    pub per_snapshot_bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Compaction {
    pub debt_per_snapshot_bytes: u64,
    pub threshold_bytes: u64,
    pub duration_ms: u64,
    pub memory_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TableCost {
    pub full: Cost,
    pub incremental: Cost,
    pub compaction: Option<Compaction>,
    /// Only optional sinks may be shed. No input is discarded.
    pub optional: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SimulationError {
    Plan(PlanError),
    InvalidConfig(&'static str),
    MissingCost(String),
    TimeOverflow,
}

impl std::fmt::Display for SimulationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plan(e) => e.fmt(f),
            Self::InvalidConfig(msg) => f.write_str(msg),
            Self::MissingCost(name) => write!(f, "missing cost model for {name}"),
            Self::TimeOverflow => f.write_str("simulated time overflow"),
        }
    }
}
impl std::error::Error for SimulationError {}
impl From<PlanError> for SimulationError {
    fn from(e: PlanError) -> Self {
        Self::Plan(e)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Lag {
    Current,
    Pending(u64),
    #[default]
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Work {
    Full,
    Incremental,
    Compact,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    pub table: String,
    pub work: Work,
    pub start_ms: u64,
    pub finish_ms: u64,
    pub memory_bytes: u64,
    /// Exact cumulative root snapshot ordinals, including idle roots at zero.
    pub cut: BTreeMap<String, usize>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableReport {
    pub committed: BTreeMap<String, usize>,
    pub pending: usize,
    pub lag: Lag,
    /// Maximum age including observed changes still pending at the horizon.
    pub max_lag_ms: u64,
    /// Nearest-rank p95 from first successful root observation to publication.
    /// Counts each consumed snapshot once, even in batches and diamonds.
    pub p95_visibility_ms: Option<u64>,
    pub unknown_ms: u64,
    /// Completed refreshes where the oldest consumed change exceeded TARGET_LAG.
    pub missed_targets: usize,
    pub refreshes: usize,
    pub compactions: usize,
    pub debt_bytes: u64,
    pub shed_ms: u64,
    /// Number of jobs shortened by hard memory limits.
    pub split_cuts: usize,
    /// Even the first indivisible change (or mandatory maintenance) cannot fit.
    pub memory_infeasible: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SimulationReport {
    pub tables: BTreeMap<String, TableReport>,
    pub jobs: Vec<Job>,
    pub peak_memory_bytes: u64,
    pub peak_workers: usize,
    pub busy_worker_ms: u64,
    pub observed: BTreeMap<String, usize>,
}

struct Feed<'a> {
    source: &'a Source,
    next: Option<u64>,
    seen: usize,
    verified: Option<u64>,
    rng: u64,
}

impl Feed<'_> {
    fn poll(&mut self, now: u64, report: &mut SimulationReport) -> std::ops::Range<usize> {
        let first = self.seen;
        if self
            .source
            .outages
            .iter()
            .any(|&(start, end)| start <= now && now < end)
        {
            self.verified = None;
            return first..first;
        }
        self.verified = Some(now);
        while let Some(at) = self.next.filter(|at| *at <= now) {
            self.seen += 1;
            self.rng = self.rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            let jitter = self.rng % (self.source.jitter_ms + 1);
            self.next = if self.seen == self.source.snapshots {
                None
            } else {
                at.checked_add(self.source.interval_ms)
                    .and_then(|v| v.checked_add(jitter))
            };
        }
        report.observed.insert(self.source.name.clone(), self.seen);
        first..self.seen
    }
}

#[derive(Clone, Copy)]
struct Change<'a> {
    root: &'a str,
    observed: u64,
    order: usize,
}

struct Table<'a> {
    spec: &'a DynamicTableSpec,
    cost: TableCost,
    full_only: bool,
    sink: bool,
    parents: Vec<usize>,
    history: Vec<Change<'a>>,
    done: usize,
    latencies: Vec<u64>,
    /// Index in the trace and exclusive end of the pinned history.
    running: Option<(usize, usize)>,
    report: TableReport,
}

impl Table<'_> {
    fn deadline(&self) -> u128 {
        u128::from(self.history[self.done].observed) + self.spec.target_lag.as_millis()
    }

    fn lag(&self, now: u64, feeds: &BTreeMap<&str, Feed<'_>>, age: u64) -> Lag {
        if self
            .report
            .committed
            .keys()
            .any(|root| feeds[root.as_str()].verified.is_none_or(|v| now - v > age))
        {
            Lag::Unknown
        } else if let Some(change) = self.history.get(self.done) {
            Lag::Pending(now - change.observed)
        } else {
            Lag::Current
        }
    }

    fn finish(&mut self, job: &Job, end: usize) {
        if job.work == Work::Compact {
            self.report.debt_bytes = 0;
            self.report.compactions += 1;
        } else {
            self.report.refreshes += 1;
            if let Some(c) = self.cost.compaction {
                self.report.debt_bytes = self.report.debt_bytes.saturating_add(
                    c.debt_per_snapshot_bytes
                        .saturating_mul((end - self.done) as u64),
                );
            }
            self.latencies.extend(
                self.history[self.done..end]
                    .iter()
                    .map(|change| job.finish_ms - change.observed),
            );
            let lag = job.finish_ms - self.history[self.done].observed;
            self.report.max_lag_ms = self.report.max_lag_ms.max(lag);
            self.report.missed_targets +=
                usize::from(u128::from(lag) > self.spec.target_lag.as_millis());
            self.report.committed.clone_from(&job.cut);
            self.done = end;
        }
        self.running = None;
    }

    /// The earliest unpublished parent change bounds the common prefix.
    /// Unrelated arrivals do not hold back a branch.
    fn available(&self, tables: &[Self]) -> usize {
        let stop = self
            .parents
            .iter()
            .filter_map(|&p| {
                let parent = &tables[p];
                parent.history.get(parent.done).map(|c| c.order)
            })
            .min();
        stop.map_or(self.history.len(), |order| {
            self.history.partition_point(|c| c.order < order)
        })
    }

    fn maintenance(&self) -> Option<Compaction> {
        self.cost
            .compaction
            .filter(|c| self.report.debt_bytes >= c.threshold_bytes)
    }

    fn plan(&self, available: usize, credit: u64) -> Option<Proposal> {
        if let Some(c) = self.maintenance() {
            return (c.memory_bytes <= credit).then_some(Proposal {
                work: Work::Compact,
                end: self.done,
                duration: c.duration_ms.max(1),
                bytes: c.memory_bytes,
                split: false,
            });
        }
        let limit = if self.sink {
            available
        } else {
            available.min(self.done + 1)
        };
        // AUTO maximizes the feasible prefix, then minimizes predicted time.
        // Initialization always scans a full base, even in strict incremental mode.
        let full = self.done == 0 || self.full_only;
        let scan = (full || self.spec.refresh_mode != RefreshMode::Incremental).then_some((
            Work::Full,
            self.cost.full,
            0,
        ));
        let delta = (!full && self.spec.refresh_mode != RefreshMode::Full).then_some((
            Work::Incremental,
            self.cost.incremental,
            self.done,
        ));
        scan.into_iter()
            .chain(delta)
            .filter_map(|(work, c, base)| {
                let room = credit.checked_sub(c.fixed_bytes)?;
                let bound = room.checked_div(c.per_snapshot_bytes).unwrap_or(u64::MAX);
                let end =
                    limit.min(base.saturating_add(usize::try_from(bound).unwrap_or(usize::MAX)));
                if end <= self.done {
                    return None;
                }
                let units = (end - base) as u64;
                Some(Proposal {
                    work,
                    end,
                    bytes: c.fixed_bytes + units * c.per_snapshot_bytes,
                    duration: c
                        .fixed_ms
                        .saturating_add(units.saturating_mul(c.per_snapshot_ms))
                        .max(1),
                    split: end < limit,
                })
            })
            .min_by_key(|p| (std::cmp::Reverse(p.end), p.duration, p.work == Work::Full))
    }
}

struct Proposal {
    work: Work,
    duration: u64,
    bytes: u64,
    end: usize,
    split: bool,
}

fn build_tables(scenario: &SimulationScenario) -> Result<Vec<Table<'_>>, SimulationError> {
    let bases: Vec<_> = scenario.sources.iter().map(|s| s.name.as_str()).collect();
    let dag = TableDag::new(&bases, &scenario.tables)?;
    let mut indices = BTreeMap::<&str, usize>::new();
    let mut tables: Vec<Table<'_>> = Vec::new();
    for &spec in dag.topological_order() {
        let cost = *scenario
            .costs
            .get(&spec.name)
            .ok_or_else(|| SimulationError::MissingCost(spec.name.clone()))?;
        if cost.compaction.is_some_and(|c| c.threshold_bytes == 0) {
            return Err(SimulationError::InvalidConfig(
                "compaction threshold must be positive",
            ));
        }
        let unsupported = spec.inspect()?;
        if spec.refresh_mode == RefreshMode::Incremental
            && let Some(op) = unsupported
        {
            return Err(PlanError::IncrementalRejected(
                RefreshReason::ExplicitIncrementalRejectedUnsupportedOp(op),
            )
            .into());
        }
        let mut report = TableReport::default();
        let mut parents = Vec::new();
        for name in &spec.sources {
            if let Some(&idx) = indices.get(name.as_str()) {
                parents.push(idx);
                tables[idx].sink = false;
                report
                    .committed
                    .extend(tables[idx].report.committed.clone());
            } else {
                report.committed.insert(name.clone(), 0);
            }
        }
        indices.insert(&spec.name, tables.len());
        tables.push(Table {
            spec,
            cost,
            full_only: unsupported.is_some(),
            parents,
            sink: true,
            report,
            history: Vec::new(),
            done: 0,
            latencies: Vec::new(),
            running: None,
        });
    }
    Ok(tables)
}

struct Simulation<'a> {
    config: &'a SimulationConfig,
    feeds: BTreeMap<&'a str, Feed<'a>>,
    tables: Vec<Table<'a>>,
    report: SimulationReport,
    workers: usize,
    active: usize,
    used: u64,
    shedding: bool,
    order: usize,
}

impl Simulation<'_> {
    fn complete(&mut self, now: u64) {
        for t in &mut self.tables {
            if let Some((idx, end)) = t.running {
                let job = &self.report.jobs[idx];
                if job.finish_ms == now {
                    self.used -= job.memory_bytes;
                    self.active -= 1;
                    t.finish(job, end);
                }
            }
        }
    }

    fn poll(&mut self, now: u64) {
        for (&root, feed) in &mut self.feeds {
            let changes = feed.poll(now, &mut self.report);
            if changes.is_empty() {
                continue;
            }
            let start = self.order;
            self.order += changes.len();
            for t in &mut self.tables {
                if t.report.committed.contains_key(root) {
                    t.history.extend((start..self.order).map(|order| Change {
                        root,
                        observed: now,
                        order,
                    }));
                }
            }
        }
    }

    fn dispatch(&mut self, now: u64) -> Result<(), SimulationError> {
        let mut ready = Vec::new();
        for (idx, t) in self.tables.iter().enumerate() {
            if t.running.is_some() || t.report.lag == Lag::Unknown {
                continue;
            }
            let available = t.available(&self.tables);
            if available == t.done && t.maintenance().is_none() {
                continue;
            }
            let deadline = if t.done == t.history.len() {
                u128::MAX
            } else {
                t.deadline()
            };
            ready.push((deadline, idx, available));
        }
        ready.sort_unstable();
        for (_, idx, available) in ready {
            let t = &mut self.tables[idx];
            if self.active >= self.workers {
                break;
            }
            if self.shedding && t.sink && t.cost.optional {
                continue;
            }
            let Some(p) = t.plan(available, self.config.memory_credit_bytes) else {
                t.report.memory_infeasible = true;
                continue;
            };
            // Temporary contention queues the original proposal rather than
            // changing its cut or silently switching an explicit mode.
            if p.bytes > self.config.memory_credit_bytes - self.used {
                continue;
            }
            let finish_ms = now
                .checked_add(p.duration)
                .ok_or(SimulationError::TimeOverflow)?;
            let mut cut = t.report.committed.clone();
            for change in &t.history[t.done..p.end] {
                *cut.get_mut(change.root).unwrap() += 1;
            }
            t.report.split_cuts += usize::from(p.split);
            t.report.memory_infeasible = false;
            t.running = Some((self.report.jobs.len(), p.end));
            self.report.jobs.push(Job {
                table: t.spec.name.clone(),
                work: p.work,
                start_ms: now,
                finish_ms,
                memory_bytes: p.bytes,
                cut,
            });
            self.used += p.bytes;
            self.active += 1;
        }
        self.report.peak_workers = self.report.peak_workers.max(self.active);
        self.report.peak_memory_bytes = self.report.peak_memory_bytes.max(self.used);
        Ok(())
    }
}

/// Simulate in integer milliseconds. Only successfully observed snapshots
/// count as pending. Failed or stale verification pauses new dependent jobs.
/// The initial poll is at zero. A job may start strictly before the horizon.
pub fn simulate(
    config: &SimulationConfig,
    scenario: &SimulationScenario,
) -> Result<SimulationReport, SimulationError> {
    if config.poll_ms == 0 || config.shed_at == Some(0) {
        return Err(SimulationError::InvalidConfig(
            "poll interval and shedding threshold must be positive",
        ));
    }
    let tables = build_tables(scenario)?;
    let mut feeds = BTreeMap::new();
    for source in &scenario.sources {
        if source.jitter_ms == u64::MAX || source.outages.iter().any(|(a, b)| a >= b) {
            return Err(SimulationError::InvalidConfig(
                "invalid jitter or outage interval",
            ));
        }
        let rng = source.name.bytes().fold(config.seed, |seed, b| {
            seed.wrapping_mul(131).wrapping_add(u64::from(b))
        });
        feeds.insert(
            source.name.as_str(),
            Feed {
                source,
                next: (source.snapshots > 0).then_some(source.first_ms),
                seen: 0,
                verified: None,
                rng,
            },
        );
    }
    let mut sim = Simulation {
        config,
        feeds,
        tables,
        workers: config.workers,
        active: 0,
        used: 0,
        order: 0,
        shedding: false,
        report: SimulationReport::default(),
    };
    let mut now = 0;
    let mut next_poll = Some(0);
    let mut scale = scenario.scale.iter().peekable();
    loop {
        sim.complete(now);
        if let Some((_, workers)) = scale.next_if(|&(&at, _)| at == now) {
            sim.workers = *workers;
        }
        if next_poll == Some(now) {
            sim.poll(now);
            next_poll = now.checked_add(config.poll_ms);
        }
        for t in &mut sim.tables {
            t.report.lag = t.lag(now, &sim.feeds, config.max_observation_age_ms);
            t.report.pending = t.history.len() - t.done;
            if let Lag::Pending(age) = t.report.lag {
                t.report.max_lag_ms = t.report.max_lag_ms.max(age);
            }
        }
        if now == config.horizon_ms {
            break;
        }
        sim.shedding = config.shed_at.is_some_and(|limit| {
            sim.tables.iter().any(|t| {
                !(t.sink && t.cost.optional)
                    && t.report.pending >= limit
                    && t.report.lag != Lag::Unknown
            })
        });
        sim.dispatch(now)?;
        let mut next = config.horizon_ms;
        if let Some(poll) = next_poll {
            next = next.min(poll);
        }
        if let Some(&(&at, _)) = scale.peek() {
            next = next.min(at);
        }
        for feed in sim.feeds.values() {
            if let Some(expiry) = feed
                .verified
                .and_then(|v| v.checked_add(config.max_observation_age_ms))
                .and_then(|v| v.checked_add(1))
                && expiry > now
            {
                next = next.min(expiry);
            }
        }
        for t in &sim.tables {
            if let Some((idx, _)) = t.running {
                next = next.min(sim.report.jobs[idx].finish_ms);
            }
        }
        let elapsed = next - now;
        for t in &mut sim.tables {
            if t.report.lag == Lag::Unknown {
                t.report.unknown_ms += elapsed;
            } else if sim.shedding
                && t.sink
                && t.cost.optional
                && t.running.is_none()
                && t.report.pending > 0
            {
                t.report.shed_ms += elapsed;
            }
        }
        sim.report.busy_worker_ms = sim
            .report
            .busy_worker_ms
            .checked_add(
                elapsed
                    .checked_mul(sim.active as u64)
                    .ok_or(SimulationError::TimeOverflow)?,
            )
            .ok_or(SimulationError::TimeOverflow)?;
        now = next;
    }
    for mut t in sim.tables {
        if !t.latencies.is_empty() {
            let index = t.latencies.len() - 1 - t.latencies.len() / 20;
            t.report.p95_visibility_ms = Some(*t.latencies.select_nth_unstable(index).1);
        }
        sim.report.tables.insert(t.spec.name.clone(), t.report);
    }
    Ok(sim.report)
}
