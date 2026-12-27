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

//! Metadata-only Iceberg health watermark evaluator and tiered `Auto-Optimize` planner.

use std::collections::BTreeMap;

use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::retention::RetentionPolicy;
use goose_iceberg_spec::TableMetadata;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;

use crate::error::FlockError;
use crate::error::Result;
use crate::error::bail;
use crate::error::ensure;
use crate::s3_cas::S3CasWarehouse;
use crate::sql_ast::quote_sql_relation;

/// Snapshot summary key for count of small live data files (`< 64 MiB`).
pub const HEALTH_SMALL_DATA_FILES_PROP: &str = goose_iceberg_spec::SUMMARY_SMALL_DATA_FILES;
/// Snapshot summary key for distinct count of live Puffin DV files.
pub const HEALTH_PUFFIN_DV_FILES_PROP: &str = goose_iceberg_spec::SUMMARY_PUFFIN_DV_FILES;
/// Snapshot summary key for deleted-row ratio (`0.000000`..=`1.000000`).
pub const HEALTH_DELETE_ROW_RATIO_PROP: &str = goose_iceberg_spec::SUMMARY_DELETE_ROW_RATIO;
/// Snapshot summary key for bytes in unclustered or overlapping files.
pub const HEALTH_UNCLUSTERED_BYTES_PROP: &str = goose_iceberg_spec::SUMMARY_UNCLUSTERED_BYTES;
/// Target small data file byte ceiling (`64 MiB`) shared between metadata health evaluation
/// and bounded-memory in-place compaction.
pub const SMALL_DATA_FILE_BYTES: u64 = 64 << 20;

const MAX_RATIO_BPS: u32 = 10_000;
const DEFAULT_IN_PLACE_BUDGET: u64 = 256 << 20;
const DEFAULT_UNCLUSTERED_THRESHOLD: u64 = 512 << 20;
const DEFAULT_MAX_SNAP_AGE_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

/// Thresholds governing serverless `Auto-Optimize` triggers and budget routing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AutoOptimizePolicy {
    pub small_file_threshold: u64,
    pub puffin_dv_file_threshold: u64,
    pub delete_row_ratio_bps: u32,
    pub unclustered_bytes_threshold: u64,
    pub in_place_memory_budget_bytes: u64,
    pub min_snapshots_to_keep: usize,
    pub max_snapshot_age_ms: u64,
}

impl Default for AutoOptimizePolicy {
    fn default() -> Self {
        Self {
            small_file_threshold: 16,
            puffin_dv_file_threshold: 8,
            delete_row_ratio_bps: 2_000,
            unclustered_bytes_threshold: DEFAULT_UNCLUSTERED_THRESHOLD,
            in_place_memory_budget_bytes: DEFAULT_IN_PLACE_BUDGET,
            min_snapshots_to_keep: 5,
            max_snapshot_age_ms: DEFAULT_MAX_SNAP_AGE_MS,
        }
    }
}

impl AutoOptimizePolicy {
    /// Validates policy bounds fail-closed.
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.delete_row_ratio_bps <= MAX_RATIO_BPS,
            FlockError::new(format!(
                "invalid delete_row_ratio_bps {}: must be in 0..={MAX_RATIO_BPS}",
                self.delete_row_ratio_bps
            ))
        );
        ensure!(
            self.in_place_memory_budget_bytes > 0 && self.min_snapshots_to_keep >= 1,
            FlockError::new("in_place_memory_budget_bytes and min_snapshots_to_keep must be >= 1")
        );
        Ok(())
    }
}

/// Physical table health extracted strictly from `metadata.json` with zero manifest I/O.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableHealth {
    pub current_snapshot_id: Option<i64>,
    pub snapshot_count: usize,
    pub has_goose_watermarks: bool,
    pub small_data_files: u64,
    pub puffin_dv_files: u64,
    pub delete_row_ratio_bps: u32,
    pub unclustered_bytes: u64,
    pub expirable_snapshot_ids: Vec<i64>,
}

/// Trigger reason selected by `plan_auto_optimize`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OptimizeTrigger {
    SmallFiles,
    PuffinDvFiles,
    DeleteRowRatio,
    UnclusteredBytes,
    SnapshotRetention,
}

/// Tiered maintenance plan selected from metadata-only watermark evaluation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum AutoOptimizeDecision {
    NoOp {
        health: TableHealth,
    },
    ExpireSnapshots {
        table: String,
        expire_snapshot_ids: Vec<i64>,
        health: TableHealth,
    },
    InPlaceMaintain {
        table: String,
        triggers: Vec<OptimizeTrigger>,
        estimated_bytes: u64,
        expirable_snapshot_ids: Vec<i64>,
        health: TableHealth,
    },
    DelegateRecluster {
        table: String,
        triggers: Vec<OptimizeTrigger>,
        unclustered_bytes: u64,
        sql: String,
        expirable_snapshot_ids: Vec<i64>,
        health: TableHealth,
    },
}

/// Parses a decimal ratio string (`0`..=`1.0`) into exact basis points (`0..=10_000`, half-up).
pub fn parse_ratio_to_bps(raw: &str) -> Result<u32> {
    let trimmed = raw.trim();
    ensure!(
        !trimmed.is_empty() && !trimmed.starts_with(['-', '+']),
        FlockError::new(format!("invalid delete ratio `{raw}`"))
    );
    let (whole_s, frac_s) = match trimmed.split_once('.') {
        Some((w, f)) => {
            ensure!(
                !f.contains('.') && !f.is_empty(),
                FlockError::new(format!("invalid delete ratio `{raw}`"))
            );
            (w, f)
        }
        None => (trimmed, ""),
    };
    ensure!(
        !whole_s.is_empty()
            && !(whole_s.len() > 1 && whole_s.starts_with('0'))
            && whole_s.bytes().all(|b| b.is_ascii_digit())
            && frac_s.bytes().all(|b| b.is_ascii_digit()),
        FlockError::new(format!("invalid delete ratio `{raw}`"))
    );
    if whole_s == "1" {
        ensure!(
            frac_s.bytes().all(|b| b == b'0'),
            FlockError::new(format!("delete ratio `{raw}` exceeds 1.0"))
        );
        return Ok(MAX_RATIO_BPS);
    }
    if whole_s != "0" {
        bail!(FlockError::new(format!("delete ratio `{raw}` exceeds 1.0")));
    }
    let mut digits = [0u32; 5];
    for (idx, b) in frac_s.bytes().take(5).enumerate() {
        digits[idx] = u32::from(b - b'0');
    }
    let bps = digits[0] * 1_000
        + digits[1] * 100
        + digits[2] * 10
        + digits[3]
        + u32::from(digits[4] >= 5);
    Ok(bps.min(MAX_RATIO_BPS))
}

fn summary_u64(summary: &BTreeMap<String, String>, key: &str) -> Result<Option<u64>> {
    let Some(raw) = summary.get(key) else {
        return Ok(None);
    };
    let text = raw.trim();
    ensure!(
        !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()),
        FlockError::new(format!(
            "invalid unsigned integer in summary `{key}`: `{raw}`"
        ))
    );
    let parsed = text
        .parse::<u64>()
        .map_err(|_| FlockError::new(format!("integer overflow in summary `{key}`: `{raw}`")))?;
    Ok(Some(parsed))
}

fn normalize_relation(table: &str) -> Result<String> {
    let trimmed = table.trim();
    ensure!(
        !trimmed.is_empty() && !trimmed.chars().any(char::is_control),
        FlockError::new(format!("invalid table relation `{table}`"))
    );
    let mut parts = Vec::new();
    for seg in trimmed.split('.') {
        let s = seg.trim();
        ensure!(
            !s.is_empty(),
            FlockError::new(format!("invalid table relation `{table}`"))
        );
        parts.push(s);
    }
    Ok(parts.join("."))
}

/// Evaluates table physical health from validated `TableMetadata` using `RetentionPolicy`
/// with zero manifest I/O.
pub fn evaluate_table_health(
    table: &TableMetadata,
    now_ms: i64,
    policy: &AutoOptimizePolicy,
) -> Result<TableHealth> {
    policy.validate()?;
    ensure!(
        now_ms >= 0,
        FlockError::new(format!("negative clock now_ms={now_ms}"))
    );
    let retention = RetentionPolicy {
        min_snapshots_to_keep: u64::try_from(policy.min_snapshots_to_keep)
            .map_err(|_| FlockError::new("min_snapshots_to_keep out of range"))?,
        max_snapshot_age_ms: policy.max_snapshot_age_ms,
    };
    let retained = retention
        .retained_snapshots(table, now_ms)
        .map_err(|e| FlockError::new(format!("evaluating Iceberg snapshot retention: {e:#}")))?;
    let expirable_snapshot_ids = table
        .snapshots()
        .keys()
        .copied()
        .filter(|id| !retained.contains(id))
        .collect();
    let current_snapshot_id = table.current().map(|s| s.snapshot_id);
    let mut health = TableHealth {
        current_snapshot_id,
        snapshot_count: table.snapshots().len(),
        expirable_snapshot_ids,
        ..Default::default()
    };
    let Some(head) = table.current() else {
        return Ok(health);
    };
    let summary = &head.summary;
    let small = summary_u64(summary, HEALTH_SMALL_DATA_FILES_PROP)?;
    let dv = summary_u64(summary, HEALTH_PUFFIN_DV_FILES_PROP)?;
    let unclustered = summary_u64(summary, HEALTH_UNCLUSTERED_BYTES_PROP)?;
    let ratio = summary
        .get(HEALTH_DELETE_ROW_RATIO_PROP)
        .map(|s| parse_ratio_to_bps(s))
        .transpose()?;
    let total_data_files = summary_u64(summary, "total-data-files")?;
    let total_files_size = summary_u64(summary, "total-files-size")?;
    health.has_goose_watermarks =
        small.is_some() || dv.is_some() || unclustered.is_some() || ratio.is_some();
    health.small_data_files = match small {
        Some(n) => n,
        None => match (total_data_files, total_files_size) {
            (Some(files), Some(bytes))
                if policy.small_file_threshold > 0
                    && files >= policy.small_file_threshold
                    && (bytes / files) < SMALL_DATA_FILE_BYTES =>
            {
                files
            }
            _ => 0,
        },
    };
    health.unclustered_bytes = unclustered.unwrap_or(0);
    let total_del = summary_u64(summary, "total-delete-files")?.unwrap_or(0);
    health.puffin_dv_files = if table.format() < 3 {
        dv.unwrap_or(0).max(total_del)
    } else {
        match dv {
            Some(0) if total_del > 0 => total_del,
            Some(n) => n,
            None => total_del,
        }
    };
    health.delete_row_ratio_bps = match ratio {
        Some(bps) => bps,
        None => {
            let deleted = u128::from(summary_u64(summary, "total-position-deletes")?.unwrap_or(0))
                .saturating_add(u128::from(
                    summary_u64(summary, "total-equality-deletes")?.unwrap_or(0),
                ));
            let total = u128::from(summary_u64(summary, "total-records")?.unwrap_or(0));
            if total == 0 || deleted == 0 {
                0
            } else {
                let bps = deleted
                    .saturating_mul(u128::from(MAX_RATIO_BPS))
                    .saturating_add(total / 2)
                    / total;
                u32::try_from(bps.min(u128::from(MAX_RATIO_BPS))).unwrap_or(MAX_RATIO_BPS)
            }
        }
    };
    Ok(health)
}

/// Validates raw Iceberg `metadata.json` via `TableMetadata::validate` and evaluates health.
pub fn evaluate_table_health_json(
    meta: &Value,
    now_ms: i64,
    policy: &AutoOptimizePolicy,
) -> Result<TableHealth> {
    let table = TableMetadata::validate(meta.clone())
        .map_err(|e| FlockError::new(format!("invalid Iceberg metadata: {e:#}")))?;
    evaluate_table_health(&table, now_ms, policy)
}

/// Computes the deterministic tiered `Auto-Optimize` decision from evaluated table health.
pub fn plan_auto_optimize(
    table: &str,
    health: &TableHealth,
    policy: &AutoOptimizePolicy,
) -> Result<AutoOptimizeDecision> {
    policy.validate()?;
    let table = normalize_relation(table)?;
    let needs_small =
        policy.small_file_threshold > 0 && health.small_data_files >= policy.small_file_threshold;
    let needs_dv = policy.puffin_dv_file_threshold > 0
        && health.puffin_dv_files >= policy.puffin_dv_file_threshold;
    let needs_ratio = policy.delete_row_ratio_bps > 0
        && health.delete_row_ratio_bps >= policy.delete_row_ratio_bps;
    let needs_recluster = policy.unclustered_bytes_threshold > 0
        && health.unclustered_bytes >= policy.unclustered_bytes_threshold;
    let needs_expire = !health.expirable_snapshot_ids.is_empty();

    let mut triggers = Vec::new();
    for (hit, trig) in [
        (needs_small, OptimizeTrigger::SmallFiles),
        (needs_dv, OptimizeTrigger::PuffinDvFiles),
        (needs_ratio, OptimizeTrigger::DeleteRowRatio),
        (needs_recluster, OptimizeTrigger::UnclusteredBytes),
        (needs_expire, OptimizeTrigger::SnapshotRetention),
    ] {
        if hit {
            triggers.push(trig);
        }
    }
    if triggers.is_empty() {
        return Ok(AutoOptimizeDecision::NoOp {
            health: health.clone(),
        });
    }
    if needs_recluster {
        return Ok(AutoOptimizeDecision::DelegateRecluster {
            sql: format!("OPTIMIZE TABLE {}", quote_sql_relation(&table)),
            table,
            triggers,
            unclustered_bytes: health.unclustered_bytes,
            expirable_snapshot_ids: health.expirable_snapshot_ids.clone(),
            health: health.clone(),
        });
    }
    if needs_small || needs_dv || needs_ratio {
        return Ok(AutoOptimizeDecision::InPlaceMaintain {
            table,
            triggers,
            estimated_bytes: 0,
            expirable_snapshot_ids: health.expirable_snapshot_ids.clone(),
            health: health.clone(),
        });
    }
    Ok(AutoOptimizeDecision::ExpireSnapshots {
        table,
        expire_snapshot_ids: health.expirable_snapshot_ids.clone(),
        health: health.clone(),
    })
}

/// Derives a collision-resistant, fixed-length (`<= 88` chars) idempotency key for a delegated
/// `OPTIMIZE TABLE` job from length-prefixed `(table, snapshot_id, origin)`.
///
/// The key intentionally excludes per-invocation request IDs so Lambda retries for the same
/// snapshot deduplicate cleanly without double-running `OPTIMIZE TABLE`.
pub fn optimize_idempotency_key(
    table: &str,
    snapshot_id: Option<i64>,
    origin: Option<&WriteOrigin>,
) -> String {
    let snap = snapshot_id.map_or_else(|| "none".to_owned(), |id| id.to_string());
    let origin_tag = match origin {
        None => "default".to_owned(),
        Some(WriteOrigin::Adhoc) => "adhoc".to_owned(),
        Some(WriteOrigin::Override) => "override".to_owned(),
        Some(WriteOrigin::Managed(owner)) => format!("managed:{owner}"),
    };
    let mut hasher = Sha256::new();
    for part in [table.as_bytes(), snap.as_bytes(), origin_tag.as_bytes()] {
        hasher.update((part.len() as u64).to_le_bytes());
        hasher.update(part);
    }
    let digest = hasher.finalize();
    let mut hex32 = String::with_capacity(32);
    for b in &digest[..16] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex32, "{b:02x}");
    }
    let prefix: String = table
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .take(48)
        .collect();
    format!("gf-opt:{prefix}:{hex32}")
}

impl S3CasWarehouse {
    /// Evaluates physical health for `table` via metadata-only `load_table`
    /// (pointer + metadata GET, zero manifest I/O).
    pub fn evaluate_health(
        &self,
        table: &str,
        now_ms: i64,
        policy: &AutoOptimizePolicy,
    ) -> Result<Option<TableHealth>> {
        policy.validate()?;
        ensure!(
            now_ms >= 0,
            FlockError::new(format!("negative clock now_ms={now_ms}"))
        );
        let ident = self.resolve_ident(table)?;
        let loaded = match self.catalog().load_table(&ident) {
            Ok(loaded) => loaded,
            Err(err)
                if matches!(
                    err.downcast_ref::<S3CasError>(),
                    Some(S3CasError::TableNotFound(_))
                ) =>
            {
                return Ok(None);
            }
            Err(err) => bail!(FlockError::new(format!(
                "loading iceberg-s3 table `{table}` ({ident}): {err:#}"
            ))),
        };
        Ok(Some(evaluate_table_health(
            &loaded.metadata,
            now_ms,
            policy,
        )?))
    }
}
