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

//! Strict `MAINTAIN` physical-equivalence verifier, OCC-rebasing snapshot expiration,
//! and heavy re-clustering delegation over GooseDB `/api/v1/jobs`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Instant;

use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::check_managed_write;
use goose_iceberg_catalog::table_properties;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::TableMetadata;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;

use crate::client::FlockExecutor;
use crate::client::FlockJobRecord;
use crate::client::FlockJobRequest;
use crate::client::FlockJobState;
use crate::client::JobLimits;
use crate::error::FlockError;
use crate::error::OptionExt;
use crate::error::Result;
use crate::error::bail;
use crate::error::ensure;
use crate::optimize::AutoOptimizePolicy;
use crate::optimize::evaluate_table_health;
use crate::s3_cas::S3CasWarehouse;
use crate::sql_ast::quote_sql_relation;

const DEFAULT_PREVIOUS_METADATA_VERSIONS_MAX: usize = 100;

/// Outcome of executing a `MAINTAIN` snapshot expiration against S3-CAS.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ExpireMaintainOutcome {
    NoOp,
    Expired {
        removed_snapshot_ids: Vec<i64>,
        metadata_version: u64,
        retries: usize,
    },
}

fn reject(reason: impl std::fmt::Display) -> FlockError {
    FlockError::new(format!("MAINTAIN rejected: {reason}"))
}

fn snapshot_json_map(meta: &Value) -> BTreeMap<i64, &Value> {
    meta.get("snapshots")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|s| {
            s.get("snapshot-id")
                .and_then(Value::as_i64)
                .map(|id| (id, s))
        })
        .collect()
}

fn verify_snapshot_log_targets(meta: &Value, live_ids: &BTreeSet<i64>) -> Result<()> {
    let Some(raw_log) = meta.get("snapshot-log") else {
        return Ok(());
    };
    if raw_log.is_null() {
        return Ok(());
    }
    let log = raw_log
        .as_array()
        .ok_or_raise(|| reject("snapshot-log must be an array"))?;
    for entry in log {
        let id = entry
            .get("snapshot-id")
            .and_then(Value::as_i64)
            .ok_or_raise(|| reject("invalid snapshot-log entry"))?;
        ensure!(
            live_ids.contains(&id),
            reject(format!("snapshot-log references missing snapshot {id}"))
        );
    }
    Ok(())
}

fn parse_lookup_u64<'a>(get: &impl Fn(&str) -> Option<&'a str>, key: &str) -> Result<Option<u64>> {
    let Some(raw) = get(key) else {
        return Ok(None);
    };
    let text = raw.trim();
    ensure!(
        !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()),
        reject(format!("malformed summary `{key}` = `{raw}`"))
    );
    text.parse::<u64>()
        .map(Some)
        .map_err(|_| reject(format!("summary integer overflow `{key}` = `{raw}`")).into())
}

/// Shared single-source-of-truth verifier proving a `replace` snapshot conserves live rows
/// and does not introduce or conceal delete changes relative to its parent snapshot.
pub(crate) fn verify_replace_summary_lookup<'a>(
    prior: impl Fn(&str) -> Option<&'a str>,
    next: impl Fn(&str) -> Option<&'a str>,
) -> Result<u64> {
    let op = next("operation").unwrap_or("");
    ensure!(
        op == "replace",
        reject(format!(
            "operation `{op}` forbidden; only `replace` allowed"
        ))
    );
    ensure!(
        parse_lookup_u64(&next, "added-equality-deletes")?.unwrap_or(0) == 0,
        reject("replace cannot introduce equality deletes")
    );

    let prev_total = parse_lookup_u64(&prior, "total-records")?
        .ok_or_raise(|| reject("prior head omitted `total-records`"))?;
    let next_total = parse_lookup_u64(&next, "total-records")?
        .ok_or_raise(|| reject("replace snapshot omitted `total-records`"))?;
    let prev_pos_opt = parse_lookup_u64(&prior, "total-position-deletes")?;
    let next_pos_opt = parse_lookup_u64(&next, "total-position-deletes")?;
    let prev_eq_opt = parse_lookup_u64(&prior, "total-equality-deletes")?;
    let next_eq_opt = parse_lookup_u64(&next, "total-equality-deletes")?;
    let prev_del = parse_lookup_u64(&prior, "total-delete-files")?.unwrap_or(0);
    let next_del = parse_lookup_u64(&next, "total-delete-files")?.unwrap_or(0);
    let added_pos_opt = parse_lookup_u64(&next, "added-position-deletes")?;
    let removed_pos_opt = parse_lookup_u64(&next, "removed-position-deletes")?;
    let added_pos = added_pos_opt.unwrap_or(0);
    let removed_pos = removed_pos_opt.unwrap_or(0);
    let added_del = parse_lookup_u64(&next, "added-delete-files")?.unwrap_or(0);
    if prev_del > 0 {
        ensure!(
            prev_pos_opt.is_some() || prev_eq_opt.is_some(),
            reject("prior head with delete files omitted delete counts")
        );
        ensure!(
            prev_pos_opt.unwrap_or(0) > 0 || prev_eq_opt.is_some(),
            reject(
                "prior head with delete files and zero position deletes omitted `total-equality-deletes`"
            )
        );
    }
    if prev_pos_opt.is_some() || prev_del > 0 || next_del > 0 || added_pos > 0 || added_del > 0 {
        ensure!(
            next_pos_opt.is_some(),
            reject("replace omitted `total-position-deletes`")
        );
    }
    ensure!(
        added_pos <= removed_pos,
        reject("replace added more position deletes than removed")
    );
    let prev_pos = prev_pos_opt.unwrap_or(0);
    let next_pos = next_pos_opt.unwrap_or(0);
    if removed_pos_opt.is_some() || added_pos_opt.is_some() {
        ensure!(
            prev_pos_opt.is_some() || (removed_pos == 0 && added_pos == 0),
            reject("replace reported position-delete delta without prior `total-position-deletes`")
        );
        let expected_next_pos = prev_pos
            .checked_sub(removed_pos)
            .and_then(|v| v.checked_add(added_pos))
            .ok_or_raise(|| reject("position-delete delta arithmetic overflow"))?;
        ensure!(
            expected_next_pos == next_pos,
            reject(format!(
                "position-delete count mismatch: {prev_pos} - {removed_pos} + {added_pos} != {next_pos}"
            ))
        );
    }

    ensure!(
        prev_eq_opt.is_none() || next_eq_opt.is_some(),
        reject("replace omitted `total-equality-deletes`")
    );
    let (prev_eq, next_eq) = (prev_eq_opt.unwrap_or(0), next_eq_opt.unwrap_or(0));
    ensure!(
        next_pos <= prev_pos && next_eq == prev_eq,
        reject(format!(
            "unsupported delete change (pos {prev_pos}->{next_pos}, eq {prev_eq}->{next_eq})"
        ))
    );
    let prev_live = prev_total
        .checked_sub(prev_pos)
        .ok_or_raise(|| reject("prior total-position-deletes > total-records"))?;
    let next_live = next_total
        .checked_sub(next_pos)
        .ok_or_raise(|| reject("next total-position-deletes > total-records"))?;
    ensure!(
        next_live == prev_live,
        reject(format!(
            "live row count changed from {prev_live} to {next_live}"
        ))
    );
    Ok(next_total)
}

pub(crate) fn verify_replace_summary(prior_head: &Snapshot, new_snap: &Snapshot) -> Result<u64> {
    verify_replace_summary_lookup(
        |k| prior_head.summary.get(k).map(String::as_str),
        |k| new_snap.summary.get(k).map(String::as_str),
    )
}

pub(crate) fn verify_replace_summary_json(
    prior: &serde_json::Map<String, Value>,
    next: &serde_json::Map<String, Value>,
) -> Result<u64> {
    verify_replace_summary_lookup(
        |k| prior.get(k).and_then(Value::as_str),
        |k| next.get(k).and_then(Value::as_str),
    )
}

fn verify_replace_refs(p_json: &Value, n_json: &Value, new_id: i64) -> Result<()> {
    let prior_refs = p_json.get("refs").and_then(Value::as_object);
    let next_refs = n_json.get("refs").and_then(Value::as_object);
    match (
        prior_refs.and_then(|m| m.get("main")),
        next_refs.and_then(|m| m.get("main")),
    ) {
        (Some(prev_main), Some(next_main)) => {
            let mut expected = prev_main.clone();
            if let Some(obj) = expected.as_object_mut() {
                obj.insert("snapshot-id".to_owned(), json!(new_id));
            }
            ensure!(
                next_main == &expected,
                reject("`main` ref retention attributes were altered")
            );
        }
        (Some(_), None) => bail!(reject("`main` ref was dropped")),
        (None, None) => {}
        (None, Some(next_main)) => {
            ensure!(
                next_main == &json!({"type": "branch", "snapshot-id": new_id}),
                reject("unexpected `main` ref attributes added")
            );
        }
    }
    for (name, prev_ref) in prior_refs.into_iter().flatten() {
        if name != "main" {
            ensure!(
                next_refs.and_then(|m| m.get(name)) == Some(prev_ref),
                reject(format!("non-main ref `{name}` mutated or dropped"))
            );
        }
    }
    for name in next_refs.into_iter().flatten().map(|(k, _)| k) {
        if name != "main" {
            ensure!(
                prior_refs.is_some_and(|m| m.contains_key(name)),
                reject(format!("cannot create non-main ref `{name}`"))
            );
        }
    }
    Ok(())
}

/// Enforces the `MAINTAIN` physical-equivalence contract between `prior` and `next`.
///
/// Permits ONLY:
/// 1. Pure snapshot expiration (head, sequence, `next-row-id`, and `refs` unchanged; only
///    unreferenced historical snapshots removed; surviving snapshots byte-identical), or
/// 2. A single logical-row-equivalent `operation = "replace"` compaction snapshot advancing
///    directly from `prior.current()` without dropping prior snapshots, preserving v2/v3
///    row-lineage invariants, non-increasing delete counts, and exact live logical row count.
pub fn verify_maintain_transition(prior: &TableMetadata, next: &TableMetadata) -> Result<()> {
    let (p_json, n_json) = (prior.json(), next.json());
    ensure!(
        prior.format() == next.format()
            && p_json["table-uuid"] == n_json["table-uuid"]
            && p_json["location"] == n_json["location"]
            && prior.schema_id() == next.schema_id()
            && p_json["schemas"] == n_json["schemas"]
            && p_json["last-column-id"] == n_json["last-column-id"]
            && p_json["last-partition-id"] == n_json["last-partition-id"]
            && p_json["partition-specs"] == n_json["partition-specs"]
            && p_json["default-spec-id"] == n_json["default-spec-id"]
            && p_json["sort-orders"] == n_json["sort-orders"]
            && p_json["default-sort-order-id"] == n_json["default-sort-order-id"]
            && p_json.get("encryption-keys") == n_json.get("encryption-keys"),
        reject("format, identity, schema, spec, sort, or encryption mutation is forbidden")
    );
    ensure!(
        table_properties(prior) == table_properties(next),
        reject("cannot alter table properties")
    );
    if let (Some(p_ts), Some(n_ts)) = (
        p_json.get("last-updated-ms").and_then(Value::as_i64),
        n_json.get("last-updated-ms").and_then(Value::as_i64),
    ) {
        ensure!(n_ts >= p_ts, reject("last-updated-ms regressed"));
    }

    let prior_ids: BTreeSet<i64> = prior.snapshots().keys().copied().collect();
    let next_ids: BTreeSet<i64> = next.snapshots().keys().copied().collect();
    let prior_snaps = snapshot_json_map(p_json);
    for (&id, &next_snap_val) in &snapshot_json_map(n_json) {
        if let Some(&prior_snap_val) = prior_snaps.get(&id) {
            ensure!(
                prior_snap_val == next_snap_val,
                reject(format!("retained snapshot {id} was mutated in place"))
            );
        }
    }
    verify_snapshot_log_targets(n_json, &next_ids)?;

    let added: Vec<i64> = next_ids.difference(&prior_ids).copied().collect();
    if added.is_empty() {
        ensure!(
            prior.current().map(|s| s.snapshot_id) == next.current().map(|s| s.snapshot_id)
                && p_json["last-sequence-number"] == n_json["last-sequence-number"]
                && p_json.get("next-row-id") == n_json.get("next-row-id")
                && p_json.get("refs") == n_json.get("refs"),
            reject("expiration cannot alter head, sequence, or refs")
        );
        return Ok(());
    }

    ensure!(
        added.len() == 1 && prior_ids.is_subset(&next_ids),
        reject("replace must add exactly 1 snapshot without dropping history")
    );
    let new_id = added[0];
    let new_snap = next
        .snapshots()
        .get(&new_id)
        .ok_or_raise(|| reject("missing new snapshot"))?;
    let prior_head = prior
        .current()
        .ok_or_raise(|| reject("cannot replace an empty table"))?;
    let expected_seq = p_json["last-sequence-number"]
        .as_u64()
        .and_then(|n| n.checked_add(1))
        .ok_or_raise(|| reject("missing or overflowing prior last-sequence-number"))?;
    ensure!(
        next.current().map(|s| s.snapshot_id) == Some(new_id)
            && new_snap.parent_snapshot_id == Some(prior_head.snapshot_id)
            && new_snap.sequence_number == expected_seq
            && n_json["last-sequence-number"].as_u64() == Some(expected_seq)
            && !prior
                .snapshots()
                .values()
                .any(|s| s.parent_snapshot_id == Some(new_id)),
        reject("replace snapshot must advance monotonically from head")
    );
    let expected_schema = prior_head.schema_id.or(Some(prior.schema_id()));
    ensure!(
        new_snap.schema_id == Some(prior.schema_id()) || new_snap.schema_id == expected_schema,
        reject("replace snapshot schema-id mismatch")
    );

    let next_total = verify_replace_summary(prior_head, new_snap)?;
    if prior.format() == 2 {
        ensure!(
            new_snap.first_row_id.is_none()
                && new_snap.added_rows.is_none()
                && n_json.get("next-row-id").is_none(),
            reject("unexpected v3 row lineage on v2 table")
        );
    } else {
        let p_next_row = prior
            .next_row_id()
            .ok_or_raise(|| reject("missing prior v3 next-row-id"))?;
        let added_rows = new_snap
            .added_rows
            .ok_or_raise(|| reject("v3 replace snapshot missing added-rows"))?;
        let expected_next_row = p_next_row
            .checked_add(added_rows)
            .ok_or_raise(|| reject("v3 next-row-id overflow"))?;
        ensure!(
            new_snap.first_row_id == Some(p_next_row)
                && next.next_row_id() == Some(expected_next_row)
                && added_rows <= next_total,
            reject("invalid v3 row-lineage allocation on replace")
        );
    }
    verify_replace_refs(p_json, n_json, new_id)
}

/// Verifies `goose.managed_by` write ownership against raw `metadata.json` without extra I/O.
pub fn verify_metadata_write_ownership(
    table: &str,
    meta: &Value,
    origin: Option<&WriteOrigin>,
) -> Result<()> {
    let parsed = TableMetadata::validate(meta.clone())
        .map_err(|e| FlockError::new(format!("invalid Iceberg metadata for `{table}`: {e:#}")))?;
    let default_origin = WriteOrigin::managed(MANAGED_BY_GOOSEFLOW);
    let write_origin = origin.unwrap_or(&default_origin);
    check_managed_write(table, &table_properties(&parsed), write_origin)
        .map_err(|e| FlockError::new(format!("MAINTAIN ownership check failed: {e}")))?;
    Ok(())
}

/// Dispatches an out-of-budget heavy re-clustering job (`OPTIMIZE TABLE <table_rel>`) to Flock.
pub fn dispatch_recluster(
    executor: &impl FlockExecutor,
    table: &str,
    sql: &str,
    limits: JobLimits,
) -> Result<FlockJobRecord> {
    dispatch_recluster_with_origin(executor, table, sql, limits, None)
}

/// Validates and dispatches a heavy `OPTIMIZE TABLE` job over Flock `/api/v1/jobs`,
/// propagating an explicit [`WriteOrigin`] (e.g. [`WriteOrigin::Override`] for authorized
/// cross-manager `MAINTAIN` on Postberg-owned tables).
pub fn dispatch_recluster_with_origin(
    executor: &impl FlockExecutor,
    table: &str,
    sql: &str,
    limits: JobLimits,
    origin: Option<&WriteOrigin>,
) -> Result<FlockJobRecord> {
    dispatch_recluster_with_options(executor, table, sql, limits, origin, None, None)
}

/// Validates and dispatches a heavy `OPTIMIZE TABLE` job over Flock `/api/v1/jobs` with
/// optional [`WriteOrigin`], deterministic `idempotency_key`, and wall-clock `deadline`
/// (cancelling the remote job on timeout).
pub fn dispatch_recluster_with_options(
    executor: &impl FlockExecutor,
    table: &str,
    sql: &str,
    limits: JobLimits,
    origin: Option<&WriteOrigin>,
    idempotency_key: Option<String>,
    deadline: Option<Instant>,
) -> Result<FlockJobRecord> {
    ensure!(
        !sql.chars()
            .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
            && !sql.contains("--")
            && !sql.contains("/*")
            && !sql.contains("*/"),
        FlockError::new(format!("refusing unsafe maintenance SQL for `{table}`"))
    );
    let trimmed = sql.trim();
    let body = trimmed.strip_suffix(';').unwrap_or(trimmed).trim();
    ensure!(
        !body.contains(';'),
        FlockError::new(format!("refusing multi-statement SQL for `{table}`"))
    );
    let rest = body
        .get(..15)
        .filter(|prefix| prefix.eq_ignore_ascii_case("OPTIMIZE TABLE "))
        .map(|_| body[15..].trim())
        .ok_or_raise(|| {
            FlockError::new(format!("refusing non-OPTIMIZE SQL for `{table}`: `{body}`"))
        })?;
    let parts: Vec<&str> = table.trim().split('.').map(str::trim).collect();
    ensure!(
        !parts.is_empty() && parts.iter().all(|seg| !seg.is_empty()),
        FlockError::new(format!("invalid table relation `{table}`"))
    );
    let norm_table = parts.join(".");
    let expected_quoted = quote_sql_relation(&norm_table);
    ensure!(
        rest == expected_quoted || rest == norm_table,
        FlockError::new(format!(
            "OPTIMIZE target `{rest}` does not match authorized table `{norm_table}`"
        ))
    );
    let write_origin = origin.map_or_else(crate::client::gooseflow_origin, |o| {
        Some(crate::client::ManagedOrigin::from_write_origin(o))
    });
    let job = executor.submit_and_wait_with_deadline(
        &FlockJobRequest {
            write_origin,
            sql: format!("OPTIMIZE TABLE {expected_quoted}"),
            limits,
            idempotency_key,
            ..Default::default()
        },
        deadline,
    )?;
    ensure!(
        job.state == FlockJobState::Succeeded,
        FlockError::new(format!(
            "delegated recluster for `{table}` failed (state={:?}): {:?}",
            job.state, job.error
        ))
    );
    Ok(job)
}

fn prune_expired_metadata(
    root: &mut serde_json::Map<String, Value>,
    drop_set: &BTreeSet<i64>,
    prev_ts: i64,
    prev_loc: &str,
    next_ts: i64,
) {
    if let Some(snaps) = root.get_mut("snapshots").and_then(Value::as_array_mut) {
        snaps.retain(|s| {
            s.get("snapshot-id")
                .and_then(Value::as_i64)
                .is_none_or(|id| !drop_set.contains(&id))
        });
    }
    let remaining: BTreeSet<i64> = root
        .get("snapshots")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|s| s.get("snapshot-id").and_then(Value::as_i64))
        .collect();
    if let Some(log) = root.get_mut("snapshot-log").and_then(Value::as_array_mut) {
        log.retain(|entry| {
            entry
                .get("snapshot-id")
                .and_then(Value::as_i64)
                .is_some_and(|id| remaining.contains(&id))
        });
    }
    for key in ["statistics", "partition-statistics"] {
        if let Some(stats) = root.get_mut(key).and_then(Value::as_array_mut) {
            stats.retain(|e| {
                e.get("snapshot-id")
                    .and_then(Value::as_i64)
                    .is_none_or(|id| !drop_set.contains(&id))
            });
        }
    }
    root.insert("last-updated-ms".to_owned(), json!(next_ts));
    let max_prev = root
        .get("properties")
        .and_then(Value::as_object)
        .and_then(|p| p.get("write.metadata.previous-versions-max"))
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(DEFAULT_PREVIOUS_METADATA_VERSIONS_MAX);
    if let Some(arr) = root
        .entry("metadata-log")
        .or_insert_with(|| Value::Array(Vec::new()))
        .as_array_mut()
    {
        arr.push(json!({"timestamp-ms": prev_ts, "metadata-file": prev_loc}));
        if max_prev == 0 {
            arr.clear();
        } else if arr.len() > max_prev {
            arr.drain(..arr.len() - max_prev);
        }
    }
}

impl S3CasWarehouse {
    /// Verifies that `origin` (defaulting to GooseFlow) is authorized to mutate `table`'s
    /// Iceberg metadata under `goose.managed_by` ownership fencing.
    pub fn check_maintain_ownership(
        &self,
        table: &str,
        meta: &TableMetadata,
        origin: Option<&WriteOrigin>,
    ) -> Result<()> {
        let default_origin = WriteOrigin::managed(MANAGED_BY_GOOSEFLOW);
        let write_origin = origin.unwrap_or(&default_origin);
        check_managed_write(table, &table_properties(meta), write_origin)
            .map_err(|e| FlockError::new(format!("MAINTAIN ownership check failed: {e}")))?;
        Ok(())
    }

    /// Expires unprotected old snapshots using `commit_table_from_loaded` under the strict
    /// `MAINTAIN` contract, automatically rebasing on concurrent OCC conflicts.
    pub fn expire_snapshots_maintain(
        &self,
        table: &str,
        policy: &AutoOptimizePolicy,
        now_ms: i64,
        origin: Option<&WriteOrigin>,
        max_retries: usize,
    ) -> Result<ExpireMaintainOutcome> {
        self.expire_snapshots_maintain_until(table, policy, now_ms, origin, max_retries, None)
    }

    /// Deadline-bounded variant of [`Self::expire_snapshots_maintain`] that fails closed before
    /// starting or committing an OCC attempt once `deadline` has elapsed.
    pub fn expire_snapshots_maintain_until(
        &self,
        table: &str,
        policy: &AutoOptimizePolicy,
        now_ms: i64,
        origin: Option<&WriteOrigin>,
        max_retries: usize,
        deadline: Option<Instant>,
    ) -> Result<ExpireMaintainOutcome> {
        policy.validate()?;
        ensure!(
            now_ms >= 0,
            FlockError::new(format!("negative clock now_ms={now_ms}"))
        );
        let ident = self.resolve_ident(table)?;
        let default_origin = WriteOrigin::managed(MANAGED_BY_GOOSEFLOW);
        let write_origin = origin.unwrap_or(&default_origin);
        let options = CommitOptions::new().with_write_origin(write_origin.clone());

        for attempt in 0..=max_retries {
            if deadline.is_some_and(|dl| Instant::now() >= dl) {
                bail!(FlockError::new(format!(
                    "MAINTAIN snapshot expiration deadline expired for `{table}` ({ident})"
                )));
            }
            let loaded = self.catalog().load_table(&ident).map_err(|e| {
                FlockError::new(format!(
                    "loading iceberg-s3 table `{table}` ({ident}) for expiration: {e:#}"
                ))
            })?;
            check_managed_write(table, &table_properties(&loaded.metadata), write_origin)
                .map_err(|e| FlockError::new(format!("MAINTAIN ownership check failed: {e}")))?;

            let health = evaluate_table_health(&loaded.metadata, now_ms, policy)?;
            if health.expirable_snapshot_ids.is_empty() {
                return Ok(ExpireMaintainOutcome::NoOp);
            }
            let drop_set: BTreeSet<i64> = health.expirable_snapshot_ids.iter().copied().collect();
            let mut next_json = loaded.metadata.json().clone();
            let prev_ts = next_json
                .get("last-updated-ms")
                .and_then(Value::as_i64)
                .unwrap_or(now_ms);
            let next_ts = now_ms.max(prev_ts.saturating_add(1));
            let root = next_json
                .as_object_mut()
                .ok_or_raise(|| FlockError::new("Iceberg metadata root is not a JSON object"))?;
            prune_expired_metadata(
                root,
                &drop_set,
                prev_ts,
                &loaded.pointer.metadata_location,
                next_ts,
            );

            let validated = TableMetadata::validate(next_json).map_err(|e| {
                FlockError::new(format!(
                    "validating expired metadata for `{table}` ({ident}): {e:#}"
                ))
            })?;
            verify_maintain_transition(&loaded.metadata, &validated)?;
            if deadline.is_some_and(|dl| Instant::now() >= dl) {
                bail!(FlockError::new(format!(
                    "MAINTAIN snapshot expiration deadline expired before commit for `{table}` ({ident})"
                )));
            }

            match self
                .catalog()
                .commit_table_from_loaded(&ident, &loaded, &validated, &options)
            {
                Ok(committed) => {
                    return Ok(ExpireMaintainOutcome::Expired {
                        removed_snapshot_ids: health.expirable_snapshot_ids,
                        metadata_version: committed.pointer.metadata_version,
                        retries: attempt,
                    });
                }
                Err(S3CasError::CommitConflict { .. }) => continue,
                Err(err) => {
                    bail!(FlockError::new(format!(
                        "committing MAINTAIN expiration for `{table}` ({ident}): {err}"
                    )));
                }
            }
        }
        bail!(FlockError::new(format!(
            "MAINTAIN snapshot expiration for `{table}` ({ident}) exceeded {max_retries} OCC retries"
        )))
    }
}
