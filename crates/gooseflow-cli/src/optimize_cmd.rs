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

//! Single-shot `gooseflow optimize` CLI and serverless Auto-Optimize execution driver.

use std::path::PathBuf;
use std::time::Duration;
use std::time::Instant;

use gooseflow_flock::AutoOptimizeDecision;
use gooseflow_flock::AutoOptimizePolicy;
use gooseflow_flock::ExpireMaintainOutcome;
use gooseflow_flock::FlockClientConfig;
use gooseflow_flock::FlockError;
use gooseflow_flock::HttpFlockClient;
use gooseflow_flock::InPlaceCompactOutcome;
use gooseflow_flock::JobLimits;
use gooseflow_flock::Result;
use gooseflow_flock::WriteOrigin;
use gooseflow_flock::current_utc_ms;
use gooseflow_flock::dispatch_recluster_with_options;
use gooseflow_flock::error::OptionExt;
use gooseflow_flock::error::ResultExt;
use gooseflow_flock::error::bail;
use gooseflow_flock::error::ensure;
use gooseflow_flock::evaluate_table_health_json;
use gooseflow_flock::load_goosefile_spec_with_profile;
use gooseflow_flock::loader::FlockConnectionRequest;
use gooseflow_flock::loader::GoosefileSpecExt;
use gooseflow_flock::loader::goosefile_compute_connection;
use gooseflow_flock::loader::resolve_flock_connection;
use gooseflow_flock::loader::warehouse_from_spec;
use gooseflow_flock::non_empty_env;
use gooseflow_flock::optimize_idempotency_key;
use gooseflow_flock::plan_auto_optimize;
use gooseflow_flock::sql_ast::quote_sql_relation;
use gooseflow_flock::verify_metadata_write_ownership;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::to_value;

pub const OPTIMIZE_HELP: &str = "Usage:
  gooseflow optimize [OPTIONS]

Single-shot metadata-only Auto-Optimize evaluator & MAINTAIN driver:
  -w, --workspace PATH         Goosefile.toml (default: GOOSE_WORKSPACE or ./Goosefile.toml)
  --profile NAME               Workspace profile (GOOSE_PROFILE)
  --table TABLE                Target table to evaluate (repeatable; env: GOOSEFLOW_OPTIMIZE_TABLES)
  --dry-run                    Evaluate metadata and emit plan without mutating tables
  --override-ownership         Authorize cross-manager MAINTAIN (e.g. Postberg-owned tables)
  --small-file-threshold N     Trigger threshold for small data files (standard summary or goose.small_data_files)
  --puffin-dv-threshold N      Trigger threshold for delete/DV files (total-delete-files or goose.puffin_dv_files)
  --delete-ratio-bps N         Trigger threshold for delete row ratio in bps (0..=10000)
  --unclustered-mb N           Trigger threshold for goose.unclustered_bytes in MiB
  --memory-budget-mb N         In-place serverless memory budget in MiB before delegating
  --min-snapshots N            Minimum snapshots retained per branch
  --max-snapshot-age-ms N      Minimum snapshot age in ms before expiration
  --max-retries N              OCC CAS retry cap (default: 3)
  -C, --connect TARGET         Coordinator URL or named connection (GOOSE_CONNECT)
  --connection NAME            Named Flock connection in goose.toml/config.toml (GOOSE_CONNECTION)
  --endpoint URL               Explicit GooseDB /api/v1/jobs endpoint for heavy recluster delegation
  --token SECRET               Explicit bearer token (GOOSE_TOKEN)
  --token-file PATH            Bearer token file path (GOOSE_TOKEN_FILE)
  --token-env VAR              Bearer token environment variable
  --tenant ID                  Optional Flock gateway tenant header
  --timeout-ms N               HTTP timeout in ms
  --now-ms N                   Override evaluation clock (UTC epoch ms)";

fn default_max_retries() -> usize {
    3
}

/// Request payload shared between `gooseflow optimize` CLI flags and AWS Lambda events.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OptimizeRunRequest {
    #[serde(default)]
    pub workspace: Option<PathBuf>,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub tables: Vec<String>,
    #[serde(default)]
    pub policy: AutoOptimizePolicy,
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default)]
    pub override_ownership: bool,
    #[serde(default = "default_max_retries")]
    pub max_retries: usize,
    #[serde(default)]
    pub connect: Option<String>,
    #[serde(default)]
    pub connection: Option<String>,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default)]
    pub token_file: Option<PathBuf>,
    #[serde(default)]
    pub token_env: Option<String>,
    #[serde(default)]
    pub tenant: Option<String>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub now_ms: Option<i64>,
    /// Optional wall-clock invocation deadline (e.g. from AWS Lambda
    /// `Lambda-Runtime-Deadline-Ms`).
    #[serde(skip)]
    pub deadline: Option<Instant>,
}

impl Default for OptimizeRunRequest {
    fn default() -> Self {
        Self {
            workspace: None,
            profile: None,
            tables: Vec::new(),
            policy: AutoOptimizePolicy::default(),
            dry_run: false,
            override_ownership: false,
            max_retries: default_max_retries(),
            connect: None,
            connection: None,
            endpoint: None,
            token: None,
            token_file: None,
            token_env: None,
            tenant: None,
            timeout_ms: None,
            now_ms: None,
            deadline: None,
        }
    }
}

/// Per-table execution summary emitted by `execute_optimize_run`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OptimizeTableReport {
    pub table: String,
    pub decision: AutoOptimizeDecision,
    pub action_taken: String,
    pub expired_snapshots: Vec<i64>,
    pub delegated_job_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compact_outcome: Option<InPlaceCompactOutcome>,
    pub dry_run: bool,
    pub elapsed_ms: u64,
}

/// Top-level JSON report returned by `gooseflow optimize` and AWS Lambda invocations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OptimizeRunReport {
    pub now_ms: i64,
    pub dry_run: bool,
    pub tables: Vec<OptimizeTableReport>,
}

fn resolve_tables(req: &OptimizeRunRequest, configured: Vec<String>) -> Result<Vec<String>> {
    if !req.tables.is_empty() {
        return Ok(req.tables.clone());
    }
    if let Some(raw) = non_empty_env("GOOSEFLOW_OPTIMIZE_TABLES") {
        let parsed: Vec<String> = raw
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        if !parsed.is_empty() {
            return Ok(parsed);
        }
    }
    ensure!(
        !configured.is_empty(),
        FlockError::new(
            "no target tables specified; pass --table TABLE or set GOOSEFLOW_OPTIMIZE_TABLES"
        )
    );
    Ok(configured)
}

struct PlannedTable {
    table: String,
    decision: AutoOptimizeDecision,
    started: Instant,
}

/// Executes one metadata-first `Auto-Optimize` pass across all target tables.
///
/// Preflight-validates existence, health, `read_only` catalog guards, `goose.managed_by`
/// ownership fencing, and compute connectivity across all target tables before mutating any table.
pub fn execute_optimize_run(req: &OptimizeRunRequest) -> Result<OptimizeRunReport> {
    req.policy.validate()?;
    if let Some(ms) = req.timeout_ms {
        ensure!(ms > 0, FlockError::new("--timeout-ms must be > 0"));
    }
    if let Some(tenant) = &req.tenant {
        ensure!(
            !tenant.trim().is_empty(),
            FlockError::new("--tenant cannot be empty")
        );
    }
    if let Some(dl) = req.deadline {
        ensure!(
            Instant::now() < dl,
            FlockError::new("Auto-Optimize deadline expired before execution")
        );
    }
    let now_ms = req.now_ms.unwrap_or_else(current_utc_ms);
    ensure!(
        now_ms >= 0,
        FlockError::new(format!("negative clock now_ms={now_ms}"))
    );
    let workspace = req
        .workspace
        .clone()
        .or_else(|| non_empty_env("GOOSE_WORKSPACE").map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("Goosefile.toml"));
    let profile = req
        .profile
        .clone()
        .or_else(|| non_empty_env("GOOSE_PROFILE"));
    let spec = load_goosefile_spec_with_profile(&workspace, profile.as_deref())?;
    let warehouse = warehouse_from_spec(&workspace, &spec)?
        .ok_or_raise(|| FlockError::new("Goosefile.toml defines no Iceberg warehouse catalog"))?;
    let raw_tables = resolve_tables(req, warehouse.configured_table_names())?;
    let origin = req.override_ownership.then_some(WriteOrigin::Override);

    // Phase 1: Metadata-only preflight across all tables before issuing any mutation.
    let mut planned = Vec::with_capacity(raw_tables.len());
    let mut needs_client = false;
    let mut may_delegate = false;
    for raw_table in raw_tables {
        let started = Instant::now();
        let table = spec.qualify(&raw_table, false)?;
        let Some(meta) = warehouse.load_table_metadata(&table)? else {
            bail!(FlockError::new(format!(
                "Iceberg table `{table}` not found in warehouse"
            )));
        };
        let health = evaluate_table_health_json(&meta, now_ms, &req.policy)?;
        let decision = plan_auto_optimize(&table, &health, &req.policy)?;

        if !req.dry_run {
            let needs_write = !matches!(decision, AutoOptimizeDecision::NoOp { .. });
            let needs_expire = match &decision {
                AutoOptimizeDecision::ExpireSnapshots { .. } => true,
                AutoOptimizeDecision::InPlaceMaintain {
                    expirable_snapshot_ids,
                    ..
                }
                | AutoOptimizeDecision::DelegateRecluster {
                    expirable_snapshot_ids,
                    ..
                } => !expirable_snapshot_ids.is_empty(),
                AutoOptimizeDecision::NoOp { .. } => false,
            };
            if needs_write {
                spec.qualify(&table, true)?;
                verify_metadata_write_ownership(&table, &meta, origin.as_ref())?;
                if matches!(decision, AutoOptimizeDecision::InPlaceMaintain { .. }) {
                    warehouse.s3_cas_warehouse(&table, true)?.ok_or_raise(|| {
                        FlockError::new(format!(
                            "table `{table}` requires an iceberg-s3 catalog for in-place MAINTAIN"
                        ))
                    })?;
                    may_delegate = true;
                }
                if matches!(decision, AutoOptimizeDecision::DelegateRecluster { .. }) {
                    let _ = warehouse.s3_cas_warehouse(&table, true)?;
                    needs_client = true;
                }
            }
            if needs_expire {
                warehouse.s3_cas_warehouse(&table, true)?.ok_or_raise(|| {
                    FlockError::new(format!(
                        "table `{table}` requires an iceberg-s3 catalog for MAINTAIN expiration"
                    ))
                })?;
            }
        }
        planned.push(PlannedTable {
            table,
            decision,
            started,
        });
    }

    let mut deferred_client_err: Option<String> = None;
    let client = if needs_client || may_delegate {
        let compute_conn = goosefile_compute_connection(&spec);
        let resolve_res = resolve_flock_connection(&FlockConnectionRequest {
            explicit_connect: req.connect.as_deref(),
            explicit_endpoint: req.endpoint.as_deref(),
            explicit_connection: req.connection.as_deref(),
            goosefile_compute: compute_conn.as_deref(),
            explicit_client_config: None,
            explicit_token: req.token.as_deref(),
            explicit_token_file: req.token_file.as_deref(),
            explicit_token_env: req.token_env.as_deref(),
            explicit_timeout_ms: req.timeout_ms,
            allow_default_connection: true,
        })
        .and_then(|resolved_opt| match resolved_opt {
            Some(resolved) => {
                let mut cfg = FlockClientConfig::new(resolved.endpoint);
                if let Some(ms) = resolved.timeout_ms {
                    ensure!(ms > 0, FlockError::new("--timeout-ms must be > 0"));
                    cfg.read_timeout = Duration::from_millis(ms);
                }
                cfg.bearer_token = resolved.bearer_token;
                let tenant = req.tenant.as_deref().map(|t| t.trim().to_owned());
                Ok(Some(
                    HttpFlockClient::new(cfg)?
                        .with_tenant(tenant)
                        .with_deadline(req.deadline),
                ))
            }
            None => Ok(None),
        });
        match resolve_res {
            Ok(Some(http)) => Some(http),
            Ok(None) if needs_client => {
                bail!(FlockError::new(
                    "recluster delegation requires --endpoint or --connection"
                ))
            }
            Ok(None) => None,
            Err(err) if needs_client => return Err(err),
            Err(err) => {
                // Defer connection resolution failures when only in-place maintenance was planned;
                // pure local compaction must not fail Phase 1 if a shared Goosefile declares a
                // `[compute]` connection unavailable in a serverless Lambda container.
                deferred_client_err = Some(format!("{err}"));
                None
            }
        }
    } else {
        None
    };

    // Phase 2: Execute planned maintenance actions.
    let mut reports = Vec::with_capacity(planned.len());
    for item in planned {
        let PlannedTable {
            table,
            decision,
            started,
        } = item;
        let mut expired_snapshots = Vec::new();
        let mut delegated_job_id = None;
        let mut compact_outcome = None;
        let action_taken = if req.dry_run {
            "dry_run".to_owned()
        } else {
            match &decision {
                AutoOptimizeDecision::NoOp { .. } => "noop".to_owned(),
                AutoOptimizeDecision::ExpireSnapshots { .. } => {
                    let s3 = warehouse
                        .s3_cas_warehouse(&table, true)?
                        .ok_or_raise(|| FlockError::new("missing iceberg-s3 warehouse"))?;
                    match s3.expire_snapshots_maintain_until(
                        &table,
                        &req.policy,
                        now_ms,
                        origin.as_ref(),
                        req.max_retries,
                        req.deadline,
                    )? {
                        ExpireMaintainOutcome::NoOp => "noop".to_owned(),
                        ExpireMaintainOutcome::Expired {
                            removed_snapshot_ids,
                            ..
                        } => {
                            expired_snapshots = removed_snapshot_ids;
                            "expired_snapshots".to_owned()
                        }
                    }
                }
                AutoOptimizeDecision::InPlaceMaintain {
                    expirable_snapshot_ids,
                    health,
                    ..
                } => {
                    let s3 = warehouse
                        .s3_cas_warehouse(&table, true)?
                        .ok_or_raise(|| FlockError::new("missing iceberg-s3 warehouse"))?;
                    // Expire eligible snapshots BEFORE in-place compaction so stale historical
                    // manifests are pruned in O(1) before compaction reads metadata, then
                    // expire any prior head superseded by a newly committed compaction snapshot.
                    if !expirable_snapshot_ids.is_empty()
                        && let ExpireMaintainOutcome::Expired {
                            removed_snapshot_ids,
                            ..
                        } = s3.expire_snapshots_maintain_until(
                            &table,
                            &req.policy,
                            now_ms,
                            origin.as_ref(),
                            req.max_retries,
                            req.deadline,
                        )?
                    {
                        expired_snapshots.extend(removed_snapshot_ids);
                    }
                    if let Some(dl) = req.deadline {
                        ensure!(
                            Instant::now() < dl,
                            FlockError::new(format!(
                                "in-place MAINTAIN compaction deadline expired for `{table}`"
                            ))
                        );
                    }
                    let compact_out = s3.compact_in_place_maintain_until(
                        &table,
                        &req.policy,
                        now_ms,
                        origin.as_ref(),
                        req.max_retries,
                        req.deadline,
                    )?;
                    if matches!(compact_out, InPlaceCompactOutcome::Compacted { .. })
                        && let ExpireMaintainOutcome::Expired {
                            removed_snapshot_ids,
                            ..
                        } = s3.expire_snapshots_maintain_until(
                            &table,
                            &req.policy,
                            now_ms,
                            origin.as_ref(),
                            req.max_retries,
                            req.deadline,
                        )?
                    {
                        expired_snapshots.extend(removed_snapshot_ids);
                    }
                    let action = match &compact_out {
                        InPlaceCompactOutcome::Compacted { .. } => {
                            if expired_snapshots.is_empty() {
                                "compacted_in_place".to_owned()
                            } else {
                                "compacted_in_place_and_expired_snapshots".to_owned()
                            }
                        }
                        InPlaceCompactOutcome::RequiresDelegation { reason } => {
                            let http = client.as_ref().ok_or_raise(|| {
                                let detail = deferred_client_err
                                    .as_deref()
                                    .map(|e| format!(" ({e})"))
                                    .unwrap_or_default();
                                FlockError::new(format!(
                                    "in-place MAINTAIN for `{table}` requires compute delegation ({reason}); configure --endpoint, --connection, or Goosefile compute{detail}"
                                ))
                            })?;
                            let sql = format!("OPTIMIZE TABLE {}", quote_sql_relation(&table));
                            let idem = optimize_idempotency_key(
                                &table,
                                health.current_snapshot_id,
                                origin.as_ref(),
                            );
                            let job = dispatch_recluster_with_options(
                                http,
                                &table,
                                &sql,
                                JobLimits::default(),
                                origin.as_ref(),
                                Some(idem),
                                req.deadline,
                            )?;
                            delegated_job_id = Some(job.job_id);
                            if expired_snapshots.is_empty() {
                                "delegated_recluster".to_owned()
                            } else {
                                "delegated_recluster_and_expired_snapshots".to_owned()
                            }
                        }
                        InPlaceCompactOutcome::NoOp => {
                            if expired_snapshots.is_empty() {
                                "noop".to_owned()
                            } else {
                                "expired_snapshots".to_owned()
                            }
                        }
                    };
                    compact_outcome = Some(compact_out);
                    action
                }
                AutoOptimizeDecision::DelegateRecluster {
                    sql,
                    expirable_snapshot_ids,
                    health,
                    ..
                } => {
                    let http = client
                        .as_ref()
                        .ok_or_raise(|| FlockError::new("missing Flock HTTP client"))?;
                    let idem = optimize_idempotency_key(
                        &table,
                        health.current_snapshot_id,
                        origin.as_ref(),
                    );
                    let job = dispatch_recluster_with_options(
                        http,
                        &table,
                        sql,
                        JobLimits::default(),
                        origin.as_ref(),
                        Some(idem),
                        req.deadline,
                    )?;
                    delegated_job_id = Some(job.job_id);
                    if !expirable_snapshot_ids.is_empty() {
                        let s3 = warehouse
                            .s3_cas_warehouse(&table, true)?
                            .ok_or_raise(|| FlockError::new("missing iceberg-s3 warehouse"))?;
                        if let ExpireMaintainOutcome::Expired {
                            removed_snapshot_ids,
                            ..
                        } = s3.expire_snapshots_maintain_until(
                            &table,
                            &req.policy,
                            now_ms,
                            origin.as_ref(),
                            req.max_retries,
                            req.deadline,
                        )? {
                            expired_snapshots = removed_snapshot_ids;
                        }
                    }
                    "delegated_recluster".to_owned()
                }
            }
        };
        reports.push(OptimizeTableReport {
            table,
            decision,
            action_taken,
            expired_snapshots,
            delegated_job_id,
            compact_outcome,
            dry_run: req.dry_run,
            elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        });
    }
    Ok(OptimizeRunReport {
        now_ms,
        dry_run: req.dry_run,
        tables: reports,
    })
}

fn parse_u64_flag(flag: &str, raw: &str) -> Result<u64> {
    raw.parse::<u64>()
        .or_raise(|| FlockError::new(format!("invalid integer for {flag}: `{raw}`")))
}

/// Parses `gooseflow optimize [OPTIONS]` flags (`--flag val` and `--flag=val`) and runs one pass.
pub fn run_optimize_cli(args: &[String]) -> Result<Value> {
    let mut req = OptimizeRunRequest::default();
    let mut i = 0usize;
    while i < args.len() {
        let raw_arg = args[i].as_str();
        let (flag, inline_val) = if raw_arg.starts_with("--") {
            match raw_arg.split_once('=') {
                Some((k, v)) => (k, Some(v)),
                None => (raw_arg, None),
            }
        } else {
            (raw_arg, None)
        };
        let take = |name: &str, inline: Option<&str>, idx: &mut usize| -> Result<String> {
            if let Some(v) = inline {
                return Ok(v.to_owned());
            }
            *idx += 1;
            args.get(*idx)
                .cloned()
                .ok_or_raise(|| FlockError::new(format!("missing value for {name}")))
        };
        match flag {
            "-w" | "--workspace" => {
                req.workspace = Some(PathBuf::from(take(flag, inline_val, &mut i)?));
            }
            "--profile" => req.profile = Some(take(flag, inline_val, &mut i)?),
            "--table" => req.tables.push(take(flag, inline_val, &mut i)?),
            "--dry-run" => {
                ensure!(
                    inline_val.is_none(),
                    FlockError::new("--dry-run does not take a value")
                );
                req.dry_run = true;
            }
            "--override-ownership" => {
                ensure!(
                    inline_val.is_none(),
                    FlockError::new("--override-ownership does not take a value")
                );
                req.override_ownership = true;
            }
            "--small-file-threshold" => {
                let v = take(flag, inline_val, &mut i)?;
                req.policy.small_file_threshold = parse_u64_flag(flag, &v)?;
            }
            "--puffin-dv-threshold" => {
                let v = take(flag, inline_val, &mut i)?;
                req.policy.puffin_dv_file_threshold = parse_u64_flag(flag, &v)?;
            }
            "--delete-ratio-bps" => {
                let v = take(flag, inline_val, &mut i)?;
                req.policy.delete_row_ratio_bps = v
                    .parse::<u32>()
                    .or_raise(|| FlockError::new(format!("invalid {flag}: `{v}`")))?;
            }
            "--unclustered-mb" => {
                let mb = parse_u64_flag(flag, &take(flag, inline_val, &mut i)?)?;
                req.policy.unclustered_bytes_threshold = mb
                    .checked_mul(1 << 20)
                    .ok_or_raise(|| FlockError::new("--unclustered-mb overflow"))?;
            }
            "--memory-budget-mb" => {
                let mb = parse_u64_flag(flag, &take(flag, inline_val, &mut i)?)?;
                req.policy.in_place_memory_budget_bytes = mb
                    .checked_mul(1 << 20)
                    .ok_or_raise(|| FlockError::new("--memory-budget-mb overflow"))?;
            }
            "--min-snapshots" => {
                let v = take(flag, inline_val, &mut i)?;
                req.policy.min_snapshots_to_keep = v
                    .parse::<usize>()
                    .or_raise(|| FlockError::new(format!("invalid {flag}: `{v}`")))?;
            }
            "--max-snapshot-age-ms" => {
                let v = take(flag, inline_val, &mut i)?;
                req.policy.max_snapshot_age_ms = parse_u64_flag(flag, &v)?;
            }
            "--max-retries" => {
                let v = take(flag, inline_val, &mut i)?;
                req.max_retries = v
                    .parse::<usize>()
                    .or_raise(|| FlockError::new(format!("invalid {flag}: `{v}`")))?;
            }
            "-C" | "--connect" => req.connect = Some(take(flag, inline_val, &mut i)?),
            "--connection" => req.connection = Some(take(flag, inline_val, &mut i)?),
            "--endpoint" => req.endpoint = Some(take(flag, inline_val, &mut i)?),
            "--token" => req.token = Some(take(flag, inline_val, &mut i)?),
            "--token-file" => req.token_file = Some(PathBuf::from(take(flag, inline_val, &mut i)?)),
            "--token-env" => req.token_env = Some(take(flag, inline_val, &mut i)?),
            "--tenant" => req.tenant = Some(take(flag, inline_val, &mut i)?),
            "--timeout-ms" => {
                let v = take(flag, inline_val, &mut i)?;
                req.timeout_ms = Some(parse_u64_flag(flag, &v)?);
            }
            "--now-ms" => {
                let v = take(flag, inline_val, &mut i)?;
                req.now_ms = Some(
                    v.parse::<i64>()
                        .or_raise(|| FlockError::new(format!("invalid {flag}: `{v}`")))?,
                );
            }
            other => bail!(FlockError::new(format!(
                "unknown flag `{other}` for `gooseflow optimize`\n{OPTIMIZE_HELP}"
            ))),
        }
        i += 1;
    }
    let report = execute_optimize_run(&req)?;
    to_value(report).or_raise(|| FlockError::new("serializing optimize report JSON"))
}
