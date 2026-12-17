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

//! CLI handlers for `gooseflow flock <validate|plan|up|control|status|pause|resume|recompute>`
//! driving declarative SQL Flow Table cascades over Flock (`goose serve` `/api/v1/jobs`).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use gooseflow_flock::CascadeOrchestrator;
use gooseflow_flock::FlockClientConfig;
use gooseflow_flock::FlockControlOptions;
use gooseflow_flock::FlockController;
use gooseflow_flock::FlockError;
use gooseflow_flock::FlowTableModel;
use gooseflow_flock::HttpFlockClient;
use gooseflow_flock::Result as FlockResult;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::WarehouseStore;
use gooseflow_flock::build_cascade_plan;
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::current_utc_ms;
use gooseflow_flock::error::OptionExt;
use gooseflow_flock::error::ResultExt;
use gooseflow_flock::error::bail;
use gooseflow_flock::error::ensure;
use gooseflow_flock::load_catalog_state_file;
use gooseflow_flock::load_goosefile;
use gooseflow_flock::load_models_from_path;
use gooseflow_flock::load_warehouse_store;
use gooseflow_flock::save_catalog_state_file_atomic;
use serde_json::Value;
use serde_json::json;
use serde_json::to_value;

pub const FLOCK_HELP: &str = "Usage:
  gooseflow flock validate MODELS_PATH [--base TABLE]... [--goosefile PATH] [--endpoint URL] [--token-env VAR] [--timeout-ms N]
  gooseflow flock plan MODELS_PATH [--base TABLE]... [--catalog-state STATE.json] [--warehouse CONFIG.json]
  gooseflow flock up MODELS_PATH --endpoint URL [--base TABLE]... [--goosefile PATH] [--catalog-state STATE.json] [--warehouse CONFIG.json] [--dry-run] [--token-env VAR] [--timeout-ms N]
  gooseflow flock control MODELS_PATH [--endpoint URL] [--base TABLE]... [--goosefile PATH] [--catalog-state STATE.json] [--warehouse CONFIG.json] [--once | --max-ticks N] [--poll-interval-ms N] [--stop-when-idle] [--force] [--dry-run] [--token-env VAR] [--timeout-ms N]

  gooseflow flock status MODELS_PATH [--catalog-state STATE.json] [--warehouse CONFIG.json]
  gooseflow flock pause MODELS_PATH TABLE --catalog-state STATE.json [--reason TEXT]
  gooseflow flock resume MODELS_PATH TABLE --catalog-state STATE.json
  gooseflow flock recompute MODELS_PATH TABLE --catalog-state STATE.json [--cascade]

Subcommands:
  validate  Parse SQL models, verify cascading DAG & IVM capability, and optionally validate Goosefile on Flock
  plan      Compute cascading wave plan, DOWNSTREAM freshness inheritance, diamond CONSISTENT_ROOT_CUT, and rewritten SQL
  up        Execute cascading Flow Table waves against Flock (/api/v1/jobs) and materialize Apache Iceberg targets
  control   Run freshness-driven continuous Flow Table reconciliation loop against Flock (/api/v1/jobs)
  status    Inspect current snapshot, freshness, SLA breaches, blockers, and quality gates
  pause     Pause a Flow Table (and transitively fence its downstream consumers)
  resume    Resume a paused Flow Table
  recompute Request a forced FULL recomputation of a Flow Table (and optionally downstream with --cascade)

Note: `--warehouse CONFIG.json` supports both `local` Iceberg directories and serverless `iceberg-s3` S3-CAS catalogs.";

pub fn help_for_args(subcmd: &str, extra: &[String]) -> Option<&'static str> {
    if matches!(subcmd, "--help" | "-h") {
        return Some(FLOCK_HELP);
    }
    if extra.iter().any(|a| a == "--help" || a == "-h") {
        return match subcmd {
            "validate" => Some(
                "Usage:\n  gooseflow flock validate MODELS_PATH [--base TABLE]... [--goosefile PATH] [--endpoint URL] [--token-env VAR] [--timeout-ms N]\n\nParse SQL models, verify cascading DAG & IVM capability, and optionally validate a Goosefile on Flock.",
            ),
            "plan" => Some(
                "Usage:\n  gooseflow flock plan MODELS_PATH [--base TABLE]... [--catalog-state STATE.json] [--warehouse CONFIG.json]\n\nCompute cascading wave plan, DOWNSTREAM freshness inheritance, diamond CONSISTENT_ROOT_CUT, and rewritten SQL.",
            ),
            "up" => Some(
                "Usage:\n  gooseflow flock up MODELS_PATH --endpoint URL [--base TABLE]... [--goosefile PATH] [--catalog-state STATE.json] [--warehouse CONFIG.json] [--dry-run] [--token-env VAR] [--timeout-ms N]\n\nExecute cascading Flow Table waves against Flock (/api/v1/jobs), materialize Apache Iceberg tables, and persist lineage watermarks.",
            ),
            "control" => Some(
                "Usage:\n  gooseflow flock control MODELS_PATH [--endpoint URL] [--base TABLE]... [--goosefile PATH] [--catalog-state STATE.json] [--warehouse CONFIG.json] [--once | --max-ticks N] [--poll-interval-ms N] [--stop-when-idle] [--force] [--dry-run] [--token-env VAR] [--timeout-ms N]\n\nRun freshness-driven continuous Flow Table reconciliation loop against Flock (/api/v1/jobs).",
            ),
            "status" => Some(
                "Usage:\n  gooseflow flock status MODELS_PATH [--base TABLE]... [--catalog-state STATE.json] [--warehouse CONFIG.json]\n\nInspect current snapshot, freshness, SLA status, blockers, and quality gate results.",
            ),
            "pause" => Some(
                "Usage:\n  gooseflow flock pause MODELS_PATH TABLE --catalog-state STATE.json [--base TABLE]... [--reason TEXT] [--dry-run]\n\nPause a Flow Table and fence downstream consumers.",
            ),
            "resume" => Some(
                "Usage:\n  gooseflow flock resume MODELS_PATH TABLE --catalog-state STATE.json [--base TABLE]... [--dry-run]\n\nResume a paused Flow Table.",
            ),
            "recompute" => Some(
                "Usage:\n  gooseflow flock recompute MODELS_PATH TABLE --catalog-state STATE.json [--base TABLE]... [--cascade] [--dry-run]\n\nSchedule a forced FULL recomputation for a Flow Table (and optionally downstream consumers with --cascade).",
            ),
            _ => None,
        };
    }
    None
}

#[derive(Default)]
struct FlockFlags {
    base_tables: Vec<String>,
    catalog_state: Option<PathBuf>,
    warehouse_config: Option<PathBuf>,
    goosefile: Option<PathBuf>,
    endpoint: Option<String>,
    token_env: Option<String>,
    timeout_ms: Option<u64>,
    dry_run: bool,
    once: bool,
    max_ticks: Option<u64>,
    poll_interval_ms: Option<u64>,
    stop_when_idle: bool,
    force: bool,
    reason: Option<String>,
    cascade: bool,
}

fn parse_flock_flags(args: &[String]) -> FlockResult<FlockFlags> {
    let mut flags = FlockFlags::default();
    let mut i = 0usize;
    while i < args.len() {
        let arg = &args[i];
        let take_val = |flag: &str, idx: &mut usize| -> FlockResult<String> {
            *idx += 1;
            let val = args
                .get(*idx)
                .ok_or_raise(|| FlockError::new(format!("missing value for {flag}")))?;
            Ok(val.clone())
        };
        if arg == "--reason" {
            flags.reason = Some(take_val("--reason", &mut i)?);
        } else if arg == "--cascade" {
            flags.cascade = true;
        } else if arg == "--dry-run" {
            flags.dry_run = true;
        } else if arg == "--once" {
            flags.once = true;
        } else if arg == "--stop-when-idle" {
            flags.stop_when_idle = true;
        } else if arg == "--force" {
            flags.force = true;
        } else if arg == "--max-ticks" {
            let raw = take_val("--max-ticks", &mut i)?;
            flags.max_ticks = Some(
                raw.parse::<u64>()
                    .or_raise(|| FlockError::new("invalid --max-ticks"))?,
            );
        } else if let Some(v) = arg.strip_prefix("--max-ticks=") {
            flags.max_ticks = Some(
                v.parse::<u64>()
                    .or_raise(|| FlockError::new("invalid --max-ticks"))?,
            );
        } else if arg == "--poll-interval-ms" {
            let raw = take_val("--poll-interval-ms", &mut i)?;
            flags.poll_interval_ms = Some(
                raw.parse::<u64>()
                    .or_raise(|| FlockError::new("invalid --poll-interval-ms"))?,
            );
        } else if let Some(v) = arg.strip_prefix("--poll-interval-ms=") {
            flags.poll_interval_ms = Some(
                v.parse::<u64>()
                    .or_raise(|| FlockError::new("invalid --poll-interval-ms"))?,
            );
        } else if arg == "--base" {
            flags.base_tables.push(take_val("--base", &mut i)?);
        } else if let Some(v) = arg.strip_prefix("--base=") {
            ensure!(!v.is_empty(), FlockError::new("empty value for --base"));
            flags.base_tables.push(v.to_owned());
        } else if arg == "--catalog-state" {
            flags.catalog_state = Some(PathBuf::from(take_val("--catalog-state", &mut i)?));
        } else if let Some(v) = arg.strip_prefix("--catalog-state=") {
            flags.catalog_state = Some(PathBuf::from(v));
        } else if arg == "--warehouse" {
            flags.warehouse_config = Some(PathBuf::from(take_val("--warehouse", &mut i)?));
        } else if let Some(v) = arg.strip_prefix("--warehouse=") {
            flags.warehouse_config = Some(PathBuf::from(v));
        } else if arg == "--goosefile" {
            flags.goosefile = Some(PathBuf::from(take_val("--goosefile", &mut i)?));
        } else if let Some(v) = arg.strip_prefix("--goosefile=") {
            flags.goosefile = Some(PathBuf::from(v));
        } else if arg == "--endpoint" {
            flags.endpoint = Some(take_val("--endpoint", &mut i)?);
        } else if let Some(v) = arg.strip_prefix("--endpoint=") {
            flags.endpoint = Some(v.to_owned());
        } else if arg == "--token-env" {
            flags.token_env = Some(take_val("--token-env", &mut i)?);
        } else if let Some(v) = arg.strip_prefix("--token-env=") {
            flags.token_env = Some(v.to_owned());
        } else if arg == "--timeout-ms" {
            let raw = take_val("--timeout-ms", &mut i)?;
            flags.timeout_ms = Some(
                raw.parse::<u64>()
                    .or_raise(|| FlockError::new("invalid --timeout-ms"))?,
            );
        } else if let Some(v) = arg.strip_prefix("--timeout-ms=") {
            flags.timeout_ms = Some(
                v.parse::<u64>()
                    .or_raise(|| FlockError::new("invalid --timeout-ms"))?,
            );
        } else {
            bail!(FlockError::new(format!(
                "unknown flock flag `{arg}`\n{FLOCK_HELP}"
            )));
        }
        i += 1;
    }
    ensure!(
        !(flags.once && flags.max_ticks.is_some()),
        FlockError::new("--once and --max-ticks are mutually exclusive")
    );
    if let Some(n) = flags.max_ticks {
        ensure!(n > 0, FlockError::new("--max-ticks must be > 0"));
    }
    Ok(flags)
}

fn validate_flags_for_subcommand(subcmd: &str, flags: &FlockFlags) -> FlockResult<()> {
    ensure!(
        !flags.cascade || subcmd == "recompute",
        FlockError::new("--cascade requires recompute")
    );
    ensure!(
        flags.reason.is_none() || subcmd == "pause",
        FlockError::new("--reason requires pause")
    );
    let is_control = subcmd == "control";
    ensure!(
        !flags.once || is_control,
        FlockError::new(format!("--once is not valid for `flock {subcmd}`"))
    );
    ensure!(
        flags.max_ticks.is_none() || is_control,
        FlockError::new(format!("--max-ticks is not valid for `flock {subcmd}`"))
    );
    ensure!(
        flags.poll_interval_ms.is_none() || is_control,
        FlockError::new(format!(
            "--poll-interval-ms is not valid for `flock {subcmd}`"
        ))
    );
    ensure!(
        !flags.stop_when_idle || is_control,
        FlockError::new(format!(
            "--stop-when-idle is not valid for `flock {subcmd}`"
        ))
    );
    ensure!(
        !flags.force || is_control,
        FlockError::new(format!("--force is not valid for `flock {subcmd}`"))
    );
    let allows_dry_run = matches!(subcmd, "up" | "control" | "pause" | "resume" | "recompute");
    ensure!(
        !flags.dry_run || allows_dry_run,
        FlockError::new(format!("--dry-run is not valid for `flock {subcmd}`"))
    );
    let allows_endpoint = matches!(subcmd, "validate" | "up" | "control");
    ensure!(
        flags.endpoint.is_none() || allows_endpoint,
        FlockError::new(format!("--endpoint is not valid for `flock {subcmd}`"))
    );
    ensure!(
        flags.goosefile.is_none() || allows_endpoint,
        FlockError::new(format!("--goosefile is not valid for `flock {subcmd}`"))
    );
    ensure!(
        flags.token_env.is_none() || allows_endpoint,
        FlockError::new(format!("--token-env is not valid for `flock {subcmd}`"))
    );
    ensure!(
        flags.timeout_ms.is_none() || allows_endpoint,
        FlockError::new(format!("--timeout-ms is not valid for `flock {subcmd}`"))
    );
    Ok(())
}

fn build_http_client(flags: &FlockFlags, endpoint: &str) -> FlockResult<HttpFlockClient> {
    let mut cfg = FlockClientConfig::new(endpoint);
    if let Some(ms) = flags.timeout_ms {
        ensure!(ms > 0, FlockError::new("--timeout-ms must be > 0"));
        cfg.read_timeout = Duration::from_millis(ms);
    }
    if let Some(var) = &flags.token_env {
        let tok = std::env::var(var)
            .or_raise(|| FlockError::new(format!("reading bearer token from env `{var}`")))?;
        ensure!(
            !tok.is_empty(),
            FlockError::new(format!("bearer token env `{var}` is empty"))
        );
        cfg.bearer_token = Some(tok);
    }
    HttpFlockClient::new(cfg)
}

/// Resolves the set of base tables from explicit `--base` flags, loaded
/// catalog state, or non-model table references found in SQL models.
fn resolve_base_tables(
    explicit: &[String],
    models: &[FlowTableModel],
    catalog: &BTreeMap<String, TableCatalogState>,
) -> Vec<String> {
    let model_names: BTreeSet<&str> = models.iter().map(|m| m.name.as_str()).collect();
    let mut bases: BTreeSet<String> = explicit.iter().cloned().collect();
    if bases.is_empty() {
        for m in models {
            for dep in m.source_names() {
                if !model_names.contains(dep.as_str()) {
                    bases.insert(dep);
                }
            }
        }
        for name in catalog.keys() {
            if !model_names.contains(name.as_str()) {
                bases.insert(name.clone());
            }
        }
    }
    bases.into_iter().collect()
}

/// Overlays live Iceberg snapshots from a loaded [`WarehouseStore`] (`local` or
/// `iceberg-s3`) onto `state`, preserving lineage and refresh timestamp metadata
/// from `state` whenever both refer to the exact same snapshot ID, and clearing
/// stale cached snapshots when an explicitly configured table is absent.
fn overlay_warehouse_store_state(
    state: &mut BTreeMap<String, TableCatalogState>,
    store: &WarehouseStore,
    flags: &FlockFlags,
    models: &[FlowTableModel],
) -> FlockResult<()> {
    let mut candidate_tables: BTreeSet<String> = flags.base_tables.iter().cloned().collect();
    for name in store.configured_table_names() {
        candidate_tables.insert(name);
    }
    for m in models {
        candidate_tables.insert(m.name.clone());
        for dep in m.source_names() {
            candidate_tables.insert(dep);
        }
    }
    for table_name in candidate_tables {
        if let Some(meta) = store.load_table_metadata(&table_name)? {
            let mut live = catalog_state_from_iceberg_metadata(&meta);
            if let Some(prev) = state.get(&table_name) {
                live.paused = prev.paused;
                live.pause_reason = prev.pause_reason.clone();
                live.force_full_recompute = prev.force_full_recompute;
                live.last_run = prev.last_run.clone();
                live.failed_attempts = prev.failed_attempts;
            }
            if let Some(prev) = state.get(&table_name)
                && prev.current_snapshot_id == live.current_snapshot_id
            {
                if live.upstream_watermarks.is_empty() && !prev.upstream_watermarks.is_empty() {
                    live.upstream_watermarks = prev.upstream_watermarks.clone();
                }
                if live.root_cut.is_empty() && !prev.root_cut.is_empty() {
                    live.root_cut = prev.root_cut.clone();
                }
                if live.query_hash.is_none() {
                    live.query_hash = prev.query_hash.clone();
                }
                if live.last_refresh_ms.is_none() {
                    live.last_refresh_ms = prev.last_refresh_ms;
                }
            }
            state.insert(table_name, live);
        } else if store.is_explicitly_configured(&table_name) {
            // Explicitly configured source/table is missing or empty:
            // invalidate any stale cached snapshot from state.json.
            if let Some(prev) = state.get_mut(&table_name) {
                prev.current_snapshot_id = None;
                prev.snapshot_history.clear();
            }
        }
    }
    Ok(())
}

/// Loads catalog state by reading optional `--catalog-state STATE.json` as a
/// baseline and overlaying live Iceberg metadata from `--warehouse CONFIG.json`.
/// Live warehouse snapshots always take precedence over stale file entries; when
/// both refer to the exact same snapshot ID, lineage metadata from the state
/// file is preserved if absent from Iceberg snapshot summary or table properties.
fn load_combined_catalog_state_with_store(
    flags: &FlockFlags,
    models: &[FlowTableModel],
    warehouse: Option<&WarehouseStore>,
) -> FlockResult<BTreeMap<String, TableCatalogState>> {
    let mut state = BTreeMap::new();

    if let Some(state_path) = &flags.catalog_state {
        let file_state = load_catalog_state_file(state_path)?;
        state.extend(file_state);
    }

    if let Some(store) = warehouse {
        overlay_warehouse_store_state(&mut state, store, flags, models)?;
    }

    Ok(state)
}

fn load_combined_catalog_state(
    flags: &FlockFlags,
    models: &[FlowTableModel],
) -> FlockResult<BTreeMap<String, TableCatalogState>> {
    let warehouse = flags
        .warehouse_config
        .as_deref()
        .map(load_warehouse_store)
        .transpose()?;
    load_combined_catalog_state_with_store(flags, models, warehouse.as_ref())
}

// Lock a stable sibling, not the catalog inode replaced by atomic rename.
fn lock_state(flags: &FlockFlags) -> FlockResult<Option<std::fs::File>> {
    let Some(path) = &flags.catalog_state else {
        return Ok(None);
    };
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)
            .or_raise(|| FlockError::new("creating catalog directory"))?;
    }
    let mut lock = path.as_os_str().to_owned();
    lock.push(".lock");
    let file = std::fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(lock)
        .or_raise(|| FlockError::new("opening catalog lock"))?;
    file.lock()
        .or_raise(|| FlockError::new("locking catalog"))?;
    Ok(Some(file))
}

fn status(flags: &FlockFlags, models: &[FlowTableModel], now: i64) -> FlockResult<Value> {
    let state = load_combined_catalog_state(flags, models)?;
    let bases = resolve_base_tables(&flags.base_tables, models, &state);
    let refs: Vec<_> = bases.iter().map(String::as_str).collect();
    let plan = build_cascade_plan(&refs, models, &state)?;
    let mut tables = BTreeMap::new();
    let mut blocked = BTreeSet::new();
    let by_name: BTreeMap<_, _> = models.iter().map(|m| (&m.name, m)).collect();
    for wave in &plan.waves {
        let name = &wave.table;
        let table = state.get(name).cloned().unwrap_or_default();
        let run = table.last_run.as_ref();
        let target =
            i64::try_from(plan.policies[name].effective_lag.as_millis()).unwrap_or(i64::MAX);
        let lag = table.last_refresh_ms.map(|t| now.saturating_sub(t).max(0));
        if run.is_some_and(|r| r.quality_gate.iter().any(|q| q.blocked()))
            || by_name[name]
                .sources
                .iter()
                .any(|src| blocked.contains(&src.table))
        {
            blocked.insert(name.clone());
        }
        let blocker = wave
            .blocker
            .as_deref()
            .or_else(|| blocked.contains(name).then_some("quality_blocked"));
        tables.insert(name,json!({
            "current_snapshot_id":table.current_snapshot_id,
            "current_lag_ms":lag,"freshness_ms":target,"target_lag_ms":target,"sla_breach":lag.is_some_and(|v|v>target),
            "last_wall_ms":run.map(|r|r.wall_ms),"last_mode":run.map(|r|r.mode),
            "degraded_reason":run.and_then(|r|r.degraded_reason.as_ref()),
            "blocker":blocker,"quality_gate":run.map(|r|r.quality_gate.as_slice()).unwrap_or_default(),
            "error":run.and_then(|r|r.error.as_ref()),"paused":table.paused,
            "pause_reason":table.pause_reason,"force_full_recompute":table.force_full_recompute
        }));
    }
    Ok(json!({"now_ms":now,"tables":tables}))
}

fn intervene(
    op: &str,
    table: &str,
    flags: &FlockFlags,
    models: &[FlowTableModel],
) -> FlockResult<Value> {
    let path = flags
        .catalog_state
        .as_deref()
        .ok_or_raise(|| FlockError::new("provide --catalog-state for table operations"))?;
    let _guard = lock_state(flags)?;
    let mut state = load_catalog_state_file(path)?;
    let bases = resolve_base_tables(&flags.base_tables, models, &state);
    let refs: Vec<_> = bases.iter().map(String::as_str).collect();
    let plan = build_cascade_plan(&refs, models, &state)?;
    ensure!(
        plan.policies.contains_key(table),
        FlockError::new(format!("unknown flow table `{table}`"))
    );
    let mut changed = BTreeSet::from([table.to_owned()]);
    if flags.cascade {
        let by_name: BTreeMap<_, _> = models.iter().map(|m| (&m.name, m)).collect();
        for name in &plan.topological_order {
            if by_name[name]
                .sources
                .iter()
                .any(|src| changed.contains(&src.table))
            {
                changed.insert(name.clone());
            }
        }
    }
    for name in &changed {
        let entry = state.entry(name.clone()).or_default();
        if op == "recompute" {
            entry.force_full_recompute = true;
        } else {
            entry.paused = op == "pause";
            entry.pause_reason = flags.reason.clone();
        }
    }
    if !flags.dry_run {
        save_catalog_state_file_atomic(path, &state)?;
    }
    Ok(json!({"operation":op,"tables":changed,"dry_run":flags.dry_run}))
}

pub fn run_flock_cli(subcmd: &str, extra: &[String]) -> FlockResult<Value> {
    if matches!(subcmd, "--help" | "-h") {
        return Ok(json!({ "help": FLOCK_HELP }));
    }
    let [models_path, flag_args @ ..] = extra else {
        bail!(FlockError::new(FLOCK_HELP));
    };
    let (table, flag_args) = if matches!(subcmd, "pause" | "resume" | "recompute") {
        let (table, rest) = flag_args
            .split_first()
            .ok_or_raise(|| FlockError::new("missing flow table name"))?;
        (Some(table), rest)
    } else {
        (None, flag_args)
    };
    let flags = parse_flock_flags(flag_args)?;
    validate_flags_for_subcommand(subcmd, &flags)?;
    let models = load_models_from_path(Path::new(models_path))?;

    if let Some(table) = table {
        return intervene(subcmd, table, &flags, &models);
    }
    match subcmd {
        "status" => status(&flags, &models, current_utc_ms()),
        "validate" => {
            let mut catalog = load_combined_catalog_state(&flags, &models)?;
            let bases = resolve_base_tables(&flags.base_tables, &models, &catalog);
            // Offline `validate` checks SQL parsing, DAG acyclicity, DOWNSTREAM consumer
            // rules, and IVM capability without requiring live catalog snapshots.
            for base in &bases {
                catalog
                    .entry(base.clone())
                    .or_insert_with(|| TableCatalogState {
                        current_snapshot_id: Some(1),
                        ..Default::default()
                    });
            }
            let base_refs: Vec<&str> = bases.iter().map(String::as_str).collect();
            let plan = build_cascade_plan(&base_refs, &models, &catalog)?;

            let workspace_validation = match (&flags.endpoint, &flags.goosefile) {
                (Some(endpoint), Some(gf_path)) => {
                    let dsl = load_goosefile(gf_path)?;
                    let client = build_http_client(&flags, endpoint)?;
                    let decls = client.validate_workspace(&dsl)?;
                    Some(json!({ "valid": true, "declarations": decls, "remote_validated": true }))
                }
                (None, Some(gf_path)) => {
                    let dsl = load_goosefile(gf_path)?;
                    Some(json!({ "loaded_bytes": dsl.len(), "remote_validated": false }))
                }
                _ => None,
            };

            Ok(json!({
                "valid": true,
                "models": models.len(),
                "base_tables": bases,
                "topo_order": plan.topological_order,
                "effective_policies": plan.policies,
                "workspace_validation": workspace_validation,
            }))
        }
        "plan" => {
            let catalog = load_combined_catalog_state(&flags, &models)?;
            let bases = resolve_base_tables(&flags.base_tables, &models, &catalog);
            let base_refs: Vec<&str> = bases.iter().map(String::as_str).collect();
            let plan = build_cascade_plan(&base_refs, &models, &catalog)?;
            to_value(plan).or_raise(|| FlockError::new("serializing cascade plan JSON"))
        }
        "up" => {
            let _guard = if flags.dry_run {
                None
            } else {
                lock_state(&flags)?
            };
            let warehouse_store = flags
                .warehouse_config
                .as_deref()
                .map(load_warehouse_store)
                .transpose()?;
            let mut catalog =
                load_combined_catalog_state_with_store(&flags, &models, warehouse_store.as_ref())?;
            let bases = resolve_base_tables(&flags.base_tables, &models, &catalog);
            let base_refs: Vec<&str> = bases.iter().map(String::as_str).collect();
            let plan = build_cascade_plan(&base_refs, &models, &catalog)?;

            if flags.dry_run {
                return Ok(json!({
                    "dry_run": true,
                    "plan": plan,
                    "executed": [],
                }));
            }

            let endpoint = flags.endpoint.as_deref().ok_or_raise(|| {
                FlockError::new("`gooseflow flock up` requires --endpoint URL (or pass --dry-run)")
            })?;
            let workspace_dsl = match &flags.goosefile {
                Some(path) => Some(load_goosefile(path)?),
                None => None,
            };
            let client = build_http_client(&flags, endpoint)?;
            let orchestrator = CascadeOrchestrator {
                executor: client,
                tenant_map: TenantPriorityMap::default(),
                workspace_dsl,
            };
            let mut controller = FlockController::new(orchestrator);
            if let Some(store) = warehouse_store {
                controller = controller.with_warehouse_store(store);
            }

            let report = controller.run_tick_with_commit_hook(
                1,
                &base_refs,
                &models,
                &mut catalog,
                current_utc_ms(),
                &FlockControlOptions {
                    force_refresh: true,
                    ..Default::default()
                },
                |state| {
                    if let Some(path) = &flags.catalog_state {
                        save_catalog_state_file_atomic(path, state)?;
                    }
                    Ok(())
                },
            )?;
            let executed = report.executed;
            let all_missing_sources = executed.is_empty()
                && report.plan.up_to_date.is_empty()
                && !report.plan.deferred.is_empty()
                && report
                    .plan
                    .deferred
                    .iter()
                    .all(|d| d.reason == "missing_source");
            if all_missing_sources {
                let missing_bases: Vec<&str> = bases
                    .iter()
                    .filter(|b| {
                        catalog
                            .get(b.as_str())
                            .and_then(|s| s.current_snapshot_id)
                            .is_none()
                    })
                    .map(String::as_str)
                    .collect();
                bail!(FlockError::new(format!(
                    "cannot run `flock up`: source table(s) have no committed snapshot in warehouse or catalog state: {}",
                    missing_bases.join(", ")
                )));
            }
            Ok(json!({
                "dry_run": false,
                "base_tables": bases,
                "topo_order": plan.topological_order,
                "executed": executed,
                "catalog_state_saved": flags.catalog_state.is_some(),
            }))
        }
        "control" => {
            let warehouse_store = flags
                .warehouse_config
                .as_deref()
                .map(load_warehouse_store)
                .transpose()?;
            let mut catalog =
                load_combined_catalog_state_with_store(&flags, &models, warehouse_store.as_ref())?;
            let bases = resolve_base_tables(&flags.base_tables, &models, &catalog);
            let base_refs: Vec<&str> = bases.iter().map(String::as_str).collect();
            let options = FlockControlOptions {
                max_ticks: if flags.once { Some(1) } else { flags.max_ticks },
                poll_interval_ms: flags.poll_interval_ms.unwrap_or(5_000),
                dry_run: flags.dry_run,
                stop_when_idle: flags.stop_when_idle,
                force_refresh: flags.force,
            };

            if flags.dry_run {
                let now_ms = current_utc_ms();
                let (_full, tick_plan) =
                    FlockController::<gooseflow_flock::InMemoryFlockExecutor>::plan_tick(
                        &base_refs,
                        &models,
                        &catalog,
                        now_ms,
                        options.force_refresh,
                    )?;
                return Ok(json!({
                    "dry_run": true,
                    "base_tables": bases,
                    "ticks": [
                        {
                            "tick": 1,
                            "now_ms": now_ms,
                            "dry_run": true,
                            "plan": tick_plan,
                            "executed": [],
                        }
                    ],
                }));
            }

            let endpoint = flags.endpoint.as_deref().ok_or_raise(|| {
                FlockError::new(
                    "`gooseflow flock control` requires --endpoint URL (or pass --dry-run)",
                )
            })?;
            let workspace_dsl = match &flags.goosefile {
                Some(path) => Some(load_goosefile(path)?),
                None => None,
            };
            let client = build_http_client(&flags, endpoint)?;
            let mut controller = FlockController::new(CascadeOrchestrator {
                executor: client,
                tenant_map: TenantPriorityMap::default(),
                workspace_dsl,
            });
            if let Some(store) = warehouse_store.clone() {
                controller = controller.with_warehouse_store(store);
            }
            let reports = controller.run_loop_guarded(
                &base_refs,
                &models,
                &mut catalog,
                &options,
                |_tick, state| {
                    let guard = lock_state(&flags)?;
                    if flags.catalog_state.is_some() {
                        *state = load_combined_catalog_state_with_store(
                            &flags,
                            &models,
                            warehouse_store.as_ref(),
                        )?;
                    } else if let Some(store) = warehouse_store.as_ref() {
                        overlay_warehouse_store_state(state, store, &flags, &models)?;
                    }
                    Ok((current_utc_ms(), guard))
                },
                |state| {
                    if let Some(state_path) = &flags.catalog_state {
                        save_catalog_state_file_atomic(state_path, state)?;
                    }
                    Ok(())
                },
            )?;

            Ok(json!({
                "dry_run": false,
                "base_tables": bases,
                "ticks": reports,
                "catalog_state_saved": flags.catalog_state.is_some(),
            }))
        }
        other => bail!(FlockError::new(format!(
            "unknown flock subcommand `{other}`\n{FLOCK_HELP}"
        ))),
    }
}
