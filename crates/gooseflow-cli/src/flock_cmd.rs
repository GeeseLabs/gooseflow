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

//! CLI handlers for `gooseflow flock <validate|plan|up|control|status|pause|resume|recompute>`
//! driving declarative SQL Dynamic Table cascades over Flock (`goose serve` `/api/v1/jobs`).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use gooseflow_flock::CascadeOrchestrator;
use gooseflow_flock::DynamicTableModel;
use gooseflow_flock::FlockClientConfig;
use gooseflow_flock::FlockControlOptions;
use gooseflow_flock::FlockController;
use gooseflow_flock::FlockError;
use gooseflow_flock::HttpFlockClient;
use gooseflow_flock::Result as FlockResult;
use gooseflow_flock::TableCatalogState;
use gooseflow_flock::TenantPriorityMap;
use gooseflow_flock::build_cascade_plan;
use gooseflow_flock::catalog_state_from_iceberg_metadata;
use gooseflow_flock::current_utc_ms;
use gooseflow_flock::error::OptionExt;
use gooseflow_flock::error::ResultExt;
use gooseflow_flock::error::bail;
use gooseflow_flock::error::ensure;
use gooseflow_flock::load_catalog_state_file;
use gooseflow_flock::load_goosefile;
use gooseflow_flock::load_local_iceberg_metadata;
use gooseflow_flock::load_models_from_path;
use gooseflow_flock::load_warehouse_layout;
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
  plan      Compute cascading wave plan, DOWNSTREAM lag inheritance, diamond CONSISTENT_ROOT_CUT, and rewritten SQL
  up        Execute cascading Dynamic Table waves against Flock (/api/v1/jobs) and materialize Apache Iceberg targets
  control   Run lag-driven continuous Dynamic Table reconciliation loop against Flock (/api/v1/jobs)
  status    Inspect current snapshot, lag, SLA breaches, blockers, and quality gates
  pause     Pause a Dynamic Table (and transitively fence its downstream consumers)
  resume    Resume a paused Dynamic Table
  recompute Request a forced FULL recomputation of a Dynamic Table (and optionally downstream with --cascade)";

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
                "Usage:\n  gooseflow flock plan MODELS_PATH [--base TABLE]... [--catalog-state STATE.json] [--warehouse CONFIG.json]\n\nCompute cascading wave plan, DOWNSTREAM lag inheritance, diamond CONSISTENT_ROOT_CUT, and rewritten SQL.",
            ),
            "up" => Some(
                "Usage:\n  gooseflow flock up MODELS_PATH --endpoint URL [--base TABLE]... [--goosefile PATH] [--catalog-state STATE.json] [--warehouse CONFIG.json] [--dry-run] [--token-env VAR] [--timeout-ms N]\n\nExecute cascading Dynamic Table waves against Flock (/api/v1/jobs), materialize Apache Iceberg tables, and persist lineage watermarks.",
            ),
            "control" => Some(
                "Usage:\n  gooseflow flock control MODELS_PATH [--endpoint URL] [--base TABLE]... [--goosefile PATH] [--catalog-state STATE.json] [--warehouse CONFIG.json] [--once | --max-ticks N] [--poll-interval-ms N] [--stop-when-idle] [--force] [--dry-run] [--token-env VAR] [--timeout-ms N]\n\nRun lag-driven continuous Dynamic Table reconciliation loop against Flock (/api/v1/jobs).",
            ),
            "status" => Some(
                "Usage:\n  gooseflow flock status MODELS_PATH [--base TABLE]... [--catalog-state STATE.json] [--warehouse CONFIG.json]\n\nInspect current snapshot, lag, SLA status, blockers, and quality gate results.",
            ),
            "pause" => Some(
                "Usage:\n  gooseflow flock pause MODELS_PATH TABLE --catalog-state STATE.json [--base TABLE]... [--reason TEXT] [--dry-run]\n\nPause a Dynamic Table and fence downstream consumers.",
            ),
            "resume" => Some(
                "Usage:\n  gooseflow flock resume MODELS_PATH TABLE --catalog-state STATE.json [--base TABLE]... [--dry-run]\n\nResume a paused Dynamic Table.",
            ),
            "recompute" => Some(
                "Usage:\n  gooseflow flock recompute MODELS_PATH TABLE --catalog-state STATE.json [--base TABLE]... [--cascade] [--dry-run]\n\nSchedule a forced FULL recomputation for a Dynamic Table (and optionally downstream consumers with --cascade).",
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
    models: &[DynamicTableModel],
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

/// Overlays live Iceberg snapshots from `--warehouse CONFIG.json` onto
/// `state`, preserving lineage and refresh timestamp metadata from `state`
/// whenever both refer to the exact same snapshot ID, and clearing stale
/// cached snapshots when an explicitly configured table directory is absent.
fn overlay_warehouse_state(
    state: &mut BTreeMap<String, TableCatalogState>,
    cfg_path: &Path,
    flags: &FlockFlags,
    models: &[DynamicTableModel],
) -> FlockResult<()> {
    let layout = load_warehouse_layout(cfg_path)?;
    let mut candidate_tables: BTreeSet<String> = flags.base_tables.iter().cloned().collect();
    for name in layout.configured_paths.keys() {
        candidate_tables.insert(name.clone());
    }
    for m in models {
        candidate_tables.insert(m.name.clone());
        for dep in m.source_names() {
            candidate_tables.insert(dep);
        }
    }
    for table_name in candidate_tables {
        let Some(dir) = layout.table_dir(&table_name) else {
            continue;
        };
        if let Some(meta) = load_local_iceberg_metadata(&dir)? {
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
        } else if layout.configured_paths.contains_key(&table_name) {
            // Explicitly configured source/table directory is missing or empty:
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
/// file is preserved if absent from Iceberg snapshot summary properties.
fn load_combined_catalog_state(
    flags: &FlockFlags,
    models: &[DynamicTableModel],
) -> FlockResult<BTreeMap<String, TableCatalogState>> {
    let mut state = BTreeMap::new();

    if let Some(state_path) = &flags.catalog_state {
        let file_state = load_catalog_state_file(state_path)?;
        state.extend(file_state);
    }

    if let Some(cfg_path) = &flags.warehouse_config {
        overlay_warehouse_state(&mut state, cfg_path, flags, models)?;
    }

    Ok(state)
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

fn status(flags: &FlockFlags, models: &[DynamicTableModel], now: i64) -> FlockResult<Value> {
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
            "current_lag_ms":lag,"target_lag_ms":target,"sla_breach":lag.is_some_and(|v|v>target),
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
    models: &[DynamicTableModel],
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
        FlockError::new(format!("unknown dynamic table `{table}`"))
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
            .ok_or_raise(|| FlockError::new("missing dynamic table name"))?;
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
            let mut catalog = load_combined_catalog_state(&flags, &models)?;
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
            if let Some(cfg_path) = &flags.warehouse_config {
                controller = controller.with_warehouse_layout(load_warehouse_layout(cfg_path)?);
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
            let mut catalog = load_combined_catalog_state(&flags, &models)?;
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
            if let Some(cfg_path) = &flags.warehouse_config {
                controller = controller.with_warehouse_layout(load_warehouse_layout(cfg_path)?);
            }
            let reports = controller.run_loop_guarded(
                &base_refs,
                &models,
                &mut catalog,
                &options,
                |_tick, state| {
                    let guard = lock_state(&flags)?;
                    if flags.catalog_state.is_some() {
                        *state = load_combined_catalog_state(&flags, &models)?;
                    } else if let Some(cfg_path) = &flags.warehouse_config {
                        overlay_warehouse_state(state, cfg_path, &flags, &models)?;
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

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::io::Write;
    use std::net::Shutdown;
    use std::net::TcpListener;
    use std::net::TcpStream;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::thread;

    use super::*;

    fn vec_str(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    fn read_http_request(stream: &mut TcpStream) -> String {
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut raw = Vec::new();
        let mut buf = [0u8; 4096];
        let mut header_end: Option<usize> = None;
        let mut content_length = 0usize;
        loop {
            if let Some(pos) = header_end
                && raw.len() >= pos + 4 + content_length
            {
                break;
            }
            let n = stream.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&buf[..n]);
            if header_end.is_none()
                && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
            {
                header_end = Some(pos);
                let headers = std::str::from_utf8(&raw[..pos]).unwrap();
                for line in headers.lines().skip(1) {
                    if let Some((k, v)) = line.split_once(':')
                        && k.trim().eq_ignore_ascii_case("content-length")
                    {
                        content_length = v.trim().parse::<usize>().unwrap();
                    }
                }
            }
        }
        String::from_utf8(raw).unwrap()
    }

    fn write_http_json_response(stream: &mut TcpStream, body: &str) {
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        stream.flush().unwrap();
        let _ = stream.shutdown(Shutdown::Write);
        let mut drain = [0u8; 64];
        while matches!(stream.read(&mut drain), Ok(n) if n > 0) {}
    }

    fn write_iceberg_metadata_version(
        table_dir: &Path,
        version: u64,
        snapshot_id: i64,
        timestamp_ms: i64,
    ) {
        let meta_dir = table_dir.join("metadata");
        std::fs::create_dir_all(&meta_dir).unwrap();
        let mut snapshots: Vec<Value> = Vec::new();
        let mut parent_id: Option<i64> = None;
        if let Ok(Some(prev)) = load_local_iceberg_metadata(table_dir) {
            parent_id = prev.get("current-snapshot-id").and_then(Value::as_i64);
            if let Some(arr) = prev.get("snapshots").and_then(Value::as_array) {
                snapshots.extend(arr.iter().cloned());
            }
        }
        let mut new_snap = json!({
            "snapshot-id": snapshot_id,
            "timestamp-ms": timestamp_ms,
            "summary": { "operation": "append" }
        });
        if let Some(pid) = parent_id {
            new_snap["parent-snapshot-id"] = json!(pid);
        }
        snapshots.push(new_snap);
        std::fs::write(
            meta_dir.join(format!("v{version}.metadata.json")),
            serde_json::to_vec(&json!({
                "format-version": 2,
                "current-snapshot-id": snapshot_id,
                "snapshots": snapshots
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(meta_dir.join("version-hint.text"), format!("{version}\n")).unwrap();
    }

    #[test]
    fn flock_cli_validate_plan_and_two_round_diamond_up_over_loopback() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let models_dir = dir.path().join("models");
        std::fs::create_dir_all(&models_dir).unwrap();
        std::fs::write(
            models_dir.join("01_clean.sql"),
            "CREATE DYNAMIC TABLE clean_orders TARGET_LAG = DOWNSTREAM AS SELECT id, uid, amt FROM orders WHERE amt > 0;",
        )
        .unwrap();
        std::fs::write(
            models_dir.join("02_summary.sql"),
            "CREATE DYNAMIC TABLE user_totals TARGET_LAG = '30 seconds' AS SELECT uid, SUM(amt) AS total FROM clean_orders GROUP BY uid;",
        )
        .unwrap();
        let goosefile = dir.path().join("Goosefile");
        std::fs::write(&goosefile, "CATALOG lake TYPE ICEBERG;\n").unwrap();
        let state_path = dir.path().join("state.json");
        std::fs::write(
            &state_path,
            serde_json::to_vec_pretty(&json!({
                "orders": {
                    "current_snapshot_id": 10,
                    "last_transition": "IncrementalDelta"
                }
            }))
            .unwrap(),
        )
        .unwrap();

        // 1. Validate + dry-run plan without needing a live Flock server.
        let val = run_flock_cli(
            "validate",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--goosefile",
                goosefile.to_str().unwrap(),
            ]),
        )?;
        assert_eq!(val["valid"].as_bool(), Some(true));
        assert_eq!(val["models"].as_u64(), Some(2));
        assert_eq!(val["topo_order"], json!(["clean_orders", "user_totals"]));

        let dry = run_flock_cli(
            "up",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
                "--dry-run",
            ]),
        )?;
        assert_eq!(dry["dry_run"].as_bool(), Some(true));
        assert_eq!(dry["plan"]["waves"].as_array().map(Vec::len), Some(2));

        // 2. Live loopback mock Flock HTTP server (handles /api/v1/workspaces/validate + 2 direct
        //    CTAS waves).
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let captured_srv = Arc::clone(&captured);
        let dir_srv = dir.path().to_path_buf();
        let server = thread::spawn(move || {
            let mut next_snap = 500i64;
            for seq in 1..=3u64 {
                let (mut s, _) = listener.accept().unwrap();
                let req = read_http_request(&mut s);
                captured_srv.lock().unwrap().push(req.clone());
                let body = if req.starts_with("POST /api/v1/workspaces/validate") {
                    r#"{"valid":true,"declarations":1}"#.to_owned()
                } else if req.contains("CREATE OR REPLACE TABLE") {
                    next_snap += 1;
                    let tbl_name = if req.contains("CREATE OR REPLACE TABLE clean_orders") {
                        "clean_orders"
                    } else {
                        "user_totals"
                    };
                    let tbl_dir = dir_srv.join(tbl_name);
                    write_iceberg_metadata_version(&tbl_dir, 1, next_snap, 1_700_000_000_000);
                    serde_json::to_string(&json!({
                        "job_id": seq,
                        "state": "SUCCEEDED",
                        "total_rows": 42,
                        "wall_ms": 2.0,
                        "sink_summary": {
                            "target_path": tbl_dir.to_string_lossy(),
                            "snapshot_id": next_snap,
                            "rows_written": 42
                        }
                    }))
                    .unwrap()
                } else {
                    format!(
                        r#"{{"job_id":{seq},"state":"SUCCEEDED","total_rows":42,"wall_ms":4.5,"schema":[{{"name":"id"}},{{"name":"uid"}},{{"name":"amt"}}]}}"#
                    )
                };
                write_http_json_response(&mut s, &body);
            }
        });

        let endpoint = format!("http://{addr}");
        let remote_val = run_flock_cli(
            "validate",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--goosefile",
                goosefile.to_str().unwrap(),
                "--endpoint",
                &endpoint,
            ]),
        )?;
        assert_eq!(
            remote_val["workspace_validation"]["valid"].as_bool(),
            Some(true)
        );

        let live = run_flock_cli(
            "up",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--endpoint",
                &endpoint,
                "--goosefile",
                goosefile.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
            ]),
        )?;
        server.join().unwrap();

        assert_eq!(live["dry_run"].as_bool(), Some(false));
        assert_eq!(live["catalog_state_saved"].as_bool(), Some(true));
        let executed = live["executed"].as_array().unwrap();
        assert_eq!(executed.len(), 2);
        assert_eq!(executed[0]["table"].as_str(), Some("clean_orders"));
        assert_eq!(executed[1]["table"].as_str(), Some("user_totals"));

        // Verify Goosefile workspace was sent on direct CTAS jobs and second wave
        // substituted the concrete snapshot ID committed by wave 1!
        let reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 3);
        assert!(reqs[1].contains("CATALOG lake TYPE ICEBERG"));
        assert!(reqs[1].contains("CREATE OR REPLACE TABLE clean_orders USING ICEBERG"));
        assert!(reqs[2].contains("CATALOG lake TYPE ICEBERG"));
        assert!(reqs[2].contains("CREATE OR REPLACE TABLE user_totals USING ICEBERG"));
        let snap1 = executed[0]["committed_snapshot_id"].as_i64().unwrap();
        assert_eq!(snap1, 501);
        assert!(
            reqs[2].contains(&format!("VERSION AS OF {snap1}")),
            "downstream wave must pin concrete upstream snapshot {snap1}: {}",
            reqs[2]
        );

        // 3. Second `plan` with persisted state must report NoOp for both tables!
        let plan2 = run_flock_cli(
            "plan",
            &vec_str(&[
                models_dir.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
            ]),
        )?;
        assert_eq!(plan2["waves"][0]["mode"]["mode"].as_str(), Some("NoOp"));
        assert_eq!(plan2["waves"][1]["mode"]["mode"].as_str(), Some("NoOp"));
        Ok(())
    }

    #[test]
    fn flock_cli_plan_reads_real_iceberg_warehouse_snapshots() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let orders_dir = dir.path().join("orders");
        write_iceberg_metadata_version(&orders_dir, 1, 1001, 1_700_000_000_000);

        let cfg_path = dir.path().join("warehouse.json");
        std::fs::write(
            &cfg_path,
            serde_json::to_vec(&json!({
                "sources": { "orders": "orders" },
                "tables": []
            }))
            .unwrap(),
        )
        .unwrap();
        let model_path = dir.path().join("orders_dt.sql");
        std::fs::write(
            &model_path,
            "CREATE DYNAMIC TABLE orders_dt TARGET_LAG = '1 minute' AS SELECT id, amt FROM orders WHERE amt > 0;",
        )
        .unwrap();

        let planned = run_flock_cli(
            "plan",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--warehouse",
                cfg_path.to_str().unwrap(),
            ]),
        )?;
        let waves = planned["waves"].as_array().unwrap();
        assert_eq!(waves.len(), 1);
        assert_eq!(waves[0]["table"].as_str(), Some("orders_dt"));
        let pinned_snap = waves[0]["pinned_sources"][0]["to_snapshot_id"]
            .as_i64()
            .unwrap();
        assert_eq!(pinned_snap, 1001);
        Ok(())
    }

    #[test]
    fn flock_cli_warehouse_live_snapshot_overrides_stale_catalog_state() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let orders_dir = dir.path().join("orders");
        let snap1 = 2001i64;
        write_iceberg_metadata_version(&orders_dir, 1, snap1, 1_700_000_000_000);

        let cfg_path = dir.path().join("warehouse.json");
        std::fs::write(
            &cfg_path,
            serde_json::to_vec(&json!({
                "sources": { "orders": "orders" },
                "tables": []
            }))
            .unwrap(),
        )
        .unwrap();
        let model_path = dir.path().join("orders_dt.sql");
        std::fs::write(
            &model_path,
            "CREATE DYNAMIC TABLE orders_dt TARGET_LAG = '1 minute' AS SELECT id, amt FROM orders WHERE amt > 0;",
        )
        .unwrap();
        let state_path = dir.path().join("catalog_state.json");

        // Round 1: execute `up` against mock Flock server (single direct CTAS job) and persist
        // state.json + real Iceberg lineage metadata.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let dt_dir_srv = dir.path().join("orders_dt");
        let server_thread = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let req = read_http_request(&mut s);
            assert!(req.contains("CREATE OR REPLACE TABLE orders_dt USING ICEBERG"));
            write_iceberg_metadata_version(&dt_dir_srv, 1, 3001, 1_700_000_000_500);
            let body = serde_json::to_string(&json!({
                "job_id": 1,
                "state": "SUCCEEDED",
                "total_rows": 1,
                "wall_ms": 1.0,
                "sink_summary": {
                    "target_path": dt_dir_srv.to_string_lossy(),
                    "snapshot_id": 3001,
                    "rows_written": 1
                }
            }))
            .unwrap();
            write_http_json_response(&mut s, &body);
        });
        let up_res = run_flock_cli(
            "up",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--warehouse",
                cfg_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
                "--endpoint",
                &endpoint,
            ]),
        )?;
        server_thread.join().unwrap();
        assert_eq!(up_res["executed"].as_array().unwrap().len(), 1);

        // Immediately planning again with unchanged warehouse must be NoOp.
        let plan_noop = run_flock_cli(
            "plan",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--warehouse",
                cfg_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
            ]),
        )?;
        assert_eq!(plan_noop["waves"][0]["mode"]["mode"].as_str(), Some("NoOp"));

        // External Iceberg commit advances `orders` past the snapshot stored in state.json.
        let snap2 = 2002i64;
        write_iceberg_metadata_version(&orders_dir, 2, snap2, 1_700_000_060_000);

        // Round 2: live `--warehouse` snapshot must override stale `--catalog-state`.
        let plan_inc = run_flock_cli(
            "plan",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--warehouse",
                cfg_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
            ]),
        )?;
        assert_eq!(
            plan_inc["waves"][0]["mode"]["mode"].as_str(),
            Some("IncrementalDelta")
        );
        assert_eq!(
            plan_inc["waves"][0]["pinned_sources"][0]["from_snapshot_id"].as_i64(),
            Some(snap1)
        );
        assert_eq!(
            plan_inc["waves"][0]["pinned_sources"][0]["to_snapshot_id"].as_i64(),
            Some(snap2)
        );
        Ok(())
    }

    #[test]
    fn flock_cli_control_executes_once_then_stops_when_idle() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let model_path = dir.path().join("orders_dt.sql");
        std::fs::write(
            &model_path,
            "CREATE DYNAMIC TABLE orders_dt TARGET_LAG = '60 seconds' AS SELECT id, amt FROM orders WHERE amt > 0;",
        )
        .unwrap();
        let state_path = dir.path().join("state.json");
        std::fs::write(
            &state_path,
            serde_json::to_vec_pretty(&json!({
                "orders": { "current_snapshot_id": 42 }
            }))
            .unwrap(),
        )
        .unwrap();

        // Dry run works without --endpoint and mutates nothing.
        let dry = run_flock_cli(
            "control",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
                "--once",
                "--dry-run",
            ]),
        )?;
        assert_eq!(dry["dry_run"].as_bool(), Some(true));
        assert_eq!(
            dry["ticks"][0]["plan"]["due_waves"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );

        // Live control loop: tick 1 executes a single direct CTAS job, tick 2 sees NoOp and stops
        // via --stop-when-idle.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let req = read_http_request(&mut s);
            assert!(req.contains("CREATE OR REPLACE TABLE orders_dt USING ICEBERG"));
            write_http_json_response(
                &mut s,
                r#"{"job_id":7,"state":"SUCCEEDED","total_rows":10,"wall_ms":1.5,"sink_summary":{"snapshot_id":4001,"rows_written":10}}"#,
            );
        });

        let live = run_flock_cli(
            "control",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
                "--endpoint",
                &endpoint,
                "--max-ticks",
                "4",
                "--poll-interval-ms",
                "0",
                "--stop-when-idle",
            ]),
        )?;
        server.join().unwrap();
        let ticks = live["ticks"].as_array().unwrap();
        assert_eq!(ticks.len(), 2);
        assert_eq!(ticks[0]["executed"].as_array().map(Vec::len), Some(1));
        assert_eq!(ticks[1]["executed"].as_array().map(Vec::len), Some(0));
        assert_eq!(ticks[1]["plan"]["up_to_date"], json!(["orders_dt"]));
        Ok(())
    }
    #[test]
    fn operations_roundtrip_legacy_state_and_report_transitive_blockers() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("catalog_state.json");
        let sql = dir.path().join("tables.sql");
        std::fs::write(
            &sql,
            "CREATE DYNAMIC TABLE a AS SELECT id FROM src;
        CREATE DYNAMIC TABLE b AS SELECT id FROM a;
        CREATE DYNAMIC TABLE c TARGET_LAG = '10 seconds' AS SELECT id FROM b;
        CREATE DYNAMIC TABLE other TARGET_LAG = '10 seconds' AS SELECT id FROM src;",
        )
        .unwrap();
        std::fs::write(&path,r#"{"src":{"current_snapshot_id":1},"a":{"current_snapshot_id":2,"last_refresh_ms":1}}"#).unwrap();
        let command = |op: &str, args: &[&str]| {
            let mut params = vec![sql.to_str().unwrap().to_owned()];
            params.extend(vec_str(args));
            params.extend(vec_str(&["--catalog-state", path.to_str().unwrap()]));
            run_flock_cli(op, &params)
        };
        let initial = command("status", &[])?;
        assert_eq!(initial["tables"]["a"]["target_lag_ms"], 10000);
        assert_eq!(initial["tables"]["a"]["sla_breach"], true);
        assert!(initial["tables"]["a"]["blocker"].is_null());
        command("pause", &["a", "--reason", "scheduled maintenance"])?;
        command("recompute", &["a", "--cascade"])?;
        let status = command("status", &[])?;
        let tables = &status["tables"];
        assert_eq!(tables["a"]["pause_reason"], "scheduled maintenance");
        assert_eq!(tables["a"]["blocker"], "paused");
        assert_eq!(tables["c"]["blocker"], "upstream_paused");
        assert_eq!(tables["c"]["force_full_recompute"], true);
        assert_eq!(tables["other"]["force_full_recompute"], false);
        command("resume", &["a"])?;
        let saved = load_catalog_state_file(&path)?;
        assert_eq!(saved["a"].current_snapshot_id, Some(2));
        assert!(saved["a"].pause_reason.is_none() && saved["a"].force_full_recompute);
        assert!(command("pause", &["unknown"]).is_err());
        assert!(command("resume", &["a", "--cascade"]).is_err());
        assert!(command("recompute", &["src"]).is_err());
        assert_eq!(saved, load_catalog_state_file(&path)?);
        Ok(())
    }
    #[test]
    fn missing_audit_count_blocks_publication_and_is_visible_in_status() -> FlockResult<()> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let sql = dir.path().join("tables.sql");
        std::fs::write(
            &sql,
            "CREATE DYNAMIC TABLE a CHECK (valid: id > 0) AS SELECT id FROM src;
          CREATE DYNAMIC TABLE b TARGET_LAG = '10 seconds' AS SELECT id FROM a;",
        )
        .unwrap();
        std::fs::write(&path, r#"{"src":{"current_snapshot_id":1}}"#).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            for (i, body) in [
                r#"{"job_id":"job_A","state":"SUCCEEDED","total_rows":7}"#,
                r#"{"job_id":"job_B","state":"SUCCEEDED"}"#,
            ]
            .iter()
            .enumerate()
            {
                let (mut socket, _) = listener.accept().unwrap();
                let raw_req = read_http_request(&mut socket);
                let (_, req_body) = raw_req.split_once("\r\n\r\n").unwrap();
                let request: Value = serde_json::from_str(req_body).unwrap();
                if i == 1 {
                    assert_eq!(request["inputs"]["gf_candidate"], "job_A");
                }
                write_http_json_response(&mut socket, body);
            }
        });
        let args = vec_str(&[
            sql.to_str().unwrap(),
            "--catalog-state",
            path.to_str().unwrap(),
        ]);
        let mut up = args.clone();
        up.extend(vec_str(&["--endpoint", &endpoint]));
        let result = run_flock_cli("up", &up)?;
        server.join().unwrap();
        assert_eq!(result["executed"][0]["blocker"], "quality_blocked");
        let status = run_flock_cli("status", &args)?;
        assert_eq!(status["tables"]["b"]["blocker"], "quality_blocked");
        let report = &status["tables"]["a"]["quality_gate"][0];
        assert!(report["violations"].is_null());
        assert!(report["reason"].as_str().unwrap().contains("total_rows"));
        let saved = load_catalog_state_file(&path)?;
        assert!(saved["a"].current_snapshot_id.is_none());
        assert!(!saved.contains_key("b"));
        Ok(())
    }

    #[test]
    fn cli_help_flag_validation_stale_warehouse_and_missing_source_rejection() -> FlockResult<()> {
        // 1. All 8 leaf subcommands provide non-empty help text
        for subcmd in [
            "validate",
            "plan",
            "up",
            "control",
            "status",
            "pause",
            "resume",
            "recompute",
        ] {
            let text = help_for_args(subcmd, &vec_str(&["--help"]));
            assert!(text.is_some(), "missing --help text for `flock {subcmd}`");
            assert!(text.unwrap().contains(&format!("flock {subcmd}")));
        }

        let dir = tempfile::tempdir().unwrap();
        let model_path = dir.path().join("m.sql");
        std::fs::write(
            &model_path,
            "CREATE DYNAMIC TABLE dt TARGET_LAG = '30 seconds' AS SELECT id FROM orders;",
        )
        .unwrap();

        // 2. Stray incompatible flags are rejected per subcommand
        assert!(
            run_flock_cli(
                "validate",
                &vec_str(&[model_path.to_str().unwrap(), "--force"])
            )
            .is_err()
        );
        assert!(
            run_flock_cli("plan", &vec_str(&[model_path.to_str().unwrap(), "--once"])).is_err()
        );
        assert!(
            run_flock_cli(
                "status",
                &vec_str(&[model_path.to_str().unwrap(), "--max-ticks", "3"])
            )
            .is_err()
        );

        // 3. Invalid SQL models are rejected during validate
        for bad_sql in [
            "CREATE DYNAMIC TABLE dt TARGET_LAG='1 second' AS BADSQL * FROM orders;",
            "CREATE DYNAMIC TABLE dt TARGET_LAG='1 second' AS SELECT FROM orders;",
            "CREATE DYNAMIC TABLE dt TARGET_LAG='1 second' AS SELECT id FROM orders WHERE (;",
            "CREATE DYNAMIC TABLE dt TARGET_LAG='1 second' AS DELETE FROM orders;",
        ] {
            let p = dir.path().join("bad.sql");
            std::fs::write(&p, bad_sql).unwrap();
            assert!(
                run_flock_cli("validate", &vec_str(&[p.to_str().unwrap()])).is_err(),
                "expected validate to reject `{bad_sql}`"
            );
        }

        // 4. Stale warehouse directory removed on disk invalidates cached state.json snapshot
        let orders_dir = dir.path().join("orders");
        write_iceberg_metadata_version(&orders_dir, 1, 55, 1_700_000_000_000);
        let cfg_path = dir.path().join("warehouse.json");
        std::fs::write(
            &cfg_path,
            serde_json::to_vec(&json!({ "sources": { "orders": "orders" }, "tables": [] }))
                .unwrap(),
        )
        .unwrap();
        let state_path = dir.path().join("state.json");
        std::fs::write(&state_path, r#"{"orders":{"current_snapshot_id":55}}"#).unwrap();
        std::fs::remove_dir_all(&orders_dir).unwrap();

        let plan = run_flock_cli(
            "plan",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--warehouse",
                cfg_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
            ]),
        )?;
        assert_eq!(
            plan["waves"][0]["blocker"].as_str(),
            Some("missing_source"),
            "removed warehouse source directory must invalidate cached snapshot"
        );

        // 5. `flock up` fails closed when all sources are missing (instead of silently exiting 0)
        let up_err = run_flock_cli(
            "up",
            &vec_str(&[
                model_path.to_str().unwrap(),
                "--warehouse",
                cfg_path.to_str().unwrap(),
                "--catalog-state",
                state_path.to_str().unwrap(),
                "--endpoint",
                "http://127.0.0.1:1",
            ]),
        );
        assert!(up_err.is_err());
        Ok(())
    }
}
