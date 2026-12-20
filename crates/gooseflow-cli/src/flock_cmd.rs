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

//! CLI handlers for `gooseflow <validate|plan|up|status|pause|resume|recompute>`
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
use gooseflow_flock::FlockExecutor;
use gooseflow_flock::FlockJobRecord;
use gooseflow_flock::FlockJobRequest;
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
use gooseflow_flock::load_model_decls_from_path;
use gooseflow_flock::loader::FlockConnectionRequest;
use gooseflow_flock::loader::GoosefileSpec;
use gooseflow_flock::loader::ResolvedFlockConnection;
use gooseflow_flock::loader::goosefile_compute_connection;
use gooseflow_flock::loader::goosefile_warehouse_read_only;
use gooseflow_flock::loader::parse_workspace;
use gooseflow_flock::loader::resolve_flock_connection;
use gooseflow_flock::loader::warehouse_from_spec;
use gooseflow_flock::save_catalog_state_file_atomic;
use serde_json::Value;
use serde_json::json;
use serde_json::to_value;

pub const FLOCK_HELP: &str = "Usage:
  gooseflow validate|plan|status MODELS_PATH [OPTIONS]
  gooseflow up MODELS_PATH [--watch] [--dry-run] [OPTIONS]
  gooseflow pause|resume|recompute MODELS_PATH TABLE [--catalog-state FILE] [--dry-run]
  gooseflow simulate SCENARIO.json
  gooseflow --version

Options:
  -w, --workspace PATH   Goosefile.toml (GOOSE_WORKSPACE)
  --profile NAME         Workspace profile (GOOSE_PROFILE)
  --base TABLE           Declare a source (repeatable)
  --catalog-state FILE   Persist controller state
  --connection NAME      Connection in config.toml (GOOSE_CONFIG)
  --endpoint URL         Override compute endpoint (GOOSE_ENDPOINT)
  --tenant ID            Explicit gateway tenant
  --token-env VAR        Read bearer token from VAR
  --timeout-ms N         HTTP timeout
  --watch                Reconcile continuously (--max-ticks N, --poll-interval-ms N,
                         --stop-when-idle, --force, --once)
  --reason TEXT          Reason for pause
  --cascade              Recompute downstream tables too";

#[derive(Default)]
struct FlockFlags {
    positional: Vec<String>,
    base_tables: Vec<String>,
    catalog_state: Option<PathBuf>,
    profile: Option<String>,
    tenant: Option<String>,
    watch: bool,
    goosefile: Option<PathBuf>,

    connection: Option<String>,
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
        if !arg.starts_with('-') {
            flags.positional.push(arg.clone());
        } else if arg == "--reason" {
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
        } else if arg == "--watch" {
            flags.watch = true;
        } else if arg == "--tenant" {
            flags.tenant = Some(take_val(arg, &mut i)?);
        } else if let Some(v) = arg.strip_prefix("--tenant=") {
            flags.tenant = Some(v.to_owned());
        } else if arg == "--profile" {
            flags.profile = Some(take_val(arg, &mut i)?);
        } else if let Some(v) = arg.strip_prefix("--profile=") {
            flags.profile = Some(v.to_owned());
        } else if arg == "-w" || arg == "--workspace" {
            flags.goosefile = Some(take_val(arg, &mut i)?.into());
        } else if let Some(v) = arg.strip_prefix("--workspace=") {
            flags.goosefile = Some(v.into());
        } else if arg == "--connection" {
            flags.connection = Some(take_val("--connection", &mut i)?);
        } else if let Some(v) = arg.strip_prefix("--connection=") {
            flags.connection = Some(v.to_owned());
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
                "unknown flag `{arg}`\n{FLOCK_HELP}"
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
    flags.goosefile = flags
        .goosefile
        .or_else(|| {
            std::env::var_os("GOOSE_WORKSPACE")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
        })
        .or_else(|| {
            Path::new("Goosefile.toml")
                .is_file()
                .then(|| PathBuf::from("Goosefile.toml"))
        });
    flags.profile = flags.profile.or_else(|| {
        std::env::var("GOOSE_PROFILE")
            .ok()
            .filter(|v| !v.trim().is_empty())
    });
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
        FlockError::new(format!("--once is not valid for `{subcmd}`"))
    );
    ensure!(
        flags.max_ticks.is_none() || is_control,
        FlockError::new(format!("--max-ticks is not valid for `{subcmd}`"))
    );
    ensure!(
        flags.poll_interval_ms.is_none() || is_control,
        FlockError::new(format!("--poll-interval-ms is not valid for `{subcmd}`"))
    );
    ensure!(
        !flags.stop_when_idle || is_control,
        FlockError::new(format!("--stop-when-idle is not valid for `{subcmd}`"))
    );
    ensure!(
        !flags.force || is_control,
        FlockError::new(format!("--force is not valid for `{subcmd}`"))
    );
    let allows_dry_run = matches!(subcmd, "up" | "control" | "pause" | "resume" | "recompute");
    ensure!(
        !flags.dry_run || allows_dry_run,
        FlockError::new(format!("--dry-run is not valid for `{subcmd}`"))
    );
    let allows_endpoint = matches!(subcmd, "validate" | "up" | "control");
    ensure!(
        flags.endpoint.is_none() || allows_endpoint,
        FlockError::new(format!("--endpoint is not valid for `{subcmd}`"))
    );
    ensure!(
        flags.tenant.is_none() || allows_endpoint,
        FlockError::new(format!("--tenant is not valid for `{subcmd}`"))
    );
    ensure!(
        flags.connection.is_none() || allows_endpoint,
        FlockError::new(format!("--connection is not valid for `{subcmd}`"))
    );

    ensure!(
        flags.token_env.is_none() || allows_endpoint,
        FlockError::new(format!("--token-env is not valid for `{subcmd}`"))
    );
    ensure!(
        flags.timeout_ms.is_none() || allows_endpoint,
        FlockError::new(format!("--timeout-ms is not valid for `{subcmd}`"))
    );
    Ok(())
}

struct LoadedGoosefile {
    path: PathBuf,

    spec: Option<GoosefileSpec>,
}

impl LoadedGoosefile {
    fn load(path: &Path, profile: Option<&str>) -> FlockResult<Self> {
        let raw_text = load_goosefile(path)?;
        let is_legacy_sql = path.extension().is_none()
            && raw_text
                .trim_start()
                .get(..8)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("CATALOG "));
        let spec =
            if is_legacy_sql {
                None
            } else {
                Some(parse_workspace(&raw_text, profile).or_raise(|| {
                    FlockError::new(format!("loading Goosefile {}", path.display()))
                })?)
            };
        Ok(Self {
            path: path.to_path_buf(),

            spec,
        })
    }

    fn compute_connection(&self) -> Option<String> {
        self.spec.as_ref().and_then(goosefile_compute_connection)
    }
}

fn load_warehouse_store_from_flags(
    _flags: &FlockFlags,
    loaded: Option<&LoadedGoosefile>,
) -> FlockResult<Option<WarehouseStore>> {
    if let Some(gf) = loaded
        && let Some(spec) = &gf.spec
    {
        return warehouse_from_spec(&gf.path, spec);
    }
    Ok(None)
}

/// Refuses to run write commands against a Goosefile catalog marked `read_only`.
fn ensure_writable_goosefile_catalog(
    loaded_goosefile: Option<&LoadedGoosefile>,
    dry_run: bool,
) -> FlockResult<()> {
    if dry_run {
        return Ok(());
    }
    let Some(spec) = loaded_goosefile.and_then(|gf| gf.spec.as_ref()) else {
        return Ok(());
    };
    let Some((alias, read_only)) = goosefile_warehouse_read_only(spec)? else {
        return Ok(());
    };
    ensure!(
        !read_only,
        FlockError::new(format!(
            "Goosefile catalog `{alias}` is read_only; set `read_only = false` in [catalogs.{alias}] to let GooseFlow write"
        ))
    );
    Ok(())
}

fn build_http_client_from_resolved(conn: &ResolvedFlockConnection) -> FlockResult<HttpFlockClient> {
    let mut cfg = FlockClientConfig::new(conn.endpoint.clone());
    if let Some(ms) = conn.timeout_ms {
        ensure!(ms > 0, FlockError::new("--timeout-ms must be > 0"));
        cfg.read_timeout = Duration::from_millis(ms);
    }
    cfg.bearer_token = conn.bearer_token.clone();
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
/// baseline and overlaying live Iceberg metadata from the selected workspace.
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
    loaded_goosefile: Option<&LoadedGoosefile>,
) -> FlockResult<BTreeMap<String, TableCatalogState>> {
    let warehouse = load_warehouse_store_from_flags(flags, loaded_goosefile)?;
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

fn status(
    flags: &FlockFlags,
    models: &[FlowTableModel],
    loaded_goosefile: Option<&LoadedGoosefile>,
    now: i64,
) -> FlockResult<Value> {
    let state = load_combined_catalog_state(flags, models, loaded_goosefile)?;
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
    let flags = parse_flock_flags(extra)?;
    let (models_path, table) = match (flags.positional.as_slice(), subcmd) {
        ([path, table], "pause" | "resume" | "recompute") => (path, Some(table)),
        ([_], "pause" | "resume" | "recompute") => {
            bail!(FlockError::new("missing flow table name"))
        }
        ([path], _) => (path, None),
        _ => bail!(FlockError::new(FLOCK_HELP)),
    };
    ensure!(
        subcmd != "control" && (!flags.watch || subcmd == "up"),
        FlockError::new("use up --watch")
    );
    let subcmd = if flags.watch { "control" } else { subcmd };
    validate_flags_for_subcommand(subcmd, &flags)?;
    let (models, views) = load_model_decls_from_path(Path::new(models_path))?;

    if let Some(table) = table {
        return intervene(subcmd, table, &flags, &models);
    }
    let loaded_goosefile = flags
        .goosefile
        .as_deref()
        .map(|path| LoadedGoosefile::load(path, flags.profile.as_deref()))
        .transpose()?;
    let goosefile_compute = loaded_goosefile
        .as_ref()
        .and_then(LoadedGoosefile::compute_connection);

    let scope = loaded_goosefile
        .as_ref()
        .and_then(|gf| gf.spec.as_ref())
        .map(gooseflow_flock::loader::view_scope)
        .transpose()?
        .flatten();
    match subcmd {
        "status" => status(&flags, &models, loaded_goosefile.as_ref(), current_utc_ms()),
        "validate" => {
            // Offline `validate` checks SQL parsing, DAG acyclicity, DOWNSTREAM consumer
            // rules, Goosefile schema, and IVM capability without requiring live S3
            // credentials or live catalog snapshots.
            let mut catalog = load_combined_catalog_state_with_store(&flags, &models, None)?;
            let bases = resolve_base_tables(&flags.base_tables, &models, &catalog);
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

            Ok(json!({
                "valid": true,"workspace_validation":{"remote_validated":false},
                "models": models.len(),
                "views": views.iter().map(|v| &v.name).collect::<Vec<_>>(),
                "base_tables": bases,
                "topo_order": plan.topological_order,
                "effective_policies": plan.policies,

            }))
        }
        "plan" => {
            let catalog = load_combined_catalog_state(&flags, &models, loaded_goosefile.as_ref())?;
            let bases = resolve_base_tables(&flags.base_tables, &models, &catalog);
            let base_refs: Vec<&str> = bases.iter().map(String::as_str).collect();
            let plan = build_cascade_plan(&base_refs, &models, &catalog)?;
            to_value(plan).or_raise(|| FlockError::new("serializing cascade plan JSON"))
        }
        "up" => {
            ensure_writable_goosefile_catalog(loaded_goosefile.as_ref(), flags.dry_run)?;
            let _guard = if flags.dry_run {
                None
            } else {
                lock_state(&flags)?
            };
            let warehouse_store =
                load_warehouse_store_from_flags(&flags, loaded_goosefile.as_ref())?;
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

            let client = LazyClient {
                flags: &flags,
                compute: goosefile_compute.as_deref(),
                client: Default::default(),
            };

            let orchestrator = CascadeOrchestrator {
                executor: client,
                tenant_map: TenantPriorityMap::default(),
                workspace_dsl: loaded_goosefile
                    .as_ref()
                    .map(|gf| gf.path.display().to_string()),
            };
            let mut controller = FlockController::new(orchestrator)
                .with_views(views)
                .with_view_scope(scope);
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
                    "cannot run `up`: source table(s) have no committed snapshot in warehouse or catalog state: {}",
                    missing_bases.join(", ")
                )));
            }
            Ok(json!({
                "dry_run": false,
                "base_tables": bases,
                "topo_order": plan.topological_order,
                "executed": executed,
                "published_views": report.published_views,
                "wake_tier": report.wake_tier,
                "catalog_state_saved": flags.catalog_state.is_some(),
            }))
        }
        "control" => {
            ensure_writable_goosefile_catalog(loaded_goosefile.as_ref(), flags.dry_run)?;
            let warehouse_store =
                load_warehouse_store_from_flags(&flags, loaded_goosefile.as_ref())?;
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
                            "wake_tier": gooseflow_flock::WakeTier::L0Idle,
                            "published_views": [],
                            "now_ms": now_ms,
                            "dry_run": true,
                            "plan": tick_plan,
                            "executed": [],
                        }
                    ],
                }));
            }

            let client = LazyClient {
                flags: &flags,
                compute: goosefile_compute.as_deref(),
                client: Default::default(),
            };

            let mut controller = FlockController::new(CascadeOrchestrator {
                executor: client,
                tenant_map: TenantPriorityMap::default(),
                workspace_dsl: loaded_goosefile
                    .as_ref()
                    .map(|gf| gf.path.display().to_string()),
            })
            .with_views(views)
            .with_view_scope(scope);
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

/// Resolve credentials only on first compute use, then reuse the client across ticks.
struct LazyClient<'a> {
    flags: &'a FlockFlags,
    compute: Option<&'a str>,
    client: std::cell::RefCell<Option<Session>>,
}

struct Session {
    http: HttpFlockClient,
    child: Option<Server>,
}
struct Server(std::process::Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
impl Server {
    fn start(flags: &FlockFlags) -> FlockResult<Session> {
        use std::io::BufRead;
        use std::process::Command;
        use std::process::Stdio;
        let path = flags.goosefile.as_deref().ok_or_raise(|| {
            FlockError::new("local execution requires a Goosefile.toml workspace or --endpoint")
        })?;
        let mut cmd = Command::new(std::env::var_os("GOOSE_BIN").unwrap_or_else(|| "goose".into()));
        cmd.env_remove("GOOSE_TOKEN")
            .env_remove("GOOSE_TOKEN_FILE")
            .env_remove("GOOSE_INSECURE_NO_AUTH")
            .args(["serve", "--dev-token", "-w"])
            .arg(path);
        if let Some(profile) = &flags.profile {
            cmd.arg("--profile").arg(profile);
        }
        let mut server = Server(
            cmd.args(["--http", "127.0.0.1:0", "--idle-exit-secs", "300"])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .or_raise(|| FlockError::new("starting goose serve"))?,
        );
        let stderr = server
            .0
            .stderr
            .take()
            .ok_or_raise(|| FlockError::new("missing server stderr"))?;
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut token = None;
            let mut endpoint = None;
            let mut sent = false;
            for line in std::io::BufReader::new(stderr)
                .lines()
                .map_while(std::result::Result::ok)
            {
                if sent {
                    continue;
                }
                if let Some(value) = line.trim().strip_prefix("Goose temporary client token:") {
                    token = Some(value.trim().to_owned());
                }
                if let Some(value) = line.trim().strip_prefix("Console & HTTP API") {
                    endpoint = value.trim().strip_prefix(':').map(|s| s.trim().to_owned());
                }
                if let (Some(t), Some(e)) = (&token, &endpoint) {
                    let _ = tx.send((t.clone(), e.clone()));
                    sent = true;
                    token = None;
                }
            }
        });
        let (token, endpoint) = rx.recv_timeout(Duration::from_secs(30)).or_raise(|| {
            FlockError::new("goose serve did not announce credentials and endpoint")
        })?;
        ensure!(
            !token.is_empty()
                && endpoint
                    .trim_end_matches('/')
                    .strip_prefix("http://127.0.0.1:")
                    .and_then(|s| s.parse::<u16>().ok())
                    .is_some_and(|p| p > 0),
            FlockError::new("invalid local server handshake")
        );
        let mut config = FlockClientConfig::new(endpoint);
        config.bearer_token = Some(token);
        if let Some(ms) = flags.timeout_ms {
            config.read_timeout = Duration::from_millis(ms);
        }
        Ok(Session {
            http: HttpFlockClient::new(config)?,
            child: Some(server),
        })
    }
}
impl LazyClient<'_> {
    fn get(&self) -> FlockResult<std::cell::Ref<'_, HttpFlockClient>> {
        let mut session = self.client.borrow_mut();
        if let Some(server) = session.as_mut().and_then(|s| s.child.as_mut())
            && server
                .0
                .try_wait()
                .or_raise(|| FlockError::new("checking goose serve"))?
                .is_some()
        {
            *session = None;
        }
        if session.is_none() {
            let flags = self.flags;
            let conn = resolve_flock_connection(&FlockConnectionRequest {
                explicit_endpoint: flags.endpoint.as_deref(),
                explicit_connection: flags.connection.as_deref(),
                goosefile_compute: self.compute,
                explicit_client_config: None,
                explicit_token_env: flags.token_env.as_deref(),
                explicit_timeout_ms: flags.timeout_ms,
                allow_default_connection: true,
            })?;
            let mut next = match conn {
                Some(c) => Session {
                    http: build_http_client_from_resolved(&c)?,
                    child: None,
                },
                None => Server::start(flags)?,
            };
            next.http = next.http.with_tenant(flags.tenant.clone());
            *session = Some(next);
        }
        drop(session);
        std::cell::Ref::filter_map(self.client.borrow(), |s| s.as_ref().map(|v| &v.http))
            .map_err(|_| FlockError::new("missing client").into())
    }
}
impl FlockExecutor for LazyClient<'_> {
    fn submit(&self, req: &FlockJobRequest) -> FlockResult<FlockJobRecord> {
        self.get()?.submit(req)
    }
    fn poll(&self, id: &str, wait: u64, tenant: Option<&str>) -> FlockResult<FlockJobRecord> {
        self.get()?.poll(id, wait, tenant)
    }
    fn cancel(&self, id: &str, tenant: Option<&str>) -> FlockResult<FlockJobRecord> {
        self.get()?.cancel(id, tenant)
    }
}
