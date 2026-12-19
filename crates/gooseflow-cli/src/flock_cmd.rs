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
use gooseflow_flock::load_warehouse_store;
use gooseflow_flock::loader::FlockConnectionRequest;
use gooseflow_flock::loader::GoosefileSpec;
use gooseflow_flock::loader::LEGACY_WAREHOUSE_DEPRECATION_WARNING;
use gooseflow_flock::loader::ResolvedFlockConnection;
use gooseflow_flock::loader::goosefile_compute_connection;
use gooseflow_flock::loader::goosefile_has_host_bound_resources;
use gooseflow_flock::loader::goosefile_warehouse_read_only;
use gooseflow_flock::loader::parse_goosefile_spec;
use gooseflow_flock::loader::resolve_flock_connection;
use gooseflow_flock::loader::try_load_warehouse_store_from_goosefile;
use gooseflow_flock::save_catalog_state_file_atomic;
use serde_json::Value;
use serde_json::json;
use serde_json::to_value;

pub const FLOCK_HELP: &str = "Usage:
  gooseflow flock validate MODELS_PATH [--base TABLE]... [--goosefile PATH] [--client-config PATH] [--connection NAME] [--endpoint URL] [--token-env VAR] [--timeout-ms N]
  gooseflow flock plan MODELS_PATH [--base TABLE]... [--goosefile PATH] [--catalog-state STATE.json] [--warehouse CONFIG.json]
  gooseflow flock up MODELS_PATH [--goosefile PATH] [--client-config PATH] [--connection NAME] [--endpoint URL] [--base TABLE]... [--catalog-state STATE.json] [--warehouse CONFIG.json] [--dry-run] [--token-env VAR] [--timeout-ms N]
  gooseflow flock control MODELS_PATH [--goosefile PATH] [--client-config PATH] [--connection NAME] [--endpoint URL] [--base TABLE]... [--catalog-state STATE.json] [--warehouse CONFIG.json] [--once | --max-ticks N] [--poll-interval-ms N] [--stop-when-idle] [--force] [--dry-run] [--token-env VAR] [--timeout-ms N]

  gooseflow flock status MODELS_PATH [--goosefile PATH] [--catalog-state STATE.json] [--warehouse CONFIG.json]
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

Configuration:
  --goosefile PATH       Goosefile.toml defining [auth.*], [catalogs.*] (`iceberg-s3` or local `iceberg`), and [defaults].use
  --client-config PATH   client.toml defining [connections.<name>] (default: $GOOSE_CONFIG_DIR/client.toml or $XDG_CONFIG_HOME/goose/client.toml)
  --connection NAME      Named Flock connection from client.toml (overrides Goosefile [catalogs.<alias>].compute and [defaults].connection)
  --warehouse FILE       Deprecated legacy warehouse.json (prefer --goosefile Goosefile.toml)";

pub fn help_for_args(subcmd: &str, extra: &[String]) -> Option<&'static str> {
    if matches!(subcmd, "--help" | "-h") {
        return Some(FLOCK_HELP);
    }
    if extra.iter().any(|a| a == "--help" || a == "-h") {
        return match subcmd {
            "validate" => Some(
                "Usage:\n  gooseflow flock validate MODELS_PATH [--base TABLE]... [--goosefile PATH] [--client-config PATH] [--connection NAME] [--endpoint URL] [--token-env VAR] [--timeout-ms N]\n\nParse SQL models, verify cascading DAG & IVM capability, and optionally validate a Goosefile on Flock.",
            ),
            "plan" => Some(
                "Usage:\n  gooseflow flock plan MODELS_PATH [--base TABLE]... [--goosefile PATH] [--catalog-state STATE.json] [--warehouse CONFIG.json]\n\nCompute cascading wave plan, DOWNSTREAM freshness inheritance, diamond CONSISTENT_ROOT_CUT, and rewritten SQL.",
            ),
            "up" => Some(
                "Usage:\n  gooseflow flock up MODELS_PATH [--goosefile PATH] [--client-config PATH] [--connection NAME] [--endpoint URL] [--base TABLE]... [--catalog-state STATE.json] [--warehouse CONFIG.json] [--dry-run] [--token-env VAR] [--timeout-ms N]\n\nExecute cascading Flow Table waves against Flock (/api/v1/jobs), materialize Apache Iceberg tables, and persist lineage watermarks.",
            ),
            "control" => Some(
                "Usage:\n  gooseflow flock control MODELS_PATH [--goosefile PATH] [--client-config PATH] [--connection NAME] [--endpoint URL] [--base TABLE]... [--catalog-state STATE.json] [--warehouse CONFIG.json] [--once | --max-ticks N] [--poll-interval-ms N] [--stop-when-idle] [--force] [--dry-run] [--token-env VAR] [--timeout-ms N]\n\nRun freshness-driven continuous Flow Table reconciliation loop against Flock (/api/v1/jobs).",
            ),
            "status" => Some(
                "Usage:\n  gooseflow flock status MODELS_PATH [--base TABLE]... [--goosefile PATH] [--catalog-state STATE.json] [--warehouse CONFIG.json]\n\nInspect current snapshot, freshness, SLA status, blockers, and quality gate results.",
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
    client_config: Option<PathBuf>,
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
        } else if arg == "--client-config" {
            flags.client_config = Some(PathBuf::from(take_val("--client-config", &mut i)?));
        } else if let Some(v) = arg.strip_prefix("--client-config=") {
            flags.client_config = Some(PathBuf::from(v));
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
    let allows_goosefile = matches!(subcmd, "validate" | "plan" | "up" | "control" | "status");
    ensure!(
        flags.endpoint.is_none() || allows_endpoint,
        FlockError::new(format!("--endpoint is not valid for `flock {subcmd}`"))
    );
    ensure!(
        flags.client_config.is_none() || allows_endpoint,
        FlockError::new(format!("--client-config is not valid for `flock {subcmd}`"))
    );
    ensure!(
        flags.connection.is_none() || allows_endpoint,
        FlockError::new(format!("--connection is not valid for `flock {subcmd}`"))
    );
    ensure!(
        flags.goosefile.is_none() || allows_goosefile,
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

struct LoadedGoosefile {
    path: PathBuf,
    raw_text: String,
    spec: Option<GoosefileSpec>,
}

impl LoadedGoosefile {
    fn load(path: &Path) -> FlockResult<Self> {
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
                Some(parse_goosefile_spec(&raw_text).or_raise(|| {
                    FlockError::new(format!("loading Goosefile {}", path.display()))
                })?)
            };
        Ok(Self {
            path: path.to_path_buf(),
            raw_text,
            spec,
        })
    }

    fn compute_connection(&self) -> Option<String> {
        self.spec.as_ref().and_then(goosefile_compute_connection)
    }

    /// Returns the workspace text to forward on `/api/v1/jobs`, omitting
    /// Goosefiles with host-bound credentials or local filesystem mounts that
    /// must stay host-mounted on `goose serve -w`.
    fn remote_workspace_dsl(&self) -> Option<String> {
        if self
            .spec
            .as_ref()
            .is_some_and(goosefile_has_host_bound_resources)
        {
            None
        } else {
            Some(self.raw_text.clone())
        }
    }
}

fn load_warehouse_store_from_flags(
    flags: &FlockFlags,
    loaded_goosefile: Option<&LoadedGoosefile>,
) -> FlockResult<Option<WarehouseStore>> {
    if let Some(wh_path) = flags.warehouse_config.as_deref() {
        eprintln!("{LEGACY_WAREHOUSE_DEPRECATION_WARNING}");
        return Ok(Some(load_warehouse_store(wh_path)?));
    }
    if let Some(gf) = loaded_goosefile
        && gf.spec.is_some()
    {
        return try_load_warehouse_store_from_goosefile(&gf.path);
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
    let (models, views) = load_model_decls_from_path(Path::new(models_path))?;

    if let Some(table) = table {
        return intervene(subcmd, table, &flags, &models);
    }
    let loaded_goosefile = flags
        .goosefile
        .as_deref()
        .map(LoadedGoosefile::load)
        .transpose()?;
    let goosefile_compute = loaded_goosefile
        .as_ref()
        .and_then(LoadedGoosefile::compute_connection);

    match subcmd {
        "status" => status(&flags, &models, loaded_goosefile.as_ref(), current_utc_ms()),
        "validate" => {
            // Offline `validate` checks SQL parsing, DAG acyclicity, DOWNSTREAM consumer
            // rules, Goosefile schema, and IVM capability without requiring live S3
            // credentials or live catalog snapshots.
            let legacy_warehouse = if let Some(wh_path) = flags.warehouse_config.as_deref() {
                eprintln!("{LEGACY_WAREHOUSE_DEPRECATION_WARNING}");
                Some(load_warehouse_store(wh_path)?)
            } else {
                None
            };
            let mut catalog =
                load_combined_catalog_state_with_store(&flags, &models, legacy_warehouse.as_ref())?;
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

            let remote_conn = if flags.endpoint.is_some()
                || flags.connection.is_some()
                || flags.client_config.is_some()
            {
                resolve_flock_connection(&FlockConnectionRequest {
                    explicit_endpoint: flags.endpoint.as_deref(),
                    explicit_connection: flags.connection.as_deref(),
                    goosefile_compute: None,
                    explicit_client_config: flags.client_config.as_deref(),
                    explicit_token_env: flags.token_env.as_deref(),
                    explicit_timeout_ms: flags.timeout_ms,
                    allow_default_connection: false,
                })?
            } else {
                None
            };

            let workspace_validation = match (remote_conn.as_ref(), loaded_goosefile.as_ref()) {
                (Some(conn), Some(gf)) => {
                    let client = build_http_client_from_resolved(conn)?;
                    let decls = client.validate_workspace(&gf.raw_text)?;
                    Some(json!({ "valid": true, "declarations": decls, "remote_validated": true }))
                }
                (None, Some(gf)) => {
                    Some(json!({ "loaded_bytes": gf.raw_text.len(), "remote_validated": false }))
                }
                _ => None,
            };

            Ok(json!({
                "valid": true,
                "models": models.len(),
                "views": views.iter().map(|v| &v.name).collect::<Vec<_>>(),
                "base_tables": bases,
                "topo_order": plan.topological_order,
                "effective_policies": plan.policies,
                "workspace_validation": workspace_validation,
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
                command: "up",
                client: std::cell::OnceCell::new(),
            };
            let workspace_dsl = loaded_goosefile
                .as_ref()
                .and_then(LoadedGoosefile::remote_workspace_dsl);

            let orchestrator = CascadeOrchestrator {
                executor: client,
                tenant_map: TenantPriorityMap::default(),
                workspace_dsl,
            };
            let mut controller = FlockController::new(orchestrator).with_views(views);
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
                command: "control",
                client: std::cell::OnceCell::new(),
            };
            let workspace_dsl = loaded_goosefile
                .as_ref()
                .and_then(LoadedGoosefile::remote_workspace_dsl);

            let mut controller = FlockController::new(CascadeOrchestrator {
                executor: client,
                tenant_map: TenantPriorityMap::default(),
                workspace_dsl,
            })
            .with_views(views);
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
    command: &'static str,
    client: std::cell::OnceCell<HttpFlockClient>,
}
impl LazyClient<'_> {
    fn get(&self) -> FlockResult<&HttpFlockClient> {
        if let Some(c) = self.client.get() {
            return Ok(c);
        }
        let flags = self.flags;
        let conn = resolve_flock_connection(&FlockConnectionRequest {
                explicit_endpoint: flags.endpoint.as_deref(),
                explicit_connection: flags.connection.as_deref(),
                goosefile_compute:self.compute,
                explicit_client_config:flags.client_config.as_deref(),
                explicit_token_env:flags.token_env.as_deref(),
                explicit_timeout_ms:flags.timeout_ms,
                allow_default_connection:true,
            })?
        .ok_or_raise(|| {
            FlockError::new(format!(
                "a due wave in gooseflow flock {} requires --endpoint URL, --connection NAME or Goosefile compute",
                self.command
            ))
        })?;
        let client = build_http_client_from_resolved(&conn)?;
        Ok(self.client.get_or_init(|| client))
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
