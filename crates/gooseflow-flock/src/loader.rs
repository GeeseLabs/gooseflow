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

//! File/directory loaders for `models/*.sql`, `Goosefile` workspace DSL,
//! catalog-state persistence, and Apache Iceberg metadata snapshot introspection
//! and atomic lineage commit.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use serde_json::Value;

static TMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

use crate::cascade::IcebergLineageSummary;
use crate::cascade::SnapshotSummaryEntry;
use crate::cascade::TableCatalogState;
use crate::cascade::UpstreamTransition;
use crate::cascade::format_root_cut;
use crate::error::FlockError;
use crate::error::OptionExt;
use crate::error::Result;
use crate::error::ResultExt;
use crate::error::bail;
use crate::error::ensure;
use crate::s3_cas::LINEAGE_SNAPSHOT_ID_PROP;
use crate::s3_cas::S3CasCatalogConfig;
use crate::s3_cas::S3CasWarehouse;
use crate::sql_model::FlowTableModel;
use crate::sql_model::parse_models_sql;

/// Loads `CREATE FLOW TABLE` models from either a single `.sql` file or a
/// directory containing `*.sql` files (sorted deterministically by filename).
/// Rejects empty model sets and duplicate flow table definitions across files.
pub fn load_models_from_path(path: &Path) -> Result<Vec<FlowTableModel>> {
    let meta = std::fs::metadata(path)
        .or_raise(|| FlockError::new(format!("inspecting models path {}", path.display())))?;
    let mut files: Vec<PathBuf> = Vec::new();
    if meta.is_file() {
        files.push(path.to_path_buf());
    } else if meta.is_dir() {
        for entry in std::fs::read_dir(path)
            .or_raise(|| FlockError::new(format!("reading models directory {}", path.display())))?
        {
            let entry = entry.or_raise(|| {
                FlockError::new(format!(
                    "reading entry in models directory {}",
                    path.display()
                ))
            })?;
            let p = entry.path();
            if p.is_file()
                && p.extension()
                    .and_then(|e| e.to_str())
                    .is_some_and(|e| e.eq_ignore_ascii_case("sql"))
            {
                files.push(p);
            }
        }
        files.sort();
        ensure!(
            !files.is_empty(),
            FlockError::new(format!("no `.sql` model files found in {}", path.display()))
        );
    } else {
        bail!(FlockError::new(format!(
            "models path {} is neither a file nor a directory",
            path.display()
        )));
    }

    let mut models = Vec::new();
    let mut seen_lower = BTreeSet::new();
    for file in files {
        let sql = std::fs::read_to_string(&file)
            .or_raise(|| FlockError::new(format!("reading SQL model file {}", file.display())))?;
        let parsed = parse_models_sql(&sql)
            .or_raise(|| FlockError::new(format!("parsing SQL model file {}", file.display())))?;
        for model in parsed {
            ensure!(
                seen_lower.insert(model.name.to_ascii_lowercase()),
                FlockError::new(format!(
                    "duplicate flow table `{}` defined in {}",
                    model.name,
                    file.display()
                ))
            );
            models.push(model);
        }
    }
    ensure!(
        !models.is_empty(),
        FlockError::new(format!(
            "no CREATE FLOW TABLE statements found in {}",
            path.display()
        ))
    );
    Ok(models)
}

/// Loads a `Goosefile` workspace DSL file for reuse by Flock (`/api/v1/jobs`).
pub fn load_goosefile(path: &Path) -> Result<String> {
    let text = std::fs::read_to_string(path)
        .or_raise(|| FlockError::new(format!("reading Goosefile {}", path.display())))?;
    ensure!(
        !text.trim().is_empty(),
        FlockError::new(format!("Goosefile {} is empty", path.display()))
    );
    Ok(text)
}

/// Validates semantic invariants on a loaded catalog state map.
pub fn validate_catalog_state(state: &BTreeMap<String, TableCatalogState>) -> Result<()> {
    for (table, entry) in state {
        if let Some(id) = entry.current_snapshot_id {
            ensure!(
                id > 0,
                FlockError::new(format!(
                    "invalid negative or zero current_snapshot_id ({id}) for table `{table}`"
                ))
            );
        }
        for (src, &wm) in &entry.upstream_watermarks {
            ensure!(
                wm > 0,
                FlockError::new(format!(
                    "invalid negative or zero upstream watermark ({wm}) for `{table}` <- `{src}`"
                ))
            );
        }
        for (root, &cut) in &entry.root_cut {
            ensure!(
                cut > 0,
                FlockError::new(format!(
                    "invalid negative or zero root_cut ({cut}) for `{table}` <- `{root}`"
                ))
            );
        }
        ensure!(
            entry.estimated_change_pct <= 100,
            FlockError::new(format!(
                "invalid estimated_change_pct ({}) for table `{table}`; expected 0..=100",
                entry.estimated_change_pct
            ))
        );
        for snap in &entry.snapshot_history {
            ensure!(
                snap.snapshot_id > 0,
                FlockError::new(format!(
                    "invalid negative or zero snapshot_history entry ({}) for table `{table}`",
                    snap.snapshot_id
                ))
            );
        }
    }
    Ok(())
}

/// Loads a JSON map of `table_name -> TableCatalogState` from disk.
/// Returns an empty map if the file does not exist yet.
/// Rejects unknown JSON fields, negative snapshot IDs, and out-of-range percentages.
pub fn load_catalog_state_file(path: &Path) -> Result<BTreeMap<String, TableCatalogState>> {
    if !path.exists() {
        return Ok(BTreeMap::new());
    }
    let raw = std::fs::read(path)
        .or_raise(|| FlockError::new(format!("reading catalog state {}", path.display())))?;
    let state: BTreeMap<String, TableCatalogState> = serde_json::from_slice(&raw)
        .or_raise(|| FlockError::new(format!("parsing catalog state JSON {}", path.display())))?;
    validate_catalog_state(&state)?;
    Ok(state)
}

fn sync_directory(dir: &Path) {
    if let Ok(handle) = std::fs::File::open(dir) {
        let _ = handle.sync_all();
    }
}

/// Atomically and durably writes a JSON map of `table_name -> TableCatalogState`
/// via `O_CREAT | O_EXCL` uniquely named temp file + `sync_all()` + atomic rename
/// + parent-directory fsync so concurrent or interrupted runs never tear state.
pub fn save_catalog_state_file_atomic(
    path: &Path,
    state: &BTreeMap<String, TableCatalogState>,
) -> Result<()> {
    validate_catalog_state(state)?;
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).or_raise(|| {
            FlockError::new(format!("creating parent directory {}", parent.display()))
        })?;
    }
    let bytes = serde_json::to_vec_pretty(state)
        .or_raise(|| FlockError::new("serializing catalog state JSON"))?;
    let seq = TMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!("json.tmp.{}.{seq}", std::process::id()));
    write_and_sync_new_file(&tmp, &bytes)?;
    std::fs::rename(&tmp, path).or_raise(|| {
        let _ = std::fs::remove_file(&tmp);
        FlockError::new(format!(
            "atomically replacing catalog state {}",
            path.display()
        ))
    })?;
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        sync_directory(parent);
    }
    Ok(())
}

fn classify_snapshot_summary(
    summary: Option<&serde_json::Map<String, Value>>,
) -> (UpstreamTransition, u8, bool, u64) {
    let Some(summary) = summary else {
        return (UpstreamTransition::IncrementalDelta, 0, false, 0);
    };
    let op = summary
        .get("operation")
        .and_then(Value::as_str)
        .unwrap_or("append");
    let gf_mode = summary
        .get("gooseflow.refresh_mode")
        .and_then(Value::as_str);

    let transition = match op {
        "overwrite" => UpstreamTransition::FullReplacement,
        "replace" => {
            if gf_mode.is_some_and(|m| m.eq_ignore_ascii_case("FULL")) {
                UpstreamTransition::FullReplacement
            } else {
                UpstreamTransition::CompactionOnly
            }
        }
        _ => UpstreamTransition::IncrementalDelta,
    };

    let mut change_pct = 0u8;
    let total_records = parse_summary_u64(summary, "total-records");
    let added_records = parse_summary_u64(summary, "added-records").unwrap_or(0);
    let deleted_records = parse_summary_u64(summary, "deleted-records").unwrap_or(0);
    let added_delete_files = parse_summary_u64(summary, "added-delete-files").unwrap_or(0);
    let added_pos_deletes = parse_summary_u64(summary, "added-position-deletes").unwrap_or(0);
    let added_eq_deletes = parse_summary_u64(summary, "added-equality-deletes").unwrap_or(0);
    let is_pure_append = op == "append"
        && deleted_records == 0
        && added_delete_files == 0
        && added_pos_deletes == 0
        && added_eq_deletes == 0;
    if let Some(total) = total_records
        && total > 0
    {
        let pct = added_records
            .saturating_add(deleted_records)
            .saturating_mul(100)
            / total;
        change_pct = pct.min(100) as u8;
    }

    (
        transition,
        change_pct,
        is_pure_append,
        total_records.unwrap_or(0),
    )
}

/// Extracts [`TableCatalogState`] from an Iceberg table metadata JSON document.
///
/// Reconstructs the full active snapshot ancestry chain from `current-snapshot-id`
/// walking `parent-snapshot-id` links (oldest to newest) so compaction detection
/// inspects EVERY snapshot in `(committed_watermark, current_head]` instead of
/// only the latest snapshot.
pub fn catalog_state_from_iceberg_metadata(metadata: &Value) -> TableCatalogState {
    let current_snapshot_id = metadata
        .get("current-snapshot-id")
        .and_then(Value::as_i64)
        .filter(|&id| id > 0);
    let Some(cur_id) = current_snapshot_id else {
        return TableCatalogState::default();
    };

    let mut by_id: BTreeMap<i64, &Value> = BTreeMap::new();
    if let Some(snaps) = metadata.get("snapshots").and_then(Value::as_array) {
        for s in snaps {
            if let Some(id) = s.get("snapshot-id").and_then(Value::as_i64)
                && id > 0
            {
                by_id.insert(id, s);
            }
        }
    }

    // Walk active parent lineage chain backwards from cur_id (cycle-safe).
    let mut chain_rev: Vec<SnapshotSummaryEntry> = Vec::new();
    let mut visited = BTreeSet::new();
    let mut cursor = Some(cur_id);
    while let Some(id) = cursor {
        if !visited.insert(id) {
            break;
        }
        let Some(&snap) = by_id.get(&id) else {
            break;
        };
        let parent_id = snap
            .get("parent-snapshot-id")
            .and_then(Value::as_i64)
            .filter(|&pid| pid > 0);
        let (transition, estimated_change_pct, is_pure_append, total_records) =
            classify_snapshot_summary(snap.get("summary").and_then(Value::as_object));
        chain_rev.push(SnapshotSummaryEntry {
            snapshot_id: id,
            parent_snapshot_id: parent_id,
            transition,
            estimated_change_pct,
            is_pure_append,
            total_records,
        });
        cursor = parent_id;
    }
    chain_rev.reverse();

    let snapshot = by_id.get(&cur_id).copied();
    let has_float_columns = iceberg_schema_has_float_columns(metadata);
    let schema_columns = iceberg_schema_column_names_from_metadata(metadata);
    let mut state = TableCatalogState {
        current_snapshot_id: Some(cur_id),
        last_refresh_ms: snapshot
            .and_then(|s| s.get("timestamp-ms"))
            .and_then(Value::as_i64),
        snapshot_history: chain_rev,
        has_float_columns,
        schema_columns,
        ..Default::default()
    };

    if let Some(summary) = snapshot
        .and_then(|s| s.get("summary"))
        .and_then(Value::as_object)
    {
        let (transition, change_pct, _, _) = classify_snapshot_summary(Some(summary));
        state.last_transition = transition;
        state.estimated_change_pct = change_pct;

        if let Some(wm_str) = summary
            .get("gooseflow.upstream_watermarks")
            .and_then(Value::as_str)
        {
            state.upstream_watermarks = parse_kv_watermarks(wm_str);
        }
        if let Some(rc_str) = summary.get("gooseflow.root_cut").and_then(Value::as_str) {
            state.root_cut = parse_kv_watermarks(rc_str);
        }
        if let Some(qh_str) = summary
            .get("gooseflow.query_hash")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            state.query_hash = Some(qh_str.to_owned());
        }
    }

    // Read table-level GooseFlow lineage properties committed via immutable-snapshot
    // catalogs (such as serverless `iceberg-s3`). Anchor strictly to
    // `gooseflow.lineage_snapshot_id` so an external logical mutation invalidates stale
    // properties while pure-compaction snapshots cleanly inherit ancestor lineage.
    let prop_lineage = metadata
        .get("properties")
        .and_then(Value::as_object)
        .and_then(|props| {
            let snap_id = props
                .get(LINEAGE_SNAPSHOT_ID_PROP)
                .and_then(Value::as_str)
                .and_then(|s| s.trim().parse::<i64>().ok())
                .filter(|&id| id > 0)?;
            let wm = props
                .get("gooseflow.upstream_watermarks")
                .and_then(Value::as_str)
                .map(parse_kv_watermarks)
                .unwrap_or_default();
            let rc = props
                .get("gooseflow.root_cut")
                .and_then(Value::as_str)
                .map(parse_kv_watermarks)
                .unwrap_or_default();
            let qh = props
                .get("gooseflow.query_hash")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let mode = props
                .get("gooseflow.refresh_mode")
                .and_then(Value::as_str)
                .map(str::to_owned);
            Some((snap_id, wm, rc, qh, mode))
        });

    if let Some((prop_snap_id, prop_wm, prop_rc, prop_qh, prop_mode)) = &prop_lineage
        && *prop_snap_id == cur_id
    {
        if !prop_wm.is_empty() {
            state.upstream_watermarks = prop_wm.clone();
        }
        if !prop_rc.is_empty() {
            state.root_cut = prop_rc.clone();
        }
        if prop_qh.is_some() {
            state.query_hash = prop_qh.clone();
        }
        if state.last_transition == UpstreamTransition::CompactionOnly
            && prop_mode
                .as_deref()
                .is_some_and(|m| m.eq_ignore_ascii_case("FULL"))
        {
            state.last_transition = UpstreamTransition::FullReplacement;
        }
    }

    // If an external physical compaction (e.g. `OPTIMIZE TABLE dt`) wrote a
    // pure `replace` snapshot on top of a GooseFlow-managed snapshot without
    // copying `gooseflow.*` summary keys or updating `gooseflow.lineage_snapshot_id`,
    // recover lineage from the nearest ancestor separated ONLY by consecutive
    // pure-compaction snapshots. Never cross a non-compaction snapshot lacking
    // GooseFlow lineage (e.g. an external `INSERT OVERWRITE dt`), so external
    // logical mutations force a FULL rebuild instead of merging stale deltas.
    if (state.query_hash.is_none() || state.upstream_watermarks.is_empty())
        && state.last_transition == UpstreamTransition::CompactionOnly
    {
        for entry in state.snapshot_history.iter().rev().skip(1) {
            if let Some((prop_snap_id, prop_wm, prop_rc, prop_qh, _)) = &prop_lineage
                && *prop_snap_id == entry.snapshot_id
                && (prop_qh.is_some() || !prop_wm.is_empty())
            {
                if state.upstream_watermarks.is_empty() {
                    state.upstream_watermarks = prop_wm.clone();
                }
                if state.root_cut.is_empty() {
                    state.root_cut = prop_rc.clone();
                }
                if state.query_hash.is_none() {
                    state.query_hash = prop_qh.clone();
                }
                break;
            }
            let Some(ancestor_summary) = by_id
                .get(&entry.snapshot_id)
                .and_then(|s| s.get("summary"))
                .and_then(Value::as_object)
            else {
                break;
            };
            let ancestor_wm = ancestor_summary
                .get("gooseflow.upstream_watermarks")
                .and_then(Value::as_str)
                .map(parse_kv_watermarks)
                .unwrap_or_default();
            let ancestor_rc = ancestor_summary
                .get("gooseflow.root_cut")
                .and_then(Value::as_str)
                .map(parse_kv_watermarks)
                .unwrap_or_default();
            let ancestor_qh = ancestor_summary
                .get("gooseflow.query_hash")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            if ancestor_qh.is_some() || !ancestor_wm.is_empty() {
                if state.upstream_watermarks.is_empty() {
                    state.upstream_watermarks = ancestor_wm;
                }
                if state.root_cut.is_empty() {
                    state.root_cut = ancestor_rc;
                }
                if state.query_hash.is_none() {
                    state.query_hash = ancestor_qh;
                }
                break;
            }
            if entry.transition != UpstreamTransition::CompactionOnly {
                break;
            }
        }
    }

    state
}

fn iceberg_schema_has_float_columns(meta: &Value) -> bool {
    let cur_schema_id = meta.get("current-schema-id").and_then(Value::as_i64);
    let schema = meta
        .get("schemas")
        .and_then(Value::as_array)
        .and_then(|schemas| {
            if let Some(id) = cur_schema_id {
                schemas
                    .iter()
                    .find(|s| s.get("schema-id").and_then(Value::as_i64) == Some(id))
            } else {
                schemas.last()
            }
        });
    schema
        .and_then(|s| s.get("fields"))
        .and_then(Value::as_array)
        .is_some_and(|fields| {
            fields
                .iter()
                .any(|f| f.get("type").is_some_and(iceberg_type_contains_float))
        })
}

fn iceberg_type_contains_float(ty: &Value) -> bool {
    match ty {
        Value::String(s) => s.eq_ignore_ascii_case("float") || s.eq_ignore_ascii_case("double"),
        Value::Object(obj) => {
            obj.get("element").is_some_and(iceberg_type_contains_float)
                || obj.get("key").is_some_and(iceberg_type_contains_float)
                || obj.get("value").is_some_and(iceberg_type_contains_float)
                || obj
                    .get("fields")
                    .and_then(Value::as_array)
                    .is_some_and(|fields| {
                        fields
                            .iter()
                            .any(|f| f.get("type").is_some_and(iceberg_type_contains_float))
                    })
        }
        _ => false,
    }
}

fn parse_summary_u64(summary: &serde_json::Map<String, Value>, key: &str) -> Option<u64> {
    summary.get(key).and_then(|v| {
        v.as_u64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
    })
}

pub fn parse_kv_watermarks(raw: &str) -> BTreeMap<String, i64> {
    let mut out = BTreeMap::new();
    for pair in raw.split(',') {
        let pair = pair.trim();
        if let Some((k, v)) = pair.split_once('=')
            && let Ok(id) = v.trim().parse::<i64>()
            && id > 0
        {
            out.insert(k.trim().to_owned(), id);
        }
    }
    out
}

/// Minimal read-only projection of a warehouse JSON config (`sources`, `tables`,
/// `catalog`).
#[derive(serde::Deserialize)]
struct WarehouseManifest {
    #[serde(default)]
    sources: BTreeMap<String, String>,
    #[serde(default)]
    tables: Vec<WarehouseTableRef>,
    #[serde(default)]
    catalog: WarehouseCatalogKind,
}

#[derive(serde::Deserialize)]
struct WarehouseTableRef {
    name: String,
    path: String,
}

#[derive(Default, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum WarehouseCatalogKind {
    #[default]
    Local,
    #[serde(rename = "iceberg_s3", alias = "iceberg-s3")]
    IcebergS3(S3CasCatalogConfig),
    RestS3,
}

/// Unified Iceberg warehouse backend supporting both local filesystem tables
/// and serverless S3-CAS (`iceberg-s3`) catalogs.
#[derive(Clone, Debug)]
pub enum WarehouseStore {
    Local(WarehouseLayout),
    S3Cas(Arc<S3CasWarehouse>),
}

impl WarehouseStore {
    /// Explicitly configured table names from `warehouse.json` (`sources` and `tables`).
    pub fn configured_table_names(&self) -> Vec<String> {
        match self {
            Self::Local(layout) => layout.configured_paths.keys().cloned().collect(),
            Self::S3Cas(s3) => s3.configured_table_names(),
        }
    }

    /// Returns whether `table` was explicitly declared in `warehouse.json`.
    pub fn is_explicitly_configured(&self, table: &str) -> bool {
        match self {
            Self::Local(layout) => layout.configured_paths.contains_key(table),
            Self::S3Cas(s3) => s3.is_explicitly_configured(table),
        }
    }

    /// Returns the local filesystem directory for `table` when backed by a local warehouse.
    pub fn local_table_dir(&self, table: &str) -> Option<PathBuf> {
        match self {
            Self::Local(layout) => layout.table_dir(table),
            Self::S3Cas(_) => None,
        }
    }

    /// Reads the current committed Iceberg table metadata JSON for `table`, or `None` if absent.
    pub fn load_table_metadata(&self, table: &str) -> Result<Option<Value>> {
        match self {
            Self::Local(layout) => match layout.table_dir(table) {
                Some(dir) => load_local_iceberg_metadata(&dir),
                None => Ok(None),
            },
            Self::S3Cas(s3) => s3.load_table_metadata(table),
        }
    }

    /// Extracts active column names from `table`'s current Iceberg schema.
    pub fn schema_column_names(&self, table: &str) -> Result<Vec<String>> {
        match self {
            Self::Local(layout) => match layout.table_dir(table) {
                Some(dir) if dir.exists() => iceberg_schema_column_names(&dir),
                _ => Ok(Vec::new()),
            },
            Self::S3Cas(s3) => s3.schema_column_names(table),
        }
    }

    /// Atomically commits GooseFlow lineage metadata for `expected_snapshot_id`.
    pub fn commit_lineage_summary(
        &self,
        table: &str,
        expected_snapshot_id: i64,
        lineage: &IcebergLineageSummary,
    ) -> Result<()> {
        match self {
            Self::Local(layout) => {
                let dir = layout.table_dir(table).ok_or_raise(|| {
                    FlockError::new(format!(
                        "cannot commit GooseFlow Iceberg lineage: no local table directory for `{table}`"
                    ))
                })?;
                commit_iceberg_lineage_summary(&dir, expected_snapshot_id, lineage)
            }
            Self::S3Cas(s3) => s3.commit_lineage_summary(table, expected_snapshot_id, lineage),
        }
    }

    /// Atomically advances upstream watermarks on a pure compaction-only NOOP wave.
    pub fn advance_watermark_metadata(
        &self,
        table: &str,
        expected_snapshot_id: i64,
        upstream_watermarks: &BTreeMap<String, i64>,
        root_cut: &BTreeMap<String, i64>,
        query_hash: &str,
    ) -> Result<()> {
        match self {
            Self::Local(layout) => {
                if let Some(dir) = layout.table_dir(table) {
                    advance_iceberg_watermark_metadata(
                        &dir,
                        expected_snapshot_id,
                        upstream_watermarks,
                        root_cut,
                        query_hash,
                    )?;
                }
                Ok(())
            }
            Self::S3Cas(s3) => s3.advance_watermark_metadata(
                table,
                expected_snapshot_id,
                upstream_watermarks,
                root_cut,
                query_hash,
            ),
        }
    }
}

/// Resolved local Iceberg warehouse table directory layout parsed from `warehouse.json`.
#[derive(Clone, Debug, Default)]
pub struct WarehouseLayout {
    /// Explicitly configured `sources` and `tables` paths (resolved relative to config dir).
    pub configured_paths: BTreeMap<String, PathBuf>,
    /// Inferred common warehouse directory root (e.g. parent of configured table directories),
    /// used to locate newly added Flow Tables not explicitly listed in `tables`.
    pub warehouse_root: Option<PathBuf>,
}

impl WarehouseLayout {
    pub fn table_dir(&self, table: &str) -> Option<PathBuf> {
        if let Some(p) = self.configured_paths.get(table) {
            return Some(p.clone());
        }
        if let Some((_, p)) = self
            .configured_paths
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(table))
        {
            return Some(p.clone());
        }
        self.warehouse_root.as_ref().map(|root| root.join(table))
    }
}

/// Opens a warehouse JSON manifest as either a local directory layout or a
/// serverless S3-CAS (`iceberg-s3`) catalog store.
pub fn load_warehouse_store(cfg_path: &Path) -> Result<WarehouseStore> {
    let raw = std::fs::read(cfg_path)
        .or_raise(|| FlockError::new(format!("reading warehouse config {}", cfg_path.display())))?;
    let manifest: WarehouseManifest = serde_json::from_slice(&raw)
        .or_raise(|| FlockError::new("invalid warehouse configuration"))?;
    match manifest.catalog {
        WarehouseCatalogKind::RestS3 => {
            bail!(FlockError::new(format!(
                "warehouse {} uses `rest_s3` catalog; pass live catalog snapshots via `--catalog-state` or configure a `Goosefile` for Flock-side catalog resolution",
                cfg_path.display()
            )));
        }
        WarehouseCatalogKind::IcebergS3(cfg) => {
            let mut configured = manifest.sources;
            for tbl in manifest.tables {
                configured.insert(tbl.name, tbl.path);
            }
            let s3 = S3CasWarehouse::open(&cfg, &configured)?;
            Ok(WarehouseStore::S3Cas(Arc::new(s3)))
        }
        WarehouseCatalogKind::Local => {
            let cfg_dir = cfg_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));

            let mut configured_paths = BTreeMap::new();
            let resolve = |rel: &str| -> PathBuf {
                let p = Path::new(rel);
                if p.is_absolute() {
                    p.to_path_buf()
                } else {
                    cfg_dir.join(p)
                }
            };
            for (name, rel) in &manifest.sources {
                configured_paths.insert(name.clone(), resolve(rel));
            }
            for tbl in &manifest.tables {
                configured_paths.insert(tbl.name.clone(), resolve(&tbl.path));
            }

            let warehouse_root = configured_paths
                .values()
                .next()
                .and_then(|p| p.parent())
                .map(Path::to_path_buf);

            Ok(WarehouseStore::Local(WarehouseLayout {
                configured_paths,
                warehouse_root,
            }))
        }
    }
}

/// Parses a local warehouse JSON manifest into resolved filesystem paths.
pub fn load_warehouse_layout(cfg_path: &Path) -> Result<WarehouseLayout> {
    match load_warehouse_store(cfg_path)? {
        WarehouseStore::Local(layout) => Ok(layout),
        WarehouseStore::S3Cas(_) => bail!(FlockError::new(format!(
            "warehouse {} uses `iceberg-s3` catalog; use `load_warehouse_store` instead of local-only `load_warehouse_layout`",
            cfg_path.display()
        ))),
    }
}

/// Reads the committed Iceberg metadata version number and JSON document from a
/// local table directory without mutating the filesystem.
pub fn load_local_iceberg_metadata_versioned(table_dir: &Path) -> Result<Option<(u64, Value)>> {
    let meta_dir = table_dir.join("metadata");
    let hint_path = meta_dir.join("version-hint.text");
    let version = match std::fs::read_to_string(&hint_path) {
        Ok(raw) => {
            let trimmed = raw.trim();
            let v: u64 = trimmed.parse::<u64>().or_raise(|| {
                FlockError::new(format!(
                    "invalid Iceberg version-hint.text {} (`{trimmed}`)",
                    hint_path.display()
                ))
            })?;
            ensure!(
                v > 0,
                FlockError::new(format!(
                    "invalid Iceberg version-hint.text {} (version must be > 0)",
                    hint_path.display()
                ))
            );
            Some(v)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let entries = match std::fs::read_dir(&meta_dir) {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => {
                    return Err(e).or_raise(|| {
                        FlockError::new(format!(
                            "reading Iceberg metadata dir {}",
                            meta_dir.display()
                        ))
                    });
                }
            };

            let mut latest: Option<u64> = None;
            for item in entries {
                let item = item.or_raise(|| {
                    FlockError::new(format!(
                        "reading entry in Iceberg metadata dir {}",
                        meta_dir.display()
                    ))
                })?;
                let name = item.file_name();
                let Some(digits) = name
                    .to_str()
                    .and_then(|n| n.strip_prefix('v'))
                    .and_then(|n| n.strip_suffix(".metadata.json"))
                    .filter(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
                else {
                    continue;
                };
                if let Ok(version) = digits.parse::<u64>()
                    && version > 0
                    && digits == version.to_string()
                {
                    latest = latest.max(Some(version));
                }
            }
            latest
        }
        Err(e) => {
            return Err(e).or_raise(|| {
                FlockError::new(format!(
                    "reading Iceberg version hint {}",
                    hint_path.display()
                ))
            });
        }
    };

    let Some(version) = version else {
        return Ok(None);
    };
    let meta_path = meta_dir.join(format!("v{version}.metadata.json"));
    let raw = std::fs::read(&meta_path).or_raise(|| {
        FlockError::new(format!("reading Iceberg metadata {}", meta_path.display()))
    })?;
    let value: Value = serde_json::from_slice(&raw).or_raise(|| {
        FlockError::new(format!(
            "parsing Iceberg metadata JSON {}",
            meta_path.display()
        ))
    })?;
    Ok(Some((version, value)))
}

/// Reads the committed Iceberg metadata JSON file from a local table directory
/// without mutating the filesystem.
pub fn load_local_iceberg_metadata(table_dir: &Path) -> Result<Option<Value>> {
    Ok(load_local_iceberg_metadata_versioned(table_dir)?.map(|(_, v)| v))
}

/// Extracts active column names from an Iceberg table metadata JSON document.
pub fn iceberg_schema_column_names_from_metadata(meta: &Value) -> Vec<String> {
    let cur_schema_id = meta.get("current-schema-id").and_then(Value::as_i64);
    let schema = meta
        .get("schemas")
        .and_then(Value::as_array)
        .and_then(|schemas| {
            if let Some(id) = cur_schema_id {
                schemas
                    .iter()
                    .find(|s| s.get("schema-id").and_then(Value::as_i64) == Some(id))
            } else {
                schemas.last()
            }
        });
    schema
        .and_then(|s| s.get("fields"))
        .and_then(Value::as_array)
        .map(|fields| {
            fields
                .iter()
                .filter_map(|f| f.get("name").and_then(Value::as_str).map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// Extracts the active column names from a local Iceberg table's current schema.
pub fn iceberg_schema_column_names(table_dir: &Path) -> Result<Vec<String>> {
    let Some(meta) = load_local_iceberg_metadata(table_dir)? else {
        return Ok(Vec::new());
    };
    Ok(iceberg_schema_column_names_from_metadata(&meta))
}

/// Atomically records GooseFlow lineage summary properties (`gooseflow.upstream_watermarks`,
/// `gooseflow.root_cut`, `gooseflow.query_hash`, `gooseflow.refresh_mode`, etc.) into a
/// local Apache Iceberg table's committed snapshot metadata (`v<N+1>.metadata.json` +
/// `version-hint.text`) using an exclusive per-table lock, fsynced temp files,
/// non-overwriting atomic `hard_link` CAS, and version-hint verification.
pub fn commit_iceberg_lineage_summary(
    table_dir: &Path,
    expected_snapshot_id: i64,
    lineage: &IcebergLineageSummary,
) -> Result<()> {
    let _lock = acquire_table_metadata_lock(table_dir)?;
    let Some((cur_ver, mut meta)) = load_local_iceberg_metadata_versioned(table_dir)? else {
        bail!(FlockError::new(format!(
            "cannot record Iceberg lineage summary: no Iceberg metadata at {}",
            table_dir.display()
        )));
    };
    let actual_snap_id = meta
        .get("current-snapshot-id")
        .and_then(Value::as_i64)
        .filter(|&id| id > 0)
        .ok_or_raise(|| {
            FlockError::new(format!(
                "Iceberg table at {} has no committed current-snapshot-id",
                table_dir.display()
            ))
        })?;
    ensure!(
        actual_snap_id == expected_snapshot_id,
        FlockError::new(format!(
            "Iceberg snapshot mismatch at {}: expected {expected_snapshot_id}, found {actual_snap_id}",
            table_dir.display()
        ))
    );

    let now_ms = crate::current_utc_ms();
    let prev_ts = meta
        .get("last-updated-ms")
        .and_then(Value::as_i64)
        .unwrap_or(now_ms);
    let location = meta
        .get("location")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let prev_meta_uri = if location.is_empty() {
        format!("metadata/v{cur_ver}.metadata.json")
    } else {
        format!(
            "{}/metadata/v{cur_ver}.metadata.json",
            location.trim_end_matches('/')
        )
    };

    let snapshots = meta
        .get_mut("snapshots")
        .and_then(Value::as_array_mut)
        .ok_or_raise(|| FlockError::new("Iceberg metadata missing `snapshots` array"))?;
    let target_snap = snapshots
        .iter_mut()
        .find(|s| s.get("snapshot-id").and_then(Value::as_i64) == Some(expected_snapshot_id))
        .ok_or_raise(|| {
            FlockError::new(format!(
                "Iceberg metadata missing snapshot {expected_snapshot_id}"
            ))
        })?;
    let summary_obj = target_snap
        .as_object_mut()
        .ok_or_raise(|| FlockError::new("Iceberg snapshot entry is not a JSON object"))?
        .entry("summary")
        .or_insert_with(|| Value::Object(serde_json::Map::new()))
        .as_object_mut()
        .ok_or_raise(|| FlockError::new("Iceberg snapshot summary is not a JSON object"))?;
    for (k, v) in &lineage.properties {
        summary_obj.insert(k.clone(), Value::String(v.clone()));
    }

    if let Some(root_obj) = meta.as_object_mut() {
        root_obj.insert("last-updated-ms".to_owned(), Value::from(now_ms));
        let meta_log = root_obj
            .entry("metadata-log")
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Some(arr) = meta_log.as_array_mut() {
            arr.push(serde_json::json!({
                "timestamp-ms": prev_ts,
                "metadata-file": prev_meta_uri,
            }));
        }
    }

    publish_next_local_metadata_version(table_dir, cur_ver, cur_ver + 1, &meta)
}

/// Atomically updates a local Iceberg table's current snapshot watermarks
/// (`gooseflow.upstream_watermarks` and `gooseflow.root_cut`) on a pure
/// compaction-only NOOP watermark advance without rewriting Parquet files.
/// Fails closed if the on-disk head snapshot no longer matches
/// `expected_snapshot_id`.
pub fn advance_iceberg_watermark_metadata(
    table_dir: &Path,
    expected_snapshot_id: i64,
    upstream_watermarks: &BTreeMap<String, i64>,
    root_cut: &BTreeMap<String, i64>,
    query_hash: &str,
) -> Result<()> {
    let _lock = acquire_table_metadata_lock(table_dir)?;
    let Some((cur_ver, mut meta)) = load_local_iceberg_metadata_versioned(table_dir)? else {
        bail!(FlockError::new(format!(
            "cannot advance Iceberg watermarks: no Iceberg metadata at {}",
            table_dir.display()
        )));
    };
    let cur_snap_id = meta
        .get("current-snapshot-id")
        .and_then(Value::as_i64)
        .filter(|&id| id > 0)
        .ok_or_raise(|| {
            FlockError::new(format!(
                "cannot advance Iceberg watermarks: {} has no committed current-snapshot-id",
                table_dir.display()
            ))
        })?;
    ensure!(
        cur_snap_id == expected_snapshot_id,
        FlockError::new(format!(
            "Iceberg snapshot mismatch during watermark advance at {}: expected {expected_snapshot_id}, found {cur_snap_id}",
            table_dir.display()
        ))
    );
    let now_ms = crate::current_utc_ms();
    let prev_ts = meta
        .get("last-updated-ms")
        .and_then(Value::as_i64)
        .unwrap_or(now_ms);
    let location = meta
        .get("location")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let prev_meta_uri = if location.is_empty() {
        format!("metadata/v{cur_ver}.metadata.json")
    } else {
        format!(
            "{}/metadata/v{cur_ver}.metadata.json",
            location.trim_end_matches('/')
        )
    };

    let snapshots = meta
        .get_mut("snapshots")
        .and_then(Value::as_array_mut)
        .ok_or_raise(|| FlockError::new("Iceberg metadata missing `snapshots` array"))?;
    let target_snap = snapshots
        .iter_mut()
        .find(|s| s.get("snapshot-id").and_then(Value::as_i64) == Some(cur_snap_id))
        .ok_or_raise(|| {
            FlockError::new(format!(
                "Iceberg metadata missing current snapshot {cur_snap_id}"
            ))
        })?;
    let summary_obj = target_snap
        .as_object_mut()
        .ok_or_raise(|| FlockError::new("Iceberg snapshot entry is not a JSON object"))?
        .entry("summary")
        .or_insert_with(|| Value::Object(serde_json::Map::new()))
        .as_object_mut()
        .ok_or_raise(|| FlockError::new("Iceberg snapshot summary is not a JSON object"))?;
    summary_obj.insert(
        "gooseflow.upstream_watermarks".to_owned(),
        Value::String(format_root_cut(upstream_watermarks)),
    );
    summary_obj.insert(
        "gooseflow.root_cut".to_owned(),
        Value::String(format_root_cut(root_cut)),
    );
    if !query_hash.is_empty() {
        summary_obj.insert(
            "gooseflow.query_hash".to_owned(),
            Value::String(query_hash.to_owned()),
        );
    }

    if let Some(root_obj) = meta.as_object_mut() {
        root_obj.insert("last-updated-ms".to_owned(), Value::from(now_ms));
        let meta_log = root_obj
            .entry("metadata-log")
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Some(arr) = meta_log.as_array_mut() {
            arr.push(serde_json::json!({
                "timestamp-ms": prev_ts,
                "metadata-file": prev_meta_uri,
            }));
        }
    }

    publish_next_local_metadata_version(table_dir, cur_ver, cur_ver + 1, &meta)
}

fn acquire_table_metadata_lock(table_dir: &Path) -> Result<std::fs::File> {
    let meta_dir = table_dir.join("metadata");
    ensure!(
        meta_dir.is_dir(),
        FlockError::new(format!(
            "Iceberg metadata directory does not exist: {}",
            meta_dir.display()
        ))
    );
    let lock_path = meta_dir.join(".gooseflow.lock");
    let lock_file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .or_raise(|| {
            FlockError::new(format!(
                "opening Iceberg metadata lock {}",
                lock_path.display()
            ))
        })?;
    lock_file.lock().or_raise(|| {
        FlockError::new(format!(
            "locking Iceberg metadata lock {}",
            lock_path.display()
        ))
    })?;
    Ok(lock_file)
}

fn write_and_sync_new_file(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .or_raise(|| FlockError::new(format!("creating temp file {}", path.display())))?;
    file.write_all(bytes)
        .or_raise(|| FlockError::new(format!("writing temp file {}", path.display())))?;
    file.sync_all()
        .or_raise(|| FlockError::new(format!("syncing temp file {}", path.display())))?;
    Ok(())
}

fn publish_next_local_metadata_version(
    table_dir: &Path,
    expected_cur_ver: u64,
    next_ver: u64,
    meta: &Value,
) -> Result<()> {
    let meta_dir = table_dir.join("metadata");
    let next_meta_path = meta_dir.join(format!("v{next_ver}.metadata.json"));
    let hint_path = meta_dir.join("version-hint.text");

    let bytes = serde_json::to_vec_pretty(meta)
        .or_raise(|| FlockError::new("serializing updated Iceberg metadata JSON"))?;
    let pid = std::process::id();
    let seq = TMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let meta_tmp = meta_dir.join(format!(".v{next_ver}.metadata.json.tmp.{pid}.{seq}"));
    write_and_sync_new_file(&meta_tmp, &bytes)?;

    // Non-overwriting atomic CAS via hard_link (`link(2)` fails with AlreadyExists
    // if another writer concurrently created `v<N+1>.metadata.json`).
    let link_res = std::fs::hard_link(&meta_tmp, &next_meta_path);
    let _ = std::fs::remove_file(&meta_tmp);
    link_res.or_raise(|| {
        FlockError::new(format!(
            "Iceberg metadata version conflict publishing {}",
            next_meta_path.display()
        ))
    })?;
    sync_directory(&meta_dir);

    // Re-verify version-hint.text did not advance concurrently before moving the pointer.
    if let Ok(raw_hint) = std::fs::read_to_string(&hint_path) {
        let cur_hint = raw_hint.trim().parse::<u64>().ok();
        if cur_hint != Some(expected_cur_ver) {
            let _ = std::fs::remove_file(&next_meta_path);
            bail!(FlockError::new(format!(
                "Iceberg version-hint.text changed concurrently at {}: expected v{expected_cur_ver}, found `{}`",
                hint_path.display(),
                raw_hint.trim()
            )));
        }
    }

    let hint_tmp = meta_dir.join(format!(".version-hint.tmp.{pid}.{seq}"));
    write_and_sync_new_file(&hint_tmp, format!("{next_ver}\n").as_bytes())?;
    std::fs::rename(&hint_tmp, &hint_path).or_raise(|| {
        let _ = std::fs::remove_file(&hint_tmp);
        FlockError::new(format!(
            "updating Iceberg version-hint.text {}",
            hint_path.display()
        ))
    })?;
    sync_directory(&meta_dir);
    Ok(())
}

/// Inspects live Iceberg snapshot metadata directly from a warehouse config
/// JSON (`local` directory layout or serverless `iceberg-s3` catalog) with zero
/// side effects.
pub fn load_warehouse_catalog_state(
    cfg_path: &Path,
    candidate_tables: &BTreeSet<String>,
) -> Result<BTreeMap<String, TableCatalogState>> {
    let store = load_warehouse_store(cfg_path)?;
    let mut out = BTreeMap::new();
    for table_name in candidate_tables {
        if let Some(meta) = store.load_table_metadata(table_name)? {
            out.insert(
                table_name.clone(),
                catalog_state_from_iceberg_metadata(&meta),
            );
        }
    }
    Ok(out)
}
