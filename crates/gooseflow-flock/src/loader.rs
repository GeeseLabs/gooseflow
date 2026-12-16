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

//! File/directory loaders for `models/*.sql`, `Goosefile` workspace DSL,
//! catalog-state persistence, and Iceberg metadata snapshot introspection.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;

use serde_json::Value;

use crate::cascade::TableCatalogState;
use crate::cascade::UpstreamTransition;
use crate::error::FlockError;
use crate::error::Result;
use crate::error::ResultExt;
use crate::error::bail;
use crate::error::ensure;
use crate::sql_model::DynamicTableModel;
use crate::sql_model::parse_models_sql;

/// Loads `CREATE DYNAMIC TABLE` models from either a single `.sql` file or a
/// directory containing `*.sql` files (sorted deterministically by filename).
/// Rejects empty model sets and duplicate dynamic table definitions across files.
pub fn load_models_from_path(path: &Path) -> Result<Vec<DynamicTableModel>> {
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
    let mut seen = BTreeSet::new();
    for file in files {
        let sql = std::fs::read_to_string(&file)
            .or_raise(|| FlockError::new(format!("reading SQL model file {}", file.display())))?;
        let parsed = parse_models_sql(&sql)
            .or_raise(|| FlockError::new(format!("parsing SQL model file {}", file.display())))?;
        for model in parsed {
            ensure!(
                seen.insert(model.name.clone()),
                FlockError::new(format!(
                    "duplicate dynamic table `{}` defined in {}",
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
            "no CREATE DYNAMIC TABLE statements found in {}",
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

/// Loads a JSON map of `table_name -> TableCatalogState` from disk.
/// Returns an empty map if the file does not exist yet.
pub fn load_catalog_state_file(path: &Path) -> Result<BTreeMap<String, TableCatalogState>> {
    if !path.exists() {
        return Ok(BTreeMap::new());
    }
    let raw = std::fs::read(path)
        .or_raise(|| FlockError::new(format!("reading catalog state {}", path.display())))?;
    serde_json::from_slice(&raw)
        .or_raise(|| FlockError::new(format!("parsing catalog state JSON {}", path.display())))
}

/// Atomically writes a JSON map of `table_name -> TableCatalogState` via
/// write-to-sibling-temp + rename so interrupted runs never leave torn state.
pub fn save_catalog_state_file_atomic(
    path: &Path,
    state: &BTreeMap<String, TableCatalogState>,
) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).or_raise(|| {
            FlockError::new(format!("creating parent directory {}", parent.display()))
        })?;
    }
    let bytes = serde_json::to_vec_pretty(state)
        .or_raise(|| FlockError::new("serializing catalog state JSON"))?;
    let tmp = path.with_extension(format!("json.tmp.{}", std::process::id()));
    std::fs::write(&tmp, &bytes).or_raise(|| {
        FlockError::new(format!("writing temporary catalog state {}", tmp.display()))
    })?;
    std::fs::rename(&tmp, path).or_raise(|| {
        let _ = std::fs::remove_file(&tmp);
        FlockError::new(format!(
            "atomically replacing catalog state {}",
            path.display()
        ))
    })?;
    Ok(())
}

/// Extracts [`TableCatalogState`] from an Iceberg table metadata JSON document
/// (as returned by `gooseflow inspect` / `Table::metadata()`).
///
/// Maps:
/// - `current-snapshot-id` -> `current_snapshot_id`
/// - latest snapshot `summary.operation`:
///   - `"replace"` with `gooseflow.refresh_mode == "FULL"` ->
///     [`UpstreamTransition::FullReplacement`]
///   - `"replace"` without logical change (physical compaction) ->
///     [`UpstreamTransition::CompactionOnly`]
///   - `"overwrite"` -> [`UpstreamTransition::FullReplacement`]
///   - `"append"` / `"delete"` -> [`UpstreamTransition::IncrementalDelta`]
/// - `summary["gooseflow.upstream_watermarks"]` (`"a=1,b=2"`) -> `upstream_watermarks`
/// - `summary["gooseflow.root_cut"]` -> `last_root_cut`
pub fn catalog_state_from_iceberg_metadata(metadata: &Value) -> TableCatalogState {
    let current_snapshot_id = metadata
        .get("current-snapshot-id")
        .and_then(Value::as_i64)
        .filter(|&id| id > 0);
    let Some(cur_id) = current_snapshot_id else {
        return TableCatalogState::default();
    };

    let snapshot = metadata
        .get("snapshots")
        .and_then(Value::as_array)
        .and_then(|snaps| {
            snaps.iter().find(|s| {
                s.get("snapshot-id")
                    .and_then(Value::as_i64)
                    .is_some_and(|id| id == cur_id)
            })
        });

    let mut state = TableCatalogState {
        current_snapshot_id: Some(cur_id),
        last_refresh_ms: snapshot
            .and_then(|s| s.get("timestamp-ms"))
            .and_then(Value::as_i64),
        ..Default::default()
    };

    if let Some(summary) = snapshot
        .and_then(|s| s.get("summary"))
        .and_then(Value::as_object)
    {
        let op = summary
            .get("operation")
            .and_then(Value::as_str)
            .unwrap_or("append");
        let gf_mode = summary
            .get("gooseflow.refresh_mode")
            .and_then(Value::as_str);

        state.last_transition = match op {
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

        if let Some(wm_str) = summary
            .get("gooseflow.upstream_watermarks")
            .and_then(Value::as_str)
        {
            state.upstream_watermarks = parse_kv_watermarks(wm_str);
        }
        if let Some(rc_str) = summary.get("gooseflow.root_cut").and_then(Value::as_str) {
            state.root_cut = parse_kv_watermarks(rc_str);
        }

        // Estimate changed percentage (0..=100) from Iceberg summary totals when available.
        let total_records = parse_summary_u64(summary, "total-records");
        let added_records = parse_summary_u64(summary, "added-records").unwrap_or(0);
        let deleted_records = parse_summary_u64(summary, "deleted-records").unwrap_or(0);
        if let Some(total) = total_records
            && total > 0
        {
            let pct = added_records
                .saturating_add(deleted_records)
                .saturating_mul(100)
                / total;
            state.estimated_change_pct = pct.min(100) as u8;
        }
    }

    state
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
        {
            out.insert(k.trim().to_owned(), id);
        }
    }
    out
}

/// Minimal read-only projection of a warehouse JSON config (`sources`, `tables`,
/// `catalog`) so Flock CLI can inspect live local Iceberg metadata without
/// pulling in the legacy row-wise execution engine.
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
    RestS3,
}

/// Reads the committed Iceberg metadata JSON file from a local table directory
/// without mutating the filesystem.
///
/// Follows standard Iceberg local/Hadoop table resolution:
/// 1. If `metadata/version-hint.text` exists, reads the exact `v<N>.metadata.json` referenced by it
///    (failing closed if malformed or missing, so uncommitted higher `v<M>.metadata.json` files are
///    never read prematurely).
/// 2. Otherwise scans `metadata/` for the highest valid `v<N>.metadata.json`.
pub fn load_local_iceberg_metadata(table_dir: &Path) -> Result<Option<Value>> {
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
    Ok(Some(value))
}

/// Inspects live Iceberg snapshot metadata directly from a local warehouse
/// config JSON (`sources` and `tables` paths resolved relative to the config
/// file's directory) with zero side effects and zero dependency on the legacy
/// row-wise engine.
pub fn load_warehouse_catalog_state(
    cfg_path: &Path,
    candidate_tables: &BTreeSet<String>,
) -> Result<BTreeMap<String, TableCatalogState>> {
    let raw = std::fs::read(cfg_path)
        .or_raise(|| FlockError::new(format!("reading warehouse config {}", cfg_path.display())))?;
    let manifest: WarehouseManifest = serde_json::from_slice(&raw)
        .or_raise(|| FlockError::new("invalid warehouse configuration"))?;
    if matches!(manifest.catalog, WarehouseCatalogKind::RestS3) {
        bail!(FlockError::new(format!(
            "warehouse {} uses `rest_s3` catalog; pass live catalog snapshots via `--catalog-state` or configure a `Goosefile` for Flock-side catalog resolution",
            cfg_path.display()
        )));
    }

    let warehouse_dir = cfg_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    let mut table_paths: BTreeMap<&str, PathBuf> = BTreeMap::new();
    for (name, rel) in &manifest.sources {
        let p = Path::new(rel);
        table_paths.insert(
            name.as_str(),
            if p.is_absolute() {
                p.to_path_buf()
            } else {
                warehouse_dir.join(p)
            },
        );
    }
    for tbl in &manifest.tables {
        let p = Path::new(&tbl.path);
        table_paths.insert(
            tbl.name.as_str(),
            if p.is_absolute() {
                p.to_path_buf()
            } else {
                warehouse_dir.join(p)
            },
        );
    }

    let mut out = BTreeMap::new();
    for table_name in candidate_tables {
        if let Some(dir) = table_paths.get(table_name.as_str())
            && let Some(meta) = load_local_iceberg_metadata(dir)?
        {
            out.insert(
                table_name.clone(),
                catalog_state_from_iceberg_metadata(&meta),
            );
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn loads_models_from_directory_and_rejects_duplicates() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("01_clean.sql"),
            "CREATE DYNAMIC TABLE clean_orders TARGET_LAG = DOWNSTREAM AS SELECT id, uid FROM orders;",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("02_summary.sql"),
            "CREATE DYNAMIC TABLE summary TARGET_LAG = '1 minute' AS SELECT uid, COUNT(*) AS cnt FROM clean_orders GROUP BY uid;",
        )
        .unwrap();
        // Non-SQL files in the directory are ignored.
        std::fs::write(dir.path().join("README.md"), "# ignored").unwrap();

        let models = load_models_from_path(dir.path()).unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].name, "clean_orders");
        assert_eq!(models[1].name, "summary");

        // Duplicate model across files is rejected.
        std::fs::write(
            dir.path().join("03_dup.sql"),
            "CREATE DYNAMIC TABLE clean_orders TARGET_LAG = '5 minutes' AS SELECT id FROM orders;",
        )
        .unwrap();
        assert!(load_models_from_path(dir.path()).is_err());
    }

    #[test]
    fn extracts_catalog_state_from_iceberg_metadata_summaries() {
        let meta = json!({
            "current-snapshot-id": 42,
            "snapshots": [
                {
                    "snapshot-id": 42,
                    "summary": {
                        "operation": "replace",
                        "gooseflow.refresh_mode": "FULL",
                        "gooseflow.upstream_watermarks": "orders=10, users=20",
                        "gooseflow.root_cut": "orders=10,users=20",
                        "total-records": "1000",
                        "added-records": "100",
                        "deleted-records": "50"
                    }
                }
            ]
        });
        let st = catalog_state_from_iceberg_metadata(&meta);
        assert_eq!(st.current_snapshot_id, Some(42));
        assert_eq!(st.last_transition, UpstreamTransition::FullReplacement);
        assert_eq!(st.upstream_watermarks.get("orders"), Some(&10));
        assert_eq!(st.upstream_watermarks.get("users"), Some(&20));
        assert_eq!(st.root_cut.get("orders"), Some(&10));
        assert_eq!(st.estimated_change_pct, 15);

        // Physical compaction (`operation = replace` without `gooseflow.refresh_mode = FULL`).
        let compact_meta = json!({
            "current-snapshot-id": 43,
            "snapshots": [
                {
                    "snapshot-id": 43,
                    "summary": {
                        "operation": "replace"
                    }
                }
            ]
        });
        let compact_st = catalog_state_from_iceberg_metadata(&compact_meta);
        assert_eq!(
            compact_st.last_transition,
            UpstreamTransition::CompactionOnly
        );
    }

    #[test]
    fn catalog_state_roundtrips_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested").join("state.json");
        assert!(load_catalog_state_file(&path).unwrap().is_empty());
        let mut state = BTreeMap::new();
        state.insert(
            "orders".into(),
            TableCatalogState {
                current_snapshot_id: Some(7),
                ..Default::default()
            },
        );
        save_catalog_state_file_atomic(&path, &state).unwrap();
        let loaded = load_catalog_state_file(&path).unwrap();
        assert_eq!(loaded, state);
    }

    #[test]
    fn load_local_iceberg_metadata_prefers_version_hint_and_handles_empty_table() {
        let dir = tempfile::tempdir().unwrap();
        let meta_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&meta_dir).unwrap();

        // 1. Empty freshly created table (current-snapshot-id = -1).
        std::fs::write(
            meta_dir.join("v1.metadata.json"),
            serde_json::to_vec(&json!({
                "current-snapshot-id": -1,
                "snapshots": []
            }))
            .unwrap(),
        )
        .unwrap();
        let empty_meta = load_local_iceberg_metadata(dir.path()).unwrap().unwrap();
        let empty_st = catalog_state_from_iceberg_metadata(&empty_meta);
        assert_eq!(empty_st.current_snapshot_id, None);

        // 2. Multiple versions without version-hint.text -> picks highest v<N>.
        std::fs::write(
            meta_dir.join("v2.metadata.json"),
            serde_json::to_vec(&json!({
                "current-snapshot-id": 200,
                "snapshots": [{"snapshot-id": 200, "timestamp-ms": 20_000}]
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(
            meta_dir.join("v3.metadata.json"),
            serde_json::to_vec(&json!({
                "current-snapshot-id": 300,
                "snapshots": [{"snapshot-id": 300, "timestamp-ms": 30_000}]
            }))
            .unwrap(),
        )
        .unwrap();
        let no_hint = load_local_iceberg_metadata(dir.path()).unwrap().unwrap();
        assert_eq!(
            catalog_state_from_iceberg_metadata(&no_hint).current_snapshot_id,
            Some(300)
        );

        // 3. With version-hint.text pinned to 2 -> must NOT read uncommitted v3!
        std::fs::write(meta_dir.join("version-hint.text"), "2\n").unwrap();
        let hinted = load_local_iceberg_metadata(dir.path()).unwrap().unwrap();
        let hinted_st = catalog_state_from_iceberg_metadata(&hinted);
        assert_eq!(hinted_st.current_snapshot_id, Some(200));
        assert_eq!(hinted_st.last_refresh_ms, Some(20_000));

        // 4. Malformed version-hint.text fails closed instead of silently guessing.
        std::fs::write(meta_dir.join("version-hint.text"), "corrupt").unwrap();
        assert!(load_local_iceberg_metadata(dir.path()).is_err());
    }
}
