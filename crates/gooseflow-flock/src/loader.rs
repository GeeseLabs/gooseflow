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
//! warehouse routing, and Apache Iceberg metadata snapshot introspection
//! and atomic lineage commit.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use serde_json::Value;

static TMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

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
use crate::s3_cas::S3CasStaticCredentials;
use crate::s3_cas::S3CasWarehouse;
use crate::sql_ast::TableRewrite;
use crate::sql_ast::parse_select_query;
use crate::sql_ast::rewrite_query_spans;
use crate::sql_model::FlowTableModel;
use crate::sql_model::ModelDecl;
use crate::sql_model::SourceReference;
use crate::sql_model::ViewModel;
use crate::sql_model::parse_model_decls;
use crate::sql_model::resolve_transitive_sources;
use crate::sql_model::topological_order_models;

/// Loads `CREATE FLOW TABLE` models from either a single `.sql` file or a
/// directory containing `*.sql` files (sorted deterministically by filename).
/// Rejects empty model sets and duplicate flow table definitions across files.
pub fn load_models_from_path(path: &Path) -> Result<Vec<FlowTableModel>> {
    let (tables, views) = load_model_decls_from_path(path)?;
    ensure!(
        views.is_empty(),
        FlockError::new("CREATE VIEW requires load_model_decls_from_path")
    );
    Ok(tables)
}

/// Load one namespace across all files. Only tables participate in cascade scheduling.
pub fn load_model_decls_from_path(path: &Path) -> Result<(Vec<FlowTableModel>, Vec<ViewModel>)> {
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

    let mut decls = Vec::new();
    for file in files {
        let sql = std::fs::read_to_string(&file)
            .or_raise(|| FlockError::new(format!("reading SQL model file {}", file.display())))?;
        decls.extend(
            parse_model_decls(&sql).or_raise(|| {
                FlockError::new(format!("parsing SQL model file {}", file.display()))
            })?,
        );
    }
    let order = topological_order_models(&decls)?;
    let bases = resolve_transitive_sources(&decls)?;
    let mut views = Vec::new();
    let mut rewrites = BTreeMap::new();
    let tables: BTreeSet<_> = decls
        .iter()
        .filter_map(|d| match d {
            ModelDecl::FlowTable(t) => Some(t.name.to_ascii_lowercase()),
            _ => None,
        })
        .collect();
    for d in order {
        if let ModelDecl::View(v) = d {
            ensure!(
                !v.sources
                    .iter()
                    .any(|s| tables.contains(&s.table.to_ascii_lowercase())),
                FlockError::new(format!(
                    "view {} cannot depend on a flow table before its refresh",
                    v.name
                ))
            );
            let sql = rewrite_query_spans(
                &v.query_sql,
                &parse_select_query(&v.query_sql)?,
                &rewrites,
                None,
            );
            rewrites.insert(
                v.name.clone(),
                TableRewrite {
                    replacement: format!("({sql})"),
                    preserve_alias: true,
                },
            );
            views.push(v.clone());
        }
    }
    let mut models = Vec::new();
    for d in decls {
        let ModelDecl::FlowTable(mut t) = d else {
            continue;
        };
        if t.sources
            .iter()
            .any(|s| views.iter().any(|v| v.name.eq_ignore_ascii_case(&s.table)))
        {
            // Inline before hashing and snapshot pinning. An arbitrary view may
            // aggregate or filter, so the outer query's delta proof no longer applies.
            t.query_sql = rewrite_query_spans(
                &t.query_sql,
                &parse_select_query(&t.query_sql)?,
                &rewrites,
                None,
            );
            let mut sources = Vec::new();
            for s in t.sources {
                if let Some(v) = views.iter().find(|v| v.name.eq_ignore_ascii_case(&s.table)) {
                    sources.extend(bases[&v.name].iter().map(|name| SourceReference {
                        table: name.clone(),
                        alias: None,
                    }));
                } else {
                    sources.push(s);
                }
            }
            t.sources = sources;
            t.capability.incremental_supported = false;
            t.capability.fallback_reason = Some("view expansion requires a full refresh".into());
        }
        models.push(t);
    }
    Ok((models, views))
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

fn sync_directory(dir: &Path) {
    if let Ok(handle) = std::fs::File::open(dir) {
        let _ = handle.sync_all();
    }
}

/// Returns `true` when `gooseflow.refresh_mode` records a logical table refresh
/// (anything non-empty other than `"noop"`), so a `replace` snapshot must NOT be
/// classified as physical compaction.
pub(crate) fn is_logical_refresh_mode(mode: Option<&str>) -> bool {
    mode.is_some_and(|m| !m.trim().is_empty() && !m.eq_ignore_ascii_case("noop"))
}

fn classify_snapshot_summary(
    summary: Option<&serde_json::Map<String, Value>>,
    parent_summary: Option<&serde_json::Map<String, Value>>,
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
            let conserved = parent_summary.is_some_and(|parent| {
                crate::maintain::verify_replace_summary_json(parent, summary).is_ok()
            });
            if !is_logical_refresh_mode(gf_mode) && conserved {
                UpstreamTransition::CompactionOnly
            } else {
                UpstreamTransition::FullReplacement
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
    let props = &metadata["properties"];
    let mut state = TableCatalogState {
        table_uuid: metadata
            .get("table-uuid")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        paused: props["gooseflow.paused"] == "true",
        pause_reason: props["gooseflow.pause_reason"].as_str().map(str::to_owned),
        force_full_recompute: props["gooseflow.recompute_after_snapshot"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            == Some(current_snapshot_id.unwrap_or(0)),
        schema_id: active_schema(metadata).and_then(|s| s["schema-id"].as_i64()),
        ..Default::default()
    };
    if let Some(schemas) = metadata.get("schemas").and_then(Value::as_array) {
        for schema in schemas {
            if let Some(sid) = schema.get("schema-id").and_then(Value::as_i64)
                && let Some(fields) = schema.get("fields").and_then(Value::as_array)
            {
                let mut parsed = Vec::with_capacity(fields.len());
                for f in fields {
                    if let Some(n) = f["name"].as_str() {
                        parsed.push((
                            f["id"].as_i64().unwrap_or_default(),
                            n.to_owned(),
                            f["type"].to_string(),
                            f["required"].as_bool().unwrap_or(false),
                        ));
                    }
                }
                state.schemas_by_id.insert(sid, parsed);
            }
        }
    }
    if let Some(fields) = active_schema(metadata).and_then(|s| s["fields"].as_array()) {
        for f in fields {
            if let Some(n) = f["name"].as_str() {
                state.active_fields.push((
                    f["id"].as_i64().unwrap_or_default(),
                    n.to_owned(),
                    f["type"].to_string(),
                    f["required"].as_bool().unwrap_or(false),
                ));
            }
        }
    }
    let Some(cur_id) = current_snapshot_id else {
        return state;
    };

    let mut by_id: BTreeMap<i64, &Value> = BTreeMap::new();
    if let Some(snaps) = metadata.get("snapshots").and_then(Value::as_array) {
        for s in snaps {
            if let Some(id) = s.get("snapshot-id").and_then(Value::as_i64)
                && id > 0
            {
                by_id.insert(id, s);
                if let Some(sid) = s.get("schema-id").and_then(Value::as_i64) {
                    state.snapshot_schemas.insert(id, sid);
                }
            }
        }
    }
    state.all_snapshot_ids = by_id.keys().copied().collect();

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
        let parent_summary = parent_id
            .and_then(|pid| by_id.get(&pid).copied())
            .and_then(|ps| ps.get("summary"))
            .and_then(Value::as_object);
        let (transition, estimated_change_pct, is_pure_append, total_records) =
            classify_snapshot_summary(
                snap.get("summary").and_then(Value::as_object),
                parent_summary,
            );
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
        ..state
    };

    if let Some(last) = state.snapshot_history.last() {
        state.last_transition = last.transition;
        state.estimated_change_pct = last.estimated_change_pct;
    }

    if let Some(summary) = snapshot
        .and_then(|s| s.get("summary"))
        .and_then(Value::as_object)
    {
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
        if let Some(uuids_str) = summary
            .get("gooseflow.upstream_table_uuids")
            .and_then(Value::as_str)
        {
            state.upstream_table_uuids = parse_kv_strings(uuids_str);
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
            let uuids = props
                .get("gooseflow.upstream_table_uuids")
                .and_then(Value::as_str)
                .map(parse_kv_strings)
                .unwrap_or_default();
            Some((snap_id, wm, rc, qh, mode, uuids))
        });

    if let Some((prop_snap_id, prop_wm, prop_rc, prop_qh, prop_mode, prop_uuids)) = &prop_lineage {
        // Always upgrade the matching snapshot entry anywhere in history when table-level
        // `gooseflow.refresh_mode` records a logical refresh, even if a subsequent physical
        // compaction advanced `cur_id` while preserving table properties.
        if is_logical_refresh_mode(prop_mode.as_deref()) {
            for entry in &mut state.snapshot_history {
                if entry.snapshot_id == *prop_snap_id
                    && entry.transition == UpstreamTransition::CompactionOnly
                {
                    entry.transition = UpstreamTransition::FullReplacement;
                }
            }
            if *prop_snap_id == cur_id
                && state.last_transition == UpstreamTransition::CompactionOnly
            {
                state.last_transition = UpstreamTransition::FullReplacement;
            }
        }
        if *prop_snap_id == cur_id {
            if !prop_wm.is_empty() {
                state.upstream_watermarks = prop_wm.clone();
            }
            if !prop_rc.is_empty() {
                state.root_cut = prop_rc.clone();
            }
            if prop_qh.is_some() {
                state.query_hash = prop_qh.clone();
            }
            if !prop_uuids.is_empty() {
                state.upstream_table_uuids = prop_uuids.clone();
            }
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
            let Some(ancestor_summary) = by_id
                .get(&entry.snapshot_id)
                .and_then(|s| s.get("summary"))
                .and_then(Value::as_object)
            else {
                break;
            };
            let summary_wm = ancestor_summary
                .get("gooseflow.upstream_watermarks")
                .and_then(Value::as_str)
                .map(parse_kv_watermarks)
                .unwrap_or_default();
            let summary_rc = ancestor_summary
                .get("gooseflow.root_cut")
                .and_then(Value::as_str)
                .map(parse_kv_watermarks)
                .unwrap_or_default();
            let summary_qh = ancestor_summary
                .get("gooseflow.query_hash")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let summary_uuids = ancestor_summary
                .get("gooseflow.upstream_table_uuids")
                .and_then(Value::as_str)
                .map(parse_kv_strings)
                .unwrap_or_default();
            if summary_qh.is_some() || !summary_wm.is_empty() {
                // When the ancestor snapshot itself carries GooseFlow summary lineage, overlay
                // property-backed lineage anchored to that exact ancestor so a later external
                // compaction cannot regress an advanced watermark back to the older summary.
                let prop_match = prop_lineage
                    .as_ref()
                    .filter(|(pid, _, _, _, _, _)| *pid == entry.snapshot_id);
                let ancestor_wm = prop_match
                    .filter(|(_, wm, _, _, _, _)| !wm.is_empty())
                    .map(|(_, wm, _, _, _, _)| wm.clone())
                    .unwrap_or(summary_wm);
                let ancestor_rc = prop_match
                    .filter(|(_, _, rc, _, _, _)| !rc.is_empty())
                    .map(|(_, _, rc, _, _, _)| rc.clone())
                    .unwrap_or(summary_rc);
                let ancestor_qh = prop_match
                    .and_then(|(_, _, _, qh, _, _)| qh.clone())
                    .or(summary_qh);
                let ancestor_uuids = prop_match
                    .filter(|(_, _, _, _, _, u)| !u.is_empty())
                    .map(|(_, _, _, _, _, u)| u.clone())
                    .unwrap_or(summary_uuids);
                if state.upstream_watermarks.is_empty() {
                    state.upstream_watermarks = ancestor_wm;
                }
                if state.root_cut.is_empty() {
                    state.root_cut = ancestor_rc;
                }
                if state.query_hash.is_none() {
                    state.query_hash = ancestor_qh;
                }
                if state.upstream_table_uuids.is_empty() {
                    state.upstream_table_uuids = ancestor_uuids;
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

fn active_schema(meta: &Value) -> Option<&Value> {
    let cur_schema_id = meta.get("current-schema-id").and_then(Value::as_i64);
    meta.get("schemas")
        .and_then(Value::as_array)
        .and_then(|schemas| {
            if let Some(id) = cur_schema_id {
                schemas
                    .iter()
                    .find(|s| s.get("schema-id").and_then(Value::as_i64) == Some(id))
            } else {
                schemas.last()
            }
        })
}
fn iceberg_schema_has_float_columns(meta: &Value) -> bool {
    active_schema(meta)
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

pub fn parse_kv_strings(raw: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for pair in raw.split(',') {
        let pair = pair.trim();
        if let Some((k, v)) = pair.split_once('=') {
            let k = k.trim();
            let v = v.trim();
            if !k.is_empty() && !v.is_empty() {
                out.insert(k.to_owned(), v.to_owned());
            }
        }
    }
    out
}

pub fn format_kv_strings(map: &BTreeMap<String, String>) -> String {
    map.iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(",")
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
    Registry(Arc<CatalogRegistry>),
}

impl WarehouseStore {
    /// Explicitly configured table names from warehouse configuration (`sources` and `tables`).
    pub fn configured_table_names(&self) -> Vec<String> {
        match self {
            Self::Registry(_) => Vec::new(),
            Self::Local(layout) => layout.configured_paths.keys().cloned().collect(),
            Self::S3Cas(s3) => s3.configured_table_names(),
        }
    }

    /// Returns whether `table` was explicitly declared in warehouse configuration.
    pub fn is_explicitly_configured(&self, table: &str) -> bool {
        match self {
            Self::Registry(_) => false,
            Self::Local(layout) => layout.configured_paths.contains_key(table),
            Self::S3Cas(s3) => s3.is_explicitly_configured(table),
        }
    }

    /// Returns the local filesystem directory for `table` when backed by a local warehouse.
    pub fn local_table_dir(&self, table: &str) -> Option<PathBuf> {
        match self {
            Self::Local(layout) => layout.table_dir(table),
            Self::Registry(_) => None,
            Self::S3Cas(_) => None,
        }
    }

    /// Resolves the backing `S3CasWarehouse` for `table`, or `None` for legacy local layouts.
    pub fn s3_cas_warehouse(&self, table: &str, write: bool) -> Result<Option<&S3CasWarehouse>> {
        match self {
            Self::Local(_) => Ok(None),
            Self::S3Cas(s3) => Ok(Some(s3.as_ref())),
            Self::Registry(r) => Ok(Some(r.route(table, write)?)),
        }
    }

    /// Reads the current committed Iceberg table metadata JSON for `table`, or `None` if absent.
    pub fn load_table_metadata(&self, table: &str) -> Result<Option<Value>> {
        match self {
            Self::Local(layout) => match layout.table_dir(table) {
                Some(dir) => load_local_iceberg_metadata(&dir),
                None => Ok(None),
            },
            Self::Registry(r) => r.route(table, false)?.load_table_metadata(table),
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
            Self::Registry(r) => r.route(table, false)?.schema_column_names(table),
            Self::S3Cas(s3) => s3.schema_column_names(table),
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
        self.advance_watermark_metadata_with_uuids(
            table,
            expected_snapshot_id,
            upstream_watermarks,
            root_cut,
            query_hash,
            &BTreeMap::new(),
        )
    }

    /// Atomically advances upstream watermarks and source table UUID lineage on a
    /// pure compaction-only NOOP wave.
    pub fn advance_watermark_metadata_with_uuids(
        &self,
        table: &str,
        expected_snapshot_id: i64,
        upstream_watermarks: &BTreeMap<String, i64>,
        root_cut: &BTreeMap<String, i64>,
        query_hash: &str,
        upstream_table_uuids: &BTreeMap<String, String>,
    ) -> Result<()> {
        match self {
            Self::Local(layout) => {
                if let Some(dir) = layout.table_dir(table) {
                    advance_iceberg_watermark_metadata_with_uuids(
                        &dir,
                        expected_snapshot_id,
                        upstream_watermarks,
                        root_cut,
                        query_hash,
                        upstream_table_uuids,
                    )?;
                }
                Ok(())
            }
            Self::Registry(r) => r.route(table, true)?.advance_watermark_metadata_with_uuids(
                table,
                expected_snapshot_id,
                upstream_watermarks,
                root_cut,
                query_hash,
                upstream_table_uuids,
            ),
            Self::S3Cas(s3) => s3.advance_watermark_metadata_with_uuids(
                table,
                expected_snapshot_id,
                upstream_watermarks,
                root_cut,
                query_hash,
                upstream_table_uuids,
            ),
        }
    }

    /// Persists per-table `LastRun` execution diagnostics into the warehouse so
    /// `gooseflow status` observes quality-blocked, failed, and succeeded runs across processes.
    pub fn persist_last_run(&self, table: &str, run: &crate::cascade::LastRun) -> Result<()> {
        match self {
            Self::Local(layout) => {
                if let Some(dir) = layout.table_dir(table) {
                    std::fs::create_dir_all(&dir).or_raise(|| {
                        FlockError::new(format!("creating status directory {}", dir.display()))
                    })?;
                    let path = dir.join(".gooseflow-last-run.json");
                    let tmp = dir.join(".gooseflow-last-run.json.tmp");
                    let bytes = serde_json::to_vec(run).or_raise(|| {
                        FlockError::new(format!("serializing last_run for `{table}`"))
                    })?;
                    std::fs::write(&tmp, &bytes)
                        .or_raise(|| FlockError::new(format!("writing {}", tmp.display())))?;
                    std::fs::rename(&tmp, &path).or_raise(|| {
                        FlockError::new(format!("renaming {} to {}", tmp.display(), path.display()))
                    })?;
                }
                Ok(())
            }
            Self::Registry(r) => r.route(table, true)?.persist_last_run(table, run),
            Self::S3Cas(s3) => s3.persist_last_run(table, run),
        }
    }

    /// Loads persisted per-table `LastRun` diagnostics from the warehouse, if present.
    pub fn load_last_run(&self, table: &str) -> Result<Option<crate::cascade::LastRun>> {
        match self {
            Self::Local(layout) => {
                let Some(dir) = layout.table_dir(table) else {
                    return Ok(None);
                };
                let path = dir.join(".gooseflow-last-run.json");
                match std::fs::read(&path) {
                    Ok(bytes) => {
                        let run = serde_json::from_slice(&bytes)
                            .or_raise(|| FlockError::new(format!("parsing {}", path.display())))?;
                        Ok(Some(run))
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                    Err(e) => bail!(FlockError::new(format!("reading {}: {e}", path.display()))),
                }
            }
            Self::Registry(r) => r.route(table, false)?.load_last_run(table),
            Self::S3Cas(s3) => s3.load_last_run(table),
        }
    }

    /// Persists `last_run` diagnostics for every table in `catalog` that recorded a run.
    pub fn persist_catalog_runs(
        &self,
        catalog: &BTreeMap<String, TableCatalogState>,
    ) -> Result<()> {
        for (table, state) in catalog {
            if let Some(run) = &state.last_run {
                self.persist_last_run(table, run)?;
            }
        }
        Ok(())
    }
}

/// Resolved local Iceberg warehouse table directory layout parsed from `Goosefile.toml`
/// or legacy `warehouse.json`.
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
        let root = self.warehouse_root.as_ref()?;
        let direct = root.join(table);
        if direct.exists() || !table.contains('.') {
            return Some(direct);
        }
        let parts: Vec<&str> = table.split('.').collect();
        if parts.len() >= 2 {
            let mut nested = root.clone();
            for seg in &parts[1..] {
                nested.push(seg);
            }
            if nested.exists() {
                return Some(nested);
            }
            if let Some(last) = parts.last() {
                let leaf = root.join(last);
                if leaf.exists() {
                    return Some(leaf);
                }
            }
        }
        Some(direct)
    }
}

fn default_goosefile_version() -> u32 {
    1
}

fn default_read_only() -> bool {
    true
}

/// Parsed GooseDB `Goosefile.toml` (or JSON) workspace specification.
#[derive(Clone, Debug, PartialEq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoosefileSpec {
    #[serde(default = "default_goosefile_version")]
    pub version: u32,
    #[serde(default)]
    pub include: Vec<PathBuf>,
    #[serde(default)]
    pub defaults: GoosefileDefaults,
    #[serde(default)]
    pub limits: Option<Value>,
    #[serde(default)]
    pub auth: BTreeMap<String, GoosefileAuthSpec>,
    #[serde(default)]
    pub catalogs: BTreeMap<String, GoosefileCatalogSpec>,
    #[serde(default)]
    pub tables: BTreeMap<String, GoosefileTableSpec>,
    #[serde(default)]
    pub views: BTreeMap<String, Value>,
    #[serde(default)]
    pub profiles: BTreeMap<String, Value>,
}

impl Default for GoosefileSpec {
    fn default() -> Self {
        Self {
            version: 1,
            include: Vec::new(),
            defaults: GoosefileDefaults::default(),
            limits: None,
            auth: BTreeMap::new(),
            catalogs: BTreeMap::new(),
            tables: BTreeMap::new(),
            views: BTreeMap::new(),
            profiles: BTreeMap::new(),
        }
    }
}

/// `[defaults]` section of a `Goosefile.toml`.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GoosefileDefaults {
    #[serde(rename = "catalog", alias = "use", alias = "database")]
    pub database: Option<String>,
    pub timezone: Option<String>,
    pub stage_execution_mode: Option<String>,
    pub read_only: Option<bool>,
}

/// Secret reference matching GooseDB's `{ env = "..." }`, `{ file = "..." }`, or `{ literal = "..."
/// }`.
#[derive(Clone, PartialEq, Eq)]
pub enum GoosefileSecretValue {
    Env(String),
    File(PathBuf),
    Literal(String),
}

impl<'de> serde::Deserialize<'de> for GoosefileSecretValue {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct SecretValueVisitor;

        impl<'de> serde::de::Visitor<'de> for SecretValueVisitor {
            type Value = GoosefileSecretValue;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(
                    "a secret reference table such as { env = \"VAR\" }, { file = \"PATH\" } or { literal = \"VALUE\" }",
                )
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let Some(key) = map.next_key::<String>()? else {
                    return Err(serde::de::Error::custom(
                        "secret reference must not be empty; expected { env | file | literal }",
                    ));
                };
                let value = map.next_value::<String>().map_err(|_| {
                    serde::de::Error::custom("secret reference value must be a string")
                })?;
                if map.next_key::<String>()?.is_some() {
                    return Err(serde::de::Error::custom(
                        "secret reference must have exactly one key; expected { env | file | literal }",
                    ));
                }
                match key.as_str() {
                    "env" => Ok(GoosefileSecretValue::Env(value)),
                    "file" => Ok(GoosefileSecretValue::File(PathBuf::from(value))),
                    "literal" => Ok(GoosefileSecretValue::Literal(value)),
                    _ => Err(serde::de::Error::custom(
                        "unsupported secret reference key; expected { env | file | literal }",
                    )),
                }
            }

            fn visit_str<E>(self, _value: &str) -> std::result::Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Err(E::custom(
                    "secret reference must be a table, for example { env = \"VAR\" }; plain string values are rejected",
                ))
            }
        }

        deserializer.deserialize_any(SecretValueVisitor)
    }
}

impl fmt::Debug for GoosefileSecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Env(key) => f.debug_tuple("Env").field(key).finish(),
            Self::File(path) => f.debug_tuple("File").field(path).finish(),
            Self::Literal(_) => f.write_str("Literal(***)"),
        }
    }
}

impl GoosefileSecretValue {
    fn is_host_bound(&self) -> bool {
        matches!(self, Self::Env(_) | Self::File(_))
    }

    fn resolve_with_env(
        &self,
        base_dir: &Path,
        label: &str,
        env_lookup: &impl Fn(&str) -> Option<String>,
    ) -> Result<String> {
        match self {
            Self::Literal(v) => {
                ensure!(
                    !v.is_empty(),
                    FlockError::new(format!("Goosefile {label} literal secret cannot be empty"))
                );
                Ok(v.clone())
            }
            Self::Env(var) => {
                let trimmed = var.trim();
                ensure!(
                    !trimmed.is_empty(),
                    FlockError::new(format!(
                        "Goosefile {label} credential env var name cannot be empty"
                    ))
                );
                let value = env_lookup(trimmed).ok_or_raise(|| {
                    FlockError::new(format!(
                        "Goosefile {label} requires environment variable `{trimmed}` to be set"
                    ))
                })?;
                ensure!(
                    !value.is_empty(),
                    FlockError::new(format!(
                        "Goosefile {label} environment variable `{trimmed}` is empty"
                    ))
                );
                Ok(value)
            }
            Self::File(rel) => {
                let path = if rel.is_absolute() {
                    rel.clone()
                } else {
                    base_dir.join(rel)
                };
                let raw = std::fs::read_to_string(&path).or_raise(|| {
                    FlockError::new(format!(
                        "reading Goosefile {label} credential file {}",
                        path.display()
                    ))
                })?;
                let trimmed = raw.trim_end_matches(['\r', '\n']);
                ensure!(
                    !trimmed.is_empty(),
                    FlockError::new(format!(
                        "Goosefile {label} credential file {} is empty",
                        path.display()
                    ))
                );
                Ok(trimmed.to_owned())
            }
        }
    }
}

/// `[auth.<name>]` entry in a `Goosefile.toml`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum GoosefileAuthSpec {
    S3 {
        #[serde(default)]
        internal: bool,
        #[serde(default)]
        region: Option<String>,
        #[serde(default)]
        endpoint: Option<String>,
        #[serde(default)]
        url_style: Option<String>,
        #[serde(default)]
        access_key_id: Option<GoosefileSecretValue>,
        #[serde(default)]
        secret_access_key: Option<GoosefileSecretValue>,
        #[serde(default)]
        session_token: Option<GoosefileSecretValue>,
        #[serde(default)]
        scope: Option<String>,
    },
    AwsChain {
        #[serde(default)]
        profile: Option<String>,
        #[serde(default)]
        region: Option<String>,
        #[serde(default)]
        endpoint: Option<String>,
        #[serde(default)]
        scope: Option<String>,
    },
    OidcSts {
        role_arn: String,
        region: String,
        #[serde(default)]
        sts_endpoint: Option<String>,
        #[serde(default)]
        role_session_name: Option<String>,
        #[serde(default)]
        session_policy: Option<String>,
        #[serde(default)]
        scope: Option<String>,
    },
    Gcs {
        #[serde(default)]
        credential_file: Option<PathBuf>,
        #[serde(default)]
        token: Option<GoosefileSecretValue>,
        #[serde(default)]
        scope: Option<String>,
    },
    Azure {
        account_name: String,
        #[serde(default)]
        endpoint: Option<String>,
        #[serde(default)]
        sas_token: Option<GoosefileSecretValue>,
        #[serde(default)]
        access_key: Option<GoosefileSecretValue>,
        #[serde(default)]
        scope: Option<String>,
    },
    Bearer {
        token: GoosefileSecretValue,
    },
    #[serde(rename = "oauth2")]
    OAuth2 {
        token_url: String,
        client_id: GoosefileSecretValue,
        client_secret: GoosefileSecretValue,
        #[serde(default)]
        audience: Option<String>,
        #[serde(default)]
        scope: Option<String>,
    },
    Passthrough {
        #[serde(default)]
        token_exchange_uri: Option<String>,
        #[serde(default)]
        audience: Option<String>,
        #[serde(default)]
        scope: Option<String>,
    },
}

impl GoosefileAuthSpec {
    fn kind_name(&self) -> &'static str {
        match self {
            Self::S3 { .. } => "s3",
            Self::AwsChain { .. } => "aws_chain",
            Self::OidcSts { .. } => "oidc_sts",
            Self::Gcs { .. } => "gcs",
            Self::Azure { .. } => "azure",
            Self::Bearer { .. } => "bearer",
            Self::OAuth2 { .. } => "oauth2",
            Self::Passthrough { .. } => "passthrough",
        }
    }

    fn is_host_bound(&self) -> bool {
        match self {
            Self::S3 {
                access_key_id,
                secret_access_key,
                session_token,
                ..
            } => {
                access_key_id
                    .as_ref()
                    .is_some_and(GoosefileSecretValue::is_host_bound)
                    || secret_access_key
                        .as_ref()
                        .is_some_and(GoosefileSecretValue::is_host_bound)
                    || session_token
                        .as_ref()
                        .is_some_and(GoosefileSecretValue::is_host_bound)
            }
            Self::AwsChain { .. } => true,
            Self::Gcs {
                credential_file,
                token,
                ..
            } => {
                credential_file.is_some()
                    || token
                        .as_ref()
                        .is_some_and(GoosefileSecretValue::is_host_bound)
            }
            Self::Azure {
                sas_token,
                access_key,
                ..
            } => {
                sas_token
                    .as_ref()
                    .is_some_and(GoosefileSecretValue::is_host_bound)
                    || access_key
                        .as_ref()
                        .is_some_and(GoosefileSecretValue::is_host_bound)
            }
            Self::Bearer { token } => token.is_host_bound(),
            Self::OAuth2 {
                client_id,
                client_secret,
                ..
            } => client_id.is_host_bound() || client_secret.is_host_bound(),
            Self::OidcSts { .. } | Self::Passthrough { .. } => false,
        }
    }
}

/// `[catalogs.<alias>]` entry in a `Goosefile.toml`.
#[derive(Clone, Debug, PartialEq, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum GoosefileCatalogSpec {
    #[serde(rename = "iceberg-s3", alias = "iceberg_s3")]
    IcebergS3 {
        #[serde(default)]
        description: Option<String>,
        uri: String,
        #[serde(default)]
        auth: Option<String>,
        #[serde(default)]
        namespace: Option<String>,
        #[serde(default)]
        #[serde(alias = "connection")]
        compute: Option<String>,
        #[serde(default)]
        read_only: Option<bool>,
        #[serde(default)]
        limits: Option<Value>,
        #[serde(default)]
        allow_roles: Vec<String>,
        #[serde(default)]
        write_roles: Vec<String>,
    },
    Iceberg {
        #[serde(default)]
        description: Option<String>,
        uri: String,
        #[serde(default)]
        auth: Option<String>,
        #[serde(default)]
        #[serde(alias = "connection")]
        compute: Option<String>,
        #[serde(default)]
        read_only: Option<bool>,
        #[serde(default)]
        limits: Option<Value>,
        #[serde(default)]
        allow_roles: Vec<String>,
        #[serde(default)]
        write_roles: Vec<String>,
    },
    Directory {
        #[serde(default)]
        description: Option<String>,
        uri: String,
        #[serde(default)]
        auth: Option<String>,
        #[serde(default)]
        #[serde(alias = "connection")]
        compute: Option<String>,
        #[serde(default)]
        read_only: Option<bool>,
        #[serde(default)]
        limits: Option<Value>,
        #[serde(default)]
        allow_roles: Vec<String>,
        #[serde(default)]
        write_roles: Vec<String>,
    },
    IcebergRest {
        #[serde(default)]
        description: Option<String>,
        uri: String,
        #[serde(default)]
        warehouse: Option<String>,
        #[serde(default)]
        prefix: Option<String>,
        #[serde(default)]
        auth: Option<String>,
        #[serde(default)]
        #[serde(alias = "connection")]
        compute: Option<String>,
        #[serde(default)]
        read_only: Option<bool>,
        #[serde(default)]
        limits: Option<Value>,
        #[serde(default)]
        allow_roles: Vec<String>,
        #[serde(default)]
        write_roles: Vec<String>,
    },
    Remote {
        #[serde(default)]
        description: Option<String>,
        #[serde(alias = "connection")]
        compute: String,
    },
    Sample {
        #[serde(default)]
        description: Option<String>,
        dataset: String,
        #[serde(default)]
        sf: Option<f64>,
        #[serde(default)]
        seed: Option<u64>,
    },
    Plugin {
        #[serde(default)]
        description: Option<String>,
        driver: String,
        #[serde(default)]
        uri: Option<String>,
        #[serde(default)]
        auth: Option<String>,
        #[serde(default)]
        #[serde(alias = "connection")]
        compute: Option<String>,
        #[serde(default)]
        read_only: Option<bool>,
        #[serde(default)]
        options: BTreeMap<String, Value>,
        #[serde(default)]
        allow_roles: Vec<String>,
        #[serde(default)]
        write_roles: Vec<String>,
    },
}

impl GoosefileCatalogSpec {
    /// Returns the named compute connection configured on this catalog, if any.
    pub fn compute(&self) -> Option<&str> {
        match self {
            Self::Remote { compute, .. } => Some(compute.as_str()),
            Self::IcebergS3 { compute, .. }
            | Self::Iceberg { compute, .. }
            | Self::Directory { compute, .. }
            | Self::IcebergRest { compute, .. }
            | Self::Plugin { compute, .. } => {
                compute.as_deref().map(str::trim).filter(|s| !s.is_empty())
            }
            Self::Sample { .. } => None,
        }
    }

    fn is_warehouse_backed(&self) -> bool {
        matches!(
            self,
            Self::IcebergS3 { .. } | Self::Iceberg { .. } | Self::Directory { .. }
        )
    }

    /// Returns the catalog's explicit `read_only` setting, when the catalog kind can be written.
    pub fn read_only(&self) -> Option<bool> {
        match self {
            Self::IcebergS3 { read_only, .. }
            | Self::Iceberg { read_only, .. }
            | Self::Directory { read_only, .. }
            | Self::IcebergRest { read_only, .. }
            | Self::Plugin { read_only, .. } => *read_only,
            Self::Sample { .. } => Some(true),
            Self::Remote { .. } => None,
        }
    }
}

/// `[tables.<name>]` entry in a `Goosefile.toml`.
#[derive(Clone, Debug, PartialEq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoosefileTableSpec {
    pub uri: GoosefileOneOrMany,
    #[serde(default)]
    pub format: Option<Value>,
    #[serde(default)]
    pub auth: Option<String>,
    #[serde(default = "default_read_only")]
    pub read_only: bool,
    #[serde(default)]
    pub limits: Option<Value>,
    #[serde(default)]
    pub description: Option<String>,
}

/// Single string or list of strings for `[tables.<name>].uri`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(untagged)]
pub enum GoosefileOneOrMany {
    One(String),
    Many(Vec<String>),
}

impl GoosefileOneOrMany {
    fn first(&self) -> Option<&str> {
        match self {
            Self::One(s) => Some(s.as_str()),
            Self::Many(items) => items.first().map(String::as_str),
        }
    }
}

fn is_remote_uri(uri: &str) -> bool {
    let lower = uri.trim().to_ascii_lowercase();
    lower.contains("://") && !lower.starts_with("file://")
}

fn resolve_local_uri(uri: &str, base_dir: &Path) -> PathBuf {
    let trimmed = uri.trim();
    let stripped = trimmed
        .strip_prefix("file://")
        .or_else(|| trimmed.strip_prefix("FILE://"))
        .map(|s| percent_encoding::percent_decode_str(s).decode_utf8_lossy())
        .unwrap_or_else(|| trimmed.into());
    let p = Path::new(stripped.as_ref());
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        base_dir.join(p)
    }
}

fn infer_local_directory_catalogs(doc: &mut Value) {
    if let Some(catalogs) = doc.get_mut("catalogs").and_then(Value::as_object_mut) {
        for catalog in catalogs.values_mut() {
            if catalog.get("type").is_some() {
                continue;
            }
            let Some(uri) = catalog.get("uri").and_then(Value::as_str) else {
                continue;
            };
            if !uri.is_empty() && !is_remote_uri(uri) {
                catalog["type"] = Value::String("directory".to_owned());
            }
        }
    }
}

/// Converts a byte offset into a 1-based line and column.
fn config_line_column(text: &str, offset: usize) -> (usize, usize) {
    let prefix = text.get(..offset.min(text.len())).unwrap_or(text);
    let line = prefix.matches('\n').count() + 1;
    let column = prefix
        .rsplit('\n')
        .next()
        .map_or(1, |tail| tail.chars().count() + 1);
    (line, column)
}

/// Removes secret-bearing values from a config parse error before it is surfaced.
fn redact_config_error_message(message: &str) -> String {
    // Drop double-quoted literal values (for example `invalid type: string "TOKEN"`).
    let mut unquoted = String::with_capacity(message.len());
    let mut in_quotes = false;
    for ch in message.chars() {
        match ch {
            '"' => {
                in_quotes = !in_quotes;
                unquoted.push(ch);
            }
            _ if in_quotes => {}
            _ => unquoted.push(ch),
        }
    }
    // Drop the offending token echoed by `unknown variant`/`unknown field` errors.
    let mut out = String::with_capacity(unquoted.len());
    let mut rest = unquoted.as_str();
    loop {
        let mut replaced = false;
        for prefix in ["unknown variant `", "unknown field `"] {
            if let Some(pos) = rest.find(prefix) {
                out.push_str(&rest[..pos]);
                out.push_str(prefix);
                let after = &rest[pos + prefix.len()..];
                match after.find('`') {
                    Some(end) => {
                        out.push_str("***`");
                        rest = &after[end + 1..];
                    }
                    None => {
                        out.push_str("***");
                        rest = "";
                    }
                }
                replaced = true;
                break;
            }
        }
        if !replaced {
            out.push_str(rest);
            break;
        }
    }
    out
}

/// Builds a sanitized TOML parse error carrying only position and a redacted message.
fn toml_config_error(context: &str, text: &str, err: &toml::de::Error) -> FlockError {
    let message = redact_config_error_message(err.message());
    match err.span() {
        Some(span) => {
            let (line, column) = config_line_column(text, span.start);
            FlockError::new(format!(
                "{context} at line {line}, column {column}: {message}"
            ))
        }
        None => FlockError::new(format!("{context}: {message}")),
    }
}

/// Parses a `Goosefile.toml` (or JSON Goosefile) workspace document.
pub fn parse_goosefile_spec(text: &str) -> Result<GoosefileSpec> {
    parse_workspace(text, None)
}

pub fn parse_workspace(text: &str, profile: Option<&str>) -> Result<GoosefileSpec> {
    let trimmed = text.trim_start_matches('\u{feff}').trim();
    ensure!(!trimmed.is_empty(), FlockError::new("Goosefile is empty"));
    let mut doc: Value = if trimmed.starts_with('{') {
        serde_json::from_str(trimmed).map_err(|err| {
            let (line, column) = config_line_column(trimmed, err.line().saturating_sub(1));
            FlockError::new(format!(
                "parsing Goosefile JSON workspace document at line {line}, column {column}: {}",
                redact_config_error_message(&err.to_string())
            ))
        })?
    } else {
        toml::from_str(trimmed).map_err(|err| {
            toml_config_error("parsing Goosefile TOML workspace document", trimmed, &err)
        })?
    };
    if let Some(ver) = doc.get("version")
        && ver.as_u64() != Some(1)
    {
        bail!(FlockError::new(
            "unsupported Goosefile version; expected version = 1"
        ));
    }
    fn merge(base: &mut Value, overlay: Value) {
        if let (Value::Object(target), Value::Object(settings)) = (&mut *base, &overlay) {
            for (key, value) in settings {
                merge(target.entry(key).or_insert(Value::Null), value.clone());
            }
        } else {
            *base = overlay;
        }
    }
    let profiles = doc.as_object_mut().and_then(|v| v.remove("profiles"));
    if let Some(name) = profile {
        let overlay = profiles
            .and_then(|mut profiles| profiles.get_mut(name).map(Value::take))
            .ok_or_raise(|| FlockError::new(format!("unknown profile {name}")))?;
        merge(&mut doc, overlay);
    }
    if let Some(catalogs) = doc.get_mut("catalogs").and_then(Value::as_object_mut) {
        for cat in catalogs.values_mut() {
            if cat["type"] == "iceberg"
                && cat["uri"]
                    .as_str()
                    .is_some_and(|uri| uri.starts_with("s3://"))
            {
                cat["type"] = Value::from("iceberg-s3");
            }
        }
    }
    infer_local_directory_catalogs(&mut doc);
    let spec: GoosefileSpec = serde_json::from_value(doc).map_err(|err| {
        FlockError::new(format!(
            "invalid Goosefile workspace schema: {}",
            redact_config_error_message(&err.to_string())
        ))
    })?;
    ensure!(
        spec.version == 1,
        FlockError::new("unsupported Goosefile version; expected version = 1")
    );
    Ok(spec)
}

/// Reads and parses a `Goosefile.toml` (or JSON Goosefile) from disk.
pub fn load_goosefile_spec(path: &Path) -> Result<GoosefileSpec> {
    let text = load_goosefile(path)?;
    parse_goosefile_spec(&text)
        .or_raise(|| FlockError::new(format!("loading Goosefile {}", path.display())))
}

/// Returns `true` when `spec` declares host-bound credentials (`{ env = ... }`,
/// `{ file = ... }`, `aws_chain`) or local filesystem catalog/table paths that
/// should remain host-mounted (`goose serve -w Goosefile.toml`) instead of being
/// forwarded in untrusted per-request `/api/v1/jobs` payloads.
pub fn goosefile_has_host_bound_resources(spec: &GoosefileSpec) -> bool {
    if spec.auth.values().any(GoosefileAuthSpec::is_host_bound) {
        return true;
    }
    if spec.catalogs.values().any(|cat| match cat {
        GoosefileCatalogSpec::Iceberg { uri, .. } | GoosefileCatalogSpec::Directory { uri, .. } => {
            !is_remote_uri(uri)
        }
        _ => false,
    }) {
        return true;
    }
    spec.tables
        .values()
        .any(|tbl| tbl.uri.first().is_some_and(|u| !is_remote_uri(u)))
}

/// Effective `read_only` flag of the warehouse catalog selected by a Goosefile
/// (`catalogs.<alias>.read_only`, else `[defaults].read_only`, else read-only).
/// Returns `None` when the Goosefile declares no warehouse-backed catalog.
pub fn goosefile_warehouse_read_only(spec: &GoosefileSpec) -> Result<Option<(String, bool)>> {
    let Some((alias, cat, _default_ns)) = select_goosefile_warehouse_catalog(spec)? else {
        return Ok(None);
    };
    let read_only = cat
        .read_only()
        .or(spec.defaults.read_only)
        .unwrap_or_else(default_read_only);
    Ok(Some((alias.to_owned(), read_only)))
}

/// Resolves a named compute connection from `[catalogs.<alias>].compute`,
/// preferring the catalog named by `[defaults].use` if present and otherwise
/// returning the unique `compute` name declared across `[catalogs.*]`.
pub fn goosefile_compute_connection(spec: &GoosefileSpec) -> Option<String> {
    if let Some(default_use) = spec.defaults.database.as_deref() {
        let alias = default_use.trim().split('.').next().unwrap_or_default();
        if !alias.is_empty()
            && let Some((_, cat)) = spec
                .catalogs
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(alias))
            && let Some(compute) = cat.compute()
        {
            return Some(compute.to_owned());
        }
    }
    let unique: BTreeSet<&str> = spec
        .catalogs
        .values()
        .filter_map(GoosefileCatalogSpec::compute)
        .collect();
    if unique.len() == 1 {
        unique.into_iter().next().map(str::to_owned)
    } else {
        None
    }
}

fn parse_url_style(raw: Option<&str>, auth_name: &str) -> Result<Option<bool>> {
    let Some(style) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if style.eq_ignore_ascii_case("path") {
        Ok(Some(true))
    } else if style.eq_ignore_ascii_case("vhost")
        || style.eq_ignore_ascii_case("virtual_host")
        || style.eq_ignore_ascii_case("virtual-host")
    {
        Ok(Some(false))
    } else {
        bail!(FlockError::new(format!(
            "invalid `url_style` (`{style}`) in Goosefile `[auth.{auth_name}]`; expected `path` or `vhost`"
        )));
    }
}

pub fn view_scope(spec: &GoosefileSpec) -> Result<Option<(String, String)>> {
    Ok(select_goosefile_warehouse_catalog(spec)?.map(|(alias, _, ns)| (alias.to_owned(), ns)))
}

fn select_goosefile_warehouse_catalog(
    spec: &GoosefileSpec,
) -> Result<Option<(&str, &GoosefileCatalogSpec, String)>> {
    let default_use = spec
        .defaults
        .database
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let Some(use_str) = default_use {
        let (head, rest) = match use_str.split_once('.') {
            Some((h, r)) => (h.trim(), Some(r.trim()).filter(|s| !s.is_empty())),
            None => (use_str, None),
        };
        if let Some((alias, cat)) = spec
            .catalogs
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(head))
        {
            if cat.is_warehouse_backed() {
                let ns = rest.unwrap_or("default").to_owned();
                return Ok(Some((alias.as_str(), cat, ns)));
            }
            if matches!(cat, GoosefileCatalogSpec::IcebergRest { .. }) {
                bail!(FlockError::new(format!(
                    "Goosefile catalog `{alias}` uses `iceberg_rest`, which cannot be opened directly as a local or S3-CAS warehouse"
                )));
            }
        }
    }

    let warehouse_cats: Vec<(&str, &GoosefileCatalogSpec)> = spec
        .catalogs
        .iter()
        .filter(|(_, cat)| cat.is_warehouse_backed())
        .map(|(k, v)| (k.as_str(), v))
        .collect();

    match warehouse_cats.as_slice() {
        [] => Ok(None),
        [(alias, cat)] => {
            let ns = default_use
                .filter(|u| {
                    !u.contains('.') && !spec.catalogs.keys().any(|k| k.eq_ignore_ascii_case(u))
                })
                .unwrap_or("default")
                .to_owned();
            Ok(Some((*alias, *cat, ns)))
        }
        many => {
            let names: Vec<&str> = many.iter().map(|(k, _)| *k).collect();
            bail!(FlockError::new(format!(
                "Goosefile defines multiple warehouse catalogs ({}); set `[defaults].catalog = \"<alias>\"` (or `\"<alias>.<namespace>\"`) to select one",
                names.join(", ")
            )));
        }
    }
}

/// Resolves an `iceberg-s3` catalog and its referenced `[auth.*]` entry from a
/// parsed [`GoosefileSpec`] into [`S3CasCatalogConfig`] and optional static
/// credentials, using a caller-provided environment lookup for deterministic tests.
pub fn resolve_goosefile_s3_config_with_env(
    spec: &GoosefileSpec,
    base_dir: &Path,
    env_lookup: &impl Fn(&str) -> Option<String>,
) -> Result<Option<(S3CasCatalogConfig, Option<S3CasStaticCredentials>)>> {
    let Some((alias, cat, default_ns)) = select_goosefile_warehouse_catalog(spec)? else {
        return Ok(None);
    };
    let (uri, auth, namespace) = match cat {
        GoosefileCatalogSpec::IcebergS3 {
            uri,
            auth,
            namespace,
            ..
        } => (uri, auth, namespace.clone()),
        GoosefileCatalogSpec::Iceberg { uri, auth, .. } if uri.starts_with("s3://") => {
            (uri, auth, None)
        }
        _ => return Ok(None),
    };

    let ns = namespace
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or(default_ns);

    let mut cfg = S3CasCatalogConfig {
        warehouse: uri.trim().to_owned(),
        namespace: ns,
        catalog_alias: Some(alias.to_owned()),
        endpoint: None,
        region: None,
        path_style: None,
        access_key_env: None,
        secret_key_env: None,
        session_token_env: None,
    };
    let mut static_creds: Option<S3CasStaticCredentials> = None;

    if let Some(auth_name) = auth.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        let auth_spec = spec.auth.get(auth_name).ok_or_raise(|| {
            FlockError::new(format!(
                "Goosefile catalog `{alias}` references unknown auth `{auth_name}`"
            ))
        })?;
        match auth_spec {
            GoosefileAuthSpec::S3 {
                region,
                endpoint,
                url_style,
                access_key_id,
                secret_access_key,
                session_token,
                ..
            } => {
                cfg.region = region.clone();
                cfg.endpoint = endpoint.clone();
                cfg.path_style = parse_url_style(url_style.as_deref(), auth_name)?;

                let ak = access_key_id
                    .as_ref()
                    .map(|v| {
                        v.resolve_with_env(
                            base_dir,
                            &format!("`[auth.{auth_name}].access_key_id`"),
                            env_lookup,
                        )
                    })
                    .transpose()?;
                let sk = secret_access_key
                    .as_ref()
                    .map(|v| {
                        v.resolve_with_env(
                            base_dir,
                            &format!("`[auth.{auth_name}].secret_access_key`"),
                            env_lookup,
                        )
                    })
                    .transpose()?;
                let st = session_token
                    .as_ref()
                    .map(|v| {
                        v.resolve_with_env(
                            base_dir,
                            &format!("`[auth.{auth_name}].session_token`"),
                            env_lookup,
                        )
                    })
                    .transpose()?;

                if ak.is_some() || sk.is_some() || st.is_some() {
                    ensure!(
                        ak.is_some() && sk.is_some(),
                        FlockError::new(format!(
                            "Goosefile `[auth.{auth_name}]` must specify both `access_key_id` and `secret_access_key`"
                        ))
                    );
                    static_creds = Some(S3CasStaticCredentials {
                        access_key_id: ak,
                        secret_access_key: sk,
                        session_token: st,
                    });
                }
            }
            GoosefileAuthSpec::AwsChain {
                region, endpoint, ..
            } => {
                cfg.region = region.clone();
                cfg.endpoint = endpoint.clone();
            }
            other => {
                bail!(FlockError::new(format!(
                    "Goosefile catalog `{alias}` (`iceberg-s3`) requires `s3` or `aws_chain` auth, got `{}` in `[auth.{auth_name}]`",
                    other.kind_name()
                )));
            }
        }
    }

    Ok(Some((cfg, static_creds)))
}

/// Resolves an `iceberg-s3` catalog and its referenced `[auth.*]` entry from a
/// parsed [`GoosefileSpec`] using the process environment.
pub fn resolve_goosefile_s3_config(
    spec: &GoosefileSpec,
    base_dir: &Path,
) -> Result<Option<(S3CasCatalogConfig, Option<S3CasStaticCredentials>)>> {
    resolve_goosefile_s3_config_with_env(spec, base_dir, &|k| std::env::var(k).ok())
}

fn local_iceberg_tables_from_goosefile(
    spec: &GoosefileSpec,
    base_dir: &Path,
) -> BTreeMap<String, PathBuf> {
    let mut configured = BTreeMap::new();
    for (name, tbl) in &spec.tables {
        let is_iceberg = match tbl.format.as_ref() {
            Some(Value::String(s)) => s.eq_ignore_ascii_case("iceberg"),
            Some(Value::Object(map)) => map
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case("iceberg")),
            _ => false,
        };
        if is_iceberg
            && let Some(uri) = tbl.uri.first()
            && !is_remote_uri(uri)
        {
            configured.insert(name.clone(), resolve_local_uri(uri, base_dir));
        }
    }
    configured
}

/// Opens a [`WarehouseStore`] from a `Goosefile.toml` if it declares a
/// warehouse-backed catalog (`iceberg-s3`, `iceberg`, `directory`) or local
/// Iceberg `[tables.*]`, returning `Ok(None)` if the Goosefile declares none
/// (for example, a `[defaults]`-only Goosefile).
pub fn try_load_warehouse_store_from_goosefile(path: &Path) -> Result<Option<WarehouseStore>> {
    let spec = load_goosefile_spec(path)?;
    warehouse_from_spec(path, &spec)
}

pub fn warehouse_from_spec(path: &Path, spec: &GoosefileSpec) -> Result<Option<WarehouseStore>> {
    let base_dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    if spec.catalogs.values().any(is_iceberg) {
        return Ok(Some(WarehouseStore::Registry(Arc::new(
            CatalogRegistry::open(spec, base_dir)?,
        ))));
    }
    let Some((alias, cat, _default_ns)) = select_goosefile_warehouse_catalog(spec)? else {
        let configured_paths = local_iceberg_tables_from_goosefile(spec, base_dir);
        if configured_paths.is_empty() {
            return Ok(None);
        }
        let warehouse_root = configured_paths
            .values()
            .next()
            .and_then(|p| p.parent())
            .map(Path::to_path_buf);
        return Ok(Some(WarehouseStore::Local(WarehouseLayout {
            configured_paths,
            warehouse_root,
        })));
    };

    match cat {
        GoosefileCatalogSpec::IcebergS3 { .. } => {
            let (cfg, static_creds) = resolve_goosefile_s3_config(spec, base_dir)?
                .ok_or_raise(|| FlockError::new("expected iceberg-s3 catalog config"))?;
            let s3 = S3CasWarehouse::open_with_credentials(
                &cfg,
                &BTreeMap::new(),
                static_creds.as_ref(),
            )?;
            Ok(Some(WarehouseStore::S3Cas(Arc::new(s3))))
        }
        GoosefileCatalogSpec::Iceberg { uri, .. } | GoosefileCatalogSpec::Directory { uri, .. } => {
            ensure!(
                !is_remote_uri(uri),
                FlockError::new(format!(
                    "Goosefile catalog `{alias}` has remote URI `{uri}`; use `type = \"iceberg-s3\"` for serverless S3-CAS catalogs"
                ))
            );
            let root = resolve_local_uri(uri, base_dir);
            let configured_paths = local_iceberg_tables_from_goosefile(spec, base_dir);
            Ok(Some(WarehouseStore::Local(WarehouseLayout {
                configured_paths,
                warehouse_root: Some(root),
            })))
        }
        _ => Ok(None),
    }
}

/// Opens a [`WarehouseStore`] (`iceberg-s3` or local `iceberg`/`directory`)
/// directly from a `Goosefile.toml` workspace specification.
///
/// Fails with a descriptive error if the Goosefile declares no supported
/// warehouse catalog.
pub fn load_warehouse_store_from_goosefile(path: &Path) -> Result<WarehouseStore> {
    if let Some(store) = try_load_warehouse_store_from_goosefile(path)? {
        return Ok(store);
    }
    let spec = load_goosefile_spec(path)?;
    if spec
        .catalogs
        .values()
        .any(|c| matches!(c, GoosefileCatalogSpec::IcebergRest { .. }))
    {
        bail!(FlockError::new(format!(
            "Goosefile {} only declares `iceberg_rest` catalogs",
            path.display()
        )));
    }
    bail!(FlockError::new(format!(
        "Goosefile {} declares no supported warehouse catalog (`iceberg-s3`, `iceberg`, or `directory`)",
        path.display()
    )));
}

/// `[defaults]` or `[client]` section of a `config.toml` file.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(default)]
pub struct ClientConfigDefaults {
    pub connection: Option<String>,
}

/// Named Flock / GooseDB server connection entry under `[connections.<name>]`
/// (or GooseDB's `[connection.<name>]`).
#[derive(Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientConnectionSpec {
    /// Base HTTP URL of the Flock / GooseDB server (`url` or `endpoint`).
    #[serde(alias = "endpoint")]
    pub url: String,
    /// Optional inline bearer token.
    #[serde(default)]
    pub bearer_token: Option<String>,
    /// Optional environment variable name containing the bearer token.
    #[serde(default)]
    pub token_env: Option<String>,
    /// Optional file path containing the bearer token (resolved relative to `config.toml`).
    #[serde(default)]
    pub token_file: Option<PathBuf>,
    /// Optional request timeout in milliseconds.
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

impl fmt::Debug for ClientConnectionSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientConnectionSpec")
            .field("url", &self.url)
            .field("bearer_token", &self.bearer_token.as_ref().map(|_| "***"))
            .field("token_env", &self.token_env)
            .field("token_file", &self.token_file)
            .field("timeout_ms", &self.timeout_ms)
            .finish()
    }
}

/// Parsed GooseDB/GooseFlow `config.toml` configuration.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(default)]
pub struct ClientConfigSpec {
    pub defaults: ClientConfigDefaults,
    pub client: ClientConfigDefaults,
    pub connections: BTreeMap<String, ClientConnectionSpec>,
    pub connection: BTreeMap<String, ClientConnectionSpec>,
}

impl ClientConfigSpec {
    /// Returns the default connection name from `[defaults].connection` or `[client].connection`.
    pub fn default_connection(&self) -> Option<&str> {
        self.defaults
            .connection
            .as_deref()
            .or(self.client.connection.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// Looks up a named connection from `[connections.<name>]` or `[connection.<name>]`.
    pub fn get_connection(&self, name: &str) -> Option<&ClientConnectionSpec> {
        self.connections
            .get(name)
            .or_else(|| self.connection.get(name))
    }

    /// Returns all declared connection names in deterministic sorted order.
    pub fn connection_names(&self) -> Vec<&str> {
        let mut names: BTreeSet<&str> = self.connections.keys().map(String::as_str).collect();
        names.extend(self.connection.keys().map(String::as_str));
        names.into_iter().collect()
    }
}

/// Resolved Flock HTTP endpoint and authentication settings ready to construct
/// an [`HttpFlockClient`](crate::HttpFlockClient).
#[derive(Clone, PartialEq, Eq)]
pub struct ResolvedFlockConnection {
    pub endpoint: String,
    pub bearer_token: Option<String>,
    pub timeout_ms: Option<u64>,
    pub connection_name: Option<String>,
}

impl fmt::Debug for ResolvedFlockConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedFlockConnection")
            .field("endpoint", &self.endpoint)
            .field("bearer_token", &self.bearer_token.as_ref().map(|_| "***"))
            .field("timeout_ms", &self.timeout_ms)
            .field("connection_name", &self.connection_name)
            .finish()
    }
}

/// Inputs for resolving a Flock connection from CLI flags, `Goosefile.toml`,
/// and `config.toml`.
#[derive(Clone, Debug, Default)]
pub struct FlockConnectionRequest<'a> {
    pub explicit_endpoint: Option<&'a str>,
    pub explicit_connection: Option<&'a str>,
    pub goosefile_compute: Option<&'a str>,
    pub explicit_client_config: Option<&'a Path>,
    pub explicit_token_env: Option<&'a str>,
    pub explicit_timeout_ms: Option<u64>,
    pub allow_default_connection: bool,
}

/// Parses a `config.toml` document and validates connection invariants.
pub fn parse_client_config(text: &str) -> Result<ClientConfigSpec> {
    let trimmed = text.trim_start_matches('\u{feff}');
    let spec: ClientConfigSpec = toml::from_str(trimmed)
        .map_err(|err| toml_config_error("parsing config.toml configuration", trimmed, &err))?;
    for name in spec.connections.keys() {
        ensure!(
            !spec.connection.contains_key(name),
            FlockError::new(format!(
                "duplicate connection `{name}` declared in both `[connections.{name}]` and `[connection.{name}]`"
            ))
        );
    }
    for (name, conn) in spec.connections.iter().chain(spec.connection.iter()) {
        ensure!(
            !conn.url.trim().is_empty(),
            FlockError::new(format!(
                "connection `{name}` in config.toml has an empty `url`"
            ))
        );
        let auth_count = usize::from(conn.bearer_token.is_some())
            + usize::from(conn.token_env.is_some())
            + usize::from(conn.token_file.is_some());
        ensure!(
            auth_count <= 1,
            FlockError::new(format!(
                "connection `{name}` in config.toml specifies multiple credential sources; set at most one of `bearer_token`, `token_env`, or `token_file`"
            ))
        );
        if let Some(ms) = conn.timeout_ms {
            ensure!(
                ms > 0,
                FlockError::new(format!(
                    "connection `{name}` in config.toml has invalid `timeout_ms = 0`; must be > 0"
                ))
            );
        }
    }
    Ok(spec)
}

/// Reads and parses a `config.toml` configuration file from disk.
pub fn load_client_config(path: &Path) -> Result<ClientConfigSpec> {
    let raw = std::fs::read_to_string(path)
        .or_raise(|| FlockError::new(format!("reading client config {}", path.display())))?;
    parse_client_config(&raw)
        .or_raise(|| FlockError::new(format!("loading client config {}", path.display())))
}

/// Resolves the `config.toml` path using explicit path or environment variables:
/// `$GOOSE_CONFIG` >
/// `$XDG_CONFIG_HOME/goose/config.toml` > `$HOME/.config/goose/config.toml`.
pub fn resolve_client_config_path_with_env(
    explicit: Option<&Path>,
    goose_config_dir: Option<&str>,
    xdg_config_home: Option<&str>,
    home: Option<&str>,
) -> Option<PathBuf> {
    if let Some(path) = explicit {
        return Some(path.to_path_buf());
    }
    if let Some(dir) = goose_config_dir.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(PathBuf::from(dir));
    }
    if let Some(xdg) = xdg_config_home.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(PathBuf::from(xdg).join("goose").join("config.toml"));
    }
    home.map(str::trim).filter(|s| !s.is_empty()).map(|h| {
        PathBuf::from(h)
            .join(".config")
            .join("goose")
            .join("config.toml")
    })
}

/// Returns the default `config.toml` path for the current process environment.
pub fn default_client_config_path() -> Option<PathBuf> {
    let goose_dir = std::env::var("GOOSE_CONFIG").ok();
    let xdg = std::env::var("XDG_CONFIG_HOME").ok();
    let home = std::env::var("HOME").ok();
    resolve_client_config_path_with_env(None, goose_dir.as_deref(), xdg.as_deref(), home.as_deref())
}

fn read_non_empty_env_token(
    var: &str,
    env_lookup: &impl Fn(&str) -> Option<String>,
) -> Result<String> {
    let trimmed = var.trim();
    ensure!(
        !trimmed.is_empty(),
        FlockError::new("bearer token env var name cannot be empty")
    );
    let tok = env_lookup(trimmed)
        .ok_or_raise(|| FlockError::new(format!("reading bearer token from env `{trimmed}`")))?;
    ensure!(
        !tok.is_empty(),
        FlockError::new(format!("bearer token env `{trimmed}` is empty"))
    );
    Ok(tok)
}

fn resolve_connection_entry(
    name: &str,
    conn: &ClientConnectionSpec,
    config_path: &Path,
    explicit_token_env: Option<&str>,
    explicit_timeout_ms: Option<u64>,
    env_lookup: &impl Fn(&str) -> Option<String>,
) -> Result<ResolvedFlockConnection> {
    let bearer_token = if let Some(var) = explicit_token_env {
        Some(read_non_empty_env_token(var, env_lookup)?)
    } else if let Some(tok) = &conn.bearer_token {
        ensure!(
            !tok.is_empty(),
            FlockError::new(format!(
                "connection `{name}` in {} has an empty `bearer_token`",
                config_path.display()
            ))
        );
        Some(tok.clone())
    } else if let Some(var) = &conn.token_env {
        Some(read_non_empty_env_token(var, env_lookup)?)
    } else if let Some(rel) = &conn.token_file {
        let base_dir = config_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let full = if rel.is_absolute() {
            rel.clone()
        } else {
            base_dir.join(rel)
        };
        let raw = std::fs::read_to_string(&full).or_raise(|| {
            FlockError::new(format!(
                "reading bearer token file {} for connection `{name}`",
                full.display()
            ))
        })?;
        let trimmed = raw.trim_end_matches(['\r', '\n']);
        ensure!(
            !trimmed.is_empty(),
            FlockError::new(format!(
                "bearer token file {} for connection `{name}` is empty",
                full.display()
            ))
        );
        Some(trimmed.to_owned())
    } else {
        None
    };

    let timeout_ms = explicit_timeout_ms.or(conn.timeout_ms);
    if let Some(ms) = timeout_ms {
        ensure!(ms > 0, FlockError::new("--timeout-ms must be > 0"));
    }

    Ok(ResolvedFlockConnection {
        endpoint: conn.url.trim().to_owned(),
        bearer_token,
        timeout_ms,
        connection_name: Some(name.to_owned()),
    })
}

/// Resolves a Flock HTTP connection using explicit flags, `Goosefile.toml`
/// `[catalogs.<alias>].compute`, and `config.toml` defaults, with an injected
/// environment lookup for hermetic tests.
///
/// Precedence:
/// 1. Explicit `--endpoint` (highest; `--token-env` and `--timeout-ms` apply)
/// 2. Explicit `--connection <name>`
/// 3. Goosefile `[catalogs.<alias>].compute`
/// 4. `config.toml` `[defaults].connection` / `[client].connection` (when
///    `allow_default_connection` is true)
pub fn resolve_flock_connection_with_env(
    req: &FlockConnectionRequest<'_>,
    env_lookup: &impl Fn(&str) -> Option<String>,
) -> Result<Option<ResolvedFlockConnection>> {
    if let Some(ms) = req.explicit_timeout_ms {
        ensure!(ms > 0, FlockError::new("--timeout-ms must be > 0"));
    }

    // Validate explicit config path eagerly so missing/malformed files fail clearly.
    let explicit_cfg = match req.explicit_client_config {
        Some(path) => Some((path.to_path_buf(), load_client_config(path)?)),
        None => None,
    };

    let env = |key: &str| env_lookup(key).filter(|v| !v.trim().is_empty());
    let endpoint_env = env("GOOSE_ENDPOINT");
    let connection_env = env("GOOSE_CONNECTION");
    let token_for = |endpoint: &str, named: bool| -> Result<Option<String>> {
        if let Some(key) = req.explicit_token_env {
            return read_non_empty_env_token(key, env_lookup).map(Some);
        }
        if !endpoint_env.as_ref().map_or(!named, |e| {
            e.trim_end_matches('/') == endpoint.trim_end_matches('/')
        }) {
            return Ok(None);
        }
        if let Some(token) = env("GOOSE_TOKEN") {
            return Ok(Some(token));
        }
        if let Some(file) = env("GOOSE_TOKEN_FILE") {
            let token = std::fs::read_to_string(file)
                .or_raise(|| FlockError::new("reading GOOSE_TOKEN_FILE"))?;
            ensure!(
                !token.trim().is_empty(),
                FlockError::new("empty GOOSE_TOKEN_FILE")
            );
            return Ok(Some(token.trim().to_owned()));
        }
        Ok(None)
    };
    if let Some(endpoint) = req.explicit_endpoint.or_else(|| {
        if req.explicit_connection.is_none() {
            endpoint_env.as_deref()
        } else {
            None
        }
    }) {
        let trimmed = endpoint.trim();
        ensure!(
            !trimmed.is_empty(),
            FlockError::new("--endpoint URL cannot be empty")
        );
        let bearer_token = token_for(trimmed, false)?;
        return Ok(Some(ResolvedFlockConnection {
            endpoint: trimmed.to_owned(),
            bearer_token,
            timeout_ms: req.explicit_timeout_ms,
            connection_name: None,
        }));
    }

    let requested_name = req
        .explicit_connection
        .or(connection_env.as_deref())
        .or(req.goosefile_compute)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let loaded_cfg = if let Some(pair) = explicit_cfg {
        Some(pair)
    } else if requested_name.is_some() || req.allow_default_connection {
        let goose_dir = env("GOOSE_CONFIG");
        let xdg = env("XDG_CONFIG_HOME");
        let home = env("HOME");
        let path = resolve_client_config_path_with_env(
            None,
            goose_dir.as_deref(),
            xdg.as_deref(),
            home.as_deref(),
        );
        match path {
            Some(p) if p.exists() || goose_dir.is_some() => {
                Some((p.clone(), load_client_config(&p)?))
            }
            Some(p) if requested_name.is_some() => {
                let name = requested_name.unwrap_or_default();
                bail!(FlockError::new(format!(
                    "connection `{name}` requested, but client config {} does not exist (pass `GOOSE_CONFIG` or `--endpoint <url>`)",
                    p.display()
                )));
            }
            None if requested_name.is_some() => {
                let name = requested_name.unwrap_or_default();
                bail!(FlockError::new(format!(
                    "connection `{name}` requested, but no `config.toml` path could be resolved from `GOOSE_CONFIG`, `XDG_CONFIG_HOME`, or `HOME` (pass `GOOSE_CONFIG` or `--endpoint <url>`)"
                )));
            }
            _ => None,
        }
    } else {
        None
    };

    let Some((cfg_path, cfg)) = loaded_cfg else {
        return Ok(None);
    };

    let selected_name = if let Some(name) = requested_name {
        Some(name.to_owned())
    } else if req.allow_default_connection {
        cfg.default_connection().map(str::to_owned)
    } else {
        None
    };

    let Some(name) = selected_name else {
        return Ok(None);
    };

    let conn = cfg.get_connection(&name).ok_or_raise(|| {
        let available = cfg.connection_names();
        if available.is_empty() {
            FlockError::new(format!(
                "unknown connection `{name}` in {} (no connections are defined)",
                cfg_path.display()
            ))
        } else {
            FlockError::new(format!(
                "unknown connection `{name}` in {} (available: {})",
                cfg_path.display(),
                available.join(", ")
            ))
        }
    })?;

    if let Some(token) = token_for(&conn.url, true)? {
        return Ok(Some(ResolvedFlockConnection {
            endpoint: conn.url.clone(),
            bearer_token: Some(token),
            timeout_ms: req.explicit_timeout_ms.or(conn.timeout_ms),
            connection_name: Some(name),
        }));
    }
    resolve_connection_entry(
        &name,
        conn,
        &cfg_path,
        req.explicit_token_env,
        req.explicit_timeout_ms,
        env_lookup,
    )
    .map(Some)
}

/// Resolves a Flock HTTP connection using the process environment.
pub fn resolve_flock_connection(
    req: &FlockConnectionRequest<'_>,
) -> Result<Option<ResolvedFlockConnection>> {
    resolve_flock_connection_with_env(req, &|k| std::env::var(k).ok())
}

/// Opens a legacy `warehouse.json` manifest as either a local directory layout
/// or a serverless S3-CAS (`iceberg-s3`) catalog store.
///
/// Deprecated in favor of [`load_warehouse_store_from_goosefile`].
pub fn load_warehouse_store(cfg_path: &Path) -> Result<WarehouseStore> {
    let raw = std::fs::read(cfg_path)
        .or_raise(|| FlockError::new(format!("reading warehouse config {}", cfg_path.display())))?;
    let manifest: WarehouseManifest = serde_json::from_slice(&raw)
        .or_raise(|| FlockError::new("invalid warehouse configuration"))?;
    match manifest.catalog {
        WarehouseCatalogKind::RestS3 => {
            bail!(FlockError::new(format!(
                "warehouse {} uses `rest_s3` catalog; configure a `Goosefile` for Flock-side catalog resolution",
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
        WarehouseStore::Registry(_) | WarehouseStore::S3Cas(_) => bail!(FlockError::new(format!(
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
    active_schema(meta)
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
    advance_iceberg_watermark_metadata_with_uuids(
        table_dir,
        expected_snapshot_id,
        upstream_watermarks,
        root_cut,
        query_hash,
        &BTreeMap::new(),
    )
}

pub fn advance_iceberg_watermark_metadata_with_uuids(
    table_dir: &Path,
    expected_snapshot_id: i64,
    upstream_watermarks: &BTreeMap<String, i64>,
    root_cut: &BTreeMap<String, i64>,
    query_hash: &str,
    upstream_table_uuids: &BTreeMap<String, String>,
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
        .get("snapshots")
        .and_then(Value::as_array)
        .ok_or_raise(|| FlockError::new("Iceberg metadata missing `snapshots` array"))?;
    ensure!(
        snapshots
            .iter()
            .any(|s| s.get("snapshot-id").and_then(Value::as_i64) == Some(cur_snap_id)),
        FlockError::new(format!(
            "Iceberg metadata missing current snapshot {cur_snap_id}"
        ))
    );

    let root_obj = meta
        .as_object_mut()
        .ok_or_raise(|| FlockError::new("Iceberg metadata root is not a JSON object"))?;
    {
        // Keep historical snapshots immutable: record watermark lineage on table-level
        // `properties` anchored to `cur_snap_id` (matching S3-CAS `commit_table_lineage`).
        let props = root_obj
            .entry("properties")
            .or_insert_with(|| Value::Object(serde_json::Map::new()))
            .as_object_mut()
            .ok_or_raise(|| {
                FlockError::new("Iceberg metadata `properties` is not a JSON object")
            })?;
        props.insert(
            crate::s3_cas::LINEAGE_SNAPSHOT_ID_PROP.to_owned(),
            Value::String(cur_snap_id.to_string()),
        );
        props.insert(
            "gooseflow.upstream_watermarks".to_owned(),
            Value::String(format_root_cut(upstream_watermarks)),
        );
        props.insert(
            "gooseflow.root_cut".to_owned(),
            Value::String(format_root_cut(root_cut)),
        );
        if !query_hash.is_empty() {
            props.insert(
                "gooseflow.query_hash".to_owned(),
                Value::String(query_hash.to_owned()),
            );
        }
        if !upstream_table_uuids.is_empty() {
            props.insert(
                "gooseflow.upstream_table_uuids".to_owned(),
                Value::String(format_kv_strings(upstream_table_uuids)),
            );
        }
    }

    let next_ts = now_ms.max(prev_ts.saturating_add(1));
    root_obj.insert("last-updated-ms".to_owned(), Value::from(next_ts));
    let max_prev = root_obj
        .get("properties")
        .and_then(Value::as_object)
        .and_then(|p| p.get("write.metadata.previous-versions-max"))
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(100);
    let meta_log = root_obj
        .entry("metadata-log")
        .or_insert_with(|| Value::Array(Vec::new()));
    if let Some(arr) = meta_log.as_array_mut() {
        arr.push(serde_json::json!({
            "timestamp-ms": prev_ts,
            "metadata-file": prev_meta_uri,
        }));
        if max_prev == 0 {
            arr.clear();
        } else if arr.len() > max_prev {
            arr.drain(..arr.len() - max_prev);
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

fn is_iceberg(c: &GoosefileCatalogSpec) -> bool {
    matches!(
        c,
        GoosefileCatalogSpec::Iceberg { .. } | GoosefileCatalogSpec::IcebergS3 { .. }
    )
}

impl GoosefileSpec {
    pub fn qualify(&self, name: &str, write: bool) -> Result<String> {
        if !self.catalogs.values().any(is_iceberg) {
            if write {
                if let Some((_, tbl)) = self
                    .tables
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(name))
                {
                    ensure!(
                        !tbl.read_only,
                        FlockError::new(format!("table {name} is read_only"))
                    );
                } else {
                    let explicit_alias = name.split_once('.').map(|(a, _)| a);
                    if let Some(alias) = explicit_alias
                        && let Some((cat_alias, cat)) = self
                            .catalogs
                            .iter()
                            .find(|(a, _)| a.eq_ignore_ascii_case(alias))
                    {
                        ensure!(
                            !cat.read_only()
                                .or(self.defaults.read_only)
                                .unwrap_or_else(default_read_only),
                            FlockError::new(format!("catalog {cat_alias} is read_only for {name}"))
                        );
                    } else if let Some((cat_alias, cat, _)) =
                        select_goosefile_warehouse_catalog(self)?
                    {
                        ensure!(
                            !cat.read_only()
                                .or(self.defaults.read_only)
                                .unwrap_or_else(default_read_only),
                            FlockError::new(format!("catalog {cat_alias} is read_only for {name}"))
                        );
                    }
                }
            }
            return Ok(name.to_owned());
        }
        let parts: Vec<_> = name.split('.').collect();
        let (alias, ns, table) = match parts.as_slice() {
            [alias, ns @ .., t] if !ns.is_empty() => (*alias, ns.join("."), *t),
            [t] | [_, t] => {
                let (alias, c, mut ns) = select_goosefile_warehouse_catalog(self)?
                    .ok_or_raise(|| FlockError::new("missing default catalog"))?;
                if let GoosefileCatalogSpec::IcebergS3 {
                    namespace: Some(n), ..
                } = c
                {
                    ns = n.clone()
                }
                if parts.len() == 2 {
                    ns = parts[0].to_owned()
                }
                (alias, ns, *t)
            }
            _ => bail!(FlockError::new(format!("invalid table name {name}"))),
        };
        let (alias, c) = self
            .catalogs
            .iter()
            .find(|(a, c)| a.eq_ignore_ascii_case(alias) && is_iceberg(c))
            .ok_or_raise(|| FlockError::new(format!("unknown Iceberg catalog {alias}")))?;
        ensure!(
            !write
                || !c
                    .read_only()
                    .or(self.defaults.read_only)
                    .unwrap_or_else(default_read_only),
            FlockError::new(format!("catalog {alias} is read_only for {name}"))
        );
        Ok(format!("{alias}.{ns}.{table}"))
    }
    pub fn bind(
        &self,
        name: &mut String,
        sql: &mut String,
        sources: &mut [SourceReference],
        write: bool,
    ) -> Result<()> {
        *name = self.qualify(name, write)?;
        let mut rewrites = BTreeMap::new();
        for src in sources {
            let fqn = self.qualify(&src.table, false)?;
            if fqn != src.table {
                rewrites.insert(
                    src.table.clone(),
                    TableRewrite {
                        replacement: crate::sql_ast::quote_sql_relation(&fqn),
                        preserve_alias: false,
                    },
                );
                src.table = fqn;
            }
        }
        if !rewrites.is_empty() {
            *sql = rewrite_query_spans(sql, &parse_select_query(sql)?, &rewrites, None)
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct CatalogRegistry {
    catalogs: BTreeMap<String, (S3CasWarehouse, bool)>,
    default_alias: Option<String>,
}
impl CatalogRegistry {
    pub fn open(spec: &GoosefileSpec, base: &Path) -> Result<Self> {
        let mut catalogs = BTreeMap::new();
        for (alias, c) in &spec.catalogs {
            if !is_iceberg(c) {
                continue;
            }
            let mut single = spec.clone();
            single.catalogs.retain(|a, _| a == alias);
            if single
                .defaults
                .database
                .as_ref()
                .is_some_and(|s| s.split('.').next() != Some(alias))
            {
                single.defaults.database = None
            }
            let ns = select_goosefile_warehouse_catalog(&single)?
                .ok_or_raise(|| FlockError::new("missing warehouse"))?
                .2;
            let wh = match c {
                GoosefileCatalogSpec::Iceberg { uri, .. } if !is_remote_uri(uri) => {
                    S3CasWarehouse::local(&resolve_local_uri(uri, base), alias, &ns)?
                }
                _ => {
                    let (cfg, auth) = resolve_goosefile_s3_config(&single, base)?
                        .ok_or_raise(|| FlockError::new("invalid S3 catalog"))?;
                    S3CasWarehouse::open_with_credentials(&cfg, &BTreeMap::new(), auth.as_ref())?
                }
            };
            catalogs.insert(
                alias.clone(),
                (
                    wh,
                    c.read_only()
                        .or(spec.defaults.read_only)
                        .unwrap_or_else(default_read_only),
                ),
            );
        }
        Ok(Self {
            catalogs,
            default_alias: select_goosefile_warehouse_catalog(spec)
                .ok()
                .flatten()
                .map(|(a, _, _)| a.to_owned()),
        })
    }
    pub fn route(&self, name: &str, write: bool) -> Result<&S3CasWarehouse> {
        let alias = if name.matches('.').count() >= 2 {
            name.split('.').next()
        } else {
            self.default_alias.as_deref()
        }
        .ok_or_raise(|| FlockError::new("qualify the table with its catalog"))?;
        let (wh, ro) = self
            .catalogs
            .get(alias)
            .ok_or_raise(|| FlockError::new(format!("unknown catalog {alias}")))?;
        ensure!(
            !(write && *ro),
            FlockError::new(format!("{alias} is read_only"))
        );
        Ok(wh)
    }
}
