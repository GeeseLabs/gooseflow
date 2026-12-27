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

//! Bounded-memory in-place `MAINTAIN` small-file binpack and Puffin DV folding
//! over S3-CAS Iceberg tables, with untouched-manifest retention and zero-rework
//! concurrent OCC rebase.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Instant;

use arrow_array::Array;
use arrow_array::BinaryArray;
use arrow_array::BooleanArray;
use arrow_array::Date32Array;
use arrow_array::Decimal128Array;
use arrow_array::FixedSizeBinaryArray;
use arrow_array::Float32Array;
use arrow_array::Float64Array;
use arrow_array::Int32Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_array::Time64MicrosecondArray;
use arrow_array::TimestampMicrosecondArray;
use arrow_array::TimestampNanosecondArray;
use goose_iceberg_arrow::ParquetCompression;
use goose_iceberg_arrow::arrow_schema;
use goose_iceberg_arrow::lineage_fields;
use goose_iceberg_arrow::scan;
use goose_iceberg_arrow::write_data_file;
use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::check_managed_write;
use goose_iceberg_catalog::table_properties;
use goose_iceberg_spec::Entry;
use goose_iceberg_spec::Literal;
use goose_iceberg_spec::Snapshot;
use goose_iceberg_spec::Summary;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_spec::deletes;
use goose_iceberg_spec::diff::diff_snapshots;
use goose_iceberg_spec::location::object_key;
use goose_iceberg_spec::manifest;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;

use crate::error::FlockError;
use crate::error::OptionExt;
use crate::error::Result;
use crate::error::bail;
use crate::error::ensure;
use crate::maintain::verify_maintain_transition;
use crate::optimize::AutoOptimizePolicy;
use crate::optimize::HEALTH_DELETE_ROW_RATIO_PROP;
use crate::optimize::HEALTH_PUFFIN_DV_FILES_PROP;
use crate::optimize::HEALTH_SMALL_DATA_FILES_PROP;
use crate::optimize::HEALTH_UNCLUSTERED_BYTES_PROP;
use crate::optimize::SMALL_DATA_FILE_BYTES;
use crate::s3_cas::S3CasWarehouse;

const MAX_BATCH_FILES: usize = 64;
const DECOMPRESSION_HEADROOM_FACTOR: u64 = 4;
const RATIO_SCALE: u128 = 1_000_000;

/// Outcome of executing bounded-memory in-place `MAINTAIN` compaction on an S3-CAS table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum InPlaceCompactOutcome {
    NoOp,
    RequiresDelegation {
        reason: String,
    },
    Compacted {
        snapshot_id: i64,
        metadata_version: u64,
        replaced_data_files: usize,
        folded_delete_files: usize,
        output_data_files: usize,
        live_rows: u64,
        rebased_without_rescan: bool,
        retries: usize,
    },
}

type DeleteEntryKey = (u64, String, Option<u64>, Option<u64>);

static COMPACT_RUN_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_run_salt(table: &str, now_ms: i64) -> u64 {
    let seq = COMPACT_RUN_SEQ.fetch_add(1, Ordering::Relaxed);
    RandomState::new().hash_one((table, now_ms, seq))
}

fn sync_marker(salt: u64, attempt: usize, tag: u8) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[..8].copy_from_slice(&salt.to_le_bytes());
    out[8..15].copy_from_slice(&(attempt as u64).to_le_bytes()[..7]);
    out[15] = tag;
    out
}

fn sha256_hex16(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(16);
    for b in &digest[..8] {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn delete_key(e: &Entry) -> Result<DeleteEntryKey> {
    let key = object_key(&e.path)
        .map_err(|err| FlockError::new(format!("invalid delete path `{}`: {err:#}", e.path)))?;
    Ok((e.content, key, e.offset, e.length))
}

fn data_key(e: &Entry) -> Result<String> {
    Ok(object_key(&e.path)
        .map_err(|err| FlockError::new(format!("invalid data path `{}`: {err:#}", e.path)))?)
}

fn spec_supported_by_current_schema(table: &TableMetadata, spec_id: i32) -> bool {
    let active_ids: BTreeSet<i32> = table.fields().iter().map(|f| f.id).collect();
    let Some(specs) = table
        .json()
        .get("partition-specs")
        .and_then(Value::as_array)
    else {
        return false;
    };
    let Some(spec) = specs
        .iter()
        .find(|s| s.get("spec-id").and_then(Value::as_i64) == Some(i64::from(spec_id)))
    else {
        return false;
    };
    spec.get("fields")
        .and_then(Value::as_array)
        .is_some_and(|fields| {
            fields.iter().all(|f| {
                f.get("source-id")
                    .and_then(Value::as_i64)
                    .and_then(|id| i32::try_from(id).ok())
                    .is_some_and(|id| active_ids.contains(&id))
            })
        })
}

struct SelectedBatch {
    spec_id: i32,
    partition: BTreeMap<String, Literal>,
    data_files: Vec<Entry>,
    delete_files: Vec<Entry>,
    data_keys: BTreeSet<String>,
    delete_keys: BTreeSet<DeleteEntryKey>,
}

enum BatchPlan {
    NoOp,
    RequiresDelegation(String),
    Selected(SelectedBatch),
}

fn encode_literal_key(lit: &Literal) -> Vec<u8> {
    let mut out = Vec::new();
    match lit {
        Literal::Null => out.push(0),
        Literal::Boolean(b) => {
            out.push(1);
            out.push(u8::from(*b));
        }
        Literal::Int(v) => {
            out.push(2);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Literal::Date(v) => {
            out.push(3);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Literal::Long(v) => {
            out.push(4);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Literal::Time(v) => {
            out.push(5);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Literal::Timestamp(v) => {
            out.push(6);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Literal::TimestampNanos(v) => {
            out.push(7);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Literal::Float(v) => {
            out.push(8);
            let bits = if v.is_nan() {
                f32::NAN.to_bits()
            } else {
                v.to_bits()
            };
            out.extend_from_slice(&bits.to_le_bytes());
        }
        Literal::Double(v) => {
            out.push(9);
            let bits = if v.is_nan() {
                f64::NAN.to_bits()
            } else {
                v.to_bits()
            };
            out.extend_from_slice(&bits.to_le_bytes());
        }
        Literal::String(s) => {
            out.push(10);
            out.extend_from_slice(s.as_bytes());
        }
        Literal::Binary(b) => {
            out.push(11);
            out.extend_from_slice(b);
        }
        Literal::Fixed(b) => {
            out.push(12);
            out.extend_from_slice(b);
        }
        Literal::Uuid(u) => {
            out.push(13);
            out.extend_from_slice(u);
        }
        Literal::Decimal(d) => {
            out.push(14);
            out.extend_from_slice(&d.to_le_bytes());
        }
    }
    out
}

type PartitionGroupKey = (i32, Vec<(String, Vec<u8>)>);

struct HeadManifests {
    manifests: Vec<(manifest::ManifestFile, Vec<Entry>)>,
    entries: Vec<Entry>,
}

fn partition_group_key(spec_id: i32, partition: &BTreeMap<String, Literal>) -> PartitionGroupKey {
    let encoded = partition
        .iter()
        .map(|(k, v)| (k.clone(), encode_literal_key(v)))
        .collect();
    (spec_id, encoded)
}

enum LoadedHeadManifests {
    Loaded(HeadManifests, u64),
    ExceedsBudget(String),
}

fn load_head_manifests(
    store: &dyn CasObjectStore,
    table: &TableMetadata,
    head: &Snapshot,
    memory_budget_bytes: u64,
) -> Result<LoadedHeadManifests> {
    store
        .validate_object_path(&head.manifest_list)
        .map_err(|e| FlockError::new(format!("invalid manifest list path: {e:#}")))?;
    let list_bytes = store.get(&head.manifest_list).map_err(|e| {
        FlockError::new(format!(
            "reading manifest list `{}`: {e:#}",
            head.manifest_list
        ))
    })?;
    if (list_bytes.len() as u64) > memory_budget_bytes {
        return Ok(LoadedHeadManifests::ExceedsBudget(
            "snapshot manifest list exceeds in_place_memory_budget_bytes".to_owned(),
        ));
    }
    let prior_manifests = manifest::decode_list(head, &list_bytes)
        .map_err(|e| FlockError::new(format!("decoding manifest list: {e:#}")))?;
    let mut seen_paths = BTreeSet::new();
    let mut unique_paths = Vec::new();
    let mut manifest_bytes_total = list_bytes.len() as u64;
    for mf in &prior_manifests {
        store
            .validate_object_path(&mf.manifest_path)
            .map_err(|e| FlockError::new(format!("invalid manifest path: {e:#}")))?;
        if seen_paths.insert(mf.manifest_path.as_str()) {
            manifest_bytes_total = manifest_bytes_total.saturating_add(mf.manifest_length);
            unique_paths.push(mf.manifest_path.as_str());
        }
    }
    // Account for both raw Avro manifest buffers and decoded `Entry` records held in memory
    // before issuing the batch download.
    let estimated_manifest_mem = manifest_bytes_total.saturating_mul(2);
    if estimated_manifest_mem > memory_budget_bytes {
        return Ok(LoadedHeadManifests::ExceedsBudget(
            "snapshot manifests exceed in_place_memory_budget_bytes".to_owned(),
        ));
    }
    let fetched = if unique_paths.is_empty() {
        Vec::new()
    } else {
        store
            .get_many(&unique_paths)
            .map_err(|e| FlockError::new(format!("fetching snapshot manifests: {e:#}")))?
    };
    ensure!(
        fetched.len() == unique_paths.len(),
        FlockError::new("manifest batch fetch count mismatch")
    );
    let mut objects = BTreeMap::new();
    for (path, bytes) in unique_paths.into_iter().zip(fetched) {
        objects.insert(path.to_owned(), bytes);
    }
    for mf in &prior_manifests {
        let bytes = objects
            .get(&mf.manifest_path)
            .ok_or_raise(|| FlockError::new("missing fetched manifest"))?;
        ensure!(
            bytes.len() as u64 == mf.manifest_length,
            FlockError::new(format!("wrong manifest length for `{}`", mf.manifest_path))
        );
    }
    // Run full cross-manifest validation (duplicate live files/DVs, v3 first_row_id overlap,
    // list order, and `gooseflow.manifests-crc32`) over the single-pass fetched manifest map.
    let validated = manifest::decode_with_writers(table, head, &list_bytes, &objects)
        .map_err(|e| FlockError::new(format!("validating snapshot manifests: {e:#}")))?;
    for entry in &validated.entries {
        store
            .validate_object_path(&entry.path)
            .map_err(|e| FlockError::new(format!("invalid entry path: {e:#}")))?;
        if let Some(target) = &entry.reference {
            store
                .validate_object_path(target)
                .map_err(|e| FlockError::new(format!("invalid delete reference path: {e:#}")))?;
        }
    }
    let mut decoded_manifests = Vec::new();
    for mf in prior_manifests {
        if mf.added_files_count == 0 && mf.existing_files_count == 0 {
            continue;
        }
        let bytes = objects
            .get(&mf.manifest_path)
            .ok_or_raise(|| FlockError::new("missing fetched manifest"))?;
        let decoded = manifest::decode_manifest_one(table, head, &mf, bytes).map_err(|e| {
            FlockError::new(format!("decoding manifest `{}`: {e:#}", mf.manifest_path))
        })?;
        decoded_manifests.push((mf, decoded.entries));
    }
    Ok(LoadedHeadManifests::Loaded(
        HeadManifests {
            manifests: decoded_manifests,
            entries: validated.entries,
        },
        estimated_manifest_mem,
    ))
}

fn select_in_place_batch(
    table: &TableMetadata,
    live: &[Entry],
    budget_bytes: u64,
) -> Result<BatchPlan> {
    if live.iter().any(|e| e.content == 2) {
        return Ok(BatchPlan::RequiresDelegation(
            "equality deletes require compute delegation".to_owned(),
        ));
    }
    let mut deletes_by_target = BTreeMap::<String, Vec<&Entry>>::new();
    for del in live.iter().filter(|e| e.content == 1) {
        let Some(ref_path) = del.reference.as_deref() else {
            return Ok(BatchPlan::RequiresDelegation(
                "unscoped multi-file v2 position deletes require compute delegation".to_owned(),
            ));
        };
        let target_key = object_key(ref_path).map_err(|err| {
            FlockError::new(format!("invalid delete reference `{ref_path}`: {err:#}"))
        })?;
        deletes_by_target.entry(target_key).or_default().push(del);
    }

    let effective_budget = (budget_bytes / DECOMPRESSION_HEADROOM_FACTOR).max(1);
    type PartitionGroup<'a> = (
        i32,
        BTreeMap<String, Literal>,
        Vec<(bool, String, &'a Entry)>,
    );
    let mut groups: BTreeMap<PartitionGroupKey, PartitionGroup<'_>> = BTreeMap::new();
    let mut saw_non_parquet = false;
    let mut saw_dropped_spec = false;

    let has_applicable_delete = |file: &Entry, key: &str| -> bool {
        deletes_by_target
            .get(key)
            .is_some_and(|ds| ds.iter().any(|d| deletes::applies(file, d).unwrap_or(true)))
    };

    for file in live.iter().filter(|e| e.content == 0) {
        let key = data_key(file)?;
        let has_del = has_applicable_delete(file, &key);
        if file.size >= SMALL_DATA_FILE_BYTES && !has_del {
            continue;
        }
        if file
            .file_format
            .as_deref()
            .is_some_and(|fmt| !fmt.eq_ignore_ascii_case("PARQUET"))
        {
            saw_non_parquet = true;
            continue;
        }
        if !spec_supported_by_current_schema(table, file.spec_id) {
            saw_dropped_spec = true;
            continue;
        }
        let gkey = partition_group_key(file.spec_id, &file.partition);
        groups
            .entry(gkey)
            .or_insert_with(|| (file.spec_id, file.partition.clone(), Vec::new()))
            .2
            .push((!has_del, key, file));
    }

    let mut saw_over_budget = false;
    let mut best: Option<SelectedBatch> = None;
    for (_, (spec_id, partition, mut candidates)) in groups {
        candidates.sort_by(|(a_no_dv, _, a), (b_no_dv, _, b)| {
            (*a_no_dv, a.size, a.sequence, a.path.as_str()).cmp(&(
                *b_no_dv,
                b.size,
                b.sequence,
                b.path.as_str(),
            ))
        });
        let mut sel_data = Vec::new();
        let mut sel_deletes = Vec::new();
        let mut data_keys = BTreeSet::new();
        let mut delete_keys = BTreeSet::new();
        let mut seen_delete_paths = BTreeSet::<String>::new();
        let mut acc_bytes = 0u64;

        for (_, key, file) in candidates {
            if sel_data.len() >= MAX_BATCH_FILES {
                break;
            }
            let dels: Vec<&Entry> = deletes_by_target
                .get(&key)
                .into_iter()
                .flatten()
                .copied()
                .filter(|d| deletes::applies(file, d).unwrap_or(true))
                .collect();
            if dels
                .iter()
                .any(|d| !spec_supported_by_current_schema(table, d.spec_id))
            {
                saw_dropped_spec = true;
                continue;
            }
            let mut new_del_bytes = 0u64;
            let mut new_del_paths = Vec::new();
            for &d in &dels {
                let path_key = object_key(&d.path).map_err(|err| {
                    FlockError::new(format!("invalid delete path `{}`: {err:#}", d.path))
                })?;
                if !seen_delete_paths.contains(&path_key) && !new_del_paths.contains(&path_key) {
                    new_del_bytes = new_del_bytes.saturating_add(d.size);
                    new_del_paths.push(path_key);
                }
            }
            let need = file.size.saturating_add(new_del_bytes);
            if acc_bytes.saturating_add(need) > effective_budget {
                saw_over_budget = true;
                continue;
            }
            acc_bytes = acc_bytes.saturating_add(need);
            seen_delete_paths.extend(new_del_paths);
            data_keys.insert(key);
            sel_data.push(file.clone());
            for d in dels {
                let dk = delete_key(d)?;
                if delete_keys.insert(dk) {
                    sel_deletes.push(d.clone());
                }
            }
        }
        if sel_data.len() >= 2 || !sel_deletes.is_empty() {
            let candidate = SelectedBatch {
                spec_id,
                partition,
                data_files: sel_data,
                delete_files: sel_deletes,
                data_keys,
                delete_keys,
            };
            let better = best.as_ref().is_none_or(|prev| {
                (candidate.delete_files.len(), candidate.data_files.len())
                    > (prev.delete_files.len(), prev.data_files.len())
            });
            if better {
                best = Some(candidate);
            }
        }
    }

    match best {
        Some(batch) => Ok(BatchPlan::Selected(batch)),
        None if saw_non_parquet => Ok(BatchPlan::RequiresDelegation(
            "non-Parquet data files require compute delegation".to_owned(),
        )),
        None if saw_dropped_spec => Ok(BatchPlan::RequiresDelegation(
            "partition spec references dropped schema column; requires compute delegation"
                .to_owned(),
        )),
        None if saw_over_budget => Ok(BatchPlan::RequiresDelegation(
            "eligible compaction batch exceeds in_place_memory_budget_bytes".to_owned(),
        )),
        None => Ok(BatchPlan::NoOp),
    }
}

fn next_snapshot_id(meta: &TableMetadata, now_ms: i64) -> Result<i64> {
    let max_reserved = meta
        .snapshots()
        .values()
        .flat_map(|s| [Some(s.snapshot_id), s.parent_snapshot_id])
        .flatten()
        .max()
        .unwrap_or(0);
    let min_next = max_reserved
        .checked_add(1)
        .ok_or_raise(|| FlockError::new("snapshot-id space exhausted (i64::MAX)"))?;
    Ok(now_ms.max(min_next).max(1))
}

fn effective_gooseflow_lineage(
    metadata: &TableMetadata,
    head: &Snapshot,
) -> BTreeMap<String, String> {
    const KEYS: [&str; 4] = [
        "gooseflow.upstream_watermarks",
        "gooseflow.upstream_table_uuids",
        "gooseflow.root_cut",
        "gooseflow.query_hash",
    ];
    let mut out = BTreeMap::new();
    for key in KEYS {
        if let Some(val) = head.summary.get(key).filter(|v| !v.is_empty()) {
            out.insert(key.to_owned(), val.clone());
        }
    }
    if let Some(props) = metadata.json().get("properties").and_then(Value::as_object)
        && props
            .get(crate::s3_cas::LINEAGE_SNAPSHOT_ID_PROP)
            .and_then(Value::as_str)
            .and_then(|s| s.trim().parse::<i64>().ok())
            == Some(head.snapshot_id)
    {
        for key in KEYS {
            if let Some(val) = props
                .get(key)
                .and_then(Value::as_str)
                .filter(|v| !v.is_empty())
            {
                out.insert(key.to_owned(), val.to_owned());
            }
        }
    }
    if !out.contains_key("gooseflow.upstream_watermarks")
        || !out.contains_key("gooseflow.upstream_table_uuids")
        || !out.contains_key("gooseflow.query_hash")
    {
        let recovered = crate::loader::catalog_state_from_iceberg_metadata(metadata.json());
        if !out.contains_key("gooseflow.upstream_watermarks")
            && !recovered.upstream_watermarks.is_empty()
        {
            out.insert(
                "gooseflow.upstream_watermarks".to_owned(),
                crate::cascade::format_root_cut(&recovered.upstream_watermarks),
            );
        }
        if !out.contains_key("gooseflow.upstream_table_uuids")
            && !recovered.upstream_table_uuids.is_empty()
        {
            out.insert(
                "gooseflow.upstream_table_uuids".to_owned(),
                crate::loader::format_kv_strings(&recovered.upstream_table_uuids),
            );
        }
        if !out.contains_key("gooseflow.root_cut") && !recovered.root_cut.is_empty() {
            out.insert(
                "gooseflow.root_cut".to_owned(),
                crate::cascade::format_root_cut(&recovered.root_cut),
            );
        }
        if !out.contains_key("gooseflow.query_hash")
            && let Some(qh) = recovered.query_hash
        {
            out.insert("gooseflow.query_hash".to_owned(), qh);
        }
    }
    out
}

fn add_u256_mod(acc: &mut [u64; 4], digest: &[u8; 32]) {
    let mut carry = 0u128;
    for (i, limb) in acc.iter_mut().enumerate() {
        let o = i * 8;
        let d = u64::from_le_bytes([
            digest[o],
            digest[o + 1],
            digest[o + 2],
            digest[o + 3],
            digest[o + 4],
            digest[o + 5],
            digest[o + 6],
            digest[o + 7],
        ]);
        let sum = u128::from(*limb) + u128::from(d) + carry;
        *limb = sum as u64;
        carry = sum >> 64;
    }
}

struct MultisetRowDigest {
    hash: [u64; 4],
    value_counts: BTreeMap<i32, u64>,
    nan_counts: BTreeMap<i32, u64>,
}

/// Computes an order-independent 256-bit row multiset hash
/// (`sum(SHA-256(field_id, null_tag, canonical_bits)) mod 2^256`) preserving `-0.0`/`NaN`
/// bit patterns and v3 lineage columns, plus per-field `value_counts` and `nan_value_counts`.
fn multiset_row_hash_and_counts(
    fields: &[goose_iceberg_spec::Field],
    batches: &[RecordBatch],
) -> Result<MultisetRowDigest> {
    let mut acc = [0u64; 4];
    let mut value_counts: BTreeMap<i32, u64> = BTreeMap::new();
    let mut nan_counts: BTreeMap<i32, u64> = BTreeMap::new();
    for batch in batches {
        ensure!(
            batch.num_columns() == fields.len(),
            FlockError::new("compaction verification column count mismatch")
        );
        let n_rows = batch.num_rows();
        for (col_idx, field) in fields.iter().enumerate() {
            *value_counts.entry(field.id).or_default() += n_rows as u64;
            let col = batch.column(col_idx);
            if let Some(a) = col.as_any().downcast_ref::<Float32Array>() {
                let nans = (0..n_rows)
                    .filter(|&r| !a.is_null(r) && a.value(r).is_nan())
                    .count() as u64;
                *nan_counts.entry(field.id).or_default() += nans;
            } else if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
                let nans = (0..n_rows)
                    .filter(|&r| !a.is_null(r) && a.value(r).is_nan())
                    .count() as u64;
                *nan_counts.entry(field.id).or_default() += nans;
            }
        }
        for r in 0..n_rows {
            let mut hasher = Sha256::new();
            for (col_idx, field) in fields.iter().enumerate() {
                hasher.update(field.id.to_le_bytes());
                let col = batch.column(col_idx);
                if col.is_null(r) {
                    hasher.update([0u8]);
                    continue;
                }
                hasher.update([1u8]);
                if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
                    hasher.update(a.value(r).to_le_bytes());
                } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
                    hasher.update(a.value(r).to_le_bytes());
                } else if let Some(a) = col.as_any().downcast_ref::<Float32Array>() {
                    hasher.update(a.value(r).to_bits().to_le_bytes());
                } else if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
                    hasher.update(a.value(r).to_bits().to_le_bytes());
                } else if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
                    hasher.update([u8::from(a.value(r))]);
                } else if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
                    let b = a.value(r).as_bytes();
                    hasher.update((b.len() as u64).to_le_bytes());
                    hasher.update(b);
                } else if let Some(a) = col.as_any().downcast_ref::<BinaryArray>() {
                    let b = a.value(r);
                    hasher.update((b.len() as u64).to_le_bytes());
                    hasher.update(b);
                } else if let Some(a) = col.as_any().downcast_ref::<FixedSizeBinaryArray>() {
                    let b = a.value(r);
                    hasher.update((b.len() as u64).to_le_bytes());
                    hasher.update(b);
                } else if let Some(a) = col.as_any().downcast_ref::<Date32Array>() {
                    hasher.update(a.value(r).to_le_bytes());
                } else if let Some(a) = col.as_any().downcast_ref::<Time64MicrosecondArray>() {
                    hasher.update(a.value(r).to_le_bytes());
                } else if let Some(a) = col.as_any().downcast_ref::<TimestampMicrosecondArray>() {
                    hasher.update(a.value(r).to_le_bytes());
                } else if let Some(a) = col.as_any().downcast_ref::<TimestampNanosecondArray>() {
                    hasher.update(a.value(r).to_le_bytes());
                } else if let Some(a) = col.as_any().downcast_ref::<Decimal128Array>() {
                    hasher.update(a.value(r).to_le_bytes());
                } else {
                    bail!(FlockError::new(format!(
                        "unsupported Arrow type `{}` for in-place compaction row-hash verification",
                        col.data_type()
                    )));
                }
            }
            let digest: [u8; 32] = hasher.finalize().into();
            add_u256_mod(&mut acc, &digest);
        }
    }
    Ok(MultisetRowDigest {
        hash: acc,
        value_counts,
        nan_counts,
    })
}

fn build_replace_summary(
    metadata: &TableMetadata,
    prior_head: &Snapshot,
    live: &[Entry],
    removed_pos: u64,
) -> Summary {
    let mut total_records = 0u64;
    let mut total_files_size = 0u64;
    let mut total_pos_deletes = 0u64;
    let mut total_data_files = 0u64;
    let mut total_delete_files = 0u64;
    let mut small_data_files = 0u64;
    let mut non_puffin_delete_files = 0u64;
    let mut puffin_paths = BTreeSet::<&str>::new();

    for e in live {
        total_files_size = total_files_size.saturating_add(e.size);
        if e.content == 0 {
            total_data_files = total_data_files.saturating_add(1);
            total_records = total_records.saturating_add(e.count);
            if e.size < SMALL_DATA_FILE_BYTES {
                small_data_files = small_data_files.saturating_add(1);
            }
        } else if e.content == 1 {
            total_delete_files = total_delete_files.saturating_add(1);
            total_pos_deletes = total_pos_deletes.saturating_add(e.count);
            if e.length.is_some() {
                puffin_paths.insert(e.path.as_str());
            } else {
                non_puffin_delete_files = non_puffin_delete_files.saturating_add(1);
            }
        } else if e.content == 2 {
            total_delete_files = total_delete_files.saturating_add(1);
            non_puffin_delete_files = non_puffin_delete_files.saturating_add(1);
        }
    }
    let ratio_micros = if total_records == 0 || total_pos_deletes == 0 {
        0u32
    } else {
        let num = u128::from(total_pos_deletes)
            .saturating_mul(RATIO_SCALE)
            .saturating_add(u128::from(total_records) / 2);
        let scaled = num / u128::from(total_records);
        u32::try_from(scaled.min(RATIO_SCALE)).unwrap_or(RATIO_SCALE as u32)
    };
    let ratio_str = format!(
        "{}.{:06}",
        ratio_micros / 1_000_000,
        ratio_micros % 1_000_000
    );

    let mut summary = Summary::from([
        ("operation".to_owned(), "replace".to_owned()),
        ("total-records".to_owned(), total_records.to_string()),
        ("total-files-size".to_owned(), total_files_size.to_string()),
        ("total-data-files".to_owned(), total_data_files.to_string()),
        (
            "total-position-deletes".to_owned(),
            total_pos_deletes.to_string(),
        ),
        ("total-equality-deletes".to_owned(), "0".to_owned()),
        (
            "total-delete-files".to_owned(),
            total_delete_files.to_string(),
        ),
        (
            "removed-position-deletes".to_owned(),
            removed_pos.to_string(),
        ),
        (
            HEALTH_SMALL_DATA_FILES_PROP.to_owned(),
            small_data_files.to_string(),
        ),
        (HEALTH_DELETE_ROW_RATIO_PROP.to_owned(), ratio_str),
    ]);
    // Emit `goose.puffin_dv_files` only on v3 tables with zero non-Puffin delete files so legacy
    // v2 position/equality delete files (including on v2->v3 upgraded tables) are never masked.
    if metadata.format() >= 3 && non_puffin_delete_files == 0 {
        summary.insert(
            HEALTH_PUFFIN_DV_FILES_PROP.to_owned(),
            puffin_paths.len().to_string(),
        );
    }
    if let Some(unclustered) = prior_head.summary.get(HEALTH_UNCLUSTERED_BYTES_PROP) {
        summary.insert(
            HEALTH_UNCLUSTERED_BYTES_PROP.to_owned(),
            unclustered.clone(),
        );
    }
    for (k, v) in effective_gooseflow_lineage(metadata, prior_head) {
        summary.insert(k, v);
    }
    summary
}

struct PreparedOutput {
    base_snap_id: i64,
    base_format: u8,
    base_schema_id: i32,
    base_schema_json: Value,
    base_partition_specs_json: Value,
    base_selected_first_rows: BTreeMap<String, Option<u64>>,
    base_entries: Vec<Entry>,
    batch: SelectedBatch,
    output_entry_template: Option<Entry>,
    output_rows: u64,
}

fn can_reuse_prepared(
    prev: &PreparedOutput,
    current_meta: &TableMetadata,
    head_id: i64,
    cur_entries: &[Entry],
) -> bool {
    if prev.base_format != current_meta.format()
        || prev.base_schema_id != current_meta.schema_id()
        || prev.base_schema_json != current_meta.json()["schemas"]
        || prev.base_partition_specs_json != current_meta.json()["partition-specs"]
    {
        return false;
    }
    // Verify none of our selected files had their v3 first_row mutated (e.g. post-upgrade
    // allocation).
    let mut matched_selected = 0usize;
    for e in cur_entries.iter().filter(|e| e.content == 0) {
        let Ok(k) = data_key(e) else {
            return false;
        };
        if let Some(&expected_first_row) = prev.base_selected_first_rows.get(&k) {
            if e.first_row != expected_first_row {
                return false;
            }
            matched_selected += 1;
        }
    }
    if matched_selected != prev.base_selected_first_rows.len() {
        return false;
    }
    let Ok(diff) = diff_snapshots(
        current_meta,
        Some(prev.base_snap_id),
        &prev.base_entries,
        head_id,
        cur_entries,
    ) else {
        return false;
    };
    let deleted_data_conflict = diff
        .deleted_data_files
        .iter()
        .any(|e| data_key(e).map_or(true, |k| prev.batch.data_keys.contains(&k)));
    let added_del_conflict = diff.added_delete_files.iter().any(|d| {
        d.content == 2
            || d.reference
                .as_deref()
                .is_none_or(|r| object_key(r).map_or(true, |k| prev.batch.data_keys.contains(&k)))
    });
    let deleted_del_conflict = diff
        .deleted_delete_files
        .iter()
        .any(|d| delete_key(d).map_or(true, |k| prev.batch.delete_keys.contains(&k)));
    !deleted_data_conflict && !added_del_conflict && !deleted_del_conflict
}

/// Deletes uncommitted staged Parquet output on early exit unless disarmed after a
/// committed or durability-uncertain (`S3CasError::Uncertain`) CAS attempt.
struct PreparedCleanup<'a> {
    store: &'a dyn CasObjectStore,
    prepared: Option<PreparedOutput>,
    disarmed: bool,
}

impl<'a> PreparedCleanup<'a> {
    fn new(store: &'a dyn CasObjectStore) -> Self {
        Self {
            store,
            prepared: None,
            disarmed: false,
        }
    }

    fn discard(&mut self) {
        if let Some(prev) = self.prepared.take()
            && let Some(tmpl) = &prev.output_entry_template
        {
            let _ = self.store.delete(&tmpl.path);
        }
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for PreparedCleanup<'_> {
    fn drop(&mut self) {
        if !self.disarmed {
            self.discard();
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal manifest staging helper"
)]
fn stage_manifest(
    store: &dyn CasObjectStore,
    table: &TableMetadata,
    snap: &Snapshot,
    loc: &str,
    run_salt: u64,
    attempt: usize,
    tag: u8,
    suffix: &str,
    live: &[Entry],
    removed: &[Entry],
    staged_paths: &mut Vec<String>,
) -> Result<manifest::ManifestFile> {
    let (mut mf, bytes) = manifest::encode_manifest(
        table,
        snap,
        String::new(),
        live,
        removed,
        sync_marker(run_salt, attempt, tag),
    )
    .map_err(|e| FlockError::new(format!("encoding {suffix} manifest: {e:#}")))?;
    mf.manifest_path = format!(
        "{loc}/metadata/maintain-{}-{}-{run_salt:016x}-{attempt}-{}-{suffix}.avro",
        snap.snapshot_id,
        snap.sequence_number,
        sha256_hex16(&bytes),
    );
    store
        .put(&mf.manifest_path, &bytes)
        .map_err(|e| FlockError::new(format!("uploading {suffix} manifest: {e:#}")))?;
    staged_paths.push(mf.manifest_path.clone());
    Ok(mf)
}

impl S3CasWarehouse {
    /// Executes one bounded-memory in-place `MAINTAIN` small-file binpack / Puffin DV fold pass,
    /// retaining untouched manifests verbatim, enforcing [`verify_maintain_transition`], and
    /// rebasing cleanly across disjoint concurrent appends.
    pub fn compact_in_place_maintain(
        &self,
        table: &str,
        policy: &AutoOptimizePolicy,
        now_ms: i64,
        origin: Option<&WriteOrigin>,
        max_retries: usize,
    ) -> Result<InPlaceCompactOutcome> {
        self.compact_in_place_maintain_until(table, policy, now_ms, origin, max_retries, None)
    }

    /// Deadline-bounded variant of [`Self::compact_in_place_maintain`] that cleans up staged
    /// artifacts via `PreparedCleanup` if `deadline` elapses before committing.
    pub fn compact_in_place_maintain_until(
        &self,
        table: &str,
        policy: &AutoOptimizePolicy,
        now_ms: i64,
        origin: Option<&WriteOrigin>,
        max_retries: usize,
        deadline: Option<Instant>,
    ) -> Result<InPlaceCompactOutcome> {
        policy.validate()?;
        ensure!(
            now_ms >= 0,
            FlockError::new(format!("negative clock now_ms={now_ms}"))
        );
        let ident = self.resolve_ident(table)?;
        let default_origin = WriteOrigin::managed(MANAGED_BY_GOOSEFLOW);
        let write_origin = origin.unwrap_or(&default_origin);
        let options = CommitOptions::new().with_write_origin(write_origin.clone());
        let store = self.catalog().store();
        let run_salt = next_run_salt(table, now_ms);

        let mut prepared_guard = PreparedCleanup::new(store.as_ref());
        let mut rebased_without_rescan = false;

        for attempt in 0..=max_retries {
            if deadline.is_some_and(|dl| Instant::now() >= dl) {
                bail!(FlockError::new(format!(
                    "in-place MAINTAIN compaction deadline expired for `{table}` ({ident})"
                )));
            }
            let loaded = self.catalog().load_table(&ident).map_err(|e| {
                FlockError::new(format!(
                    "loading iceberg-s3 table `{table}` ({ident}) for compaction: {e:#}"
                ))
            })?;
            check_managed_write(table, &table_properties(&loaded.metadata), write_origin)
                .map_err(|e| FlockError::new(format!("MAINTAIN ownership check failed: {e}")))?;
            let Some(head) = loaded.metadata.current() else {
                return Ok(InPlaceCompactOutcome::NoOp);
            };
            if !head.summary.contains_key("total-records") {
                return Ok(InPlaceCompactOutcome::RequiresDelegation {
                    reason: "head snapshot omitted `total-records`; requires compute delegation"
                        .to_owned(),
                });
            }
            let (
                HeadManifests {
                    manifests: head_manifests,
                    entries: cur_entries,
                },
                manifest_mem_bytes,
            ) = match load_head_manifests(
                store.as_ref(),
                &loaded.metadata,
                head,
                policy.in_place_memory_budget_bytes,
            )? {
                LoadedHeadManifests::Loaded(hm, mem) => (hm, mem),
                LoadedHeadManifests::ExceedsBudget(reason) => {
                    return Ok(InPlaceCompactOutcome::RequiresDelegation { reason });
                }
            };

            if let Some(prev) = &prepared_guard.prepared {
                if can_reuse_prepared(prev, &loaded.metadata, head.snapshot_id, &cur_entries) {
                    rebased_without_rescan = true;
                } else {
                    prepared_guard.discard();
                    rebased_without_rescan = false;
                }
            }

            if prepared_guard.prepared.is_none() {
                if arrow_schema(loaded.metadata.fields()).is_err() {
                    return Ok(InPlaceCompactOutcome::RequiresDelegation {
                        reason: "schema contains nested/complex types requiring compute delegation"
                            .to_owned(),
                    });
                }
                let prior_has_total = head.summary.contains_key("total-records");
                let prior_del_files: u64 = head
                    .summary
                    .get("total-delete-files")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                let prior_has_del_counts = head.summary.contains_key("total-position-deletes")
                    || head.summary.contains_key("total-equality-deletes");
                if !prior_has_total || (prior_del_files > 0 && !prior_has_del_counts) {
                    return Ok(InPlaceCompactOutcome::RequiresDelegation {
                        reason:
                            "prior snapshot summary omits required MAINTAIN row/delete counters"
                                .to_owned(),
                    });
                }
                let batch_budget = policy
                    .in_place_memory_budget_bytes
                    .saturating_sub(manifest_mem_bytes);
                let batch =
                    match select_in_place_batch(&loaded.metadata, &cur_entries, batch_budget)? {
                        BatchPlan::NoOp => return Ok(InPlaceCompactOutcome::NoOp),
                        BatchPlan::RequiresDelegation(reason) => {
                            return Ok(InPlaceCompactOutcome::RequiresDelegation { reason });
                        }
                        BatchPlan::Selected(b) => b,
                    };
                if loaded.metadata.format() == 3
                    && batch.data_files.iter().any(|f| f.first_row.is_none())
                {
                    return Ok(InPlaceCompactOutcome::RequiresDelegation {
                        reason: "v3 pre-upgrade data file without first_row_id requires compute delegation"
                            .to_owned(),
                    });
                }

                let mut scan_fields = loaded.metadata.fields().to_vec();
                if loaded.metadata.format() == 3 {
                    scan_fields.extend(lineage_fields());
                }
                let mut scan_entries = batch.data_files.clone();
                scan_entries.extend(batch.delete_files.iter().cloned());
                let batches = scan(&loaded.metadata, &scan_entries, &scan_fields, |p| {
                    Ok(store.get(p)?.into())
                })
                .map_err(|e| {
                    FlockError::new(format!("scanning batch for in-place compaction: {e:#}"))
                })?;

                let input_rows: u64 = batch
                    .data_files
                    .iter()
                    .fold(0u64, |acc, f| acc.saturating_add(f.count));
                let removed_pos: u64 = batch
                    .delete_files
                    .iter()
                    .fold(0u64, |acc, d| acc.saturating_add(d.count));
                let output_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
                if input_rows.checked_sub(removed_pos) != Some(output_rows) {
                    return Ok(InPlaceCompactOutcome::RequiresDelegation {
                        reason:
                            "overlapping or superseded position deletes require compute delegation"
                                .to_owned(),
                    });
                }

                let loc = loaded.metadata.json()["location"]
                    .as_str()
                    .ok_or_raise(|| FlockError::new("missing table location"))?
                    .trim_end_matches('/');

                let output_entry_template = if output_rows > 0 {
                    let input_digest = multiset_row_hash_and_counts(&scan_fields, &batches)?;
                    let written = write_data_file(&scan_fields, &batches, ParquetCompression::Zstd)
                        .map_err(|e| {
                            FlockError::new(format!("writing compacted Parquet file: {e:#}"))
                        })?;
                    let hash = sha256_hex16(&written.bytes);
                    let out_path = format!(
                        "{loc}/data/maintain-{now_ms}-{run_salt:016x}-{attempt}-{hash}.parquet"
                    );
                    // Use sentinel `u64::MAX` for v3 `first_row`/`sequence` on the probe entry
                    // so `scan` fails closed if any compacted row accidentally omitted physical
                    // `_row_id` or `_last_updated_sequence_number`.
                    let probe_entry = Entry {
                        content: 0,
                        path: out_path.clone(),
                        size: written.file_size_in_bytes,
                        count: written.record_count,
                        sequence: if loaded.metadata.format() == 3 {
                            u64::MAX
                        } else {
                            0
                        },
                        file_sequence: 0,
                        first_row: (loaded.metadata.format() == 3).then_some(u64::MAX),
                        spec_id: batch.spec_id,
                        partition: batch.partition.clone(),
                        ..Entry::default()
                    };
                    let reread = scan(&loaded.metadata, &[probe_entry], &scan_fields, |_| {
                        Ok(written.bytes.clone().into())
                    })
                    .map_err(|e| {
                        FlockError::new(format!(
                            "re-reading compacted Parquet for multiset verification: {e:#}"
                        ))
                    })?;
                    let output_digest = multiset_row_hash_and_counts(&scan_fields, &reread)?;
                    ensure!(
                        output_digest.hash == input_digest.hash,
                        FlockError::new(
                            "in-place compaction row multiset hash mismatch before upload"
                        )
                    );
                    if deadline.is_some_and(|dl| Instant::now() >= dl) {
                        bail!(FlockError::new(format!(
                            "in-place MAINTAIN compaction deadline expired before data upload for `{table}` ({ident})"
                        )));
                    }
                    store.put(&out_path, &written.bytes).map_err(|e| {
                        FlockError::new(format!("uploading compacted Parquet `{out_path}`: {e:#}"))
                    })?;
                    let schema_ids: BTreeSet<i32> =
                        loaded.metadata.fields().iter().map(|f| f.id).collect();
                    let mut stats = manifest::ColumnStats::default();
                    for (id, n) in input_digest.value_counts {
                        if schema_ids.contains(&id) {
                            stats.value_counts.insert(id, n);
                        }
                    }
                    for (id, n) in written.null_value_counts {
                        if schema_ids.contains(&id) {
                            stats.null_value_counts.insert(id, n);
                        }
                    }
                    for (id, n) in input_digest.nan_counts {
                        if schema_ids.contains(&id) {
                            stats.nan_value_counts.insert(id, n);
                        }
                    }
                    for (id, v) in written.lower_bounds {
                        if schema_ids.contains(&id) {
                            stats.lower_bounds.insert(id, v);
                        }
                    }
                    for (id, v) in written.upper_bounds {
                        if schema_ids.contains(&id) {
                            stats.upper_bounds.insert(id, v);
                        }
                    }
                    Some(Entry {
                        content: 0,
                        path: out_path,
                        size: written.file_size_in_bytes,
                        count: written.record_count,
                        spec_id: batch.spec_id,
                        partition: batch.partition.clone(),
                        stats,
                        ..Entry::default()
                    })
                } else {
                    None
                };

                let mut base_selected_first_rows = BTreeMap::new();
                for f in &batch.data_files {
                    base_selected_first_rows.insert(data_key(f)?, f.first_row);
                }
                prepared_guard.prepared = Some(PreparedOutput {
                    base_snap_id: head.snapshot_id,
                    base_format: loaded.metadata.format(),
                    base_schema_id: loaded.metadata.schema_id(),
                    base_schema_json: loaded.metadata.json()["schemas"].clone(),
                    base_partition_specs_json: loaded.metadata.json()["partition-specs"].clone(),
                    base_selected_first_rows,
                    base_entries: cur_entries.clone(),
                    batch,
                    output_entry_template,
                    output_rows,
                });
            }

            let prep = prepared_guard
                .prepared
                .as_ref()
                .expect("prepared output initialized");
            let new_snap_id = next_snapshot_id(&loaded.metadata, now_ms)?;
            let next_seq = loaded.metadata.json()["last-sequence-number"]
                .as_u64()
                .and_then(|n| n.checked_add(1))
                .ok_or_raise(|| FlockError::new("sequence number overflow"))?;
            let loc = loaded.metadata.json()["location"]
                .as_str()
                .ok_or_raise(|| FlockError::new("missing table location"))?
                .trim_end_matches('/');
            let prev_updated = loaded.metadata.json()["last-updated-ms"]
                .as_i64()
                .unwrap_or(0);

            let mut all_new_live = Vec::new();
            for e in &cur_entries {
                if e.content == 0 {
                    if !prep.batch.data_keys.contains(&data_key(e)?) {
                        all_new_live.push(e.clone());
                    }
                } else if e.content == 1 && !prep.batch.delete_keys.contains(&delete_key(e)?) {
                    all_new_live.push(e.clone());
                }
            }
            let max_data_seq = prep
                .batch
                .data_files
                .iter()
                .map(|f| f.sequence)
                .max()
                .unwrap_or(next_seq);
            let added_entry = prep.output_entry_template.as_ref().map(|tmpl| {
                let mut entry = tmpl.clone();
                entry.snapshot = new_snap_id;
                entry.sequence = max_data_seq;
                entry.file_sequence = next_seq;
                entry
            });
            if let Some(ref e) = added_entry {
                all_new_live.push(e.clone());
            }
            let output_data_files = usize::from(added_entry.is_some());
            let removed_pos: u64 = prep
                .batch
                .delete_files
                .iter()
                .fold(0u64, |acc, d| acc.saturating_add(d.count));
            let summary = build_replace_summary(&loaded.metadata, head, &all_new_live, removed_pos);
            let mut snap = Snapshot {
                snapshot_id: new_snap_id,
                parent_snapshot_id: Some(head.snapshot_id),
                sequence_number: next_seq,
                timestamp_ms: now_ms
                    .max(head.timestamp_ms.saturating_add(1))
                    .max(prev_updated),
                manifest_list: String::new(),
                summary,
                schema_id: Some(loaded.metadata.schema_id()),
                first_row_id: None,
                added_rows: None,
            };

            // Retain untouched prior manifests verbatim (preserving historical partition specs
            // and avoiding O(table_rows) next-row-id churn); reuse the manifests already decoded
            // in `load_head_manifests` without re-fetching from object storage.
            let mut staged_paths = Vec::new();
            let stage_result: Result<TableMetadata> = (|| {
                if deadline.is_some_and(|dl| Instant::now() >= dl) {
                    bail!(FlockError::new(format!(
                        "in-place MAINTAIN compaction deadline expired before staging manifests for `{table}` ({ident})"
                    )));
                }
                let mut retained_manifests = Vec::new();
                let mut alloc_manifests = Vec::new();
                let mut touched_data_by_spec = BTreeMap::<i32, (Vec<Entry>, Vec<Entry>)>::new();
                let mut touched_del_by_spec = BTreeMap::<i32, (Vec<Entry>, Vec<Entry>)>::new();

                for (mf, mf_entries) in head_manifests {
                    if mf.content == 0 {
                        let mut touched = false;
                        for e in &mf_entries {
                            if prep.batch.data_keys.contains(&data_key(e)?) {
                                touched = true;
                                break;
                            }
                        }
                        if !touched {
                            if loaded.metadata.format() == 3 && mf.first_row_id.is_none() {
                                alloc_manifests.push(mf);
                            } else {
                                retained_manifests.push(mf);
                            }
                        } else {
                            let slot = touched_data_by_spec
                                .entry(mf.partition_spec_id)
                                .or_default();
                            for e in mf_entries {
                                if prep.batch.data_keys.contains(&data_key(&e)?) {
                                    slot.1.push(e);
                                } else {
                                    slot.0.push(e);
                                }
                            }
                        }
                    } else {
                        let mut touched = false;
                        for e in &mf_entries {
                            if prep.batch.delete_keys.contains(&delete_key(e)?) {
                                touched = true;
                                break;
                            }
                        }
                        if !touched {
                            retained_manifests.push(mf);
                        } else {
                            let slot = touched_del_by_spec.entry(mf.partition_spec_id).or_default();
                            for e in mf_entries {
                                if prep.batch.delete_keys.contains(&delete_key(&e)?) {
                                    slot.1.push(e);
                                } else {
                                    slot.0.push(e);
                                }
                            }
                        }
                    }
                }

                let mut fixed_existing_manifests = Vec::new();
                let mut delete_manifests = Vec::new();
                // Dedicated manifest for the newly compacted ADDED file so allocate_list reserves
                // ONLY output_rows.
                if let Some(entry) = added_entry {
                    let mf = stage_manifest(
                        store.as_ref(),
                        &loaded.metadata,
                        &snap,
                        loc,
                        run_salt,
                        attempt,
                        0x11,
                        "add",
                        &[entry],
                        &[],
                        &mut staged_paths,
                    )?;
                    alloc_manifests.push(mf);
                }

                for (idx, (spec_id, (live_spec, rem_spec))) in
                    touched_data_by_spec.into_iter().enumerate()
                {
                    let mf = stage_manifest(
                        store.as_ref(),
                        &loaded.metadata,
                        &snap,
                        loc,
                        run_salt,
                        attempt,
                        0x40u8.wrapping_add(idx as u8),
                        &format!("ds{spec_id}"),
                        &live_spec,
                        &rem_spec,
                        &mut staged_paths,
                    )?;
                    if loaded.metadata.format() == 3
                        && live_spec.iter().all(|e| e.first_row.is_some())
                    {
                        fixed_existing_manifests.push(mf);
                    } else {
                        alloc_manifests.push(mf);
                    }
                }

                for (idx, (spec_id, (live_spec, rem_spec))) in
                    touched_del_by_spec.into_iter().enumerate()
                {
                    let mf = stage_manifest(
                        store.as_ref(),
                        &loaded.metadata,
                        &snap,
                        loc,
                        run_salt,
                        attempt,
                        0x80u8.wrapping_add(idx as u8),
                        &format!("ps{spec_id}"),
                        &live_spec,
                        &rem_spec,
                        &mut staged_paths,
                    )?;
                    delete_manifests.push(mf);
                }

                manifest::allocate_list(&loaded.metadata, &mut snap, &mut alloc_manifests)
                    .map_err(|e| FlockError::new(format!("allocating v3 manifest list: {e:#}")))?;
                if loaded.metadata.format() == 3 {
                    let range_end = snap
                        .first_row_id
                        .zip(snap.added_rows)
                        .and_then(|(s, a)| s.checked_add(a))
                        .or_else(|| loaded.metadata.next_row_id());
                    for mf in &mut fixed_existing_manifests {
                        mf.first_row_id = range_end;
                    }
                }

                let mut final_list = retained_manifests;
                final_list.extend(alloc_manifests);
                final_list.extend(fixed_existing_manifests);
                final_list.extend(delete_manifests);

                let list_bytes =
                    manifest::encode_list(&snap, &final_list, sync_marker(run_salt, attempt, 0x33))
                        .map_err(|e| FlockError::new(format!("encoding manifest list: {e:#}")))?;
                snap.manifest_list = format!(
                    "{loc}/metadata/maintain-{new_snap_id}-{next_seq}-{run_salt:016x}-{attempt}-{}.avro",
                    sha256_hex16(&list_bytes)
                );
                store
                    .put(&snap.manifest_list, &list_bytes)
                    .map_err(|e| FlockError::new(format!("uploading manifest list: {e:#}")))?;
                staged_paths.push(snap.manifest_list.clone());

                let next_meta = loaded
                    .metadata
                    .with_snapshot(&snap)
                    .map_err(|e| FlockError::new(format!("building replace metadata: {e:#}")))?;
                verify_maintain_transition(&loaded.metadata, &next_meta)?;
                Ok(next_meta)
            })();

            let next_meta = match stage_result {
                Ok(m) => m,
                Err(err) => {
                    for p in &staged_paths {
                        let _ = store.delete(p);
                    }
                    return Err(err);
                }
            };
            if deadline.is_some_and(|dl| Instant::now() >= dl) {
                for p in &staged_paths {
                    let _ = store.delete(p);
                }
                bail!(FlockError::new(format!(
                    "in-place MAINTAIN compaction deadline expired before commit for `{table}` ({ident})"
                )));
            }

            let replaced_data_files = prep.batch.data_files.len();
            let folded_delete_files = prep.batch.delete_files.len();
            let live_rows = prep.output_rows;
            match self
                .catalog()
                .commit_table_from_loaded(&ident, &loaded, &next_meta, &options)
            {
                Ok(committed) => {
                    prepared_guard.disarm();
                    return Ok(InPlaceCompactOutcome::Compacted {
                        snapshot_id: new_snap_id,
                        metadata_version: committed.pointer.metadata_version,
                        replaced_data_files,
                        folded_delete_files,
                        output_data_files,
                        live_rows,
                        rebased_without_rescan,
                        retries: attempt,
                    });
                }
                Err(S3CasError::CommitConflict { .. }) => {
                    for p in &staged_paths {
                        let _ = store.delete(p);
                    }
                    continue;
                }
                Err(err @ S3CasError::Uncertain(_)) => {
                    // Durability is uncertain: S3 may have already committed the pointer swap.
                    // Never delete staged manifests, manifest list, or compacted Parquet!
                    prepared_guard.disarm();
                    bail!(FlockError::new(format!(
                        "committing in-place MAINTAIN compaction for `{table}` ({ident}): {err}"
                    )));
                }
                Err(err) => {
                    for p in &staged_paths {
                        let _ = store.delete(p);
                    }
                    bail!(FlockError::new(format!(
                        "committing in-place MAINTAIN compaction for `{table}` ({ident}): {err}"
                    )));
                }
            }
        }
        bail!(FlockError::new(format!(
            "in-place MAINTAIN compaction for `{table}` ({ident}) exceeded {max_retries} OCC retries"
        )))
    }
}
