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

//! Externalized CAS JSON operator control records (`pause`, `resume`, `recompute`)
//! stored under `<state_root>/control/<percent-encoded-table>.json`.
//!
//! Keeping mutable operator interventions out of business table `TableMetadata.properties`
//! prevents `vNNNN.metadata.json` churn and eliminates OCC conflicts with concurrent
//! `OPTIMIZE` / `MAINTAIN` compactions while preserving a read-only fallback to legacy
//! `gooseflow.paused`, `gooseflow.pause_reason`, and `gooseflow.recompute_after_snapshot`
//! properties during rolling upgrades.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;

use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::ConditionalWrite;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::VersionedObject;
use percent_encoding::NON_ALPHANUMERIC;
use percent_encoding::utf8_percent_encode;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;

use crate::cascade::TableCatalogState;
use crate::controller::current_utc_ms;
use crate::error::FlockError;
use crate::error::Result;
use crate::error::ResultExt;
use crate::error::bail;
use crate::error::ensure;
use crate::loader::GoosefileAuthSpec;
use crate::loader::GoosefileSpec;
use crate::loader::is_remote_uri;
use crate::loader::resolve_goosefile_s3_config;
use crate::loader::resolve_local_uri;
use crate::loader::resolve_s3_auth_spec;
use crate::local_cas::LocalStore;
use crate::s3_cas::S3CasCatalogConfig;
use crate::s3_cas::canonicalize_local_path;
use crate::s3_cas::open_s3_cas_object_store;

const CAS_RETRY_BUDGET: usize = 8;

/// RFC 3986 unreserved character escape set for `<percent-encoded-table>.json`.
const CONTROL_TABLE_ESCAPE: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

const fn default_control_schema_version() -> u32 {
    1
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// Bijective, path-safe percent-encoding for a canonical table identifier under
/// `<state_root>/control/<percent-encoded-table>.json`.
pub fn encode_control_table_name(canonical_table: &str) -> Result<String> {
    let trimmed = canonical_table.trim();
    ensure!(
        !trimmed.is_empty(),
        FlockError::new("control state table identifier cannot be empty")
    );
    let mut encoded = utf8_percent_encode(trimmed, CONTROL_TABLE_ESCAPE).to_string();
    // Prevent leading `.` so local filesystem CAS stores never treat the file as a hidden lockfile.
    if let Some(rest) = encoded.strip_prefix('.') {
        encoded = format!("%2E{rest}");
    }
    Ok(encoded)
}

/// Formats `<state_root>/control/<percent-encoded-table>.json`.
pub fn control_record_key(state_root: &str, canonical_table: &str) -> Result<String> {
    let root = state_root.trim().trim_end_matches('/');
    ensure!(
        !root.is_empty(),
        FlockError::new("control state root URI cannot be empty")
    );
    let encoded = encode_control_table_name(canonical_table)?;
    Ok(format!("{root}/control/{encoded}.json"))
}

/// Mutable operator control record persisted atomically via [`CasObjectStore`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableControlRecord {
    #[serde(default = "default_control_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub paused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_reason: Option<String>,
    /// One-shot full recompute marker anchored to the snapshot ID observed when
    /// `gooseflow recompute` was issued (`0` when issued prior to initial materialization).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recompute_after_snapshot: Option<i64>,
    /// Retains an explicit record when legacy `TableMetadata.properties` still holds
    /// `gooseflow.paused` or `gooseflow.recompute_after_snapshot`, ensuring `resume`
    /// and fulfilled `recompute` shadow stale legacy properties without mutating
    /// business table `metadata.json`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub legacy_override: bool,
    #[serde(default)]
    pub updated_utc_ms: i64,
}

impl Default for TableControlRecord {
    fn default() -> Self {
        Self {
            schema_version: default_control_schema_version(),
            paused: false,
            pause_reason: None,
            recompute_after_snapshot: None,
            legacy_override: false,
            updated_utc_ms: 0,
        }
    }
}

impl TableControlRecord {
    /// Overlays this external control record onto a [`TableCatalogState`], superseding
    /// any legacy `TableMetadata.properties` fallback values.
    pub fn apply_to(&self, state: &mut TableCatalogState) {
        state.paused = self.paused;
        state.pause_reason = if self.paused {
            self.pause_reason.clone()
        } else {
            None
        };
        state.force_full_recompute =
            self.recompute_after_snapshot == Some(state.current_snapshot_id.unwrap_or(0));
    }

    /// Reads legacy operator control properties (`gooseflow.paused`, `gooseflow.pause_reason`,
    /// `gooseflow.recompute_after_snapshot`) from an Iceberg `TableMetadata` JSON document
    /// without mutating it, returning `(seed_record, has_legacy_control_properties)`.
    pub fn from_legacy_metadata(metadata: &Value) -> (Option<Self>, bool) {
        let Some(props) = metadata.get("properties").and_then(Value::as_object) else {
            return (None, false);
        };
        let has_paused = props.contains_key("gooseflow.paused");
        let has_reason = props.contains_key("gooseflow.pause_reason");
        let has_recompute = props.contains_key("gooseflow.recompute_after_snapshot");
        if !has_paused && !has_reason && !has_recompute {
            return (None, false);
        }
        let paused = props
            .get("gooseflow.paused")
            .and_then(Value::as_str)
            .is_some_and(|v| v == "true");
        let pause_reason = if paused {
            props
                .get("gooseflow.pause_reason")
                .and_then(Value::as_str)
                .map(str::to_owned)
        } else {
            None
        };
        let recompute_after_snapshot = props
            .get("gooseflow.recompute_after_snapshot")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<i64>().ok());
        (
            Some(Self {
                schema_version: default_control_schema_version(),
                paused,
                pause_reason,
                recompute_after_snapshot,
                legacy_override: true,
                updated_utc_ms: 0,
            }),
            true,
        )
    }

    fn is_clean_default(&self) -> bool {
        !self.paused
            && self.pause_reason.is_none()
            && self.recompute_after_snapshot.is_none()
            && !self.legacy_override
    }
}

/// Atomic CAS store for externalized operator control records under `<state_root>/control/`.
#[derive(Clone)]
pub struct ControlStateStore {
    state_root: String,
    store: Arc<dyn CasObjectStore>,
}

impl fmt::Debug for ControlStateStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlStateStore")
            .field("state_root", &self.state_root)
            .finish()
    }
}

impl ControlStateStore {
    /// Wraps an existing [`CasObjectStore`] rooted at `state_root` (e.g. `<warehouse>/_gooseflow`).
    pub fn from_cas_store(state_root: impl Into<String>, store: Arc<dyn CasObjectStore>) -> Self {
        let trimmed = state_root.into().trim().trim_end_matches('/').to_owned();
        Self {
            state_root: trimmed,
            store,
        }
    }

    /// Opens a local filesystem CAS control store rooted at `dir`.
    pub fn local_dir(dir: &Path) -> Result<Self> {
        let canon = canonicalize_local_path(dir)?;
        let root_str = canon.display().to_string();
        Ok(Self {
            state_root: root_str,
            store: Arc::new(LocalStore(canon)),
        })
    }

    /// Opens an in-memory CAS control store (used only as an ephemeral fallback for
    /// loopback REST catalogs lacking a storage warehouse URI or `--state-uri`).
    pub fn in_memory(state_root: impl Into<String>) -> Self {
        Self::from_cas_store(state_root, Arc::new(InMemoryControlCasStore::default()))
    }

    /// Opens a [`ControlStateStore`] from an explicit `--state-uri` / `GOOSEFLOW_STATE_URI`
    /// (`s3://...`, `file://...`, or local filesystem path), optionally reusing an existing
    /// S3 warehouse [`CasObjectStore`] when `state_uri` resides under that warehouse prefix.
    pub fn open_uri(
        state_uri: &str,
        anchor_dir: &Path,
        spec: Option<(&GoosefileSpec, &Path)>,
        existing_s3: Option<(&str, &Arc<dyn CasObjectStore>)>,
    ) -> Result<Self> {
        let trimmed = state_uri.trim().trim_end_matches('/');
        ensure!(
            !trimmed.is_empty(),
            FlockError::new("--state-uri / GOOSEFLOW_STATE_URI cannot be empty")
        );
        if is_remote_uri(trimmed) {
            ensure!(
                trimmed.starts_with("s3://"),
                FlockError::new(format!(
                    "unsupported remote state URI `{state_uri}`; expected `s3://`, `file://`, or a local directory path"
                ))
            );
            if let Some((wh_prefix, store)) = existing_s3 {
                let wh = wh_prefix.trim().trim_end_matches('/');
                if trimmed == wh
                    || trimmed
                        .strip_prefix(wh)
                        .is_some_and(|rest| rest.starts_with('/'))
                {
                    return Ok(Self::from_cas_store(trimmed.to_owned(), Arc::clone(store)));
                }
            }
            let (cfg, creds) = resolve_s3_state_config(trimmed, spec)?;
            let io = open_s3_cas_object_store(trimmed, &cfg, creds.as_ref())?;
            return Ok(Self::from_cas_store(trimmed.to_owned(), io));
        }
        let resolved = resolve_local_uri(trimmed, anchor_dir);
        Self::local_dir(&resolved)
    }

    /// Root URI or canonical filesystem path (`<state_root>`).
    pub fn state_root(&self) -> &str {
        &self.state_root
    }

    /// Rebinds to a matching warehouse [`CasObjectStore`] if `self.state_root` is an `s3://`
    /// URI inside `warehouse_uri`, allowing hermetic in-memory S3 catalog tests to share one store.
    pub(crate) fn rebind_if_within_warehouse(
        &self,
        warehouse_uri: &str,
        warehouse_store: &Arc<dyn CasObjectStore>,
    ) -> Self {
        let wh = warehouse_uri.trim().trim_end_matches('/');
        if wh.starts_with("s3://")
            && (self.state_root == wh
                || self
                    .state_root
                    .strip_prefix(wh)
                    .is_some_and(|rest| rest.starts_with('/')))
        {
            return Self::from_cas_store(self.state_root.clone(), Arc::clone(warehouse_store));
        }
        self.clone()
    }

    /// Computes the exact object/file key `<state_root>/control/<percent-encoded-table>.json`.
    pub fn record_key(&self, canonical_table: &str) -> Result<String> {
        control_record_key(&self.state_root, canonical_table)
    }

    /// Reads the external [`TableControlRecord`] for `canonical_table`, or `None` if absent.
    pub fn load(&self, canonical_table: &str) -> Result<Option<TableControlRecord>> {
        let key = self.record_key(canonical_table)?;
        let Some(obj) = self.store.get_with_etag(&key).map_err(|e| {
            FlockError::new(format!(
                "loading control record for `{canonical_table}` at `{key}`: {e:#}"
            ))
        })?
        else {
            return Ok(None);
        };
        let record: TableControlRecord = serde_json::from_slice(&obj.bytes).or_raise(|| {
            FlockError::new(format!(
                "parsing control record JSON for `{canonical_table}` at `{key}`"
            ))
        })?;
        ensure!(
            record.schema_version == 1,
            FlockError::new(format!(
                "unsupported control record schema_version {} for `{canonical_table}` at `{key}`",
                record.schema_version
            ))
        );
        Ok(Some(record))
    }

    /// Atomically applies `pause`, `resume`, or `recompute` via CAS (`put_if_not_exists`,
    /// `put_if_match`, or `delete_if_match`) without touching business table `metadata.json`.
    pub fn apply_op(
        &self,
        canonical_table: &str,
        op: &str,
        reason: Option<&str>,
        current_snapshot_id: i64,
        legacy_seed: Option<&TableControlRecord>,
        has_legacy_props: bool,
    ) -> Result<TableControlRecord> {
        ensure!(
            matches!(op, "pause" | "resume" | "recompute"),
            FlockError::new(format!("unknown control operation `{op}`"))
        );
        ensure!(
            reason.is_none() || op == "pause",
            FlockError::new("--reason is only valid with `pause`")
        );
        let key = self.record_key(canonical_table)?;
        let snap = current_snapshot_id.max(0);

        for _ in 0..CAS_RETRY_BUDGET {
            let existing = self.store.get_with_etag(&key).map_err(|e| {
                FlockError::new(format!(
                    "reading control record etag for `{canonical_table}` at `{key}`: {e:#}"
                ))
            })?;
            let mut rec = match &existing {
                Some(obj) => {
                    serde_json::from_slice::<TableControlRecord>(&obj.bytes).or_raise(|| {
                        FlockError::new(format!(
                            "parsing control record JSON for `{canonical_table}` at `{key}`"
                        ))
                    })?
                }
                None => legacy_seed.cloned().unwrap_or_default(),
            };
            ensure!(
                rec.schema_version == 1,
                FlockError::new(format!(
                    "unsupported control record schema_version {} for `{canonical_table}` at `{key}`",
                    rec.schema_version
                ))
            );
            if has_legacy_props {
                rec.legacy_override = true;
            }
            match op {
                "pause" => {
                    rec.paused = true;
                    rec.pause_reason = reason.map(str::to_owned);
                }
                "resume" => {
                    rec.paused = false;
                    rec.pause_reason = None;
                }
                "recompute" => {
                    rec.recompute_after_snapshot = Some(snap);
                }
                _ => bail!(FlockError::new("unknown operation")),
            }
            rec.schema_version = 1;
            rec.updated_utc_ms = current_utc_ms();

            if rec.is_clean_default() {
                let Some(prev) = existing else {
                    return Ok(rec);
                };
                let outcome = self.store.delete_if_match(&key, &prev.etag).map_err(|e| {
                    FlockError::new(format!(
                        "deleting cleared control record for `{canonical_table}` at `{key}`: {e:#}"
                    ))
                })?;
                if matches!(outcome, ConditionalWrite::Written { .. }) {
                    return Ok(rec);
                }
                continue;
            }

            let bytes = serde_json::to_vec_pretty(&rec).or_raise(|| {
                FlockError::new(format!(
                    "serializing control record for `{canonical_table}`"
                ))
            })?;
            let outcome = match &existing {
                Some(prev) => self.store.put_if_match(&key, &prev.etag, &bytes),
                None => self.store.put_if_not_exists(&key, &bytes),
            }
            .map_err(|e| {
                FlockError::new(format!(
                    "persisting control record for `{canonical_table}` at `{key}`: {e:#}"
                ))
            })?;
            if matches!(outcome, ConditionalWrite::Written { .. }) {
                return Ok(rec);
            }
        }
        bail!(FlockError::new(format!(
            "persisting control record for `{canonical_table}` at `{key}`: CAS retry budget exhausted"
        )))
    }

    /// Atomically clears a fulfilled `recompute_after_snapshot` marker after wave publication
    /// without issuing any SQL property mutation against the business data table.
    ///
    /// When `fulfilled_snapshot_id` is `Some(expected)`, only clears the marker if it still
    /// matches `expected`, preserving any newer `recompute` requested concurrently.
    pub fn clear_recompute(
        &self,
        canonical_table: &str,
        fulfilled_snapshot_id: Option<i64>,
    ) -> Result<bool> {
        let key = self.record_key(canonical_table)?;
        for _ in 0..CAS_RETRY_BUDGET {
            let Some(existing) = self.store.get_with_etag(&key).map_err(|e| {
                FlockError::new(format!(
                    "reading control record for `{canonical_table}` at `{key}`: {e:#}"
                ))
            })?
            else {
                return Ok(false);
            };
            let mut rec: TableControlRecord =
                serde_json::from_slice(&existing.bytes).or_raise(|| {
                    FlockError::new(format!(
                        "parsing control record JSON for `{canonical_table}` at `{key}`"
                    ))
                })?;
            let Some(recorded_snap) = rec.recompute_after_snapshot else {
                return Ok(false);
            };
            if let Some(expected) = fulfilled_snapshot_id
                && recorded_snap != expected
            {
                return Ok(false);
            }
            rec.recompute_after_snapshot = None;
            rec.updated_utc_ms = current_utc_ms();

            if rec.is_clean_default() {
                let outcome = self
                    .store
                    .delete_if_match(&key, &existing.etag)
                    .map_err(|e| {
                        FlockError::new(format!(
                            "deleting fulfilled control record for `{canonical_table}` at `{key}`: {e:#}"
                        ))
                    })?;
                if matches!(outcome, ConditionalWrite::Written { .. }) {
                    return Ok(true);
                }
                continue;
            }

            let bytes = serde_json::to_vec_pretty(&rec).or_raise(|| {
                FlockError::new(format!(
                    "serializing control record for `{canonical_table}`"
                ))
            })?;
            let outcome = self
                .store
                .put_if_match(&key, &existing.etag, &bytes)
                .map_err(|e| {
                    FlockError::new(format!(
                        "updating fulfilled control record for `{canonical_table}` at `{key}`: {e:#}"
                    ))
                })?;
            if matches!(outcome, ConditionalWrite::Written { .. }) {
                return Ok(true);
            }
        }
        bail!(FlockError::new(format!(
            "clearing recompute control record for `{canonical_table}` at `{key}`: CAS retry budget exhausted"
        )))
    }
}

fn resolve_s3_state_config(
    state_uri: &str,
    spec_ctx: Option<(&GoosefileSpec, &Path)>,
) -> Result<(
    S3CasCatalogConfig,
    Option<crate::s3_cas::S3CasStaticCredentials>,
)> {
    if let Some((spec, base_dir)) = spec_ctx {
        if let Ok(Some((mut cfg, creds))) = resolve_goosefile_s3_config(spec, base_dir) {
            cfg.warehouse = state_uri.to_owned();
            return Ok((cfg, creds));
        }
        for (auth_name, auth_spec) in &spec.auth {
            if matches!(
                auth_spec,
                GoosefileAuthSpec::S3 { .. } | GoosefileAuthSpec::AwsChain { .. }
            ) {
                let (cfg, creds) = resolve_s3_auth_spec(state_uri, auth_name, auth_spec, base_dir)?;
                return Ok((cfg, creds));
            }
        }
    }
    Ok((
        S3CasCatalogConfig {
            warehouse: state_uri.to_owned(),
            namespace: "default".to_owned(),
            catalog_alias: None,
            endpoint: None,
            region: None,
            path_style: None,
            access_key_env: None,
            secret_key_env: None,
            session_token_env: None,
        },
        None,
    ))
}

#[derive(Default)]
struct InMemoryControlCasStore {
    entries: Mutex<BTreeMap<String, Vec<u8>>>,
}

fn mem_tag(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

impl ObjectIO for InMemoryControlCasStore {
    fn validate_object_path(&self, key: &str) -> anyhow::Result<()> {
        anyhow::ensure!(!key.trim().is_empty(), "empty control object path");
        Ok(())
    }

    fn get(&self, key: &str) -> anyhow::Result<Vec<u8>> {
        let map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.get(key)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("control object not found: {key}"))
    }

    fn get_many(&self, paths: &[&str]) -> anyhow::Result<Vec<Vec<u8>>> {
        paths.iter().map(|p| self.get(p)).collect()
    }

    fn put(&self, key: &str, data: &[u8]) -> anyhow::Result<()> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key.to_owned(), data.to_vec());
        Ok(())
    }
}

impl CasObjectStore for InMemoryControlCasStore {
    fn exists(&self, key: &str) -> std::result::Result<bool, S3CasError> {
        Ok(self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(key))
    }

    fn get_with_etag(&self, key: &str) -> anyhow::Result<Option<VersionedObject>> {
        let map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(map.get(key).map(|bytes| VersionedObject {
            etag: mem_tag(bytes),
            bytes: bytes.clone(),
        }))
    }

    fn put_if_not_exists(&self, key: &str, bytes: &[u8]) -> anyhow::Result<ConditionalWrite> {
        let mut map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if map.contains_key(key) {
            return Ok(ConditionalWrite::PreconditionFailed);
        }
        let etag = mem_tag(bytes);
        map.insert(key.to_owned(), bytes.to_vec());
        Ok(ConditionalWrite::Written { etag })
    }

    fn put_if_match(
        &self,
        key: &str,
        expected_etag: &str,
        bytes: &[u8],
    ) -> anyhow::Result<ConditionalWrite> {
        let mut map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(cur) = map.get(key) else {
            return Ok(ConditionalWrite::PreconditionFailed);
        };
        if mem_tag(cur) != expected_etag {
            return Ok(ConditionalWrite::PreconditionFailed);
        }
        let etag = mem_tag(bytes);
        map.insert(key.to_owned(), bytes.to_vec());
        Ok(ConditionalWrite::Written { etag })
    }

    fn delete(&self, key: &str) -> anyhow::Result<()> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(key);
        Ok(())
    }

    fn delete_if_match(&self, key: &str, expected_etag: &str) -> anyhow::Result<ConditionalWrite> {
        let mut map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(cur) = map.get(key) else {
            return Ok(ConditionalWrite::PreconditionFailed);
        };
        if mem_tag(cur) != expected_etag {
            return Ok(ConditionalWrite::PreconditionFailed);
        }
        map.remove(key);
        Ok(ConditionalWrite::Written { etag: mem_tag(&[]) })
    }

    fn list_prefix(&self, prefix: &str) -> anyhow::Result<Vec<String>> {
        let map = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(map
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }
}
