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

//! Serverless S3-CAS Iceberg catalog (`iceberg-s3`) integration backed by
//! `goose-iceberg-catalog`'s [`S3CasCatalog`] and `goose-iceberg-storage`'s
//! [`OpendalObjectIO`].
//!
//! Enables GooseFlow to inspect live Iceberg snapshots, resolve table schemas,
//! commit GooseFlow lineage properties, and advance pure-compaction watermarks
//! directly against S3-compatible object storage (`If-None-Match` / `If-Match`
//! CAS) with zero external REST or Glue catalog server.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use goose_iceberg_catalog::CasObjectStore;
use goose_iceberg_catalog::CommitOptions;
use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::S3CasCatalog;
use goose_iceberg_catalog::S3CasError;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::check_managed_write;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_catalog::table_properties;
use goose_iceberg_spec::TableMetadata;
use goose_iceberg_storage::OpendalObjectIO;
use goose_iceberg_storage::S3Builder;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::cascade::format_root_cut;
use crate::control_state::ControlStateStore;
use crate::control_state::TableControlRecord;
use crate::error::FlockError;
use crate::error::OptionExt;
use crate::error::Result;
use crate::error::ResultExt;
use crate::error::bail;
use crate::error::ensure;
use crate::loader::iceberg_schema_column_names_from_metadata;

/// Table property key recording which Iceberg snapshot ID owns the
/// table-level `gooseflow.*` lineage properties committed via S3-CAS.
pub const LINEAGE_SNAPSHOT_ID_PROP: &str = "gooseflow.lineage_snapshot_id";

fn default_s3_namespace() -> String {
    "default".to_owned()
}

/// Configuration for a serverless S3-CAS Iceberg catalog (`kind = "iceberg-s3"`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3CasCatalogConfig {
    /// S3 warehouse root URI (e.g. `s3://warehouse/postberg`).
    pub warehouse: String,
    /// Default Iceberg namespace for unqualified table names (defaults to `"default"`).
    #[serde(default = "default_s3_namespace")]
    pub namespace: String,
    /// Optional GooseDB catalog mount alias (e.g. `"lake"`), stripped when mapping
    /// 3-part SQL names like `lake.public.orders` to S3-CAS `(namespace=["public"],
    /// name="orders")`.
    #[serde(default)]
    pub catalog_alias: Option<String>,
    /// Optional custom S3-compatible endpoint (e.g. `http://127.0.0.1:9000` for MinIO).
    #[serde(default)]
    pub endpoint: Option<String>,
    /// AWS region (falls back to `AWS_REGION`, `AWS_DEFAULT_REGION`, or `"us-east-1"` when a
    /// custom `endpoint` is configured).
    #[serde(default)]
    pub region: Option<String>,
    /// Use path-style S3 addressing (defaults to `true` when `endpoint` is set, `false`
    /// otherwise).
    #[serde(default)]
    pub path_style: Option<bool>,
    /// Environment variable containing the AWS access key ID (defaults to `AWS_ACCESS_KEY_ID`).
    #[serde(default)]
    pub access_key_env: Option<String>,
    /// Environment variable containing the AWS secret access key (defaults to
    /// `AWS_SECRET_ACCESS_KEY`).
    #[serde(default)]
    pub secret_key_env: Option<String>,
    /// Environment variable containing an optional AWS session token (defaults to
    /// `AWS_SESSION_TOKEN`).
    #[serde(default)]
    pub session_token_env: Option<String>,
}

/// Resolved static S3 credentials (for example, materialized from a
/// `Goosefile.toml` `[auth.<name>]` block via `env`, `file`, or `literal`).
#[derive(Clone, Default, PartialEq, Eq)]
pub struct S3CasStaticCredentials {
    /// AWS access key ID.
    pub access_key_id: Option<String>,
    /// AWS secret access key.
    pub secret_access_key: Option<String>,
    /// Optional AWS session token.
    pub session_token: Option<String>,
}

impl fmt::Debug for S3CasStaticCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3CasStaticCredentials")
            .field("access_key_id", &self.access_key_id.as_ref().map(|_| "***"))
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "***"),
            )
            .field("session_token", &self.session_token.as_ref().map(|_| "***"))
            .finish()
    }
}

/// Serverless S3-CAS Iceberg warehouse client for snapshot introspection and
/// atomic lineage / watermark commits.
#[derive(Clone)]
pub struct S3CasWarehouse {
    catalog: Arc<S3CasCatalog>,
    default_namespace: Namespace,
    catalog_alias: Option<String>,
    configured_idents: BTreeMap<String, TableIdent>,
    control_store: Option<Arc<ControlStateStore>>,
}

impl fmt::Debug for S3CasWarehouse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3CasWarehouse")
            .field("warehouse", &self.catalog.warehouse())
            .field("default_namespace", &self.default_namespace)
            .field("catalog_alias", &self.catalog_alias)
            .field("configured_idents", &self.configured_idents)
            .field("control_store", &self.control_store)
            .finish()
    }
}

fn read_env_credential(explicit_var: Option<&str>, default_var: &str) -> Result<Option<String>> {
    match explicit_var {
        Some(var) => {
            let trimmed = var.trim();
            ensure!(
                !trimmed.is_empty(),
                FlockError::new("iceberg-s3 credential env var name cannot be empty")
            );
            let value = std::env::var(trimmed).or_raise(|| {
                FlockError::new(format!(
                    "reading iceberg-s3 credential from env `{trimmed}`"
                ))
            })?;
            ensure!(
                !value.is_empty(),
                FlockError::new(format!("iceberg-s3 credential env `{trimmed}` is empty"))
            );
            Ok(Some(value))
        }
        None => match std::env::var(default_var) {
            Ok(v) if !v.is_empty() => Ok(Some(v)),
            _ => Ok(None),
        },
    }
}

pub(crate) fn parse_namespace_str(raw: &str) -> Result<Namespace> {
    let trimmed = raw.trim();
    ensure!(
        !trimmed.is_empty(),
        FlockError::new("iceberg-s3 namespace cannot be empty")
    );
    let levels: Vec<&str> = trimmed.split('.').map(str::trim).collect();
    ensure!(
        levels.iter().all(|seg| !seg.is_empty()),
        FlockError::new(format!(
            "invalid iceberg-s3 namespace `{raw}`: empty namespace segment"
        ))
    );
    Namespace::new(levels)
        .map_err(|e| FlockError::new(format!("invalid iceberg-s3 namespace `{raw}`: {e}")).into())
}

/// Parses a SQL or warehouse table reference into an S3-CAS [`TableIdent`].
///
/// Supports:
/// - 1-part (`orders`) -> `(default_namespace, "orders")`
/// - 2-part (`public.orders`) -> `(Namespace(["public"]), "orders")`
/// - 3-part (`lake.public.orders`) with `catalog_alias = Some("lake")` -> `(Namespace(["public"]),
///   "orders")`
/// - Multi-level namespaces (`org.analytics.orders`) when no catalog alias matches.
pub fn parse_s3_cas_table_ident(
    raw: &str,
    default_namespace: &Namespace,
    catalog_alias: Option<&str>,
) -> Result<TableIdent> {
    let trimmed = raw.trim();
    ensure!(
        !trimmed.is_empty(),
        FlockError::new("iceberg-s3 table name cannot be empty")
    );
    ensure!(
        !trimmed.contains('/') && !trimmed.contains('\\'),
        FlockError::new(format!(
            "invalid iceberg-s3 table identifier `{raw}`: expected dot-separated `table` or `namespace.table` (not a filesystem path)"
        ))
    );
    let mut parts: Vec<&str> = trimmed.split('.').map(str::trim).collect();
    ensure!(
        parts.iter().all(|seg| !seg.is_empty()),
        FlockError::new(format!(
            "invalid iceberg-s3 table identifier `{raw}`: empty identifier segment"
        ))
    );
    if let Some(alias) = catalog_alias
        && parts.len() >= 2
        && parts[0].eq_ignore_ascii_case(alias)
    {
        parts.remove(0);
    }
    let (ns, table_name) = if parts.len() == 1 {
        (default_namespace.clone(), parts[0])
    } else {
        let table_name = parts.pop().ok_or_raise(|| {
            FlockError::new(format!("invalid iceberg-s3 table identifier `{raw}`"))
        })?;
        let ns = Namespace::new(parts).map_err(|e| {
            FlockError::new(format!("invalid iceberg-s3 namespace in `{raw}`: {e}"))
        })?;
        (ns, table_name)
    };
    TableIdent::new(ns, table_name).map_err(|e| {
        FlockError::new(format!("invalid iceberg-s3 table identifier `{raw}`: {e}")).into()
    })
}

impl S3CasWarehouse {
    /// Opens a serverless S3-CAS Iceberg warehouse from configuration and optional
    /// explicit SQL-name -> `TableIdent` overrides (`sources` / `tables`).
    pub fn open(
        cfg: &S3CasCatalogConfig,
        configured_tables: &BTreeMap<String, String>,
    ) -> Result<Self> {
        Self::open_with_credentials(cfg, configured_tables, None)
    }

    /// Opens a serverless S3-CAS Iceberg warehouse from configuration, optional
    /// explicit SQL-name -> `TableIdent` overrides, and optional pre-resolved
    /// static credentials (such as credentials materialized from `Goosefile.toml`).
    pub fn open_with_credentials(
        cfg: &S3CasCatalogConfig,
        configured_tables: &BTreeMap<String, String>,
        static_creds: Option<&S3CasStaticCredentials>,
    ) -> Result<Self> {
        let warehouse = cfg.warehouse.trim().trim_end_matches('/');
        ensure!(
            warehouse.starts_with("s3://"),
            FlockError::new(format!(
                "iceberg-s3 catalog requires an `s3://` warehouse URI, got `{}`",
                cfg.warehouse
            ))
        );
        let default_namespace = parse_namespace_str(&cfg.namespace)?;
        let catalog_alias = cfg
            .catalog_alias
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);

        let io = open_s3_cas_object_store(warehouse, cfg, static_creds)?;
        let catalog = S3CasCatalog::new(warehouse, io).map_err(|e| {
            FlockError::new(format!(
                "initializing iceberg-s3 catalog for `{warehouse}`: {e:#}"
            ))
        })?;

        let mut configured_idents = BTreeMap::new();
        for (sql_name, target) in configured_tables {
            let ident = parse_s3_cas_table_ident(target, &default_namespace, None)?;
            configured_idents.insert(sql_name.clone(), ident);
        }

        Ok(Self {
            catalog: Arc::new(catalog),
            default_namespace,
            catalog_alias,
            configured_idents,
            control_store: None,
        })
    }

    /// Wraps an already-constructed [`S3CasCatalog`] (useful for hermetic
    /// in-memory or custom `CasObjectStore` tests).
    pub fn from_catalog(
        catalog: S3CasCatalog,
        default_namespace: Namespace,
        catalog_alias: Option<String>,
        configured_idents: BTreeMap<String, TableIdent>,
    ) -> Self {
        Self {
            catalog: Arc::new(catalog),
            default_namespace,
            catalog_alias,
            configured_idents,
            control_store: None,
        }
    }

    /// Overrides the external [`ControlStateStore`] (`--state-uri` / `GOOSEFLOW_STATE_URI`).
    pub fn with_control_store(mut self, store: Arc<ControlStateStore>) -> Self {
        let rebound =
            store.rebind_if_within_warehouse(self.catalog.warehouse(), self.catalog.store());
        self.control_store = Some(Arc::new(rebound));
        self
    }

    /// Canonical warehouse URI (without trailing slash).
    pub fn warehouse(&self) -> &str {
        self.catalog.warehouse()
    }

    /// Underlying [`S3CasCatalog`] handle.
    pub fn catalog(&self) -> &S3CasCatalog {
        &self.catalog
    }

    /// Explicitly configured SQL table names from warehouse configuration.
    pub fn configured_table_names(&self) -> Vec<String> {
        self.configured_idents.keys().cloned().collect()
    }

    /// Returns whether `table` was explicitly listed in warehouse configuration.
    pub fn is_explicitly_configured(&self, table: &str) -> bool {
        self.configured_idents.contains_key(table)
            || self
                .configured_idents
                .keys()
                .any(|k| k.eq_ignore_ascii_case(table))
    }

    /// Resolves a SQL table name to its S3-CAS [`TableIdent`].
    pub fn resolve_ident(&self, table: &str) -> Result<TableIdent> {
        if let Some(ident) = self.configured_idents.get(table) {
            return Ok(ident.clone());
        }
        if let Some((_, ident)) = self
            .configured_idents
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(table))
        {
            return Ok(ident.clone());
        }
        parse_s3_cas_table_ident(
            table,
            &self.default_namespace,
            self.catalog_alias.as_deref(),
        )
    }

    /// Verifies that a remote or local sink path returned by Flock belongs to
    /// this configured S3-CAS warehouse (failing closed on cross-warehouse writes).
    pub fn check_sink_path_within_warehouse(&self, sink_path: &str) -> Result<()> {
        let wh = self.warehouse().trim_end_matches('/');
        let normalized = sink_path.trim().trim_end_matches('/');
        let wh_local = wh.strip_prefix("file://");
        let within = if wh_local.is_none() && wh.contains("://") {
            normalized == wh
                || normalized
                    .strip_prefix(wh)
                    .is_some_and(|rest| rest.starts_with('/'))
        } else {
            let local_sink = normalized.strip_prefix("file://").unwrap_or(normalized);
            if local_sink.is_empty() || local_sink.contains("://") {
                false
            } else {
                let wh_path =
                    canonicalize_local_path(std::path::Path::new(wh_local.unwrap_or(wh)))?;
                match canonicalize_local_path(std::path::Path::new(local_sink)) {
                    Ok(sink_buf) => sink_buf.starts_with(&wh_path),
                    Err(_) => false,
                }
            }
        };
        ensure!(
            within,
            FlockError::new(format!(
                "Flock publish sink path `{sink_path}` is outside configured iceberg-s3 warehouse `{wh}`; failing closed"
            ))
        );
        Ok(())
    }

    /// Reads the current committed Iceberg metadata JSON for `table`, or `None`
    /// if the table has not been created yet.
    pub fn load_table_metadata(&self, table: &str) -> Result<Option<Value>> {
        let ident = self.resolve_ident(table)?;
        match self.catalog.load_table(&ident) {
            Ok(loaded) => Ok(Some(loaded.metadata.json().clone())),
            Err(err)
                if matches!(
                    err.downcast_ref::<S3CasError>(),
                    Some(S3CasError::TableNotFound(_))
                ) =>
            {
                Ok(None)
            }
            Err(err) => bail!(FlockError::new(format!(
                "loading iceberg-s3 table `{table}` ({ident}): {err:#}"
            ))),
        }
    }

    /// Extracts active column names from the current Iceberg schema of `table`.
    pub fn schema_column_names(&self, table: &str) -> Result<Vec<String>> {
        let Some(meta) = self.load_table_metadata(table)? else {
            return Ok(Vec::new());
        };
        Ok(iceberg_schema_column_names_from_metadata(&meta))
    }
    /// Atomically updates GooseFlow watermarks on a pure compaction-only NOOP
    /// advance via S3-CAS (`If-Match: <etag>`), failing closed if the current
    /// snapshot ID no longer matches `expected_snapshot_id`.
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

    /// Atomically updates GooseFlow watermarks and upstream source `table-uuid`
    /// lineage on a pure compaction-only NOOP advance via S3-CAS.
    pub fn advance_watermark_metadata_with_uuids(
        &self,
        table: &str,
        expected_snapshot_id: i64,
        upstream_watermarks: &BTreeMap<String, i64>,
        root_cut: &BTreeMap<String, i64>,
        query_hash: &str,
        upstream_table_uuids: &BTreeMap<String, String>,
    ) -> Result<()> {
        let mut updates = BTreeMap::from([
            (
                LINEAGE_SNAPSHOT_ID_PROP.to_owned(),
                expected_snapshot_id.to_string(),
            ),
            (
                "gooseflow.upstream_watermarks".to_owned(),
                format_root_cut(upstream_watermarks),
            ),
            ("gooseflow.root_cut".to_owned(), format_root_cut(root_cut)),
        ]);
        if !query_hash.is_empty() {
            updates.insert("gooseflow.query_hash".to_owned(), query_hash.to_owned());
        }
        if !upstream_table_uuids.is_empty() {
            updates.insert(
                "gooseflow.upstream_table_uuids".to_owned(),
                crate::loader::format_kv_strings(upstream_table_uuids),
            );
        }
        self.commit_table_properties(table, expected_snapshot_id, &updates, &[])
    }

    fn last_run_status_key(&self, table: &str) -> Result<String> {
        let ident = self.resolve_ident(table)?;
        let ns_path = ident.namespace.levels().join("/");
        let wh = self.catalog.warehouse().trim_end_matches('/');
        Ok(format!(
            "{wh}/_catalog/status/{ns_path}/{}.last_run.json",
            ident.name
        ))
    }

    /// Persists the latest per-table execution diagnostics (`LastRun`), including
    /// failed or `quality_blocked` attempts on tables without a committed snapshot.
    pub fn persist_last_run(&self, table: &str, run: &crate::cascade::LastRun) -> Result<()> {
        let key = self.last_run_status_key(table)?;
        let bytes = serde_json::to_vec(run)
            .or_raise(|| FlockError::new(format!("serializing last_run for `{table}`")))?;
        let store = self.catalog.store();
        for _ in 0..8 {
            let outcome = match store.get_with_etag(&key).map_err(|e| {
                FlockError::new(format!(
                    "reading last_run etag for `{table}` at `{key}`: {e:#}"
                ))
            })? {
                Some(existing) => store.put_if_match(&key, &existing.etag, &bytes),
                None => store.put_if_not_exists(&key, &bytes),
            }
            .map_err(|e| {
                FlockError::new(format!(
                    "persisting last_run diagnostics for `{table}` at `{key}`: {e:#}"
                ))
            })?;
            if matches!(
                outcome,
                goose_iceberg_catalog::ConditionalWrite::Written { .. }
            ) {
                return Ok(());
            }
        }
        bail!(FlockError::new(format!(
            "persisting last_run diagnostics for `{table}` at `{key}`: CAS retry budget exhausted"
        )))
    }

    /// Loads previously persisted per-table execution diagnostics (`LastRun`), if any.
    pub fn load_last_run(&self, table: &str) -> Result<Option<crate::cascade::LastRun>> {
        let key = self.last_run_status_key(table)?;
        let Some(obj) = self.catalog.store().get_with_etag(&key).map_err(|e| {
            FlockError::new(format!(
                "loading last_run diagnostics for `{table}` at `{key}`: {e:#}"
            ))
        })?
        else {
            return Ok(None);
        };
        let run: crate::cascade::LastRun = serde_json::from_slice(&obj.bytes).or_raise(|| {
            FlockError::new(format!(
                "parsing last_run diagnostics for `{table}` at `{key}`"
            ))
        })?;
        Ok(Some(run))
    }

    fn commit_table_properties(
        &self,
        table: &str,
        expected_snapshot_id: i64,
        updates: &BTreeMap<String, String>,
        removals: &[&str],
    ) -> Result<()> {
        let ident = self.resolve_ident(table)?;
        let loaded = self.catalog.load_table(&ident).map_err(|e| {
            FlockError::new(format!(
                "loading iceberg-s3 table `{table}` ({ident}) for lineage commit: {e:#}"
            ))
        })?;
        let mut meta = loaded.metadata.json().clone();
        let actual_snap_id = meta
            .get("current-snapshot-id")
            .and_then(Value::as_i64)
            .filter(|&id| id > 0)
            .unwrap_or(0);
        ensure!(
            actual_snap_id == expected_snapshot_id,
            FlockError::new(format!(
                "iceberg-s3 snapshot mismatch for `{table}` ({ident}): expected {expected_snapshot_id}, found {actual_snap_id}"
            ))
        );

        let origin = WriteOrigin::managed(MANAGED_BY_GOOSEFLOW);
        let prior = table_properties(&loaded.metadata);
        check_managed_write(table, &prior, &origin)
            .map_err(|e| FlockError::new(format!("checking ownership of `{table}`: {e}")))?;

        let now_ms = crate::current_utc_ms();
        let prev_ts = meta
            .get("last-updated-ms")
            .and_then(Value::as_i64)
            .unwrap_or(now_ms);
        let next_ts = now_ms.max(prev_ts.saturating_add(1));

        let root_obj = meta
            .as_object_mut()
            .ok_or_raise(|| FlockError::new("Iceberg metadata root is not a JSON object"))?;
        {
            let props = root_obj
                .entry("properties")
                .or_insert_with(|| Value::Object(serde_json::Map::new()))
                .as_object_mut()
                .ok_or_raise(|| {
                    FlockError::new("Iceberg metadata `properties` is not a JSON object")
                })?;
            if prior
                .get(MANAGED_BY_PROPERTY)
                .is_none_or(|v| v.trim().is_empty())
            {
                props.insert(
                    MANAGED_BY_PROPERTY.into(),
                    Value::from(MANAGED_BY_GOOSEFLOW),
                );
            }
            for k in removals {
                props.remove(*k);
            }
            for (k, v) in updates {
                // A caller-supplied lineage map cannot change catalog ownership.
                if k == MANAGED_BY_PROPERTY {
                    continue;
                }
                props.insert(k.clone(), Value::String(v.clone()));
            }
        }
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
                "metadata-file": loaded.pointer.metadata_location,
            }));
            if max_prev == 0 {
                arr.clear();
            } else if arr.len() > max_prev {
                arr.drain(..arr.len() - max_prev);
            }
        }

        let validated = TableMetadata::validate(meta).map_err(|e| {
            FlockError::new(format!(
                "validating updated iceberg-s3 metadata for `{table}` ({ident}): {e:#}"
            ))
        })?;
        let options = CommitOptions::new().with_write_origin(origin);
        self.catalog
            .commit_table_from_loaded(&ident, &loaded, &validated, &options)
            .map_err(|e| {
                FlockError::new(format!(
                    "committing iceberg-s3 lineage for `{table}` ({ident}): {e}"
                ))
            })?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ViewPublishOutcome {
    Created,
    Replaced { version_id: i64 },
    Unchanged,
}

impl S3CasWarehouse {
    pub fn publish_views(
        &self,
        views: &[crate::ViewModel],
        executor: &impl crate::FlockExecutor,
    ) -> Result<Vec<(String, ViewPublishOutcome)>> {
        publish(
            self.catalog.as_ref(),
            self.catalog_alias.as_deref(),
            |name| self.resolve_ident(name),
            views,
            executor,
        )
    }
}

pub(crate) fn publish_local(
    root: &std::path::Path,
    scope: Option<&(String, String)>,
    views: &[crate::ViewModel],
    executor: &impl crate::FlockExecutor,
) -> Result<Vec<(String, ViewPublishOutcome)>> {
    let catalog = goose_iceberg_catalog::LocalCatalog::new(root)
        .map_err(|e| FlockError::new(format!("opening local view catalog: {e}")))?;
    let alias = scope.map(|(alias, _)| alias.as_str());
    let ns = parse_namespace_str(scope.map_or("default", |(_, ns)| ns.as_str()))?;
    publish(
        &catalog,
        alias,
        |name| parse_s3_cas_table_ident(name, &ns, alias),
        views,
        executor,
    )
}

pub(crate) fn publish(
    catalog: &dyn goose_iceberg_catalog::ViewCatalog,
    alias: Option<&str>,
    resolve: impl Fn(&str) -> Result<TableIdent>,
    views: &[crate::ViewModel],
    executor: &impl crate::FlockExecutor,
) -> Result<Vec<(String, ViewPublishOutcome)>> {
    use goose_iceberg_catalog::CatalogError;
    views
        .iter()
        .map(|view| {
            let ident = resolve(&view.name)?;
            let outcome = match catalog.load_view(&ident) {
                Ok(v) => {
                    let props = &v.metadata.properties;
                    if let Some(owner) = props.get(MANAGED_BY_PROPERTY) {
                        ensure!(
                            owner.trim().is_empty() || owner == MANAGED_BY_GOOSEFLOW,
                            FlockError::new(format!("view {ident} managed by {owner}"))
                        );
                    }
                    if props.get("gooseflow.query_hash") == Some(&view.query_hash) {
                        return Ok((view.name.clone(), ViewPublishOutcome::Unchanged));
                    }
                    ViewPublishOutcome::Replaced {
                        version_id: v.metadata.current_version_id + 1,
                    }
                }
                Err(e)
                    if matches!(
                        e.downcast_ref::<CatalogError>(),
                        Some(CatalogError::NotFound(_))
                    ) =>
                {
                    ViewPublishOutcome::Created
                }
                Err(e) => bail!(FlockError::new(format!("loading view {ident}: {e:#}"))),
            };
            let name = alias
                .into_iter()
                .chain(ident.namespace.levels().iter().map(String::as_str))
                .chain(std::iter::once(ident.name.as_str()))
                .map(|part| format!(r#""{}""#, part.replace('"', r#""""#)))
                .collect::<Vec<_>>()
                .join(".");
            let sql = format!(
                "CREATE OR REPLACE VIEW {name} WITH ('gooseflow.query_hash' = '{}') AS {}",
                view.query_hash.replace(char::from(39), "''"),
                view.query_sql.trim()
            );
            let job = executor.submit_and_wait(&crate::FlockJobRequest {
                sql,
                ..Default::default()
            })?;
            ensure!(
                job.state == crate::FlockJobState::Succeeded,
                FlockError::new(format!("publishing view {ident} failed: {:?}", job.error))
            );
            Ok((view.name.clone(), outcome))
        })
        .collect()
}

pub(crate) fn open_s3_cas_object_store(
    root_uri: &str,
    cfg: &S3CasCatalogConfig,
    static_creds: Option<&S3CasStaticCredentials>,
) -> Result<Arc<dyn CasObjectStore>> {
    let endpoint = cfg
        .endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            std::env::var("AWS_ENDPOINT_URL")
                .ok()
                .map(|v| v.trim().to_owned())
                .filter(|v| !v.is_empty())
        });

    let region = cfg
        .region
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            std::env::var("AWS_REGION")
                .ok()
                .or_else(|| std::env::var("AWS_DEFAULT_REGION").ok())
                .map(|v| v.trim().to_owned())
                .filter(|v| !v.is_empty())
        })
        .or_else(|| endpoint.as_ref().map(|_| "us-east-1".to_owned()))
        .ok_or_raise(|| {
            FlockError::new(
                "iceberg-s3 catalog requires `region` in Goosefile/warehouse config or `AWS_REGION` in environment",
            )
        })?;

    let (access_key, secret_key, session_token) = if let Some(creds) = static_creds {
        (
            creds.access_key_id.clone(),
            creds.secret_access_key.clone(),
            creds.session_token.clone(),
        )
    } else {
        (
            read_env_credential(cfg.access_key_env.as_deref(), "AWS_ACCESS_KEY_ID")?,
            read_env_credential(cfg.secret_key_env.as_deref(), "AWS_SECRET_ACCESS_KEY")?,
            read_env_credential(cfg.session_token_env.as_deref(), "AWS_SESSION_TOKEN")?,
        )
    };

    let mut builder = S3Builder::default().region(&region);
    if let Some(ep) = &endpoint {
        builder = builder.endpoint(ep);
    }
    let use_path_style = cfg.path_style.unwrap_or(endpoint.is_some());
    if !use_path_style {
        builder = builder.enable_virtual_host_style();
    }
    if let (Some(ak), Some(sk)) = (access_key.as_deref(), secret_key.as_deref()) {
        builder = builder
            .disable_config_load()
            .disable_ec2_metadata()
            .access_key_id(ak)
            .secret_access_key(sk);
        if let Some(tok) = session_token.as_deref() {
            builder = builder.session_token(tok);
        }
    } else if access_key.is_some() || secret_key.is_some() {
        bail!(FlockError::new(
            "iceberg-s3 catalog requires both access key and secret key when static credentials are provided"
        ));
    }

    let io = OpendalObjectIO::s3(root_uri, builder).map_err(|e| {
        FlockError::new(format!(
            "opening iceberg-s3 storage for `{root_uri}`: {e:#}"
        ))
    })?;
    Ok(Arc::new(io))
}

pub(crate) fn canonicalize_local_path(path: &std::path::Path) -> Result<std::path::PathBuf> {
    let abs = std::path::absolute(path).or_raise(|| FlockError::new("absolute local path"))?;
    let ancestor = abs
        .ancestors()
        .find(|p| p.exists())
        .ok_or_raise(|| FlockError::new("missing local path ancestor"))?;
    let rest = abs
        .strip_prefix(ancestor)
        .or_raise(|| FlockError::new("invalid local path"))?;
    ensure!(
        !rest
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir)),
        FlockError::new(format!(
            "local path `{}` contains unresolved parent traversal",
            path.display()
        ))
    );
    let canonical_ancestor = ancestor
        .canonicalize()
        .or_raise(|| FlockError::new("resolving local path"))?;
    Ok(canonical_ancestor.join(rest))
}

pub type CasWarehouse = S3CasWarehouse;
impl S3CasWarehouse {
    pub fn local(root: &std::path::Path, alias: &str, ns: &str) -> Result<Self> {
        let root = canonicalize_local_path(root)?;
        let cat = S3CasCatalog::new(
            root.display().to_string(),
            Arc::new(crate::local_cas::LocalStore(root)),
        )
        .map_err(|e| FlockError::new(e.to_string()))?;
        Ok(Self::from_catalog(
            cat,
            parse_namespace_str(ns)?,
            Some(alias.to_owned()),
            BTreeMap::new(),
        ))
    }

    /// Canonical table identifier used to key `<state_root>/control/<percent-encoded-table>.json`.
    pub fn canonical_control_table_name(&self, table: &str) -> Result<String> {
        let ident = self.resolve_ident(table)?;
        let ns = ident.namespace.levels().join(".");
        Ok(match self.catalog_alias.as_deref() {
            Some(alias) => format!("{alias}.{ns}.{}", ident.name),
            None => format!("{ns}.{}", ident.name),
        })
    }

    /// Effective [`ControlStateStore`] for this warehouse (`--state-uri` / `GOOSEFLOW_STATE_URI`
    /// override when configured, or `<warehouse>/_gooseflow` by default).
    pub fn control_state_store(&self) -> ControlStateStore {
        if let Some(store) = &self.control_store {
            return (**store).clone();
        }
        let wh = self.catalog.warehouse().trim_end_matches('/');
        ControlStateStore::from_cas_store(
            format!("{wh}/_gooseflow"),
            Arc::clone(self.catalog.store()),
        )
    }

    /// Loads external operator control state (`pause`, `resume`, `recompute`) for `table`, if any.
    pub fn load_control(&self, table: &str) -> Result<Option<TableControlRecord>> {
        let canonical = self.canonical_control_table_name(table)?;
        self.control_state_store().load(&canonical)
    }

    /// Atomically clears a fulfilled `recompute` control record for `table` after wave commit.
    pub fn clear_recompute(&self, table: &str, fulfilled_snapshot_id: Option<i64>) -> Result<bool> {
        let canonical = self.canonical_control_table_name(table)?;
        self.control_state_store()
            .clear_recompute(&canonical, fulfilled_snapshot_id)
    }

    /// Applies `pause`, `resume`, or `recompute` to external CAS control records under
    /// `<state_root>/control/<percent-encoded-table>.json` with ZERO mutations to business
    /// data table `metadata.json`.
    pub fn control(&self, table: &str, op: &str, reason: Option<&str>) -> Result<()> {
        let canonical = self.canonical_control_table_name(table)?;
        let (snap, legacy_seed, has_legacy) = match self.load_table_metadata(table)? {
            Some(metadata) => {
                let validated = TableMetadata::validate(metadata.clone()).map_err(|e| {
                    FlockError::new(format!("validating metadata for `{table}`: {e:#}"))
                })?;
                let origin = WriteOrigin::managed(MANAGED_BY_GOOSEFLOW);
                check_managed_write(table, &table_properties(&validated), &origin).map_err(
                    |e| FlockError::new(format!("checking ownership of `{table}`: {e}")),
                )?;
                let cur_snap = metadata["current-snapshot-id"]
                    .as_i64()
                    .unwrap_or_default()
                    .max(0);
                let (seed, has_legacy_props) = TableControlRecord::from_legacy_metadata(&metadata);
                (cur_snap, seed, has_legacy_props)
            }
            None => (0, None, false),
        };
        self.control_state_store().apply_op(
            &canonical,
            op,
            reason,
            snap,
            legacy_seed.as_ref(),
            has_legacy,
        )?;
        Ok(())
    }
}
