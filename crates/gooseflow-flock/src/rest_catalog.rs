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

//! Apache Iceberg REST v1 (`iceberg_rest`) catalog adapter backed by
//! `goose-iceberg-catalog`'s [`RestCatalog`].

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

use goose_iceberg_catalog::Catalog;
use goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::RestCatalog;
use goose_iceberg_catalog::WriteOrigin;
use goose_iceberg_catalog::check_managed_write;
use goose_iceberg_catalog::s3_cas::Namespace;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_iceberg_catalog::table_properties;
use goose_iceberg_spec::TableMetadata;
use percent_encoding::NON_ALPHANUMERIC;
use percent_encoding::utf8_percent_encode;
use reqwest::StatusCode;
use reqwest::Url;
use reqwest::blocking::Client;
use reqwest::header::AUTHORIZATION;
use reqwest::header::CONTENT_TYPE;
use reqwest::header::HeaderValue;
use serde::Deserialize;
use serde_json::Value;

use crate::cascade::LastRun;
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
use crate::s3_cas::LINEAGE_SNAPSHOT_ID_PROP;
use crate::s3_cas::ViewPublishOutcome;
use crate::s3_cas::parse_namespace_str;
use crate::s3_cas::parse_s3_cas_table_ident;

const URL_SEGMENT_ESCAPE: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

fn encode_segment(s: &str) -> String {
    utf8_percent_encode(s, URL_SEGMENT_ESCAPE).to_string()
}

/// Configuration for an Iceberg REST v1 catalog (`type = "iceberg_rest"`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestCatalogConfig {
    pub uri: String,
    pub warehouse: Option<String>,
    pub prefix: Option<String>,
    pub namespace: String,
    pub catalog_alias: Option<String>,
}

/// Authentication credentials resolved from `Goosefile.toml` `[auth.<name>]`
/// for an `iceberg_rest` catalog.
#[derive(Clone, Default)]
pub enum RestCatalogAuth {
    #[default]
    None,
    Bearer(String),
    OAuth2 {
        token_url: String,
        client_id: String,
        client_secret: String,
        audience: Option<String>,
        scope: Option<String>,
    },
}

impl fmt::Debug for RestCatalogAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("None"),
            Self::Bearer(_) => f.write_str("Bearer(***)"),
            Self::OAuth2 {
                token_url,
                audience,
                scope,
                ..
            } => f
                .debug_struct("OAuth2")
                .field("token_url", token_url)
                .field("client_id", &"***")
                .field("client_secret", &"***")
                .field("audience", audience)
                .field("scope", scope)
                .finish(),
        }
    }
}

/// Metadata-only [`ObjectIO`] passed to [`RestCatalog`] when the REST server
/// returns inline table/view metadata JSON and performs server-side commits.
struct RestMetadataOnlyIo;

impl ObjectIO for RestMetadataOnlyIo {
    fn validate_object_path(&self, path: &str) -> anyhow::Result<()> {
        anyhow::ensure!(!path.trim().is_empty(), "empty object path");
        Ok(())
    }

    fn get(&self, path: &str) -> anyhow::Result<Vec<u8>> {
        anyhow::bail!(
            "iceberg_rest server omitted inline metadata and requested external object `{path}`; direct object storage access is not configured"
        )
    }

    fn get_many(&self, paths: &[&str]) -> anyhow::Result<Vec<Vec<u8>>> {
        paths.iter().map(|p| self.get(p)).collect()
    }

    fn object_key(&self, path: &str) -> anyhow::Result<String> {
        Ok(path.to_owned())
    }

    fn put(&self, path: &str, _bytes: &[u8]) -> anyhow::Result<()> {
        anyhow::bail!("iceberg_rest adapter cannot stage raw object `{path}` directly")
    }
}

#[derive(Clone)]
struct CachedOAuthToken {
    token: String,
    refresh_at: Option<Instant>,
}

/// Apache Iceberg REST v1 warehouse adapter backed by `goose-iceberg-catalog`'s [`RestCatalog`].
#[derive(Clone)]
pub struct RestWarehouse {
    endpoint: String,
    warehouse: Option<String>,
    prefix: Arc<OnceLock<String>>,
    default_namespace: Namespace,
    catalog_alias: Option<String>,
    auth: RestCatalogAuth,
    cached_oauth_token: Arc<Mutex<Option<CachedOAuthToken>>>,
    http: Client,
    last_runs: Arc<Mutex<BTreeMap<String, LastRun>>>,
    control_store: Arc<ControlStateStore>,
}

impl fmt::Debug for RestWarehouse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestWarehouse")
            .field("endpoint", &self.endpoint)
            .field("warehouse", &self.warehouse)
            .field("prefix", &self.prefix.get())
            .field("default_namespace", &self.default_namespace)
            .field("catalog_alias", &self.catalog_alias)
            .field("auth", &self.auth)
            .finish()
    }
}

#[derive(Debug, Deserialize)]
struct RestConfigResponse {
    #[serde(default)]
    defaults: BTreeMap<String, Value>,
    #[serde(default)]
    overrides: BTreeMap<String, Value>,
}

#[derive(Debug, Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
}

impl RestWarehouse {
    /// Opens an Iceberg REST v1 catalog adapter with validated endpoint and authentication.
    pub fn open(cfg: RestCatalogConfig, auth: RestCatalogAuth) -> Result<Self> {
        let endpoint = cfg.uri.trim().trim_end_matches('/').to_owned();
        let url = Url::parse(&endpoint).or_raise(|| {
            FlockError::new(format!("invalid iceberg_rest catalog URI `{}`", cfg.uri))
        })?;
        ensure!(
            url.host().is_some()
                && url.query().is_none()
                && url.fragment().is_none()
                && url.username().is_empty()
                && url.password().is_none()
                && (url.scheme() == "https"
                    || (url.scheme() == "http"
                        && matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "localhost")))),
            FlockError::new(format!(
                "iceberg_rest catalog URI `{}` must be https:// or a loopback http:// endpoint",
                cfg.uri
            ))
        );
        let default_namespace = parse_namespace_str(&cfg.namespace)?;
        let catalog_alias = cfg
            .catalog_alias
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let warehouse = cfg
            .warehouse
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let prefix_lock = OnceLock::new();
        if let Some(p) = cfg
            .prefix
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let _ = prefix_lock.set(p.trim_matches('/').to_owned());
        }
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(30))
            .build()
            .or_raise(|| FlockError::new("initializing iceberg_rest HTTP client"))?;

        let control_store = match warehouse.as_deref() {
            Some(wh)
                if wh.starts_with("s3://")
                    || wh.starts_with("file://")
                    || wh.starts_with("FILE://")
                    || std::path::Path::new(wh).is_absolute() =>
            {
                let uri = format!("{}/_gooseflow", wh.trim_end_matches('/'));
                ControlStateStore::open_uri(&uri, std::path::Path::new("."), None, None)
                    .map(Arc::new)
                    .unwrap_or_else(|_| Arc::new(ControlStateStore::in_memory("rest://_gooseflow")))
            }
            _ => Arc::new(ControlStateStore::in_memory("rest://_gooseflow")),
        };

        Ok(Self {
            endpoint,
            warehouse,
            prefix: Arc::new(prefix_lock),
            default_namespace,
            catalog_alias,
            auth,
            cached_oauth_token: Arc::new(Mutex::new(None)),
            http,
            last_runs: Arc::new(Mutex::new(BTreeMap::new())),
            control_store,
        })
    }

    /// Overrides the external [`ControlStateStore`] (`--state-uri` / `GOOSEFLOW_STATE_URI`).
    pub fn with_control_store(mut self, store: Arc<ControlStateStore>) -> Self {
        self.control_store = store;
        self
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn resolve_ident(&self, table: &str) -> Result<TableIdent> {
        parse_s3_cas_table_ident(
            table,
            &self.default_namespace,
            self.catalog_alias.as_deref(),
        )
    }

    fn clear_cached_oauth_token(&self) {
        *self
            .cached_oauth_token
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }

    fn resolve_bearer_token(&self) -> Result<Option<String>> {
        match &self.auth {
            RestCatalogAuth::None => Ok(None),
            RestCatalogAuth::Bearer(tok) => {
                ensure!(!tok.is_empty(), FlockError::new("empty REST bearer token"));
                Ok(Some(tok.clone()))
            }
            RestCatalogAuth::OAuth2 {
                token_url,
                client_id,
                client_secret,
                audience,
                scope,
            } => {
                {
                    let guard = self
                        .cached_oauth_token
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(cached) = guard.as_ref()
                        && cached
                            .refresh_at
                            .is_none_or(|deadline| Instant::now() < deadline)
                    {
                        return Ok(Some(cached.token.clone()));
                    }
                }
                let mut form: Vec<(&str, &str)> = vec![
                    ("grant_type", "client_credentials"),
                    ("client_id", client_id.as_str()),
                    ("client_secret", client_secret.as_str()),
                ];
                if let Some(sc) = scope.as_deref().filter(|s| !s.is_empty()) {
                    form.push(("scope", sc));
                }
                if let Some(aud) = audience.as_deref().filter(|s| !s.is_empty()) {
                    form.push(("audience", aud));
                }
                let form_body = form
                    .iter()
                    .map(|(k, v)| format!("{}={}", encode_segment(k), encode_segment(v)))
                    .collect::<Vec<_>>()
                    .join("&");
                let resp = self
                    .http
                    .post(token_url)
                    .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(form_body)
                    .send()
                    .or_raise(|| {
                        FlockError::new(format!(
                            "requesting OAuth2 token from `{token_url}` for iceberg_rest catalog"
                        ))
                    })?;
                ensure!(
                    resp.status().is_success(),
                    FlockError::new(format!(
                        "OAuth2 token endpoint `{token_url}` returned HTTP {}",
                        resp.status()
                    ))
                );
                let raw = resp
                    .bytes()
                    .or_raise(|| FlockError::new("reading OAuth2 token response body"))?;
                let parsed: OAuthTokenResponse = serde_json::from_slice(&raw)
                    .or_raise(|| FlockError::new("parsing OAuth2 token response JSON"))?;
                ensure!(
                    !parsed.access_token.is_empty(),
                    FlockError::new("OAuth2 token endpoint returned empty access_token")
                );
                let refresh_at = parsed.expires_in.map(|secs| {
                    let skew = secs.min(120) / 2;
                    let ttl = Duration::from_secs(secs.saturating_sub(skew));
                    Instant::now().checked_add(ttl).unwrap_or_else(Instant::now)
                });
                *self
                    .cached_oauth_token
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(CachedOAuthToken {
                    token: parsed.access_token.clone(),
                    refresh_at,
                });
                Ok(Some(parsed.access_token))
            }
        }
    }

    fn send_get_with_oauth_retry(
        &self,
        url: &str,
        error_ctx: &str,
    ) -> Result<reqwest::blocking::Response> {
        let mut attempt = 0u8;
        loop {
            let mut req = self.http.get(url);
            if let Some(tok) = self.resolve_bearer_token()? {
                let mut val = HeaderValue::from_str(&format!("Bearer {tok}"))
                    .or_raise(|| FlockError::new("invalid REST bearer token header"))?;
                val.set_sensitive(true);
                req = req.header(AUTHORIZATION, val);
            }
            let resp = req
                .send()
                .or_raise(|| FlockError::new(error_ctx.to_owned()))?;
            if resp.status() == StatusCode::UNAUTHORIZED
                && matches!(self.auth, RestCatalogAuth::OAuth2 { .. })
            {
                self.clear_cached_oauth_token();
                if attempt == 0 {
                    attempt = 1;
                    continue;
                }
            }
            return Ok(resp);
        }
    }

    fn resolve_prefix(&self) -> Result<&str> {
        if let Some(p) = self.prefix.get() {
            return Ok(p.as_str());
        }
        let mut config_url = format!("{}/v1/config", self.endpoint);
        if let Some(wh) = &self.warehouse {
            config_url.push_str("?warehouse=");
            config_url.push_str(&encode_segment(wh));
        }
        let resp = self.send_get_with_oauth_retry(
            &config_url,
            &format!("fetching iceberg_rest config from `{config_url}`"),
        )?;
        let discovered = if resp.status().is_success() {
            let raw = resp
                .bytes()
                .or_raise(|| FlockError::new("reading iceberg_rest /v1/config response"))?;
            let cfg: RestConfigResponse = serde_json::from_slice(&raw)
                .or_raise(|| FlockError::new("parsing iceberg_rest /v1/config response"))?;
            cfg.overrides
                .get("prefix")
                .or_else(|| cfg.defaults.get("prefix"))
                .and_then(Value::as_str)
                .map(|s| s.trim_matches('/').to_owned())
                .unwrap_or_default()
        } else if resp.status() == StatusCode::NOT_FOUND {
            String::new()
        } else {
            bail!(FlockError::new(format!(
                "iceberg_rest /v1/config returned HTTP {}",
                resp.status()
            )));
        };
        let _ = self.prefix.set(discovered);
        Ok(self.prefix.get().map_or("", String::as_str))
    }

    fn root_url(&self) -> Result<String> {
        let prefix = self.resolve_prefix()?;
        let mut root = format!("{}/v1", self.endpoint);
        for part in prefix.split('/').filter(|p| !p.is_empty()) {
            root.push('/');
            root.push_str(&encode_segment(part));
        }
        Ok(root)
    }

    fn load_table_raw(&self, table: &str) -> Result<Option<(TableIdent, String, Value)>> {
        let ident = self.resolve_ident(table)?;
        let root = self.root_url()?;
        let ns_encoded = encode_segment(&ident.namespace.levels().join("\u{1f}"));
        let url = format!(
            "{root}/namespaces/{ns_encoded}/tables/{}",
            encode_segment(&ident.name)
        );
        let resp = self.send_get_with_oauth_retry(
            &url,
            &format!("loading iceberg_rest table `{table}` ({ident}) from `{url}`"),
        )?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        ensure!(
            resp.status().is_success(),
            FlockError::new(format!(
                "iceberg_rest GET `{url}` returned HTTP {}",
                resp.status()
            ))
        );
        let raw = resp
            .bytes()
            .or_raise(|| FlockError::new(format!("reading iceberg_rest table `{table}` body")))?;
        let body: Value = serde_json::from_slice(&raw)
            .or_raise(|| FlockError::new(format!("parsing iceberg_rest table `{table}` JSON")))?;
        let meta_loc = body
            .get("metadata-location")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_raise(|| {
                FlockError::new(format!(
                    "iceberg_rest table `{table}` response missing metadata-location"
                ))
            })?
            .to_owned();
        let meta_raw = body.get("metadata").cloned().ok_or_raise(|| {
            FlockError::new(format!(
                "iceberg_rest table `{table}` response missing inline metadata"
            ))
        })?;
        let validated = TableMetadata::validate(meta_raw).map_err(|e| {
            FlockError::new(format!(
                "validating iceberg_rest metadata for `{table}` ({ident}): {e:#}"
            ))
        })?;
        Ok(Some((ident, meta_loc, validated.json().clone())))
    }

    fn rest_catalog_for(&self, ident: &TableIdent, location: &str) -> Result<RestCatalog> {
        let prefix = self.resolve_prefix()?;
        let ns_refs: Vec<&str> = ident
            .namespace
            .levels()
            .iter()
            .map(String::as_str)
            .collect();
        let mut catalog = RestCatalog::new(
            &self.endpoint,
            prefix,
            &ns_refs,
            &ident.name,
            location,
            Arc::new(RestMetadataOnlyIo),
        )
        .map_err(|e| FlockError::new(format!("initializing RestCatalog for `{ident}`: {e:#}")))?;
        if let Some(tok) = self.resolve_bearer_token()? {
            catalog = catalog
                .with_bearer_token(&tok)
                .map_err(|e| FlockError::new(format!("configuring RestCatalog auth: {e:#}")))?;
        }
        Ok(catalog)
    }

    /// Reads the current committed Iceberg metadata JSON for `table`, or `None` if absent.
    pub fn load_table_metadata(&self, table: &str) -> Result<Option<Value>> {
        Ok(self.load_table_raw(table)?.map(|(_, _, meta)| meta))
    }

    /// Extracts active column names from the current Iceberg schema of `table`.
    pub fn schema_column_names(&self, table: &str) -> Result<Vec<String>> {
        let Some(meta) = self.load_table_metadata(table)? else {
            return Ok(Vec::new());
        };
        Ok(iceberg_schema_column_names_from_metadata(&meta))
    }

    /// Verifies a published sink path returned by Flock for a REST-managed table.
    pub fn check_sink_path_within_warehouse(&self, sink_path: &str) -> Result<()> {
        ensure!(
            !sink_path.trim().is_empty(),
            FlockError::new("Flock publish returned empty sink path for iceberg_rest table")
        );
        Ok(())
    }

    /// Atomically updates GooseFlow watermarks and source `table-uuid` lineage
    /// via `goose-iceberg-catalog`'s [`RestCatalog::compare_and_swap`].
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

    /// Records per-table `LastRun` diagnostics in memory for the current process.
    pub fn persist_last_run(&self, table: &str, run: &LastRun) -> Result<()> {
        self.last_runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(table.to_owned(), run.clone());
        Ok(())
    }

    /// Loads per-table `LastRun` diagnostics recorded in the current process.
    pub fn load_last_run(&self, table: &str) -> Result<Option<LastRun>> {
        Ok(self
            .last_runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(table)
            .cloned())
    }

    /// Publishes Iceberg views through `goose-iceberg-catalog`'s [`RestCatalog`] (`ViewCatalog`).
    pub fn publish_views(
        &self,
        views: &[crate::ViewModel],
        executor: &impl crate::FlockExecutor,
    ) -> Result<Vec<(String, ViewPublishOutcome)>> {
        let dummy_ident = TableIdent::new(self.default_namespace.clone(), "_views")
            .map_err(|e| FlockError::new(format!("building view catalog ident: {e}")))?;
        let rest = self.rest_catalog_for(&dummy_ident, "rest://views")?;
        let res = crate::s3_cas::publish(
            &rest,
            self.catalog_alias.as_deref(),
            |name| self.resolve_ident(name),
            views,
            executor,
        );
        if let Err(ref err) = res
            && matches!(self.auth, RestCatalogAuth::OAuth2 { .. })
            && format!("{err:?}").contains("401")
        {
            self.clear_cached_oauth_token();
        }
        res
    }

    pub fn canonical_control_table_name(&self, table: &str) -> Result<String> {
        let ident = self.resolve_ident(table)?;
        let ns = ident.namespace.levels().join(".");
        Ok(match self.catalog_alias.as_deref() {
            Some(alias) => format!("{alias}.{ns}.{}", ident.name),
            None => format!("{ns}.{}", ident.name),
        })
    }

    pub fn load_control(&self, table: &str) -> Result<Option<TableControlRecord>> {
        let canonical = self.canonical_control_table_name(table)?;
        self.control_store.load(&canonical)
    }

    pub fn clear_recompute(&self, table: &str, fulfilled_snapshot_id: Option<i64>) -> Result<bool> {
        let canonical = self.canonical_control_table_name(table)?;
        self.control_store
            .clear_recompute(&canonical, fulfilled_snapshot_id)
    }

    /// Applies `pause`, `resume`, or `recompute` to external CAS control records with
    /// ZERO mutations to business data table `metadata.json`.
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
        self.control_store.apply_op(
            &canonical,
            op,
            reason,
            snap,
            legacy_seed.as_ref(),
            has_legacy,
        )?;
        Ok(())
    }

    fn commit_table_properties(
        &self,
        table: &str,
        expected_snapshot_id: i64,
        updates: &BTreeMap<String, String>,
        removals: &[&str],
    ) -> Result<()> {
        let Some((ident, meta_loc, mut meta)) = self.load_table_raw(table)? else {
            bail!(FlockError::new(format!(
                "iceberg_rest table `{table}` not found for lineage commit"
            )));
        };
        let actual_snap_id = meta
            .get("current-snapshot-id")
            .and_then(Value::as_i64)
            .filter(|&id| id > 0)
            .unwrap_or(0);
        ensure!(
            actual_snap_id == expected_snapshot_id,
            FlockError::new(format!(
                "iceberg_rest snapshot mismatch for `{table}` ({ident}): expected {expected_snapshot_id}, found {actual_snap_id}"
            ))
        );
        let location = meta
            .get("location")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_raise(|| {
                FlockError::new(format!(
                    "iceberg_rest table `{table}` ({ident}) missing location"
                ))
            })?
            .to_owned();

        let prior_validated = TableMetadata::validate(meta.clone()).map_err(|e| {
            FlockError::new(format!("validating prior metadata for `{table}`: {e:#}"))
        })?;
        let prior = table_properties(&prior_validated);
        let origin = WriteOrigin::managed(MANAGED_BY_GOOSEFLOW);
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
                if k == MANAGED_BY_PROPERTY {
                    continue;
                }
                props.insert(k.clone(), Value::String(v.clone()));
            }
        }
        root_obj.insert("last-updated-ms".to_owned(), Value::from(next_ts));

        let next_validated = TableMetadata::validate(meta).map_err(|e| {
            FlockError::new(format!(
                "validating updated iceberg_rest metadata for `{table}` ({ident}): {e:#}"
            ))
        })?;
        let bytes = next_validated.to_bytes().map_err(|e| {
            FlockError::new(format!(
                "serializing metadata for `{table}` ({ident}): {e:#}"
            ))
        })?;
        let rest = self.rest_catalog_for(&ident, &location)?;
        rest.compare_and_swap(Some(&meta_loc), &bytes)
            .map_err(|e| {
                if matches!(self.auth, RestCatalogAuth::OAuth2 { .. })
                    && format!("{e:#}").contains("401")
                {
                    self.clear_cached_oauth_token();
                }
                FlockError::new(format!(
                    "committing iceberg_rest properties for `{table}` ({ident}): {e:#}"
                ))
            })?;
        Ok(())
    }
}
