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

//! Lightweight HTTP/HTTPS client matching GooseDB Flock's `/api/v1/jobs` wire API.

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use reqwest::Method;
use reqwest::Url;
use reqwest::blocking::Client;
use reqwest::header::AUTHORIZATION;
use reqwest::header::CONNECTION;
use reqwest::header::CONTENT_LENGTH;
use reqwest::header::CONTENT_TYPE;
use reqwest::header::HeaderName;
use reqwest::header::HeaderValue;
use reqwest::header::RETRY_AFTER;
use serde::Deserialize;
use serde::Serialize;

use crate::error::FlockError;
use crate::error::OptionExt;
use crate::error::Result;
use crate::error::ResultExt;
use crate::error::bail;
use crate::error::ensure;
use crate::sql_model::PriorityTier;

const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_MAX_TRANSIENT_RETRIES: usize = 4;
const DEFAULT_RETRY_BASE_DELAY: Duration = Duration::from_millis(100);
const DEFAULT_RETRY_MAX_DELAY: Duration = Duration::from_secs(2);

static JITTER_SEQ: AtomicU64 = AtomicU64::new(1);

fn default_max_transient_retries() -> usize {
    DEFAULT_MAX_TRANSIENT_RETRIES
}

fn default_retry_base_delay() -> Duration {
    DEFAULT_RETRY_BASE_DELAY
}

fn default_retry_max_delay() -> Duration {
    DEFAULT_RETRY_MAX_DELAY
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantPriorityMap {
    pub p0: String,
    pub p1: String,
    pub p2: String,
}

impl Default for TenantPriorityMap {
    fn default() -> Self {
        Self {
            p0: "gooseflow-p0".into(),
            p1: "gooseflow-p1".into(),
            p2: "gooseflow-p2".into(),
        }
    }
}

impl TenantPriorityMap {
    pub fn tenant_for(&self, prio: PriorityTier) -> &str {
        match prio {
            PriorityTier::P0 => &self.p0,
            PriorityTier::P1 => &self.p1,
            PriorityTier::P2 => &self.p2,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlockClientConfig {
    /// Base `http(s)://host:port` (or `host:port`) of the Flock `goose serve` coordinator.
    pub endpoint: String,
    pub bearer_token: Option<String>,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub poll_wait_ms: u64,
    pub max_poll_rounds: usize,
    /// Maximum retry attempts on transient HTTP `429` / `503` responses.
    #[serde(default = "default_max_transient_retries")]
    pub max_transient_retries: usize,
    /// Base backoff delay for transient HTTP `429` / `503` retries.
    #[serde(default = "default_retry_base_delay")]
    pub retry_base_delay: Duration,
    /// Upper bound on backoff delay for transient HTTP `429` / `503` retries.
    #[serde(default = "default_retry_max_delay")]
    pub retry_max_delay: Duration,
    /// Optional additional PEM-encoded root CA certificate(s) for HTTPS endpoints.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_ca_pem: Option<String>,
}

impl FlockClientConfig {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            bearer_token: None,
            connect_timeout: Duration::from_secs(5),
            read_timeout: Duration::from_secs(30),
            poll_wait_ms: 2_000,
            max_poll_rounds: 150,
            max_transient_retries: DEFAULT_MAX_TRANSIENT_RETRIES,
            retry_base_delay: DEFAULT_RETRY_BASE_DELAY,
            retry_max_delay: DEFAULT_RETRY_MAX_DELAY,
            root_ca_pem: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct JobLimits {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_limit: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_scan_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OriginKind {
    Adhoc,
    Managed,
    Override,
}

#[derive(Clone, Debug)]
pub struct ManagedOrigin {
    pub managed: String,
    kind: OriginKind,
}

impl PartialEq for ManagedOrigin {
    fn eq(&self, other: &Self) -> bool {
        match (self.kind, other.kind) {
            (OriginKind::Adhoc, OriginKind::Adhoc)
            | (OriginKind::Override, OriginKind::Override) => true,
            (OriginKind::Managed, OriginKind::Managed) => self.managed == other.managed,
            _ => false,
        }
    }
}

impl Eq for ManagedOrigin {}

impl ManagedOrigin {
    /// Constructs an unmanaged ad-hoc writer origin (`"adhoc"`).
    pub fn adhoc() -> Self {
        Self {
            managed: String::new(),
            kind: OriginKind::Adhoc,
        }
    }

    /// Constructs a managed writer origin (`{"managed": "<owner>"}`).
    pub fn managed(owner: impl Into<String>) -> Self {
        Self {
            managed: owner.into(),
            kind: OriginKind::Managed,
        }
    }

    /// Constructs an operator override origin (`"override"`).
    pub fn override_origin() -> Self {
        Self {
            managed: String::new(),
            kind: OriginKind::Override,
        }
    }

    /// Returns `true` when this origin represents an unmanaged ad-hoc write.
    pub fn is_adhoc(&self) -> bool {
        self.kind == OriginKind::Adhoc
    }

    /// Returns `true` when this origin authorizes cross-manager override writes.
    pub fn is_override(&self) -> bool {
        self.kind == OriginKind::Override
    }

    /// Returns the managed component name for [`Self::managed`] origins,
    /// or `None` for `"adhoc"` and `"override"`.
    pub fn managed_owner(&self) -> Option<&str> {
        (self.kind == OriginKind::Managed).then_some(self.managed.as_str())
    }

    /// Converts an Iceberg catalog [`goose_iceberg_catalog::WriteOrigin`] to the Flock wire format.
    pub fn from_write_origin(origin: &goose_iceberg_catalog::WriteOrigin) -> Self {
        match origin {
            goose_iceberg_catalog::WriteOrigin::Adhoc => Self::adhoc(),
            goose_iceberg_catalog::WriteOrigin::Managed(owner) => Self::managed(owner),
            goose_iceberg_catalog::WriteOrigin::Override => Self::override_origin(),
        }
    }
}

impl Serialize for ManagedOrigin {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match self.kind {
            OriginKind::Adhoc => serializer.serialize_str("adhoc"),
            OriginKind::Override => serializer.serialize_str("override"),
            OriginKind::Managed => {
                use serde::ser::SerializeMap;
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("managed", &self.managed)?;
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for ManagedOrigin {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct ManagedMap {
            managed: String,
        }
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum WireOrigin {
            Str(String),
            Map(ManagedMap),
        }
        match WireOrigin::deserialize(deserializer)? {
            WireOrigin::Str(s) if s == "adhoc" => Ok(Self::adhoc()),
            WireOrigin::Str(s) if s == "override" => Ok(Self::override_origin()),
            WireOrigin::Str(s) => Err(serde::de::Error::custom(format!(
                "unsupported write_origin string `{s}`"
            ))),
            WireOrigin::Map(m) => Ok(Self::managed(m.managed)),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlockJobRequest {
    /// Manager identity for writes submitted to Flock.
    #[serde(default = "gooseflow_origin", skip_serializing_if = "Option::is_none")]
    pub write_origin: Option<ManagedOrigin>,
    pub sql: String,
    /// Per-request priority/scheduler tenant forwarded via `X-Goose-Tenant`
    /// when no explicit client-level `--tenant` override is configured.
    #[serde(skip)]
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub limits: JobLimits,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result_mode: Option<String>,
    /// Read-only, materialized upstream job results keyed by SQL alias.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub inputs: BTreeMap<String, String>,
}

pub(crate) fn gooseflow_origin() -> Option<ManagedOrigin> {
    Some(ManagedOrigin::managed(
        goose_iceberg_catalog::MANAGED_BY_GOOSEFLOW,
    ))
}

impl Default for FlockJobRequest {
    fn default() -> Self {
        Self {
            write_origin: gooseflow_origin(),
            sql: String::new(),
            tenant_id: None,
            limits: JobLimits::default(),
            idempotency_key: None,
            wait_ms: None,
            result_mode: None,
            inputs: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FlockJobState {
    Queued,
    Provisioning,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

fn job_id_from_wire<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<String, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum WireId {
        Text(String),
        Number(u64),
    }
    match WireId::deserialize(d)? {
        WireId::Number(id) => Ok(id.to_string()),
        WireId::Text(id)
            if !id.is_empty()
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')) =>
        {
            Ok(id)
        }
        _ => Err(serde::de::Error::custom("invalid Flock job id")),
    }
}

impl FlockJobState {
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlockColumnSchema {
    pub name: String,
    #[serde(default)]
    pub data_type: Option<serde_json::Value>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlockSinkSummary {
    #[serde(default)]
    pub target_path: Option<String>,
    #[serde(default)]
    pub snapshot_id: Option<i64>,
    #[serde(default)]
    pub rows_written: u64,
    #[serde(default)]
    pub files_written: u64,
    #[serde(default)]
    pub bytes_written: u64,
    #[serde(default)]
    pub format_version: Option<u8>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FlockJobRecord {
    #[serde(deserialize_with = "job_id_from_wire")]
    pub job_id: String,
    pub state: FlockJobState,
    #[serde(default)]
    pub tenant_id: String,
    #[serde(default)]
    pub sql: String,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub wall_ms: f64,
    #[serde(default)]
    pub total_rows: usize,
    #[serde(default)]
    pub bytes_scanned: u64,
    #[serde(default)]
    pub pruned_files: u64,
    #[serde(default)]
    pub needed_workers: usize,
    #[serde(default, rename = "schema")]
    pub columns: Vec<FlockColumnSchema>,
    #[serde(default)]
    pub sink_summary: Option<FlockSinkSummary>,
    #[serde(default)]
    pub result_uri: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub error_code: Option<String>,
}

pub trait FlockExecutor {
    fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord>;
    fn poll(&self, job_id: &str, wait_ms: u64, tenant_id: Option<&str>) -> Result<FlockJobRecord>;
    fn cancel(&self, job_id: &str, tenant_id: Option<&str>) -> Result<FlockJobRecord>;

    /// Maximum poll rounds before cancelling a non-terminal job.
    fn max_poll_rounds(&self) -> usize {
        150
    }

    /// Default long-poll `wait_ms` when [`FlockJobRequest::wait_ms`] is unset.
    fn default_poll_wait_ms(&self) -> u64 {
        2_000
    }

    fn submit_and_wait(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
        self.submit_and_wait_with_deadline(req, None)
    }

    fn submit_and_wait_with_deadline(
        &self,
        req: &FlockJobRequest,
        deadline: Option<Instant>,
    ) -> Result<FlockJobRecord> {
        let default_wait = self.default_poll_wait_ms().clamp(1, 5_000);
        let mut submit_req = req.clone();
        if let Some(dl) = deadline {
            let rem = dl
                .checked_duration_since(Instant::now())
                .ok_or_raise(|| FlockError::new("Flock job deadline expired before submission"))?;
            let rem_ms = u64::try_from(rem.as_millis()).unwrap_or(u64::MAX).max(1);
            submit_req.wait_ms = Some(submit_req.wait_ms.unwrap_or(default_wait).min(rem_ms));
        }
        let mut record = self.submit(&submit_req)?;
        let expected_job_id = record.job_id.clone();
        let base_wait_ms = req.wait_ms.unwrap_or(default_wait).min(5_000);
        for _ in 0..self.max_poll_rounds() {
            if record.state.is_terminal() {
                return Ok(record);
            }
            let poll_wait_ms = if let Some(dl) = deadline {
                let Some(rem) = dl.checked_duration_since(Instant::now()) else {
                    let _ = self.cancel(&expected_job_id, req.tenant_id.as_deref());
                    bail!(FlockError::new(format!(
                        "Flock job {expected_job_id} exceeded deadline and was cancelled (last={:?})",
                        record.state
                    )));
                };
                if rem.is_zero() {
                    let _ = self.cancel(&expected_job_id, req.tenant_id.as_deref());
                    bail!(FlockError::new(format!(
                        "Flock job {expected_job_id} exceeded deadline and was cancelled (last={:?})",
                        record.state
                    )));
                }
                u64::try_from(rem.as_millis())
                    .unwrap_or(u64::MAX)
                    .clamp(1, base_wait_ms)
            } else {
                base_wait_ms
            };
            record = match self.poll(&expected_job_id, poll_wait_ms, req.tenant_id.as_deref()) {
                Ok(rec) => rec,
                Err(err)
                    if deadline.is_some_and(|dl| {
                        dl.saturating_duration_since(Instant::now()) <= Duration::from_millis(50)
                    }) =>
                {
                    let _ = self.cancel(&expected_job_id, req.tenant_id.as_deref());
                    return Err(err);
                }
                Err(err) => return Err(err),
            };
            ensure!(
                record.job_id == expected_job_id,
                FlockError::new(format!(
                    "Flock poll job_id mismatch: expected `{expected_job_id}`, got `{}`",
                    record.job_id
                ))
            );
        }
        if record.state.is_terminal() {
            return Ok(record);
        }
        let _ = self.cancel(&expected_job_id, req.tenant_id.as_deref());
        bail!(FlockError::new(format!(
            "Flock job {expected_job_id} did not reach terminal state and was cancelled (last={:?})",
            record.state
        )))
    }
}

/// HTTP/HTTPS Flock client targeting `goose serve`'s `/api/v1/jobs` via `reqwest` + `rustls`.
pub struct HttpFlockClient {
    config: FlockClientConfig,
    base_url: String,
    http: Client,
    tenant: Option<String>,
    deadline: Option<Instant>,
    coordinators: Mutex<BTreeMap<String, String>>,
}

fn normalize_endpoint_url(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    ensure!(
        !trimmed.is_empty() && !trimmed.contains(['\r', '\n']),
        FlockError::new(format!(
            "HttpFlockClient expects http(s)://host:port or host:port, got `{raw}`"
        ))
    );
    let candidate = if trimmed.contains("://") {
        trimmed.to_owned()
    } else {
        format!("http://{trimmed}")
    };
    let parsed = Url::parse(&candidate).or_raise(|| {
        FlockError::new(format!(
            "HttpFlockClient expects http(s)://host:port or host:port, got `{raw}`"
        ))
    })?;
    ensure!(
        matches!(parsed.scheme(), "http" | "https")
            && parsed.host().is_some()
            && parsed.username().is_empty()
            && parsed.password().is_none()
            && parsed.query().is_none()
            && parsed.fragment().is_none(),
        FlockError::new(format!(
            "HttpFlockClient expects http(s)://host:port or host:port, got `{raw}`"
        ))
    );
    Ok(candidate)
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn jittered_backoff(
    attempt: usize,
    base: Duration,
    max_delay: Duration,
    retry_after: Option<Duration>,
) -> Duration {
    let cap = max_delay.max(base).max(Duration::from_millis(1));
    let base_ms = u64::try_from(base.as_millis()).unwrap_or(u64::MAX).max(1);
    let cap_ms = u64::try_from(cap.as_millis())
        .unwrap_or(u64::MAX)
        .max(base_ms);
    let shift = u32::try_from(attempt.min(20)).unwrap_or(20);
    let exp_ms = base_ms.saturating_mul(1u64 << shift).min(cap_ms);
    let target_ms = match retry_after {
        Some(ra) => {
            let ra_ms = u64::try_from(ra.as_millis()).unwrap_or(u64::MAX);
            exp_ms.max(ra_ms).min(cap_ms)
        }
        None => exp_ms,
    };
    let seq = JITTER_SEQ.fetch_add(1, Ordering::Relaxed);
    let entropy = splitmix64(seq ^ (u64::try_from(attempt).unwrap_or(0) << 32));
    // Half-to-full bounded jitter in [50%, 100%] of target_ms.
    let half = (target_ms / 2).max(1);
    let span = target_ms.saturating_sub(half).saturating_add(1);
    let jittered = half.saturating_add(entropy % span);
    Duration::from_millis(jittered.min(cap_ms).max(1))
}

fn parse_retry_after(value: &HeaderValue) -> Option<Duration> {
    let raw = value.to_str().ok()?.trim();
    raw.parse::<u64>().ok().map(Duration::from_secs)
}

fn format_error_detail(resp: &[u8]) -> String {
    if let Ok(val) = serde_json::from_slice::<serde_json::Value>(resp)
        && let Some(code) = val.get("error_code").and_then(serde_json::Value::as_str)
        && !code.is_empty()
    {
        if let Some(msg) = val
            .get("error")
            .or_else(|| val.get("message"))
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
        {
            return format!("[{code}] {msg}");
        }
        return format!("[{code}] {}", String::from_utf8_lossy(resp));
    }
    String::from_utf8_lossy(resp).into_owned()
}

struct RawHttpResponse {
    status: u16,
    body: Vec<u8>,
    coordinator: Option<String>,
    retry_after: Option<Duration>,
}

impl HttpFlockClient {
    pub fn new(config: FlockClientConfig) -> Result<Self> {
        let base_url = normalize_endpoint_url(&config.endpoint)?;
        if let Some(tok) = &config.bearer_token {
            ensure!(
                !tok.contains(['\r', '\n']),
                FlockError::new("invalid HTTP bearer token")
            );
        }
        let mut builder = Client::builder()
            .connect_timeout(config.connect_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .http1_title_case_headers()
            .pool_max_idle_per_host(0);
        if let Some(pem) = &config.root_ca_pem {
            let certs = reqwest::Certificate::from_pem_bundle(pem.as_bytes())
                .or_raise(|| FlockError::new("parsing Flock root CA PEM certificate bundle"))?;
            ensure!(
                !certs.is_empty(),
                FlockError::new("Flock root CA PEM certificate bundle is empty")
            );
            for cert in certs {
                builder = builder.add_root_certificate(cert);
            }
        }
        let http = builder
            .build()
            .or_raise(|| FlockError::new("initializing Flock HTTP/HTTPS client"))?;
        Ok(Self {
            config,
            base_url,
            http,
            tenant: None,
            deadline: None,
            coordinators: Mutex::default(),
        })
    }

    /// Returns the normalized `http(s)://...` base endpoint URL.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn with_tenant(mut self, tenant: Option<String>) -> Self {
        self.tenant = tenant;
        self
    }

    pub fn with_deadline(mut self, deadline: Option<Instant>) -> Self {
        self.deadline = deadline;
        self
    }

    fn routes(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, String>> {
        self.coordinators
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn effective_tenant<'a>(&'a self, request_tenant: Option<&'a str>) -> Option<&'a str> {
        self.tenant
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| request_tenant.map(str::trim).filter(|s| !s.is_empty()))
    }

    fn request_once(
        &self,
        method: Method,
        path: &str,
        job: Option<&str>,
        request_tenant: Option<&str>,
        body: Option<&[u8]>,
        step_timeout: Duration,
    ) -> Result<RawHttpResponse> {
        let effective_tenant = self.effective_tenant(request_tenant);
        ensure!(
            !path.contains(['\r', '\n'])
                && effective_tenant.is_none_or(|v| !v.contains(['\r', '\n']))
                && self
                    .config
                    .bearer_token
                    .as_deref()
                    .is_none_or(|v| !v.contains(['\r', '\n'])),
            FlockError::new("invalid HTTP parameter")
        );

        let url = format!("{}{path}", self.base_url);
        let payload = body.unwrap_or(&[]);
        let needs_content_length = body.is_some() || method == Method::DELETE;
        let mut req = self
            .http
            .request(method, &url)
            .timeout(step_timeout)
            .header(CONNECTION, "close");

        if needs_content_length {
            req = req.header(CONTENT_LENGTH, payload.len());
        }
        if body.is_some() {
            req = req
                .header(CONTENT_TYPE, "application/json")
                .body(payload.to_vec());
        }
        if let Some(id) = job
            && let Some(route) = self.routes().get(id).cloned()
        {
            ensure!(
                !route.contains(['\r', '\n']),
                FlockError::new("invalid coordinator")
            );
            let name = HeaderName::from_static("x-goose-coordinator-id");
            let val = HeaderValue::from_str(&route)
                .or_raise(|| FlockError::new("invalid X-Goose-Coordinator-Id header"))?;
            req = req.header(name, val);
        }
        if let Some(tid) = effective_tenant {
            let name = HeaderName::from_static("x-goose-tenant");
            let val = HeaderValue::from_str(tid)
                .or_raise(|| FlockError::new("invalid X-Goose-Tenant header"))?;
            req = req.header(name, val);
        }
        if let Some(tok) = &self.config.bearer_token {
            let mut val = HeaderValue::from_str(&format!("Bearer {tok}"))
                .or_raise(|| FlockError::new("invalid Authorization header"))?;
            val.set_sensitive(true);
            req = req.header(AUTHORIZATION, val);
        }

        let resp = req.send().or_raise(|| {
            FlockError::new(format!("sending Flock HTTP request to {}", self.base_url))
        })?;
        let status = resp.status().as_u16();
        let coordinator = match resp.headers().get("x-goose-coordinator-id") {
            Some(v) => {
                let s = v.to_str().or_raise(|| {
                    FlockError::new("invalid X-Goose-Coordinator-Id response header")
                })?;
                ensure!(
                    !s.contains(['\r', '\n']),
                    FlockError::new("invalid coordinator")
                );
                Some(s.trim().to_owned())
            }
            None => None,
        };
        let retry_after = resp.headers().get(RETRY_AFTER).and_then(parse_retry_after);
        if let Some(cl) = resp.content_length() {
            ensure!(
                cl <= MAX_RESPONSE_BYTES as u64,
                FlockError::new(format!(
                    "Flock declared Content-Length {cl} exceeding {MAX_RESPONSE_BYTES} byte cap"
                ))
            );
        }

        let mut resp_body = Vec::new();
        resp.take((MAX_RESPONSE_BYTES + 1) as u64)
            .read_to_end(&mut resp_body)
            .or_raise(|| FlockError::new("truncated or unreadable HTTP response from Flock"))?;
        ensure!(
            resp_body.len() <= MAX_RESPONSE_BYTES,
            FlockError::new(format!(
                "Flock response exceeded {MAX_RESPONSE_BYTES} byte cap"
            ))
        );
        Ok(RawHttpResponse {
            status,
            body: resp_body,
            coordinator,
            retry_after,
        })
    }

    fn request(
        &self,
        method: Method,
        path: &str,
        job: Option<&str>,
        request_tenant: Option<&str>,
        body: Option<&[u8]>,
        apply_work_deadline: bool,
    ) -> Result<(u16, Vec<u8>, Option<String>)> {
        let max_retries = self.config.max_transient_retries;
        for attempt in 0..=max_retries {
            let now = Instant::now();
            let step_timeout = if apply_work_deadline && let Some(dl) = self.deadline {
                let rem = dl.checked_duration_since(now).ok_or_raise(|| {
                    FlockError::new("Flock HTTP request deadline expired before connect")
                })?;
                ensure!(
                    !rem.is_zero(),
                    FlockError::new("Flock HTTP request deadline expired before connect")
                );
                rem.min(self.config.read_timeout)
                    .max(Duration::from_millis(1))
            } else if !apply_work_deadline && self.deadline.is_some() {
                // Bounded cleanup timeout for cancel requests running inside Lambda's 2s reserve.
                self.config.read_timeout.min(Duration::from_secs(1))
            } else {
                self.config.read_timeout
            };

            let RawHttpResponse {
                status,
                body: resp_body,
                coordinator,
                retry_after,
            } = self.request_once(
                method.clone(),
                path,
                job,
                request_tenant,
                body,
                step_timeout,
            )?;
            let is_transient = status == 429 || status == 503;
            if is_transient && attempt < max_retries {
                let delay = jittered_backoff(
                    attempt,
                    self.config.retry_base_delay,
                    self.config.retry_max_delay,
                    retry_after,
                );
                if apply_work_deadline && let Some(dl) = self.deadline {
                    let Some(rem) = dl.checked_duration_since(Instant::now()) else {
                        return Ok((status, resp_body, coordinator));
                    };
                    if rem <= delay {
                        return Ok((status, resp_body, coordinator));
                    }
                }
                std::thread::sleep(delay);
                continue;
            }
            return Ok((status, resp_body, coordinator));
        }
        unreachable!("retry loop always returns on attempt == max_retries")
    }
}

fn decode_job(bytes: &[u8]) -> Result<FlockJobRecord> {
    let data: serde_json::Value =
        serde_json::from_slice(bytes).or_raise(|| FlockError::new("invalid job response"))?;
    ensure!(
        data["state"] != "SUCCEEDED" || data["total_rows"].is_u64(),
        FlockError::new("completed job missing total_rows")
    );
    serde_json::from_value(data).or_raise(|| FlockError::new("parsing Flock job"))
}

impl FlockExecutor for HttpFlockClient {
    fn max_poll_rounds(&self) -> usize {
        self.config.max_poll_rounds
    }

    fn default_poll_wait_ms(&self) -> u64 {
        self.config.poll_wait_ms
    }

    fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
        let body =
            serde_json::to_vec(req).or_raise(|| FlockError::new("serializing FlockJobRequest"))?;
        let (status, resp, route) = self.request(
            Method::POST,
            "/api/v1/jobs",
            None,
            req.tenant_id.as_deref(),
            Some(&body),
            true,
        )?;
        ensure!(
            status == 200 || status == 202,
            FlockError::new(format!(
                "Flock submit failed ({status}): {}",
                format_error_detail(&resp)
            ))
        );
        let record = decode_job(&resp)?;
        if let Some(route) = route
            && !record.state.is_terminal()
        {
            self.routes().insert(record.job_id.clone(), route);
        }
        if record.state.is_terminal() {
            self.routes().remove(&record.job_id);
        }
        Ok(record)
    }

    fn poll(&self, job_id: &str, wait_ms: u64, tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        let path = format!("/api/v1/jobs/{job_id}?wait_ms={wait_ms}");
        let (status, resp, _) =
            self.request(Method::GET, &path, Some(job_id), tenant_id, None, true)?;
        ensure!(
            status == 200,
            FlockError::new(format!(
                "Flock poll failed ({status}): {}",
                format_error_detail(&resp)
            ))
        );
        let record = decode_job(&resp)?;
        ensure!(
            record.job_id == job_id,
            FlockError::new(format!(
                "Flock poll job_id mismatch: expected `{job_id}`, got `{}`",
                record.job_id
            ))
        );
        if record.state.is_terminal() {
            self.routes().remove(&record.job_id);
        }
        Ok(record)
    }

    fn cancel(&self, job_id: &str, tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        let path = format!("/api/v1/jobs/{job_id}");
        let (status, resp, _) =
            self.request(Method::DELETE, &path, Some(job_id), tenant_id, None, false)?;
        ensure!(
            status == 200,
            FlockError::new(format!(
                "Flock cancel failed ({status}): {}",
                format_error_detail(&resp)
            ))
        );
        let record = decode_job(&resp)?;
        ensure!(
            record.job_id == job_id,
            FlockError::new("cancel job_id mismatch")
        );
        if record.state.is_terminal() {
            self.routes().remove(&record.job_id);
        }
        Ok(record)
    }
}

/// Deterministic in-memory Flock executor for local tests & offline cascade verification.
#[derive(Default)]
pub struct InMemoryFlockExecutor {
    next_id: Mutex<u64>,
    next_snapshot_id: Mutex<i64>,
    pub submitted: Mutex<Vec<FlockJobRequest>>,
    by_idempotency: Mutex<BTreeMap<String, FlockJobRecord>>,
}

impl FlockExecutor for InMemoryFlockExecutor {
    fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
        if let Some(key) = &req.idempotency_key
            && let Some(existing) = self.by_idempotency.lock().unwrap().get(key)
        {
            return Ok(existing.clone());
        }
        let mut id_guard = self.next_id.lock().unwrap();
        *id_guard += 1;
        let job_id = *id_guard;
        drop(id_guard);
        self.submitted.lock().unwrap().push(req.clone());
        let is_publish = req
            .sql
            .trim_start()
            .to_ascii_uppercase()
            .starts_with("CREATE OR REPLACE TABLE ")
            || req
                .sql
                .trim_start()
                .to_ascii_uppercase()
                .starts_with("INSERT OVERWRITE ");
        let sink_summary = if is_publish {
            let mut snap_guard = self.next_snapshot_id.lock().unwrap();
            if *snap_guard < 1_000 {
                *snap_guard = 1_000;
            }
            *snap_guard += 1;
            Some(FlockSinkSummary {
                target_path: None,
                snapshot_id: Some(*snap_guard),
                rows_written: 10,
                files_written: 1,
                bytes_written: 1024,
                format_version: Some(3),
            })
        } else {
            None
        };
        let rec = FlockJobRecord {
            job_id: job_id.to_string(),
            state: FlockJobState::Succeeded,
            tenant_id: req.tenant_id.clone().unwrap_or_default(),
            sql: req.sql.clone(),
            idempotency_key: req.idempotency_key.clone(),
            wall_ms: 1.0,
            total_rows: 10,
            bytes_scanned: 1024,
            pruned_files: 1,
            needed_workers: 0,
            columns: vec![
                FlockColumnSchema {
                    name: "id".into(),
                    data_type: None,
                },
                FlockColumnSchema {
                    name: "amt".into(),
                    data_type: None,
                },
            ],
            sink_summary,
            result_uri: Some(format!("memory://jobs/{job_id}")),
            error: None,
            error_code: None,
        };
        if let Some(key) = &req.idempotency_key {
            self.by_idempotency
                .lock()
                .unwrap()
                .insert(key.clone(), rec.clone());
        }
        Ok(rec)
    }

    fn poll(&self, job_id: &str, _wait_ms: u64, tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        Ok(FlockJobRecord {
            job_id: job_id.to_string(),
            state: FlockJobState::Succeeded,
            tenant_id: tenant_id.unwrap_or_default().to_owned(),
            sql: String::new(),
            idempotency_key: None,
            wall_ms: 1.0,
            total_rows: 10,
            bytes_scanned: 1024,
            pruned_files: 1,
            needed_workers: 0,
            columns: Vec::new(),
            sink_summary: None,
            result_uri: None,
            error: None,
            error_code: None,
        })
    }

    fn cancel(&self, job_id: &str, tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        Ok(FlockJobRecord {
            job_id: job_id.to_string(),
            state: FlockJobState::Cancelled,
            tenant_id: tenant_id.unwrap_or_default().to_owned(),
            sql: String::new(),
            idempotency_key: None,
            wall_ms: 0.0,
            total_rows: 0,
            bytes_scanned: 0,
            pruned_files: 0,
            needed_workers: 0,
            columns: Vec::new(),
            sink_summary: None,
            result_uri: None,
            error: None,
            error_code: None,
        })
    }
}
