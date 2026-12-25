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

//! Lightweight HTTP client matching GooseDB Flock's `/api/v1/jobs` wire API.

use std::collections::BTreeMap;
use std::io::Read;
use std::io::Write;
use std::net::TcpStream;
use std::net::ToSocketAddrs;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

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
    /// Base `host:port` (or `http://host:port`) of the Flock `goose serve` coordinator.
    pub endpoint: String,
    pub bearer_token: Option<String>,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub poll_wait_ms: u64,
    pub max_poll_rounds: usize,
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
    /// Scheduler hint only. Gateway tenancy is configured separately.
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

    fn submit_and_wait(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
        self.submit_and_wait_with_deadline(req, None)
    }

    fn submit_and_wait_with_deadline(
        &self,
        req: &FlockJobRequest,
        deadline: Option<Instant>,
    ) -> Result<FlockJobRecord> {
        let mut submit_req = req.clone();
        if let Some(dl) = deadline {
            let rem = dl
                .checked_duration_since(Instant::now())
                .ok_or_raise(|| FlockError::new("Flock job deadline expired before submission"))?;
            let rem_ms = u64::try_from(rem.as_millis()).unwrap_or(u64::MAX).max(1);
            submit_req.wait_ms = Some(submit_req.wait_ms.unwrap_or(2_000).min(rem_ms));
        }
        let mut record = self.submit(&submit_req)?;
        let expected_job_id = record.job_id.clone();
        let base_wait_ms = req.wait_ms.unwrap_or(2_000).min(5_000);
        for _ in 0..150 {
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

/// Zero-dependency HTTP/1.1 Flock client targeting `goose serve`'s `/api/v1/jobs`.
pub struct HttpFlockClient {
    config: FlockClientConfig,
    authority: String,
    tenant: Option<String>,
    deadline: Option<Instant>,
    coordinators: Mutex<BTreeMap<String, String>>,
}

impl HttpFlockClient {
    pub fn new(config: FlockClientConfig) -> Result<Self> {
        let authority = config
            .endpoint
            .strip_prefix("http://")
            .unwrap_or(&config.endpoint)
            .trim_end_matches('/')
            .to_owned();
        ensure!(
            !authority.is_empty() && !authority.starts_with("https://"),
            FlockError::new(format!(
                "HttpFlockClient expects plain http://host:port or host:port, got `{}`",
                config.endpoint
            ))
        );
        Ok(Self {
            config,
            authority,
            tenant: None,
            deadline: None,
            coordinators: Mutex::default(),
        })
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

    fn request(
        &self,
        method: &str,
        path: &str,
        job: Option<&str>,
        body: Option<&[u8]>,
        apply_work_deadline: bool,
    ) -> Result<(u16, Vec<u8>, Option<String>)> {
        ensure!(
            !path.contains(['\r', '\n'])
                && !self.authority.contains(['\r', '\n'])
                && self
                    .tenant
                    .iter()
                    .chain(self.config.bearer_token.iter())
                    .all(|v| !v.contains(['\r', '\n'])),
            FlockError::new("invalid HTTP parameter")
        );
        let now = Instant::now();
        let req_deadline = if apply_work_deadline && let Some(dl) = self.deadline {
            let rem = dl.checked_duration_since(now).ok_or_raise(|| {
                FlockError::new("Flock HTTP request deadline expired before connect")
            })?;
            ensure!(
                !rem.is_zero(),
                FlockError::new("Flock HTTP request deadline expired before connect")
            );
            now + rem
                .min(self.config.read_timeout)
                .max(Duration::from_millis(1))
        } else if !apply_work_deadline && self.deadline.is_some() {
            // Bounded cleanup timeout for cancel requests running inside Lambda's 2s reserve.
            now + self.config.read_timeout.min(Duration::from_secs(1))
        } else {
            now + self.config.read_timeout
        };
        let remaining_budget = |phase: &str| -> Result<Duration> {
            let rem = req_deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
                .ok_or_raise(|| {
                    FlockError::new(format!("Flock HTTP request deadline expired {phase}"))
                })?;
            Ok(rem.max(Duration::from_millis(1)))
        };
        let addrs: Vec<_> = self
            .authority
            .to_socket_addrs()
            .or_raise(|| FlockError::new(format!("resolving Flock endpoint {}", self.authority)))?
            .collect();
        ensure!(
            !addrs.is_empty(),
            FlockError::new(format!(
                "Flock endpoint {} resolved to no socket addresses",
                self.authority
            ))
        );
        let mut last_err = None;
        let mut connected = None;
        for addr in addrs {
            let step_timeout = remaining_budget("during connect")?;
            match TcpStream::connect_timeout(&addr, step_timeout) {
                Ok(s) => {
                    connected = Some(s);
                    break;
                }
                Err(err) => last_err = Some(err),
            }
        }
        let mut stream = connected.ok_or_else(|| {
            let detail = last_err.map(|e| format!(": {e}")).unwrap_or_default();
            FlockError::new(format!(
                "connect to Flock endpoint {}{detail}",
                self.authority
            ))
        })?;
        let post_connect_timeout = remaining_budget("after connect")?;
        stream
            .set_read_timeout(Some(post_connect_timeout))
            .or_raise(|| FlockError::new("configuring Flock socket read timeout"))?;
        stream
            .set_write_timeout(Some(post_connect_timeout))
            .or_raise(|| FlockError::new("configuring Flock socket write timeout"))?;

        let payload = body.unwrap_or(&[]);
        let mut head = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Length: {}\r\n",
            self.authority,
            payload.len()
        );
        if body.is_some() {
            head.push_str("Content-Type: application/json\r\n");
        }
        if let Some(id) = job
            && let Some(route) = self.routes().get(id)
        {
            head.push_str(&format!("X-Goose-Coordinator-Id: {route}\r\n"));
        }
        if let Some(tid) = &self.tenant {
            head.push_str(&format!("X-Goose-Tenant: {tid}\r\n"));
        }
        if let Some(tok) = &self.config.bearer_token {
            head.push_str(&format!("Authorization: Bearer {tok}\r\n"));
        }
        head.push_str("\r\n");
        let mut request_bytes = head.into_bytes();
        request_bytes.extend_from_slice(payload);
        stream
            .write_all(&request_bytes)
            .or_raise(|| FlockError::new("writing Flock HTTP request"))?;
        stream
            .flush()
            .or_raise(|| FlockError::new("flushing Flock HTTP request"))?;

        let mut raw = Vec::new();
        let mut buf = [0u8; 4096];
        let mut header_end: Option<usize> = None;
        let mut content_length: Option<usize> = None;
        let mut is_chunked = false;
        let mut chunk_decoder: Option<ChunkDecoder> = None;
        let mut coordinator = None;
        loop {
            let read_budget = remaining_budget("while reading response")?;
            stream
                .set_read_timeout(Some(read_budget))
                .or_raise(|| FlockError::new("updating Flock socket read timeout"))?;
            let n = stream
                .read(&mut buf)
                .or_raise(|| FlockError::new("reading Flock HTTP response"))?;
            if n == 0 {
                break;
            }
            if let Some(decoder) = chunk_decoder.as_mut() {
                if decoder.push(&buf[..n])? {
                    break;
                }
                continue;
            }
            raw.extend_from_slice(&buf[..n]);
            ensure!(
                raw.len() <= MAX_RESPONSE_BYTES,
                FlockError::new(format!(
                    "Flock response exceeded {MAX_RESPONSE_BYTES} byte cap"
                ))
            );
            if header_end.is_none()
                && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
            {
                header_end = Some(pos);
                let hdr = std::str::from_utf8(&raw[..pos])
                    .or_raise(|| FlockError::new("invalid UTF-8 in Flock HTTP response headers"))?;
                for line in hdr.lines().skip(1) {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.trim().eq_ignore_ascii_case("x-goose-coordinator-id") {
                            ensure!(!v.contains('\r'), FlockError::new("invalid coordinator"));
                            coordinator = Some(v.trim().to_owned());
                        } else if k.trim().eq_ignore_ascii_case("content-length") {
                            let cl = v.trim().parse::<usize>().or_raise(|| {
                                FlockError::new(format!(
                                    "invalid Content-Length header `{}` from Flock",
                                    v.trim()
                                ))
                            })?;
                            ensure!(
                                cl <= MAX_RESPONSE_BYTES,
                                FlockError::new(format!(
                                    "Flock declared Content-Length {cl} exceeding {MAX_RESPONSE_BYTES} byte cap"
                                ))
                            );
                            content_length = Some(cl);
                        } else if k.trim().eq_ignore_ascii_case("transfer-encoding")
                            && v.to_ascii_lowercase().contains("chunked")
                        {
                            is_chunked = true;
                        }
                    }
                }
                if is_chunked {
                    let body_start = pos + 4;
                    let mut decoder = ChunkDecoder::default();
                    let done = decoder.push(&raw[body_start..])?;
                    raw.truncate(body_start);
                    chunk_decoder = Some(decoder);
                    if done {
                        break;
                    }
                    continue;
                }
            }
            if let Some(pos) = header_end {
                let body_start = pos + 4;
                if let Some(cl) = content_length
                    && raw.len() >= body_start + cl
                {
                    break;
                }
            }
        }
        let split =
            header_end.ok_or_raise(|| FlockError::new("malformed HTTP response from Flock"))?;
        let header_str = std::str::from_utf8(&raw[..split])
            .or_raise(|| FlockError::new("invalid UTF-8 in Flock HTTP response headers"))?;
        let status_line = header_str.lines().next().unwrap_or("");
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .ok_or_raise(|| {
                FlockError::new(format!("missing HTTP status code in `{status_line}`"))
            })?
            .parse::<u16>()
            .or_raise(|| FlockError::new(format!("invalid HTTP status code in `{status_line}`")))?;
        let body_start = split + 4;
        let resp_body = if is_chunked {
            chunk_decoder
                .and_then(ChunkDecoder::into_complete)
                .ok_or_raise(|| FlockError::new("truncated chunked HTTP response from Flock"))?
        } else if let Some(cl) = content_length {
            let available = raw.len().saturating_sub(body_start);
            ensure!(
                available >= cl,
                FlockError::new(format!(
                    "truncated HTTP response from Flock: expected {cl} bytes, received {available}"
                ))
            );
            raw[body_start..body_start + cl].to_vec()
        } else {
            raw[body_start..].to_vec()
        };
        Ok((status, resp_body, coordinator))
    }
}

#[derive(Debug, Default)]
enum ChunkDecodeState {
    #[default]
    SizeLine,
    Data(usize),
    DataCrLf,
    TrailerLine,
    Done,
}

/// Incremental `O(B)` HTTP/1.1 `Transfer-Encoding: chunked` streaming decoder.
/// Consumes each received byte at most once without reparsing prior chunks.
#[derive(Debug, Default)]
struct ChunkDecoder {
    state: ChunkDecodeState,
    line_buf: Vec<u8>,
    pending_crlf: Vec<u8>,
    out: Vec<u8>,
}

const MAX_CHUNK_LINE_BYTES: usize = 8 * 1024;

impl ChunkDecoder {
    fn push(&mut self, mut input: &[u8]) -> Result<bool> {
        while !input.is_empty() {
            match self.state {
                ChunkDecodeState::Done => return Ok(true),
                ChunkDecodeState::SizeLine => {
                    if let Some(consumed) = Self::take_line(&mut self.line_buf, input)? {
                        input = &input[consumed..];
                        let line = std::str::from_utf8(&self.line_buf)
                            .or_raise(|| FlockError::new("invalid UTF-8 in chunk size line"))?;
                        let size_hex = line.split(';').next().unwrap_or("").trim();
                        let chunk_len = usize::from_str_radix(size_hex, 16).or_raise(|| {
                            FlockError::new(format!("invalid HTTP chunk size `{size_hex}`"))
                        })?;
                        self.line_buf.clear();
                        if chunk_len == 0 {
                            self.state = ChunkDecodeState::TrailerLine;
                        } else {
                            ensure!(
                                self.out.len().saturating_add(chunk_len) <= MAX_RESPONSE_BYTES,
                                FlockError::new(format!(
                                    "decoded chunked Flock response exceeded {MAX_RESPONSE_BYTES} byte cap"
                                ))
                            );
                            self.state = ChunkDecodeState::Data(chunk_len);
                        }
                    } else {
                        return Ok(false);
                    }
                }
                ChunkDecodeState::Data(remaining) => {
                    let take = remaining.min(input.len());
                    self.out.extend_from_slice(&input[..take]);
                    ensure!(
                        self.out.len() <= MAX_RESPONSE_BYTES,
                        FlockError::new(format!(
                            "decoded chunked Flock response exceeded {MAX_RESPONSE_BYTES} byte cap"
                        ))
                    );
                    input = &input[take..];
                    if take == remaining {
                        self.pending_crlf.clear();
                        self.state = ChunkDecodeState::DataCrLf;
                    } else {
                        self.state = ChunkDecodeState::Data(remaining - take);
                    }
                }
                ChunkDecodeState::DataCrLf => {
                    let need = 2 - self.pending_crlf.len();
                    let take = need.min(input.len());
                    self.pending_crlf.extend_from_slice(&input[..take]);
                    input = &input[take..];
                    if self.pending_crlf.len() == 2 {
                        ensure!(
                            self.pending_crlf == b"\r\n",
                            FlockError::new("missing CRLF after HTTP chunk payload")
                        );
                        self.pending_crlf.clear();
                        self.state = ChunkDecodeState::SizeLine;
                    }
                }
                ChunkDecodeState::TrailerLine => {
                    if let Some(consumed) = Self::take_line(&mut self.line_buf, input)? {
                        input = &input[consumed..];
                        let is_empty = self.line_buf.is_empty();
                        self.line_buf.clear();
                        if is_empty {
                            self.state = ChunkDecodeState::Done;
                            return Ok(true);
                        }
                    } else {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(matches!(self.state, ChunkDecodeState::Done))
    }

    fn take_line(line_buf: &mut Vec<u8>, input: &[u8]) -> Result<Option<usize>> {
        for (idx, &b) in input.iter().enumerate() {
            line_buf.push(b);
            ensure!(
                line_buf.len() <= MAX_CHUNK_LINE_BYTES,
                FlockError::new("HTTP chunk header or trailer line exceeded size limit")
            );
            if line_buf.ends_with(b"\r\n") {
                line_buf.truncate(line_buf.len() - 2);
                return Ok(Some(idx + 1));
            }
        }
        Ok(None)
    }

    fn into_complete(self) -> Option<Vec<u8>> {
        matches!(self.state, ChunkDecodeState::Done).then_some(self.out)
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
    fn submit(&self, req: &FlockJobRequest) -> Result<FlockJobRecord> {
        let body =
            serde_json::to_vec(req).or_raise(|| FlockError::new("serializing FlockJobRequest"))?;
        let (status, resp, route) =
            self.request("POST", "/api/v1/jobs", None, Some(&body), true)?;
        ensure!(
            status == 200 || status == 202,
            FlockError::new(format!(
                "Flock submit failed ({status}): {}",
                String::from_utf8_lossy(&resp)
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

    fn poll(&self, job_id: &str, wait_ms: u64, _tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        let path = format!("/api/v1/jobs/{job_id}?wait_ms={wait_ms}");
        let (status, resp, _) = self.request("GET", &path, Some(job_id), None, true)?;
        ensure!(
            status == 200,
            FlockError::new(format!(
                "Flock poll failed ({status}): {}",
                String::from_utf8_lossy(&resp)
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

    fn cancel(&self, job_id: &str, _tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        let path = format!("/api/v1/jobs/{job_id}");
        let (status, resp, _) = self.request("DELETE", &path, Some(job_id), None, false)?;
        ensure!(
            status == 200,
            FlockError::new(format!(
                "Flock cancel failed ({status}): {}",
                String::from_utf8_lossy(&resp)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streaming_chunk_decoder_handles_byte_fragmentation_trailers_and_linear_scale() {
        let payload = b"hello world from streaming chunk decoder!";
        let wire = format!(
            "{:x};ext=1\r\n{}\r\n{:x}\r\n{}\r\n0\r\nX-Trailer: ok\r\n\r\n",
            11,
            std::str::from_utf8(&payload[..11]).unwrap(),
            payload.len() - 11,
            std::str::from_utf8(&payload[11..]).unwrap()
        );
        // Feed 1 byte at a time to exercise every state transition boundary.
        let mut dec = ChunkDecoder::default();
        let bytes = wire.as_bytes();
        for (i, byte) in bytes.iter().enumerate() {
            let done = dec.push(&[*byte]).unwrap();
            assert_eq!(done, i + 1 == bytes.len());
        }
        assert_eq!(dec.into_complete().as_deref(), Some(&payload[..]));

        // Linear-time stress check: 2 MiB across 512 x 4 KiB chunks completes instantaneously.
        let mut large_dec = ChunkDecoder::default();
        let chunk_data = vec![b'x'; 4096];
        let mut chunk_wire = Vec::with_capacity(4120);
        chunk_wire.extend_from_slice(b"1000\r\n");
        chunk_wire.extend_from_slice(&chunk_data);
        chunk_wire.extend_from_slice(b"\r\n");
        for _ in 0..512 {
            assert!(!large_dec.push(&chunk_wire).unwrap());
        }
        assert!(large_dec.push(b"0\r\n\r\n").unwrap());
        assert_eq!(large_dec.into_complete().unwrap().len(), 512 * 4096);

        // Missing CRLF after payload must fail closed.
        let mut bad = ChunkDecoder::default();
        assert!(bad.push(b"3\r\nabcXX0\r\n\r\n").is_err());
    }
}
