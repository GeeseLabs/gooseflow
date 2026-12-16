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

//! Lightweight HTTP client matching GooseDB Flock's `/api/v1/jobs` wire API.

use std::collections::BTreeMap;
use std::io::Read;
use std::io::Write;
use std::net::TcpStream;
use std::sync::Mutex;
use std::time::Duration;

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

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlockJobRequest {
    pub sql: String,
    /// Sent via `X-Tenant-Id` HTTP header (never inside JSON body).
    #[serde(skip)]
    pub tenant_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_limit: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_scan_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result_mode: Option<String>,
    /// Read-only, materialized upstream job results keyed by SQL alias.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub inputs: BTreeMap<String, String>,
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
        let mut record = self.submit(req)?;
        let expected_job_id = record.job_id.clone();
        let wait_ms = req.wait_ms.unwrap_or(2_000).min(5_000);
        for _ in 0..150 {
            if record.state.is_terminal() {
                return Ok(record);
            }
            record = self.poll(&expected_job_id, wait_ms, req.tenant_id.as_deref())?;
            ensure!(
                record.job_id == expected_job_id,
                FlockError::new(format!(
                    "Flock poll job_id mismatch: expected `{expected_job_id}`, got `{}`",
                    record.job_id
                ))
            );
        }
        bail!(FlockError::new(format!(
            "Flock job {expected_job_id} did not reach terminal state (last={:?})",
            record.state
        )))
    }
}

/// Zero-dependency HTTP/1.1 Flock client targeting `goose serve`'s `/api/v1/jobs`.
pub struct HttpFlockClient {
    config: FlockClientConfig,
    authority: String,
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
        Ok(Self { config, authority })
    }

    pub fn validate_workspace(&self, workspace_dsl: &str) -> Result<usize> {
        let body = serde_json::to_vec(workspace_dsl)
            .or_raise(|| FlockError::new("serializing Goosefile workspace DSL"))?;
        let (status, resp) =
            self.request("POST", "/api/v1/workspaces/validate", None, Some(&body))?;
        ensure!(
            status == 200,
            FlockError::new(format!(
                "Flock validate-workspace failed ({status}): {}",
                String::from_utf8_lossy(&resp)
            ))
        );
        let v: serde_json::Value = serde_json::from_slice(&resp)
            .or_raise(|| FlockError::new("parsing validate-workspace response JSON"))?;
        Ok(v["declarations"].as_u64().unwrap_or(0) as usize)
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        tenant_id: Option<&str>,
        body: Option<&[u8]>,
    ) -> Result<(u16, Vec<u8>)> {
        let mut stream = TcpStream::connect(&self.authority).or_raise(|| {
            FlockError::new(format!("connect to Flock endpoint {}", self.authority))
        })?;
        stream
            .set_read_timeout(Some(self.config.read_timeout))
            .or_raise(|| FlockError::new("configuring Flock socket read timeout"))?;
        stream
            .set_write_timeout(Some(self.config.read_timeout))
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
        if let Some(tid) = tenant_id {
            head.push_str(&format!("X-Tenant-Id: {tid}\r\n"));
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
        loop {
            let n = stream
                .read(&mut buf)
                .or_raise(|| FlockError::new("reading Flock HTTP response"))?;
            if n == 0 {
                break;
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
                        if k.trim().eq_ignore_ascii_case("content-length") {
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
            }
            if let Some(pos) = header_end {
                let body_start = pos + 4;
                if is_chunked {
                    if decode_chunked_body(&raw[body_start..])?.is_some() {
                        break;
                    }
                } else if let Some(cl) = content_length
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
            decode_chunked_body(&raw[body_start..])?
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
        Ok((status, resp_body))
    }
}

/// Decodes an HTTP/1.1 `Transfer-Encoding: chunked` body.
/// Returns `Ok(None)` if more bytes are needed before the terminal `0\r\n` chunk
/// and trailers complete, `Ok(Some(decoded))` once complete, or `Err` on malformed framing.
fn decode_chunked_body(buf: &[u8]) -> Result<Option<Vec<u8>>> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    loop {
        let Some(crlf_rel) = buf[pos..].windows(2).position(|w| w == b"\r\n") else {
            return Ok(None);
        };
        let line = std::str::from_utf8(&buf[pos..pos + crlf_rel])
            .or_raise(|| FlockError::new("invalid UTF-8 in chunk size line"))?;
        let size_hex = line.split(';').next().unwrap_or("").trim();
        let chunk_len = usize::from_str_radix(size_hex, 16)
            .or_raise(|| FlockError::new(format!("invalid HTTP chunk size `{size_hex}`")))?;
        pos += crlf_rel + 2;
        if chunk_len == 0 {
            // Skip optional trailer headers until empty `\r\n` line.
            loop {
                let Some(trailer_crlf) = buf[pos..].windows(2).position(|w| w == b"\r\n") else {
                    return Ok(None);
                };
                pos += trailer_crlf + 2;
                if trailer_crlf == 0 {
                    return Ok(Some(out));
                }
            }
        }
        if buf.len() < pos + chunk_len + 2 {
            return Ok(None);
        }
        ensure!(
            &buf[pos + chunk_len..pos + chunk_len + 2] == b"\r\n",
            FlockError::new("missing CRLF after HTTP chunk payload")
        );
        out.extend_from_slice(&buf[pos..pos + chunk_len]);
        ensure!(
            out.len() <= MAX_RESPONSE_BYTES,
            FlockError::new(format!(
                "decoded chunked Flock response exceeded {MAX_RESPONSE_BYTES} byte cap"
            ))
        );
        pos += chunk_len + 2;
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
        let (status, resp) = self.request(
            "POST",
            "/api/v1/jobs",
            req.tenant_id.as_deref(),
            Some(&body),
        )?;
        ensure!(
            status == 200 || status == 202,
            FlockError::new(format!(
                "Flock submit failed ({status}): {}",
                String::from_utf8_lossy(&resp)
            ))
        );
        decode_job(&resp)
    }

    fn poll(&self, job_id: &str, wait_ms: u64, tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        let path = format!("/api/v1/jobs/{job_id}?wait_ms={wait_ms}");
        let (status, resp) = self.request("GET", &path, tenant_id, None)?;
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
        Ok(record)
    }

    fn cancel(&self, job_id: &str, tenant_id: Option<&str>) -> Result<FlockJobRecord> {
        let path = format!("/api/v1/jobs/{job_id}/cancel");
        let (status, resp) = self.request("POST", &path, tenant_id, None)?;
        ensure!(
            status == 200,
            FlockError::new(format!(
                "Flock cancel failed ({status}): {}",
                String::from_utf8_lossy(&resp)
            ))
        );
        serde_json::from_slice(&resp).or_raise(|| FlockError::new("parsing Flock cancel response"))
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
    use std::collections::BTreeMap;
    use std::io::Read;
    use std::io::Write;
    use std::net::Shutdown;
    use std::net::TcpListener;
    use std::net::TcpStream;
    use std::thread;
    use std::time::Duration;

    fn read_http_request(stream: &mut TcpStream) -> String {
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut raw = Vec::new();
        let mut buf = [0u8; 4096];
        let mut header_end: Option<usize> = None;
        let mut content_length = 0usize;
        loop {
            if let Some(pos) = header_end
                && raw.len() >= pos + 4 + content_length
            {
                break;
            }
            let n = stream.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&buf[..n]);
            if header_end.is_none()
                && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
            {
                header_end = Some(pos);
                let headers = std::str::from_utf8(&raw[..pos]).unwrap();
                for line in headers.lines().skip(1) {
                    if let Some((k, v)) = line.split_once(':')
                        && k.trim().eq_ignore_ascii_case("content-length")
                    {
                        content_length = v.trim().parse::<usize>().unwrap();
                    }
                }
            }
        }
        String::from_utf8(raw).unwrap()
    }

    fn write_http_response(stream: &mut TcpStream, response: &str) {
        stream.write_all(response.as_bytes()).unwrap();
        stream.flush().unwrap();
        let _ = stream.shutdown(Shutdown::Write);
        let mut drain = [0u8; 64];
        while matches!(stream.read(&mut drain), Ok(n) if n > 0) {}
    }

    use crate::cascade::*;
    use crate::client::*;
    use crate::sql_model::*;

    #[test]
    fn diamond_cascade_lag_inheritance_and_consistent_root_cut() {
        let sql = r#"
            -- Intermediate branch 1 (DOWNSTREAM inherits 30s + P0 from diamond_sink)
            CREATE DYNAMIC TABLE branch_orders
              TARGET_LAG = DOWNSTREAM
              REFRESH_MODE = AUTO
              WITH (priority = 'P2')
            AS
            SELECT order_id, region_id, amount FROM raw_orders WHERE amount > 0;

            -- Intermediate branch 2 (also reads raw_orders -> shared root diamond!)
            CREATE DYNAMIC TABLE branch_counts
              TARGET_LAG = '5 minutes'
              REFRESH_MODE = AUTO
            AS
            SELECT region_id, COUNT(*) AS cnt FROM raw_orders GROUP BY region_id;

            -- Diamond sink joining both branches
            CREATE DYNAMIC TABLE diamond_sink
              TARGET_LAG = '30 seconds'
              REFRESH_MODE = AUTO
              WITH (priority = 'P0', consistent_root_cut = true)
            AS
            SELECT o.order_id, o.amount, c.cnt
            FROM branch_orders o JOIN branch_counts c ON o.region_id = c.region_id;
        "#;
        let models = parse_models_sql(sql).unwrap();
        assert_eq!(models.len(), 3);

        let mut catalog = BTreeMap::new();
        catalog.insert(
            "raw_orders".into(),
            TableCatalogState {
                current_snapshot_id: Some(105),
                ..Default::default()
            },
        );
        catalog.insert(
            "branch_orders".into(),
            TableCatalogState {
                current_snapshot_id: Some(201),
                upstream_watermarks: BTreeMap::from([("raw_orders".into(), 100)]),
                root_cut: BTreeMap::from([("raw_orders".into(), 100)]),
                ..Default::default()
            },
        );
        catalog.insert(
            "branch_counts".into(),
            TableCatalogState {
                current_snapshot_id: Some(301),
                upstream_watermarks: BTreeMap::from([("raw_orders".into(), 100)]),
                root_cut: BTreeMap::from([("raw_orders".into(), 100)]),
                ..Default::default()
            },
        );
        catalog.insert(
            "diamond_sink".into(),
            TableCatalogState {
                current_snapshot_id: Some(401),
                upstream_watermarks: BTreeMap::from([
                    ("branch_orders".into(), 201),
                    ("branch_counts".into(), 301),
                ]),
                root_cut: BTreeMap::from([("raw_orders".into(), 100)]),
                ..Default::default()
            },
        );

        let plan = build_cascade_plan(&["raw_orders"], &models, &catalog).unwrap();
        // Verify DOWNSTREAM lag + P0 priority inheritance
        assert_eq!(
            plan.policies["branch_orders"].effective_lag,
            Duration::from_secs(30)
        );
        assert_eq!(
            plan.policies["branch_orders"].effective_priority,
            PriorityTier::P0
        );
        assert!(plan.policies["branch_orders"].inherited_from_downstream);
        // Verify diamond shared root detection
        assert!(plan.policies["diamond_sink"].is_diamond_sink);
        assert_eq!(
            plan.policies["diamond_sink"].diamond_shared_roots,
            vec!["raw_orders"]
        );
        // Verify synchronized root cut across all 3 waves
        assert_eq!(
            plan.locked_root_cut,
            BTreeMap::from([("raw_orders".into(), 105)])
        );
        let sink_wave = plan
            .waves
            .iter()
            .find(|w| w.table == "diamond_sink")
            .unwrap();
        assert_eq!(sink_wave.mode.mode, CascadeMode::IncrementalDelta);
        assert_eq!(
            sink_wave.depends_on_waves,
            vec!["branch_orders", "branch_counts"]
        );
        assert!(sink_wave.sql.contains("UNION ALL"));
        assert!(sink_wave.sql.contains("${snap:branch_orders}"));
        assert!(sink_wave.sql.contains("${snap:branch_counts}"));

        // Execute end-to-end with InMemoryFlockExecutor and verify placeholder resolution!
        let orch = CascadeOrchestrator {
            executor: InMemoryFlockExecutor::default(),
            tenant_map: TenantPriorityMap::default(),
            workspace_dsl: Some("MOUNT iceberg AS lake;".into()),
        };
        let mut next_snap = 500i64;
        let executed = orch
            .execute_plan(&plan, |_table, _job, _lineage| {
                next_snap += 1;
                Ok(next_snap)
            })
            .unwrap();
        assert_eq!(executed.len(), 3);
        let submitted = orch.executor.submitted.lock().unwrap();
        assert_eq!(submitted.len(), 3);
        // The 3rd job (diamond_sink) must reference the newly committed snaps 501 and 502!
        assert!(submitted[2].sql.contains("501"));
        assert!(submitted[2].sql.contains("502"));
        assert!(!submitted[2].sql.contains("${snap:"));
        assert_eq!(submitted[2].tenant_id.as_deref(), Some("gooseflow-p0"));
    }

    #[test]
    fn upstream_full_replacement_isolated_via_snapshot_diff_or_threshold_degrade() {
        let sql = r#"
            CREATE DYNAMIC TABLE downstream_filter
              TARGET_LAG = '1 minute'
              REFRESH_MODE = AUTO
              WITH (full_fallback_ratio_pct = 50)
            AS
            SELECT id, total FROM upstream_dt WHERE total > 10;
        "#;
        let models = parse_models_sql(sql).unwrap();

        // Small upstream FULL replacement (15% changed) -> isolated via two-snapshot diff IVM!
        let mut cat_small = BTreeMap::new();
        cat_small.insert(
            "upstream_dt".into(),
            TableCatalogState {
                current_snapshot_id: Some(20),
                last_transition: UpstreamTransition::FullReplacement,
                estimated_change_pct: 15,
                ..Default::default()
            },
        );
        cat_small.insert(
            "downstream_filter".into(),
            TableCatalogState {
                current_snapshot_id: Some(10),
                upstream_watermarks: BTreeMap::from([("upstream_dt".into(), 19)]),
                ..Default::default()
            },
        );
        let plan_small = build_cascade_plan(&["upstream_dt"], &models, &cat_small).unwrap();
        assert_eq!(
            plan_small.waves[0].mode.mode,
            CascadeMode::IncrementalSnapshotDiff
        );
        assert!(
            plan_small.waves[0]
                .sql
                .contains("CAST(-1 AS BIGINT) AS __gf_zset_weight")
        );

        // Large upstream FULL replacement (80% changed >= 50%) -> cleanly degrades to FULL!
        cat_small
            .get_mut("upstream_dt")
            .unwrap()
            .estimated_change_pct = 80;
        let plan_big = build_cascade_plan(&["upstream_dt"], &models, &cat_small).unwrap();
        assert_eq!(plan_big.waves[0].mode.mode, CascadeMode::Full);
        assert!(plan_big.waves[0].sql.contains("VERSION AS OF 20"));
    }

    #[test]
    fn http_flock_client_roundtrips_real_loopback_jobs_api() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            // 1. Accept POST /api/v1/jobs -> return 202 RUNNING
            let (mut s1, _) = listener.accept().unwrap();
            let req1 = read_http_request(&mut s1);
            assert!(req1.starts_with("POST /api/v1/jobs HTTP/1.1"));
            assert!(req1.contains("X-Tenant-Id: gooseflow-p0"));
            let body1 = r#"{"job_id":42,"state":"RUNNING","tenant_id":"gooseflow-p0"}"#;
            write_http_response(
                &mut s1,
                &format!(
                    "HTTP/1.1 202 Accepted\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body1}",
                    body1.len()
                ),
            );
            drop(s1);

            // 2. Accept GET /api/v1/jobs/42?wait_ms=... -> return 200 SUCCEEDED
            let (mut s2, _) = listener.accept().unwrap();
            let req2 = read_http_request(&mut s2);
            assert!(req2.starts_with("GET /api/v1/jobs/42?wait_ms="));
            let body2 = r#"{"job_id":42,"state":"SUCCEEDED","tenant_id":"gooseflow-p0","total_rows":128,"wall_ms":12.5}"#;
            write_http_response(
                &mut s2,
                &format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body2}",
                    body2.len()
                ),
            );
        });

        let client =
            HttpFlockClient::new(FlockClientConfig::new(format!("http://{addr}"))).unwrap();
        let rec = client
            .submit_and_wait(&FlockJobRequest {
                sql: "SELECT 1".into(),
                tenant_id: Some("gooseflow-p0".into()),
                idempotency_key: Some("gf:test:1".into()),
                wait_ms: Some(1_000),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(rec.job_id, "42");
        assert_eq!(rec.state, FlockJobState::Succeeded);
        assert_eq!(rec.total_rows, 128);
        server.join().unwrap();
    }

    #[test]
    fn cascade_rejects_cycles_and_leaf_downstream_and_skips_compaction_only() {
        // 1. Cycle rejected
        let cycle_sql = r#"
            CREATE DYNAMIC TABLE a TARGET_LAG = '1 minute' AS SELECT * FROM b;
            CREATE DYNAMIC TABLE b TARGET_LAG = '1 minute' AS SELECT * FROM a;
        "#;
        let cycle_models = parse_models_sql(cycle_sql).unwrap();
        assert!(build_cascade_plan(&[], &cycle_models, &BTreeMap::new()).is_err());

        // 2. Leaf DOWNSTREAM without consumer rejected
        let leaf_sql = r#"
            CREATE DYNAMIC TABLE leaf_dt TARGET_LAG = DOWNSTREAM AS SELECT * FROM base_t;
        "#;
        let leaf_models = parse_models_sql(leaf_sql).unwrap();
        assert!(build_cascade_plan(&["base_t"], &leaf_models, &BTreeMap::new()).is_err());

        // 3. Compaction-only upstream transition produces NoOp (zero compute!) when backed by an
        //    explicit unbroken snapshot ancestry chain.
        let ok_sql = r#"
            CREATE DYNAMIC TABLE filtered TARGET_LAG = '1 minute' AS SELECT id FROM base_t WHERE id > 0;
        "#;
        let ok_models = parse_models_sql(ok_sql).unwrap();
        let mut cat = BTreeMap::new();
        cat.insert(
            "base_t".into(),
            TableCatalogState {
                current_snapshot_id: Some(11),
                last_transition: UpstreamTransition::CompactionOnly,
                snapshot_history: vec![
                    crate::cascade::SnapshotSummaryEntry {
                        snapshot_id: 10,
                        parent_snapshot_id: None,
                        transition: UpstreamTransition::IncrementalDelta,
                        estimated_change_pct: 100,
                    },
                    crate::cascade::SnapshotSummaryEntry {
                        snapshot_id: 11,
                        parent_snapshot_id: Some(10),
                        transition: UpstreamTransition::CompactionOnly,
                        estimated_change_pct: 0,
                    },
                ],
                ..Default::default()
            },
        );
        cat.insert(
            "filtered".into(),
            TableCatalogState {
                current_snapshot_id: Some(5),
                upstream_watermarks: BTreeMap::from([("base_t".into(), 10)]),
                ..Default::default()
            },
        );
        let plan = build_cascade_plan(&["base_t"], &ok_models, &cat).unwrap();
        assert_eq!(plan.waves[0].mode.mode, CascadeMode::NoOp);
    }

    #[test]
    fn bilinear_join_initial_refresh_avoids_double_count_and_preserves_utf8_and_aliases() {
        let sql = r#"
            CREATE DYNAMIC TABLE joined_dt
              TARGET_LAG = '1 minute'
            AS
              SELECT orders.id, users.name, '中文订单' AS label
              -- 中文注释不应被替换 orders
              FROM orders
              JOIN users ON orders.uid = users.id
              /* block comment with users */
              WHERE users.region = '北京';
        "#;
        let models = parse_models_sql(sql).unwrap();

        // 1. Existing target missing `users` watermark MUST safely degrade to FULL in
        //    `build_cascade_plan` (preventing duplicate rows from lost lineage), while direct
        //    `rewrite_refresh_sql` with `B_old = ∅` omits empty branch1 and preserves aliases +
        //    UTF-8.
        let mut init_cat = BTreeMap::new();
        init_cat.insert(
            "orders".into(),
            TableCatalogState {
                current_snapshot_id: Some(10),
                ..Default::default()
            },
        );
        init_cat.insert(
            "users".into(),
            TableCatalogState {
                current_snapshot_id: Some(20),
                ..Default::default()
            },
        );
        init_cat.insert(
            "joined_dt".into(),
            TableCatalogState {
                current_snapshot_id: Some(1),
                upstream_watermarks: BTreeMap::from([("orders".into(), 9)]),
                ..Default::default()
            },
        );
        let init_plan = build_cascade_plan(&["orders", "users"], &models, &init_cat).unwrap();
        assert_eq!(init_plan.waves[0].mode.mode, CascadeMode::Full);

        let init_sql = crate::cascade::rewrite_refresh_sql(
            &models[0],
            CascadeMode::IncrementalDelta,
            &[
                crate::cascade::SnapshotRef {
                    table: "orders".into(),
                    from_snapshot_id: Some(9),
                    to_snapshot_id: 10,
                    transition: UpstreamTransition::IncrementalDelta,
                },
                crate::cascade::SnapshotRef {
                    table: "users".into(),
                    from_snapshot_id: None,
                    to_snapshot_id: 20,
                    transition: UpstreamTransition::IncrementalDelta,
                },
            ],
            &[],
            Some(1),
        );
        assert!(
            !init_sql.contains("UNION ALL"),
            "initial bilinear join must omit empty branch1: {init_sql}"
        );
        assert!(init_sql.contains("orders VERSION AS OF 10"), "{init_sql}");
        assert!(init_sql.contains("__gf_delta_1 AS users"), "{init_sql}");
        assert!(init_sql.contains("orders.uid = users.id"), "{init_sql}");
        assert!(init_sql.contains("'中文订单'"), "{init_sql}");
        assert!(init_sql.contains("'北京'"), "{init_sql}");
        assert!(
            init_sql.contains("/* block comment with users */"),
            "{init_sql}"
        );

        // Also verify `--` single-line SQL comments containing table names & UTF-8 are untouched
        // when a model's query_sql carries them directly.
        let mut raw_models = models.clone();
        raw_models[0].query_sql =
            "SELECT orders.id -- 中文注释 orders\nFROM orders JOIN users ON orders.uid = users.id"
                .into();
        let raw_plan = build_cascade_plan(&["orders", "users"], &raw_models, &init_cat).unwrap();
        assert!(
            raw_plan.waves[0].sql.contains("-- 中文注释 orders\n"),
            "{}",
            raw_plan.waves[0].sql
        );

        // 1b. Both upstreams missing prior watermark on existing target -> safe FULL (no double
        // count):
        let mut both_none_cat = init_cat.clone();
        both_none_cat.insert(
            "joined_dt".into(),
            TableCatalogState {
                current_snapshot_id: Some(1),
                upstream_watermarks: BTreeMap::new(),
                ..Default::default()
            },
        );
        let both_none_plan =
            build_cascade_plan(&["orders", "users"], &models, &both_none_cat).unwrap();
        assert_eq!(both_none_plan.waves[0].mode.mode, CascadeMode::Full);
        assert!(
            !both_none_plan.waves[0].sql.contains("UNION ALL"),
            "initial join with missing watermarks must not double count: {}",
            both_none_plan.waves[0].sql
        );

        // 2. Subsequent incremental refresh (both sides have prior watermarks): Emits both bilinear
        //    branches with preserved table aliases.
        let mut inc_cat = init_cat;
        inc_cat.insert(
            "joined_dt".into(),
            TableCatalogState {
                current_snapshot_id: Some(1),
                upstream_watermarks: BTreeMap::from([("orders".into(), 9), ("users".into(), 19)]),
                ..Default::default()
            },
        );
        let inc_plan = build_cascade_plan(&["orders", "users"], &models, &inc_cat).unwrap();
        let inc_sql = &inc_plan.waves[0].sql;
        assert!(inc_sql.contains("UNION ALL"), "{inc_sql}");
        assert!(inc_sql.contains("__gf_delta_0 AS orders"), "{inc_sql}");
        assert!(inc_sql.contains("users VERSION AS OF 19"), "{inc_sql}");
        assert!(inc_sql.contains("__gf_delta_1 AS users"), "{inc_sql}");
        assert!(inc_sql.contains("orders VERSION AS OF 10"), "{inc_sql}");
        assert!(
            inc_sql.contains("orders.__gf_zset_weight AS __gf_zset_weight"),
            "{inc_sql}"
        );
        assert!(
            inc_sql.contains("users.__gf_zset_weight AS __gf_zset_weight"),
            "{inc_sql}"
        );

        // 3. Explicit aliases and SELECT * / UNION ALL weight projection rules:
        let alias_sql = r#"
            CREATE DYNAMIC TABLE aliased_join TARGET_LAG = '1 minute' REFRESH_MODE = INCREMENTAL AS
            SELECT o.id, u.name FROM orders o JOIN users u ON o.uid = u.id;
            CREATE DYNAMIC TABLE star_filter TARGET_LAG = '1 minute' REFRESH_MODE = INCREMENTAL AS
            SELECT * FROM orders WHERE amt > 0;
            CREATE DYNAMIC TABLE union_proj TARGET_LAG = '1 minute' REFRESH_MODE = INCREMENTAL AS
            SELECT id FROM orders UNION ALL SELECT id FROM users;
        "#;
        let extra_models = parse_models_sql(alias_sql).unwrap();
        let mut extra_cat = BTreeMap::new();
        extra_cat.insert(
            "orders".into(),
            TableCatalogState {
                current_snapshot_id: Some(10),
                ..Default::default()
            },
        );
        extra_cat.insert(
            "users".into(),
            TableCatalogState {
                current_snapshot_id: Some(20),
                ..Default::default()
            },
        );
        for (dt, wms) in [
            (
                "aliased_join",
                BTreeMap::from([("orders".into(), 9), ("users".into(), 19)]),
            ),
            ("star_filter", BTreeMap::from([("orders".into(), 9)])),
            (
                "union_proj",
                BTreeMap::from([("orders".into(), 9), ("users".into(), 19)]),
            ),
        ] {
            extra_cat.insert(
                dt.into(),
                TableCatalogState {
                    current_snapshot_id: Some(1),
                    upstream_watermarks: wms,
                    ..Default::default()
                },
            );
        }
        let extra_plan =
            build_cascade_plan(&["orders", "users"], &extra_models, &extra_cat).unwrap();
        let aj = extra_plan
            .waves
            .iter()
            .find(|w| w.table == "aliased_join")
            .unwrap();
        assert!(
            aj.sql.contains("o.__gf_zset_weight AS __gf_zset_weight"),
            "{}",
            aj.sql
        );
        assert!(
            aj.sql.contains("u.__gf_zset_weight AS __gf_zset_weight"),
            "{}",
            aj.sql
        );
        let sf = extra_plan
            .waves
            .iter()
            .find(|w| w.table == "star_filter")
            .unwrap();
        assert!(
            !sf.sql.contains("*, __gf_zset_weight"),
            "SELECT * must not duplicate __gf_zset_weight: {}",
            sf.sql
        );
        let up = extra_plan
            .waves
            .iter()
            .find(|w| w.table == "union_proj")
            .unwrap();
        assert_eq!(
            up.sql.matches(", __gf_zset_weight FROM").count(),
            2,
            "both UNION ALL branches must project __gf_zset_weight: {}",
            up.sql
        );
    }

    #[test]
    fn http_flock_client_decodes_chunked_transfer_encoding() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let _ = read_http_request(&mut s);
            let p1 = r#"{"job_id":99,"state":"#;
            let p2 = r#""SUCCEEDED","total_rows":7,"wall_ms":3.25}"#;
            write_http_response(
                &mut s,
                &format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{p1}\r\n{:x};ext=1\r\n{p2}\r\n0\r\nX-Trailer: ok\r\n\r\n",
                    p1.len(),
                    p2.len()
                ),
            );
        });

        let client =
            HttpFlockClient::new(FlockClientConfig::new(format!("http://{addr}"))).unwrap();
        let rec = client.poll("99", 500, Some("gooseflow-p1")).unwrap();
        assert_eq!(rec.job_id, "99");
        assert_eq!(rec.state, FlockJobState::Succeeded);
        assert_eq!(rec.total_rows, 7);
        server.join().unwrap();
    }
}
